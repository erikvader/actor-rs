use crate::priority_channel as channel;
use crate::{
    Prio,
    actor::{
        id_generator::{Id, IdGenerator},
        unsafe_wrapper::UnsafeSendWrapper,
    },
    actors::adhoc::{AdHoc, AdHocEgg},
    deferred_span::DeferredSpan,
    heart::{self, Heart, PanicError, Rune},
    kill_switch::Bomb,
    signals::{ActorGuard, SigRegistry, StageGuard},
    stream_utils::{YieldPolicy, yield_guard},
};
use async_executor::LocalExecutor;
use async_io::block_on;
use futures_core::future::LocalBoxFuture;
use futures_util::{
    FutureExt as _, StreamExt as _,
    stream::{self, FuturesUnordered},
};
use rootcause::{
    IntoReportCollection, Report,
    markers::{Dynamic, Mutable, SendSync},
    report_collection::ReportCollection,
};
use rootcause_tracing::SpanExt;
use static_assertions::{assert_impl_all, assert_not_impl_any};
use std::{
    any::type_name,
    marker::PhantomData,
    num::NonZeroUsize,
    pin::pin,
    rc::{Rc, Weak},
    sync::Mutex,
};
use tracing::{Instrument, Level, Span, debug, debug_span, instrument, span, trace};

// TODO: this module probably needs to be split up into several submodules, but it's super tedious
// and rust-analyzer isn't that big of a help.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MailboxSize {
    Unbounded,
    Bounded(NonZeroUsize),
}

impl MailboxSize {
    pub const fn default() -> Self {
        if cfg!(test) {
            // NOTE: makes testing easier by removing a source of Poll::pending
            Self::Unbounded
        } else {
            Self::Bounded(const { NonZeroUsize::new(16).unwrap() })
        }
    }
}

#[macro_export]
macro_rules! default_span {
    ($name:expr) => {
        fn span(&self) -> $crate::deferred_span::DeferredSpan<'_> {
            $crate::deferred_info_span!($name)
        }
    };
}

#[macro_export]
macro_rules! actor_error {
    ($corp:ty) => {
        <<$corp as $crate::actor::Actor>::Corpse as $crate::actor::Corpse>::Error
    };
}

#[macro_export]
macro_rules! actor_collect {
    ($corp:ty) => {
        <<$corp as $crate::actor::Actor>::Corpse as $crate::actor::Corpse>::Collect
    };
}

// NOTE: this is Sized because that is required when using Self in function arguments
// NOTE: this is 'static because basically every usage of an Actor requires 'static
// TODO: remove since i don't know if this just hides the real error message or actually is useful
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not an actor",
    label = "this guy right here",
    note = "implement `Actor`"
)]
pub trait Actor: Sized + 'static {
    // RANT: these, annoyingly, can't have default values.
    // https://github.com/rust-lang/rust/issues/29661
    // NOTE: Whether this is std::error::Error, Clone, Send etc. is optional. The different address
    // types will just have different capabilities, this is on purpose.
    type Corpse: Corpse + Default; // = NoError
    // NOTE: I don't know it it's a mistake to initialize these with default instead of a custom
    // method on the hatchable trait, but i want to do it like this for simplicity, and I don't
    // think a more complicated init is needed.
    // NOTE: This must be clone and Send so it don't interfere with the requirements of AdrCore. The
    // Send requirement can probably be removed to make the sendness of SecretAddress optional, not
    // sure if it is worth it.
    type Aux: Send + Clone + Default; // = ()

    #[expect(
        async_fn_in_trait,
        reason = "i don't really understand what this is complaining about"
    )]
    #[expect(unused_variables, reason = "the default is a noop")]
    async fn enter(&mut self, ctl: &mut EnterControl<'_, Self>) {}

    #[expect(
        async_fn_in_trait,
        reason = "i don't really understand what this is complaining about"
    )]
    #[expect(unused_variables, reason = "the default is a noop")]
    async fn leave(self, ctl: &mut LeaveControl<'_, Self>) {}

    #[expect(
        async_fn_in_trait,
        reason = "i don't really understand what this is complaining about"
    )]
    #[expect(unused_variables, reason = "the default is a noop")]
    async fn mailbox_eof(&mut self, ctl: &mut EofControl<'_, Self>) {
        trace!("Mailbox EOF");
    }
}

// NOTE: same reasoning for inheriting these traits here as in Actor
pub trait Hatchable: Sized + 'static {
    type Actor: Actor;

    fn span(&self) -> DeferredSpan<'_>;

    fn yield_policy(&self) -> YieldPolicy {
        YieldPolicy::default()
    }

    fn mailbox_size(&self) -> MailboxSize {
        MailboxSize::default()
    }

    #[expect(
        async_fn_in_trait,
        reason = "i don't really understand what this is complaining about"
    )]
    async fn hatch(
        self,
        ctl: &mut HatchControl<'_, Self::Actor>,
    ) -> Result<Self::Actor, actor_collect!(Self::Actor)>;
}

#[macro_export]
macro_rules! self_hatched {
    // TODO: figure out how to create a lowercase string from the type so an explicit string
    // argument isn't needed. Maybe use const-str crate?
    ($actor:ty, $name:expr, impl $($type_params:tt)*) => {
        impl $($type_params)* $crate::actor::Hatchable for $actor {
            type Actor = Self;

            $crate::default_span!($name);

            async fn hatch(
                self,
                _ctl: &mut $crate::actor::HatchControl<'_, Self::Actor>,
            ) -> std::result::Result<Self::Actor, $crate::actor_collect!(Self::Actor)> {
                Ok(self)
            }
        }
    };
    ($actor:ty, $name:expr) => {
        $crate::self_hatched!($actor, $name, impl);
    };
}

// NOTE: for static assertions
struct DummyActor;
impl Actor for DummyActor {
    type Corpse = NoError;
    type Aux = ();
}
self_hatched!(DummyActor, "dummy");

use control::BaseControl;
pub use control::{
    EnterControl, EofControl, HatchControl, JobControl, LeaveControl, ReceiveControl,
};
mod control {
    use super::*;

    /// A way for a live actor to communicate with its event loop.
    pub(super) struct BaseControl<A: Actor> {
        corpse: A::Corpse,
        // NOTE: this could probably be a 'a, but I don't think i want that anyways. I think it would
        // pretty much mean all actors can borrow stack data from the main function.
        // NOTE: weak so the executor can drop itself even if there are actors still alive
        ex: Weak<LocalExecutor<'static>>,
        // NOTE: weak so the actor doesn't keep itself alive
        home: WeakAddress<A>,
        drain_mailbox: bool,
        // NOTE: this is unfortunately returng three boxed dyn traits in a row, which is not ideal.
        // It helps though, a little, that Box<()> doesn't actually allocate anything. It's possible
        // to reduce the number of boxes by implementing the async fn in the dyn trait as a poll
        // function instead of returning a boxed future, but that is a lot more complicated since
        // the state machine has to be written from scratch. It also doesn't help in this case
        // unfortunately, because async fns it awaits has to be boxed anyways...
        bg_jobs: FuturesUnordered<BoxedJob<A>>,
        idgen: IdGenerator,
        thread_root_span: Span,
        actor_span: Span,
        _signal_guard: Option<ActorGuard>,
        // HACK: these are last so they are dropped last, right before the task terminates. The actor is
        // as dead as possible as this point. The absolute best thing would be to track the task handle
        // itself, but that wasn't as easy. I tried to share the task handle using shared from
        // futures_util, but that required the error to be send, or sync or whatever it was, because it
        // used Arc internally, this would have been the optimal solution otherwise. So right now it's a
        // little weird, the return value from exiting is available before aliveness checks (whether the
        // sender is dropped or not), and all of that happens before the task has exited. I don't think
        // this will matter at all in the end, but it's annoying to know that this discrepancy exists
        // and could cause problems, potentially. The real solution is maybe to create a shared future
        // that doesn't require send/sync, or to take the Watch type from tokio or something.
        actor_rune: Rune,
        // TODO: should be renamed to status send?
        exit_send: ExitSend<actor_error!(A)>,
    }

    impl<A: Actor> BaseControl<A> {
        fn ex(&self) -> Rc<LocalExecutor<'static>> {
            self.ex
                .upgrade()
                .expect("the executor is always alive here, it's what is running this function")
        }

        fn actor_builder<P2>(&self) -> ActorBuilder<P2>
        where
            P2: Hatchable,
        {
            ActorBuilder::new(
                self.ex(),
                self.actor_rune.clone(),
                self.idgen.clone(),
                self.thread_root_span.clone(),
            )
        }

        #[expect(
            clippy::too_many_arguments,
            reason = "it's private, it's fine, I guess"
        )]
        pub(super) fn new(
            ex: Weak<LocalExecutor<'static>>,
            rune: Rune,
            home: WeakAddress<A>,
            idgen: IdGenerator,
            thread_root_span: Span,
            actor_span: Span,
            exit_send: ExitSend<actor_error!(A)>,
            signal_guard: Option<ActorGuard>,
        ) -> Self {
            Self {
                ex,
                actor_rune: rune,
                home,
                bg_jobs: FuturesUnordered::new(),
                drain_mailbox: false,
                idgen,
                thread_root_span,
                actor_span,
                exit_send,
                _signal_guard: signal_guard,
                corpse: Default::default(),
            }
        }

        fn close_mailbox(&mut self) {
            if self.home.close() {
                trace!("Closed the mailbox");
            }
        }

        fn close_and_clear_mailbox(&mut self) {
            self.close_mailbox();
            trace!("Draining the mailbox");
            self.drain_mailbox = true;
        }

        fn self_address(&self) -> Address<A> {
            self.home.upgrade()
        }

        fn corpse_mut(&mut self) -> &mut A::Corpse {
            &mut self.corpse
        }

        pub(super) fn take_corpse(&mut self) -> A::Corpse {
            std::mem::take(&mut self.corpse)
        }

        pub(super) fn send_state(
            &self,
            state: State<actor_error!(A)>,
        ) -> Result<(), async_watch::error::SendError<State<actor_error!(A)>>> {
            self.exit_send.send(state)
        }

        pub(super) fn is_draining_mailbox(&self) -> bool {
            self.drain_mailbox
        }

        pub(super) fn bg_jobs(&mut self) -> &mut FuturesUnordered<BoxedJob<A>> {
            &mut self.bg_jobs
        }
    }

    macro_rules! cap_summon {
        ($facade:ident) => {
            impl<'a, A: Actor> $facade<'a, A> {
                pub fn summon<P2>(
                    &mut self,
                    actor: impl Spawnable<P2>,
                ) -> Attachment<'_, A, P2::Actor>
                where
                    P2: Hatchable,
                {
                    let adr = self.ctl.actor_builder().spawn(actor);
                    Attachment::new(adr, self)
                }
            }
        };
    }

    macro_rules! cap_new {
        ($facade:ident) => {
            impl<'a, A: Actor> $facade<'a, A> {
                pub(super) fn new(ctl: &'a mut BaseControl<A>) -> Self {
                    Self { ctl }
                }
            }
        };
    }

    macro_rules! cap_self_address {
        ($facade:ident; $adr:ident => $body:block) => {
            impl<'a, A: Actor> $facade<'a, A> {
                pub fn self_address(&self) -> Address<A> {
                    let $adr = self.ctl.self_address();
                    $body
                    $adr
                }
            }
        };
        ($facade:ident) => {
            cap_self_address!($facade; adr => {});
        };
    }

    macro_rules! cap_job_starter {
        ($facade:ident) => {
            impl<A: Actor> bg_job::JobStarterPriv<A> for $facade<'_, A> {
                fn add_bg_job(&mut self, job: BoxedJob<A>) {
                    self.ctl.bg_jobs.push(job);
                }

                fn actor_span(&self) -> Span {
                    self.ctl.actor_span.clone()
                }
            }
        };
    }

    macro_rules! cap_corpse {
        ($facade:ident) => {
            impl<'a, A: Actor> $facade<'a, A> {
                pub fn corpse_mut(&mut self) -> &mut A::Corpse {
                    self.ctl.corpse_mut()
                }
            }
        };
    }

    macro_rules! cap_close_mailbox {
        ($facade:ident) => {
            impl<'a, A: Actor> $facade<'a, A> {
                pub fn close_mailbox(&mut self) {
                    self.ctl.close_mailbox()
                }

                pub fn close_and_clear_mailbox(&mut self) {
                    self.ctl.close_and_clear_mailbox()
                }
            }
        };
    }

    /// The handle for when an actor just started
    pub struct EnterControl<'a, A: Actor> {
        ctl: &'a mut BaseControl<A>,
    }
    cap_new!(EnterControl);
    cap_summon!(EnterControl);
    cap_job_starter!(EnterControl);
    cap_self_address!(EnterControl; adr => {
        debug_assert!(
            !adr.is_implicitly_closed(),
            "there is not way for the \
             channel to be implcitilyt closed at this point"
        )
    });

    /// The handle when an actor is exiting
    pub struct LeaveControl<'a, A: Actor> {
        ctl: &'a mut BaseControl<A>,
    }
    cap_new!(LeaveControl);
    cap_self_address!(LeaveControl; adr => {
        debug_assert!(
            adr.is_closed(),
            "the actor is dead at this point, the address must be closed"
        )
    });
    cap_corpse!(LeaveControl);

    /// The handle when the mailbox is empty for good
    pub struct EofControl<'a, A: Actor> {
        ctl: &'a mut BaseControl<A>,
    }
    cap_new!(EofControl);
    cap_self_address!(EofControl; adr => {
        debug_assert!(
            adr.is_closed(),
            "it must be closed at this point, \
             that's the whole purpose of this callback"
        )
    });
    cap_corpse!(EofControl);

    /// The handle for received deliveries/messages.
    pub struct ReceiveControl<'a, A: Actor> {
        ctl: &'a mut BaseControl<A>,
    }
    cap_new!(ReceiveControl);
    cap_self_address!(ReceiveControl; adr => {
        // NOTE: this is logically equivalent (i have checked on pen and paper) to is_closed =>
        // is_explicitly_closed, which is easier to understand imho
        debug_assert!(
            !adr.is_implicitly_closed(),
            "there is no way for to the channel to have \
             been implicitly closed at this point, bug!"
        );
    });
    cap_corpse!(ReceiveControl);
    cap_close_mailbox!(ReceiveControl);
    cap_summon!(ReceiveControl);
    cap_job_starter!(ReceiveControl);

    // NOTE: This can't provide the current actor's address without always keeping the mailbox open,
    // even when not desired. So instead there are no such guarantees, so each bg job has to pass
    // the home address around in their closures if they want to use it. This could still have the
    // self_address method, but that would give the impression that it can always return a valid
    // address, which it can't.
    /// The handle bg jobs has to the actor loop.
    pub struct JobControl<'a, A: Actor> {
        ctl: &'a mut BaseControl<A>,
    }
    cap_new!(JobControl);
    cap_corpse!(JobControl);
    cap_close_mailbox!(JobControl);
    cap_summon!(JobControl);
    cap_job_starter!(JobControl);

    /// A way for a soon-to-be-spawned actor to add jobs and stuff that will start when eventually
    /// spawned.
    pub struct HatchControl<'a, A: Actor> {
        ctl: &'a mut BaseControl<A>,
        pre_summons: Vec<LocalBoxFuture<'static, ()>>,
        aux: A::Aux,
    }
    cap_self_address!(HatchControl; adr => {
        debug_assert!(
            !adr.is_implicitly_closed(),
            "there is no way for to the channel \
             to have been implicitly closed at \
             this point, bug!"
        );
    });
    cap_job_starter!(HatchControl);

    impl<'a, A: Actor> HatchControl<'a, A> {
        pub(super) fn new(ctl: &'a mut BaseControl<A>, aux: A::Aux) -> Self {
            Self {
                ctl,
                pre_summons: Vec::new(),
                aux,
            }
        }

        pub(super) fn finish(mut self) {
            trace!("Starting {} pre summons", self.pre_summons.len());
            let ex = self.ctl.ex();
            for fut in self.pre_summons.drain(..) {
                ex.spawn(fut).detach();
            }
        }

        pub fn summon<P2>(&mut self, actor: impl Spawnable<P2>) -> Attachment<'_, A, P2::Actor>
        where
            P2: Hatchable,
        {
            let (fut, adr) = self.ctl.actor_builder().no_spawn(actor);
            self.pre_summons.push(fut.boxed_local());
            Attachment::new(adr, self)
        }

        pub fn aux_ref(&self) -> &A::Aux {
            &self.aux
        }
    }

    impl<'a, A: Actor> Drop for HatchControl<'a, A> {
        fn drop(&mut self) {
            if !self.pre_summons.is_empty() {
                debug!(
                    amount = self.pre_summons.len(),
                    "Dropped some summons without starting them"
                );
            }
        }
    }
}

mod id_generator {
    use std::sync::Arc;
    use std::sync::atomic::AtomicU64;

    pub type Id = u64;

    #[derive(Clone)]
    pub(super) struct IdGenerator {
        counter: Arc<AtomicU64>,
    }

    impl IdGenerator {
        pub fn new() -> Self {
            Self {
                counter: Arc::new(AtomicU64::new(0)),
            }
        }

        pub fn generate(&self) -> Id {
            self.counter
                // NOTE: this is a standalone counter that doesn't synchronize other data, so relaxed is
                // fine
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        }
    }
}

use builder::ActorBuilder;
pub use builder::{
    Attachment, Spawnable, SpawnableExt, WithInterruptable, WithMailboxSize, WithUserSpan,
    WithYieldPolicy,
};
mod builder {
    use std::any::type_name;

    use crate::{
        deferred_span::{DeferredDirectSpan, DeferredSpanMethods},
        signals::Interrupt,
    };

    use super::*;

    pub(super) struct ActorBuilder<P: Hatchable> {
        actor: PhantomData<P>,
        ex: Rc<LocalExecutor<'static>>,
        rune: Rune,
        idgen: IdGenerator,
        thread_root_span: Span,
        mailbox_size: MailboxSize,
        yield_policy: YieldPolicy,
    }

    impl<P: Hatchable> ActorBuilder<P> {
        pub fn new(
            ex: Rc<LocalExecutor<'static>>,
            rune: Rune,
            idgen: IdGenerator,
            thread_root_span: Span,
        ) -> Self {
            Self {
                actor: PhantomData,
                ex,
                rune,
                idgen,
                thread_root_span,
                // NOTE: these are always overriden by Hatchable, also to the default values, but
                // they need to be set some *something* here
                mailbox_size: MailboxSize::default(),
                yield_policy: YieldPolicy::default(),
            }
        }

        fn create_channel(
            &self,
            id: Id,
            aux: <P::Actor as Actor>::Aux,
        ) -> (AdrCore<P::Actor>, AdrRcv<P::Actor>) {
            match self.mailbox_size {
                MailboxSize::Unbounded => AdrCore::unbounded(id, aux),
                MailboxSize::Bounded(size) => AdrCore::bounded(id, size, aux),
            }
        }

        #[expect(clippy::type_complexity, reason = "whatever")]
        fn create_exit_channel() -> (
            ExitSend<actor_error!(P::Actor)>,
            ExitRecv<actor_error!(P::Actor)>,
        ) {
            async_watch::channel(State::default())
        }

        fn create_root_span(id: Id) -> DeferredDirectSpan<impl FnOnce(&Span) -> Span> {
            DeferredDirectSpan::new(move |parent| {
                span!(
                    parent: parent,
                    Level::INFO,
                    "actor",
                    id,
                )
            })
        }

        fn raw(
            mut self,
            mut spawnable: impl Spawnable<P>,
        ) -> (impl Future<Output = ()> + 'static, Address<P::Actor>) {
            spawnable.adjust_builder(&mut self);

            let id = self.idgen.generate();
            // NOTE: not sure whether this should be stored in Control or not. Right now im thinking
            // that the actor only will need this when initializing it. It can always store it in
            // its own struct if it needs this value.
            let aux: <P::Actor as Actor>::Aux = Default::default();
            let (snd, rcv) = self.create_channel(id, aux.clone());
            let (exit_snd, exit_rcv) = Self::create_exit_channel();
            debug!(id, "type" = type_name::<P::Actor>(), "Spawn new actor");

            // SAFETY: it's always safe to create from a brand new sender, the problem is if it is a
            // sender from another address.
            let home = unsafe { Address::new(snd, exit_rcv) };

            let sig_guard = spawnable.install_signals(&home);

            let root_span = Self::create_root_span(id).create_or(self.thread_root_span.clone());
            let span = spawnable.user_span(root_span);

            let ctl = BaseControl::new(
                Rc::downgrade(&self.ex),
                self.rune,
                home.downgrade(),
                self.idgen,
                self.thread_root_span,
                span.clone(),
                exit_snd,
                sig_guard,
            );

            let egg = spawnable.into_hatchable();
            // NOTE: I am pretty certain that if span is thread_root_span here it's actually redundant
            // cuz it gets entered twice, but i don't feel like that special case is worth worrying
            // about. This is of course only the case if the future is spawned as a task on an executor
            // that is blocked on its event loop where thread_root_span is active.
            let fut = actor_main(rcv, ctl, egg, self.yield_policy, aux).instrument(span);
            (fut, home)
        }

        pub(super) fn no_spawn(
            self,
            actor: impl Spawnable<P>,
        ) -> (impl Future<Output = ()> + 'static, Address<P::Actor>) {
            self.raw(actor)
        }

        pub(super) fn spawn(self, actor: impl Spawnable<P>) -> Address<P::Actor> {
            let ex = Rc::clone(&self.ex);
            let (fut, adr) = self.raw(actor);
            ex.spawn(fut).detach();
            adr
        }
    }

    // TODO: i dont know if i like this name, it makes it sound like this struct is the attachment,
    // but it is more like an attachment chooser.
    #[must_use = "must specify how this is to be attached to the current actor"]
    pub struct Attachment<'a, A: Actor, C: Actor> {
        // NOTE: this doesn't need to be generic, since everything is fine with this being local,
        // and this can always be upgraded to remote later.
        adr: Address<C>,
        ctl: &'a mut dyn bg_job::JobStarter<A>,
    }

    impl<'a, A: Actor, C: Actor> Attachment<'a, A, C> {
        pub(super) fn new(adr: Address<C>, ctl: &'a mut dyn bg_job::JobStarter<A>) -> Self {
            Self { adr, ctl }
        }

        pub fn detach(self) -> Address<C> {
            self.adr
        }

        pub fn log(self) -> Address<C> {
            bg_job::Job::new({
                let mut weak = self.adr.downgrade();
                async move {
                    tracing::debug!(wait.type = type_name::<C>());
                    // TODO: this actually only needs to inspect the error, but that was very
                    // difficult to achieve with a mutex inside an async watch.
                    match weak.join_steal().await {
                        // NOTE: these are fine to have as >debug since the user has explicitly
                        // chosen this attachment type and wants logs.
                        Ok(()) => tracing::info!("Exited without errors"),
                        Err(_) => tracing::error!(
                            // TODO: print the error? Add some nice trait bound in that case
                            // error = &e as &dyn std::error::Error,
                            "Exited with errors",
                        ),
                    }
                }
            })
            .instrument({
                let id = self.adr.id();
                crate::deferred_span!(Level::ERROR, "log", wait.id = id)
            })
            .start(self.ctl);

            self.adr
        }

        pub fn aggregate(self) -> Address<C>
        where
            A: Actor<Corpse = MultiReport<Dynamic>>,
            actor_error!(C): IntoReportCollection<SendSync> + Clone,
        {
            bg_job::Job::new({
                let mut weak = self.adr.downgrade();
                async move {
                    tracing::debug!(wait.type = type_name::<C>());
                    weak.join_report().await
                }
            })
            .then(async |_, ctl, res: Result<(), Report<JoinError>>| {
                tracing::trace!(is_err = res.is_err(), "Joined");
                if let Err(e) = res {
                    let corpse: &mut MultiReport<Dynamic> = ctl.corpse_mut();
                    corpse.push(e);
                }
            })
            .instrument({
                let id = self.adr.id();
                crate::deferred_span!(Level::ERROR, "aggregate", wait.id = id)
            })
            .start(self.ctl);

            self.adr
        }
    }

    #[expect(private_bounds, reason = "The builder should be private")]
    // TODO: remove since i don't know if this just hides the real error message or actually is useful
    #[diagnostic::on_unimplemented(
        message = "`{Self}` is not spawnable",
        label = "this guy right here",
        note = "either, create a dedicated `Hatchable` type and spawn that instead, or use the `self_hatched!` macro"
    )]
    pub trait Spawnable<P: Hatchable>: SpawnablePriv<P> {}
    // TODO: remove since i don't know if this just hides the real error message or actually is useful
    #[diagnostic::do_not_recommend]
    impl<P: Hatchable, I: SpawnablePriv<P>> Spawnable<P> for I {}

    trait SpawnablePriv<P: Hatchable> {
        fn adjust_builder(&mut self, _builder: &mut ActorBuilder<P>);
        fn install_signals(&mut self, _adr: &Address<P::Actor>) -> Option<ActorGuard>;
        fn into_hatchable(self) -> P;
        fn user_span(&mut self, parent: Span) -> Span;
    }

    impl<P: Hatchable> SpawnablePriv<P> for P {
        fn into_hatchable(self) -> P {
            self
        }

        fn adjust_builder(&mut self, builder: &mut ActorBuilder<P>) {
            builder.mailbox_size = Hatchable::mailbox_size(self);
            builder.yield_policy = Hatchable::yield_policy(self);
        }

        fn install_signals(
            &mut self,
            _adr: &Address<<P as Hatchable>::Actor>,
        ) -> Option<ActorGuard> {
            None
        }

        fn user_span(&mut self, parent: Span) -> Span {
            Hatchable::span(self).create_or(parent)
        }
    }

    pub trait SpawnableExt<P: Hatchable>: Spawnable<P>
    where
        Self: Sized,
    {
        fn mailbox_size(self, mailbox_size: MailboxSize) -> WithMailboxSize<Self> {
            WithMailboxSize {
                wrapped: self,
                mailbox_size,
            }
        }

        fn yield_policy(self, policy: YieldPolicy) -> WithYieldPolicy<Self> {
            WithYieldPolicy {
                wrapped: self,
                policy,
            }
        }

        fn interruptable<R>(self, registry: R) -> WithInterruptable<Self, R> {
            WithInterruptable {
                wrapped: self,
                registry,
            }
        }

        fn span(self, user_span: DeferredSpan<'_>) -> WithUserSpan<'_, Self> {
            WithUserSpan {
                wrapped: self,
                user_span: Some(user_span),
            }
        }
    }
    // TODO: remove since i don't know if this just hides the real error message or actually is useful
    #[diagnostic::do_not_recommend]
    impl<P: Hatchable, I: SpawnablePriv<P>> SpawnableExt<P> for I {}

    pub struct WithMailboxSize<W> {
        wrapped: W,
        mailbox_size: MailboxSize,
    }

    impl<P: Hatchable, W: SpawnablePriv<P>> SpawnablePriv<P> for WithMailboxSize<W> {
        fn into_hatchable(self) -> P {
            self.wrapped.into_hatchable()
        }

        fn adjust_builder(&mut self, builder: &mut ActorBuilder<P>) {
            self.wrapped.adjust_builder(builder);
            builder.mailbox_size = self.mailbox_size;
        }

        fn install_signals(&mut self, adr: &Address<P::Actor>) -> Option<ActorGuard> {
            self.wrapped.install_signals(adr)
        }

        fn user_span(&mut self, parent: Span) -> Span {
            self.wrapped.user_span(parent)
        }
    }

    pub struct WithYieldPolicy<W> {
        wrapped: W,
        policy: YieldPolicy,
    }

    impl<P: Hatchable, W: SpawnablePriv<P>> SpawnablePriv<P> for WithYieldPolicy<W> {
        fn into_hatchable(self) -> P {
            self.wrapped.into_hatchable()
        }

        fn adjust_builder(&mut self, builder: &mut ActorBuilder<P>) {
            self.wrapped.adjust_builder(builder);
            builder.yield_policy = self.policy;
        }

        fn install_signals(&mut self, adr: &Address<P::Actor>) -> Option<ActorGuard> {
            self.wrapped.install_signals(adr)
        }

        fn user_span(&mut self, parent: Span) -> Span {
            self.wrapped.user_span(parent)
        }
    }

    pub struct WithInterruptable<W, R> {
        wrapped: W,
        registry: R,
    }

    impl<P, W, R> SpawnablePriv<P> for WithInterruptable<W, R>
    where
        P: Hatchable,
        P::Actor: Receive<Interrupt>,
        W: SpawnablePriv<P>,
        R: AsRef<SigRegistry>,
    {
        fn into_hatchable(self) -> P {
            self.wrapped.into_hatchable()
        }

        fn install_signals(&mut self, adr: &Address<P::Actor>) -> Option<ActorGuard> {
            assert!(
                self.wrapped.install_signals(adr).is_none(),
                "Trying to install two interrupt handlers on the same actor, must be a mistake?"
            );
            let secret = adr.secret::<Interrupt>();
            let guard = self.registry.as_ref().register_actor(secret);
            if guard.is_interrupted {
                adr.try_send(Interrupt).expect(
                    "This address is freshly created, \
                     it has a size of at least one, and there is no \
                     other place that \"preloads\" it with messages, \
                     this will succeed",
                );
            }
            Some(guard)
        }

        fn adjust_builder(&mut self, builder: &mut ActorBuilder<P>) {
            self.wrapped.adjust_builder(builder);
        }

        fn user_span(&mut self, parent: Span) -> Span {
            self.wrapped.user_span(parent)
        }
    }

    pub struct WithUserSpan<'a, W> {
        wrapped: W,
        user_span: Option<DeferredSpan<'a>>,
    }

    impl<'a, P: Hatchable, W: SpawnablePriv<P>> SpawnablePriv<P> for WithUserSpan<'a, W> {
        fn into_hatchable(self) -> P {
            self.wrapped.into_hatchable()
        }

        fn adjust_builder(&mut self, builder: &mut ActorBuilder<P>) {
            self.wrapped.adjust_builder(builder);
        }

        fn install_signals(&mut self, adr: &Address<P::Actor>) -> Option<ActorGuard> {
            self.wrapped.install_signals(adr)
        }

        fn user_span(&mut self, parent: Span) -> Span {
            let me = self
                .user_span
                .take()
                .expect("is only allowed to be called once");

            let wrapped = self.wrapped.user_span(parent);
            me.create_or(wrapped)
        }
    }
}

pub use corpse::{Corpse, MultiReport, MultiReportCollect, NoError, OneError, OneReport};
mod corpse {
    use rootcause::{
        IntoReportCollection, Report,
        markers::{Cloneable, SendSync},
        report_collection::ReportCollection,
    };

    pub trait Corpse {
        type Error;
        type Collect: Into<Self::Error>;
        fn into_error(self) -> Option<Self::Error>;
    }

    pub struct OneError<E> {
        inner: Option<E>,
    }

    impl<E> Default for OneError<E> {
        fn default() -> Self {
            Self { inner: None }
        }
    }

    impl<E> Corpse for OneError<E> {
        type Error = E;
        type Collect = Self::Error;

        fn into_error(self) -> Option<Self::Error> {
            self.inner
        }
    }

    impl<E> OneError<E> {
        pub fn replace(&mut self, error: E) -> Option<E> {
            self.inner.replace(error)
        }
    }

    pub struct OneReport<C: ?Sized + 'static = rootcause::markers::Dynamic> {
        // NOTE: this will always be SendSync, see the notes on MultiReport
        inner: Option<Report<C, Cloneable>>,
    }

    impl<C: ?Sized> Default for OneReport<C> {
        fn default() -> Self {
            Self { inner: None }
        }
    }

    impl<C: ?Sized> Corpse for OneReport<C> {
        type Error = Report<C, Cloneable>;
        type Collect = Self::Error;

        fn into_error(self) -> Option<Self::Error> {
            self.inner
        }
    }

    impl<C: ?Sized> OneReport<C> {
        pub fn replace(
            &mut self,
            error: impl Into<<Self as Corpse>::Error>,
        ) -> Option<<Self as Corpse>::Error> {
            self.inner.replace(error.into())
        }

        pub fn capture<F, T>(&mut self, func: F) -> Result<T, Option<<Self as Corpse>::Error>>
        where
            F: FnOnce() -> Result<T, <Self as Corpse>::Collect>,
        {
            func().map_err(|new_err| self.replace(new_err))
        }
    }

    #[derive(Default)]
    pub struct NoError;

    impl Corpse for NoError {
        type Error = !;
        type Collect = Self::Error;

        fn into_error(self) -> Option<Self::Error> {
            None
        }
    }

    pub struct MultiReport<C: ?Sized + 'static = rootcause::markers::Dynamic> {
        // NOTE: This will always be SendSync, never Local. It is way to annoying to try and support
        // both modes everywhere, a lot of trait bounds on ObjectMarkerFor is needed, like
        // everything that ever touches a Report. I also think i can survive with Reports only
        // supporting send+sync types.
        // TODO: support local reports as well
        errors: ReportCollection<C>,
    }

    impl<C: ?Sized> Default for MultiReport<C> {
        fn default() -> Self {
            Self {
                errors: ReportCollection::new(),
            }
        }
    }

    impl<T, C: ?Sized> Extend<T> for MultiReport<C>
    where
        T: Into<Report<C, Cloneable>>,
    {
        fn extend<I: IntoIterator<Item = T>>(&mut self, iter: I) {
            for i in iter {
                self.push(i);
            }
        }
    }

    impl<C: ?Sized> MultiReport<C> {
        pub fn push(&mut self, error: impl Into<Report<C, Cloneable>>) {
            self.errors.push(error.into());
        }

        pub fn capture<F, T>(&mut self, func: F) -> Option<T>
        where
            F: FnOnce() -> Result<T, <Self as Corpse>::Collect>,
        {
            func()
                .map_err(|new_errs| {
                    let new_errs: <Self as Corpse>::Error = new_errs.into();
                    self.extend(new_errs);
                })
                .ok()
        }
    }

    impl<C: ?Sized> Corpse for MultiReport<C> {
        type Error = ReportCollection<C>;
        // RANT: there is for some reason not a From impl to create a one element report collection,
        // that is only available with the IntoReportCollection trait, which the docs says is
        // internal.
        // https://docs.rs/rootcause/0.13.0/rootcause/trait.IntoReportCollection.html#internal-usage
        type Collect = MultiReportCollect<C>;

        fn into_error(self) -> Option<Self::Error> {
            (!self.errors.is_empty()).then_some(self.errors)
        }
    }

    #[derive(derive_more::Into)]
    pub struct MultiReportCollect<C: ?Sized + 'static>(ReportCollection<C>);

    impl<T> From<T> for MultiReportCollect<T::Context>
    where
        T: IntoReportCollection<SendSync>,
    {
        fn from(value: T) -> Self {
            Self(value.into_report_collection())
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn multi_report_from_single_report() {
            fn fun() -> Result<(), <MultiReport<String> as Corpse>::Collect> {
                Err(rootcause::report!("hej".to_owned()))?;
                Ok(())
            }

            let col: ReportCollection<String> = fun().unwrap_err().into();
            assert_eq!(col.len(), 1);

            let err = col.get(0).unwrap();
            assert_eq!(err.children().len(), 0);
            assert_eq!(err.current_context(), "hej");
        }

        #[test]
        fn multi_report_from_report_collection() {
            fn fun() -> Result<(), <MultiReport<String> as Corpse>::Collect> {
                let col = rootcause::report!("hej".to_owned()).into_report_collection();
                Err(col)?;
                Ok(())
            }

            let col: ReportCollection<String> = fun().unwrap_err().into();
            assert_eq!(col.len(), 1);

            let err = col.get(0).unwrap();
            assert_eq!(err.children().len(), 0);
            assert_eq!(err.current_context(), "hej");
        }

        #[test]
        fn multi_report_from_report_single_error() {
            fn fun() -> Result<(), <MultiReport<std::io::Error> as Corpse>::Collect> {
                Err(std::io::Error::other("hej"))?;
                Ok(())
            }

            let col: ReportCollection<std::io::Error> = fun().unwrap_err().into();
            assert_eq!(col.len(), 1);

            let err = col.get(0).unwrap();
            assert_eq!(err.children().len(), 0);
            assert!(err.current_context().get_ref().is_some());
        }
    }
}

#[derive(Debug, derive_more::Display, derive_more::Error)]
// NOTE: this will not be std::Error when T = (), but that is maybe fine?
pub enum JoinError<T = ()> {
    #[display("No error available, the actor must have panicked")]
    Panicked,
    #[display("Actor exited with an error")]
    Exited { source: T },
    #[display("Actor exited with an error, but someone else stole it")]
    Stolen,
}

#[derive(Debug, derive_more::Display, derive_more::Error)]
#[display("While try-joining: {_variant}")]
pub enum TryJoinError<T = ()> {
    #[display("No error available, the actor must have panicked")]
    Panicked,
    #[display("The actor is still alive")]
    StillAlive,
    #[display("Actor exited with an error")]
    Exited { source: T },
    #[display("Actor exited with an error, but someone else stole it")]
    Stolen,
}

#[derive(Default, Debug)]
pub(crate) enum State<E> {
    #[default]
    Initializing,
    Running,
    // NOTE: a normal std mutex is fine, and recommended, to use here as long as it is not held
    // across await points. Standard mutexes have less overhead than async mutexes.
    // https://docs.rs/async-lock/latest/async_lock/index.html#relationship-with-stdsync
    Failed(Mutex<Option<E>>),
    Exited,
}

type ExitRecv<E> = async_watch::Receiver<State<E>>;
type ExitSend<E> = async_watch::Sender<State<E>>;

// NOTE: both T and Retval are 'static everywhere, but it didn't help to add those here
// TODO: remove since i don't know if this just hides the real error message or actually is useful
#[diagnostic::on_unimplemented(
    message = "can't send messages of type `{T}` to actor `{Self}`",
    label = "this one",
    note = "implement `Receive<{T}>` on `{Self}` to make it be able to receive them"
)]
pub trait Receive<T>: Actor {
    const PRIORITY: Prio = Prio::DEFAULT;

    // NOTE: I'm pretty sure the 'static bound on the Actor trait is implying that this also must be
    // 'static
    // RANT: these, annoyingly, can't have default values
    type Retval; // = ()

    #[expect(
        async_fn_in_trait,
        reason = "i don't really understand what this is complaining about"
    )]
    async fn receive(&mut self, msg: T, ctl: &mut ReceiveControl<'_, Self>) -> Self::Retval;

    // NOTE: this is not async since it also needs to be called in try_send and such.
    // TODO: should this return a result<(), SendError>? It could, but why?
    /// Can be used to unblock the actor to make sure this is received as soon as possible, which is
    /// handy for termination messages.
    fn pre_send(_aux: &Self::Aux) {}
}

type ErasedDeliverable<A> = Box<dyn Deliverable<A> + Send>;
type ErasedLocalDeliverable<A> = Box<dyn Deliverable<A>>;

pub use scope::{Local, Remote, Scope};
mod scope {
    use std::{marker::PhantomData, rc::Rc};

    use static_assertions::{assert_impl_all, assert_not_impl_any, const_assert_eq};

    pub trait Scope: crate::private::Sealed + 'static {}

    pub struct Local {
        _priv: PhantomData<Rc<()>>,
    }
    impl crate::private::Sealed for Local {}
    impl Scope for Local {}
    assert_not_impl_any!(Local: Send, Sync);
    const_assert_eq!(std::mem::size_of::<Local>(), 0);

    pub struct Remote {
        _priv: (),
    }
    impl crate::private::Sealed for Remote {}
    impl Scope for Remote {}
    assert_impl_all!(Remote: Send, Sync);
    const_assert_eq!(std::mem::size_of::<Remote>(), 0);
}

use adr_core::{AdrCore, AdrRcv, WeakAdrCore};
pub use adr_core::{Reply, ReplyError, SendError, TrySendError};
mod adr_core {
    use super::{
        Actor, CanSendPackage, CanSendTicket, DummyActor, ErasedDeliverable, Id, MailboxSize,
        OneWayTicket, Package, Receive,
    };
    use crate::priority_channel as channel;
    use pin_project::pin_project;
    use static_assertions::assert_impl_all;
    use std::any::Any;
    use std::any::type_name;
    use std::num::NonZeroUsize;

    pub(super) type AdrRcv<A> = channel::Receiver<ErasedDeliverable<A>>;

    pub(super) struct AdrCore<A: Actor> {
        sender: channel::Sender<ErasedDeliverable<A>>,
        id: Id,
        aux: A::Aux,
    }
    assert_impl_all!(AdrCore<DummyActor>: Send);

    impl<A: Actor> Clone for AdrCore<A> {
        fn clone(&self) -> Self {
            Self {
                sender: self.sender.clone(),
                id: self.id,
                aux: self.aux.clone(),
            }
        }
    }

    impl<A: Actor> AdrCore<A> {
        pub fn unbounded(id: Id, aux: A::Aux) -> (Self, AdrRcv<A>) {
            let (snd, rcv) = channel::unbounded();
            (
                Self {
                    sender: snd,
                    id,
                    aux,
                },
                rcv,
            )
        }

        pub fn bounded(id: Id, capacity: NonZeroUsize, aux: A::Aux) -> (Self, AdrRcv<A>) {
            let (snd, rcv) = channel::bounded(capacity);
            (
                Self {
                    sender: snd,
                    id,
                    aux,
                },
                rcv,
            )
        }

        pub fn id(&self) -> Id {
            self.id
        }

        pub fn downgrade(&self) -> WeakAdrCore<A> {
            let weak = self.sender.downgrade_clone();
            WeakAdrCore {
                sender: weak,
                id: self.id,
                aux: self.aux.clone(),
            }
        }

        pub fn is_closed(&self) -> bool {
            self.sender.is_closed()
        }

        pub async fn wait_until_closed(mut self) {
            self.sender.downgrade_and_wait().await
        }

        pub(crate) fn is_implicitly_closed(&self) -> bool {
            self.sender.is_implicitly_closed()
        }

        pub fn is_dead(&self) -> bool {
            self.sender.receiver_count() == 0
        }

        pub fn mailbox_size(&self) -> MailboxSize {
            self.sender
                .capacity()
                .map_or(MailboxSize::Unbounded, MailboxSize::Bounded)
        }

        pub fn num_queued(&self) -> usize {
            self.sender.len()
        }

        #[expect(dead_code, reason = "maybe used again in the future?")]
        pub fn erased(&self) -> ErasedAdr
        where
            A: 'static,
        {
            ErasedAdr {
                _inner: Box::new(self.sender.clone()),
            }
        }

        pub async fn send_ticket<S, T>(&self, msg: T) -> Result<(), SendError>
        where
            A: Receive<T>,
            S: CanSendTicket<A, T>,
        {
            tracing::trace!(
                to.type = type_name::<A>(),
                to.id = self.id,
                msg = type_name::<T>(),
                prio = ?A::PRIORITY,
                "Send message"
            );
            A::pre_send(&self.aux);
            let ticket = OneWayTicket { msg };
            let erased = S::erase_ticket(ticket);
            self.sender.send(A::PRIORITY, erased).await?;
            Ok(())
        }

        pub async fn send_package<S, T>(&self, msg: T) -> Result<Reply<A::Retval>, SendError>
        where
            A: Receive<T>,
            S: CanSendPackage<A, T>,
        {
            tracing::trace!(
                to.type = type_name::<A>(),
                to.id = self.id,
                msg = type_name::<T>(),
                return = type_name::<A::Retval>(),
                prio = ?A::PRIORITY,
                "Send and receive"
            );
            A::pre_send(&self.aux);
            let (returner, ret_rcv) = oneshot::async_channel::<A::Retval>();
            let package = Package { msg, returner };
            let erased = S::erase_package(package);
            self.sender.send(A::PRIORITY, erased).await?;
            Ok(Reply { recv: ret_rcv })
        }

        pub fn try_send_ticket<S, T>(&self, msg: T) -> Result<(), TrySendError>
        where
            A: Receive<T>,
            S: CanSendTicket<A, T>,
        {
            tracing::trace!(
                to.type = type_name::<A>(),
                to.id = self.id,
                msg = type_name::<T>(),
                prio = ?A::PRIORITY,
                "Try send message"
            );
            A::pre_send(&self.aux);
            let ticket = OneWayTicket { msg };
            let erased = S::erase_ticket(ticket);
            self.sender.try_send(A::PRIORITY, erased)?;
            Ok(())
        }

        pub fn send_blocking_ticket<S, T>(&self, msg: T) -> Result<(), SendError>
        where
            A: Receive<T>,
            S: CanSendTicket<A, T>,
        {
            tracing::trace!(
                to.type = type_name::<A>(),
                to.id = self.id,
                msg = type_name::<T>(),
                "Send blocking message"
            );
            A::pre_send(&self.aux);
            let ticket = OneWayTicket { msg };
            let erased = S::erase_ticket(ticket);
            self.sender.send_blocking(A::PRIORITY, erased)?;
            Ok(())
        }
    }

    pub(super) struct WeakAdrCore<A: Actor> {
        // TODO:
        sender: channel::Sender<ErasedDeliverable<A>>,
        id: Id,
        aux: A::Aux,
    }
    assert_impl_all!(WeakAdrCore<DummyActor>: Send);

    impl<A: Actor> Clone for WeakAdrCore<A> {
        fn clone(&self) -> Self {
            Self {
                sender: self.sender.clone(),
                id: self.id,
                aux: self.aux.clone(),
            }
        }
    }

    impl<A: Actor> WeakAdrCore<A> {
        pub fn upgrade(&self) -> AdrCore<A> {
            let snd = self.sender.upgrade_clone();
            AdrCore {
                sender: snd,
                id: self.id,
                aux: self.aux.clone(),
            }
        }

        pub fn id(&self) -> Id {
            self.id
        }

        pub fn is_dead(&self) -> bool {
            self.sender.receiver_count() == 0
        }

        pub(crate) fn close(&self) -> bool {
            self.sender.close()
        }

        pub async fn wait_until_closed(&self) {
            // TODO:
            todo!()
        }
    }

    pub(super) struct ErasedAdr {
        _inner: Box<dyn Any + Send>,
    }

    #[derive(Debug, derive_more::Display, derive_more::Error)]
    #[display("Could not send message, actor dead :(")]
    // TODO: make these send errors return the value that was attempted to be sent? It's difficult to
    // get them back since they are erased in a Box, but it should be possible to downcast them back i
    // think.
    // TODO: It would be cool if it was possible to match every send with a receive to make sure
    // there is zero data loss by dropping a queue with data in it.
    // TODO: it could also be a possibility to implement a draining iterator on my new
    // priority_queue that a sender could use to restore lost messages when the actor has died?
    pub struct SendError;

    impl<T> From<channel::SendError<T>> for SendError {
        fn from(_value: channel::SendError<T>) -> Self {
            SendError
        }
    }

    #[cfg(test)]
    impl<T> From<async_channel::SendError<T>> for SendError {
        fn from(_value: async_channel::SendError<T>) -> Self {
            SendError
        }
    }

    #[derive(Debug, derive_more::Display, derive_more::Error)]
    pub enum TrySendError {
        #[display("Could not send message, mailbox full")]
        Full,
        #[display("Could not send message, actor dead :(")]
        Closed,
    }

    impl<T> From<channel::TrySendError<T>> for TrySendError {
        fn from(value: channel::TrySendError<T>) -> Self {
            match value {
                channel::TrySendError::Full(_) => TrySendError::Full,
                channel::TrySendError::Closed(_) => TrySendError::Closed,
            }
        }
    }

    #[cfg(test)]
    impl<T> From<async_channel::TrySendError<T>> for TrySendError {
        fn from(value: async_channel::TrySendError<T>) -> Self {
            match value {
                async_channel::TrySendError::Full(_) => TrySendError::Full,
                async_channel::TrySendError::Closed(_) => TrySendError::Closed,
            }
        }
    }

    #[derive(Debug, derive_more::Display, derive_more::Error)]
    #[display("Could not receive reply, actor dead :(")]
    pub struct ReplyError;

    #[must_use = "this does nothing unless polled"]
    #[pin_project]
    pub struct Reply<R> {
        #[pin]
        recv: oneshot::AsyncReceiver<R>,
    }

    impl<R> Future for Reply<R> {
        type Output = Result<R, ReplyError>;

        fn poll(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Self::Output> {
            let this = self.project();
            let reply = std::task::ready!(this.recv.poll(cx));
            std::task::Poll::Ready(reply.map_err(|_| ReplyError))
        }
    }
}

pub struct GenericAddress<A: Actor, S: Scope> {
    core: AdrCore<A>,
    status: ExitRecv<actor_error!(A)>,
    _scope: PhantomData<S>,
}

pub type Address<A> = GenericAddress<A, Local>;
assert_not_impl_any!(Address<DummyActor>: Send, Sync);

pub type RemoteAddress<A> = GenericAddress<A, Remote>;
assert_impl_all!(RemoteAddress<DummyActor>: Send, Sync);

pub struct GenericWeakAddress<A: Actor, S: Scope> {
    core: WeakAdrCore<A>,
    status: ExitRecv<actor_error!(A)>,
    _scope: PhantomData<S>,
}

pub type WeakAddress<A> = GenericWeakAddress<A, Local>;
assert_not_impl_any!(WeakAddress<DummyActor>: Send, Sync);

pub type RemoteWeakAddress<A> = GenericWeakAddress<A, Remote>;
assert_impl_all!(RemoteWeakAddress<DummyActor>: Send, Sync);

impl<A: Actor, S: Scope> Clone for GenericAddress<A, S> {
    fn clone(&self) -> Self {
        let c = self.core.clone();
        let b = self.status.clone();
        // SAFETY: this gets the same scope as the original
        unsafe { Self::new(c, b) }
    }
}

impl<A: Actor, S: Scope> Clone for GenericWeakAddress<A, S> {
    fn clone(&self) -> Self {
        let c = self.core.clone();
        let b = self.status.clone();
        // SAFETY: this gets the same scope as the original
        unsafe { Self::new(c, b) }
    }
}

impl<A: Actor, S: Scope> GenericAddress<A, S> {
    // SAFETY: this is unsafe because it's not safe to create a local address from a remote one,
    // which would enable !Send data to change threads.
    unsafe fn new(core: AdrCore<A>, status: ExitRecv<actor_error!(A)>) -> Self {
        Self {
            core,
            status,
            _scope: PhantomData,
        }
    }

    pub fn id(&self) -> Id {
        self.core.id()
    }

    pub fn mailbox_size(&self) -> MailboxSize {
        self.core.mailbox_size()
    }

    pub fn num_queued(&self) -> usize {
        self.core.num_queued()
    }

    pub fn downgrade(&self) -> GenericWeakAddress<A, S> {
        let c = self.core.downgrade();
        let b = self.status.clone();
        // SAFETY: this gets the same scope as the original
        unsafe { GenericWeakAddress::new(c, b) }
    }

    /// Can't send any more messages, but the actor might still be alive
    pub fn is_closed(&self) -> bool {
        self.core.is_closed()
    }

    pub(crate) fn is_implicitly_closed(&self) -> bool {
        self.core.is_implicitly_closed()
    }

    /// The actor is dead
    pub fn is_dead(&self) -> bool {
        self.core.is_dead()
    }

    /// Wait for the actor to die.
    pub async fn join(self) -> Result<(), JoinError<actor_error!(A)>>
    where
        actor_error!(A): Clone,
    {
        let mut weak = self.downgrade();
        drop(self);
        weak.join().await
    }

    /// Wait for the actor to die.
    pub async fn join_steal(self) -> Result<(), JoinError<actor_error!(A)>> {
        let mut weak = self.downgrade();
        drop(self);
        weak.join_steal().await
    }

    pub async fn join_report(self) -> Result<(), Report<JoinError, Mutable>>
    where
        actor_error!(A): IntoReportCollection<SendSync> + Clone,
    {
        let mut weak = self.downgrade();
        drop(self);
        weak.join_report().await
    }

    pub fn try_join(&self) -> Result<(), TryJoinError<actor_error!(A)>>
    where
        actor_error!(A): Clone,
    {
        self.downgrade().try_join()
    }

    pub fn try_join_steal(&self) -> Result<(), TryJoinError<actor_error!(A)>> {
        self.downgrade().try_join_steal()
    }

    pub fn try_join_report(&self) -> Result<(), Report<TryJoinError, Mutable>>
    where
        actor_error!(A): IntoReportCollection<SendSync> + Clone,
    {
        self.downgrade().try_join_report()
    }

    /// Wait for the actor to initialize. Returns true if it is up and running, false if it exited
    /// for any reason.
    pub async fn initialized(&mut self) -> bool {
        loop {
            match *self.status.borrow() {
                State::Initializing => (),
                State::Running => return !self.is_dead(),
                State::Failed(_) | State::Exited => return false,
            }

            if self.status.changed().await.is_err() {
                debug_assert!(self.is_dead(), "this must have dropped as well");
                return false;
            }
        }
    }
}

impl<A: Actor, S: Scope> GenericWeakAddress<A, S> {
    // SAFETY: this is unsafe because it's not safe to create a local address from a remote one,
    // which would enable !Send data change threads.
    unsafe fn new(core: WeakAdrCore<A>, status: ExitRecv<actor_error!(A)>) -> Self {
        Self {
            core,
            status,
            _scope: PhantomData,
        }
    }

    pub fn id(&self) -> Id {
        self.core.id()
    }

    pub fn upgrade(&self) -> GenericAddress<A, S> {
        let sender = self.core.upgrade();
        let b = self.status.clone();
        // SAFETY: this gets the same scope as the original
        unsafe { GenericAddress::new(sender, b) }
    }

    pub(crate) fn close(&self) -> bool {
        self.core.close()
    }

    /// The actor is dead
    pub fn is_dead(&self) -> bool {
        self.core.is_dead()
    }

    /// Wait for the actor to die.
    pub async fn join(&mut self) -> Result<(), JoinError<actor_error!(A)>>
    where
        actor_error!(A): Clone,
    {
        self.join_with_strategy(|opt| opt.as_mut().cloned()).await
    }

    pub async fn join_steal(&mut self) -> Result<(), JoinError<actor_error!(A)>> {
        self.join_with_strategy(Option::take).await
    }

    pub async fn join_report(&mut self) -> Result<(), Report<JoinError, Mutable>>
    where
        // RANT: the documentation recommends using Into<ReportCollection> instead and says that
        // IntoReportCollection is more for internal usage, but the trait can convert from more
        // types than Into can, like a single Report into a one element collection, so i have to use
        // this "internal" trait to not miss out. It also seems like i got lucky here, since
        // IntoReport is more strict than Into<Report>, it can't for example convert an arbitrary C
        // into Dynamic just from the types, an into_dynamic is needed. But here in this case, the
        // context isn't restricted to a specific type, it is arbitrary, which is fine since it is
        // swallowed in .context(). I hope that more From implemenentations on ReportCollection are
        // added in the future. rootcause=0.13.0
        actor_error!(A): IntoReportCollection<SendSync> + Clone,
    {
        self.join().await.map_err(|je| {
            match je {
                JoinError::Panicked => {
                    // RANT: it wasn't possible to use the macro here for some reason! It refused to
                    // understand that it should try to use T.
                    Report::new_custom::<rootcause::handlers::Display>(JoinError::<()>::Panicked)
                }
                JoinError::Stolen => {
                    Report::new_custom::<rootcause::handlers::Display>(JoinError::<()>::Stolen)
                }
                JoinError::Exited { source } => {
                    let col: ReportCollection<_, _> = source.into_report_collection();
                    col.context(JoinError::Exited { source: () })
                }
            }
            .attach(format!("while joining on actor id={}", self.core.id()))
            .attach_span()
        })
    }

    #[expect(clippy::type_complexity, reason = "you can be complex!")]
    async fn join_with_strategy(
        &mut self,
        strategy: fn(&mut Option<actor_error!(A)>) -> Option<actor_error!(A)>,
    ) -> Result<(), JoinError<actor_error!(A)>> {
        let mut dead = false;
        loop {
            match &*self.status.borrow() {
                // NOTE: this panic detection is not perfect, since the actor could panic in other
                // states than these. But this is the best that can be done by only looking at the
                // watch. I don't feel like it is worth it to include a Heart/rune or something to
                // detect whether any drop or watch::send panicked.
                State::Initializing | State::Running if dead => return Err(JoinError::Panicked),
                State::Initializing | State::Running => (),
                State::Failed(e) => {
                    let mut guard = e.lock().unwrap();
                    let err = strategy(&mut guard);

                    return if let Some(err) = err {
                        Err(JoinError::Exited { source: err })
                    } else {
                        Err(JoinError::Stolen)
                    };
                }
                State::Exited => return Ok(()),
            }
            dead = self.status.changed().await.is_err();
        }
    }

    pub fn try_join(&self) -> Result<(), TryJoinError<actor_error!(A)>>
    where
        actor_error!(A): Clone,
    {
        self.try_join_with_strategy(|opt| opt.as_mut().cloned())
    }

    pub fn try_join_steal(&self) -> Result<(), TryJoinError<actor_error!(A)>> {
        self.try_join_with_strategy(Option::take)
    }

    pub fn try_join_report(&self) -> Result<(), Report<TryJoinError, Mutable>>
    where
        actor_error!(A): IntoReportCollection<SendSync> + Clone,
    {
        self.try_join().map_err(|je| {
            match je {
                TryJoinError::Panicked => {
                    // RANT: it wasn't possible to use the macro here for some reason! It refused to
                    // understand that it should try to use T.
                    Report::new_custom::<rootcause::handlers::Display>(TryJoinError::<()>::Panicked)
                }
                TryJoinError::Stolen => {
                    Report::new_custom::<rootcause::handlers::Display>(TryJoinError::<()>::Stolen)
                }
                TryJoinError::StillAlive => Report::new_custom::<rootcause::handlers::Display>(
                    TryJoinError::<()>::StillAlive,
                ),
                TryJoinError::Exited { source } => {
                    let col: ReportCollection<_, _> = source.into_report_collection();
                    col.context(TryJoinError::Exited { source: () })
                }
            }
            .attach(format!("while try-joining on actor {}", self.core.id()))
            .attach_span()
        })
    }

    #[expect(clippy::type_complexity, reason = "you can be complex!")]
    fn try_join_with_strategy(
        &self,
        strategy: fn(&mut Option<actor_error!(A)>) -> Option<actor_error!(A)>,
    ) -> Result<(), TryJoinError<actor_error!(A)>> {
        // XXX: if dead is true, then status has its final value, so if it is still reporting
        // running, then a panic occurred.
        let dead = self.core.is_dead();
        match &*self.status.borrow() {
            // NOTE: this panic detection is not perfect, since the actor could panic in other
            // states than these. But this is the best that can be done by only looking at the
            // watch. I don't feel like it is worth it to include a Heart/rune or something to
            // detect whether any drop or watch::send panicked.
            State::Initializing | State::Running if dead => Err(TryJoinError::Panicked),
            State::Initializing | State::Running => Err(TryJoinError::StillAlive),
            State::Failed(e) => {
                let mut guard = e.lock().unwrap();
                let err = strategy(&mut guard);

                if let Some(err) = err {
                    Err(TryJoinError::Exited { source: err })
                } else {
                    Err(TryJoinError::Stolen)
                }
            }
            State::Exited => Ok(()),
        }
    }
    pub(crate) fn take_error(&self) -> Option<actor_error!(A)> {
        match &*self.status.borrow() {
            State::Initializing | State::Running | State::Exited => None,
            State::Failed(e) => e.lock().unwrap().take(),
        }
    }
}

impl<A: Actor> Address<A> {
    // NOTE: it is possible to create a remote address that itself isn't Send, for example if the
    // A::Error isn't Send. This is on purpose.
    pub fn remote(&self) -> RemoteAddress<A> {
        let c = self.core.clone();
        let b = self.status.clone();
        // SAFETY: It's safe to go from a local address to a remote one, but not the other way
        // around, since a remote address can only send data that is Send.
        unsafe { RemoteAddress::new(c, b) }
    }
}

impl<A: Actor> WeakAddress<A> {
    pub fn remote(&self) -> RemoteWeakAddress<A> {
        let c = self.core.clone();
        let b = self.status.clone();
        // SAFETY: It's safe to go from a local address to a remote one, but not the other way
        // around, since a remote address can only send data that is Send.
        unsafe { RemoteWeakAddress::new(c, b) }
    }
}

#[expect(
    private_bounds,
    reason = "the private trait and all types it is using should be private"
)]
// NOTE: using do_not_recommend and on_unimplemented would hide the actual reason a value couldn't
// be sent, so those are not used anymore, even though the private part is exposed
pub trait CanSendPackage<A, T>: CanSendPackagePriv<A, T> {}
impl<A, T, X> CanSendPackage<A, T> for X where X: CanSendPackagePriv<A, T> {}

trait CanSendPackagePriv<A, T>: Scope {
    fn erase_package(p: Package<T, A::Retval>) -> ErasedDeliverable<A>
    where
        A: Receive<T>;
}

impl<A, T> CanSendPackagePriv<A, T> for Remote
where
    T: Send + 'static,
    A: Receive<T>,
    A::Retval: Send,
{
    fn erase_package(p: Package<T, A::Retval>) -> ErasedDeliverable<A> {
        Box::new(p)
    }
}

impl<A, T> CanSendPackagePriv<A, T> for Local
where
    A: Receive<T>,
    T: 'static,
{
    fn erase_package(p: Package<T, A::Retval>) -> ErasedDeliverable<A> {
        // SAFETY: one of these can only be sent by a local address, which means the sender has
        // never left the current thread, which means it's safe to send non-send data on it.
        Box::new(unsafe { UnsafeSendWrapper::new(p) })
    }
}

#[expect(
    private_bounds,
    reason = "the private trait and all types it is using should be private"
)]
// NOTE: using do_not_recommend and on_unimplemented would hide the actual reason a value couldn't
// be sent, so those are not used anymore, even though the private part is exposed
pub trait CanSendTicket<A, T>: CanSendTicketPriv<A, T> {}
impl<A, T, X> CanSendTicket<A, T> for X where X: CanSendTicketPriv<A, T> {}

trait CanSendTicketPriv<A, T>: Scope {
    fn erase_ticket(t: OneWayTicket<T>) -> ErasedDeliverable<A>
    where
        A: Receive<T>;
}

impl<A, T> CanSendTicketPriv<A, T> for Remote
where
    T: Send + 'static,
    A: Receive<T>,
{
    fn erase_ticket(t: OneWayTicket<T>) -> ErasedDeliverable<A> {
        Box::new(t)
    }
}

impl<A, T> CanSendTicketPriv<A, T> for Local
where
    A: Receive<T>,
    T: 'static,
{
    fn erase_ticket(t: OneWayTicket<T>) -> ErasedDeliverable<A> {
        // SAFETY: one of these can only be sent by a local address, which means the sender has
        // never left the current thread, which means it's safe to send non-send data on it.
        Box::new(unsafe { UnsafeSendWrapper::new(t) })
    }
}

trait Deliverable<A: Actor> {
    fn deliver<'a>(
        self: Box<Self>,
        actor: &'a mut A,
        ctl: &'a mut BaseControl<A>,
    ) -> LocalBoxFuture<'a, ()>;
}

mod unsafe_wrapper {
    #[cfg(debug_assertions)]
    use std::thread;

    #[cfg_attr(not(debug_assertions), repr(transparent))]
    pub struct UnsafeSendWrapper<D> {
        inner: D,
        #[cfg(debug_assertions)]
        origin_thread: thread::ThreadId,
    }

    // SAFETY: the new function is unsafe, so the caller is responsible for safety
    unsafe impl<D> Send for UnsafeSendWrapper<D> {}

    impl<D> UnsafeSendWrapper<D> {
        // SAFETY: This makes !Send data appear as Send, so care should be taken to make sure this
        // value doesn't change threads.
        pub unsafe fn new(data: D) -> Self {
            Self {
                inner: data,
                #[cfg(debug_assertions)]
                origin_thread: thread::current().id(),
            }
        }

        #[cfg_attr(
            debug_assertions,
            expect(
                clippy::boxed_local,
                reason = "complains on the debug variant, but is needed on the release variant"
            )
        )]
        pub fn into_boxed_inner(self: Box<Self>) -> Box<D> {
            cfg_select! {
                debug_assertions => {
                    Box::new(self.inner)
                }
                _ => {
                    let raw = Box::into_raw(self);
                    let inner_raw = raw as *mut D;
                    // SAFETY: the wrapper is repr(transparent), so its guaranteed to have the same size and
                    // alignment, making this cast safe.
                    unsafe { Box::from_raw(inner_raw) }
                }
            }
        }

        #[expect(dead_code, reason = "not used yet")]
        pub fn inner(&self) -> &D {
            #[cfg(debug_assertions)]
            assert_eq!(
                thread::current().id(),
                self.origin_thread,
                "Value was sent to another thread"
            );
            &self.inner
        }
    }
}

impl<A, D> Deliverable<A> for UnsafeSendWrapper<D>
where
    A: Actor,
    D: Deliverable<A>,
{
    fn deliver<'a>(
        self: Box<Self>,
        actor: &'a mut A,
        ctl: &'a mut BaseControl<A>,
    ) -> LocalBoxFuture<'a, ()> {
        let inner_box = self.into_boxed_inner();
        inner_box.deliver(actor, ctl)
    }
}

struct Package<T, R> {
    msg: T,
    returner: oneshot::Sender<R>,
}

impl<A, T> Deliverable<A> for Package<T, A::Retval>
where
    A: Receive<T>,
    T: 'static,
{
    fn deliver<'a>(
        self: Box<Self>,
        actor: &'a mut A,
        ctl: &'a mut BaseControl<A>,
    ) -> LocalBoxFuture<'a, ()> {
        async move {
            trace!(
                msg = type_name::<T>(),
                return = type_name::<A::Retval>(),
                "Received message"
            );
            let ret = actor.receive(self.msg, &mut ReceiveControl::new(ctl)).await;
            let _: Result<_, _> = self.returner.send(ret);
        }
        .instrument(debug_span!("snd_rcv"))
        .boxed_local()
    }
}

struct OneWayTicket<T> {
    msg: T,
}

impl<T, A> Deliverable<A> for OneWayTicket<T>
where
    A: Receive<T>,
    T: 'static,
{
    fn deliver<'a>(
        self: Box<Self>,
        actor: &'a mut A,
        ctl: &'a mut BaseControl<A>,
    ) -> LocalBoxFuture<'a, ()> {
        async move {
            trace!(msg = type_name::<T>(), "Received message");
            let _ret = actor.receive(self.msg, &mut ReceiveControl::new(ctl)).await;
        }
        .instrument(debug_span!("oneway"))
        .boxed_local()
    }
}

impl<A: Actor> Deliverable<A> for () {
    fn deliver<'a>(
        self: Box<Self>,
        _actor: &'a mut A,
        _ctl: &'a mut BaseControl<A>,
    ) -> LocalBoxFuture<'a, ()> {
        // NOTE: I don't like that this is allocating something that doesn't do anything
        async {}.boxed_local()
    }
}

use bg_job::BoxedJob;
pub mod bg_job {
    use super::*;
    use crate::deferred_span::DeferredSpanMethods;
    use blocking::Unblock;

    #[expect(
        private_bounds,
        reason = "the private trait and all types it is using should be private"
    )]
    pub trait JobStarter<A: Actor>: JobStarterPriv<A> {}

    pub(super) trait JobStarterPriv<A: Actor> {
        fn add_bg_job(&mut self, job: BoxedJob<A>);
        fn actor_span(&self) -> Span;
    }

    impl<T, A: Actor> JobStarter<A> for T where T: JobStarterPriv<A> {}

    pub(super) type BoxedJob<A> = LocalBoxFuture<'static, ErasedLocalDeliverable<A>>;

    pub struct Skip {
        _priv: (),
    }

    pub struct NonSkip<S> {
        inner: S,
    }

    impl Skip {
        fn new() -> Self {
            Self { _priv: () }
        }
    }

    // TODO: it's very annoying/difficult to pass a job around in different function calls and such.
    // Rust doesn't have auto for return values, so an impl Trait is the closest alternative. Create
    // something like that? It is possible to use impl Train in type parameters, like Job<'_, impl
    // Future<Output = ()>>, but that is cumbersome to write everywhere, but impl Trait in type
    // aliases is unstable, which i think would be the perfect solution
    // https://github.com/rust-lang/rust/issues/63063. It should be possible to provide a method
    // alongside start that turns the job into a future that can be given to Control, but I don't
    // think i want to expose those implementation details.
    #[must_use = "the job must be started to do anything"]
    pub struct Job<'a, F, S = Skip> {
        future: F,
        sync: S,
        span: DeferredSpan<'a>,
    }

    impl<'a, F> Job<'a, F, Skip> {
        pub fn new(future: F) -> Self {
            Self {
                future,
                sync: Skip::new(),
                span: DeferredSpan::none(),
            }
        }

        pub fn then<S, A, O>(self, sync: S) -> Job<'a, F, NonSkip<S>>
        where
            // HACK: this is needed to workaround passing async |...| {} to the then function. I
            // honestly don't really understand why this is needed, something about closure being
            // early-binding and functions being late-binding.
            // https://github.com/rust-lang/rust/issues/70263 .This shouldn't actually be necessary,
            // but adding this here solves an annoying HRTB early-bind vs late-bind of lifetimes
            // when actually calling start on this job. I don't understand how this actually helps
            // the compiler, but it removes the error message about the closure not being general
            // enough.
            S: AsyncFnOnce(&mut A, &mut JobControl<'_, A>, O),
        {
            Job {
                future: self.future,
                sync: NonSkip { inner: sync },
                span: self.span,
            }
        }
    }

    impl<'a, F> Job<'a, Unblock<F>, Skip> {
        pub fn new_blocking(func: F) -> Self {
            Self::new(Unblock::new(func))
        }
    }

    impl<'a, F, S> Job<'a, F, S> {
        pub fn instrument(mut self, span: DeferredSpan<'a>) -> Self {
            self.span = span;
            self
        }
    }

    impl<'a, F, S> Job<'a, F, NonSkip<S>> {
        pub fn start<A, O>(self, ctl: &mut dyn JobStarter<A>)
        where
            F: Future<Output = O> + 'static,
            S: AsyncFnOnce(&mut A, &mut JobControl<'_, A>, O) + 'static,
            A: Actor,
            O: 'static,
        {
            let span = self.span.create_or(ctl.actor_span());
            let fut = {
                let span = span.clone();
                async move {
                    tracing::trace!("Job started");
                    let output = self.future.await;
                    tracing::trace!("Job future done, sending sync point");
                    let deliv = SyncPointDeliv {
                        span,
                        output,
                        sync: self.sync.inner,
                    };
                    let erased: ErasedLocalDeliverable<A> = Box::new(deliv);
                    erased
                }
            }
            // HACK: if the deferred span is disabled, then this future will be instrumentet with
            // the actor_span, which is technically redundant since this future will be polled in a
            // context where the actor_span is the current span, or at least it should be. I will
            // leave this as is, fewer special cases to think about.
            .instrument(span)
            .boxed_local();

            ctl.add_bg_job(fut);
        }
    }

    impl<'a, F> Job<'a, F, Skip> {
        pub fn start<A>(self, ctl: &mut dyn JobStarter<A>)
        where
            F: Future<Output = ()> + 'static,
            A: Actor,
        {
            let span = self.span.create_or(ctl.actor_span());
            let fut = async {
                tracing::trace!("Job started");
                let output: () = self.future.await;
                tracing::trace!("Job future done, no sync point");
                // NOTE: () is a zero-sized type, so the box is not actually allocating anything
                let erased: ErasedLocalDeliverable<A> = Box::new(output);
                erased
            }
            // HACK: if the deferred span is disabled, then this future will be instrumentet with
            // the actor_span, which is technically redundant since this future will be polled in a
            // context where the actor_span is the current span, or at least it should be. I will
            // leave this as is, fewer special cases to think about.
            .instrument(span)
            .boxed_local();

            ctl.add_bg_job(fut);
        }
    }

    struct SyncPointDeliv<O, F> {
        span: Span,
        output: O,
        sync: F,
    }

    impl<O, F, A> Deliverable<A> for SyncPointDeliv<O, F>
    where
        A: Actor,
        F: AsyncFnOnce(&mut A, &mut JobControl<'_, A>, O) + 'static,
        O: 'static,
    {
        fn deliver<'a>(
            self: Box<Self>,
            actor: &'a mut A,
            ctl: &'a mut BaseControl<A>,
        ) -> LocalBoxFuture<'a, ()> {
            let Self { span, output, sync } = *self;
            async {
                tracing::trace!("Job sync point started");
                sync(actor, &mut JobControl::new(ctl), output).await;
                tracing::trace!("Job sync point done");
            }
            .instrument(span)
            .boxed_local()
        }
    }

    #[cfg(test)]
    mod tests {
        use crate::test_utils::{assert_parent_span, assert_span};

        use super::*;

        #[test]
        fn the_jobs_actually_run() {
            struct Alice {
                snd: SecretAddress<i32>,
            }
            self_hatched!(Alice, "alice");
            impl Actor for Alice {
                type Corpse = NoError;
                type Aux = ();

                async fn enter(&mut self, ctl: &mut EnterControl<'_, Self>) {
                    Job::new(async {
                        assert_span("double");
                        assert_parent_span("alice");
                        tracing::info!("Producing the value");
                        5
                    })
                    .then(async |act: &mut Self, _ctl, out| {
                        assert_span("double");
                        assert_parent_span("alice");
                        tracing::info!("Sending from the actor");
                        act.snd.send(out).await.unwrap()
                    })
                    .instrument(crate::deferred_info_span!("double"))
                    .start(ctl);

                    Job::new({
                        let snd = self.snd.clone();
                        async move {
                            assert_span("single");
                            assert_parent_span("alice");
                            tracing::info!("Sending from the job");
                            snd.send(5).await.unwrap()
                        }
                    })
                    .instrument(crate::deferred_info_span!("single"))
                    .start(ctl);

                    Job::new({
                        let snd = self.snd.clone();
                        async move {
                            assert_span("alice");
                            tracing::info!("Sending from the non-instrumented job");
                            snd.send(5).await.unwrap()
                        }
                    })
                    .start(ctl);
                }
            }

            let main_stage = Stage::new();
            let (snd, rcv) = SecretAddress::new_channel();
            main_stage.summon(Alice { snd });

            main_stage.assert_plays_within(100);

            let messages = rcv
                .collect::<Vec<_>>()
                .now_or_never()
                .expect("this should be ready");

            assert_eq!(messages, vec![5, 5, 5]);
        }
    }
}

impl<A: Actor, S: Scope> GenericAddress<A, S> {
    pub async fn send_receive<T>(&self, msg: T) -> Result<Reply<A::Retval>, SendError>
    where
        A: Receive<T>,
        S: CanSendPackage<A, T>,
    {
        self.core.send_package::<S, T>(msg).await
    }

    pub async fn send<T>(&self, msg: T) -> Result<(), SendError>
    where
        A: Receive<T>,
        S: CanSendTicket<A, T>,
    {
        self.core.send_ticket::<S, T>(msg).await
    }

    pub fn try_send<T>(&self, msg: T) -> Result<(), TrySendError>
    where
        A: Receive<T>,
        S: CanSendTicket<A, T>,
    {
        self.core.try_send_ticket::<S, T>(msg)
    }

    pub fn send_blocking<T>(&self, msg: T) -> Result<(), SendError>
    where
        A: Receive<T>,
        S: CanSendTicket<A, T>,
    {
        self.core.send_blocking_ticket::<S, T>(msg)
    }
}

pub use secret_adr::{Multi, SecretAddress, WeakSecretAddress};
mod secret_adr {
    use super::{
        Actor, AdrCore, CanSendTicket, GenericAddress, Receive, Scope, SendError, TrySendError,
        UnsafeSendWrapper, WeakAdrCore,
    };
    use futures_core::future::LocalBoxFuture;
    use futures_util::FutureExt;
    use static_assertions::{assert_impl_all, assert_not_impl_any};
    use std::{marker::PhantomData, rc::Rc};

    // TODO: will the T type_name get included somewhere in the debug output?
    #[derive(derive_more::Debug)]
    pub struct SecretAddress<T> {
        #[debug("Box<dyn>")]
        secret: Box<dyn SecretSend<T> + Send>,
        #[debug(skip)]
        _scope: PhantomData<T>,
    }
    assert_not_impl_any!(SecretAddress<Rc<()>>: Send);
    assert_impl_all!(SecretAddress<()>: Send);

    impl<T> Clone for SecretAddress<T> {
        fn clone(&self) -> Self {
            Self {
                secret: self.secret.clone(),
                _scope: self._scope,
            }
        }
    }

    impl<T> SecretAddress<T> {
        pub async fn send(&self, msg: T) -> Result<(), SendError> {
            self.secret.send(msg).await
        }

        pub fn try_send(&self, msg: T) -> Result<(), TrySendError> {
            self.secret.try_send(msg)
        }

        pub fn send_blocking(&self, msg: T) -> Result<(), SendError> {
            self.secret.send_blocking(msg)
        }

        pub fn downgrade(&self) -> WeakSecretAddress<T> {
            WeakSecretAddress {
                secret: self.secret.to_weak_secret_send(),
                _scope: self._scope,
            }
        }

        pub async fn wait_until_closed(self) {
            let weak = self.downgrade();
            drop(self);
            weak.wait_until_closed().await
        }

        #[cfg(test)]
        pub(crate) fn new_channel() -> (Self, async_channel::Receiver<T>)
        where
            T: Send + 'static,
        {
            let (snd, rcv) = async_channel::unbounded();
            let adr = Self {
                secret: Box::new((PhantomData::<super::Remote>, snd)),
                _scope: PhantomData,
            };
            (adr, rcv)
        }
    }

    #[derive(derive_more::Debug)]
    // TODO: will the T type_name get included somewhere in the debug output?
    pub struct WeakSecretAddress<T> {
        #[debug("Box<dyn>")]
        secret: Box<dyn SecretSend<T> + Send>,
        #[debug(skip)]
        _scope: PhantomData<T>,
    }
    assert_not_impl_any!(WeakSecretAddress<Rc<()>>: Send);
    assert_impl_all!(WeakSecretAddress<()>: Send);

    impl<T> Clone for WeakSecretAddress<T> {
        fn clone(&self) -> Self {
            Self {
                secret: self.secret.clone(),
                _scope: self._scope,
            }
        }
    }

    impl<T> WeakSecretAddress<T> {
        pub async fn wait_until_closed(&self) {
            self.secret.wait_until_closed().await
        }
    }

    trait SecretSend<T> {
        // RANT: this can't be a simple async fn, cuz that is not object safe...
        fn send<'a>(&'a self, msg: T) -> LocalBoxFuture<'a, Result<(), SendError>>
        where
            T: 'a;
        fn try_send(&self, msg: T) -> Result<(), TrySendError>;
        fn send_blocking(&self, msg: T) -> Result<(), SendError>;
        fn clone_secret_send(&self) -> Box<dyn SecretSend<T> + Send>;
        fn to_weak_secret_send(&self) -> Box<dyn SecretSend<T> + Send>;
        fn wait_until_closed(&self) -> LocalBoxFuture<'_, ()>;
    }

    impl<A, S, T> SecretSend<T> for (UnsafeSendWrapper<PhantomData<S>>, AdrCore<A>)
    where
        A: Receive<T>,
        S: CanSendTicket<A, T>,
    {
        fn send<'a>(&'a self, msg: T) -> LocalBoxFuture<'a, Result<(), SendError>>
        where
            T: 'a,
        {
            self.1.send_ticket::<S, T>(msg).boxed_local()
        }

        fn clone_secret_send(&self) -> Box<dyn SecretSend<T> + Send> {
            let core = self.1.clone();
            // SAFETY: the scope already was in a wrapper, this is just a copy
            let scope = unsafe { UnsafeSendWrapper::new(PhantomData::<S>) };
            let copy: Self = (scope, core);
            Box::new(copy)
        }

        fn try_send(&self, msg: T) -> Result<(), TrySendError> {
            self.1.try_send_ticket::<S, T>(msg)
        }

        fn send_blocking(&self, msg: T) -> Result<(), SendError> {
            self.1.send_blocking_ticket::<S, T>(msg)
        }

        fn to_weak_secret_send(&self) -> Box<dyn SecretSend<T> + Send> {
            let weak = self.1.downgrade();
            // SAFETY: the scope already was in a wrapper, this is just a copy
            let scope = unsafe { UnsafeSendWrapper::new(PhantomData::<S>) };
            let copy = (scope, weak);
            Box::new(copy)
        }

        fn wait_until_closed(&self) -> LocalBoxFuture<'_, ()> {
            // TODO:
            todo!()
        }
    }

    impl<A, S, T> SecretSend<T> for (UnsafeSendWrapper<PhantomData<S>>, WeakAdrCore<A>)
    where
        A: Receive<T>,
        S: CanSendTicket<A, T>,
    {
        fn send<'a>(&'a self, msg: T) -> LocalBoxFuture<'a, Result<(), SendError>>
        where
            T: 'a,
        {
            // TODO: i don't like that i have to upgrade everytime to send something. I don't know
            // if i like how AdrCore and priority_channel::Sender are divided into two structs. Why
            // can't the weak ones send? Nothing is stopping them?
            async { self.1.upgrade().send_ticket::<S, T>(msg).await }.boxed_local()
        }

        fn clone_secret_send(&self) -> Box<dyn SecretSend<T> + Send> {
            let core = self.1.clone();
            // SAFETY: the scope already was in a wrapper, this is just a copy
            let scope = unsafe { UnsafeSendWrapper::new(PhantomData::<S>) };
            let copy: Self = (scope, core);
            Box::new(copy)
        }

        fn try_send(&self, msg: T) -> Result<(), TrySendError> {
            self.1.upgrade().try_send_ticket::<S, T>(msg)
        }

        fn send_blocking(&self, msg: T) -> Result<(), SendError> {
            self.1.upgrade().send_blocking_ticket::<S, T>(msg)
        }

        fn to_weak_secret_send(&self) -> Box<dyn SecretSend<T> + Send> {
            self.clone_secret_send()
        }

        fn wait_until_closed(&self) -> LocalBoxFuture<'_, ()> {
            self.1.wait_until_closed().boxed_local()
        }
    }

    #[cfg(test)]
    impl<T> SecretSend<T> for (PhantomData<super::Remote>, async_channel::Sender<T>)
    where
        T: Send + 'static,
    {
        fn send<'a>(&'a self, msg: T) -> LocalBoxFuture<'a, Result<(), SendError>>
        where
            T: 'a,
        {
            use futures_util::TryFutureExt;

            self.1.send(msg).map_err(Into::into).boxed_local()
        }

        fn clone_secret_send(&self) -> Box<dyn SecretSend<T> + Send> {
            let clone: Self = (PhantomData, self.1.clone());
            Box::new(clone)
        }

        fn try_send(&self, msg: T) -> Result<(), TrySendError> {
            self.1.try_send(msg).map_err(Into::into)
        }

        fn send_blocking(&self, msg: T) -> Result<(), SendError> {
            self.1.send_blocking(msg).map_err(Into::into)
        }

        fn to_weak_secret_send(&self) -> Box<dyn SecretSend<T> + Send> {
            // TODO:
            todo!()
        }

        fn wait_until_closed(&self) -> LocalBoxFuture<'_, ()> {
            // TODO:
            todo!()
        }
    }

    impl<T> Clone for Box<dyn SecretSend<T> + Send> {
        fn clone(&self) -> Self {
            self.clone_secret_send()
        }
    }

    // TODO: figure out how to generalize this to more than two types.
    pub enum Multi<T1, T2> {
        Left(T1),
        Right(T2),
    }

    // HACK: the extra unit here is just to distinguish it from the other impl
    impl<A, S, T1, T2> SecretSend<Multi<T1, T2>> for (UnsafeSendWrapper<PhantomData<S>>, AdrCore<A>, ())
    where
        A: Receive<T1> + Receive<T2>,
        S: CanSendTicket<A, T1> + CanSendTicket<A, T2>,
    {
        fn send<'a>(&'a self, msg: Multi<T1, T2>) -> LocalBoxFuture<'a, Result<(), SendError>>
        where
            Multi<T1, T2>: 'a,
        {
            match msg {
                Multi::Left(m) => self.1.send_ticket::<S, T1>(m).boxed_local(),
                Multi::Right(m) => self.1.send_ticket::<S, T2>(m).boxed_local(),
            }
        }

        fn try_send(&self, msg: Multi<T1, T2>) -> Result<(), TrySendError> {
            match msg {
                Multi::Left(m) => self.1.try_send_ticket::<S, T1>(m),
                Multi::Right(m) => self.1.try_send_ticket::<S, T2>(m),
            }
        }

        fn send_blocking(&self, msg: Multi<T1, T2>) -> Result<(), SendError> {
            match msg {
                Multi::Left(m) => self.1.send_blocking_ticket::<S, T1>(m),
                Multi::Right(m) => self.1.send_blocking_ticket::<S, T2>(m),
            }
        }

        fn clone_secret_send(&self) -> Box<dyn SecretSend<Multi<T1, T2>> + Send> {
            let core = self.1.clone();
            // SAFETY: the scope already was in a wrapper, this is just a copy
            let scope = unsafe { UnsafeSendWrapper::new(PhantomData::<S>) };
            let copy: Self = (scope, core, ());
            Box::new(copy)
        }

        fn to_weak_secret_send(&self) -> Box<dyn SecretSend<Multi<T1, T2>> + Send> {
            // TODO:
            todo!()
        }

        fn wait_until_closed(&self) -> LocalBoxFuture<'_, ()> {
            // TODO:
            todo!()
        }
    }

    pub type SecretMultiAddress<T1, T2> = SecretAddress<Multi<T1, T2>>;

    impl<T1, T2> SecretMultiAddress<T1, T2> {
        pub async fn send_left(&self, msg: T1) -> Result<(), SendError> {
            self.secret.send(Multi::Left(msg)).await
        }

        pub async fn send_right(&self, msg: T2) -> Result<(), SendError> {
            self.secret.send(Multi::Right(msg)).await
        }

        pub async fn try_send_left(&self, msg: T1) -> Result<(), TrySendError> {
            self.secret.try_send(Multi::Left(msg))
        }

        pub async fn try_send_right(&self, msg: T2) -> Result<(), TrySendError> {
            self.secret.try_send(Multi::Right(msg))
        }

        pub async fn send_blocking_left(&self, msg: T1) -> Result<(), SendError> {
            self.secret.send_blocking(Multi::Left(msg))
        }

        pub async fn send_blocking_right(&self, msg: T2) -> Result<(), SendError> {
            self.secret.send_blocking(Multi::Right(msg))
        }
    }

    impl<A: Actor, S: Scope> GenericAddress<A, S> {
        pub fn secret<T>(&self) -> SecretAddress<T>
        where
            A: Receive<T>,
            S: CanSendTicket<A, T>,
        {
            let core = self.core.clone();
            // SAFETY: It's the phantomdata, i.e. T, that determines if this secret address can be
            // sent between threads or not. For a remote address, only T: Send is safe since the
            // address could, or is going to, change thread, and sending !Send data would not be
            // good in that case. A local address can send T: !Send, since it has never and will
            // never leave the current thread, the secret address will thus never be able to leave
            // the current thread either. It is safe though for a local address to send T: Send data
            // too, but that will make the secret address Send, so the wrapped local address will
            // thus be abe to move to another thread, but that is fine, since a local address can
            // trivially be converted to a remote address, but not the other way around. It's safe
            // to just take the local address and send it to another thread, because that is
            // basically what conversion to remote is.
            let scope = unsafe { UnsafeSendWrapper::new(PhantomData::<S>) };
            SecretAddress {
                secret: Box::new((scope, core)),
                _scope: PhantomData,
            }
        }

        pub fn secret_multi<T1, T2>(&self) -> SecretMultiAddress<T1, T2>
        where
            A: Receive<T1> + Receive<T2>,
            S: CanSendTicket<A, T1> + CanSendTicket<A, T2>,
        {
            let core = self.core.clone();
            // SAFETY: the same reasoning as Self::secret()
            let scope = unsafe { UnsafeSendWrapper::new(PhantomData::<S>) };
            SecretAddress {
                secret: Box::new((scope, core, ())),
                _scope: PhantomData,
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::super::*;

        #[test]
        fn multi_send_can_send_both_halves() {
            #[derive(Debug, Clone, derive_more::Display)]
            #[display("Counted this much {count}")]
            struct Counter {
                count: i32,
            }

            struct Bob {
                counter: i32,
            }
            self_hatched!(Bob, "bob");
            impl Actor for Bob {
                type Corpse = OneError<Counter>;
                type Aux = ();

                async fn leave(self, ctl: &mut LeaveControl<'_, Self>) {
                    ctl.corpse_mut().replace(Counter {
                        count: self.counter,
                    });
                }
            }

            impl Receive<bool> for Bob {
                type Retval = ();

                async fn receive(
                    &mut self,
                    _msg: bool,
                    _ctl: &mut ReceiveControl<'_, Self>,
                ) -> Self::Retval {
                    self.counter += 5;
                }
            }

            impl Receive<i32> for Bob {
                type Retval = ();

                async fn receive(
                    &mut self,
                    _msg: i32,
                    _ctl: &mut ReceiveControl<'_, Self>,
                ) -> Self::Retval {
                    self.counter += 7;
                }
            }

            let main_stage = Stage::new();
            let mut weak_adr = {
                let bob_adr = main_stage.summon(Bob { counter: 0 });
                let multi_adr = bob_adr.secret_multi::<bool, i32>();

                multi_adr
                    .send_left(true)
                    .now_or_never()
                    .expect("the future is ready")
                    .expect("the send succeeded");

                multi_adr
                    .send_right(8)
                    .now_or_never()
                    .expect("the future is ready")
                    .expect("the send succeeded");

                bob_adr.downgrade()
            };

            main_stage.assert_plays_within(10);
            let res = weak_adr
                .join()
                .now_or_never()
                .expect("this should resolve immediately");

            let err = res.expect_err("should have returned an err");
            match err {
                JoinError::Exited {
                    source: Counter { count },
                } => assert_eq!(count, 12),
                e => panic!("returned the wrong thing: {e:?}"),
            }
        }
    }
}

// TODO: use tracing and/or metrics crate to collect how full all mailboxes are and present in some
// way. Could be nice to see where the slow path is, or which actors are slow. Could also be used to
// more easily tweak mail box sizes.
// TODO: in the same vein, it would be nice to have som current status reporting for each actor,
// like if their mailbox is open or not and how many bg_jobs are still running etc. Could be used to
// debug why an actor doesn't close for example.
async fn actor_main<P: Hatchable>(
    rcv: channel::Receiver<ErasedDeliverable<P::Actor>>,
    ctl: BaseControl<P::Actor>,
    egg: P,
    yield_policy: YieldPolicy,
    aux: <P::Actor as Actor>::Aux,
) {
    // XXX: make sure these are dropped in this specific reverse order. This way, if a thread
    // observes that the watch in the control has dropped, then it's guaranteed that it sees the
    // receiver also has dropped, for example. (It seems like async_watch drop/recv and
    // async_channel drop/recv_count are synchronizing correctly between threads). Also, the control
    // needs to be dropped last to make sure the rune that marks this actor as alive to the stage is
    // dropped as late as possible. The actor/egg should be dropped first of these so the actor drop
    // itself is visible to other thread when they see that it is dead.
    let mut ctl = ctl;
    let rcv = rcv;
    let egg = egg;

    tracing::trace!("Actor initializing");

    let Some(mut actor) = try_hatch(&mut ctl, egg, aux).await else {
        return;
    };

    enter(&mut ctl, &mut actor).await;
    main_loop(&mut ctl, &rcv, &mut actor, yield_policy).await;
    leave(&mut ctl, actor).await;

    // XXX: make sure these haven't accidentaly moved. The actor has moved above and will thus get
    // dropped first, as designed. These two also must always be dropped *after* the last state
    // publish, since the Addresses assume that a panic has occurred if it sees these as dropped
    // while the state says the actor is running. It also shouldn't matter if a thread observes
    // these in the middle of them being dropped, i have tried to make the addresses resilient to
    // that, but it doesn't hurt that these are dropped as close together as possible.
    let _ = (&rcv, &ctl);
}

#[instrument(skip_all, name = "hatch")]
async fn try_hatch<P: Hatchable>(
    ctl: &mut BaseControl<P::Actor>,
    egg: P,
    aux: <P::Actor as Actor>::Aux,
) -> Option<P::Actor> {
    let mut pre = HatchControl::new(ctl, aux);
    trace!("Before");
    let hatch_res = egg.hatch(&mut pre).await;
    trace!(is_err = hatch_res.is_err(), "After");

    match hatch_res {
        Ok(actor) => {
            // NOTE: linear types would be great here, i.e. the compiler makes sure this struct is
            // consumed explicitly and not implicitly dropped
            pre.finish();
            Some(actor)
        }
        Err(err) => {
            tracing::trace!("Transitioning to Failed state");
            drop(pre);
            if ctl
                .send_state(State::Failed(Mutex::new(Some(err.into()))))
                .is_err()
            {
                // NOTE: i find it okay here to log an error, since some potentially valuable
                // debugging and crash info disappeared into the aether, this is certainly a
                // mistake.
                tracing::error!(
                    "An actor could'nt hatch due to an error, but there are not addresses left, so the error got dropped"
                );
            }
            None
        }
    }
}

#[instrument(skip_all, name = "enter")]
async fn enter<A: Actor>(ctl: &mut BaseControl<A>, actor: &mut A) {
    trace!("Before");
    actor.enter(&mut EnterControl::new(ctl)).await;
    trace!("After");

    // TODO: should this be sent before or after enter?
    tracing::trace!("Transitioning to running state");
    let _: Result<_, _> = ctl.send_state(State::Running);
}

#[instrument(skip_all, name = "leave")]
async fn leave<A: Actor>(ctl: &mut BaseControl<A>, actor: A) {
    trace!("Before");
    actor.leave(&mut LeaveControl::new(ctl)).await;
    let exit_reason = ctl.take_corpse().into_error();
    // NOTE: this is logged before all runes and stuff have dropped, but whatever
    trace!(is_err = exit_reason.is_some(), "After");

    match exit_reason {
        Some(err) => {
            tracing::trace!("Transitioning to failed state");
            if ctl
                .send_state(State::Failed(Mutex::new(Some(err))))
                .is_err()
            {
                // NOTE: i find it okay here to log an error, since some potentially valuable
                // debugging and crash info disappeared into the aether, this is certainly a
                // mistake.
                tracing::error!(
                    "An actor exited due to an error, but there are not addresses left, so the error got dropped"
                );
            }
        }
        None => {
            tracing::trace!("Transitioning to exited state");
            let _: Result<_, _> = ctl.send_state(State::Exited);
        }
    }
}

async fn main_loop<A: Actor>(
    ctl: &mut BaseControl<A>,
    rcv: &channel::Receiver<ErasedDeliverable<A>>,
    actor: &mut A,
    yield_policy: YieldPolicy,
) {
    enum Event<A: Actor> {
        Msg(ErasedDeliverable<A>),
        BgJob(ErasedLocalDeliverable<A>),
        Eof,
    }
    debug_assert!(
        !rcv.is_implicitly_closed(),
        "it shouldn't have dropped itself before this point"
    );
    let mailbox = rcv
        .stream()
        .map(Event::Msg)
        .chain(stream::once(std::future::ready(Event::Eof)));
    let mut mailbox = pin!(mailbox);
    let mut poll_next = stream::PollNext::default();

    yield_guard(yield_policy, async |guard| {
        loop {
            let mut events =
                stream::select_with_strategy(&mut mailbox, ctl.bg_jobs().map(Event::BgJob), |()| {
                    poll_next.toggle()
                });
            match events.next().await {
                None => {
                    trace!("No more events");
                    break;
                }
                Some(Event::Eof) => {
                    debug_assert!(rcv.is_closed(), "that's why we are here");
                    actor
                        .mailbox_eof(&mut EofControl::new(ctl))
                        .instrument(debug_span!("eof"))
                        .await;
                }
                Some(Event::Msg(_)) if ctl.is_draining_mailbox() => {
                    // TODO: print the type of the message in trace level
                    trace!("Dropping a message");
                }
                Some(Event::Msg(delivery)) => {
                    // NOTE: the deliver method is responsible for logging and adding spans, since
                    // it has the concrete types.
                    delivery.deliver(actor, ctl).await
                }
                Some(Event::BgJob(delivery)) => {
                    // NOTE: the deliver method is responsible for logging and adding spans, since
                    // it has the concrete types.
                    delivery.deliver(actor, ctl).await
                }
            }

            guard.yield_point().await;
        }
    })
    .await;

    debug_assert!(rcv.is_closed(), "can only exit if it has closed");
}

#[derive(Debug, derive_more::Display, derive_more::Error)]
pub enum StageError {
    #[display("{count} actors panicked")]
    ActorPanic { count: u32 },
    #[display("Abruptly interrupted")]
    Interrupted,
}

impl From<PanicError> for StageError {
    fn from(value: PanicError) -> Self {
        Self::ActorPanic {
            count: value.count(),
        }
    }
}

#[derive(Clone)]
pub struct StageCore {
    idgen: IdGenerator,
}
assert_impl_all!(StageCore: Send, Sync);

pub struct Stage {
    ex: Rc<LocalExecutor<'static>>,
    actor_heart: Heart,
    actor_rune: Rune,
    idgen: IdGenerator,
    thread_root_span: Span,
    sig_bomb: Bomb,
    sig_guard: Option<StageGuard>,
}
assert_not_impl_any!(Stage: Send, Sync);

impl Stage {
    pub fn from_core(core: StageCore) -> Self {
        let (actor_heart, actor_rune) = heart::create();
        Self {
            ex: Rc::new(LocalExecutor::new()),
            actor_heart,
            actor_rune,
            sig_bomb: Bomb::new(),
            sig_guard: None,
            idgen: core.idgen,
            thread_root_span: Span::current(),
        }
    }

    pub fn new() -> Self {
        Self::from_core(StageCore {
            idgen: IdGenerator::new(),
        })
    }

    pub fn register_signals(&mut self, signals: impl AsRef<SigRegistry>) {
        assert!(self.sig_guard.is_none()); // TODO: solve this with type state or smth instead?
        let guard = signals.as_ref().register_stage(self.sig_bomb.get_switch());
        self.sig_guard = Some(guard);
    }

    pub fn core(&self) -> StageCore {
        StageCore {
            idgen: self.idgen.clone(),
        }
    }

    pub fn fork<F, T>(&self, name: impl Into<String>, func: F) -> std::thread::JoinHandle<T>
    where
        F: FnOnce(Stage) -> T + Send + 'static,
        T: Send + 'static,
    {
        let core = self.core();
        crate::utils::spawn(name, move || {
            let stage = Stage::from_core(core);
            func(stage)
        })
    }

    fn actor_builder<P: Hatchable>(&self) -> ActorBuilder<P> {
        ActorBuilder::new(
            Rc::clone(&self.ex),
            self.actor_rune.clone(),
            self.idgen.clone(),
            self.thread_root_span.clone(),
        )
    }

    pub fn summon<P: Hatchable>(&self, actor: impl Spawnable<P>) -> Address<P::Actor> {
        self.actor_builder().spawn(actor)
    }

    pub fn play(self) -> Result<(), StageError> {
        self.play_internal(|heart, ex, bomb| {
            block_on(ex.run(async {
                match bomb.attach_future(heart.wait()).await {
                    Some(res) => res.map_err(Into::into),
                    None => Err(StageError::Interrupted),
                }
            }))
        })
    }

    pub fn play_adhoc<F>(self, func: F) -> Result<(), Report>
    where
        F: AsyncFnOnce(&mut HatchControl<AdHoc>) -> Result<(), actor_error!(AdHoc)> + 'static,
    {
        let mut failures = ReportCollection::<Dynamic>::new();

        let adr = self.summon(AdHocEgg::new(func)).downgrade();
        if let Err(err) = self.play() {
            failures.push(rootcause::report!(err).into());
        }
        if let Some(err) = adr.take_error() {
            failures.extend(err);
        }

        if !failures.is_empty() {
            return Err(failures
                .context("AdHoc stage failed")
                .into_dynamic()
                .attach_span());
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn assert_plays_within(self, ticks: usize) {
        self.play_internal(|heart, ex, _| {
            for _ in 0..ticks {
                if ex.is_empty() {
                    break;
                }
                if !ex.try_tick() {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
            }
            assert!(ex.is_empty(), "Did not finish within {ticks} ticks");

            heart
                .wait()
                .now_or_never()
                .expect("all actors should be dead")
                .map_err(Into::into)
        })
        .expect("Actor(s) panicked");
    }

    fn play_internal<F>(self, f: F) -> Result<(), StageError>
    where
        F: FnOnce(Heart, &Rc<LocalExecutor<'static>>, Bomb) -> Result<(), StageError>,
    {
        fn take_essentials_drop_the_rest(
            this: Stage,
        ) -> (Heart, Rc<LocalExecutor<'static>>, Bomb, Option<StageGuard>) {
            (this.actor_heart, this.ex, this.sig_bomb, this.sig_guard)
        }
        let (heart, ex, sig_bomb, sig_guard) = take_essentials_drop_the_rest(self);
        let _span = debug_span!("stage").entered();

        trace!(num_actors = heart.rune_count(), "Action!");
        let res = f(heart, &ex, sig_bomb);
        trace!(is_err = res.is_err(), "Exited");

        let executor = Rc::into_inner(ex).expect("There should only be one strong reference");
        drop(sig_guard);
        drop(executor);
        res
    }
}

impl Default for Stage {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // TODO: is this actually stage tests?
    mod simple {
        use super::*;

        #[test]
        fn no_actors_added() {
            let stage = Stage::new();
            assert!(stage.play().is_ok());
        }

        #[test]
        fn terminate_when_all_addresses_gone() {
            let stage = Stage::new();
            let (fut, _) = stage.actor_builder().no_spawn(DummyActor);
            let mut fut = pin!(fut);
            assert_future_ready!(fut);
        }

        #[test]
        fn terminate_when_all_addresses_gone_after_one_poll_ready() {
            let stage = Stage::new();
            let (fut, adr) = stage.actor_builder().no_spawn(DummyActor);
            let mut fut = pin!(fut);
            assert_future_pending!(fut);

            drop(adr);
            assert_future_ready!(fut);
        }

        #[test]
        fn the_exit_value_is_available_when_cloning_a_dead_address() {
            let stage = Stage::new();
            let (fut, adr) = stage.actor_builder().no_spawn(DummyActor);
            let mut fut = pin!(fut);

            let mut weak = adr.downgrade();
            drop(adr);

            assert_future_ready!(fut);

            let mut weak2 = weak.clone();
            assert_future_ready!(pin weak.join(), x => matches!(x, Ok(())));
            assert_future_ready!(pin weak2.join(), x => matches!(x, Ok(())));
        }
    }

    mod multi_thread {
        use super::*;
        use crate::utils::thread_info_span;
        use tracing::info;

        #[derive(Debug, Clone, Default, derive_more::Display)]
        #[display("I am not sendable between threads")]
        struct NotSend {
            inner: Rc<()>,
        }
        assert_not_impl_any!(NotSend: Send);

        #[test]
        fn basic_send() {
            struct Alice;
            self_hatched!(Alice, "alice");
            impl Actor for Alice {
                type Corpse = NoError;
                type Aux = ();
            }
            impl Receive<i32> for Alice {
                type Retval = i32;

                async fn receive(
                    &mut self,
                    msg: i32,
                    _ctl: &mut ReceiveControl<'_, Self>,
                ) -> Self::Retval {
                    msg * msg
                }
            }

            struct Bob {
                alice: RemoteAddress<Alice>,
            }
            self_hatched!(Bob, "bob");
            impl Actor for Bob {
                type Corpse = NoError;
                type Aux = ();

                async fn enter(&mut self, _ctl: &mut EnterControl<'_, Self>) {
                    info!("sending to alice");
                    let reply = self.alice.send_receive(5).await.unwrap();
                    let reply = reply.await.unwrap();
                    assert_eq!(reply, 25);
                }
            }

            let _span = thread_info_span();
            let main_stage = Stage::new();
            let alice_adr = main_stage.summon(Alice);

            let t1 = std::thread::spawn({
                let alice_adr = alice_adr.remote();
                let core = main_stage.core();
                || {
                    let _span = thread_info_span();
                    let stage = Stage::from_core(core);
                    stage.summon(Bob { alice: alice_adr });
                    stage.assert_plays_within(100);
                }
            });

            drop(alice_adr);
            main_stage.assert_plays_within(100);
            t1.join().unwrap();
        }

        #[test]
        fn sendness_should_not_matter_when_not_used() {
            struct LocalAlice;
            self_hatched!(LocalAlice, "alice");
            impl Actor for LocalAlice {
                type Corpse = OneError<NotSend>;
                type Aux = ();
            }
            impl Receive<i32> for LocalAlice {
                type Retval = NotSend;

                async fn receive(
                    &mut self,
                    _msg: i32,
                    _ctl: &mut ReceiveControl<'_, Self>,
                ) -> Self::Retval {
                    NotSend::default()
                }
            }

            let main_stage = Stage::new();
            let local_adr = main_stage.summon(LocalAlice);
            let remote_adr = local_adr.remote();
            assert_not_impl_any!(RemoteAddress<LocalAlice>: Send);

            // NOTE: the whole test is to see if this compiles even though the retval is non-send.
            let _fut = remote_adr.send(5);

            // NOTE: the other whole test is to see if this also compiles, even though error is
            // non-send.
            let _secret_adr = remote_adr.secret();
            // TODO: create ui_test, not trybuild, tests or smth to verify that intended usages work and unintended usages
            // don't work. There's a lot to keep track of now
            // TODO: more tests to make sure send is not required in cases where it isn't. There are many
            // types that needs to be conditional now, so it's hard to make sure everything is correct. It's
            // difficult though to make negative tests, i.e. cases that should fail to compile.
            // TODO: check if wait can be called on remote/local depending on if Actor::Error is send or not
            // TODO: check that secretsend can't be sent to another thread if it's local
            // TODO: check that a remote address can't send local messages
            // TODO: check whether retval sendness affects a oneway send
            // TODO: what about Aux?
        }

        #[test]
        fn sendness_of_the_actor_itself_shouldnt_matter() {
            struct LocalAlice {
                _inner: NotSend,
            }
            self_hatched!(LocalAlice, "alice");
            impl Actor for LocalAlice {
                type Corpse = NoError;
                type Aux = ();
            }
            assert_not_impl_any!(LocalAlice: Send);
            assert_impl_all!(RemoteAddress<LocalAlice>: Send);
            assert_not_impl_any!(Address<LocalAlice>: Send);
        }

        #[test]
        fn sendness_of_the_error_should_matter() {
            struct LocalAlice;
            self_hatched!(LocalAlice, "alice");
            impl Actor for LocalAlice {
                type Corpse = OneError<NotSend>;
                type Aux = ();
            }
            assert_impl_all!(LocalAlice: Send);
            assert_not_impl_any!(RemoteAddress<LocalAlice>: Send);
            assert_not_impl_any!(Address<LocalAlice>: Send);
        }
    }
}
