use std::{pin::Pin, task::Poll};

use async_channel as channel;
use futures_core::Stream;
use pin_project::pin_project;

#[derive(Clone)]
pub struct Switch {
    inner: channel::Sender<()>,
}

impl Switch {
    pub fn detonate(&self) {
        self.inner.close();
    }
}

// NOTE: this is similar to https://docs.rs/futures/latest/futures/future/struct.Abortable.html, but
// with a different API.
#[derive(Clone)]
pub struct Bomb {
    // RANT: this channel is !Unpin even though it doesn't have to be
    // TODO: now when this crate depends on event-listener, couldn't a bomb just be an atomicbool
    // instead of a channel?
    inner: channel::Receiver<()>,
    // NOTE: keep itself alive, only explicit detonates will explode this bomb
    switch: Switch,
}

impl Default for Bomb {
    fn default() -> Self {
        Self::new()
    }
}

impl Bomb {
    pub fn new() -> Self {
        // NOTE: bounded(1) takes less space than unused unbounded, i hope
        let (snd, rcv) = channel::bounded(1);
        Bomb {
            inner: rcv,
            switch: Switch { inner: snd },
        }
    }

    pub fn has_exploded(&self) -> bool {
        self.inner.is_closed()
    }

    pub fn wait(&self) -> Wait<'_> {
        // NOTE: this can wait forever if there are no external switches, since there is at least
        // one sender always. But since this function is borrowing &self, then there can be other
        // references to self that could create new switches.
        Wait {
            receiver: self.inner.recv(),
        }
    }

    pub fn get_switch(&self) -> Switch {
        self.switch.clone()
    }

    pub fn detonate(&self) {
        self.switch.detonate();
    }

    pub async fn attach_try_future<T, E>(
        &self,
        fut: impl Future<Output = Result<T, E>>,
    ) -> Result<Option<T>, E> {
        self.attach_future(fut).await.transpose()
    }

    pub fn attach_stream<S: Stream>(&self, stream: S) -> Primed<S, Wait<'_>> {
        Primed {
            future: stream,
            interrupt: self.wait(),
        }
    }

    pub fn attach_future<F>(&self, fut: F) -> Primed<MapSome<F>, Wait<'_>>
    where
        F: Future,
    {
        Primed {
            future: MapSome(fut),
            interrupt: self.wait(),
        }
    }
}

// TODO: make this and everything else Fused somehow?
#[pin_project]
#[must_use = "futures do nothing without being polled"]
pub struct Wait<'a> {
    #[pin]
    receiver: channel::Recv<'a, ()>,
}

impl Future for Wait<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if let Ok(()) = std::task::ready!(this.receiver.poll(cx)) {
            panic!("Nothing is ever sent here");
        } else {
            Poll::Ready(())
        }
    }
}

#[pin_project]
#[must_use = "Streams/futures do nothing without being polled"]
pub struct Primed<F, I> {
    #[pin]
    future: F,
    #[pin]
    interrupt: I,
}

// TODO: when chaining, it's weird to have bomb.attach(THE_THING).also_on(blah), it would flow
// better to say THE_THING.attach_bomb(bomb).also_on(blah). This would require a FutureExt and
// StreamExt. Maybe doesn't have to be forced to attach a bomb either? The bomb could be skipped if
// only interrupting when another future resolves is desired.
// TODO: should there be a variant that also detonates the bomb when resolved? Or should that be
// handled with the current api as an async block? also_on(async {blah.await; bomb.detonate()})
impl<F, I> Primed<F, I> {
    /// Also interrupts this future/stream early when resolved.
    ///
    /// Does not detonate the bomb.
    pub fn also_on<T>(self, additional_trigger: T) -> Primed<Self, T>
    where
        T: Future,
    {
        Primed {
            future: self,
            interrupt: additional_trigger,
        }
    }
}

impl<F, I, T> Future for Primed<F, I>
where
    F: Future<Output = Option<T>>,
    I: Future,
{
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if this.interrupt.poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        this.future.poll(cx)
    }
}

impl<S, I> Stream for Primed<S, I>
where
    S: Stream,
    I: Future,
{
    type Item = S::Item;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let this = self.project();
        if this.interrupt.poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        this.future.poll_next(cx)
    }
}

// NOTE: Just a specialized Map
#[pin_project]
#[must_use = "Futures/streams do nothing without being polled"]
pub struct MapSome<F>(#[pin] F);

impl<F: Future> Future for MapSome<F> {
    type Output = Option<F::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        this.0.poll(cx).map(Some)
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use super::*;
    use futures_test::assert_stream_done;
    use futures_test::assert_stream_next;
    use futures_test::future::FutureTestExt;
    use futures_util::StreamExt;
    use futures_util::future as fuf;
    use futures_util::stream as fus;

    #[test]
    fn future_can_be_waited_multiple_times() {
        let bomb = Bomb::new();
        let switch = bomb.get_switch();
        assert!(!bomb.has_exploded());
        assert_future_pending!(pin bomb.wait());
        assert_future_pending!(pin bomb.wait());

        switch.detonate();
        assert!(bomb.has_exploded());
        assert_future_ready!(pin bomb.wait(), == ());
        assert_future_ready!(pin bomb.wait(), == ());
    }

    #[test]
    fn dropping_the_switch_should_not_detonate() {
        let bomb = Bomb::new();
        let switch = bomb.get_switch();
        assert!(!bomb.has_exploded());
        assert_future_pending!(pin bomb.wait());

        drop(switch);
        assert!(!bomb.has_exploded());
        assert_future_pending!(pin bomb.wait());
    }

    #[test]
    fn explode_manually() {
        let bomb = Bomb::new();
        let switch = bomb.get_switch();
        assert!(!bomb.has_exploded());
        assert_future_pending!(pin bomb.wait());

        switch.detonate();
        assert!(bomb.has_exploded());
        assert_future_ready!(pin bomb.wait(), == ());

        drop(switch);
        assert_future_ready!(pin bomb.wait(), == ());
    }

    #[test]
    fn attach_stream_no_abort() {
        let bomb = Bomb::new();
        let s = fus::iter(vec![1, 2]);
        let mut s = pin!(bomb.attach_stream(s));
        assert_future_ready!(unpin s.next(), w => matches!(w, Some(1)));
        assert_future_ready!(unpin s.next(), w => matches!(w, Some(2)));
        assert_stream_done!(s);
    }

    #[test]
    fn attach_stream_abort() {
        let bomb = Bomb::new();
        let switch = bomb.get_switch();
        let s = fus::iter(vec![1, 2]);
        let mut s = pin!(bomb.attach_stream(s));
        assert_future_ready!(unpin s.next(), match Some(1));

        switch.detonate();
        assert_future_ready!(unpin s.next(), match None);
        assert_stream_done!(s);
    }

    #[test]
    fn attach_future_no_abort() {
        let bomb = Bomb::new();
        let s = fuf::ready(1);
        let mut s = pin!(bomb.attach_future(s).pending_once());
        assert_future_pending!(s);
        assert_future_ready!(s, == Some(1));
    }

    #[test]
    fn attach_future_abort() {
        let bomb = Bomb::new();
        let switch = bomb.get_switch();
        let s = fuf::lazy(|_| panic!("I got polled!"));
        let mut s = pin!(bomb.attach_future(s));
        switch.detonate();
        assert_future_ready!(s, == None);
    }

    #[test]
    fn attach_future_abort_switch_prioritized_no_fairness() {
        let bomb = Bomb::new();
        let switch = bomb.get_switch();
        let s = fuf::lazy(|_| panic!("I got polled!"));
        let mut s = pin!(bomb.attach_future(s).pending_once());

        assert_future_pending!(s);
        switch.detonate();
        assert_future_ready!(s, == None);
    }

    #[test]
    fn try_attach_success() {
        let bomb = Bomb::new();
        let fut: fuf::Ready<Result<(), ()>> = fuf::ready(Ok(()));
        let mut s = pin!(bomb.attach_try_future(fut));
        let _ = assert_future_ready!(s, == Ok(Some(())));
    }

    #[test]
    fn try_attach_success_detonated() {
        let bomb = Bomb::new();
        bomb.detonate();
        let fut: fuf::Ready<Result<(), ()>> = fuf::ready(Ok(()));
        let mut s = pin!(bomb.attach_try_future(fut));
        let _ = assert_future_ready!(s, == Ok(None));
    }

    #[test]
    fn try_attach_error() {
        let bomb = Bomb::new();
        let fut: fuf::Ready<Result<(), ()>> = fuf::ready(Err(()));
        let mut s = pin!(bomb.attach_try_future(fut));
        let _ = assert_future_ready!(s, == Err(()));
    }

    #[test]
    fn try_attach_error_detonated() {
        let bomb = Bomb::new();
        bomb.detonate();
        let fut: fuf::Ready<Result<(), ()>> = fuf::ready(Err(()));
        let mut s = pin!(bomb.attach_try_future(fut));
        let _ = assert_future_ready!(s, == Ok(None));
        assert!(bomb.has_exploded());
    }

    #[test]
    fn chain_triggers_on_future_not_triggered() {
        let bomb = Bomb::new();
        let fut = fuf::ready(1);
        let mut s = pin!(bomb.attach_future(fut).also_on(fuf::pending::<()>()));
        assert_future_ready!(s, == Some(1));
        assert!(!bomb.has_exploded());
    }

    #[test]
    fn chain_triggers_on_future_additional_not_triggered_but_bomb_is() {
        let bomb = Bomb::new();
        bomb.detonate();
        let fut = fuf::ready(1);
        let mut s = pin!(bomb.attach_future(fut).also_on(fuf::pending::<()>()));
        assert_future_ready!(s, == None);
        assert!(bomb.has_exploded());
    }

    #[test]
    fn chain_triggers_on_future_triggered() {
        let bomb = Bomb::new();
        let fut = fuf::ready(1);
        let mut s = pin!(bomb.attach_future(fut).also_on(fuf::ready(())));
        assert_future_ready!(s, == None);
        assert!(!bomb.has_exploded());
    }

    #[test]
    fn add_trigger_to_a_stream_interrupts_in_the_middle() {
        let bomb = Bomb::new();
        let bomb2 = Bomb::new();
        let s = fus::iter(vec![1, 2]);
        let mut s = pin!(
            bomb.attach_stream(s)
                .also_on(bomb2.wait())
                .also_on(fuf::pending::<i32>())
        );
        assert_stream_next!(s, 1);

        bomb2.detonate();
        assert_stream_done!(s);
    }

    #[test]
    fn chain_multiple_triggers_results_in_correct_res_type() {
        let bomb = Bomb::new();
        let fut = fuf::ready(1);
        let chain = bomb
            .attach_future(fut)
            .also_on(fuf::pending::<()>())
            .also_on(fuf::pending::<()>());
        let mut s = pin!(chain);
        let res: Option<i32> = assert_future_ready!(s);
        assert_eq!(res, Some(1));
    }
}
