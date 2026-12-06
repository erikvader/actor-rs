#![allow(dead_code, reason = "not everything here is used yet")]
use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};

use event_listener::{Event, IntoNotification, Listener, listener};
use futures_core::Stream;
use static_assertions::{assert_impl_all, assert_not_impl_any};

use super::Prio;
use super::heap::Heap;

struct Shared<T> {
    critical: Mutex<Critical<T>>,
    sender_event: Event,
    receiver_event: Event,
    closed_event: Event,
}

impl<T> Shared<T> {
    fn new(heap: Heap<T>) -> Self {
        Self {
            receiver_event: Event::new(),
            sender_event: Event::new(),
            closed_event: Event::new(),
            critical: Mutex::new(Critical::new(heap)),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Critical<T>> {
        self.critical.lock().expect("lock is poisoned")
    }
}

struct Critical<T> {
    heap: Heap<T>,
    num_senders: usize,
    num_receivers: usize,
    closed: bool,
    closed_explicit: bool,
}

impl<T> Critical<T> {
    fn new(heap: Heap<T>) -> Self {
        Self {
            closed: false,
            closed_explicit: false,
            heap,
            num_senders: 1,
            num_receivers: 1,
        }
    }
}

#[derive(derive_more::Display, derive_more::Error, Debug)]
#[display("The channel is closed, not more senders")]
pub(crate) struct RecvError;

pub(crate) struct Receiver<T> {
    shared: Arc<Shared<T>>,
}
assert_impl_all!(Receiver<()>: Send);
assert_not_impl_any!(Receiver<std::rc::Rc<()>>: Send);

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        let num = &mut self.lock().num_receivers;
        debug_assert!(*num > 0, "there is obviously at least one");
        *num += 1;
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        let mut critical = self.lock();
        debug_assert!(critical.num_receivers > 0);
        critical.num_receivers -= 1;

        if critical.num_receivers == 0 {
            critical.closed = true;
            drop(critical);
            self.shared.sender_event.notify(usize::MAX);
            self.shared.closed_event.notify(usize::MAX);
        }
    }
}

impl<T> Receiver<T> {
    fn new_raw(shared: Arc<Shared<T>>) -> Self {
        Self { shared }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Critical<T>> {
        self.shared.lock()
    }

    pub async fn recv(&self) -> Result<T, RecvError> {
        loop {
            if let Some(item) = self.try_recv()? {
                return Ok(item);
            }
            listener!(self.shared.receiver_event => listener);
            if let Some(item) = self.try_recv()? {
                return Ok(item);
            }
            listener.await;
        }
    }

    fn try_recv(&self) -> Result<Option<T>, RecvError> {
        let mut critical = self.lock();
        match critical.heap.pop() {
            Some(item) => {
                drop(critical);
                self.shared.sender_event.notify(1.additional());
                Ok(Some(item))
            }
            None if critical.closed => Err(RecvError),
            None if critical.num_senders == 0 => {
                critical.closed = true;
                drop(critical);
                self.shared.sender_event.notify(usize::MAX);
                self.shared.closed_event.notify(usize::MAX);
                self.shared.receiver_event.notify(usize::MAX);
                Err(RecvError)
            }
            None => Ok(None),
        }
    }

    pub fn stream(&self) -> impl Stream<Item = T> {
        futures_util::stream::unfold(self, async |s| s.recv().await.ok().map(|next| (next, s)))
    }

    pub fn is_closed(&self) -> bool {
        self.lock().closed
    }

    pub fn is_implicitly_closed(&self) -> bool {
        let crit = self.lock();
        crit.closed && !crit.closed_explicit
    }

    pub fn is_explicitly_closed(&self) -> bool {
        let crit = self.lock();
        crit.closed && crit.closed_explicit
    }
}

#[derive(derive_more::Display, derive_more::Error, Debug)]
#[display("The channel is closed, not more receivers")]
pub(crate) struct SendError<T> {
    pub item: T,
}

#[derive(derive_more::Display, derive_more::Error, Debug)]
pub(crate) enum TrySendError<T> {
    #[display("The channel is full, try again later")]
    Full(T),
    #[display("The channel is closed, not more receivers")]
    Closed(T),
}

pub(crate) struct Sender<T> {
    inner: WeakSender<T>,
}
assert_impl_all!(Sender<()>: Send);
assert_not_impl_any!(Sender<std::rc::Rc<()>>: Send);

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Self::new_inc(Arc::clone(&self.inner.shared))
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let num_senders = {
            let mut critical = self.lock();
            debug_assert!(critical.num_senders > 0);
            critical.num_senders -= 1;
            critical.num_senders
        };

        if num_senders == 0 {
            self.inner.shared.receiver_event.notify(usize::MAX);
        }
    }
}

impl<T> Sender<T> {
    fn new_inc(shared: Arc<Shared<T>>) -> Self {
        let mut critical = shared.lock();
        critical.num_senders += 1;
        drop(critical);
        Self::new_raw(shared)
    }

    fn new_raw(shared: Arc<Shared<T>>) -> Self {
        Self {
            inner: WeakSender::new(shared),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Critical<T>> {
        self.inner.lock()
    }

    fn shared(&self) -> &Shared<T> {
        &self.inner.shared
    }

    pub async fn send(&self, prio: Prio, mut item: T) -> Result<(), SendError<T>> {
        loop {
            match self.try_send(prio, item) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Full(i)) => item = i,
                Err(TrySendError::Closed(i)) => return Err(SendError { item: i }),
            }

            listener!(self.shared().sender_event => listener);

            match self.try_send(prio, item) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Full(i)) => item = i,
                Err(TrySendError::Closed(i)) => return Err(SendError { item: i }),
            }

            listener.await;
        }
    }

    pub fn send_blocking(&self, prio: Prio, mut item: T) -> Result<(), SendError<T>> {
        loop {
            match self.try_send(prio, item) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Full(i)) => item = i,
                Err(TrySendError::Closed(i)) => return Err(SendError { item: i }),
            }

            listener!(self.shared().sender_event => listener);

            match self.try_send(prio, item) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Full(i)) => item = i,
                Err(TrySendError::Closed(i)) => return Err(SendError { item: i }),
            }

            // TODO: the is the only difference between the blocking and the async variant, would be
            // cool if they could share as much as possible
            listener.wait();
        }
    }

    pub fn try_send(&self, prio: Prio, item: T) -> Result<(), TrySendError<T>> {
        let mut critical = self.lock();

        if critical.closed {
            return Err(TrySendError::Closed(item));
        }

        match critical.heap.push(prio, item) {
            Ok(()) => {
                drop(critical);
                self.shared().receiver_event.notify(1.additional());
                Ok(())
            }
            Err(item) => Err(TrySendError::Full(item)),
        }
    }

    pub fn close(&self) -> bool {
        self.inner.close()
    }

    pub fn is_implicitly_closed(&self) -> bool {
        self.inner.is_implicitly_closed()
    }

    pub fn is_explicitly_closed(&self) -> bool {
        self.inner.is_explicitly_closed()
    }

    pub fn downgrade(&self) -> WeakSender<T> {
        self.inner.clone()
    }

    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    pub fn receiver_count(&self) -> usize {
        self.inner.receiver_count()
    }

    pub fn sender_count(&self) -> usize {
        self.inner.sender_count()
    }

    pub fn capacity(&self) -> Option<NonZeroUsize> {
        self.inner.capacity()
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub async fn wait_until_closed(self) {
        let weak = self.downgrade();
        drop(self);
        weak.wait_until_closed().await
    }
}

pub(crate) struct WeakSender<T> {
    shared: Arc<Shared<T>>,
}
assert_impl_all!(WeakSender<()>: Send);
assert_not_impl_any!(WeakSender<std::rc::Rc<()>>: Send);

impl<T> Clone for WeakSender<T> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<T> WeakSender<T> {
    fn new(shared: Arc<Shared<T>>) -> Self {
        Self { shared }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Critical<T>> {
        self.shared.lock()
    }

    pub fn upgrade(&self) -> Sender<T> {
        Sender::new_inc(Arc::clone(&self.shared))
    }

    pub fn close(&self) -> bool {
        let mut crit = self.lock();
        let was_closed = std::mem::replace(&mut crit.closed, true);
        if !was_closed {
            crit.closed_explicit = true;
        }
        drop(crit);

        self.shared.sender_event.notify(usize::MAX);
        self.shared.closed_event.notify(usize::MAX);
        self.shared.receiver_event.notify(usize::MAX);
        !was_closed
    }

    pub fn is_closed(&self) -> bool {
        self.lock().closed
    }

    pub fn is_implicitly_closed(&self) -> bool {
        let crit = self.lock();
        crit.closed && !crit.closed_explicit
    }

    pub fn is_explicitly_closed(&self) -> bool {
        let crit = self.lock();
        crit.closed && crit.closed_explicit
    }

    pub fn receiver_count(&self) -> usize {
        self.lock().num_receivers
    }

    pub fn sender_count(&self) -> usize {
        self.lock().num_senders
    }

    pub fn capacity(&self) -> Option<NonZeroUsize> {
        self.lock().heap.capacity()
    }

    pub fn len(&self) -> usize {
        self.lock().heap.len()
    }

    pub async fn wait_until_closed(&self) {
        loop {
            if self.is_closed() {
                break;
            }

            listener!(self.shared.closed_event => listener);

            if self.is_closed() {
                break;
            }

            listener.await;
        }
    }
}

pub(crate) fn bounded_raw<T>(capacity: usize) -> Option<(Sender<T>, Receiver<T>)> {
    let capacity = NonZeroUsize::new(capacity)?;
    Some(bounded(capacity))
}

pub(crate) fn bounded<T>(capacity: NonZeroUsize) -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Shared::new(Heap::bounded(capacity)));
    let snd = Sender::new_raw(Arc::clone(&shared));
    let rcv = Receiver::new_raw(shared);
    (snd, rcv)
}

pub(crate) fn unbounded<T>() -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Shared::new(Heap::unbounded()));
    let snd = Sender::new_raw(Arc::clone(&shared));
    let rcv = Receiver::new_raw(shared);
    (snd, rcv)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closes_when_all_senders_disappears() {
        let (snd, rcv) = unbounded();
        assert!(!snd.is_closed());
        assert_future_ready!(pin snd.send(Prio::DEFAULT, 1), match Ok(_));
        assert_future_ready!(pin snd.send(Prio::DEFAULT, 2), match Ok(_));

        assert_future_ready!(pin rcv.recv(), match Ok(1));
        let weak = snd.downgrade();
        drop(snd);
        assert_future_ready!(pin rcv.recv(), match Ok(2));
        assert_future_ready!(pin rcv.recv(), match Err(_));

        let snd2 = weak.upgrade();
        assert!(snd2.is_closed());
        assert!(snd2.is_implicitly_closed());
        assert!(!snd2.is_explicitly_closed());

        assert_future_ready!(pin snd2.send(Prio::DEFAULT, 3), match Err(_));
        assert_future_ready!(pin rcv.recv(), match Err(_));
    }

    #[test]
    fn can_still_create_sender_when_closed() {
        let (snd, rcv) = unbounded();
        assert_future_ready!(pin snd.send(Prio::DEFAULT, 1), match Ok(_));
        snd.close();
        assert_future_ready!(pin snd.send(Prio::DEFAULT, 1), match Err(_));
        let weak = snd.downgrade();
        drop(snd);

        assert_future_ready!(pin rcv.recv(), match Ok(1));
        assert_future_ready!(pin rcv.recv(), match Err(_));

        let snd2 = weak.upgrade();
        assert_future_ready!(pin snd2.send(Prio::DEFAULT, 3), match Err(_));
        assert_future_ready!(pin rcv.recv(), match Err(_));
    }

    #[test]
    fn clone_keeps_channel_open_until_last_sender_drops() {
        let (snd, rcv) = unbounded();
        assert_eq!(snd.sender_count(), 1);
        assert_eq!(snd.receiver_count(), 1);
        assert!(!snd.is_closed());

        let snd2 = snd.clone();
        assert_eq!(snd.sender_count(), 2);
        assert_eq!(snd.receiver_count(), 1);
        assert!(!snd.is_closed());

        drop(snd);
        assert_eq!(snd2.sender_count(), 1);
        assert_eq!(snd2.receiver_count(), 1);
        assert!(!snd2.is_closed());

        assert_future_ready!(pin snd2.send(Prio::DEFAULT, 1), match Ok(_));
        assert_future_ready!(pin rcv.recv(), match Ok(1));
        assert_future_pending!(pin rcv.recv());

        assert!(!snd2.is_closed());
        drop(snd2);
        assert!(!rcv.is_closed());
        assert_future_ready!(pin rcv.recv(), match Err(_));
        assert!(rcv.is_closed());
        assert!(rcv.is_implicitly_closed());
        assert!(!rcv.is_explicitly_closed());
    }

    #[test]
    fn closing_before_dropping_is_explicit() {
        let (snd, rcv) = unbounded::<()>();
        assert!(!rcv.is_closed());
        assert!(!rcv.is_implicitly_closed());
        assert!(!rcv.is_explicitly_closed());
        assert!(!snd.is_closed());
        assert!(!snd.is_implicitly_closed());
        assert!(!snd.is_explicitly_closed());

        snd.close();
        assert!(rcv.is_closed());
        assert!(!rcv.is_implicitly_closed());
        assert!(rcv.is_explicitly_closed());
        assert!(snd.is_closed());
        assert!(!snd.is_implicitly_closed());
        assert!(snd.is_explicitly_closed());

        drop(rcv);
        assert!(snd.is_closed());
        assert!(!snd.is_implicitly_closed());
        assert!(snd.is_explicitly_closed());
    }

    #[test]
    fn closing_after_dropping_is_not_explicit() {
        let (snd, rcv) = unbounded::<()>();
        assert!(!rcv.is_closed());
        assert!(!rcv.is_implicitly_closed());
        assert!(!rcv.is_explicitly_closed());
        assert!(!snd.is_closed());
        assert!(!snd.is_implicitly_closed());
        assert!(!snd.is_explicitly_closed());

        drop(rcv);
        assert!(snd.is_closed());
        assert!(snd.is_implicitly_closed());
        assert!(!snd.is_explicitly_closed());

        snd.close();
        assert!(snd.is_closed());
        assert!(snd.is_implicitly_closed());
        assert!(!snd.is_explicitly_closed());
    }

    #[test]
    fn receiver_decides_when_the_channel_is_closed() {
        let (snd, rcv) = unbounded::<()>();
        let mut wait_fut = std::pin::pin!(snd.wait_until_closed());
        assert_future_pending!(wait_fut);

        assert_future_ready!(pin rcv.recv(), match Err(_));
        assert_future_ready!(wait_fut);
    }
}
