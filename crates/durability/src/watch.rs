//! A portable single-value watch channel, the subset of `tokio::sync::watch` that
//! [`crate::DurableOffset`] and the durability implementations use.
//!
//! Built when the `local` feature (and so Tokio) is off, e.g. on `wasm32-unknown-unknown`.
//! Same semantics as Tokio's: receivers see the latest value, `has_changed` and `wait_for`
//! report an error once the sender is gone, and `wait_for` resolves immediately if the current
//! value already satisfies the predicate.

use std::{
    fmt,
    future::poll_fn,
    ops::Deref,
    sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard},
    task::{Poll, Waker},
};

pub mod error {
    /// The sender of a watch channel was dropped.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
    #[error("channel closed")]
    pub struct RecvError(pub(super) ());
}
use error::RecvError;

struct Value<T> {
    value: T,
    version: u64,
    closed: bool,
}

#[derive(Default)]
struct Waiters {
    slots: Vec<Option<Waker>>,
    free: Vec<usize>,
}

impl Waiters {
    fn register(&mut self, slot: &mut Option<usize>, waker: &Waker) {
        if let Some(idx) = *slot {
            if self.slots[idx].as_ref().is_some_and(|w| w.will_wake(waker)) {
                return;
            }
            self.slots[idx] = Some(waker.clone());
        } else if let Some(idx) = self.free.pop() {
            self.slots[idx] = Some(waker.clone());
            *slot = Some(idx);
        } else {
            let idx = self.slots.len();
            self.slots.push(Some(waker.clone()));
            *slot = Some(idx);
        }
    }

    fn remove(&mut self, idx: usize) {
        self.slots[idx] = None;
        self.free.push(idx);
    }

    fn take_all(&mut self) -> Vec<Waker> {
        self.slots.iter_mut().filter_map(Option::take).collect()
    }
}

/// Shared channel state.
///
/// Lock ordering: always acquire `value` before `waiters`, and release both locks before
/// calling `Waker::wake`. Holding `value` while registering or draining `waiters` prevents
/// lost wakeups between a receiver checking the predicate and a sender updating the value.
struct Shared<T> {
    value: RwLock<Value<T>>,
    waiters: Mutex<Waiters>,
}

impl<T> Shared<T> {
    fn read(&self) -> RwLockReadGuard<'_, Value<T>> {
        self.value.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self) -> RwLockWriteGuard<'_, Value<T>> {
        self.value.write().unwrap_or_else(|e| e.into_inner())
    }

    fn waiters(&self) -> MutexGuard<'_, Waiters> {
        self.waiters.lock().unwrap_or_else(|e| e.into_inner())
    }
}

struct WaiterSlot<'a, T> {
    shared: &'a Shared<T>,
    index: Option<usize>,
}

impl<'a, T> WaiterSlot<'a, T> {
    fn new(shared: &'a Shared<T>) -> Self {
        Self { shared, index: None }
    }

    fn register(&mut self, waker: &Waker) {
        self.shared.waiters().register(&mut self.index, waker);
    }
}

impl<T> Drop for WaiterSlot<'_, T> {
    fn drop(&mut self) {
        if let Some(idx) = self.index.take() {
            self.shared.waiters().remove(idx);
        }
    }
}

/// Create a watch channel holding `init`.
pub fn channel<T>(init: T) -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Shared {
        value: RwLock::new(Value {
            value: init,
            version: 0,
            closed: false,
        }),
        waiters: Mutex::new(Waiters::default()),
    });
    (Sender { shared: shared.clone() }, Receiver { shared, seen: 0 })
}

/// The sending half: replaces the value and wakes the receivers waiting on it.
pub struct Sender<T> {
    shared: Arc<Shared<T>>,
}

impl<T: fmt::Debug> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.shared.read();
        f.debug_struct("Sender")
            .field("value", &state.value)
            .field("version", &state.version)
            .field("closed", &state.closed)
            .finish()
    }
}

impl<T> Sender<T> {
    /// A new receiver that has seen the current value.
    pub fn subscribe(&self) -> Receiver<T> {
        let seen = self.shared.read().version;
        Receiver {
            shared: self.shared.clone(),
            seen,
        }
    }

    /// The current value.
    pub fn borrow(&self) -> Ref<'_, T> {
        Ref(self.shared.read())
    }

    /// Modify the value in place and notify the receivers.
    pub fn send_modify(&self, modify: impl FnOnce(&mut T)) {
        let wakers = {
            let mut state = self.shared.write();
            modify(&mut state.value);
            state.version = state.version.wrapping_add(1);
            self.shared.waiters().take_all()
        };
        wakers.into_iter().for_each(Waker::wake);
    }

    /// Replace the value, notify the receivers and return the old value.
    pub fn send_replace(&self, value: T) -> T {
        let mut old = Some(value);
        self.send_modify(|v| {
            let new = old.take().unwrap();
            old = Some(std::mem::replace(v, new));
        });
        old.unwrap()
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let wakers = {
            let mut state = self.shared.write();
            state.closed = true;
            self.shared.waiters().take_all()
        };
        wakers.into_iter().for_each(Waker::wake);
    }
}

/// The receiving half.
pub struct Receiver<T> {
    shared: Arc<Shared<T>>,
    seen: u64,
}

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        Self {
            shared: self.shared.clone(),
            seen: self.seen,
        }
    }
}

impl<T: fmt::Debug> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.shared.read();
        f.debug_struct("Receiver")
            .field("value", &state.value)
            .field("version", &state.version)
            .field("closed", &state.closed)
            .finish()
    }
}

impl<T> Receiver<T> {
    /// The current value.
    pub fn borrow(&self) -> Ref<'_, T> {
        Ref(self.shared.read())
    }

    /// Whether the value changed since this receiver last saw it; an error once the sender is
    /// gone.
    pub fn has_changed(&self) -> Result<bool, RecvError> {
        let state = self.shared.read();
        if state.closed {
            return Err(RecvError(()));
        }
        Ok(state.version != self.seen)
    }

    /// Wait until the value satisfies `f`, checking the current value first. An error if the
    /// sender is dropped before it does.
    pub async fn wait_for(&mut self, mut f: impl FnMut(&T) -> bool) -> Result<Ref<'_, T>, RecvError> {
        let shared: &Shared<T> = &self.shared;
        let seen: &mut u64 = &mut self.seen;
        let mut slot = WaiterSlot::new(shared);
        poll_fn(|cx| {
            let state = shared.read();
            if f(&state.value) {
                *seen = state.version;
                return Poll::Ready(Ok(Ref(state)));
            }
            if state.closed {
                return Poll::Ready(Err(RecvError(())));
            }
            slot.register(cx.waker());
            Poll::Pending
        })
        .await
    }
}

/// A borrow of the current value. Holds the channel's shared read lock: drop it promptly.
pub struct Ref<'a, T>(RwLockReadGuard<'a, Value<T>>);

impl<T> Deref for Ref<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0.value
    }
}

impl<T: fmt::Debug> fmt::Debug for Ref<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        pin::pin,
        sync::atomic::{AtomicUsize, Ordering},
        task::{Context, Wake},
    };

    use futures::task::noop_waker;

    use super::*;

    struct CountingWaker(AtomicUsize);

    impl CountingWaker {
        fn new() -> Arc<Self> {
            Arc::new(Self(AtomicUsize::new(0)))
        }

        fn count(&self) -> usize {
            self.0.load(Ordering::SeqCst)
        }
    }

    impl Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn poll_once<F: Future>(fut: std::pin::Pin<&mut F>) -> Poll<F::Output> {
        let waker = noop_waker();
        fut.poll(&mut Context::from_waker(&waker))
    }

    fn poll_with<F: Future>(fut: std::pin::Pin<&mut F>, counter: &Arc<CountingWaker>) -> Poll<F::Output> {
        let waker = Waker::from(counter.clone());
        fut.poll(&mut Context::from_waker(&waker))
    }

    #[test]
    fn receiver_sees_latest_value_and_change() {
        let (tx, rx) = channel(1);
        assert_eq!(*rx.borrow(), 1);
        assert_eq!(rx.has_changed(), Ok(false));

        assert_eq!(tx.send_replace(2), 1);
        assert_eq!(*rx.borrow(), 2);
        assert_eq!(rx.has_changed(), Ok(true));

        // A receiver subscribed after the send has already seen it.
        assert_eq!(tx.subscribe().has_changed(), Ok(false));
    }

    #[test]
    fn wait_for_resolves_at_once_if_already_satisfied() {
        let (_tx, mut rx) = channel(5);
        let fut = pin!(rx.wait_for(|v| *v >= 5));
        match poll_once(fut) {
            Poll::Ready(Ok(v)) => assert_eq!(*v, 5),
            _ => panic!("wait_for should be ready"),
        }
    }

    #[test]
    fn wait_for_waits_for_a_satisfying_send() {
        let (tx, mut rx) = channel(0);
        {
            let mut fut = pin!(rx.wait_for(|v| *v >= 2));
            assert!(poll_once(fut.as_mut()).is_pending());
            tx.send_replace(1);
            assert!(poll_once(fut.as_mut()).is_pending());
            tx.send_replace(2);
            match poll_once(fut.as_mut()) {
                Poll::Ready(Ok(v)) => assert_eq!(*v, 2),
                _ => panic!("wait_for should be ready"),
            }
        }
        // `wait_for` marks the value it returned as seen.
        assert_eq!(rx.has_changed(), Ok(false));
    }

    #[test]
    fn dropped_sender_closes_the_channel() {
        let (tx, mut rx) = channel(0);
        {
            let mut fut = pin!(rx.wait_for(|v| *v >= 1));
            assert!(poll_once(fut.as_mut()).is_pending());
            drop(tx);
            assert!(matches!(poll_once(fut.as_mut()), Poll::Ready(Err(_))));
        }
        assert!(rx.has_changed().is_err());
        // The last value stays readable.
        assert_eq!(*rx.borrow(), 0);
    }

    #[test]
    fn wait_for_wakes_registered_waker_on_send_and_drop() {
        let (tx, mut rx) = channel(0);
        let waker = CountingWaker::new();

        {
            let mut fut = pin!(rx.wait_for(|v| *v >= 10));
            assert!(poll_with(fut.as_mut(), &waker).is_pending());
            assert_eq!(waker.count(), 0);

            tx.send_replace(1);
            assert_eq!(waker.count(), 1);

            // Re-poll after wake so the waker is re-registered before drop.
            assert!(poll_with(fut.as_mut(), &waker).is_pending());

            drop(tx);
            assert_eq!(waker.count(), 2);

            assert!(matches!(poll_with(fut.as_mut(), &waker), Poll::Ready(Err(_))));
        }
    }

    #[test]
    fn dropped_wait_for_removes_waker_slot() {
        let (tx, mut rx) = channel(0);
        let waker = CountingWaker::new();

        {
            let mut fut = pin!(rx.wait_for(|v| *v >= 1));
            // Spurious polls reuse the same slot instead of pushing duplicates.
            assert!(poll_with(fut.as_mut(), &waker).is_pending());
            assert!(poll_with(fut.as_mut(), &waker).is_pending());
            assert_eq!(tx.shared.waiters().slots.len(), 1);
        }

        // Dropping the pending future cleared and returned its slot.
        {
            let waiters = tx.shared.waiters();
            assert!(waiters.slots.iter().all(Option::is_none));
            assert_eq!(waiters.free.len(), 1);
        }

        // Sending now does not wake the cancelled future's waker.
        tx.send_replace(1);
        assert_eq!(waker.count(), 0);

        // A subsequent wait reuses the freed slot rather than growing the vec.
        {
            let mut fut = pin!(rx.wait_for(|v| *v >= 2));
            assert!(poll_with(fut.as_mut(), &waker).is_pending());
            assert_eq!(tx.shared.waiters().slots.len(), 1);
        }
    }

    #[test]
    fn wait_for_succeeds_when_closed_and_already_satisfied() {
        let (tx, mut rx) = channel(5);
        drop(tx);
        let fut = pin!(rx.wait_for(|v| *v >= 5));
        match poll_once(fut) {
            Poll::Ready(Ok(v)) => assert_eq!(*v, 5),
            _ => panic!("wait_for should return Ok when closed but already satisfied"),
        }
    }

    #[test]
    fn simultaneous_borrows_on_same_thread_do_not_deadlock() {
        let (tx, rx) = channel(42);
        let a = rx.borrow();
        let b = rx.borrow();
        let c = tx.borrow();
        assert_eq!(*a, 42);
        assert_eq!(*b, 42);
        assert_eq!(*c, 42);
    }
}
