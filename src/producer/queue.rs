//! The queue between callers and a connection worker.
//!
//! A sender appends one record under a short lock. The worker takes everything
//! queued by swapping two buffers, so its cost does not grow with the backlog,
//! and it can sleep until enough records for a batch have arrived.

use std::future::poll_fn;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

#[cfg(test)]
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::mpsc::error::{SendError, TrySendError};
use tokio::sync::{Semaphore, SemaphorePermit, TryAcquireError};

/// What the queue needs to know about an item.
pub(super) trait Queued {
    /// Bytes this item adds to a batch.
    fn weight(&self) -> usize;
    /// True when the receiver must look at this item without waiting for more.
    fn urgent(&self) -> bool;
}

/// How much must be queued before a waiting receiver wakes.
#[derive(Clone, Copy)]
pub(super) struct Demand {
    pub(super) items: usize,
    pub(super) weight: usize,
}

impl Demand {
    /// Wake for the next item.
    pub(super) const ANY: Self = Self {
        items: 1,
        weight: 0,
    };
}

struct State<T> {
    items: Vec<T>,
    weight: usize,
    urgent: bool,
    closed: bool,
    senders: usize,
    waiting: Option<(Demand, Waker)>,
}

impl<T> State<T> {
    fn ready(&self, demand: Demand, capacity: usize) -> bool {
        self.closed
            || self.senders == 0
            || !self.items.is_empty()
                && (self.urgent
                    || self.items.len() >= demand.items.min(capacity)
                    || self.weight >= demand.weight)
    }
}

struct Channel<T> {
    state: parking_lot::Mutex<State<T>>,
    slots: Semaphore,
    capacity: usize,
}

impl<T> Channel<T> {
    /// Change the queue, then wake the receiver if that satisfied its demand.
    fn update<R>(&self, change: impl FnOnce(&mut State<T>) -> R) -> R {
        let mut state = self.state.lock();
        let result = change(&mut state);
        let ready = state
            .waiting
            .as_ref()
            .is_some_and(|(demand, _)| state.ready(*demand, self.capacity));
        let waiting = if ready { state.waiting.take() } else { None };
        drop(state);
        if let Some((_, waker)) = waiting {
            waker.wake();
        }
        result
    }
}

/// A queue that holds up to `capacity` items.
pub(super) fn channel<T: Queued>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    let channel = Arc::new(Channel {
        state: parking_lot::Mutex::new(State {
            items: Vec::new(),
            weight: 0,
            urgent: false,
            closed: false,
            senders: 1,
            waiting: None,
        }),
        slots: Semaphore::new(capacity),
        capacity,
    });
    (Sender(Arc::clone(&channel)), Receiver(channel))
}

pub(super) struct Sender<T>(Arc<Channel<T>>);

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        self.0.state.lock().senders += 1;
        Self(Arc::clone(&self.0))
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        self.0.update(|state| state.senders -= 1);
    }
}

impl<T: Queued> Sender<T> {
    pub(super) fn try_reserve(&self) -> Result<Permit<'_, T>, TrySendError<()>> {
        match self.0.slots.try_acquire() {
            Ok(slot) => Ok(Permit {
                channel: &self.0,
                slot,
            }),
            Err(TryAcquireError::Closed) => Err(TrySendError::Closed(())),
            Err(TryAcquireError::NoPermits) => Err(TrySendError::Full(())),
        }
    }

    /// Wait for a free slot, in arrival order.
    pub(super) async fn reserve(&self) -> Result<Permit<'_, T>, SendError<()>> {
        match self.0.slots.acquire().await {
            Ok(slot) => Ok(Permit {
                channel: &self.0,
                slot,
            }),
            Err(_) => Err(SendError(())),
        }
    }

    #[cfg(test)]
    pub(super) fn is_closed(&self) -> bool {
        self.0.slots.is_closed()
    }

    #[cfg(test)]
    pub(super) fn capacity(&self) -> usize {
        self.0.slots.available_permits()
    }
}

/// One reserved slot. Dropping it without sending frees the slot.
pub(super) struct Permit<'a, T> {
    channel: &'a Channel<T>,
    slot: SemaphorePermit<'a>,
}

impl<T: Queued> Permit<'_, T> {
    pub(super) fn send(self, item: T) {
        self.slot.forget();
        let (weight, urgent) = (item.weight(), item.urgent());
        self.channel.update(|state| {
            state.items.push(item);
            state.weight = state.weight.saturating_add(weight);
            state.urgent |= urgent;
        });
    }
}

pub(super) struct Receiver<T>(Arc<Channel<T>>);

impl<T> Receiver<T> {
    fn poll_take(
        &mut self,
        cx: &mut Context<'_>,
        into: &mut Vec<T>,
        demand: Demand,
    ) -> Poll<usize> {
        let mut state = self.0.state.lock();
        if !state.ready(demand, self.0.capacity) {
            state.waiting = Some((demand, cx.waker().clone()));
            return Poll::Pending;
        }
        state.waiting = None;
        Poll::Ready(self.take(state, into))
    }

    fn take(&self, mut state: parking_lot::MutexGuard<'_, State<T>>, into: &mut Vec<T>) -> usize {
        let count = state.items.len();
        if into.is_empty() {
            std::mem::swap(&mut state.items, into);
        } else {
            into.append(&mut state.items);
        }
        state.weight = 0;
        state.urgent = false;
        drop(state);
        self.0.slots.add_permits(count);
        count
    }

    /// Move everything queued into `into` without waiting.
    pub(super) fn take_ready(&mut self, into: &mut Vec<T>) -> usize {
        self.take(self.0.state.lock(), into)
    }

    /// Wait until `demand` is met, then move everything queued into `into`.
    ///
    /// Returns 0 once the queue is closed and empty. Cancel safe.
    pub(super) async fn take_many(&mut self, into: &mut Vec<T>, demand: Demand) -> usize {
        poll_fn(|cx| self.poll_take(cx, into, demand)).await
    }

    /// Take the oldest item. The worker always takes whole buffers instead.
    #[cfg(test)]
    pub(super) fn try_recv(&mut self) -> Result<T, TryRecvError> {
        let mut state = self.0.state.lock();
        if state.items.is_empty() {
            return Err(if state.closed || state.senders == 0 {
                TryRecvError::Disconnected
            } else {
                TryRecvError::Empty
            });
        }
        let item = state.items.remove(0);
        drop(state);
        self.0.slots.add_permits(1);
        Ok(item)
    }

    #[cfg(test)]
    pub(super) async fn recv(&mut self) -> Option<T> {
        poll_fn(|cx| {
            let mut state = self.0.state.lock();
            if state.ready(Demand::ANY, self.0.capacity) {
                return Poll::Ready(());
            }
            state.waiting = Some((Demand::ANY, cx.waker().clone()));
            Poll::Pending
        })
        .await;
        self.try_recv().ok()
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.0.state.lock().items.is_empty()
    }

    /// Stop new reservations. Slots already reserved can still send.
    pub(super) fn close(&mut self) {
        self.0.slots.close();
        self.0.update(|state| state.closed = true);
    }

    /// Free a buffer that grew during a burst.
    pub(super) fn trim(&mut self, keep: usize) {
        let mut state = self.0.state.lock();
        if state.items.is_empty() && state.items.capacity() > keep {
            state.items = Vec::new();
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        self.close();
        let mut state = self.0.state.lock();
        let items = std::mem::take(&mut state.items);
        // Dropping an item can run caller code.
        drop(state);
        drop(items);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::pin::pin;

    struct Item(usize, bool);

    impl Queued for Item {
        fn weight(&self) -> usize {
            self.0
        }
        fn urgent(&self) -> bool {
            self.1
        }
    }

    fn send(sender: &Sender<Item>, item: Item) {
        sender.try_reserve().unwrap().send(item);
    }

    /// Poll with a waker that counts its wakes.
    fn poll<F: Future>(future: std::pin::Pin<&mut F>, wakes: &Arc<Wakes>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(&Waker::from(Arc::clone(wakes))))
    }

    #[derive(Default)]
    struct Wakes(std::sync::atomic::AtomicUsize);

    impl Wakes {
        fn count(&self) -> usize {
            self.0.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    impl std::task::Wake for Wakes {
        fn wake(self: Arc<Self>) {
            let _ = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[test]
    fn a_receiver_sleeps_until_its_demand_is_met() {
        let demand = Demand {
            items: 3,
            weight: 100,
        };
        let light = || Item(1, false);
        for (last, items) in [
            (Item(1, false), 3),
            (Item(99, false), 2),
            (Item(1, true), 2),
        ] {
            let (sender, mut receiver) = channel(8);
            let wakes = Arc::new(Wakes::default());
            let mut taken = Vec::new();
            {
                let mut take = pin!(receiver.take_many(&mut taken, demand));
                assert!(poll(take.as_mut(), &wakes).is_pending());
                for _ in 1..items {
                    send(&sender, light());
                    assert_eq!(wakes.count(), 0);
                }
                send(&sender, last);
                assert_eq!(wakes.count(), 1);
                assert_eq!(poll(take.as_mut(), &wakes), Poll::Ready(items));
            }
            assert_eq!(taken.len(), items);
            assert_eq!(sender.capacity(), 8);
        }
    }

    #[test]
    fn a_full_queue_meets_any_demand() {
        let (sender, mut receiver) = channel(2);
        let wakes = Arc::new(Wakes::default());
        let mut taken = Vec::new();
        let demand = Demand {
            items: 100,
            weight: 100,
        };
        let mut take = pin!(receiver.take_many(&mut taken, demand));
        assert!(poll(take.as_mut(), &wakes).is_pending());
        send(&sender, Item(1, false));
        send(&sender, Item(1, false));
        assert!(matches!(sender.try_reserve(), Err(TrySendError::Full(()))));
        assert_eq!(poll(take.as_mut(), &wakes), Poll::Ready(2));
        assert!(sender.try_reserve().is_ok());
    }

    #[test]
    fn a_closed_queue_delivers_what_it_holds_and_then_ends() {
        let (sender, mut receiver) = channel(4);
        let wakes = Arc::new(Wakes::default());
        let demand = Demand {
            items: 4,
            weight: 100,
        };
        send(&sender, Item(1, false));
        let mut taken = Vec::new();
        {
            let mut take = pin!(receiver.take_many(&mut taken, demand));
            assert!(poll(take.as_mut(), &wakes).is_pending());
            drop(sender);
            assert_eq!(wakes.count(), 1);
            assert_eq!(poll(take.as_mut(), &wakes), Poll::Ready(1));
        }
        let mut take = pin!(receiver.take_many(&mut taken, demand));
        assert_eq!(poll(take.as_mut(), &wakes), Poll::Ready(0));

        let (sender, mut receiver) = channel::<Item>(4);
        receiver.close();
        assert!(matches!(
            sender.try_reserve(),
            Err(TrySendError::Closed(()))
        ));
    }
}
