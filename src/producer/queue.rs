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
