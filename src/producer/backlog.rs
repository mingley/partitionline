//! Records a worker has accepted but not sent.

use std::collections::VecDeque;
use std::time::Instant;

use super::Pending;

/// A receive smaller than this is copied behind the records already queued.
const SMALL_RECEIVE: usize = 64;

/// Accepted records in send order.
///
/// Records stay in the buffers they arrived in until they are sent, so a receive
/// costs the same however much it brings. Records normally arrive in deadline
/// order, so an expiry check looks only at the first one.
#[derive(Default)]
pub(super) struct PendingQueue {
    /// None of these is empty.
    chunks: VecDeque<VecDeque<Pending>>,
    len: usize,
    /// Some record is due before the one ahead of it, as after a retry.
    unordered: bool,
    /// Landing space for a receive. Empty at other times.
    pub(super) received: Vec<Pending>,
    /// An emptied chunk, to become the next landing space.
    spare: VecDeque<Pending>,
}

impl PendingQueue {
    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(super) fn first(&self) -> Option<&Pending> {
        self.chunks.front()?.front()
    }

    fn last(&self) -> Option<&Pending> {
        self.chunks.back()?.back()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Pending> {
        self.chunks.iter().flatten()
    }

    #[cfg(test)]
    pub(super) fn push(&mut self, pending: Pending) {
        self.received.push(pending);
        self.accept_received();
    }

    /// Queue everything in `received`.
    pub(super) fn accept_received(&mut self) {
        let mut last = self.last().map(|last| last.deadline);
        if last.is_none() {
            self.unordered = false;
        }
        for pending in &self.received {
            self.unordered |= last.is_some_and(|last| pending.deadline < last);
            last = Some(pending.deadline);
        }
        self.len = self.len.saturating_add(self.received.len());
        match self.chunks.back_mut() {
            Some(chunk) if self.received.len() < SMALL_RECEIVE => {
                chunk.extend(self.received.drain(..));
            }
            _ if self.received.is_empty() => {}
            _ => {
                let next = Vec::from(std::mem::take(&mut self.spare));
                self.chunks
                    .push_back(std::mem::replace(&mut self.received, next).into());
            }
        }
    }

    pub(super) fn pop_first(&mut self) -> Option<Pending> {
        let chunk = self.chunks.front_mut()?;
        let first = chunk.pop_front();
        self.len = self.len.saturating_sub(1);
        if chunk.is_empty() {
            if let Some(chunk) = self.chunks.pop_front() {
                if chunk.capacity() > self.spare.capacity() {
                    self.spare = chunk;
                }
            }
        }
        first
    }

    pub(super) fn take(&mut self) -> Vec<Pending> {
        self.len = 0;
        let mut chunks = std::mem::take(&mut self.chunks).into_iter();
        let mut records = Vec::from(chunks.next().unwrap_or_default());
        records.extend(chunks.flatten());
        records
    }

    /// Free buffers larger than `keep` records. Only for an empty queue.
    pub(super) fn trim(&mut self, keep: usize) {
        self.spare.shrink_to(keep);
        self.received.shrink_to(keep);
    }

    /// Soonest delivery deadline.
    pub(super) fn earliest_deadline(&self) -> Option<Instant> {
        if self.unordered {
            self.iter().map(|pending| pending.deadline).min()
        } else {
            self.first().map(|pending| pending.deadline)
        }
    }

    /// The record at `index`. The caller may change its deadline.
    #[cfg(test)]
    pub(super) fn record_mut(&mut self, index: usize) -> &mut Pending {
        self.unordered = true;
        self.chunks.iter_mut().flatten().nth(index).unwrap()
    }
}

impl From<Vec<Pending>> for PendingQueue {
    fn from(records: Vec<Pending>) -> Self {
        let mut queue = Self {
            received: records,
            ..Self::default()
        };
        queue.accept_received();
        queue
    }
}
