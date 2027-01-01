//! Requests that wait for a response.

use super::super::complete::{fail_groups, fail_pendings};
use super::super::shared::Shared;
use super::super::worker::Worker;
use super::groups::ProduceGroups;
use super::handle::Ctrl;
use crate::error::Error;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

pub(crate) struct InFlight {
    pub(crate) correlation: i32,
    pub(crate) version: i16,
    // Snapshot of identities actually sent; latest metadata may describe a
    // recreated topic when an older response arrives.
    pub(crate) topic_ids: ProduceTopicIds,
    pub(crate) groups: ProduceGroups,
    /// When the broker's answer stops being useful: the request timeout from
    /// the send, or the earliest delivery deadline in the batch.
    pub(crate) deadline: Instant,
}

/// Topic ids carried with one Produce request.
///
/// One topic stays inline. Several topics own a vector.
pub(crate) enum ProduceTopicIds {
    Empty,
    One((Arc<str>, [u8; 16])),
    Many(Vec<(Arc<str>, [u8; 16])>),
}

impl ProduceTopicIds {
    pub(crate) fn as_slice(&self) -> &[(Arc<str>, [u8; 16])] {
        match self {
            Self::Empty => &[],
            Self::One(id) => std::slice::from_ref(id),
            Self::Many(ids) => ids,
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(_) => 1,
            Self::Many(ids) => ids.len(),
        }
    }

    pub(crate) fn first(&self) -> Option<&(Arc<str>, [u8; 16])> {
        self.as_slice().first()
    }

    pub(crate) fn from_vec(ids: Vec<(Arc<str>, [u8; 16])>) -> Self {
        match ids.len() {
            0 => Self::Empty,
            1 => match ids.into_iter().next() {
                Some(id) => Self::One(id),
                None => Self::Empty,
            },
            _ => Self::Many(ids),
        }
    }
}

pub(crate) struct InFlightGuard {
    pub(crate) shared: Arc<Shared>,
    pub(crate) inf: Option<InFlight>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if let Some(inf) = self.inf.take() {
            fail_groups(&self.shared, inf.groups, Error::Timeout);
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.admission.close();
        self.data.close();
        self.pull_ready();
        if let Some(policy) = &self.shared.sticky {
            let mut policy = policy.lock();
            for p in self.pending.iter() {
                if let Some(tag) = p.tag() {
                    policy.seal(tag);
                }
            }
        }
        if !self.shared.closed.load(Ordering::SeqCst) {
            while let Some(inf) = self.in_flight.pop_front() {
                self.requeue_sync(inf.groups);
            }
            if !self.pending.is_empty() {
                let pendings = self.pending.take();
                self.requeue_pendings_sync(pendings);
            }
        } else {
            while let Some(inflight) = self.in_flight.pop_front() {
                fail_groups(&self.shared, inflight.groups, Error::Timeout);
            }
            if !self.pending.is_empty() {
                let pendings = self.pending.take();
                for p in pendings {
                    let err = if p.retry > 0 {
                        Error::Timeout
                    } else {
                        Error::Closed
                    };
                    fail_pendings(&self.shared, vec![p], err);
                }
            }
        }
        while let Ok(c) = self.ctrl.try_recv() {
            match c {
                Ctrl::Flush(tx) | Ctrl::Close(tx) => {
                    drop(tx.send(self.take_fail()));
                }
                Ctrl::Reconnect => {}
            }
        }
    }
}
