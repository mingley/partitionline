//! Requests that wait for a response.

use super::super::complete::{fail_groups, fail_record};
use super::super::shared::Shared;
use super::super::worker::Worker;
use super::grouping::ProduceGroups;
use super::handle::Ctrl;
use super::topic_ids::ProduceTopicIds;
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
            self.requeue_all(None);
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
                    fail_record(&self.shared, p, &err);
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
