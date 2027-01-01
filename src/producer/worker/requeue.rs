//! Putting unsent records back in the queue, or failing them.

use super::super::complete::{fail_pendings, fail_record};
use super::super::payload::detach;
use super::super::pending::Pending;
use super::super::retry::retry_topic_groups;
use super::super::worker::Worker;
use super::grouping::ProduceGroups;
use crate::error::Error;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

impl Worker {
    /// Hand each batch of a request to `settle`, and keep the group list for reuse.
    fn settle_groups(
        &mut self,
        groups: ProduceGroups,
        mut settle: impl FnMut(&mut Self, Vec<Pending>),
    ) {
        let (one, mut shell) = groups.into_parts();
        for (_, _, batch) in one.into_iter().chain(shell.drain(..)) {
            settle(self, batch);
        }
        self.stash_group_shell(shell);
    }

    pub(crate) fn park_batch(&mut self, batch: Vec<Pending>) {
        self.grouper.stash_list(batch);
    }

    pub(crate) fn stash_group_shell(&mut self, groups: Vec<(Arc<str>, i32, Vec<Pending>)>) {
        self.grouper.stash_groups(groups);
    }

    pub(crate) fn fail_batch(&mut self, mut batch: Vec<Pending>, err: &Error) {
        fail_pendings(&self.shared, &mut batch, err);
        self.park_batch(batch);
    }

    pub(crate) fn fail_request(&mut self, groups: ProduceGroups, err: &Error) {
        self.settle_groups(groups, |worker, batch| {
            worker.fail_batch(batch, err);
        });
    }

    /// Fail every request that waits for an answer.
    pub(crate) fn fail_in_flight(&mut self, err: &Error) {
        while let Some(sent) = self.in_flight.pop_front() {
            self.fail_request(sent.groups, err);
        }
    }

    pub(crate) fn requeue_request(&mut self, groups: ProduceGroups) {
        self.settle_groups(groups, Self::requeue_batch);
    }

    /// Requeue everything this worker holds, in send order.
    ///
    /// `unsent` is a request that was taken from the queue but not sent.
    pub(crate) fn requeue_all(&mut self, unsent: Option<ProduceGroups>) {
        while let Some(sent) = self.in_flight.pop_front() {
            self.requeue_request(sent.groups);
        }
        if let Some(groups) = unsent {
            self.requeue_request(groups);
        }
        let pending = self.take_all_pending();
        self.requeue_batch(pending);
    }

    /// Hand records to the retry task.
    ///
    /// Records of one topic share a retry time, and only the first of them
    /// refreshes the metadata.
    pub(crate) fn requeue_batch(&mut self, mut pendings: Vec<Pending>) {
        self.forget_sent(&pendings);
        if let Some(policy) = &self.shared.sticky {
            let mut policy = policy.lock();
            pendings
                .iter()
                .filter_map(Pending::tag)
                .for_each(|tag| policy.seal(tag));
        }
        let now = Instant::now();
        let (group_of, groups) = retry_topic_groups(&pendings);
        let mut seen = vec![false; groups.len()];
        for (mut pending, group) in pendings.drain(..).zip(group_of) {
            detach(&mut pending.rec);
            pending.retry = pending.retry.saturating_add(1);
            let repeated = seen
                .get_mut(group)
                .is_some_and(|seen| std::mem::replace(seen, true));
            if now >= pending.deadline {
                fail_record(&self.shared, pending, &Error::Timeout);
                continue;
            }
            pending.skip_meta_refresh |= repeated;
            let retries = groups.get(group).map_or(pending.retry, |(_, most)| *most);
            pending.retry_after = now
                + crate::config::retry_backoff_delay(
                    self.shared.cfg.retry_backoff,
                    self.shared.cfg.retry_backoff_max,
                    retries.saturating_sub(1),
                );
            let _ = self.shared.retries_out.fetch_add(1, Ordering::SeqCst);
            if let Err(pending) = self.shared.try_retry(pending) {
                let _ = self.shared.retries_out.fetch_sub(1, Ordering::SeqCst);
                fail_record(&self.shared, pending, &Error::Closed);
                self.note_fail(Error::Closed);
            }
        }
        self.park_batch(pendings);
    }

    /// Requeue records without refreshing the metadata first.
    pub(crate) fn requeue_same_leader(&mut self, mut batch: Vec<Pending>) {
        for pending in &mut batch {
            pending.skip_meta_refresh = true;
        }
        self.requeue_batch(batch);
    }
}
