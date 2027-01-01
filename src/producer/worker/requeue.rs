//! Putting unsent records back in the queue.

use super::super::complete::{clone_err, fail_kept_pendings, fail_pendings};
use super::super::pending::{detach_pending_chunks, Pending};
use super::super::retry::retry_topic_groups;
use super::super::sticky::seal_queued_sticky;
use super::super::worker::Worker;
use super::groups::{OpenedProduceGroups, ProduceGroups};
use crate::error::Error;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

impl Worker {
    pub(crate) fn requeue_sync(&mut self, groups: ProduceGroups) {
        let OpenedProduceGroups { one, mut shell } = groups.into_one_many();
        if let Some((_, _, pendings)) = one {
            self.requeue_pendings_sync(pendings);
        }
        for (_, _, pendings) in shell.drain(..) {
            self.requeue_pendings_sync(pendings);
        }
        self.stash_group_shell(shell);
    }

    pub(crate) async fn requeue(&mut self, groups: ProduceGroups) {
        let OpenedProduceGroups { one, mut shell } = groups.into_one_many();
        if let Some((_, _, pendings)) = one {
            self.requeue_pendings(pendings).await;
        }
        for (_, _, pendings) in shell.drain(..) {
            self.requeue_pendings(pendings).await;
        }
        self.stash_group_shell(shell);
    }

    pub(crate) fn park_batch(&mut self, batch: Vec<Pending>) {
        self.grouper.stash_list(batch);
    }

    pub(crate) fn stash_group_shell(&mut self, groups: Vec<(Arc<str>, i32, Vec<Pending>)>) {
        self.grouper.stash_groups(groups);
    }

    /// Fail every record and keep the batch allocation for the next send.
    pub(crate) async fn fail_kept_batch(&mut self, batch: Vec<Pending>, err: Error) {
        let empty = fail_kept_pendings(&self.shared, batch, err).await;
        self.park_batch(empty);
    }

    /// Fail grouped records and keep the largest emptied batch list.
    pub(crate) async fn fail_kept_groups(&mut self, groups: ProduceGroups, err: Error) {
        let OpenedProduceGroups { one, mut shell } = groups.into_one_many();
        let mut best = Vec::new();
        if let Some((_, _, pendings)) = one {
            best = fail_kept_pendings(&self.shared, pendings, clone_err(&err)).await;
        }
        for (_, _, pendings) in shell.drain(..) {
            let empty = fail_kept_pendings(&self.shared, pendings, clone_err(&err)).await;
            if empty.capacity() > best.capacity() {
                best = empty;
            }
        }
        self.park_batch(best);
        self.stash_group_shell(shell);
    }

    /// Fail every in-flight batch and keep the largest emptied list.
    pub(crate) async fn fail_kept_inflight(&mut self, err: Error) {
        let mut best = Vec::new();
        let mut best_shell = Vec::new();
        while let Some(inflight) = self.in_flight.pop_front() {
            let OpenedProduceGroups { one, mut shell } = inflight.groups.into_one_many();
            if let Some((_, _, pendings)) = one {
                let empty = fail_kept_pendings(&self.shared, pendings, clone_err(&err)).await;
                if empty.capacity() > best.capacity() {
                    best = empty;
                }
            }
            for (_, _, pendings) in shell.drain(..) {
                let empty = fail_kept_pendings(&self.shared, pendings, clone_err(&err)).await;
                if empty.capacity() > best.capacity() {
                    best = empty;
                }
            }
            if shell.capacity() > best_shell.capacity() {
                best_shell = shell;
            }
        }
        self.park_batch(best);
        self.stash_group_shell(best_shell);
    }

    pub(crate) fn requeue_pendings_sync(&mut self, mut pendings: Vec<Pending>) {
        self.forget_sent(&pendings);
        if let Some(policy) = &self.shared.sticky {
            let mut policy = policy.lock();
            for p in &pendings {
                if let Some(tag) = p.tag() {
                    policy.seal(tag);
                }
            }
        }
        let now = Instant::now();
        // KL09-28: coalesce per topic — one backoff deadline and one
        // metadata refresh per retained topic-batch, not per record.
        // The retry loop drains sequentially, so the first pending's
        // refresh lands before the followers check the cached leader;
        // a follower that still finds no leader refreshes as a
        // fallback (e.g. the first's refresh failed).
        let (group_of, groups) = retry_topic_groups(&pendings);
        let mut firsts = vec![usize::MAX; groups.len()];
        for (i, &gi) in group_of.iter().enumerate() {
            if let Some(first) = firsts.get_mut(gi) {
                *first = (*first).min(i);
            }
        }
        for (i, (mut p, gi)) in pendings.drain(..).zip(group_of).enumerate() {
            crate::producer::payload::detach(&mut p.rec);
            p.retry = p.retry.saturating_add(1);
            if now >= p.deadline {
                fail_pendings(&self.shared, vec![p], Error::Timeout);
                continue;
            }
            // Group slots exist by construction; the fallback treats a
            // missing slot as its own group (refresh, own backoff).
            let (max_retry, first) = match (groups.get(gi), firsts.get(gi)) {
                (Some((_, max_retry)), Some(first)) => (*max_retry, *first),
                _ => (p.retry, i),
            };
            if i != first {
                p.skip_meta_refresh = true;
            }
            // Shared deadline from the group's max retry count: at
            // least as patient as any member's own backoff.
            let delay = crate::config::retry_backoff_delay(
                self.shared.cfg.retry_backoff,
                self.shared.cfg.retry_backoff_max,
                max_retry.saturating_sub(1),
            );
            p.retry_after = now + delay;
            let _ = self.shared.retries_out.fetch_add(1, Ordering::SeqCst);
            match self.shared.try_retry(p) {
                Ok(()) => {}
                Err(p) => {
                    let _ = self.shared.retries_out.fetch_sub(1, Ordering::SeqCst);
                    fail_pendings(&self.shared, vec![p], Error::Closed);
                    self.note_fail(Error::Closed);
                }
            }
        }
        self.park_batch(pendings);
    }

    pub(crate) async fn requeue_pendings(&mut self, mut pendings: Vec<Pending>) {
        self.forget_sent(&pendings);
        if let Some(policy) = &self.shared.sticky {
            seal_queued_sticky(policy, &pendings).await;
        }
        let now = Instant::now();
        let (group_of, groups) = retry_topic_groups(&pendings);
        let mut firsts = vec![usize::MAX; groups.len()];
        for (i, &gi) in group_of.iter().enumerate() {
            if let Some(first) = firsts.get_mut(gi) {
                *first = (*first).min(i);
            }
        }
        let chunks = detach_pending_chunks(&mut pendings);
        let mut index = 0usize;
        for chunk in chunks {
            for mut pending in chunk {
                crate::producer::payload::detach(&mut pending.rec);
                let group_index = group_of.get(index).copied().unwrap_or(index);
                pending.retry = pending.retry.saturating_add(1);
                if now >= pending.deadline {
                    fail_pendings(&self.shared, vec![pending], Error::Timeout);
                    index = index.saturating_add(1);
                    continue;
                }
                let (max_retry, first) = match (groups.get(group_index), firsts.get(group_index)) {
                    (Some((_, max_retry)), Some(first)) => (*max_retry, *first),
                    _ => (pending.retry, index),
                };
                if index != first {
                    pending.skip_meta_refresh = true;
                }
                let delay = crate::config::retry_backoff_delay(
                    self.shared.cfg.retry_backoff,
                    self.shared.cfg.retry_backoff_max,
                    max_retry.saturating_sub(1),
                );
                pending.retry_after = now + delay;
                let _ = self.shared.retries_out.fetch_add(1, Ordering::SeqCst);
                match self.shared.try_retry(pending) {
                    Ok(()) => {}
                    Err(pending) => {
                        let _ = self.shared.retries_out.fetch_sub(1, Ordering::SeqCst);
                        fail_pendings(&self.shared, vec![pending], Error::Closed);
                        self.note_fail(Error::Closed);
                    }
                }
                index = index.saturating_add(1);
            }
        }
        self.park_batch(pendings);
    }
}
