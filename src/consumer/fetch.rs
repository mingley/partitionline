//! The fetch loop: plan, send and retry.

use super::fetch_apply::FetchRound;
use super::fetch_session::{planned_fetch, BrokerFetchSession, PlannedList, SessionFetchRequest};
use super::fetch_totals::{account_fetched_delivery, note_returned_totals, reset_fetch_totals};
use super::list_offsets::reset_position;
use super::metadata::{assignment_metadata_stale, cached_epoch, cached_leader, reuse_topic_cache};
use super::partition_map::PartitionMap;
use super::pending::drop_records_at_cursors;
use super::preferred::{fetch_target, is_preferred_only_target, reroute_unreachable_preferred};
use super::record::{ConsumerRecords, FetchedRecord};
use super::reuse::fill_reused_topics;
use super::{
    duration_millis_i32, reject_java_no_subscription_or_assignment, Consumer, HeldFetch,
    HeldReplay, PollWindow,
};
use crate::cluster::Cluster;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api_keys::FETCH;
use crate::protocol::fetch::{
    encode_fetch_request_topics, FetchPartition, FetchedTopic, INVALID_LOG_START_OFFSET,
};
use crate::protocol::records::{BatchList, DecodeMetadataBudget, SlotList};
use bytes::Bytes;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// After one leader in a multi-leader round has responded, wait this long for
/// the others. A slower leader stays in flight and is applied on a later fetch,
/// which does not wait for it again.
pub(crate) const MULTI_LEADER_COLLECTION_WINDOW: Duration = Duration::from_millis(10);

/// How long to wait for the other leaders after the first fetch reply.
///
/// The window never extends past the fetch deadline.
pub(crate) fn multi_leader_grace(elapsed: Duration, until_deadline: Duration) -> Duration {
    MULTI_LEADER_COLLECTION_WINDOW
        .saturating_sub(elapsed)
        .min(until_deadline)
}

/// Preserve each peer's completion clock while collecting a concurrent round.
pub(super) struct FetchReply {
    pub(super) node: i32,
    pub(super) version: i16,
    pub(super) received_at: Instant,
    pub(super) body: Result<Bytes>,
    /// Requested before the poll that takes this reply.
    pub(super) early: bool,
}

/// Puts the fetch cursors back when a round fails or its future is dropped.
///
/// Applying a reply moves the cursors before the caller has the records, and
/// decoding can yield in between.
struct FetchRollback<'a> {
    consumer: &'a mut Consumer,
    epoch_len: Option<usize>,
}

impl Drop for FetchRollback<'_> {
    fn drop(&mut self) {
        if let Some(epoch_len) = self.epoch_len {
            self.consumer.restore_fetch_rollback(epoch_len);
        }
    }
}

/// Aborts parked leader tasks if this round is cancelled before they are
/// stored back on the consumer.
pub(super) struct InflightFetches {
    pub(super) set: Option<tokio::task::JoinSet<(FetchReply, BrokerConn, SessionFetchRequest)>>,
    pub(super) pending: HashSet<i32>,
}

impl Drop for InflightFetches {
    fn drop(&mut self) {
        if let Some(mut set) = self.set.take() {
            set.abort_all();
        }
    }
}

impl InflightFetches {
    pub(super) fn park(mut self, consumer: &mut Consumer) {
        let set = self.set.take().unwrap_or_default();
        let pending = std::mem::take(&mut self.pending);
        if set.is_empty() {
            consumer.inflight_fetches = None;
            consumer.inflight_nodes.clear();
        } else {
            consumer.inflight_fetches = Some(set);
            consumer.inflight_nodes = pending;
        }
    }
}

/// Take fetch replies that have already finished. Does not wait.
fn reap_fetch_replies(
    set: &mut tokio::task::JoinSet<(FetchReply, BrokerConn, SessionFetchRequest)>,
    conns: &mut HashMap<i32, BrokerConn>,
    sessions: &mut HashMap<i32, BrokerFetchSession>,
    ready: &mut Vec<FetchReply>,
) -> Result<()> {
    while let Some(joined) = set.try_join_next() {
        let (reply, conn, request) =
            joined.map_err(|error| Error::protocol(format!("fetch task: {error}")))?;
        if let Some(session) = sessions.get_mut(&reply.node) {
            session.reclaim_request_partitions(request);
        }
        let _ = conns.insert(reply.node, conn);
        ready.push(reply);
    }
    Ok(())
}

pub(super) struct FetchBody {
    /// Partition metadata; `records` stay empty (see `batches`).
    pub(super) topics: Vec<FetchedTopic>,
    /// Framed, CRC-checked batches per `[topic][partition]`, decoded only
    /// when applied so batches past the buffer budget are never inflated.
    pub(super) batches: SlotList<SlotList<BatchList>>,
    pub(super) endpoints: Vec<crate::protocol::api::NodeEndpoint>,
    pub(super) metadata: DecodeMetadataBudget,
    /// Partitions whose cursor moved after this reply was requested.
    pub(super) stale: PartitionMap<()>,
}

pub(super) struct DecodedFetchReply {
    pub(super) node: i32,
    pub(super) body: Result<FetchBody>,
    pub(super) recovery: Option<FetchRetry>,
    pub(super) early: bool,
}

impl Consumer {
    /// Fetch one round from every assigned partition that is not paused.
    ///
    /// Returns [`ConsumerRecords`], which indexes like a slice of
    /// [`FetchedRecord`]. Empty when every assigned partition is paused.
    /// Nothing assigned is Java `IllegalStateException` (`Consumer is not
    /// subscribed to any topics or assigned any partitions`).
    /// Partitions that share a leader go in one Fetch. Distinct leaders are
    /// fetched at the same time.
    ///
    /// When [`ConsumerConfig::max_poll_records`](crate::ConsumerConfig::max_poll_records) is set, extra records from
    /// the Fetch stay buffered and are returned on the next call.
    #[cfg_attr(feature = "tracing", tracing::instrument(skip(self)))]
    pub async fn fetch(&mut self) -> Result<ConsumerRecords> {
        self.fetch_records(true, self.cfg.max_wait_ms, true).await
    }

    /// [`Self::fetch`] for a subscribed [`crate::ConsumerGroup`] (assignment
    /// may still be empty while the coordinator is joining).
    ///
    /// Fetch interceptors run when the group returns the records, after a
    /// zero-interval auto-commit has succeeded.
    pub(crate) fn fetch_for_group(
        &mut self,
        wait: Option<Duration>,
    ) -> impl std::future::Future<Output = Result<ConsumerRecords>> + '_ {
        let max_wait_ms = wait.map_or(self.cfg.max_wait_ms, duration_millis_i32);
        self.fetch_records(false, max_wait_ms, false)
    }

    async fn fetch_records(
        &mut self,
        require_assignment: bool,
        max_wait_ms: i32,
        intercept: bool,
    ) -> Result<ConsumerRecords> {
        if self.take_wakeup() {
            return Err(Error::Wakeup);
        }
        if require_assignment && self.assigned.is_empty() {
            return Err(reject_java_no_subscription_or_assignment());
        }
        let started = Instant::now();
        let result = self.fetch_assigned(max_wait_ms).await;
        match result {
            Ok(recs) => {
                let elapsed = started.elapsed();
                self.m_fetch_latency.record(elapsed);
                let _ = self.m_fetch_rounds.fetch_add(1, Ordering::Relaxed);
                let n = u64::try_from(recs.len()).unwrap_or(u64::MAX);
                let _ = self.m_records.fetch_add(n, Ordering::Relaxed);
                let bytes = if let Some(bytes) = note_returned_totals(
                    &mut self.fetch_return_totals,
                    &mut self.topic_metrics,
                    recs.len(),
                    elapsed,
                ) {
                    bytes
                } else {
                    account_fetched_delivery(&mut self.topic_metrics, &recs, elapsed)
                };
                let _ = self.m_bytes.fetch_add(bytes, Ordering::Relaxed);
                let recs = if intercept {
                    self.cfg.interceptors.on_consume(recs)
                } else {
                    recs
                };
                Ok(ConsumerRecords::from(recs))
            }
            Err(Error::Wakeup) => {
                let _ = self.take_wakeup();
                Err(Error::Wakeup)
            }
            Err(e) => {
                let _ = self.m_errors.fetch_add(1, Ordering::Relaxed);
                Err(e)
            }
        }
    }

    /// Fetch with its own `fetch.max.wait.ms` (Java `poll(Duration)`).
    ///
    /// A cancelled one-shot future leaves
    /// [`ConsumerConfig::max_wait_ms`](crate::ConsumerConfig::max_wait_ms)
    /// intact. Nothing assigned is the same Java `IllegalStateException` as
    /// [`Self::fetch`].
    pub async fn fetch_timeout(&mut self, timeout: Duration) -> Result<ConsumerRecords> {
        self.fetch_records_timeout(timeout, true, true).await
    }

    async fn fetch_records_timeout(
        &mut self,
        timeout: Duration,
        require_assignment: bool,
        intercept: bool,
    ) -> Result<ConsumerRecords> {
        // Carry the one-shot value through the future instead of mutating cfg:
        // cancellation during a quota wait must not change later poll settings.
        self.fetch_records(require_assignment, duration_millis_i32(timeout), intercept)
            .await
    }

    /// Wait [`ConsumerConfig::retry_backoff`] (exponential) unless a wakeup arrives.
    /// Wait out a fetch retry and drop a leader socket that closes during it.
    async fn sleep_fetch_retry(&mut self, attempt: u32, deadline: Instant) -> Result<()> {
        if self.woken() {
            return Err(Error::Wakeup);
        }
        let delay = crate::config::retry_backoff_delay(
            self.cfg.retry_backoff,
            self.cfg.retry_backoff_max,
            attempt,
        );
        if delay.is_zero() || Instant::now() >= deadline {
            return Ok(());
        }
        let rest = delay.min(deadline.saturating_duration_since(Instant::now()));
        let sleep = tokio::time::sleep(rest);
        tokio::pin!(sleep);
        let mut wakeup = self.wakeup_tx.subscribe();
        let mut watch = !self.conns.is_empty()
            || self
                .cluster
                .brokers
                .values()
                .any(|addr| addr == self.conn.addr());
        loop {
            let mut nodes: Vec<i32> = self.conns.keys().copied().collect();
            if let Some((&id, _)) = self
                .cluster
                .brokers
                .iter()
                .find(|(_, addr)| *addr == self.conn.addr())
            {
                if !nodes.contains(&id) {
                    nodes.push(id);
                }
            }
            tokio::select! {
                biased;
                result = wakeup.wait_for(|on| *on) => {
                    drop(result);
                    return Err(Error::Wakeup);
                }
                () = &mut sleep => return Ok(()),
                _closed = self.watch_muted_fetch_sockets(&nodes), if watch => {
                    watch = !self.conns.is_empty();
                }
            }
        }
    }

    /// ListOffsets can lose a response even when every reconnect succeeds.
    /// Apply the request backoff once per retry round within the caller's budget.
    pub(super) async fn sleep_offset_retry(
        &mut self,
        attempt: u32,
        deadline: Instant,
    ) -> Result<()> {
        self.reject_pending_wakeup()?;
        let delay = crate::config::retry_backoff_delay(
            self.cfg.retry_backoff,
            self.cfg.retry_backoff_max,
            attempt,
        );
        if delay.is_zero() {
            return Ok(());
        }
        let now = Instant::now();
        if now >= deadline {
            return Ok(());
        }
        let rest = delay.min(deadline.saturating_duration_since(now));
        let mut rx = self.wakeup_tx.subscribe();
        // The channel can still carry a notification consumed by a previous call.
        let flag = &self.wakeup;
        tokio::select! {
            biased;
            result = rx.wait_for(|_| flag.load(Ordering::SeqCst)) => {
                drop(result);
                self.reject_pending_wakeup()
            }
            _ = tokio::time::sleep(rest) => Ok(())
        }
    }

    async fn fetch_assigned(&mut self, max_wait_ms: i32) -> Result<Vec<FetchedRecord>> {
        if let Some(ready) = self.take_ready().await {
            return Ok(ready);
        }
        if self.assigned.is_empty() {
            return Ok(Vec::new());
        }
        if self.cfg.buffer_memory > 0 && self.buffered_bytes >= self.cfg.buffer_memory {
            return Ok(Vec::new());
        }
        if !self.pending.is_empty() && self.retained_batch_blocked() {
            // The pending scan can yield. Preserve the wakeup check that
            // fetch_assigned_loop would make before detaching held batches.
            if self.woken() {
                return Err(Error::Wakeup);
            }
            return Ok(Vec::new());
        }
        let started = Instant::now();
        let deadline = started + self.cfg.request_timeout;
        let poll_deadline =
            started + Duration::from_millis(u64::try_from(max_wait_ms).unwrap_or(0));
        let mut rollback = FetchRollback {
            epoch_len: Some(self.capture_fetch_rollback()),
            consumer: self,
        };
        let records = rollback
            .consumer
            .fetch_assigned_inner(deadline, poll_deadline, max_wait_ms)
            .await?;
        rollback.epoch_len = None;
        Ok(records)
    }

    fn capture_fetch_rollback(&mut self) -> usize {
        let epoch_len = self.fetched_epochs.len();
        self.fetch_rollback.clear();
        self.fetch_rollback
            .reserve(self.assigned.len().max(epoch_len));
        for slot in 0..self.assigned.len() {
            let offset = self
                .assigned
                .get(slot)
                .map(|(_, _, offset)| *offset)
                .unwrap_or(0);
            let epoch = self
                .fetched_epochs
                .get(slot)
                .copied()
                .unwrap_or(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH);
            self.fetch_rollback.push((offset, epoch));
        }
        if epoch_len > self.assigned.len() {
            for epoch in self.fetched_epochs.iter().skip(self.assigned.len()) {
                self.fetch_rollback.push((0, *epoch));
            }
        }
        epoch_len
    }

    fn restore_fetch_rollback(&mut self, epoch_len: usize) {
        for slot in 0..self.assigned.len().min(self.fetch_rollback.len()) {
            let (Some(entry), Some((offset, _))) =
                (self.assigned.get_mut(slot), self.fetch_rollback.get(slot))
            else {
                break;
            };
            if entry.2 == *offset {
                continue;
            }
            entry.2 = *offset;
            // Held batches start where the abandoned round stopped, and the
            // transaction state is that far ahead too. Both would skip records.
            let (topic, partition) = (Arc::clone(&entry.0), entry.1);
            self.drop_retained_for(&topic, partition);
            let _state = self.aborted.remove(&topic, partition);
        }
        self.fetched_epochs.clear();
        self.fetched_epochs.extend(
            self.fetch_rollback
                .iter()
                .take(epoch_len)
                .map(|(_, epoch)| *epoch),
        );
    }

    async fn fetch_assigned_inner(
        &mut self,
        deadline: Instant,
        poll_deadline: Instant,
        max_wait_ms: i32,
    ) -> Result<Vec<FetchedRecord>> {
        let mut completed = std::mem::replace(&mut self.fetch_completed, PartitionMap::new());
        completed.clear();
        let result = self
            .fetch_assigned_loop(&mut completed, deadline, poll_deadline, max_wait_ms)
            .await;
        self.fetch_completed = completed;
        result
    }

    fn place_fetch_chunk() -> usize {
        1024
    }

    /// Plan one fetch for each assigned partition.
    ///
    /// A paused, completed, or retained partition is skipped. The first
    /// missing leader stops the walk and returns true.
    fn place_assigned_fetches(
        &self,
        by_leader: &mut HashMap<i32, HashMap<Arc<str>, Vec<FetchPartition>>>,
        completed: &PartitionMap<()>,
    ) -> bool {
        let cluster = &self.cluster;
        let mut cached_topic = None;
        let mut cached_name: Option<&str> = None;
        let mut leaders: &[i32] = &[];
        let mut epochs: &[i32] = &[];
        let mut paused_parts: Option<&HashMap<i32, ()>> = None;
        let mut completed_parts: Option<&HashMap<i32, ()>> = None;
        let mut retained_parts: Option<&HashMap<i32, HeldFetch>> = None;
        for (slot, (topic, part, offset)) in self.assigned.iter().enumerate() {
            if !reuse_topic_cache(&mut cached_topic, &mut cached_name, topic) {
                leaders = cluster.leader_ids(topic.as_ref());
                epochs = cluster.leader_epochs_of(topic.as_ref());
                paused_parts = self.paused.topic_partitions(topic.as_ref());
                completed_parts = completed.topic_partitions(topic.as_ref());
                retained_parts = self.retained.topic_partitions(topic.as_ref());
            }
            let skipped = paused_parts.is_some_and(|parts| parts.contains_key(part))
                || completed_parts.is_some_and(|parts| parts.contains_key(part))
                || retained_parts.is_some_and(|parts| parts.contains_key(part));
            if !skipped {
                let preferred = if self.cfg.rack.is_some() {
                    self.preferred.get(topic, *part).copied()
                } else {
                    None
                };
                let leader = cached_leader(leaders, *part);
                let preferred_known =
                    preferred.is_some_and(|node| cluster.brokers.contains_key(&node));
                let node = fetch_target(preferred, preferred_known, leader);
                match node {
                    Some(node) => {
                        let planned = FetchPartition {
                            partition: *part,
                            current_leader_epoch: cached_epoch(epochs, *part),
                            fetch_offset: *offset,
                            last_fetched_epoch: self
                                .fetched_epochs
                                .get(slot)
                                .copied()
                                .unwrap_or(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH),
                            log_start_offset: INVALID_LOG_START_OFFSET,
                            partition_max_bytes: self.cfg.max_partition_fetch_bytes,
                            replica_directory_id: [0; 16],
                        };
                        let topics = by_leader.entry(node).or_default();
                        if let Some(parts) = topics.get_mut(topic.as_ref()) {
                            parts.push(planned);
                        } else {
                            let _ = topics.insert(Arc::clone(topic), vec![planned]);
                        }
                    }
                    None => return true,
                }
            }
        }
        false
    }

    /// Clear every planned partition list.
    ///
    /// Topic names stay in the map so the next plan can reuse them.
    fn clear_fetch_plan(plan: &mut HashMap<i32, HashMap<Arc<str>, Vec<FetchPartition>>>) {
        for topics in plan.values_mut() {
            for parts in topics.values_mut() {
                parts.clear();
            }
        }
    }

    /// Drop topics that this plan left empty, and leaders that have none left.
    ///
    /// A topic that still has partitions stays, including its list allocation.
    async fn prune_fetch_plan(plan: &mut HashMap<i32, HashMap<Arc<str>, Vec<FetchPartition>>>) {
        let nodes: Vec<i32> = plan.keys().copied().collect();
        let mut drop_nodes = Vec::new();
        for node in nodes {
            if let Some(topics) = plan.get_mut(&node) {
                Self::prune_empty_topics(topics).await;
                if topics.is_empty() {
                    drop_nodes.push(node);
                }
            }
        }
        for node in drop_nodes {
            let _removed = plan.remove(&node);
        }
    }

    async fn prune_empty_topics(topics: &mut HashMap<Arc<str>, Vec<FetchPartition>>) {
        let mut pending = std::mem::take(topics);
        let mut kept = Vec::new();
        loop {
            let keys: Vec<Arc<str>> = pending
                .keys()
                .take(Self::place_fetch_chunk())
                .cloned()
                .collect();
            if keys.is_empty() {
                break;
            }
            let full = keys.len() == Self::place_fetch_chunk();
            for key in keys {
                if let Some(parts) = pending.remove(&key) {
                    if !parts.is_empty() {
                        kept.push((key, parts));
                    }
                }
            }
            if !full {
                break;
            }
            tokio::task::yield_now().await;
        }
        if topics.capacity() < pending.capacity() {
            *topics = pending;
        }
        for (topic, parts) in kept {
            let _stored = topics.insert(topic, parts);
        }
    }

    /// True when every assigned partition is paused or already fetched.
    ///
    /// The first partition that is still fetching stops the walk.
    fn assigned_fetches_finished(
        assigned: &[(Arc<str>, i32, i64)],
        paused: &PartitionMap<()>,
        completed: &PartitionMap<()>,
    ) -> bool {
        for (topic, partition, _) in assigned {
            if !paused.contains(topic, *partition) && !completed.contains(topic, *partition) {
                return false;
            }
        }
        true
    }

    async fn fetch_assigned_loop(
        &mut self,
        completed: &mut PartitionMap<()>,
        deadline: Instant,
        poll_deadline: Instant,
        max_wait_ms: i32,
    ) -> Result<Vec<FetchedRecord>> {
        let mut attempt = 0u32;
        let mut out = self.take_fetch_records();
        let mut out_bytes = 0usize;
        reset_fetch_totals(&mut self.fetch_return_totals);
        loop {
            if self.woken() {
                self.park_fetch_records(out);
                return Err(Error::Wakeup);
            }
            if let Some(body) = self.detach_unpaused_retained() {
                let mut fenced = Vec::new();
                let mut need_offsets = Vec::new();
                let mut budget_reached = false;
                let _retry = self
                    .apply_fetch_body(
                        -1,
                        body,
                        &mut FetchRound {
                            out: &mut out,
                            out_bytes: &mut out_bytes,
                            fenced: &mut fenced,
                            need_offsets: &mut need_offsets,
                            completed,
                            budget_reached: &mut budget_reached,
                        },
                    )
                    .await?;
                if budget_reached {
                    return Ok(self.finish_fetch(out, out_bytes).await);
                }
            }
            let metadata_stale = assignment_metadata_stale(
                &self.assigned,
                completed,
                &self.cluster,
                self.cfg.metadata_max_age,
            );
            if metadata_stale {
                let mut topics = std::mem::take(&mut self.metadata_topics);
                fill_reused_topics(
                    &mut topics,
                    self.assigned.iter().filter_map(|(topic, partition, _)| {
                        (!completed.contains(topic, *partition)).then_some(topic.as_ref())
                    }),
                );
                if Instant::now() >= deadline {
                    self.restore_metadata_topics(topics);
                    return self
                        .fetched_or_timeout(out, out_bytes, Error::Timeout)
                        .await;
                }
                let cached = self.cached_fetch_nodes(completed);
                let nodes = self.fetch_redial_nodes(cached);
                // Known leaders reconnect while this metadata request runs.
                // A leader that moves is dialed again when the fetch plan is built.
                let refreshed = self
                    .refresh_metadata_while_dialing(&topics, &nodes, deadline)
                    .await;
                self.restore_metadata_topics(topics);
                if let Err(error) = refreshed {
                    // A later metadata refresh must not drop records already read.
                    return self.fetched_or_timeout(out, out_bytes, error).await;
                }
            }
            let mut by_leader = std::mem::take(&mut self.fetch_plan);
            Self::clear_fetch_plan(&mut by_leader);
            let missing_leader = self.place_assigned_fetches(&mut by_leader, completed);
            Self::prune_fetch_plan(&mut by_leader).await;
            if missing_leader {
                if Instant::now() >= deadline {
                    self.fetch_plan = by_leader;
                    return if !out.is_empty() {
                        Ok(self.finish_fetch(out, out_bytes).await)
                    } else {
                        self.park_fetch_records(out);
                        Err(Error::Timeout)
                    };
                }
                if let Err(error) = self.sleep_fetch_retry(attempt, deadline).await {
                    self.fetch_plan = by_leader;
                    self.park_fetch_records(out);
                    return Err(error);
                }
                attempt = attempt.saturating_add(1);
                if Instant::now() >= deadline {
                    self.fetch_plan = by_leader;
                    return if !out.is_empty() {
                        Ok(self.finish_fetch(out, out_bytes).await)
                    } else {
                        self.park_fetch_records(out);
                        Err(Error::Timeout)
                    };
                }
                let mut topics = std::mem::take(&mut self.metadata_topics);
                fill_reused_topics(
                    &mut topics,
                    self.assigned.iter().map(|(topic, _, _)| topic.as_ref()),
                );
                let cached = self.cached_fetch_nodes(completed);
                let nodes = self.fetch_redial_nodes(cached);
                self.cluster
                    .invalidate_topics(topics.iter().map(String::as_str));
                let refreshed = self
                    .refresh_metadata_while_dialing(&topics, &nodes, deadline)
                    .await;
                self.restore_metadata_topics(topics);
                if let Err(error) = refreshed {
                    self.fetch_plan = by_leader;
                    return self.fetched_or_timeout(out, out_bytes, error).await;
                }
                self.fetch_plan = by_leader;
                continue;
            }
            let retired = self
                .fetch_sessions
                .keys()
                .filter(|node| {
                    !by_leader.contains_key(node)
                        && !self.inflight_nodes.contains(node)
                        && !self.ahead.is_busy(**node)
                })
                .copied()
                .collect();
            if let Err(error) = self
                .retire_fetch_sessions(retired, deadline.min(poll_deadline))
                .await
            {
                self.fetch_plan = by_leader;
                self.park_fetch_records(out);
                return Err(error);
            }
            if by_leader.is_empty() {
                self.fetch_plan = by_leader;
                return Ok(self.finish_fetch(out, out_bytes).await);
            }
            if !self.fetch_throttles.is_empty() {
                let now = Instant::now();
                self.fetch_throttles.retain(|_, until| *until > now);
                let mut earliest: Option<(i32, Instant)> = None;
                by_leader.retain(|node, _| {
                    if let Some(until) = self.fetch_throttles.get(node) {
                        earliest = Some(match earliest {
                            Some((id, old)) if old <= *until => (id, old),
                            _ => (*node, *until),
                        });
                        false
                    } else {
                        true
                    }
                });
                if by_leader.is_empty() {
                    // Deliver previously accumulated work before waiting for
                    // any muted peer; no fetch/position advance for that peer.
                    if !out.is_empty() {
                        self.fetch_plan = by_leader;
                        return Ok(self.finish_fetch(out, out_bytes).await);
                    }
                    if now >= deadline {
                        self.fetch_plan = by_leader;
                        self.park_fetch_records(out);
                        return Err(Error::Timeout);
                    }
                    if now >= poll_deadline {
                        self.fetch_plan = by_leader;
                        return Ok(self.finish_fetch(out, out_bytes).await);
                    }
                    if let Some((_, until)) = earliest {
                        let wake = until.min(deadline).min(poll_deadline);
                        let mut rx = self.wakeup_tx.subscribe();
                        let muted: Vec<i32> = self.fetch_throttles.keys().copied().collect();
                        // The quota wait is off the fetch read. Every muted
                        // leader is watched, not only the soonest one.
                        tokio::select! {
                            biased;
                            result = rx.wait_for(|on| *on) => {
                                drop(result);
                                self.fetch_plan = by_leader;
                                self.park_fetch_records(out);
                                return Err(Error::Wakeup);
                            }
                            _closed = self.watch_muted_fetch_sockets(&muted) => {}
                            _ = tokio::time::sleep(wake.saturating_duration_since(now)) => {}
                        }
                        self.fetch_plan = by_leader;
                        continue;
                    }
                }
            }
            // A retry plans only what is missing from this poll.
            if completed.is_empty() {
                self.drop_unplanned_ahead(&by_leader).await;
            }
            let wait = max_wait_ms.min(duration_millis_i32(
                poll_deadline.saturating_duration_since(Instant::now()),
            ));
            let fetched = self
                .fetch_from_leaders(&mut by_leader, deadline, wait)
                .await;
            let mut unanswered = std::mem::take(&mut self.ahead.lost);
            self.fetch_plan = by_leader;
            let mut bodies = match fetched {
                Ok(bodies) => bodies,
                // Dialing or waiting out the deadline must not roll back records
                // this poll already took from an earlier leader.
                Err(error) => return self.fetched_or_timeout(out, out_bytes, error).await,
            };
            // ThrottleTimeMs is the first INT32 on every negotiated Fetch
            // version. Observe every completed response's header before the
            // record budget can discard another peer's body. Normal decoding
            // retains responsibility for truncated/invalid response errors.
            for reply in &bodies {
                if reply.version < 8 {
                    continue;
                }
                let Ok(body) = &reply.body else { continue };
                let mut header = body.as_ref();
                if let Ok(millis) = crate::protocol::buf::get_i32(&mut header) {
                    self.observe_fetch_throttle(reply.node, millis, reply.received_at);
                }
            }
            // Decode each envelope once, before any record application. Validate
            // every session even when the record budget will discard its body.
            let mut decoded = self.take_decoded(bodies.len());
            for reply in bodies.drain(..) {
                decoded.push(self.decode_fetch_reply(reply).await);
            }
            self.park_replies(bodies);
            unanswered |= decoded.iter().any(|reply| reply.early);
            decoded.retain_mut(|reply| {
                let Ok(body) = &mut reply.body else {
                    return true;
                };
                if !reply.early {
                    return true;
                }
                let Some(stale) = self.stale_ahead(reply.node, body) else {
                    return false;
                };
                body.stale = stale;
                true
            });
            self.launch_ahead(&decoded).await;
            let mut retry = FetchRetry::None;
            let mut fenced = Vec::new();
            let mut need_offsets = Vec::new();
            let mut budget_reached = false;
            for reply in decoded.drain(..) {
                let node = reply.node;
                let body = match reply.body {
                    Ok(body) => body,
                    Err(_) if reply.recovery.is_some() => {
                        if let Some(recovery) = reply.recovery {
                            retry = retry.merge(recovery);
                        }
                        continue;
                    }
                    Err(e) if e.is_retriable() || matches!(e, Error::Closed) => {
                        let used_bootstrap = !self.conns.contains_key(&node)
                            && self
                                .cluster
                                .brokers
                                .get(&node)
                                .is_some_and(|addr| addr == self.conn.addr());
                        self.note_fetch_redial(node);
                        self.drop_node(node).await;
                        if used_bootstrap {
                            self.conn.close();
                            self.conn.release_if_closed().await;
                        }
                        retry = retry.merge(FetchRetry::Backoff);
                        continue;
                    }
                    Err(e) => {
                        self.park_fetch_records(out);
                        return Err(e);
                    }
                };
                let applied = self
                    .apply_fetch_body(
                        node,
                        body,
                        &mut FetchRound {
                            out: &mut out,
                            out_bytes: &mut out_bytes,
                            fenced: &mut fenced,
                            need_offsets: &mut need_offsets,
                            completed,
                            budget_reached: &mut budget_reached,
                        },
                    )
                    .await;
                if applied.is_err() {
                    if let Some(session) = self.fetch_sessions.get_mut(&node) {
                        session.reset();
                    }
                }
                retry = retry.merge(applied?);
                self.ahead.over_budget = budget_reached;
                if budget_reached {
                    break;
                }
            }
            self.park_decoded(decoded);
            if unanswered && out.is_empty() && !budget_reached {
                // The early request did not wait for data, or the cursor moved
                // since. Send an ordinary one before reporting an empty poll.
                completed.clear();
                retry = retry.merge(FetchRetry::Redirect);
            }
            if !need_offsets.is_empty() {
                // Start with one ListOffsets per leader. A timeout keeps
                // completed resets and leaves the rest for the next poll.
                let listed = self.list_offset_queries(&need_offsets, deadline).await;
                let mut dropped = Vec::with_capacity(need_offsets.len());
                for ((topic, partition, _), found) in need_offsets.iter().zip(&listed.values) {
                    let Some(offset) = reset_position(found.0) else {
                        self.drop_pending_many(&dropped);
                        self.park_fetch_records(out);
                        return Err(Error::protocol(format!(
                            "ListOffsets returned no reset offset for {topic}-{partition}"
                        )));
                    };
                    self.advance(topic, *partition, offset);
                    self.set_last_fetched_epoch(
                        topic,
                        *partition,
                        crate::RecordBatch::NO_PARTITION_LEADER_EPOCH,
                    );
                    dropped.push((topic.as_ref(), *partition));
                    let _ = completed.insert_shared(topic, *partition, ());
                }
                self.drop_pending_many(&dropped);
                if let Some(error) = listed.error {
                    // Records already fetched stay delivered. Partitions
                    // still out of range are placed on the next poll.
                    if matches!(error, Error::Timeout) && !out.is_empty() {
                        return Ok(self.finish_fetch(out, out_bytes).await);
                    }
                    self.park_fetch_records(out);
                    return Err(error);
                }
            }
            if !fenced.is_empty() {
                fenced.sort();
                fenced.dedup();
                let recovery = self.recover_leader_epochs(&fenced, deadline).await;
                let mut cuts = Vec::with_capacity(fenced.len());
                for (topic, partition) in &fenced {
                    if let Ok(cursor) = self.fetch_cursor(topic.as_ref(), *partition) {
                        cuts.push((topic.as_ref(), *partition, cursor));
                    }
                }
                out_bytes = out_bytes.saturating_sub(drop_records_at_cursors(&mut out, &cuts));
                match recovery {
                    Ok(()) => retry = retry.merge(FetchRetry::Backoff),
                    // Keep records that are still below the recovered cursor.
                    // A timeout must not roll the successful fetches back.
                    Err(Error::Timeout) if !out.is_empty() => {
                        return Ok(self.finish_fetch(out, out_bytes).await);
                    }
                    Err(error) => {
                        self.park_fetch_records(out);
                        return Err(error);
                    }
                }
            }
            if budget_reached {
                return Ok(self.finish_fetch(out, out_bytes).await);
            }
            let all_done = Self::assigned_fetches_finished(&self.assigned, &self.paused, completed);
            if !all_done && retry.should_retry() {
                if Instant::now() >= deadline {
                    return if !out.is_empty() {
                        Ok(self.finish_fetch(out, out_bytes).await)
                    } else {
                        self.park_fetch_records(out);
                        Err(Error::Timeout)
                    };
                }
                if retry.needs_backoff() {
                    self.sleep_fetch_retry(attempt, deadline).await?;
                    attempt = attempt.saturating_add(1);
                    if Instant::now() >= deadline {
                        return if !out.is_empty() {
                            Ok(self.finish_fetch(out, out_bytes).await)
                        } else {
                            self.park_fetch_records(out);
                            Err(Error::Timeout)
                        };
                    }
                    if retry == FetchRetry::Backoff {
                        let mut topics = std::mem::take(&mut self.metadata_topics);
                        fill_reused_topics(
                            &mut topics,
                            self.assigned.iter().map(|(topic, _, _)| topic.as_ref()),
                        );
                        let nodes = self.fetch_redial_nodes(Vec::new());
                        let refreshed = self
                            .refresh_metadata_while_dialing(&topics, &nodes, deadline)
                            .await;
                        self.restore_metadata_topics(topics);
                        if let Err(error) = refreshed {
                            return self.fetched_or_timeout(out, out_bytes, error).await;
                        }
                    }
                }
                continue;
            }
            return Ok(self.finish_fetch(out, out_bytes).await);
        }
    }

    /// Deliver records already taken when a later step times out.
    ///
    /// Any other error still fails the fetch, and the caller rolls the cursors
    /// back. A timeout with nothing in hand is a timeout.
    async fn fetched_or_timeout(
        &mut self,
        out: Vec<FetchedRecord>,
        out_bytes: usize,
        error: Error,
    ) -> Result<Vec<FetchedRecord>> {
        if matches!(error, Error::Timeout) && !out.is_empty() {
            Ok(self.finish_fetch(out, out_bytes).await)
        } else {
            self.park_fetch_records(out);
            Err(error)
        }
    }

    /// Replies that finished while this poll was dialing or out of time.
    ///
    /// Brokers that are still running stay parked. Nothing ready is a timeout.
    fn ready_fetches_or_timeout(&mut self) -> Result<Vec<FetchReply>> {
        let Some(mut set) = self.inflight_fetches.take() else {
            return Err(Error::Timeout);
        };
        let mut ready = self.take_replies(0);
        if let Err(error) = reap_fetch_replies(
            &mut set,
            &mut self.conns,
            &mut self.fetch_sessions,
            &mut ready,
        ) {
            self.park_replies(ready);
            self.inflight_fetches = Some(set);
            return Err(error);
        }
        ready.sort_by_key(|reply| reply.node);
        for reply in &ready {
            let _ = self.inflight_nodes.remove(&reply.node);
        }
        if set.is_empty() {
            self.inflight_nodes.clear();
        } else {
            self.inflight_fetches = Some(set);
        }
        if ready.is_empty() {
            self.park_replies(ready);
            Err(Error::Timeout)
        } else {
            Ok(ready)
        }
    }

    /// Drop leader sockets a wakeup will not use again.
    ///
    /// Clearing the map drops each connection. The idle watch is aborted with
    /// that drop, so the broker stays in its read until the watch is scheduled.
    pub(super) async fn discard_leader_sockets(&mut self) {
        let nodes: Vec<i32> = self.conns.keys().copied().collect();
        for node in nodes {
            self.drop_node(node).await;
        }
    }

    async fn fetch_from_leaders(
        &mut self,
        by_leader: &mut HashMap<i32, HashMap<Arc<str>, Vec<FetchPartition>>>,
        deadline: Instant,
        max_wait: i32,
    ) -> Result<Vec<FetchReply>> {
        if self.woken() {
            self.discard_leader_sockets().await;
            return Err(Error::Wakeup);
        }
        let mut rx = self.wakeup_tx.subscribe();
        tokio::select! {
            biased;
            () = async { drop(rx.wait_for(|on| *on).await) } => {
                // Cancelling the fetch only schedules aborts for leader reads
                // that were already sent. Wait until those tasks leave.
                self.finish_cancelled_fetches().await;
                self.discard_leader_sockets().await;
                Err(Error::Wakeup)
            }
            result = self.fetch_from_leaders_io(by_leader, deadline, max_wait) => {
                result
            }
        }
    }

    async fn fetch_from_leaders_io(
        &mut self,
        by_leader: &mut HashMap<i32, HashMap<Arc<str>, Vec<FetchPartition>>>,
        deadline: Instant,
        max_wait: i32,
    ) -> Result<Vec<FetchReply>> {
        let mut nodes = self.take_leaders(by_leader.len());
        nodes.extend(
            by_leader
                .keys()
                .filter(|node| !self.ahead.is_busy(**node))
                .copied(),
        );
        nodes.sort_unstable();
        let min_bytes = self.cfg.min_bytes;
        let max_bytes = if self.cfg.buffer_memory > 0 {
            let headroom = self.cfg.buffer_memory.saturating_sub(self.buffered_bytes);
            if self.buffered_bytes == 0 {
                self.cfg.max_bytes
            } else {
                self.cfg
                    .max_bytes
                    .min(i32::try_from(headroom).unwrap_or(i32::MAX))
                    .max(1)
            }
        } else {
            self.cfg.max_bytes
        };
        let isolation_level = self.cfg.isolation_level.as_i8();
        if deadline.saturating_duration_since(Instant::now()).is_zero() {
            return self.ready_fetches_or_timeout();
        }
        let rack = self.rack_id.clone();
        let mut name_ids: HashMap<Arc<str>, [u8; 16]> = HashMap::new();
        for by_topic in by_leader.values() {
            for (topic, partitions) in by_topic {
                let current = self.name_to_id.get(topic.as_ref()).copied();
                let captured = self.assigned_topic_ids.get(topic.as_ref());
                let mut bound = None;
                for partition in partitions {
                    if let Some(id) = captured
                        .and_then(|parts| parts.get(&partition.partition))
                        .copied()
                    {
                        if current.is_some_and(|current| current != id)
                            || bound.is_some_and(|bound| bound != id)
                        {
                            return Err(Error::broker(
                                crate::error::UNKNOWN_TOPIC_ID,
                                "assigned topic identity changed",
                            ));
                        }
                        bound = Some(id);
                    }
                }
                // Metadata already carries this id. Remember only an assigned id it lacks.
                if current.is_none() {
                    if let Some(id) = bound.filter(|id| *id != [0; 16]) {
                        let _previous = name_ids.insert(Arc::clone(topic), id);
                    }
                }
            }
        }
        let early = nodes.len() < by_leader.len();
        let collect_parallel = nodes.len() > 1 || early || self.inflight_fetches.is_some();
        let mut queue = nodes;
        let mut connected = self.take_connected(queue.len());
        if collect_parallel && queue.is_empty() {
            self.park_leaders(queue);
        } else if collect_parallel {
            match self
                .connect_parallel_fetch_nodes(queue, &mut connected, by_leader, deadline)
                .await
            {
                Ok(()) => {}
                Err(Error::Timeout) => {
                    self.park_connected(connected);
                    return self.ready_fetches_or_timeout();
                }
                Err(error) => {
                    self.park_connected(connected);
                    return Err(error);
                }
            }
        } else {
            let mut queued: HashSet<i32> = queue.iter().copied().collect();
            let mut connected_seen: HashSet<i32> = connected.iter().copied().collect();
            while let Some(node) = queue.pop() {
                let _ = queued.remove(&node);
                if connected_seen.contains(&node) {
                    continue;
                }
                let rest = deadline.saturating_duration_since(Instant::now());
                if rest.is_zero() {
                    if connected.is_empty() {
                        return self.ready_fetches_or_timeout();
                    }
                    break;
                }
                let preferred_only =
                    is_preferred_only_target(&self.preferred, &self.cluster, node, by_leader);
                let connected_ok = if preferred_only {
                    match self.connect_preferred_once(node, deadline).await {
                        Ok(()) => true,
                        Err(error) => {
                            if !reroute_unreachable_preferred(
                                &mut self.preferred,
                                &self.cluster,
                                node,
                                by_leader,
                            ) {
                                if matches!(error, Error::Timeout) {
                                    return self.ready_fetches_or_timeout();
                                }
                                return Err(Error::Timeout);
                            }
                            false
                        }
                    }
                } else {
                    match self
                        .connect_node_inner(node, !collect_parallel, deadline)
                        .await
                    {
                        Ok(()) => true,
                        Err(Error::Timeout) => {
                            if connected.is_empty() {
                                return self.ready_fetches_or_timeout();
                            }
                            break;
                        }
                        Err(error) => return Err(error),
                    }
                };
                if connected_ok {
                    connected.push(node);
                    let _ = connected_seen.insert(node);
                    continue;
                }
                enqueue_missing_leaders(
                    &mut queue,
                    &mut queued,
                    &connected_seen,
                    by_leader.keys().copied(),
                );
            }
            self.park_leaders(queue);
        }
        let nodes: Vec<i32> = connected;
        // Dialing spent part of the deadline. The broker wait and the RPC
        // timeout are the time still left, not the time that remained before
        // the first connection.
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            self.park_connected(nodes);
            return self.ready_fetches_or_timeout();
        }
        let max_wait = max_wait.min(duration_millis_i32(timeout));
        if !collect_parallel {
            let mut out = self.take_replies(nodes.len());
            let mut node_at = 0usize;
            while let Some(node) = nodes.get(node_at).copied() {
                node_at = node_at.saturating_add(1);
                let timeout = deadline.saturating_duration_since(Instant::now());
                if timeout.is_zero() {
                    if !out.is_empty() {
                        self.park_connected(nodes);
                        return Ok(out);
                    }
                    self.park_replies(out);
                    self.park_connected(nodes);
                    return self.ready_fetches_or_timeout();
                }
                let max_wait = max_wait.min(duration_millis_i32(timeout));
                let Some(by_topic) = by_leader.get(&node) else {
                    continue;
                };
                let topics = fetch_topics(by_topic, &name_ids, &self.name_to_id);
                let reuse_bootstrap = !self.conns.contains_key(&node)
                    && self
                        .cluster
                        .brokers
                        .get(&node)
                        .is_some_and(|addr| addr == self.conn.addr())
                    && self.conn.fetch_version() >= 0;
                let (fetch_version, body) = {
                    // Each leader speaks its own negotiated Fetch version; a
                    // newer bootstrap never forces its schema on an older
                    // leader (KL03-22, mirrors KL03-11). The same broker's
                    // bootstrap connection already negotiated that schema.
                    let fetch_version = if reuse_bootstrap {
                        self.conn.fetch_version()
                    } else {
                        self.conns
                            .get(&node)
                            .ok_or_else(|| Error::protocol("missing fetch conn"))?
                            .fetch_version()
                    };
                    if fetch_version < 0 {
                        self.park_replies(out);
                        self.park_connected(nodes);
                        return Err(Error::Unsupported(format!(
                            "broker at {} does not support Fetch v4-17",
                            if reuse_bootstrap {
                                self.conn.addr()
                            } else {
                                self.conns.get(&node).map(|conn| conn.addr()).unwrap_or("")
                            }
                        )));
                    }
                    let request = self
                        .fetch_sessions
                        .entry(node)
                        .or_default()
                        .prepare(topics.as_slice(), fetch_version)
                        .await;
                    let mut encoded = bytes::BytesMut::new();
                    encode_fetch_request_topics(
                        &mut encoded,
                        fetch_version,
                        max_wait,
                        min_bytes,
                        max_bytes,
                        isolation_level,
                        &request.topics,
                        rack.as_deref(),
                        request.metadata,
                        &request.forgotten,
                    )?;
                    let encode = |buf: &mut bytes::BytesMut| {
                        buf.extend_from_slice(&encoded);
                        Ok(())
                    };
                    let body = if reuse_bootstrap {
                        self.conn
                            .roundtrip(FETCH, fetch_version, encode, timeout)
                            .await
                    } else {
                        let Some(conn) = self.conns.get_mut(&node) else {
                            if let Some(session) = self.fetch_sessions.get_mut(&node) {
                                session.reclaim_request_partitions(request);
                            }
                            return Err(Error::protocol("missing fetch conn"));
                        };
                        conn.roundtrip(FETCH, fetch_version, encode, timeout).await
                    };
                    if let Some(session) = self.fetch_sessions.get_mut(&node) {
                        session.reclaim_request_partitions(request);
                    }
                    (fetch_version, body)
                };
                out.push(FetchReply {
                    node,
                    version: fetch_version,
                    received_at: Instant::now(),
                    body,
                    early: false,
                });
            }
            self.park_connected(nodes);
            return Ok(out);
        }
        let mut inflight = InflightFetches {
            set: Some(self.inflight_fetches.take().unwrap_or_default()),
            pending: std::mem::take(&mut self.inflight_nodes),
        };
        // Only requests that no poll has waited for hold up a reply in hand. A
        // caught-up leader answers late, and would cost every poll the window.
        let mut fresh: HashSet<i32> = self
            .ahead
            .fresh_nodes()
            .filter(|node| by_leader.contains_key(node))
            .collect();
        self.ahead.mark_waited();
        let node_count = nodes.len();
        for index in 0..node_count {
            let Some(node) = nodes.get(index).copied() else {
                continue;
            };
            if inflight.pending.contains(&node) || self.ahead.is_busy(node) {
                continue;
            }
            let Some(by_topic) = by_leader.get(&node) else {
                continue;
            };
            let topics = fetch_topics(by_topic, &name_ids, &self.name_to_id);
            let fetch_version = {
                let Some(conn) = self.conns.get(&node) else {
                    self.park_connected(nodes);
                    self.abandon_fetch_flight(inflight).await;
                    return Err(Error::protocol("missing fetch conn"));
                };
                if conn.fetch_version() < 0 {
                    let addr = conn.addr().to_string();
                    self.park_connected(nodes);
                    self.abandon_fetch_flight(inflight).await;
                    return Err(Error::Unsupported(format!(
                        "broker at {addr} does not support Fetch v4-17"
                    )));
                }
                conn.fetch_version()
            };
            let Some(mut conn) = self.conns.remove(&node) else {
                self.park_connected(nodes);
                self.abandon_fetch_flight(inflight).await;
                return Err(Error::protocol("missing fetch conn"));
            };
            let request = self
                .fetch_sessions
                .entry(node)
                .or_default()
                .prepare(topics.as_slice(), fetch_version)
                .await;
            let mut encoded = bytes::BytesMut::new();
            if let Err(error) = encode_fetch_request_topics(
                &mut encoded,
                fetch_version,
                max_wait,
                min_bytes,
                max_bytes,
                isolation_level,
                &request.topics,
                rack.as_deref(),
                request.metadata,
                &request.forgotten,
            ) {
                if let Some(session) = self.fetch_sessions.get_mut(&node) {
                    session.reclaim_request_partitions(request);
                }
                self.park_connected(nodes);
                self.abandon_fetch_flight(inflight).await;
                return Err(error);
            }
            let _ = inflight.pending.insert(node);
            let _ = fresh.insert(node);
            let Some(set) = inflight.set.as_mut() else {
                if let Some(session) = self.fetch_sessions.get_mut(&node) {
                    session.reclaim_request_partitions(request);
                }
                self.park_connected(nodes);
                self.abandon_fetch_flight(inflight).await;
                return Err(Error::protocol("inflight fetch set missing"));
            };
            let handle = set.spawn(async move {
                let result = conn
                    .roundtrip(
                        FETCH,
                        fetch_version,
                        |buf| {
                            buf.extend_from_slice(&encoded);
                            Ok(())
                        },
                        timeout,
                    )
                    .await;
                (
                    FetchReply {
                        node,
                        version: fetch_version,
                        received_at: Instant::now(),
                        body: result,
                        early: false,
                    },
                    conn,
                    request,
                )
            });
            self.inflight_fetch_tasks.push(handle);
        }
        self.park_connected(nodes);
        let mut out = self.take_replies(inflight.pending.len());
        let mut first_reply: Option<Instant> = None;
        loop {
            let running = inflight.set.as_ref().is_some_and(|set| !set.is_empty());
            let early = by_leader.keys().any(|node| self.ahead.is_busy(*node));
            if !running && !early {
                break;
            }
            let rest = deadline.saturating_duration_since(Instant::now());
            let wait = match first_reply {
                Some(_) if fresh.is_empty() => break,
                Some(started) => multi_leader_grace(started.elapsed(), rest),
                None => rest,
            };
            if wait.is_zero() {
                break;
            }
            let joined = tokio::select! {
                biased;
                (node, reply) = self.next_ahead(by_leader), if early => {
                    let _ = fresh.remove(&node);
                    // A lost request ends the wait too: its broker needs an
                    // ordinary one.
                    let at = reply.as_ref().map_or_else(Instant::now, |reply| reply.received_at);
                    let _ = first_reply.get_or_insert(at);
                    out.extend(reply);
                    continue;
                }
                Some(joined) = async { inflight.set.as_mut()?.join_next().await }, if running => joined,
                () = tokio::time::sleep(wait) => break,
            };
            let (reply, conn, request) = match joined {
                Ok(joined) => joined,
                Err(error) => {
                    self.park_replies(out);
                    self.park_inflight(inflight);
                    return Err(Error::protocol(format!("fetch task: {error}")));
                }
            };
            if let Some(session) = self.fetch_sessions.get_mut(&reply.node) {
                session.reclaim_request_partitions(request);
            }
            let _ = inflight.pending.remove(&reply.node);
            let _ = fresh.remove(&reply.node);
            let _ = self.conns.insert(reply.node, conn);
            if first_reply.is_none() {
                first_reply = Some(reply.received_at);
            }
            out.push(reply);
        }
        // A reply can land in the instant the deadline ends the wait. Take it
        // before parking the brokers that are still running.
        let start = out.len();
        if let Some(set) = inflight.set.as_mut() {
            if let Err(error) =
                reap_fetch_replies(set, &mut self.conns, &mut self.fetch_sessions, &mut out)
            {
                self.park_replies(out);
                self.park_inflight(inflight);
                return Err(error);
            }
        }
        for reply in out.iter().skip(start) {
            let _ = inflight.pending.remove(&reply.node);
        }
        self.park_inflight(inflight);
        self.ready_ahead(by_leader, &mut out).await;
        if out.is_empty() && Instant::now() >= deadline {
            self.park_replies(out);
            return Err(Error::Timeout);
        }
        out.sort_by_key(|reply| reply.node);
        Ok(out)
    }

    fn observe_fetch_throttle(&mut self, node: i32, millis: i32, received_at: Instant) {
        self.throttle_metrics.observe(millis);
        let Ok(millis) = u64::try_from(millis) else {
            return;
        };
        if millis == 0 {
            return;
        }
        if let Some(until) = received_at.checked_add(Duration::from_millis(millis)) {
            // A fast peer's quota can expire while another response is pending;
            // processing the aggregate result must not restart that interval.
            if until > Instant::now() {
                let previous = self.fetch_throttles.entry(node).or_insert(until);
                *previous = (*previous).max(until);
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FetchRetry {
    None,
    /// Preferred replica (KIP-392), applied CurrentLeader, or DivergingEpoch
    /// seek. Retry Fetch immediately without Metadata.
    Redirect,
    /// Retriable broker / IO error. Wait `retry.backoff.ms`.
    Backoff,
    /// Reset a session within the request budget, keeping its healthy socket.
    Session,
}

impl FetchRetry {
    fn should_retry(self) -> bool {
        self != Self::None
    }

    fn needs_backoff(self) -> bool {
        matches!(self, Self::Backoff | Self::Session)
    }

    pub(super) fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::Backoff, _) | (_, Self::Backoff) => Self::Backoff,
            (Self::Session, _) | (_, Self::Session) => Self::Session,
            (Self::Redirect, _) | (_, Self::Redirect) => Self::Redirect,
            (Self::None, Self::None) => Self::None,
        }
    }
}

pub(super) fn fetch_topics<'a, K: std::borrow::Borrow<str> + std::hash::Hash + Eq>(
    by_topic: &'a HashMap<Arc<str>, Vec<FetchPartition>>,
    overrides: &HashMap<Arc<str>, [u8; 16]>,
    known_ids: &HashMap<K, [u8; 16]>,
) -> PlannedList<'a> {
    if by_topic.len() == 1 {
        if let Some((topic, partitions)) = by_topic.iter().next() {
            return PlannedList::One([planned_fetch(topic, partitions, overrides, known_ids)]);
        }
    }
    PlannedList::Many(
        by_topic
            .iter()
            .map(|(topic, partitions)| planned_fetch(topic, partitions, overrides, known_ids))
            .collect(),
    )
}

/// Reserve a fetch buffer from the previous poll's record count.
pub(super) fn parallel_fetch_target_seen(
    connected: &HashSet<i32>,
    tracked: &HashSet<i32>,
    node: i32,
) -> bool {
    connected.contains(&node) || tracked.contains(&node)
}

fn enqueue_missing_leaders(
    queue: &mut Vec<i32>,
    queued: &mut HashSet<i32>,
    connected: &HashSet<i32>,
    leaders: impl IntoIterator<Item = i32>,
) {
    for leader in leaders {
        if connected.contains(&leader) || !queued.insert(leader) {
            continue;
        }
        queue.push(leader);
    }
}

/// Separate complete batches for later polls only after validating the entire
/// page. The ordinary decoder handles compacted, transactional and mixed data.
pub(super) async fn checked_poll_tail(
    batches: &mut BatchList,
    window: usize,
    start: i64,
    visible_end: i64,
    buffer_memory: usize,
    part: &crate::protocol::fetch::FetchedPartition,
    metadata: &mut DecodeMetadataBudget,
) -> Option<(HeldFetch, usize)> {
    let BatchList::Many(frames) = batches else {
        return None;
    };
    let mut next = start;
    let mut prefix = None;
    let mut bytes = 0usize;
    let window_end = start.checked_add(i64::try_from(window).ok()?)?;
    for (i, batch) in frames.iter().enumerate() {
        // Single-record batches pay more to traverse the batch list twice
        // than they save on deferring record construction.
        if batch.declared_count() <= 1 && i.saturating_add(1) < frames.len() {
            return None;
        }
        bytes = bytes.checked_add(batch.framed_len())?;
        if buffer_memory > 0 && bytes > buffer_memory {
            return None;
        }
        next = batch.checked_plain_end(next, visible_end).await?;
        if prefix.is_none() && next >= window_end {
            prefix = Some((i.saturating_add(1), next, bytes));
        }
    }
    let (count, next_offset, prefix_bytes) = prefix.filter(|(n, _, _)| *n < frames.len())?;
    // The prefix allocation and original frame vector coexist.
    let mut front = Vec::new();
    metadata.reserve(&mut front, count).ok()?;
    let mut tail = VecDeque::from(std::mem::take(frames));
    front.extend(tail.drain(..count));
    *frames = front;
    Some((
        HeldFetch {
            replay: HeldReplay::Window(PollWindow {
                records: window,
                next_offset,
            }),
            log_start_offset: part.log_start_offset,
            high_watermark: part.high_watermark,
            last_stable_offset: part.last_stable_offset,
            batches: tail,
        },
        bytes.saturating_sub(prefix_bytes),
    ))
}

/// Whether this fetch node is still the metadata leader for `partition`.
///
/// `leaders` is the topic list loaded once for the response. After the topic
/// is invalidated, `live` is false and later partitions are not leaders.
pub(super) fn fetch_response_is_leader(
    leaders: &[i32],
    live: bool,
    node_known: bool,
    partition: i32,
    node: i32,
) -> bool {
    live && node_known && cached_leader(leaders, partition) == Some(node)
}

pub(super) fn fetch_nodes_for(
    assigned: &[(Arc<str>, i32, i64)],
    completed: &PartitionMap<()>,
    paused: &PartitionMap<()>,
    cluster: &Cluster,
) -> Vec<i32> {
    let mut nodes = Vec::new();
    let mut seen = HashSet::new();
    for (topic, partition, _) in assigned {
        if !completed.contains(topic, *partition) && !paused.contains(topic, *partition) {
            if let Ok(node) = cluster.leader_id(topic.as_ref(), *partition) {
                Consumer::remember_node(&mut nodes, &mut seen, node);
            }
        }
    }
    nodes
}

#[cfg(test)]
mod tests;
