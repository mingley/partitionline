//! The ShareFetch loop.

use super::acquisition::share_acquisition_metadata_bytes;
use super::connection::ShareNodeConnection;
use super::delivery::{account_share_delivery, park_fetched_topics};
use super::heartbeat::share_membership_lost;
use super::leader_plan::{
    reapply_share_leader_patches, refill_share_partitions, reserve_share_len, share_node_addresses,
};
use super::record::{ShareRecord, ShareRecords};
use super::versions::{share_fetch_session_reset, share_leader_retriable};
use super::{reject_java_share_not_subscribed, ShareAcquireMode, ShareGroup};
use crate::error::{Error, Result};
use crate::protocol::api_keys::SHARE_FETCH;
use crate::protocol::share::{
    decode_share_fetch_response_reusing, encode_share_fetch_request_with_options,
    ShareFetchPartition, ShareFetchRequestOptions, ShareFetchTopic, ShareFetchedTopic,
    ShareGroupHeartbeatRequest,
};
use bytes::{Bytes, BytesMut};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub(super) struct InflightShareMeta {
    pub(super) version: i16,
    pub(super) by_id: BTreeMap<[u8; 16], Vec<i32>>,
}

pub(super) struct ReadyShareFetch {
    pub(super) node: i32,
    pub(super) version: i16,
    pub(super) by_id: BTreeMap<[u8; 16], Vec<i32>>,
    pub(super) body: Result<Bytes>,
}

pub(super) struct DecodedShareFetch<'a> {
    pub(super) node: i32,
    pub(super) version: i16,
    pub(super) by_id: &'a BTreeMap<[u8; 16], Vec<i32>>,
    pub(super) fetched: &'a mut Vec<ShareFetchedTopic>,
    pub(super) lock_timeout: i32,
    pub(super) error_code: i16,
    pub(super) decoded_bytes: usize,
    pub(super) remaining: &'a mut usize,
}

/// One finished or in-flight ShareFetch. The topic list rides with the task so
/// a completed fetch can return it to the spare pool.
pub(super) type ShareFetchTask = (
    i32,
    ShareNodeConnection,
    Result<Bytes>,
    Vec<ShareFetchTopic>,
);

/// Cancel every task in `set` and poll until each one leaves the runtime.
///
/// Abort only schedules cancellation. On a current-thread runtime a fetch
/// blocked in a broker read stays alive until this caller yields. The wait
/// stops at `deadline`, then a few extra turns let a task already at an
/// await notice the abort.
pub(super) async fn finish_aborted_join_set<T: 'static>(
    mut set: tokio::task::JoinSet<T>,
    deadline: Instant,
) {
    set.abort_all();
    let mut extra = 0u32;
    while !set.is_empty() {
        let open = Instant::now() < deadline;
        if !open {
            if extra >= 8 {
                break;
            }
            extra = extra.saturating_add(1);
        }
        tokio::select! {
            biased;
            joined = set.join_next() => {
                if joined.is_none() {
                    break;
                }
            }
            () = tokio::task::yield_now() => {}
        }
    }
    // The finished dial drops its socket while this call is still in the
    // same poll. Yield so the broker observes that close before the caller
    // continues.
    crate::net::settle_closed_socket().await;
}

/// Aborts parked share fetches if this round is cancelled before they are stored.
struct InflightShareFetches {
    set: Option<tokio::task::JoinSet<ShareFetchTask>>,
    pending: HashMap<i32, InflightShareMeta>,
}

impl Drop for InflightShareFetches {
    fn drop(&mut self) {
        if let Some(mut set) = self.set.take() {
            set.abort_all();
        }
    }
}

impl InflightShareFetches {
    fn park(mut self, group: &mut ShareGroup) {
        let set = self.set.take().unwrap_or_default();
        let pending = std::mem::take(&mut self.pending);
        if set.is_empty() {
            group.inflight_share_fetches = None;
            group.inflight_share_nodes.clear();
        } else {
            group.inflight_share_fetches = Some(set);
            group.inflight_share_nodes = pending;
        }
        group
            .inflight_share_tasks
            .retain(|handle| !handle.is_finished());
    }
}

pub(super) struct PreparedShareFetch {
    pub(super) node: i32,
    pub(super) version: i16,
    pub(super) by_id: BTreeMap<[u8; 16], Vec<i32>>,
    pub(super) epoch: i32,
    max_wait_ms: i32,
    min_bytes: i32,
    pub(super) max_bytes: i32,
    max_records: i32,
    pub(super) acquire_mode: i8,
    pub(super) topics: Vec<ShareFetchTopic>,
}

/// Return the cached text, replacing it only when `current` differs.
pub(super) fn shared_text(cached: &mut Arc<str>, current: &str) -> Arc<str> {
    if cached.as_ref() != current {
        *cached = Arc::from(current);
    }
    Arc::clone(cached)
}

fn encode_prepared_share_fetch(
    buf: &mut BytesMut,
    job: &PreparedShareFetch,
    group_id: &str,
    member_id: &str,
) -> Result<()> {
    encode_share_fetch_request_with_options(
        buf,
        job.version,
        group_id,
        member_id,
        job.epoch,
        job.max_wait_ms,
        job.min_bytes,
        job.max_bytes,
        job.max_records,
        &job.topics,
        &[],
        job.max_records,
        ShareFetchRequestOptions {
            acquire_mode: job.acquire_mode,
            is_renew_ack: false,
        },
    )
}

fn refill_share_fetch(
    by_id: &mut BTreeMap<[u8; 16], Vec<i32>>,
    topics: &mut Vec<ShareFetchTopic>,
    groups: &HashMap<Arc<str>, Vec<i32>>,
    topic_ids: &HashMap<Arc<str>, [u8; 16]>,
    max_partition_bytes: i32,
) -> Result<()> {
    for parts in by_id.values_mut() {
        parts.clear();
    }
    for (topic, parts) in groups {
        let id = topic_ids
            .get(topic.as_ref())
            .copied()
            .filter(|id| *id != [0; 16])
            .ok_or_else(|| {
                Error::protocol(format!("share assignment missing topic id for {topic}"))
            })?;
        if let Some(slot) = by_id.get_mut(&id) {
            slot.extend(parts.iter().copied());
        } else {
            let mut owned = Vec::new();
            owned.extend_from_slice(parts);
            let _ = by_id.insert(id, owned);
        }
    }
    by_id.retain(|_, parts| !parts.is_empty());
    reserve_share_len(topics, by_id.len());
    let mut used = 0usize;
    for (topic_id, partitions) in by_id.iter() {
        if let Some(topic) = topics.get_mut(used) {
            topic.topic_id = *topic_id;
            refill_share_partitions(&mut topic.partitions, partitions, max_partition_bytes);
        } else {
            topics.push(ShareFetchTopic {
                topic_id: *topic_id,
                partitions: partitions
                    .iter()
                    .copied()
                    .map(|partition| ShareFetchPartition {
                        partition,
                        partition_max_bytes: max_partition_bytes,
                        acknowledgements: Vec::new(),
                    })
                    .collect(),
            });
        }
        used = used.saturating_add(1);
    }
    topics.truncate(used);
    Ok(())
}

impl ShareGroup {
    /// Fetch records from assigned share partitions.
    ///
    /// Returns [`ShareRecords`], which indexes like a slice of [`ShareRecord`].
    /// `max_poll_records` caps each returned poll and the ShareFetch
    /// `MaxRecords` and `BatchSize` fields. When unset, both stay at the
    /// legacy 16 records per broker. `max_bytes` and
    /// `max_partition_fetch_bytes` are the request byte limits.
    ///
    /// Not subscribed is Java `IllegalStateException` (`Consumer is not
    /// subscribed to any topics.`).
    pub async fn poll(&mut self) -> Result<ShareRecords> {
        self.poll_with_wait(self.cfg.max_wait_ms).await
    }

    async fn poll_with_wait(&mut self, max_wait_ms: i32) -> Result<ShareRecords> {
        if self.consumer.take_wakeup() {
            return Err(Error::Wakeup);
        }
        self.adopt_share_member_id();
        if self.topics.is_empty() && self.topic_match.is_none() {
            return Err(reject_java_share_not_subscribed());
        }
        self.maybe_refresh_matching().await?;
        self.prune_expired_acquisitions().await;
        let latest_epoch = self.hb_epoch.load(Ordering::SeqCst);
        if latest_epoch > 0 {
            self.member_epoch = latest_epoch;
        }
        let hb = self.hb_err.load(Ordering::SeqCst);
        if share_membership_lost(hb) {
            self.member_epoch = ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH;
            self.hb_epoch.store(
                ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH,
                Ordering::SeqCst,
            );
            self.heartbeat_join().await?;
        } else if hb != 0 {
            return Err(Error::broker(hb, "ShareGroupHeartbeat"));
        }
        let started = Instant::now();
        let deadline = started
            .checked_add(self.cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        self.ensure_assignment(deadline).await?;
        let mut attempt = 0u32;
        loop {
            let recs = match self.poll_leaders(deadline, max_wait_ms).await {
                Ok(recs) => recs,
                // Records already acquired stay delivered when a later leader
                // runs out of time.
                Err(Error::Timeout) if !self.pending_delivery.is_empty() => {
                    self.drain_pending_delivery()
                }
                Err(Error::Wakeup) => return Err(Error::Wakeup),
                Err(e) if share_leader_retriable(&e) || share_fetch_session_reset(&e) => {
                    if Instant::now() >= deadline {
                        if self.pending_delivery.is_empty() {
                            return Err(Error::Timeout);
                        }
                        self.drain_pending_delivery()
                    } else {
                        self.sleep_share_retry(attempt, deadline).await?;
                        attempt = attempt.saturating_add(1);
                        if Instant::now() >= deadline {
                            if self.pending_delivery.is_empty() {
                                return Err(Error::Timeout);
                            }
                            self.drain_pending_delivery()
                        } else {
                            if share_leader_retriable(&e) {
                                let patches = std::mem::take(&mut self.leader_patches);
                                self.leader_patch_slots.clear();
                                let refreshed = self
                                    .refresh_assigned_metadata(
                                        deadline.saturating_duration_since(Instant::now()),
                                    )
                                    .await;
                                reapply_share_leader_patches(&mut self.consumer, &patches);
                                if let Err(error) = refreshed {
                                    if patches.is_empty() {
                                        return Err(error);
                                    }
                                }
                            } else {
                                self.leader_patches.clear();
                                self.leader_patch_slots.clear();
                            }
                            continue;
                        }
                    }
                }
                Err(e) => {
                    self.fetch_errors = self.fetch_errors.saturating_add(1);
                    return Err(e);
                }
            };
            let elapsed = started.elapsed();
            self.fetch_latency.record(elapsed);
            self.fetch_rounds = self.fetch_rounds.saturating_add(1);
            let n = u64::try_from(recs.len()).unwrap_or(u64::MAX);
            self.records_fetched = self.records_fetched.saturating_add(n);
            let bytes = account_share_delivery(&mut self.topic_metrics, &recs, elapsed);
            self.bytes_fetched = self.bytes_fetched.saturating_add(bytes);
            return Ok(ShareRecords::from(recs));
        }
    }

    /// Test hook: share fetches whose replies have not been applied yet.
    #[doc(hidden)]
    #[must_use]
    pub fn test_inflight_share_fetches(&self) -> Vec<tokio::task::AbortHandle> {
        self.inflight_share_tasks.clone()
    }

    /// Stop share reads cancelled by wakeup.
    ///
    /// Abort only schedules cancellation. On a current-thread runtime a fetch
    /// blocked in a broker read stays alive until this caller yields.
    async fn stop_share_fetch_flight(&mut self, mut inflight: InflightShareFetches) {
        let nodes: Vec<i32> = inflight.pending.keys().copied().collect();
        let Some(set) = inflight.set.take() else {
            self.inflight_share_nodes.clear();
            return;
        };
        self.inflight_share_nodes.clear();
        for node in nodes {
            // The fetch task owns the socket. Aborting it drops that socket,
            // so the session cannot be acknowledged on it.
            self.reset_node_session(node).await;
        }
        finish_aborted_join_set(set, Instant::now()).await;
    }

    pub(super) async fn finish_inflight_share_fetches(&mut self, deadline: Instant) {
        let Some(set) = self.inflight_share_fetches.take() else {
            self.inflight_share_nodes.clear();
            return;
        };
        self.inflight_share_nodes.clear();
        finish_aborted_join_set(set, deadline).await;
    }

    /// Send prepared fetches and collect the replies that finish in time.
    ///
    /// After the first reply, slower leaders stay parked for a later poll.
    /// A poll with nothing ready returns a timeout.
    async fn collect_share_fetches(
        &mut self,
        prepared: &mut Vec<PreparedShareFetch>,
        ready: &mut Vec<ReadyShareFetch>,
        deadline: Instant,
    ) -> Result<()> {
        let mut inflight = InflightShareFetches {
            set: Some(self.inflight_share_fetches.take().unwrap_or_default()),
            pending: std::mem::take(&mut self.inflight_share_nodes),
        };
        let timeout = deadline.saturating_duration_since(Instant::now());
        let group_id = shared_text(&mut self.fetch_group_id, self.group_id.as_str());
        let member_id = shared_text(&mut self.fetch_member_id, self.member_id.as_str());
        if timeout.is_zero() {
            self.park_prepared(prepared);
        } else if let Some(set) = inflight.set.as_mut() {
            for mut job in prepared.drain(..) {
                if inflight.pending.contains_key(&job.node) {
                    self.park_share_ids(job.by_id);
                    self.park_share_topics(job.topics);
                    continue;
                }
                let Some(mut peer) = self.share_conns.remove(&job.node) else {
                    self.park_share_ids(job.by_id);
                    self.park_share_topics(job.topics);
                    continue;
                };
                let node = job.node;
                let version = job.version;
                let group_id = Arc::clone(&group_id);
                let member_id = Arc::clone(&member_id);
                let by_id = std::mem::take(&mut job.by_id);
                let _ = inflight.pending.insert(
                    node,
                    InflightShareMeta {
                        version: job.version,
                        by_id,
                    },
                );
                let handle = set.spawn(async move {
                    let mut payload = BytesMut::new();
                    let result = match encode_prepared_share_fetch(
                        &mut payload,
                        &job,
                        &group_id,
                        &member_id,
                    ) {
                        Ok(()) => {
                            peer.conn
                                .roundtrip(
                                    SHARE_FETCH,
                                    version,
                                    |buf| {
                                        buf.extend_from_slice(&payload);
                                        Ok(())
                                    },
                                    timeout,
                                )
                                .await
                        }
                        Err(error) => Err(error),
                    };
                    (node, peer, result, job.topics)
                });
                self.inflight_share_tasks.push(handle);
            }
        } else {
            self.park_prepared(prepared);
            return Err(Error::protocol("inflight share fetch set missing"));
        }
        let mut first_reply: Option<Instant> = None;
        let wakeup = self.consumer.wakeup_flag();
        let mut wakeup_rx = self.consumer.subscribe_wakeup();
        while inflight.set.as_ref().is_some_and(|set| !set.is_empty()) {
            let wait = if let Some(started) = first_reply {
                crate::consumer::multi_leader_grace(
                    started.elapsed(),
                    deadline.saturating_duration_since(Instant::now()),
                )
            } else {
                deadline.saturating_duration_since(Instant::now())
            };
            if wait.is_zero() {
                break;
            }
            if wakeup.load(Ordering::SeqCst) {
                self.stop_share_fetch_flight(inflight).await;
                return Err(Error::Wakeup);
            }
            let Some(set) = inflight.set.as_mut() else {
                break;
            };
            let woken = tokio::select! {
                biased;
                joined = set.join_next() => Some(joined),
                result = wakeup_rx.wait_for(|on| *on) => {
                    drop(result);
                    None
                }
                () = tokio::time::sleep(wait) => Some(None),
            };
            let Some(joined) = woken else {
                self.stop_share_fetch_flight(inflight).await;
                return Err(Error::Wakeup);
            };
            let Some(joined) = joined else {
                break;
            };
            let (node, peer, result, topics) = match joined {
                Ok(joined) => joined,
                Err(error) => {
                    inflight.park(self);
                    return Err(Error::protocol(format!("share fetch task: {error}")));
                }
            };
            self.park_share_topics(topics);
            let meta = inflight.pending.remove(&node);
            let _ = self.share_conns.insert(node, peer);
            if first_reply.is_none() {
                first_reply = Some(Instant::now());
            }
            if let Some(meta) = meta {
                ready.push(ReadyShareFetch {
                    node,
                    version: meta.version,
                    by_id: meta.by_id,
                    body: result,
                });
            }
        }
        if let Some(set) = inflight.set.as_mut() {
            while let Some(joined) = set.try_join_next() {
                let (node, peer, result, topics) = match joined {
                    Ok(joined) => joined,
                    Err(error) => {
                        inflight.park(self);
                        return Err(Error::protocol(format!("share fetch task: {error}")));
                    }
                };
                self.park_share_topics(topics);
                let meta = inflight.pending.remove(&node);
                let _ = self.share_conns.insert(node, peer);
                if let Some(meta) = meta {
                    ready.push(ReadyShareFetch {
                        node,
                        version: meta.version,
                        by_id: meta.by_id,
                        body: result,
                    });
                }
            }
        }
        inflight.park(self);
        if ready.is_empty() && Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        ready.sort_by_key(|reply| reply.node);
        Ok(())
    }

    async fn poll_leaders(
        &mut self,
        deadline: Instant,
        max_wait_ms: i32,
    ) -> Result<Vec<ShareRecord>> {
        self.refresh_share_topic_ids();
        if !self.pending_delivery.is_empty() {
            return Ok(self.drain_pending_delivery());
        }
        self.leaders_of(deadline).await?;
        self.leader_nodes.clear();
        self.leader_nodes.extend(self.leader_plan.keys().copied());
        self.leader_nodes.sort_unstable();
        let metadata_bytes = share_acquisition_metadata_bytes(&self.acquisitions);
        let mut remaining_bytes = self
            .decoded_byte_limit()
            .checked_sub(metadata_bytes)
            .ok_or_else(|| Error::protocol("ShareFetch acquisition metadata budget exceeded"))?;
        if self.leader_nodes.len() > 1 {
            let nodes = std::mem::take(&mut self.leader_nodes);
            self.warm_share_leaders(&nodes, deadline).await;
            self.leader_nodes = nodes;
        }
        let node_count = self.leader_nodes.len();
        let leaders = share_node_addresses(&self.leader_nodes, &self.assigned, |topic, part| {
            self.consumer.leader_of(topic, part).ok()
        });
        let mut prepared = self.take_prepared();
        for index in 0..node_count {
            let Some(node) = self.leader_nodes.get(index).copied() else {
                continue;
            };
            if self.inflight_share_nodes.contains_key(&node) {
                continue;
            }
            let rest = deadline.saturating_duration_since(Instant::now());
            if rest.is_zero() {
                break;
            }
            let version = match self
                .node_share_version_until(node, SHARE_FETCH, deadline, Some(&leaders))
                .await
            {
                Ok(version) => version,
                Err(Error::Timeout) => break,
                Err(error) => {
                    self.keep_prepared(prepared);
                    return Err(error);
                }
            };
            if self.acquire_mode == ShareAcquireMode::RecordLimit && version < 2 {
                self.keep_prepared(prepared);
                return Err(Error::Unsupported(format!(
                    "share broker {node} does not support record-limit acquisition"
                )));
            }
            let epoch = self.session_epoch(node);
            let max_partition_bytes = self.cfg.max_partition_fetch_bytes;
            let mut by_id = self.take_share_ids();
            let mut topics = self.take_share_topics();
            let Some(tps) = self.leader_plan.get(&node) else {
                self.park_share_ids(by_id);
                self.park_share_topics(topics);
                continue;
            };
            if let Err(error) = refill_share_fetch(
                &mut by_id,
                &mut topics,
                tps,
                &self.topic_ids,
                max_partition_bytes,
            ) {
                self.park_share_ids(by_id);
                self.park_share_topics(topics);
                self.keep_prepared(prepared);
                return Err(error);
            }
            let max_records =
                i32::try_from(self.cfg.max_poll_records.unwrap_or(16).max(1)).unwrap_or(i32::MAX);
            prepared.push(PreparedShareFetch {
                node,
                version,
                by_id,
                epoch,
                max_wait_ms,
                min_bytes: self.cfg.min_bytes,
                max_bytes: self.cfg.max_bytes,
                max_records,
                acquire_mode: self.acquire_mode as i8,
                topics,
            });
        }
        let parked = self
            .inflight_share_fetches
            .as_ref()
            .is_some_and(|set| !set.is_empty());
        let mut ready = self.take_share_ready();
        let fetched = if prepared.len() > 1 || parked {
            let fetched = self
                .collect_share_fetches(&mut prepared, &mut ready, deadline)
                .await;
            self.keep_prepared(prepared);
            fetched
        } else if let Some(job) = prepared.pop() {
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                self.park_share_ids(job.by_id);
                self.park_share_topics(job.topics);
                self.keep_prepared(prepared);
                self.keep_share_ready(ready);
                return Err(Error::Timeout);
            }
            let node = job.node;
            let Some(mut peer) = self.share_conns.remove(&node) else {
                self.park_share_ids(job.by_id);
                self.park_share_topics(job.topics);
                self.keep_prepared(prepared);
                self.keep_share_ready(ready);
                return Err(Error::protocol("missing share connection"));
            };
            let mut payload = BytesMut::new();
            encode_prepared_share_fetch(&mut payload, &job, &self.group_id, &self.member_id)?;
            let body = peer
                .conn
                .roundtrip(
                    SHARE_FETCH,
                    job.version,
                    |buf| {
                        buf.extend_from_slice(&payload);
                        Ok(())
                    },
                    timeout,
                )
                .await;
            let _ = self.share_conns.insert(node, peer);
            self.park_share_topics(job.topics);
            ready.push(ReadyShareFetch {
                node,
                version: job.version,
                by_id: job.by_id,
                body,
            });
            self.keep_prepared(prepared);
            Ok(())
        } else if Instant::now() >= deadline {
            self.keep_prepared(prepared);
            self.keep_share_ready(ready);
            return Err(Error::Timeout);
        } else {
            self.keep_prepared(prepared);
            Ok(())
        };
        if let Err(error) = fetched {
            self.keep_share_ready(ready);
            return Err(error);
        }
        for ReadyShareFetch {
            node,
            version,
            by_id,
            body,
        } in ready.drain(..)
        {
            let mut body = match body {
                Ok(body) => body,
                Err(error) => {
                    if share_leader_retriable(&error) {
                        self.note_share_redial(node);
                    }
                    self.reset_node_session(node).await;
                    self.park_share_ids(by_id);
                    if matches!(error, Error::Timeout) && !self.pending_delivery.is_empty() {
                        return Ok(self.drain_pending_delivery());
                    }
                    return Err(error);
                }
            };
            let scratch = std::mem::take(&mut self.spare_fetched);
            let ((mut fetched, endpoints, _, _, lock_timeout, error_code), decoded_bytes, retained) =
                match decode_share_fetch_response_reusing(
                    &mut body,
                    version,
                    remaining_bytes,
                    scratch,
                ) {
                    Ok(reply) => reply,
                    Err(error) => {
                        self.reset_node_session(node).await;
                        return Err(error);
                    }
                };
            self.consumer.apply_node_endpoints(&endpoints).await;
            if !body.is_empty() {
                park_fetched_topics(&mut self.spare_fetched, fetched);
                park_fetched_topics(&mut self.spare_fetched, retained);
                self.reset_node_session(node).await;
                return Err(Error::protocol("trailing ShareFetch response bytes"));
            }
            let applied = self
                .apply_decoded_share_fetch(DecodedShareFetch {
                    node,
                    version,
                    by_id: &by_id,
                    fetched: &mut fetched,
                    lock_timeout,
                    error_code,
                    decoded_bytes,
                    remaining: &mut remaining_bytes,
                })
                .await;
            park_fetched_topics(&mut self.spare_fetched, fetched);
            park_fetched_topics(&mut self.spare_fetched, retained);
            applied?;
            self.park_share_ids(by_id);
        }
        self.keep_share_ready(ready);
        Ok(self.drain_pending_delivery())
    }

    /// Fetch with its own `fetch.max.wait.ms` (Java `poll(Duration)`).
    ///
    /// A cancelled one-shot future leaves
    /// [`ConsumerConfig::max_wait_ms`](crate::ConsumerConfig::max_wait_ms) intact.
    /// Not subscribed is the same Java `IllegalStateException` as [`Self::poll`].
    pub async fn poll_timeout(&mut self, timeout: Duration) -> Result<ShareRecords> {
        self.poll_with_wait(crate::consumer::duration_millis_i32(timeout))
            .await
    }
}

#[cfg(test)]
mod tests;
