//! The assigned partitions and their topic ids.

use super::acquisition::{acquisition_at, retain_pending_share, retain_topic_runs};
use super::delivery::drop_share_records_for_topics;
use super::topics::{rewrite_share_topic_ids, share_topic_ids_current};
use super::ShareGroup;
use crate::consumer::Consumer;
use crate::error::{Error, Result};
use crate::group::coord_roundtrip_with_bootstrap;
use crate::protocol::api_keys::SHARE_GROUP_HEARTBEAT;
use crate::protocol::group::COORDINATOR_GROUP;
use crate::protocol::share::{
    decode_share_group_heartbeat_response, encode_share_group_heartbeat_request,
    ShareGroupHeartbeatRequest, ShareTopicPartitions,
};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

struct ShareAssignmentUpdate {
    assigned: Vec<(Arc<str>, i32)>,
    topic_ids: HashMap<Arc<str>, [u8; 16]>,
}

/// A metadata name that can be stored on a share assignment.
///
/// An [`Arc`] is cloned. A [`String`] is copied once, for tests that still
/// pass owned text.
trait ShareCachedName {
    fn share_cached_name(&self) -> Arc<str>;
}

impl ShareCachedName for Arc<str> {
    fn share_cached_name(&self) -> Arc<str> {
        Arc::clone(self)
    }
}

impl ShareCachedName for String {
    fn share_cached_name(&self) -> Arc<str> {
        Arc::from(self.as_str())
    }
}

enum ResolvedShareName<'a, I> {
    Cached(&'a I),
    Only(&'a str),
}

impl<I> Copy for ResolvedShareName<'_, I> {}

impl<I> Clone for ResolvedShareName<'_, I> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a, I: AsRef<str>> ResolvedShareName<'a, I> {
    pub(super) fn as_str(self) -> &'a str {
        match self {
            Self::Cached(name) => name.as_ref(),
            Self::Only(name) => name,
        }
    }

    fn cached_arc(self) -> Arc<str>
    where
        I: ShareCachedName,
    {
        match self {
            Self::Cached(name) => name.share_cached_name(),
            Self::Only(name) => Arc::from(name),
        }
    }
}

/// Resolve a share-group assignment.
///
/// `None` means the topic ids could not be named, so the caller keeps its
/// current partitions. An empty input is an explicit revoke. Negative
/// partition indexes are omitted, and a repeated partition is stored once.
fn next_share_assignment<I, N>(
    incoming: &[ShareTopicPartitions],
    id_to_name: &HashMap<[u8; 16], I>,
    name_to_id: &HashMap<N, [u8; 16]>,
    subscribed: &[String],
) -> Option<ShareAssignmentUpdate>
where
    I: AsRef<str> + ShareCachedName,
    N: std::borrow::Borrow<str> + std::hash::Hash + Eq,
{
    if incoming.is_empty() {
        return Some(ShareAssignmentUpdate {
            assigned: Vec::new(),
            topic_ids: HashMap::new(),
        });
    }
    let mut assigned = Vec::new();
    let mut topic_ids = HashMap::new();
    let mut seen: HashMap<&str, HashSet<i32>> = HashMap::new();
    let mut resolved_topic = false;
    for tp in incoming {
        if tp.topic_id == [0u8; 16] {
            continue;
        }
        let resolved = if let Some(name) = id_to_name.get(&tp.topic_id) {
            Some(ResolvedShareName::Cached(name))
        } else if subscribed.len() == 1 {
            // Single-topic subscribe: map the only name when metadata
            // has not yet indexed this id.
            subscribed
                .first()
                .map(|name| ResolvedShareName::Only(name.as_ref()))
        } else {
            None
        };
        let Some(resolved) = resolved else {
            continue;
        };
        let name = resolved.as_str();
        let topic_id = name_to_id.get(name).copied().unwrap_or(tp.topic_id);
        if topic_id == [0u8; 16] {
            continue;
        }
        resolved_topic = true;
        if let Some(stored) = topic_ids.get_mut(name) {
            *stored = topic_id;
        } else {
            let _ = topic_ids.insert(resolved.cached_arc(), topic_id);
        }
        let Some(shared) = topic_ids
            .get_key_value(name)
            .map(|(key, _)| Arc::clone(key))
        else {
            continue;
        };
        if !seen.contains_key(name) {
            let _ = seen.insert(name, HashSet::new());
        }
        let Some(parts) = seen.get_mut(name) else {
            continue;
        };
        for partition in &tp.partitions {
            if *partition < 0 || !parts.insert(*partition) {
                continue;
            }
            assigned.push((Arc::clone(&shared), *partition));
        }
    }
    if !resolved_topic {
        return None;
    }
    Some(ShareAssignmentUpdate {
        assigned,
        topic_ids,
    })
}

/// Copy topic names that metadata no longer considers fresh.
///
/// A name already in the buffer is kept. A fresh name is skipped.
pub(super) fn refill_stale_names(
    dest: &mut Vec<String>,
    names: &[String],
    fresh: impl Fn(&str) -> bool,
) {
    let mut used = 0usize;
    for topic in names {
        if !fresh(topic) {
            if let Some(slot) = dest.get_mut(used) {
                if slot != topic {
                    slot.clear();
                    slot.push_str(topic);
                }
            } else {
                dest.push(topic.clone());
            }
            used = used.saturating_add(1);
        }
    }
    dest.truncate(used);
}

#[cfg(test)]
pub(super) fn fill_unique_names<'a>(
    names: &mut Vec<String>,
    topics: impl Iterator<Item = &'a str>,
) {
    let mut seen: HashSet<String> = HashSet::new();
    let mut used = 0usize;
    for topic in topics {
        if seen.contains(topic) {
            continue;
        }
        let _ = seen.insert(topic.to_string());
        if let Some(slot) = names.get_mut(used) {
            if slot != topic {
                slot.clear();
                slot.push_str(topic);
            }
        } else {
            names.push(topic.to_string());
        }
        used = used.saturating_add(1);
    }
    names.truncate(used);
}

impl ShareGroup {
    /// Metadata for `topics` when any name is stale.
    ///
    /// An empty list and a fully fresh list skip the RPC. A zero remaining
    /// budget is [`Error::Timeout`] before the request is written.
    pub(super) async fn refresh_topic_names_within(
        consumer: &mut Consumer,
        topics: &[String],
        deadline: Instant,
    ) -> Result<()> {
        if topics.is_empty()
            || crate::consumer::topics_metadata_fresh(topics.iter().map(String::as_str), |topic| {
                consumer.topic_metadata_fresh(topic)
            })
        {
            return Ok(());
        }
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        consumer
            .refresh_metadata_timeout(Some(topics), timeout)
            .await
    }

    pub(super) fn apply_share_assignment(&mut self, assignment: Option<&[ShareTopicPartitions]>) {
        let Some(assigned) = assignment else {
            return;
        };
        let id_to_name = self.consumer.topic_id_names();
        let name_to_id = self.consumer.topic_name_ids();
        let Some(update) = next_share_assignment(assigned, id_to_name, name_to_id, &self.topics)
        else {
            return;
        };
        self.assigned = update.assigned;
        self.topic_ids = update.topic_ids;
        if self.assigned.is_empty() {
            self.acquisitions.clear();
            self.pending_delivery.clear();
            return;
        }
        let still_assigned: HashSet<(&str, i32)> = self
            .assigned
            .iter()
            .map(|(topic, partition)| (topic.as_ref(), *partition))
            .collect();
        retain_topic_runs(&mut self.acquisitions, |topic, run| {
            still_assigned.contains(&(topic.as_str(), run.partition))
        });
        let acquisitions = &self.acquisitions;
        retain_pending_share(&mut self.pending_delivery, |record| {
            acquisition_at(acquisitions, &record.topic, record.partition, record.offset).is_some()
        });
    }

    /// Replace a stored topic id when metadata has a new one.
    ///
    /// Records acquired under the previous id belong to the deleted topic.
    /// A zero metadata id does not clear a stored id.
    pub(super) fn refresh_share_topic_ids(&mut self) {
        if share_topic_ids_current(
            &self.topic_ids,
            &self.assigned,
            self.consumer.topic_name_ids(),
        ) {
            return;
        }
        let recreated = rewrite_share_topic_ids(
            &mut self.topic_ids,
            &self.assigned,
            self.consumer.topic_name_ids(),
            &mut self.acquisitions,
        );
        drop_share_records_for_topics(&mut self.pending_delivery, &recreated);
    }

    async fn apply_pending_assignment(&mut self) {
        let pending = self.hb_assignment.lock().take();
        if let Some(assignment) = pending {
            self.apply_share_assignment(Some(assignment.as_slice()));
        }
    }

    pub(super) async fn ensure_assignment(&mut self, deadline: Instant) -> Result<()> {
        self.apply_pending_assignment().await;
        if !self.assigned.is_empty() {
            return Ok(());
        }
        let mut req = ShareGroupHeartbeatRequest {
            group_id: self.group_id.clone(),
            member_id: self.member_id.clone(),
            member_epoch: self.member_epoch,
            rack_id: self.cfg.rack.clone(),
            subscribed_topic_names: Some(crate::group::clone_names(&self.topics)),
        };
        let mut refreshed_topics = false;
        while self.assigned.is_empty() {
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return Err(Error::Timeout);
            }
            let hb = self.hb_err.load(Ordering::SeqCst);
            if hb != 0 {
                return Err(Error::broker(hb, "ShareGroupHeartbeat"));
            }
            self.apply_pending_assignment().await;
            if !self.assigned.is_empty() {
                return Ok(());
            }
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return Err(Error::Timeout);
            }
            crate::group::copy_member_id(&mut req.member_id, &self.member_id);
            req.member_epoch = self.member_epoch;
            crate::group::reuse_topic_names_from(&mut req.subscribed_topic_names, &self.topics);
            // The heartbeat carries topic names. A stale image loads on the
            // member socket while the coordinator answers.
            let consumer = &self.consumer;
            let stale = !refreshed_topics
                && !crate::consumer::topics_metadata_fresh(
                    self.topics.iter().map(String::as_str),
                    |topic| consumer.topic_metadata_fresh(topic),
                );
            let (version, body, metadata_refresh) = if stale {
                let bootstrap_keys = self.consumer.copy_api_keys();
                let address_keys = self.consumer.copy_learned_broker_keys();
                let coord = &mut self.coord;
                let consumer = &mut self.consumer;
                let topics = &self.topics;
                let cfg = &self.cfg;
                let group_id = self.group_id.as_str();
                let prior = &mut self.prior_coords;
                let prepared =
                    crate::group::negotiated_coord_version(coord, SHARE_GROUP_HEARTBEAT).ok();
                let mut encoded = bytes::BytesMut::new();
                if let Some(version) = prepared {
                    encode_share_group_heartbeat_request(&mut encoded, version, &req)?;
                }
                let refresh = Self::refresh_topic_names_within(consumer, topics, deadline);
                let rpc = coord_roundtrip_with_bootstrap(
                    coord,
                    cfg,
                    group_id,
                    COORDINATOR_GROUP,
                    SHARE_GROUP_HEARTBEAT,
                    |version, buf| {
                        if prepared == Some(version) {
                            buf.extend_from_slice(&encoded);
                            Ok(())
                        } else {
                            encode_share_group_heartbeat_request(buf, version, &req)
                        }
                    },
                    &bootstrap_keys,
                    &address_keys,
                    prior,
                    timeout,
                );
                let (refresh, rpc) = tokio::join!(refresh, rpc);
                let (version, body) = rpc?;
                (version, body, Some(refresh))
            } else {
                let bootstrap_keys = self.consumer.copy_api_keys();
                let address_keys = self.consumer.copy_learned_broker_keys();
                let prepared =
                    crate::group::negotiated_coord_version(&self.coord, SHARE_GROUP_HEARTBEAT).ok();
                let mut encoded = bytes::BytesMut::new();
                if let Some(version) = prepared {
                    encode_share_group_heartbeat_request(&mut encoded, version, &req)?;
                }
                let (version, body) = coord_roundtrip_with_bootstrap(
                    &mut self.coord,
                    &self.cfg,
                    &self.group_id,
                    COORDINATOR_GROUP,
                    SHARE_GROUP_HEARTBEAT,
                    |version, buf| {
                        if prepared == Some(version) {
                            buf.extend_from_slice(&encoded);
                            Ok(())
                        } else {
                            encode_share_group_heartbeat_request(buf, version, &req)
                        }
                    },
                    &bootstrap_keys,
                    &address_keys,
                    &mut self.prior_coords,
                    timeout,
                )
                .await?;
                (version, body, None)
            };
            let resp = decode_share_group_heartbeat_response(&mut body.clone(), version)?;
            if resp.error_code != 0 {
                return Err(Error::broker(resp.error_code, "ShareGroupHeartbeat"));
            }
            if resp.heartbeat_interval_ms <= 0 {
                return Err(Error::protocol(format!(
                    "invalid ShareGroupHeartbeat heartbeat_interval_ms: {}",
                    resp.heartbeat_interval_ms
                )));
            }
            if let Ok(ms_u64) = u64::try_from(resp.heartbeat_interval_ms) {
                self.hb_interval_ms
                    .store(resp.heartbeat_interval_ms, Ordering::SeqCst);
                let next_deadline = Instant::now() + Duration::from_millis(ms_u64);
                *self.hb_deadline.lock() = Some(next_deadline);
                self.hb_wake.notify_one();
            }
            if let Some(id) = resp.member_id {
                self.note_share_member_id(&id);
            }
            if resp.member_epoch > 0 {
                self.member_epoch = resp.member_epoch;
                self.hb_epoch.store(self.member_epoch, Ordering::SeqCst);
            }
            if let Some(refresh) = metadata_refresh {
                refresh?;
                refreshed_topics = true;
            }
            self.apply_share_assignment(resp.assignment.as_deref());
            if !self.assigned.is_empty() {
                return Ok(());
            }
            let nap =
                Duration::from_millis(50).min(deadline.saturating_duration_since(Instant::now()));
            if nap.is_zero() {
                return Err(Error::Timeout);
            }
            tokio::time::sleep(nap).await;
        }
        Ok(())
    }

    pub(super) async fn refresh_assigned_metadata(&mut self, timeout: Duration) -> Result<()> {
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let deadline = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        let mut nodes = self.cached_share_nodes();
        let mut seen: HashSet<i32> = nodes.iter().copied().collect();
        for node in self.share_redial_nodes.drain(..) {
            Consumer::remember_node(&mut nodes, &mut seen, node);
        }
        self.share_redial_seen.clear();
        // Capture addresses before leaders are dropped. A leader that moves is
        // opened on the next fetch after metadata and CurrentLeader patches.
        let targets = self.share_dial_targets(&nodes).await;
        self.consumer.invalidate_topics(&self.topics);
        if targets.is_empty() {
            return self
                .consumer
                .refresh_metadata_timeout(Some(&self.topics), timeout)
                .await;
        }
        let wakeup = self.consumer.wakeup_flag();
        let wakeup_rx = self.consumer.subscribe_wakeup();
        let opened = Self::open_share_dials(
            self.share_dial_config(),
            targets,
            deadline,
            wakeup,
            wakeup_rx,
        );
        let refreshed = self
            .consumer
            .refresh_metadata_timeout(Some(&self.topics), timeout);
        let (opened, refreshed) = tokio::join!(opened, refreshed);
        self.store_opened_share_dials(opened);
        refreshed
    }
}

#[cfg(test)]
mod tests;
