//! The consumer group protocol from KIP-848.

use super::coordinator::{coord_roundtrip_with_bootstrap, negotiated_coord_version};
use super::reuse::copy_member_id;
use super::topics::clone_names;
use super::versions::spoken_consumer_group_heartbeat;
use super::ConsumerGroup;
use crate::consumer::duration_millis_i32;
use crate::error;
use crate::error::{Error, Result};
use crate::protocol::api_keys::CONSUMER_GROUP_HEARTBEAT;
use crate::protocol::cgheartbeat::{
    decode_consumer_group_heartbeat_response, encode_consumer_group_heartbeat_request,
    ConsumerGroupHeartbeatRequest, TopicPartitions,
};
use crate::protocol::group::COORDINATOR_GROUP;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

impl ConsumerGroup {
    pub(super) async fn heartbeat_join(&mut self) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(self.cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        Box::pin(self.heartbeat_join_within(deadline)).await
    }

    pub(super) async fn heartbeat_join_within(&mut self, deadline: Instant) -> Result<()> {
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let version = spoken_consumer_group_heartbeat(self.coord.consumer_group_heartbeat_version)?;
        if version >= ConsumerGroupHeartbeatRequest::CONSUMER_GENERATED_MEMBER_ID_REQUIRED_VERSION
            && self.member_id.is_empty()
        {
            self.member_id = new_kip848_member_id()?;
        }
        let req = ConsumerGroupHeartbeatRequest {
            group_id: self.group_id.clone(),
            member_id: self.member_id.clone(),
            member_epoch: ConsumerGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH,
            instance_id: self.cfg.group_instance_id.clone(),
            rack_id: self.cfg.rack.clone(),
            rebalance_timeout_ms: if self.cfg.max_poll_interval.is_zero() {
                i32::MAX
            } else {
                duration_millis_i32(self.cfg.max_poll_interval)
            },
            subscribed_topic_names: Some(clone_names(&self.topics)),
            subscribed_topic_regex: None,
            server_assignor: self.server_assignor.clone(),
            // Broker rejects null TopicPartitions on join ("must be empty when
            // (re-)joining"); send an empty array instead of null/unchanged.
            topic_partitions: Some(Vec::new()),
        };
        // Topic names are already on the heartbeat. Metadata only has to be
        // ready when the assignment is resolved, so a stale image loads while
        // the coordinator join is in flight.
        let consumer = &self.consumer;
        let stale = !crate::consumer::topics_metadata_fresh(
            self.topics.iter().map(String::as_str),
            |topic| consumer.topic_metadata_fresh(topic),
        );
        let mut metadata_refresh = None;
        let (version, body) = if stale {
            let bootstrap_keys = self.consumer.copy_api_keys();
            let address_keys = self.consumer.copy_learned_broker_keys();
            let group_id = self.group_id.as_str();
            let coord = &mut self.coord;
            let cfg = &self.cfg;
            let consumer = &mut self.consumer;
            let topics = &self.topics;
            let prior = &mut self.prior_coords;
            let refresh = consumer.refresh_metadata_timeout(Some(topics), timeout);
            let prepared = negotiated_coord_version(coord, CONSUMER_GROUP_HEARTBEAT).ok();
            let mut encoded = bytes::BytesMut::new();
            if let Some(version) = prepared {
                encode_consumer_group_heartbeat_request(&mut encoded, version, &req)?;
            }
            let rpc = coord_roundtrip_with_bootstrap(
                coord,
                cfg,
                group_id,
                COORDINATOR_GROUP,
                CONSUMER_GROUP_HEARTBEAT,
                |version, buf| {
                    if prepared == Some(version) {
                        buf.extend_from_slice(&encoded);
                        Ok(())
                    } else {
                        encode_consumer_group_heartbeat_request(buf, version, &req)
                    }
                },
                &bootstrap_keys,
                &address_keys,
                prior,
                timeout,
            );
            let (refresh, rpc) = tokio::join!(refresh, rpc);
            metadata_refresh = Some(refresh);
            rpc?
        } else {
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return Err(Error::Timeout);
            }
            let bootstrap_keys = self.consumer.copy_api_keys();
            let address_keys = self.consumer.copy_learned_broker_keys();
            let prepared = negotiated_coord_version(&self.coord, CONSUMER_GROUP_HEARTBEAT).ok();
            let mut encoded = bytes::BytesMut::new();
            if let Some(version) = prepared {
                encode_consumer_group_heartbeat_request(&mut encoded, version, &req)?;
            }
            coord_roundtrip_with_bootstrap(
                &mut self.coord,
                &self.cfg,
                &self.group_id,
                COORDINATOR_GROUP,
                CONSUMER_GROUP_HEARTBEAT,
                |version, buf| {
                    if prepared == Some(version) {
                        buf.extend_from_slice(&encoded);
                        Ok(())
                    } else {
                        encode_consumer_group_heartbeat_request(buf, version, &req)
                    }
                },
                &bootstrap_keys,
                &address_keys,
                &mut self.prior_coords,
                timeout,
            )
            .await?
        };
        let resp = decode_consumer_group_heartbeat_response(&mut body.clone(), version)?;
        if resp.error_code != 0 {
            return Err(Error::broker(resp.error_code, "ConsumerGroupHeartbeat"));
        }
        if resp.heartbeat_interval_ms <= 0 {
            return Err(Error::protocol(format!(
                "invalid ConsumerGroupHeartbeat heartbeat_interval_ms: {}",
                resp.heartbeat_interval_ms
            )));
        }
        self.hb_interval_ms
            .store(resp.heartbeat_interval_ms, Ordering::SeqCst);
        let interval =
            Duration::from_millis(u64::try_from(resp.heartbeat_interval_ms).unwrap_or(0));
        let next_heartbeat = Instant::now() + interval;
        *self.hb_deadline.lock() = Some(next_heartbeat);
        if let Some(id) = resp.member_id {
            self.member_id = id;
        }
        // The join response is authoritative: publish the member id for the
        // heartbeat task and drop any pre-join pending assignment so it can
        // never clobber the fresh join below (KL03-15).
        *self.hb_member_id.lock() = self.member_id.clone();
        let _ = self.hb_assignment.lock().take();
        self.generation_id = resp.member_epoch;
        if let Some(Err(error)) = metadata_refresh {
            self.hb_generation
                .store(self.generation_id, Ordering::SeqCst);
            self.hb_err.store(0, Ordering::SeqCst);
            return Err(error);
        }
        let assignment = resp.assignment.unwrap_or_default();
        if metadata_refresh.is_none()
            && assignment_has_unknown_topic_id(&assignment, self.consumer.topic_id_names())
        {
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return Err(Error::Timeout);
            }
            self.consumer
                .refresh_metadata_timeout(Some(&self.topics), timeout)
                .await?;
        }
        let names = self.consumer.topic_id_names();
        if (self.coord.offset_commit_version == 10 || self.coord.offset_fetch_version == 10)
            && assignment_has_unknown_topic_id(&assignment, names)
        {
            return Err(Error::protocol(
                "group assignment contains an unknown topic UUID",
            ));
        }
        let wanted = wanted_from_kip848(&self.topics, names, &assignment);
        let _ = self
            .assign_committed(&wanted, deadline, false, None)
            .await?;
        *self.hb_ack.lock() = Some(assignment);
        self.hb_generation
            .store(self.generation_id, Ordering::SeqCst);
        self.hb_err.store(0, Ordering::SeqCst);
        Ok(())
    }

    /// Reconcile the poll path with the KIP-848 heartbeat loop (KL03-15).
    ///
    /// A fenced epoch or unknown member id means this membership is dead:
    /// rejoin before fetching or committing anything so no RPC uses stale
    /// membership metadata. Any other sticky heartbeat error (auth, the
    /// malformed-response sentinel, ...) surfaces instead of spinning on a
    /// dead membership. Transport blips never land in `hb_err`: the loop
    /// retries those silently.
    pub(super) async fn check_kip848_membership(&mut self) -> Result<()> {
        match self.hb_err.load(Ordering::SeqCst) {
            0 => Ok(()),
            error::FENCED_MEMBER_EPOCH | error::UNKNOWN_MEMBER_ID => {
                self.rebalance_reason = None;
                self.heartbeat_join().await
            }
            code => Err(Error::broker(code, "ConsumerGroupHeartbeat")),
        }
    }

    /// Copy a broker-rotated member id from the heartbeat task (KL03-15).
    pub(super) fn adopt_kip848_member_id(&mut self) {
        if self.kip848 {
            copy_member_id(&mut self.member_id, &self.hb_member_id.lock());
        }
    }

    pub(super) async fn apply_pending_assignment(&mut self) -> Result<()> {
        self.adopt_kip848_member_id();
        let assignment = {
            let pending = self.hb_assignment.lock();
            let Some(assignment) = pending.as_ref() else {
                return Ok(());
            };
            assignment.clone()
        };
        let deadline = Instant::now() + self.cfg.request_timeout;
        let missing_topic =
            assignment_has_unknown_topic_id(&assignment, self.consumer.topic_id_names());
        let consumer = &self.consumer;
        let stale = !crate::consumer::topics_metadata_fresh(
            self.topics.iter().map(String::as_str),
            |topic| consumer.topic_metadata_fresh(topic),
        );
        // Topic ids have to be known before the assignment can be named.
        // A stale image can reload while OffsetFetch runs.
        let overlap_metadata = stale && !missing_topic;
        if missing_topic {
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return Err(Error::Timeout);
            }
            self.consumer
                .refresh_metadata_timeout(Some(&self.topics), timeout)
                .await?;
        }
        let names = self.consumer.topic_id_names();
        if (self.coord.offset_commit_version == 10 || self.coord.offset_fetch_version == 10)
            && assignment_has_unknown_topic_id(&assignment, names)
        {
            return Err(Error::protocol(
                "group assignment contains an unknown topic UUID",
            ));
        }
        let wanted = wanted_from_kip848(&self.topics, names, &assignment);
        if !kip848_assignment_can_apply(&wanted, &assignment) {
            return Ok(());
        }
        let _revoked = self
            .assign_committed(&wanted, deadline, overlap_metadata, None)
            .await?;
        {
            let mut pending = self.hb_assignment.lock();
            if pending.as_ref() == Some(&assignment) {
                *pending = None;
            }
        }
        *self.hb_ack.lock() = Some(assignment);
        self.generation_id = self.hb_generation.load(Ordering::SeqCst);
        Ok(())
    }
}

fn new_kip848_member_id() -> Result<String> {
    let mut raw = [0u8; 16];
    getrandom::fill(&mut raw).map_err(|_| Error::protocol("consumer member id rng"))?;
    Ok(base64::Engine::encode(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        raw,
    ))
}

/// True when an assigned topic id no longer matches the snapshot.
///
/// The first changed id stops the walk. A zero snapshot id is ignored.
pub(super) fn assignment_topic_ids_changed(
    wanted: &[(String, i32)],
    mut assigned_id: impl FnMut(&str, i32) -> Option<[u8; 16]>,
    identities: &HashMap<Arc<str>, [u8; 16]>,
) -> bool {
    for (topic, partition) in wanted {
        if assigned_id(topic, *partition)
            != identities
                .get(topic.as_str())
                .copied()
                .filter(|id| *id != [0; 16])
        {
            return true;
        }
    }
    false
}

/// Snapshot of topic name to id.
///
/// Each cached name stays on its existing allocation.
pub(super) fn clone_topic_ids(ids: &HashMap<Arc<str>, [u8; 16]>) -> HashMap<Arc<str>, [u8; 16]> {
    let mut out = HashMap::with_capacity(ids.len().min(4096));
    for (name, id) in ids {
        if out.len() == out.capacity() {
            out.reserve(ids.len().saturating_sub(out.len()).min(4096));
        }
        let _stored = out.insert(Arc::clone(name), *id);
    }
    out
}

/// True when a KIP-848 assignment names a topic id metadata has not indexed.
///
/// The first unknown id stops the walk.
fn assignment_has_unknown_topic_id<V>(
    assignment: &[TopicPartitions],
    names: &HashMap<[u8; 16], V>,
) -> bool {
    for topic in assignment {
        if !names.contains_key(&topic.topic_id) {
            return true;
        }
    }
    false
}

/// Topic partitions named by a KIP-848 assignment.
///
/// Each topic name is copied. A negative partition is skipped. A repeated
/// partition is stored once. One subscription can name an id metadata has not
/// indexed yet. A zero id is not attached to the first name when several
/// topics are subscribed.
fn wanted_from_kip848<I: AsRef<str>>(
    subscribed: &[String],
    id_to_name: &HashMap<[u8; 16], I>,
    assignment: &[TopicPartitions],
) -> Vec<(String, i32)> {
    let mut out = Vec::new();
    let mut seen: HashMap<&str, HashSet<i32>> = HashMap::new();
    for tp in assignment {
        let name = id_to_name
            .get(&tp.topic_id)
            .map(|name| name.as_ref())
            .or_else(|| {
                if subscribed.len() == 1 {
                    subscribed.first().map(String::as_str)
                } else {
                    None
                }
            });
        let Some(name) = name else {
            continue;
        };
        if !seen.contains_key(name) {
            let _ = seen.insert(name, HashSet::new());
        }
        for p in &tp.partitions {
            let fresh = *p >= 0 && seen.get_mut(name).is_some_and(|parts| parts.insert(*p));
            if fresh {
                out.push((name.to_owned(), *p));
            }
        }
    }
    out
}

/// An empty assignment revokes. A non-empty assignment that names no
/// partition stays pending so a later metadata refresh can apply it.
fn kip848_assignment_can_apply(wanted: &[(String, i32)], assignment: &[TopicPartitions]) -> bool {
    if !wanted.is_empty() || assignment.is_empty() {
        return true;
    }
    !assignment
        .iter()
        .any(|topic| topic.partitions.iter().any(|partition| *partition >= 0))
}

#[cfg(test)]
mod tests;
