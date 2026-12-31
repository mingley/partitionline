//! Topic metadata, partition lists and leaders.

use super::connection::startup_remaining;
use super::partition_map::PartitionMap;
use super::preferred::{drop_stale_preferred, snapshot_preferred_epochs};
#[cfg(test)]
use super::reuse::fill_reused_topics;
use super::topic_partition::{PartitionInfo, TopicPartition};
use super::Consumer;
use crate::cluster::Cluster;
use crate::error::{Error, Result};
use crate::protocol::api::{
    decode_metadata_response_into, encode_metadata_request_ref, metadata_v0_names_ref,
    MetadataResponse, PartitionMetadata,
};
use crate::protocol::api_keys::METADATA;
use crate::protocol::group::Topic;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

impl Consumer {
    /// Partition indexes from the metadata image already loaded for `names`.
    ///
    /// The caller refreshes that image. This does not send another Metadata
    /// request. Names are resolved together, in request order.
    pub(crate) fn partition_ids_all<T: AsRef<str>>(&self, names: &[T]) -> Result<Vec<Vec<i32>>> {
        if names.is_empty() {
            return Ok(Vec::new());
        }
        let Some(md) = self.metadata.as_ref() else {
            let name = names
                .first()
                .map(|topic| topic.as_ref().to_string())
                .unwrap_or_default();
            return Err(Error::UnknownTopic(name));
        };
        partition_indexes_for_names(&md.topics, names.iter().map(topic_name_ref))
    }

    pub(super) async fn refresh_topic_metadata(&mut self, topic: &String) -> Result<()> {
        if self.cached_partition_metadata(topic) {
            return Ok(());
        }
        self.refresh_metadata(Some(std::slice::from_ref(topic)))
            .await
    }

    pub(super) async fn refresh_metadata(&mut self, topics: Option<&[String]>) -> Result<()> {
        self.refresh_metadata_timeout(topics, self.cfg.request_timeout)
            .await
    }

    /// Refresh metadata for `topics`, bounded by one `timeout`.
    pub(crate) fn refresh_metadata_timeout<'a>(
        &'a mut self,
        topics: Option<&'a [String]>,
        timeout: Duration,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        self.refresh_metadata_timeout_ref(topics, timeout)
    }

    /// [`Self::refresh_metadata_timeout`] for caller-owned topic names.
    pub(crate) async fn refresh_metadata_timeout_ref<T: AsRef<str> + Sync>(
        &mut self,
        topics: Option<&[T]>,
        timeout: Duration,
    ) -> Result<()> {
        let deadline = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        self.refresh_metadata_until(topics, deadline).await
    }

    async fn refresh_metadata_until<T: AsRef<str> + Sync>(
        &mut self,
        topics: Option<&[T]>,
        deadline: Instant,
    ) -> Result<()> {
        let full_listing = topics.is_none();
        self.full_metadata_at = None;
        if self.conn.idle_expired(self.cfg.connections_max_idle) {
            self.reconnect_bootstrap(deadline).await?;
        }
        if self.metadata_version == 0 {
            // A rejected body must fail here. Encode failure inside roundtrip
            // closes the bootstrap socket.
            let allow = self.cfg.allow_auto_topic_creation || topics.is_none();
            metadata_v0_names_ref(topics, allow)?;
        }
        let mut version = self.metadata_version;
        let allow = self.cfg.allow_auto_topic_creation || version < 4 && topics.is_none();
        let mut encoded = bytes::BytesMut::new();
        encode_metadata_request_ref(&mut encoded, version, topics, allow)?;
        let mut body = match self
            .conn
            .roundtrip(
                METADATA,
                version,
                |buf| {
                    buf.extend_from_slice(&encoded);
                    Ok(())
                },
                startup_remaining(deadline)?,
            )
            .await
        {
            Ok(b) => b,
            Err(e) if e.is_retriable() || matches!(e, Error::Closed) => {
                self.reconnect_bootstrap(deadline).await?;
                version = self.metadata_version;
                let allow = self.cfg.allow_auto_topic_creation || version < 4 && topics.is_none();
                encoded.clear();
                encode_metadata_request_ref(&mut encoded, version, topics, allow)?;
                self.conn
                    .roundtrip(
                        METADATA,
                        version,
                        |buf| {
                            buf.extend_from_slice(&encoded);
                            Ok(())
                        },
                        startup_remaining(deadline)?,
                    )
                    .await?
            }
            Err(e) => return Err(e),
        };
        if version >= 10
            && [
                crate::protocol::api_keys::OFFSET_COMMIT,
                crate::protocol::api_keys::OFFSET_FETCH,
            ]
            .iter()
            .any(|api| {
                self.versions
                    .get(api)
                    .is_some_and(|range| range.min_version <= 10 && range.max_version >= 10)
            })
        {
            crate::protocol::group::validate_offset_metadata_bounds(
                &body,
                version,
                crate::protocol::group::OffsetLimits::default(),
            )?;
        }
        let mut md = self.metadata.take().unwrap_or_else(MetadataResponse::blank);
        decode_metadata_response_into(&mut body, version, &mut md)?;
        md.check()?;
        if full_listing {
            self.full_metadata_at = Some(Instant::now());
        }
        if self.preferred.is_empty() {
            self.cluster.apply_image(&md, version);
        } else {
            let watched = snapshot_preferred_epochs(&self.preferred, &self.cluster);
            self.cluster.apply_image(&md, version);
            drop_stale_preferred(&mut self.preferred, &self.cluster, &watched);
        }
        self.metadata = Some(md);
        self.refresh_topic_identities();
        self.adopt_recreated_topics();
        Ok(())
    }

    pub(crate) fn topic_metadata_fresh(&self, topic: &str) -> bool {
        self.cluster.topic_fresh(topic, self.cfg.metadata_max_age)
    }

    pub(crate) fn broker_known(&self, node: i32) -> bool {
        self.cluster.brokers.contains_key(&node)
    }

    pub(crate) fn leader_of(&self, topic: &str, partition: i32) -> Result<(i32, String)> {
        self.cluster.leader(topic, partition)
    }

    /// Store Produce/Fetch/Share NodeEndpoints before a CurrentLeader patch.
    pub(crate) async fn apply_node_endpoints(
        &mut self,
        endpoints: &[crate::protocol::api::NodeEndpoint],
    ) {
        self.cluster.apply_node_endpoints(endpoints);
    }

    /// Patch one partition leader from a share response. A negative id and an
    /// epoch older than the cached leader epoch leave the cache unchanged.
    pub(crate) fn apply_share_leader(
        &mut self,
        topic: &str,
        partition: i32,
        leader_id: i32,
        leader_epoch: i32,
    ) -> bool {
        leader_id >= 0
            && self
                .cluster
                .apply_current_leader(topic, partition, leader_id, leader_epoch)
    }

    pub(crate) fn invalidate_topic(&mut self, topic: &str) {
        self.cluster.invalidate_topic(topic);
    }

    pub(crate) fn invalidate_topics(&mut self, topics: &[String]) {
        self.cluster
            .invalidate_topics(topics.iter().map(String::as_str));
    }

    /// Partition metadata for `topic` (Java `partitionsFor`: leader, replicas, ISR,
    /// offline replicas, leader epoch).
    ///
    /// Waits up to
    /// [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn partitions_for(&mut self, topic: impl Into<String>) -> Result<Vec<PartitionInfo>> {
        let timeout = self.cfg.request_timeout;
        self.partitions_for_timeout(topic, timeout).await
    }

    /// [`Self::partitions_for`] with its own timeout (Java `partitionsFor(String,
    /// Duration)`).
    ///
    /// A topic still inside
    /// [`ConsumerConfig::metadata_max_age`](crate::ConsumerConfig::metadata_max_age)
    /// is returned from the cached image. A zero max age always asks the broker.
    pub async fn partitions_for_timeout(
        &mut self,
        topic: impl Into<String>,
        timeout: Duration,
    ) -> Result<Vec<PartitionInfo>> {
        let topic = topic.into();
        self.reject_pending_wakeup()?;
        Topic::validate(&topic)?;
        if !self.cached_partition_metadata(&topic) {
            self.refresh_metadata_timeout(Some(std::slice::from_ref(&topic)), timeout)
                .await?;
        }
        let infos = self.partition_infos(Some(topic.as_str())).await?;
        if infos.is_empty() {
            return Err(Error::UnknownTopic(topic));
        }
        Ok(infos)
    }

    /// True when the metadata image still has a usable copy of `topic` and
    /// that copy is inside `metadata_max_age`.
    fn cached_partition_metadata(&self, topic: &str) -> bool {
        if !self.topic_metadata_fresh(topic) {
            return false;
        }
        self.metadata.as_ref().is_some_and(|metadata| {
            metadata.topics.iter().any(|item| {
                item.name.as_deref() == Some(topic)
                    && item.error_code == 0
                    && !item.partitions.is_empty()
            })
        })
    }

    /// Cluster Metadata for every topic (Java `listTopics`).
    ///
    /// A full listing still inside
    /// [`ConsumerConfig::metadata_max_age`](crate::ConsumerConfig::metadata_max_age)
    /// is reused. Waits up to
    /// [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn list_topics(&mut self) -> Result<Vec<PartitionInfo>> {
        let timeout = self.cfg.request_timeout;
        self.list_topics_timeout(timeout).await
    }

    /// [`Self::list_topics`] with its own timeout (Java `listTopics(Duration)`).
    pub async fn list_topics_timeout(&mut self, timeout: Duration) -> Result<Vec<PartitionInfo>> {
        self.reject_pending_wakeup()?;
        let fresh = self.full_metadata_at.is_some_and(|at| {
            !self.cfg.metadata_max_age.is_zero() && at.elapsed() < self.cfg.metadata_max_age
        });
        if !fresh {
            self.refresh_metadata_timeout(None, timeout).await?;
        }
        self.partition_infos(None).await
    }

    #[expect(
        clippy::manual_async_fn,
        reason = "The explicit Send future avoids lifetime inference failures"
    )]
    fn partition_infos<'a>(
        &'a self,
        only: Option<&'a str>,
    ) -> impl std::future::Future<Output = Result<Vec<PartitionInfo>>> + Send + 'a {
        async move {
            match &self.metadata {
                Some(md) => partition_infos_from(md, only),
                None => Ok(Vec::new()),
            }
        }
    }
}

pub(super) fn cached_leader(leaders: &[i32], partition: i32) -> Option<i32> {
    let idx = usize::try_from(partition).ok()?;
    leaders.get(idx).copied().filter(|id| *id >= 0)
}

pub(super) fn cached_epoch(epochs: &[i32], partition: i32) -> i32 {
    crate::cluster::partition_epoch(epochs, partition)
}

/// True when `topic` is the same topic as the previous call.
///
/// The same allocation hits immediately. A new allocation of the same name,
/// which `assign` creates for each partition, still reuses the loaded lists.
pub(super) fn reuse_topic_cache<'a>(
    cached_topic: &mut Option<&'a Arc<str>>,
    cached_name: &mut Option<&'a str>,
    topic: &'a Arc<str>,
) -> bool {
    if cached_topic.is_some_and(|cached| Arc::ptr_eq(cached, topic)) {
        return true;
    }
    let name = topic.as_ref();
    let same = *cached_name == Some(name);
    *cached_topic = Some(topic);
    if !same {
        *cached_name = Some(name);
    }
    same
}

/// Sorted topic names from an epoch-recovery coordinate list, once each.
#[cfg(test)]
pub(super) fn unique_coord_topics<'a>(topics: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    let mut names = Vec::new();
    let mut seen = HashSet::new();
    for topic in topics {
        if seen.insert(topic) {
            names.push(topic.to_owned());
        }
    }
    names.sort();
    names
}

/// Topic names in assignment order, once each.
///
/// A missing-leader refresh asks Metadata for these names. One entry per
/// partition would repeat the topic and the broker would skip the copies.
#[cfg(test)]
fn unique_assigned_topics(assigned: &[(Arc<str>, i32, i64)]) -> Vec<String> {
    let mut topics = Vec::new();
    fill_reused_topics(
        &mut topics,
        assigned.iter().map(|(topic, _, _)| topic.as_ref()),
    );
    topics
}

/// Whether every topic still has fresh metadata.
///
/// The first stale topic stops the walk.
pub(crate) fn topics_metadata_fresh<'a>(
    topics: impl IntoIterator<Item = &'a str>,
    mut fresh: impl FnMut(&str) -> bool,
) -> bool {
    for topic in topics {
        if !fresh(topic) {
            return false;
        }
    }
    true
}

/// Whether any incomplete assignment needs a metadata refresh.
///
/// One topic name is checked once. A fresh topic does not inspect every
/// partition's age. The first stale, incomplete partition stops the walk.
pub(super) fn assignment_metadata_stale(
    assigned: &[(Arc<str>, i32, i64)],
    completed: &PartitionMap<()>,
    cluster: &Cluster,
    max_age: Duration,
) -> bool {
    let mut cached: Option<&str> = None;
    let mut fresh = false;
    for (topic, partition, _) in assigned {
        let name = topic.as_ref();
        if cached != Some(name) {
            fresh = cluster.topic_fresh(name, max_age);
            cached = Some(name);
        }
        if !fresh && !completed.contains(topic, *partition) {
            return true;
        }
    }
    false
}

/// Partition indexes for one topic across every copy in a Metadata response.
///
/// A later successful copy supplies indexes even when an earlier copy has a
/// topic error. Negative indexes are omitted. The result is sorted and unique.
pub(super) enum ListedPartitions {
    Missing,
    Error(i16),
    Indexes(Vec<i32>),
}

/// List partition indexes for each requested topic.
///
/// A topic named twice keeps every copy until the list is resolved. A missing
/// topic returns an error.
fn topic_name_ref<T: AsRef<str>>(topic: &T) -> &str {
    topic.as_ref()
}

pub(super) fn topic_partition_ref(tp: &TopicPartition) -> (&str, i32) {
    (tp.topic.as_str(), tp.partition)
}

fn partition_indexes_for_names<'a>(
    topics: &[crate::protocol::api::TopicMetadata],
    names: impl IntoIterator<Item = &'a str>,
) -> Result<Vec<Vec<i32>>> {
    let mut copies: HashMap<&str, Vec<usize>> = HashMap::with_capacity(topics.len().min(4096));
    for (index, topic) in topics.iter().enumerate() {
        if let Some(name) = topic.name.as_deref() {
            if let Some(slots) = copies.get_mut(name) {
                slots.push(index);
            } else {
                if copies.len() == copies.capacity() {
                    copies.reserve(topics.len().saturating_sub(index).min(4096));
                }
                let _ = copies.insert(name, vec![index]);
            }
        }
    }
    let mut out = Vec::new();
    for name in names {
        let entries: Vec<(i16, Vec<i32>)> = copies
            .get(name)
            .into_iter()
            .flatten()
            .filter_map(|index| topics.get(*index))
            .map(|topic| {
                (
                    topic.error_code,
                    topic
                        .partitions
                        .iter()
                        .map(|partition| partition.partition_index)
                        .collect(),
                )
            })
            .collect();
        out.push(
            match listed_partition_indexes(
                entries.iter().map(|(error, ids)| (*error, ids.as_slice())),
            ) {
                ListedPartitions::Indexes(indexes) => indexes,
                ListedPartitions::Error(code) => return Err(Error::broker(code, name.to_string())),
                ListedPartitions::Missing => return Err(Error::UnknownTopic(name.to_string())),
            },
        );
    }
    Ok(out)
}

pub(super) fn listed_partition_indexes<'a>(
    entries: impl IntoIterator<Item = (i16, &'a [i32])>,
) -> ListedPartitions {
    let mut saw = false;
    let mut error = None;
    let mut indexes = Vec::new();
    for (error_code, partitions) in entries {
        saw = true;
        if error_code != 0 {
            if error.is_none() {
                error = Some(error_code);
            }
            continue;
        }
        error = None;
        indexes.extend(partitions.iter().copied().filter(|index| *index >= 0));
    }
    if !saw {
        return ListedPartitions::Missing;
    }
    if indexes.is_empty() {
        if let Some(code) = error {
            return ListedPartitions::Error(code);
        }
    }
    indexes.sort_unstable();
    indexes.dedup();
    ListedPartitions::Indexes(indexes)
}

/// Copy the topics named `name` out of a metadata image.
pub(crate) fn snapshot_named_topics(
    image: &parking_lot::Mutex<MetadataResponse>,
    name: &str,
) -> Vec<crate::protocol::api::TopicMetadata> {
    image
        .lock()
        .topics
        .iter()
        .filter(|topic| topic.name.as_deref() == Some(name))
        .cloned()
        .collect()
}

pub(crate) fn partition_infos_from<'a>(
    md: &'a MetadataResponse,
    only: Option<&'a str>,
) -> Result<Vec<PartitionInfo>> {
    let mut order: Vec<&str> = Vec::new();
    let mut parts: Vec<Vec<&PartitionMetadata>> = Vec::new();
    let mut seen_indexes: Vec<HashSet<i32>> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    let mut topic_error: HashMap<&str, i16> = HashMap::new();
    let mut first_error: Option<(&str, i16)> = None;
    for tmd in &md.topics {
        let Some(name) = tmd.name.as_deref() else {
            continue;
        };
        if only.is_some_and(|wanted| name != wanted) {
            continue;
        }
        if tmd.error_code != 0 {
            if first_error.is_none() {
                first_error = Some((name, tmd.error_code));
            }
            if let std::collections::hash_map::Entry::Vacant(slot) = topic_error.entry(name) {
                let _ = slot.insert(tmd.error_code);
            }
            continue;
        }
        let slot = if let Some(&slot) = slots.get(name) {
            slot
        } else {
            let slot = parts.len();
            let _ = slots.insert(name, slot);
            order.push(name);
            parts.push(Vec::with_capacity(tmd.partitions.len()));
            seen_indexes.push(HashSet::with_capacity(tmd.partitions.len()));
            slot
        };
        for partition in &tmd.partitions {
            if partition.partition_index >= 0 {
                let fresh = match seen_indexes.get_mut(slot) {
                    Some(seen) => seen.insert(partition.partition_index),
                    None => false,
                };
                if fresh {
                    if let Some(stored) = parts.get_mut(slot) {
                        stored.push(partition);
                    }
                }
            }
        }
    }
    if let Some(wanted) = only {
        if !slots.contains_key(wanted) {
            if let Some(code) = topic_error.get(wanted) {
                return Err(Error::broker(*code, wanted.to_owned()));
            }
            return Ok(Vec::new());
        }
    } else if parts.is_empty() {
        if let Some((name, code)) = first_error {
            return Err(Error::broker(code, name.to_owned()));
        }
    }
    let mut out = Vec::new();
    for (index, name) in order.into_iter().enumerate() {
        let Some(partitions) = parts.get(index) else {
            continue;
        };
        for partition in partitions {
            out.push(PartitionInfo::from_partition_metadata(name, partition));
        }
    }
    Ok(out)
}

pub(super) fn collect_missing_leader_names<'a, T, F>(
    queries: &'a [(T, i32, i64)],
    pending: &[usize],
    mut missing: F,
) -> (Vec<&'a str>, Vec<usize>)
where
    T: AsRef<str>,
    F: FnMut(&str, i32) -> bool,
{
    let mut missing_names = Vec::new();
    let mut missing_indexes = Vec::new();
    let mut seen = HashSet::new();
    for chunk in pending.chunks(1024) {
        for &index in chunk {
            let Some((topic, partition, _)) = queries.get(index) else {
                continue;
            };
            let topic = topic.as_ref();
            if missing(topic, *partition) {
                missing_indexes.push(index);
                if missing_names.last() != Some(&topic) && seen.insert(topic) {
                    missing_names.push(topic);
                }
            }
        }
    }
    (missing_names, missing_indexes)
}

#[cfg(test)]
mod tests;
