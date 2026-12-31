//! List, change and delete a group's committed offsets.

use super::leaders::LeaderFrame;
use super::Admin;
use crate::error::{self, Error, Result};
use crate::protocol::api_keys::{pick_version, OFFSET_COMMIT, OFFSET_DELETE, OFFSET_FETCH};
use crate::protocol::group::{
    decode_offset_commit_response, decode_offset_delete_response,
    decode_offset_fetch_groups_response, decode_offset_fetch_response, encode_offset_commit_named,
    encode_offset_delete_named_topics, encode_offset_fetch_groups_named, encode_offset_fetch_named,
    BorrowedOffsetFetchRequestGroup, OffsetDeleteResult, COORDINATOR_GROUP, DEFAULT_RETENTION_TIME,
};
use bytes::{Bytes, BytesMut};
use std::collections::HashMap;
use std::fmt;
use std::time::{Duration, Instant};

/// One group's topic-partition filter (Java `ListConsumerGroupOffsetsSpec`).
///
/// `partitions: None` is every committed partition (OffsetFetch null
/// Topics). Empty `partitions` is a no-op for that group.
///
/// [`std::fmt::Display`] is Java `ListConsumerGroupOffsetsSpec.toString`
/// (`topicPartitions=null` when [`Self::all`]).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ListConsumerGroupOffsetsSpec {
    /// Topic-partitions to fetch. `None` is all committed partitions.
    pub partitions: Option<Vec<crate::TopicPartition>>,
}

impl ListConsumerGroupOffsetsSpec {
    /// Every committed partition (Java null `topicPartitions`).
    #[must_use]
    pub fn all() -> Self {
        Self { partitions: None }
    }

    /// Named topic-partitions (Java `ListConsumerGroupOffsetsSpec.topicPartitions`).
    #[must_use]
    pub fn topic_partitions(
        partitions: impl IntoIterator<Item = impl Into<crate::TopicPartition>>,
    ) -> Self {
        Self {
            partitions: Some(partitions.into_iter().map(Into::into).collect()),
        }
    }

    /// Java `ListConsumerGroupOffsetsSpec.topicPartitions` (`None` is all).
    #[must_use]
    pub fn partitions(&self) -> Option<&[crate::TopicPartition]> {
        self.partitions.as_deref()
    }
}

impl fmt::Display for ListConsumerGroupOffsetsSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ListConsumerGroupOffsetsSpec(topicPartitions=")?;
        match &self.partitions {
            None => f.write_str("null")?,
            Some(tps) => {
                f.write_str("[")?;
                for (i, tp) in tps.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{tp}")?;
                }
                f.write_str("]")?;
            }
        }
        f.write_str(")")
    }
}

fn borrowed_offset_fetch_groups<'a>(
    jobs: &'a [(String, ListConsumerGroupOffsetsSpec)],
    idxs: &[usize],
) -> Result<Vec<BorrowedOffsetFetchRequestGroup<'a>>> {
    let mut groups = Vec::new();
    for &i in idxs {
        let job = jobs
            .get(i)
            .ok_or_else(|| Error::protocol("missing group spec"))?;
        let topics = job
            .1
            .partitions
            .as_deref()
            .map(|parts| crate::group::group_borrowed_offset_fetch_topics(parts));
        groups.push(BorrowedOffsetFetchRequestGroup {
            group_id: job.0.as_str(),
            member_id: None,
            member_epoch: -1,
            topics,
        });
    }
    Ok(groups)
}

pub(super) async fn listed_group_offsets(
    spec: &ListConsumerGroupOffsetsSpec,
    fetched: &mut [crate::protocol::group::FetchedOffsetTopic],
) -> Result<Vec<(crate::TopicPartition, crate::OffsetAndMetadata)>> {
    match &spec.partitions {
        None => {
            let map = crate::group::committed_offset_map(fetched)?;
            Ok(crate::group::committed_offset_pairs(map))
        }
        Some(ps) => {
            crate::group::check_fetched_offsets(fetched)?;
            let index = crate::group::index_fetched_offsets(fetched);
            let mut listed = Vec::with_capacity(ps.len());
            for tp in ps {
                let md = index
                    .get(&(tp.topic.as_str(), tp.partition))
                    .copied()
                    .map(crate::group::offset_and_metadata_from)
                    .unwrap_or_else(|| crate::OffsetAndMetadata::new(-1));
                listed.push((tp.clone(), md));
            }
            Ok(listed)
        }
    }
}

impl Admin {
    /// Delete committed offsets for `group_id` (OffsetDelete api 47).
    ///
    /// Sent to the group coordinator.
    ///
    /// Each item is a [`crate::TopicPartition`] (or anything that converts to one).
    /// Java `deleteConsumerGroupOffsets` is
    /// [`Self::delete_consumer_group_offsets`].
    pub async fn delete_offsets(
        &mut self,
        group_id: &str,
        partitions: impl IntoIterator<Item = impl Into<crate::TopicPartition>>,
    ) -> Result<Vec<OffsetDeleteResult>> {
        let timeout = self.cfg.request_timeout;
        self.delete_offsets_timeout(group_id, partitions, timeout)
            .await
    }

    /// [`Self::delete_offsets`] with its own deadline.
    pub async fn delete_offsets_timeout(
        &mut self,
        group_id: &str,
        partitions: impl IntoIterator<Item = impl Into<crate::TopicPartition>>,
        timeout: Duration,
    ) -> Result<Vec<OffsetDeleteResult>> {
        let partitions: Vec<(String, i32)> = partitions
            .into_iter()
            .map(|p| {
                let tp = p.into();
                (tp.topic, tp.partition)
            })
            .collect();
        let topics = offset_delete_named_topics(&partitions);
        let version = self
            .offset_delete_version
            .ok_or_else(|| Error::Unsupported("broker does not support OffsetDelete".into()))?;
        let deadline = Instant::now() + timeout;
        let (err, results) = self
            .call_coordinator(
                (COORDINATOR_GROUP, group_id),
                (OFFSET_DELETE, version),
                deadline,
                |buf| encode_offset_delete_named_topics(buf, group_id, &topics),
                |body| {
                    let (err, results, ..) = decode_offset_delete_response(body)?;
                    Ok((err, results))
                },
            )
            .await?;
        if err != 0 {
            return Err(Error::broker(err, "OffsetDelete"));
        }
        Ok(results)
    }

    /// Delete committed offsets (Java `Admin.deleteConsumerGroupOffsets`).
    ///
    /// Same wire as [`Self::delete_offsets`]: OffsetDelete api 47 on the group
    /// coordinator.
    pub async fn delete_consumer_group_offsets(
        &mut self,
        group_id: &str,
        partitions: impl IntoIterator<Item = impl Into<crate::TopicPartition>>,
    ) -> Result<Vec<OffsetDeleteResult>> {
        let timeout = self.cfg.request_timeout;
        self.delete_consumer_group_offsets_timeout(group_id, partitions, timeout)
            .await
    }

    /// [`Self::delete_consumer_group_offsets`] with its own deadline.
    pub async fn delete_consumer_group_offsets_timeout(
        &mut self,
        group_id: &str,
        partitions: impl IntoIterator<Item = impl Into<crate::TopicPartition>>,
        timeout: Duration,
    ) -> Result<Vec<OffsetDeleteResult>> {
        self.delete_offsets_timeout(group_id, partitions, timeout)
            .await
    }

    /// List committed offsets for `group_id` (Java `listConsumerGroupOffsets`).
    ///
    /// On v10, the client resolves topic names to current UUIDs. Partitions with no
    /// committed offset return [`crate::OffsetAndMetadata`] offset `-1`. Empty
    /// `partitions` returns an empty list. For every committed partition, use
    /// [`Self::list_all_consumer_group_offsets`]. Waits up to
    /// [`AdminConfig::request_timeout`](crate::admin::AdminConfig::request_timeout).
    pub async fn list_consumer_group_offsets(
        &mut self,
        group_id: &str,
        partitions: impl IntoIterator<Item = impl Into<crate::TopicPartition>>,
    ) -> Result<Vec<(crate::TopicPartition, crate::OffsetAndMetadata)>> {
        let timeout = self.cfg.request_timeout;
        self.list_consumer_group_offsets_timeout(group_id, partitions, timeout)
            .await
    }

    /// [`Self::list_consumer_group_offsets`] with its own timeout.
    pub async fn list_consumer_group_offsets_timeout(
        &mut self,
        group_id: &str,
        partitions: impl IntoIterator<Item = impl Into<crate::TopicPartition>>,
        timeout: Duration,
    ) -> Result<Vec<(crate::TopicPartition, crate::OffsetAndMetadata)>> {
        self.list_consumer_group_offsets_with(group_id, partitions, false, timeout)
            .await
    }

    /// [`Self::list_consumer_group_offsets`] plus `requireStable` and timeout.
    ///
    /// `require_stable` is OffsetFetch v7+ RequireStable.
    pub async fn list_consumer_group_offsets_with(
        &mut self,
        group_id: &str,
        partitions: impl IntoIterator<Item = impl Into<crate::TopicPartition>>,
        require_stable: bool,
        timeout: Duration,
    ) -> Result<Vec<(crate::TopicPartition, crate::OffsetAndMetadata)>> {
        let started = Instant::now();
        let partitions = crate::offsets::collect_bounded_partitions(partitions)?;
        if partitions.is_empty() {
            return Ok(Vec::new());
        }
        let fetched = self
            .fetch_consumer_group_offsets(
                group_id,
                Some(partitions.as_slice()),
                require_stable,
                timeout.saturating_sub(started.elapsed()),
            )
            .await?;
        crate::group::check_fetched_offsets(&fetched)?;
        let index = crate::group::index_fetched_offsets(&fetched);
        let mut listed = Vec::with_capacity(partitions.len());
        for tp in partitions {
            let md = index
                .get(&(tp.topic.as_str(), tp.partition))
                .copied()
                .map(crate::group::offset_and_metadata_from)
                .unwrap_or_else(|| crate::OffsetAndMetadata::new(-1));
            listed.push((tp, md));
        }
        Ok(listed)
    }

    /// List every committed offset for `group_id` (Java
    /// `listConsumerGroupOffsets(groupId)` with no topic-partition filter).
    ///
    /// Sends a null topic list (v2+). On v10, the client resolves the returned
    /// topic UUIDs using fresh metadata. A long-lived Admin can reuse its
    /// authenticated bootstrap and remote coordinator connections. Waits up to
    /// [`AdminConfig::request_timeout`](crate::admin::AdminConfig::request_timeout). For `requireStable` and its own timeout,
    /// use [`Self::list_all_consumer_group_offsets_with`].
    pub async fn list_all_consumer_group_offsets(
        &mut self,
        group_id: &str,
    ) -> Result<Vec<(crate::TopicPartition, crate::OffsetAndMetadata)>> {
        let timeout = self.cfg.request_timeout;
        self.list_all_consumer_group_offsets_timeout(group_id, timeout)
            .await
    }

    /// [`Self::list_all_consumer_group_offsets`] with its own timeout.
    ///
    /// RequireStable stays false. For `requireStable`, use
    /// [`Self::list_all_consumer_group_offsets_with`].
    pub async fn list_all_consumer_group_offsets_timeout(
        &mut self,
        group_id: &str,
        timeout: Duration,
    ) -> Result<Vec<(crate::TopicPartition, crate::OffsetAndMetadata)>> {
        self.list_all_consumer_group_offsets_with(group_id, false, timeout)
            .await
    }

    /// [`Self::list_all_consumer_group_offsets`] plus `requireStable` and
    /// timeout (Java `ListConsumerGroupOffsetsOptions`).
    pub async fn list_all_consumer_group_offsets_with(
        &mut self,
        group_id: &str,
        require_stable: bool,
        timeout: Duration,
    ) -> Result<Vec<(crate::TopicPartition, crate::OffsetAndMetadata)>> {
        let mut fetched = self
            .fetch_consumer_group_offsets(group_id, None, require_stable, timeout)
            .await?;
        let map = crate::group::committed_offset_map(&mut fetched)?;
        Ok(crate::group::committed_offset_pairs(map))
    }

    /// List committed offsets for several groups (Java
    /// `listConsumerGroupOffsets(Map<String, ListConsumerGroupOffsetsSpec>)`).
    ///
    /// With OffsetFetch v10, each call resolves topic IDs and discovers
    /// coordinators again. A live Admin can reuse its authenticated bootstrap
    /// connection and one remote connection when all groups share that coordinator.
    ///
    /// OffsetFetch v8+ Groups array of N (KIP-709): groups that share a coordinator
    /// go in one RPC. Brokers that only speak OffsetFetch v1–v7 get one OffsetFetch
    /// per group. Empty input is a no-op. Empty
    /// [`ListConsumerGroupOffsetsSpec::topic_partitions`] for a group is a no-op
    /// for that group. Waits up to [`AdminConfig::request_timeout`](crate::admin::AdminConfig::request_timeout). For
    /// `requireStable` and its own timeout, use
    /// [`Self::list_consumer_group_offsets_for_groups_with`].
    pub async fn list_consumer_group_offsets_for_groups(
        &mut self,
        groups: impl IntoIterator<Item = (impl Into<String>, ListConsumerGroupOffsetsSpec)>,
    ) -> Result<
        Vec<(
            String,
            Vec<(crate::TopicPartition, crate::OffsetAndMetadata)>,
        )>,
    > {
        let timeout = self.cfg.request_timeout;
        self.list_consumer_group_offsets_for_groups_timeout(groups, timeout)
            .await
    }

    /// [`Self::list_consumer_group_offsets_for_groups`] with its own timeout.
    ///
    /// RequireStable stays false. For `requireStable`, use
    /// [`Self::list_consumer_group_offsets_for_groups_with`].
    pub async fn list_consumer_group_offsets_for_groups_timeout(
        &mut self,
        groups: impl IntoIterator<Item = (impl Into<String>, ListConsumerGroupOffsetsSpec)>,
        timeout: Duration,
    ) -> Result<
        Vec<(
            String,
            Vec<(crate::TopicPartition, crate::OffsetAndMetadata)>,
        )>,
    > {
        self.list_consumer_group_offsets_for_groups_with(groups, false, timeout)
            .await
    }

    /// [`Self::list_consumer_group_offsets_for_groups`] plus `requireStable` and
    /// timeout (Java `ListConsumerGroupOffsetsOptions`).
    ///
    /// `require_stable` is OffsetFetch v7+ RequireStable. Groups on different
    /// coordinators are fetched together.
    pub async fn list_consumer_group_offsets_for_groups_with(
        &mut self,
        groups: impl IntoIterator<Item = (impl Into<String>, ListConsumerGroupOffsetsSpec)>,
        require_stable: bool,
        timeout: Duration,
    ) -> Result<
        Vec<(
            String,
            Vec<(crate::TopicPartition, crate::OffsetAndMetadata)>,
        )>,
    > {
        let target = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        let deadline = crate::net::Deadline::from_std(target);
        let mut jobs = Vec::new();
        let mut parts = 0usize;
        let mut strings = 0usize;
        let limits = crate::protocol::group::OffsetLimits::default();
        for (group, spec) in groups {
            if jobs.len() >= 256 {
                return Err(Error::protocol("too many offset groups"));
            }
            let group = group.into();
            if group.len() > limits.string_bytes {
                return Err(Error::protocol("offset group string exceeds limit"));
            }
            strings = strings
                .checked_add(group.len())
                .filter(|count| *count <= limits.total_string_bytes)
                .ok_or_else(|| Error::protocol("offset group strings exceed limit"))?;
            if let Some(partitions) = &spec.partitions {
                if partitions.len() > limits.array_elements {
                    return Err(Error::protocol("too many offset partitions"));
                }
                parts = parts
                    .checked_add(partitions.len())
                    .filter(|count| *count <= limits.total_elements)
                    .ok_or_else(|| Error::protocol("offset aggregate partitions exceed limit"))?;
                for partition in partitions {
                    if partition.topic.len() > limits.string_bytes {
                        return Err(Error::protocol("offset topic string exceeds limit"));
                    }
                    strings = strings
                        .checked_add(partition.topic.len())
                        .filter(|count| *count <= limits.total_string_bytes)
                        .ok_or_else(|| Error::protocol("offset aggregate strings exceed limit"))?;
                }
            }
            jobs.push((group, spec));
        }
        if jobs.is_empty() {
            return Ok(Vec::new());
        }
        let mut out: Vec<(
            String,
            Vec<(crate::TopicPartition, crate::OffsetAndMetadata)>,
        )> = jobs.iter().map(|(g, _)| (g.clone(), Vec::new())).collect();
        let mut remaining: Vec<usize> = Vec::new();
        for (i, (_, spec)) in jobs.iter().enumerate() {
            if spec.partitions.as_ref().is_some_and(Vec::is_empty) {
                continue;
            }
            remaining.push(i);
        }
        if remaining.is_empty() {
            return Ok(out);
        }
        if self
            .versions
            .get(&OFFSET_FETCH)
            .is_some_and(|range| range.min_version <= 10 && range.max_version >= 10)
        {
            return self
                .fetch_named_groups_v10(&jobs, require_stable, deadline)
                .await;
        }
        {
            if let Some(_bootstrap_version) = self
                .versions
                .get(&OFFSET_FETCH)
                .and_then(|v| pick_version(v.min_version, v.max_version, 8, 9))
            {
                let deadline = target;
                let mut attempt = 0u32;
                loop {
                    if Instant::now() >= deadline {
                        return Err(Error::Timeout);
                    }
                    let group_ids: Vec<&str> = remaining
                        .iter()
                        .filter_map(|&i| jobs.get(i).map(|j| j.0.as_str()))
                        .collect();
                    let coords = self
                        .discover_coords(&group_ids, COORDINATOR_GROUP, deadline)
                        .await?;
                    let mut by_node: HashMap<i32, Vec<usize>> = HashMap::new();
                    for &i in &remaining {
                        let group_id = jobs
                            .get(i)
                            .ok_or_else(|| Error::protocol("missing group spec"))?
                            .0
                            .as_str();
                        let node = *coords.get(group_id).ok_or_else(|| {
                            Error::protocol(format!("missing coordinator for {group_id}"))
                        })?;
                        by_node.entry(node).or_default().push(i);
                    }
                    let mut nodes: Vec<i32> = by_node.keys().copied().collect();
                    nodes.sort_unstable();
                    let mut next_remaining = Vec::new();
                    let mut retry = false;
                    if nodes.len() > 1 {
                        let mut prepared = HashMap::new();
                        for node in &nodes {
                            let idxs = by_node.get(node).map(Vec::as_slice).unwrap_or(&[]);
                            let _ =
                                prepared.insert(*node, borrowed_offset_fetch_groups(&jobs, idxs)?);
                        }
                        let mut encoded_groups = HashMap::new();
                        for node in &nodes {
                            let Ok(version) = self.offset_version_on(*node, OFFSET_FETCH, 8, 9)
                            else {
                                continue;
                            };
                            let groups = prepared.get(node).map(Vec::as_slice).unwrap_or(&[]);
                            let mut payload = BytesMut::new();
                            encode_offset_fetch_groups_named(
                                &mut payload,
                                version,
                                groups,
                                require_stable,
                            )?;
                            let _previous =
                                encoded_groups.insert(*node, (version, payload.freeze()));
                        }
                        let mut finished = self
                            .exchange_leaders(&nodes, deadline, |_admin, node, conn, _timeout| {
                                let version = conn.offset_version(OFFSET_FETCH, 8, 9)?;
                                if let Some((prepared_version, payload)) = encoded_groups.get(&node)
                                {
                                    if *prepared_version == version {
                                        return Ok(LeaderFrame::ready(
                                            OFFSET_FETCH,
                                            version,
                                            payload.clone(),
                                        ));
                                    }
                                }
                                let groups = prepared.get(&node).map(Vec::as_slice).unwrap_or(&[]);
                                let mut payload = BytesMut::new();
                                encode_offset_fetch_groups_named(
                                    &mut payload,
                                    version,
                                    groups,
                                    require_stable,
                                )?;
                                Ok(LeaderFrame::ready(OFFSET_FETCH, version, payload.freeze()))
                            })
                            .await;
                        for node in &nodes {
                            let idxs = by_node.get(node).cloned().unwrap_or_default();
                            let Some((version, body)) = finished.remove(node) else {
                                self.discard_node_conn(*node).await;
                                self.group_coords.last = None;
                                next_remaining.extend(idxs);
                                retry = true;
                                continue;
                            };
                            match body {
                                Err(error) if error.is_retriable() => {
                                    self.discard_node_conn(*node).await;
                                    self.group_coords.last = None;
                                    next_remaining.extend(idxs);
                                    retry = true;
                                }
                                Err(error) => return Err(error),
                                Ok(body) => {
                                    if Self::apply_batched_offset_fetch(
                                        version, &jobs, &idxs, body, &mut out,
                                    )
                                    .await?
                                    {
                                        self.group_coords.last = None;
                                        self.discard_node_conn(*node).await;
                                        next_remaining.extend(idxs);
                                        retry = true;
                                    }
                                }
                            }
                        }
                    } else {
                        for node in nodes {
                            let idxs = by_node.get(&node).cloned().unwrap_or_default();
                            let groups = borrowed_offset_fetch_groups(&jobs, &idxs)?;
                            self.prepare_node_until(node, deadline).await?;
                            let version = self.offset_version_on(node, OFFSET_FETCH, 8, 9)?;
                            let timeout = deadline.saturating_duration_since(Instant::now());
                            if timeout.is_zero() {
                                return Err(Error::Timeout);
                            }
                            let mut encoded = BytesMut::new();
                            encode_offset_fetch_groups_named(
                                &mut encoded,
                                version,
                                &groups,
                                require_stable,
                            )?;
                            let body = {
                                self.roundtrip_known_node(
                                    node,
                                    deadline,
                                    OFFSET_FETCH,
                                    version,
                                    |buf| {
                                        buf.extend_from_slice(&encoded);
                                        Ok(())
                                    },
                                    timeout,
                                )
                                .await
                            };
                            let body = match body {
                                Ok(b) => b,
                                Err(e) if e.is_retriable() => {
                                    self.drop_node_conn(node).await;
                                    self.group_coords.last = None;
                                    next_remaining.extend(idxs);
                                    retry = true;
                                    continue;
                                }
                                Err(e) => return Err(e),
                            };
                            let results = match decode_offset_fetch_groups_response(
                                &mut body.clone(),
                                version,
                            ) {
                                Ok((r, ..)) => r,
                                Err(e)
                                    if e.broker_code()
                                        .is_some_and(error::coordinator_retriable) =>
                                {
                                    self.group_coords.last = None;
                                    self.drop_node_conn(node).await;
                                    next_remaining.extend(idxs);
                                    retry = true;
                                    continue;
                                }
                                Err(e) => return Err(e),
                            };
                            if results
                                .iter()
                                .any(|r| error::coordinator_retriable(r.error_code))
                            {
                                self.group_coords.last = None;
                                self.drop_node_conn(node).await;
                                next_remaining.extend(idxs);
                                retry = true;
                                continue;
                            }
                            let mut by_id: HashMap<
                                String,
                                crate::protocol::group::OffsetFetchGroupResult,
                            > = HashMap::new();
                            for g in results {
                                if g.error_code != 0 {
                                    return Err(Error::broker(g.error_code, g.group_id));
                                }
                                let _ = by_id.insert(g.group_id.clone(), g);
                            }
                            for i in idxs {
                                let job = jobs
                                    .get(i)
                                    .ok_or_else(|| Error::protocol("missing group spec"))?;
                                let Some(mut got) = by_id.remove(&job.0) else {
                                    return Err(Error::protocol(format!(
                                        "OffsetFetch response missing group {}",
                                        job.0
                                    )));
                                };
                                let listed = listed_group_offsets(&job.1, &mut got.topics).await?;
                                let slot = out
                                    .get_mut(i)
                                    .ok_or_else(|| Error::protocol("missing group result slot"))?;
                                slot.1 = listed;
                            }
                        }
                    }
                    if !retry {
                        break;
                    }
                    remaining = next_remaining;
                    self.wait_retry(&mut attempt, deadline).await?;
                }
                return Ok(out);
            }
            for i in remaining {
                let (group_id, spec) = {
                    let job = jobs
                        .get(i)
                        .ok_or_else(|| Error::protocol("missing group spec"))?;
                    (job.0.clone(), job.1.clone())
                };
                let mut fetched = self
                    .fetch_consumer_group_offsets(
                        &group_id,
                        spec.partitions.as_deref(),
                        require_stable,
                        deadline.remaining()?,
                    )
                    .await?;
                let listed = listed_group_offsets(&spec, &mut fetched).await?;
                let slot = out
                    .get_mut(i)
                    .ok_or_else(|| Error::protocol("missing group result slot"))?;
                slot.1 = listed;
            }
            Ok(out)
        }
    }

    /// `Ok(true)` means the whole coordinator batch must be rediscovered.
    async fn apply_batched_offset_fetch(
        version: i16,
        jobs: &[(String, ListConsumerGroupOffsetsSpec)],
        idxs: &[usize],
        body: Bytes,
        out: &mut [(
            String,
            Vec<(crate::TopicPartition, crate::OffsetAndMetadata)>,
        )],
    ) -> Result<bool> {
        let results = match decode_offset_fetch_groups_response(&mut body.clone(), version) {
            Ok((results, ..)) => results,
            Err(error)
                if error
                    .broker_code()
                    .is_some_and(error::coordinator_retriable) =>
            {
                return Ok(true);
            }
            Err(error) => return Err(error),
        };
        if results
            .iter()
            .any(|result| error::coordinator_retriable(result.error_code))
        {
            return Ok(true);
        }
        let mut by_id: HashMap<String, crate::protocol::group::OffsetFetchGroupResult> =
            HashMap::new();
        for group in results {
            if group.error_code != 0 {
                return Err(Error::broker(group.error_code, group.group_id));
            }
            let _ = by_id.insert(group.group_id.clone(), group);
        }
        for i in idxs {
            let job = jobs
                .get(*i)
                .ok_or_else(|| Error::protocol("missing group spec"))?;
            let Some(mut got) = by_id.remove(&job.0) else {
                return Err(Error::protocol(format!(
                    "OffsetFetch response missing group {}",
                    job.0
                )));
            };
            let listed = listed_group_offsets(&job.1, &mut got.topics).await?;
            let slot = out
                .get_mut(*i)
                .ok_or_else(|| Error::protocol("missing group result slot"))?;
            slot.1 = listed;
        }
        Ok(false)
    }

    async fn fetch_consumer_group_offsets(
        &mut self,
        group_id: &str,
        partitions: Option<&[crate::TopicPartition]>,
        require_stable: bool,
        timeout: Duration,
    ) -> Result<Vec<crate::protocol::group::FetchedOffsetTopic>> {
        let started = Instant::now();
        if group_id.len() > crate::protocol::group::OffsetLimits::default().string_bytes {
            return Err(Error::protocol("offset group string exceeds limit"));
        }
        if self
            .versions
            .get(&OFFSET_FETCH)
            .is_some_and(|range| range.min_version <= 10 && range.max_version >= 10)
        {
            let target = started.checked_add(timeout).ok_or(Error::Timeout)?;
            let deadline = crate::net::Deadline::from_std(target);
            let topics = partitions.map(crate::group::group_offset_fetch_topics);
            return self
                .fetch_named_offsets_v10(group_id, topics.as_deref(), require_stable, deadline)
                .await;
        }
        let topics =
            partitions.map(|parts| crate::group::group_borrowed_offset_fetch_topics(parts));
        let client_min = if topics.is_none() { 2 } else { 1 };
        let _bootstrap_version = self
            .versions
            .get(&OFFSET_FETCH)
            .and_then(|v| pick_version(v.min_version, v.max_version, client_min, 9))
            .ok_or_else(|| {
                Error::Unsupported(if topics.is_none() {
                    "broker does not support OffsetFetch v2-9 (null Topics)".into()
                } else {
                    "broker does not support OffsetFetch v1-9".into()
                })
            })?;
        let deadline = started.checked_add(timeout).ok_or(Error::Timeout)?;
        let mut attempt = 0u32;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let node = self
                .coordinator_node(COORDINATOR_GROUP, group_id, deadline)
                .await?;
            self.prepare_node_until(node, deadline).await?;
            let version = self.offset_version_on(node, OFFSET_FETCH, client_min, 9)?;
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return Err(Error::Timeout);
            }
            let mut encoded = BytesMut::new();
            encode_offset_fetch_named(
                &mut encoded,
                version,
                group_id,
                None,
                -1,
                require_stable,
                topics.as_deref(),
            )?;
            let body = {
                self.roundtrip_known_node(
                    node,
                    deadline,
                    OFFSET_FETCH,
                    version,
                    |buf| {
                        buf.extend_from_slice(&encoded);
                        Ok(())
                    },
                    timeout,
                )
                .await
            };
            let body = match body {
                Ok(b) => b,
                Err(e) if e.is_retriable() => {
                    self.drop_node_conn(node).await;
                    self.group_coords.last = None;
                    self.wait_retry(&mut attempt, deadline).await?;
                    continue;
                }
                Err(e) => return Err(e),
            };
            match decode_offset_fetch_response(&mut body.clone(), version) {
                Ok(t) => return Ok(t),
                Err(e) if e.broker_code().is_some_and(error::coordinator_retriable) => {
                    self.group_coords.last = None;
                    self.drop_node_conn(node).await;
                    self.wait_retry(&mut attempt, deadline).await?;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Write committed offsets for `group_id` (Java `alterConsumerGroupOffsets`).
    ///
    /// OffsetCommit v2–v10 on the group coordinator with generation `-1` and an
    /// empty member id (admin, not a group member). Empty `offsets` is a no-op.
    pub async fn alter_consumer_group_offsets(
        &mut self,
        group_id: &str,
        offsets: impl IntoIterator<Item = (impl Into<crate::TopicPartition>, crate::OffsetAndMetadata)>,
    ) -> Result<()> {
        let timeout = self.cfg.request_timeout;
        self.alter_consumer_group_offsets_timeout(group_id, offsets, timeout)
            .await
    }

    /// [`Self::alter_consumer_group_offsets`] with its own deadline.
    ///
    /// v2–v4 RetentionTimeMs stays `-1`.
    pub async fn alter_consumer_group_offsets_timeout(
        &mut self,
        group_id: &str,
        offsets: impl IntoIterator<Item = (impl Into<crate::TopicPartition>, crate::OffsetAndMetadata)>,
        timeout: Duration,
    ) -> Result<()> {
        let started = Instant::now();
        if group_id.len() > crate::protocol::group::OffsetLimits::default().string_bytes {
            return Err(Error::protocol("offset group string exceeds limit"));
        }
        let offsets = crate::offsets::collect_bounded_commits(offsets)?;
        if offsets.is_empty() {
            return Ok(());
        }
        if self
            .versions
            .get(&OFFSET_COMMIT)
            .is_some_and(|range| range.min_version <= 10 && range.max_version >= 10)
        {
            let target = started.checked_add(timeout).ok_or(Error::Timeout)?;
            let deadline = crate::net::Deadline::from_std(target);
            return self
                .commit_named_offsets_v10(group_id, &offsets, deadline)
                .await;
        }
        let topics = crate::group::group_borrowed_offset_topics(&offsets);
        let _bootstrap_version = self
            .versions
            .get(&OFFSET_COMMIT)
            .and_then(|v| pick_version(v.min_version, v.max_version, 2, 9))
            .ok_or_else(|| {
                Error::Unsupported("broker does not support OffsetCommit v2-9".into())
            })?;
        let deadline = started.checked_add(timeout).ok_or(Error::Timeout)?;
        let mut attempt = 0u32;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let node = self
                .coordinator_node(COORDINATOR_GROUP, group_id, deadline)
                .await?;
            self.prepare_node_until(node, deadline).await?;
            let version = self.offset_version_on(node, OFFSET_COMMIT, 2, 9)?;
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return Err(Error::Timeout);
            }
            let mut encoded = BytesMut::new();
            encode_offset_commit_named(
                &mut encoded,
                version,
                group_id,
                -1,
                "",
                None,
                DEFAULT_RETENTION_TIME,
                &topics,
            )?;
            let body = {
                self.roundtrip_known_node(
                    node,
                    deadline,
                    OFFSET_COMMIT,
                    version,
                    |buf| {
                        buf.extend_from_slice(&encoded);
                        Ok(())
                    },
                    timeout,
                )
                .await
            };
            let body = match body {
                Ok(b) => b,
                Err(e) if e.is_retriable() => {
                    self.drop_node_conn(node).await;
                    self.group_coords.last = None;
                    self.wait_retry(&mut attempt, deadline).await?;
                    continue;
                }
                Err(e) => return Err(e),
            };
            let err = decode_offset_commit_response(&mut body.clone(), version)?;
            if error::coordinator_retriable(err) {
                self.group_coords.last = None;
                self.drop_node_conn(node).await;
                self.wait_retry(&mut attempt, deadline).await?;
                continue;
            }
            if err != 0 {
                return Err(Error::broker(err, "OffsetCommit"));
            }
            return Ok(());
        }
    }
}

fn offset_delete_named_topics(partitions: &[(String, i32)]) -> Vec<(&str, Vec<i32>)> {
    let mut groups: Vec<(&str, Vec<i32>)> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    for (topic, part) in partitions {
        let name = topic.as_str();
        if let Some(&slot) = slots.get(name) {
            if let Some((_, parts)) = groups.get_mut(slot) {
                parts.push(*part);
            }
        } else {
            let slot = groups.len();
            let _ = slots.insert(name, slot);
            groups.push((name, vec![*part]));
        }
    }
    groups
}

#[cfg(test)]
mod tests;
