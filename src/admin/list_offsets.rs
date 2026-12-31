//! Look up partition offsets by time or position.

use super::helpers::{
    collect_topic_pairs, open_result_slots, pending_indexes, topic_record_chunk, unique_names,
};
use super::leaders::{group_pending_by_leader, topics_missing_leaders, LeaderFrame};
use super::Admin;
use crate::cluster::Cluster;
use crate::error::{self, Error, Result};
use crate::protocol::api_keys::LIST_OFFSETS;
use crate::protocol::offsets::{
    decode_list_offsets_topics_response, encode_list_offsets_named_topics,
    ListOffsetsPartitionRequest, ListOffsetsResponsePartition,
};
use bytes::{Bytes, BytesMut};
use std::collections::HashMap;
use std::time::{Duration, Instant};

impl Admin {
    /// ListOffsets for these partitions (Java `Admin.listOffsets`).
    ///
    /// Isolation is read-uncommitted. See [`Self::list_offsets_with_isolation`] for
    /// `ListOffsetsOptions.isolationLevel`. Each timestamp is [`crate::OffsetSpec`]
    /// or an INT64.
    ///
    /// Topic names are copied in slices of 8,192, so the timeout can still fire
    /// while a long list is prepared. Finished slices are kept.
    ///
    /// The call waits up to [`AdminConfig::request_timeout`](crate::admin::AdminConfig::request_timeout).
    pub async fn list_offsets<Tp, Ts>(
        &mut self,
        queries: impl IntoIterator<Item = (Tp, Ts)>,
    ) -> Result<Vec<(crate::TopicPartition, crate::OffsetAndTimestamp)>>
    where
        Tp: Into<crate::TopicPartition>,
        Ts: Into<i64>,
    {
        let timeout = self.cfg.request_timeout;
        self.list_offsets_timeout(queries, timeout).await
    }

    /// [`Self::list_offsets`] with its own timeout (Java `listOffsets` plus
    /// `ListOffsetsOptions.timeoutMs`).
    ///
    /// `timeout` bounds metadata/connect/negotiation/RPC/retries; ListOffsets v10+
    /// `TimeoutMs` carries the remaining budget.
    pub async fn list_offsets_timeout<Tp, Ts>(
        &mut self,
        queries: impl IntoIterator<Item = (Tp, Ts)>,
        timeout: Duration,
    ) -> Result<Vec<(crate::TopicPartition, crate::OffsetAndTimestamp)>>
    where
        Tp: Into<crate::TopicPartition>,
        Ts: Into<i64>,
    {
        self.list_offsets_with_isolation_timeout(
            queries,
            crate::IsolationLevel::ReadUncommitted,
            timeout,
        )
        .await
    }

    /// ListOffsets with isolation (Java `listOffsets` +
    /// `ListOffsetsOptions.isolationLevel`).
    ///
    /// Each item is a [`crate::TopicPartition`] and a timestamp
    /// ([`crate::OffsetSpec`] or INT64): [`crate::OffsetSpec::earliest`] /
    /// [`crate::EARLIEST_TIMESTAMP`] (`-2`), [`crate::OffsetSpec::latest`] /
    /// [`crate::LATEST_TIMESTAMP`] (`-1`), [`crate::OffsetSpec::max_timestamp`] /
    /// [`crate::MAX_TIMESTAMP`] (`-3`), [`crate::OffsetSpec::earliest_local`] /
    /// [`crate::EARLIEST_LOCAL_TIMESTAMP`] (`-4`),
    /// [`crate::OffsetSpec::latest_tiered`] / [`crate::LATEST_TIERED_TIMESTAMP`]
    /// (`-5`), [`crate::OffsetSpec::earliest_pending_upload`] /
    /// [`crate::EARLIEST_PENDING_UPLOAD_TIMESTAMP`] (`-6`, requires v11), or
    /// milliseconds since the Unix epoch. Distinct partitions on a leader share a
    /// request. Kafka rejects a repeated topic-partition in one request, so later
    /// selectors for the same partition use subsequent requests within the original
    /// timeout. Results follow input order. Leaders run in parallel.
    /// `NOT_LEADER_OR_FOLLOWER` refreshes Metadata and retries.
    /// [`crate::OffsetAndTimestamp::leader_epoch`] is ListOffsets v4+. The leader
    /// socket reuses the ApiVersions learned when it connected; unsupported
    /// selector/isolation combinations return `Error::Unsupported`. Metadata,
    /// connect, negotiation and retries share the caller budget; v10+ `TimeoutMs`
    /// carries its remainder. Empty input is a no-op.
    pub async fn list_offsets_with_isolation<Tp, Ts>(
        &mut self,
        queries: impl IntoIterator<Item = (Tp, Ts)>,
        isolation: crate::IsolationLevel,
    ) -> Result<Vec<(crate::TopicPartition, crate::OffsetAndTimestamp)>>
    where
        Tp: Into<crate::TopicPartition>,
        Ts: Into<i64>,
    {
        let timeout = self.cfg.request_timeout;
        self.list_offsets_with_isolation_timeout(queries, isolation, timeout)
            .await
    }

    /// [`Self::list_offsets_with_isolation`] with its own timeout (Java
    /// `listOffsets` plus `ListOffsetsOptions.isolationLevel` and `timeoutMs`).
    ///
    /// `timeout` bounds metadata/connect/negotiation/RPC/retries; ListOffsets v10+
    /// `TimeoutMs` carries the remaining budget.
    pub async fn list_offsets_with_isolation_timeout<Tp, Ts>(
        &mut self,
        queries: impl IntoIterator<Item = (Tp, Ts)>,
        isolation: crate::IsolationLevel,
        timeout: Duration,
    ) -> Result<Vec<(crate::TopicPartition, crate::OffsetAndTimestamp)>>
    where
        Tp: Into<crate::TopicPartition>,
        Ts: Into<i64>,
    {
        let queries = collect_topic_pairs(queries);
        if queries.is_empty() {
            return Ok(Vec::new());
        }
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::protocol("ListOffsets deadline overflow"))?;
        let mut attempt = 0u32;
        let isolation = isolation.as_i8();
        let mut out: Vec<Option<crate::OffsetAndTimestamp>> = open_result_slots(queries.len());
        let (mut pending, mut following) = list_offset_schedule(&queries);
        let mut deferred = Vec::new();
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            if pending.is_empty() {
                break;
            }
            let need = topics_missing_leaders(
                &self.cluster,
                pending.iter().filter_map(|&i| {
                    queries
                        .get(i)
                        .map(|(tp, _)| (tp.topic.as_str(), tp.partition))
                }),
            );
            if !need.is_empty() {
                let known_nodes = self.known_leader_nodes(pending.iter().filter_map(|&i| {
                    queries
                        .get(i)
                        .map(|(tp, _)| (tp.topic.as_str(), tp.partition))
                }));
                self.refresh_topics_while_dialing(&need, &known_nodes, deadline)
                    .await?;
                if Instant::now() >= deadline {
                    return Err(Error::Timeout);
                }
            }
            let mut present = 0usize;
            let (nodes, mut by_node) = group_pending_by_leader(
                &self.cluster,
                pending.iter().filter_map(|&i| {
                    let (tp, _) = queries.get(i)?;
                    present = present.saturating_add(1);
                    Some((i, tp.topic.as_str(), tp.partition))
                }),
            )?;
            if present != pending.len() {
                return Err(Error::protocol("missing ListOffsets query"));
            }
            let mut still = Vec::new();
            if nodes.len() > 1 {
                self.list_offsets_nodes_parallel(
                    &nodes, &by_node, isolation, &queries, deadline, &mut out, &mut still,
                )
                .await?;
            } else {
                for node in nodes {
                    let idxs = by_node.remove(&node).unwrap_or_default();
                    match self
                        .list_offsets_on_node(node, isolation, &queries, &idxs, deadline)
                        .await
                    {
                        Ok((done, retry)) => {
                            for (i, ot) in done {
                                if let Some(slot) = out.get_mut(i) {
                                    *slot = Some(ot);
                                }
                            }
                            still.extend(retry);
                        }
                        Err(e) if e.is_retriable() => {
                            self.drop_node_conn(node).await;
                            still.extend(idxs);
                        }
                        Err(e) => return Err(e),
                    }
                }
            }
            // Collect each successor just once, even if its predecessor
            // requires a metadata refresh. A new round is not a retry.
            if !following.is_empty() {
                for chunk in pending.chunks(topic_record_chunk()) {
                    deferred.extend(chunk.iter().filter_map(|index| following.remove(index)));
                }
            }
            pending = still;
            if pending.is_empty() {
                if deferred.is_empty() {
                    break;
                }
                pending = std::mem::take(&mut deferred);
                attempt = 0;
                continue;
            }
            self.wait_retry(&mut attempt, deadline).await?;
            let known_nodes = self.known_leader_nodes(pending.iter().filter_map(|&i| {
                queries
                    .get(i)
                    .map(|(tp, _)| (tp.topic.as_str(), tp.partition))
            }));
            let topics = unique_names(
                pending
                    .iter()
                    .filter_map(|&i| queries.get(i).map(|(tp, _)| tp.topic.as_str())),
            );
            self.cluster.invalidate_topics(topics.iter().copied());
            if !topics.is_empty() {
                self.refresh_topics_while_dialing(&topics, &known_nodes, deadline)
                    .await?;
            }
        }
        out.into_iter()
            .zip(queries)
            .map(|(ot, (tp, _))| {
                ot.map(|ot| (tp, ot))
                    .ok_or_else(|| Error::protocol("ListOffsets missing result"))
            })
            .collect()
    }

    /// Dial and list offsets on every leader at once. One slow handshake
    /// does not hold the other leaders. Results are applied in leader order.
    #[expect(
        clippy::too_many_arguments,
        reason = "one shared deadline fans a prepared leader set into the caller's result slots"
    )]
    async fn list_offsets_nodes_parallel(
        &mut self,
        nodes: &[i32],
        by_node: &HashMap<i32, Vec<usize>>,
        isolation: i8,
        queries: &[(crate::TopicPartition, i64)],
        deadline: Instant,
        out: &mut [Option<crate::OffsetAndTimestamp>],
        still: &mut Vec<usize>,
    ) -> Result<()> {
        let mut finished = self.exchange_leaders(nodes, deadline, |admin, node, conn, timeout| {
            let idxs = by_node.get(&node).map(Vec::as_slice).unwrap_or(&[]);
            let mut minimum = 1;
            for &index in idxs {
                let Some((_, timestamp)) = queries.get(index) else {
                    continue;
                };
                minimum = minimum.max(crate::protocol::offsets::minimum_version_for_timestamp(
                    *timestamp, isolation,
                ));
            }
            let version = conn.negotiated(LIST_OFFSETS, minimum, 11).ok_or_else(|| {
                Error::Unsupported(format!(
                    "broker does not support requested ListOffsets selector/isolation (requires v{minimum}+)"
                ))
            })?;
            let topics = list_offset_topic_requests(queries, idxs, &admin.cluster);
            let timeout_ms = crate::consumer::duration_millis_i32(timeout);
            let mut payload = BytesMut::new();
                    encode_list_offsets_named_topics(
                        &mut payload,
                        version,
                        isolation,
                        &topics,
                        timeout_ms,
                    )?;
Ok(LeaderFrame::ready(LIST_OFFSETS, version, payload.freeze()))
        })
        .await;
        for &node in nodes {
            let idxs = by_node.get(&node).cloned().unwrap_or_default();
            let Some((version, body)) = finished.remove(&node) else {
                // A dial that finished without an RPC is still a clean socket.
                still.extend(idxs);
                continue;
            };
            match body {
                Err(error) if error.is_retriable() => {
                    self.discard_node_conn(node).await;
                    still.extend(idxs);
                }
                Err(error) => return Err(error),
                Ok(body) => {
                    let (done, retry) = self
                        .apply_list_offsets_body(node, version, queries, &idxs, body)
                        .await?;
                    for (i, offset) in done {
                        if let Some(slot) = out.get_mut(i) {
                            *slot = Some(offset);
                        }
                    }
                    still.extend(retry);
                }
            }
        }
        Ok(())
    }

    async fn list_offsets_on_node(
        &mut self,
        node: i32,
        isolation: i8,
        queries: &[(crate::TopicPartition, i64)],
        idxs: &[usize],
        deadline: Instant,
    ) -> Result<(Vec<(usize, crate::OffsetAndTimestamp)>, Vec<usize>)> {
        let topics = list_offset_topic_requests(queries, idxs, &self.cluster);
        let mut minimum = 1;
        for &index in idxs {
            let (_, timestamp) = queries
                .get(index)
                .ok_or_else(|| Error::protocol("missing ListOffsets query"))?;
            minimum = minimum.max(crate::protocol::offsets::minimum_version_for_timestamp(
                *timestamp, isolation,
            ));
        }
        self.prepare_node_until(node, deadline).await?;
        let version = self
            .negotiated_on(node, LIST_OFFSETS, minimum, 11)
            .ok_or_else(|| {
                Error::Unsupported(format!(
                    "broker does not support requested ListOffsets selector/isolation (requires v{minimum}+)"
                ))
            })?;
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let mut encoded = BytesMut::new();
        encode_list_offsets_named_topics(
            &mut encoded,
            version,
            isolation,
            &topics,
            crate::consumer::duration_millis_i32(timeout),
        )?;
        let body = self
            .roundtrip_known_node(
                node,
                deadline,
                LIST_OFFSETS,
                version,
                |buf| {
                    buf.extend_from_slice(&encoded);
                    Ok(())
                },
                timeout,
            )
            .await?;
        self.apply_list_offsets_body(node, version, queries, idxs, body)
            .await
    }

    async fn apply_list_offsets_body(
        &mut self,
        node: i32,
        version: i16,
        queries: &[(crate::TopicPartition, i64)],
        idxs: &[usize],
        body: Bytes,
    ) -> Result<(Vec<(usize, crate::OffsetAndTimestamp)>, Vec<usize>)> {
        let mut cursor = body.as_ref();
        let (resp, ..) = decode_list_offsets_topics_response(&mut cursor, version)?;
        if !cursor.is_empty() {
            return Err(Error::protocol("trailing ListOffsets response bytes"));
        }
        let mut by_key = index_listed_offsets(resp);
        let mut order = Vec::with_capacity(idxs.len());
        for &i in idxs {
            let (tp, _) = queries
                .get(i)
                .ok_or_else(|| Error::protocol("missing ListOffsets query"))?;
            order.push((i, tp.topic.as_str(), tp.partition));
        }
        let popped = pop_listed_offsets(&mut by_key, &order);
        let mut done = Vec::new();
        let mut retry = Vec::new();
        for ((i, topic, partition), part) in order.into_iter().zip(popped) {
            let part = match part {
                Some(ListedOffset::Unique(part)) => part,
                Some(ListedOffset::Duplicate) => {
                    return Err(Error::protocol("duplicate ListOffsets result"))
                }
                None => {
                    return Err(Error::protocol(format!(
                        "ListOffsets missing {topic}-{partition}"
                    )))
                }
            };
            if part.error_code == 0 {
                done.push((
                    i,
                    crate::OffsetAndTimestamp::new(part.offset, part.timestamp)
                        .with_leader_epoch(part.leader_epoch),
                ));
            } else {
                let e = Error::broker(part.error_code, format!("{topic}-{partition}"));
                if matches!(
                    part.error_code,
                    error::FENCED_LEADER_EPOCH | error::UNKNOWN_LEADER_EPOCH
                ) || e.is_retriable()
                {
                    self.discard_node_conn(node).await;
                    retry.push(i);
                } else {
                    return Err(e);
                }
            }
        }
        Ok((done, retry))
    }
}

// Each wire request has at most one selector per key. A second row is
// ambiguous even across topic blocks. Keep that fact until the caller
// matches this key, without allocating a queue per successful partition.
pub(crate) enum ListedOffset {
    Unique(ListOffsetsResponsePartition),
    Duplicate,
}

type ListedOffsets = HashMap<String, HashMap<i32, ListedOffset>>;

fn pop_listed_offsets(
    indexed: &mut ListedOffsets,
    order: &[(usize, &str, i32)],
) -> Vec<Option<ListedOffset>> {
    let mut out = Vec::with_capacity(order.len());
    for (_, topic, partition) in order {
        out.push(
            indexed
                .get_mut(*topic)
                .and_then(|parts| parts.remove(partition)),
        );
    }
    out
}

pub(crate) fn index_listed_offsets(
    topics: Vec<crate::protocol::offsets::ListOffsetsTopicResponse>,
) -> ListedOffsets {
    let mut by_key = ListedOffsets::new();
    for topic in topics {
        // Count even empty blocks towards the cooperative work budget.
        if topic.partitions.is_empty() {
            continue;
        }
        let parts = by_key
            .entry(topic.name)
            .or_insert_with(|| HashMap::with_capacity(topic.partitions.len().min(8 * 1024)));
        for partition in topic.partitions {
            let _ = parts
                .entry(partition.partition_index)
                .and_modify(|value| *value = ListedOffset::Duplicate)
                .or_insert(ListedOffset::Unique(partition));
        }
    }
    by_key
}

/// Start with one query per partition. Link each repeated partition to
/// its next input slot so a long series of selectors needs one linear walk.
fn list_offset_schedule(
    queries: &[(crate::TopicPartition, i64)],
) -> (Vec<usize>, HashMap<usize, usize>) {
    if queries.len() <= 1 {
        return (pending_indexes(queries.len()), HashMap::new());
    }
    let mut first = Vec::with_capacity(queries.len());
    let mut last = HashMap::with_capacity(queries.len());
    let mut following = HashMap::new();
    for (i, (tp, _)) in queries.iter().enumerate() {
        if let Some(previous) = last.insert(tp, i) {
            let _ = following.insert(previous, i);
        } else {
            first.push(i);
        }
    }
    (first, following)
}

fn list_offset_topic_requests<'a>(
    queries: &'a [(crate::TopicPartition, i64)],
    idxs: &[usize],
    cluster: &Cluster,
) -> Vec<(&'a str, Vec<ListOffsetsPartitionRequest>)> {
    let mut groups: Vec<(&str, Vec<ListOffsetsPartitionRequest>)> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    let mut epochs = crate::cluster::EpochList::new();
    for &i in idxs {
        let Some((tp, ts)) = queries.get(i) else {
            continue;
        };
        let part = ListOffsetsPartitionRequest {
            partition: tp.partition,
            current_leader_epoch: epochs.epoch(cluster, &tp.topic, tp.partition),
            timestamp: *ts,
        };
        let topic = tp.topic.as_str();
        if let Some(&slot) = slots.get(topic) {
            if let Some((_, parts)) = groups.get_mut(slot) {
                parts.push(part);
            } else {
                let slot = groups.len();
                let _ = slots.insert(topic, slot);
                groups.push((topic, vec![part]));
            }
        } else {
            let slot = groups.len();
            let _ = slots.insert(topic, slot);
            groups.push((topic, vec![part]));
        }
    }
    groups
}

#[cfg(test)]
mod tests;
