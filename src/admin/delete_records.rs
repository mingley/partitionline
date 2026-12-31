//! Delete records below an offset.

use super::helpers::{
    collect_topic_pairs, group_by_name, open_result_slots, pending_indexes, unique_names,
};
use super::leaders::{group_pending_by_leader, topics_missing_leaders, LeaderFrame};
use super::Admin;
use crate::error::{Error, Result};
use crate::protocol::admin::{
    decode_delete_records_topics_response, encode_delete_records_topics_request,
    DeleteRecordsPartition, DeleteRecordsTopic,
};
use crate::protocol::api_keys::DELETE_RECORDS;
use bytes::{Bytes, BytesMut};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::time::{Duration, Instant};

/// Java `RecordsToDelete` for [`Admin::delete_records`].
///
/// Converts to the DeleteRecords Offset INT64: records strictly before
/// this offset are deleted; records at or after it are kept.
/// [`crate::protocol::admin::DeleteRecordsRequest::HIGH_WATERMARK`] is Java
/// `DeleteRecordsRequest.HIGH_WATERMARK` (truncate to the high watermark).
/// [`std::fmt::Display`] is Java `RecordsToDelete.toString`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordsToDelete {
    offset: i64,
}

impl RecordsToDelete {
    /// Java `RecordsToDelete.beforeOffset(long)`.
    #[must_use]
    pub const fn before_offset(offset: i64) -> Self {
        Self { offset }
    }

    /// DeleteRecords Offset INT64 (Java `RecordsToDelete.beforeOffset()`).
    #[must_use]
    pub const fn offset(self) -> i64 {
        self.offset
    }
}

impl fmt::Display for RecordsToDelete {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "(beforeOffset = {})", self.offset)
    }
}

impl From<RecordsToDelete> for i64 {
    fn from(records: RecordsToDelete) -> Self {
        records.offset
    }
}

/// Java `DeletedRecords` for [`Admin::delete_records`].
///
/// `low_watermark` is Java `lowWatermark()`. `error_code` is the
/// per-partition DeleteRecords ErrorCode (Java surfaces non-zero via
/// the future). [`Self::INVALID_LOW_WATERMARK`] is Java
/// `DeleteRecordsResponse.INVALID_LOW_WATERMARK`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeletedRecords {
    /// New log start offset after the delete.
    pub low_watermark: i64,
    /// Per-partition ErrorCode (`0` is success).
    pub error_code: i16,
}

impl DeletedRecords {
    /// Java `DeleteRecordsResponse.INVALID_LOW_WATERMARK`.
    pub const INVALID_LOW_WATERMARK: i64 = -1;

    /// Java `DeletedRecords(long)` (`error_code` 0).
    #[must_use]
    pub const fn new(low_watermark: i64) -> Self {
        Self {
            low_watermark,
            error_code: 0,
        }
    }

    /// Low watermark plus per-partition ErrorCode.
    #[must_use]
    pub const fn with_error_code(low_watermark: i64, error_code: i16) -> Self {
        Self {
            low_watermark,
            error_code,
        }
    }

    /// Java `DeletedRecords.lowWatermark`.
    #[must_use]
    pub const fn low_watermark(self) -> i64 {
        self.low_watermark
    }

    /// Per-partition DeleteRecords ErrorCode.
    #[must_use]
    pub const fn error_code(self) -> i16 {
        self.error_code
    }
}

impl From<(i64, i16)> for DeletedRecords {
    fn from((low_watermark, error_code): (i64, i16)) -> Self {
        Self {
            low_watermark,
            error_code,
        }
    }
}

impl From<DeletedRecords> for (i64, i16) {
    fn from(deleted: DeletedRecords) -> Self {
        (deleted.low_watermark, deleted.error_code)
    }
}

fn delete_records_topics(
    records: &[(crate::TopicPartition, i64)],
    idxs: &[usize],
) -> Vec<DeleteRecordsTopic> {
    let rows = idxs.iter().filter_map(|&i| records.get(i));
    group_by_name(rows.map(|(tp, offset)| {
        let partition = DeleteRecordsPartition {
            partition: tp.partition,
            offset: *offset,
        };
        (tp.topic.as_str(), partition)
    }))
    .into_iter()
    .map(|(topic, partitions)| DeleteRecordsTopic {
        topic: topic.into(),
        partitions,
    })
    .collect()
}

impl Admin {
    /// Delete records before `offset` (`DeleteRecords`).
    ///
    /// `offset` is [`RecordsToDelete`] or INT64 (Java
    /// `RecordsToDelete.beforeOffset(long)`).
    /// [`crate::protocol::admin::DeleteRecordsRequest::HIGH_WATERMARK`] truncates
    /// to the high watermark. Lands on the Metadata partition leader.
    /// `NOT_LEADER_OR_FOLLOWER` (6) and other retriable codes refresh Metadata and
    /// retry on the new leader. Returns [`DeletedRecords`] (`lowWatermark` plus
    /// per-partition ErrorCode). `timeout_ms` is DeleteRecords TimeoutMs. For
    /// several partitions, use [`Self::delete_records_for`].
    pub async fn delete_records(
        &mut self,
        partition: impl Into<crate::TopicPartition>,
        offset: impl Into<i64>,
        timeout_ms: i32,
    ) -> Result<DeletedRecords> {
        let timeout = self.cfg.request_timeout;
        self.delete_records_one(partition.into(), offset.into(), timeout_ms, timeout)
            .await
            .map(DeletedRecords::from)
    }

    /// [`Self::delete_records`] with its own timeout.
    ///
    /// `timeout` is the RPC deadline and DeleteRecords TimeoutMs.
    pub async fn delete_records_timeout(
        &mut self,
        partition: impl Into<crate::TopicPartition>,
        offset: impl Into<i64>,
        timeout: Duration,
    ) -> Result<DeletedRecords> {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.delete_records_one(partition.into(), offset.into(), timeout_ms, timeout)
            .await
            .map(DeletedRecords::from)
    }

    /// Delete records on several partitions (Java `deleteRecords(Map)`).
    ///
    /// Each item is a topic partition and an offset ([`RecordsToDelete`] or INT64).
    /// Partitions that share a leader are sent together. An empty list does
    /// nothing.
    ///
    /// Topic names are copied in slices of 8,192, so the timeout can still fire
    /// while a long list is prepared. Finished slices are kept.
    ///
    /// TimeoutMs and the RPC deadline are [`AdminConfig::request_timeout`](crate::admin::AdminConfig::request_timeout). Each
    /// result is [`DeletedRecords`].
    pub async fn delete_records_for<Tp, Off>(
        &mut self,
        records: impl IntoIterator<Item = (Tp, Off)>,
    ) -> Result<Vec<(crate::TopicPartition, DeletedRecords)>>
    where
        Tp: Into<crate::TopicPartition>,
        Off: Into<i64>,
    {
        let timeout = self.cfg.request_timeout;
        self.delete_records_for_timeout(records, timeout).await
    }

    /// [`Self::delete_records_for`] with its own timeout (Java `deleteRecords` plus
    /// `DeleteRecordsOptions.timeoutMs`).
    ///
    /// `timeout` is the RPC deadline and DeleteRecords TimeoutMs.
    pub async fn delete_records_for_timeout<Tp, Off>(
        &mut self,
        records: impl IntoIterator<Item = (Tp, Off)>,
        timeout: Duration,
    ) -> Result<Vec<(crate::TopicPartition, DeletedRecords)>>
    where
        Tp: Into<crate::TopicPartition>,
        Off: Into<i64>,
    {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        let raw = self
            .delete_records_for_with(records, timeout_ms, timeout)
            .await?;
        Ok(raw
            .into_iter()
            .map(|(tp, low, err)| (tp, DeletedRecords::with_error_code(low, err)))
            .collect())
    }

    async fn delete_records_one(
        &mut self,
        tp: crate::TopicPartition,
        offset: i64,
        timeout_ms: i32,
        timeout: Duration,
    ) -> Result<(i64, i16)> {
        let mut out = self
            .delete_records_for_with([(tp, offset)], timeout_ms, timeout)
            .await?;
        match out.pop() {
            Some((_, low, err)) => Ok((low, err)),
            None => Err(Error::protocol("missing DeleteRecords result")),
        }
    }

    async fn delete_records_for_with<Tp, Off>(
        &mut self,
        records: impl IntoIterator<Item = (Tp, Off)>,
        timeout_ms: i32,
        timeout: Duration,
    ) -> Result<Vec<(crate::TopicPartition, i64, i16)>>
    where
        Tp: Into<crate::TopicPartition>,
        Off: Into<i64>,
    {
        let records = collect_topic_pairs(records);
        if records.is_empty() {
            return Ok(Vec::new());
        }
        let version = self.delete_records_version.ok_or_else(|| {
            Error::Unsupported("broker does not support DeleteRecords v0-2".into())
        })?;
        let deadline = Instant::now() + timeout;
        let mut attempt = 0u32;
        let mut out: Vec<Option<(i64, i16)>> = open_result_slots(records.len());
        let mut pending = pending_indexes(records.len());
        loop {
            if pending.is_empty() {
                break;
            }
            let need = topics_missing_leaders(
                &self.cluster,
                pending.iter().filter_map(|&i| {
                    records
                        .get(i)
                        .map(|(tp, _)| (tp.topic.as_str(), tp.partition))
                }),
            );
            if !need.is_empty() {
                let known_nodes = self.known_leader_nodes(pending.iter().filter_map(|&i| {
                    records
                        .get(i)
                        .map(|(tp, _)| (tp.topic.as_str(), tp.partition))
                }));
                self.refresh_topics_while_dialing(&need, &known_nodes, deadline)
                    .await?;
            }
            let mut present = 0usize;
            let (nodes, mut by_node) = group_pending_by_leader(
                &self.cluster,
                pending.iter().filter_map(|&i| {
                    let (tp, _) = records.get(i)?;
                    present = present.saturating_add(1);
                    Some((i, tp.topic.as_str(), tp.partition))
                }),
            )?;
            if present != pending.len() {
                return Err(Error::protocol("missing DeleteRecords query"));
            }
            let mut still = Vec::new();
            if nodes.len() > 1 {
                let mut finished = self
                    .exchange_leaders(&nodes, deadline, |_admin, node, _conn, _timeout| {
                        let idxs = by_node.get(&node).map(Vec::as_slice).unwrap_or(&[]);
                        let topics = delete_records_topics(&records, idxs);
                        let mut payload = BytesMut::new();
                        encode_delete_records_topics_request(
                            &mut payload,
                            version,
                            &topics,
                            timeout_ms,
                        )?;
                        Ok(LeaderFrame::ready(
                            DELETE_RECORDS,
                            version,
                            payload.freeze(),
                        ))
                    })
                    .await;
                for node in &nodes {
                    let idxs = by_node.get(node).cloned().unwrap_or_default();
                    let Some((spoken, body)) = finished.remove(node) else {
                        self.discard_node_conn(*node).await;
                        still.extend(idxs);
                        continue;
                    };
                    match body {
                        Err(error) if error.is_retriable() => {
                            self.discard_node_conn(*node).await;
                            still.extend(idxs);
                        }
                        Err(error) => return Err(error),
                        Ok(body) => {
                            let (done, retry) = self
                                .apply_delete_records_body(*node, spoken, &records, &idxs, body)
                                .await?;
                            for (i, low, err) in done {
                                if let Some(slot) = out.get_mut(i) {
                                    *slot = Some((low, err));
                                }
                            }
                            still.extend(retry);
                        }
                    }
                }
            } else {
                for node in nodes {
                    let idxs = by_node.remove(&node).unwrap_or_default();
                    match self
                        .delete_records_on_node(
                            node, version, timeout_ms, &records, &idxs, deadline,
                        )
                        .await
                    {
                        Ok((done, retry)) => {
                            for (i, low, err) in done {
                                if let Some(slot) = out.get_mut(i) {
                                    *slot = Some((low, err));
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
            pending = still;
            if pending.is_empty() {
                break;
            }
            self.wait_retry(&mut attempt, deadline).await?;
            let known_nodes = self.known_leader_nodes(pending.iter().filter_map(|&i| {
                records
                    .get(i)
                    .map(|(tp, _)| (tp.topic.as_str(), tp.partition))
            }));
            let topics = unique_names(
                pending
                    .iter()
                    .filter_map(|&i| records.get(i).map(|(tp, _)| tp.topic.as_str())),
            );
            self.cluster.invalidate_topics(topics.iter().copied());
            if !topics.is_empty() {
                self.refresh_topics_while_dialing(&topics, &known_nodes, deadline)
                    .await?;
            }
        }
        out.into_iter()
            .zip(records)
            .map(|(got, (tp, _))| {
                got.map(|(low, err)| (tp, low, err))
                    .ok_or_else(|| Error::protocol("DeleteRecords missing result"))
            })
            .collect()
    }

    async fn delete_records_on_node(
        &mut self,
        node: i32,
        version: i16,
        timeout_ms: i32,
        records: &[(crate::TopicPartition, i64)],
        idxs: &[usize],
        deadline: Instant,
    ) -> Result<(Vec<(usize, i64, i16)>, Vec<usize>)> {
        let topics = delete_records_topics(records, idxs);
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let mut payload = BytesMut::new();
        encode_delete_records_topics_request(&mut payload, version, &topics, timeout_ms)?;
        let body = self
            .roundtrip_known_node(
                node,
                deadline,
                DELETE_RECORDS,
                version,
                |buf| {
                    buf.extend_from_slice(&payload);
                    Ok(())
                },
                timeout,
            )
            .await?;
        self.apply_delete_records_body(node, version, records, idxs, body)
            .await
    }

    async fn apply_delete_records_body(
        &mut self,
        node: i32,
        version: i16,
        records: &[(crate::TopicPartition, i64)],
        idxs: &[usize],
        body: Bytes,
    ) -> Result<(Vec<(usize, i64, i16)>, Vec<usize>)> {
        let (resp, ..) = decode_delete_records_topics_response(&mut body.clone(), version)?;
        let mut by_key = index_deleted_records(resp);
        let mut order = Vec::with_capacity(idxs.len());
        for &i in idxs {
            let (tp, _) = records
                .get(i)
                .ok_or_else(|| Error::protocol("missing DeleteRecords query"))?;
            order.push((i, tp.topic.as_str(), tp.partition));
        }
        let popped = pop_deleted_records(&mut by_key, &order);
        let mut done = Vec::new();
        let mut retry = Vec::new();
        for ((i, topic, partition), part) in order.into_iter().zip(popped) {
            let (low, err) = part.ok_or_else(|| {
                Error::protocol(format!("DeleteRecords missing {topic}-{partition}"))
            })?;
            if err == 0 {
                done.push((i, low, err));
            } else {
                let e = Error::broker(err, format!("{topic}-{partition}"));
                if e.is_retriable() {
                    self.discard_node_conn(node).await;
                    retry.push(i);
                } else {
                    done.push((i, low, err));
                }
            }
        }
        Ok((done, retry))
    }
}

type DeletedRecordIndex = HashMap<String, HashMap<i32, VecDeque<(i64, i16)>>>;

fn pop_deleted_records(
    indexed: &mut DeletedRecordIndex,
    order: &[(usize, &str, i32)],
) -> Vec<Option<(i64, i16)>> {
    let mut out = Vec::with_capacity(order.len());
    for (_, topic, partition) in order {
        out.push(
            indexed
                .get_mut(*topic)
                .and_then(|parts| parts.get_mut(partition))
                .and_then(VecDeque::pop_front),
        );
    }
    out
}

fn index_deleted_records(
    topics: Vec<crate::protocol::admin::DeletedRecordsTopic>,
) -> DeletedRecordIndex {
    let mut by_key: DeletedRecordIndex = HashMap::new();
    for topic in topics {
        let parts = by_key.entry(topic.topic).or_default();
        for partition in topic.partitions {
            parts
                .entry(partition.partition)
                .or_default()
                .push_back((partition.low_watermark, partition.error_code));
        }
    }
    by_key
}

#[cfg(test)]
mod tests;
