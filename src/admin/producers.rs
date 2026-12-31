//! Producer ID blocks and active producers.

use super::helpers::{
    collect_topic_partitions, group_by_name, open_result_slots, pending_indexes, unique_names,
};
use super::leaders::{group_pending_by_leader, topics_missing_leaders, LeaderFrame};
use super::Admin;
use crate::error::{self, Error, Result};
use crate::protocol::admin::{
    decode_allocate_producer_ids_response, decode_describe_producers_response,
    encode_allocate_producer_ids_request, encode_describe_producers_topics_request,
    DescribeProducersPartition, DescribeProducersTopic, DescribeProducersTopicRequest,
};
use crate::protocol::api_keys::{ALLOCATE_PRODUCER_IDS, DESCRIBE_PRODUCERS};
use bytes::{Bytes, BytesMut};
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// PID block from `Admin::allocate_producer_ids` (AllocateProducerIds api 67).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducerIdBlock {
    /// First producer id in the allocated block.
    pub producer_id_start: i64,
    /// Number of ids in the block.
    pub producer_id_len: i32,
}

impl ProducerIdBlock {
    /// First producer id in the allocated block.
    #[must_use]
    pub fn producer_id_start(&self) -> i64 {
        self.producer_id_start
    }

    /// Number of ids in the block.
    #[must_use]
    pub fn producer_id_len(&self) -> i32 {
        self.producer_id_len
    }
}

fn describe_producers_topics(
    partitions: &[crate::TopicPartition],
    idxs: &[usize],
) -> Vec<DescribeProducersTopicRequest> {
    let rows = idxs.iter().filter_map(|&i| partitions.get(i));
    group_by_name(rows.map(|tp| (tp.topic.as_str(), tp.partition)))
        .into_iter()
        .map(|(name, partition_indexes)| DescribeProducersTopicRequest {
            name: name.into(),
            partition_indexes,
        })
        .collect()
}

type DescribeProducersNodeOutcome = (Vec<(usize, DescribeProducersPartition)>, Vec<usize>);

impl Admin {
    /// Allocate a producer-id block (AllocateProducerIds api 67).
    ///
    /// Sent to the controller.
    pub async fn allocate_producer_ids(
        &mut self,
        broker_id: i32,
        broker_epoch: i64,
    ) -> Result<ProducerIdBlock> {
        let timeout = self.cfg.request_timeout;
        self.allocate_producer_ids_timeout(broker_id, broker_epoch, timeout)
            .await
    }

    /// [`Self::allocate_producer_ids`] with its own deadline.
    ///
    /// Java `Admin` has no `allocateProducerIds`; this overload is crate-first.
    pub async fn allocate_producer_ids_timeout(
        &mut self,
        broker_id: i32,
        broker_epoch: i64,
        timeout: Duration,
    ) -> Result<ProducerIdBlock> {
        let version = self.allocate_producer_ids_version.ok_or_else(|| {
            Error::Unsupported("broker does not support AllocateProducerIds".into())
        })?;
        let deadline = Instant::now() + timeout;
        let resp = self
            .call_controller(
                (ALLOCATE_PRODUCER_IDS, version),
                deadline,
                |buf| encode_allocate_producer_ids_request(buf, broker_id, broker_epoch),
                decode_allocate_producer_ids_response,
                |resp| resp.error_code == error::NOT_CONTROLLER,
            )
            .await?;
        if resp.error_code != 0 {
            return Err(Error::broker(resp.error_code, "AllocateProducerIds"));
        }
        Ok(ProducerIdBlock {
            producer_id_start: resp.producer_id_start,
            producer_id_len: resp.producer_id_len,
        })
    }

    /// Describe active producers on a partition (DescribeProducers api 61,
    /// KIP-360).
    ///
    /// Lands on the Metadata partition leader (same class as DeleteRecords /
    /// ListOffsets / OffsetForLeaderEpoch). `NOT_LEADER_OR_FOLLOWER` (6) and other
    /// `is_retriable` broker codes refresh Metadata and retry on the new leader.
    /// For several partitions in one RPC per leader (Java
    /// `describeProducers(Collection)`), use [`Self::describe_producers_for`].
    pub async fn describe_producers(
        &mut self,
        partition: impl Into<crate::TopicPartition>,
    ) -> Result<DescribeProducersPartition> {
        let timeout = self.cfg.request_timeout;
        self.describe_producers_timeout(partition, timeout).await
    }

    /// [`Self::describe_producers`] with its own deadline.
    pub async fn describe_producers_timeout(
        &mut self,
        partition: impl Into<crate::TopicPartition>,
        timeout: Duration,
    ) -> Result<DescribeProducersPartition> {
        let topics = self
            .describe_producers_for_timeout([partition.into()], timeout)
            .await?;
        topics
            .into_iter()
            .next()
            .and_then(|t| t.partitions.into_iter().next())
            .ok_or_else(|| Error::protocol("empty DescribeProducers response"))
    }

    /// [`Self::describe_producers`] for several partitions (Java
    /// `describeProducers(Collection)`; DescribeProducers Topics of N).
    ///
    /// Partitions that share a leader are sent together. An empty list does
    /// nothing. To pin every partition to one broker
    /// (`DescribeProducersOptions.brokerId`), use
    /// [`Self::describe_producers_for_on_broker`].
    ///
    /// Topic names are copied in slices of 8,192, so the deadline can still fire
    /// while a long list is prepared. Finished slices are kept.
    pub async fn describe_producers_for(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<crate::TopicPartition>>,
    ) -> Result<Vec<DescribeProducersTopic>> {
        let timeout = self.cfg.request_timeout;
        self.describe_producers_for_with(partitions, timeout, None)
            .await
    }

    /// [`Self::describe_producers_for`] with its own deadline (Java
    /// `describeProducers` plus `DescribeProducersOptions.timeoutMs`).
    pub async fn describe_producers_for_timeout(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<crate::TopicPartition>>,
        timeout: Duration,
    ) -> Result<Vec<DescribeProducersTopic>> {
        self.describe_producers_for_with(partitions, timeout, None)
            .await
    }

    /// [`Self::describe_producers_for`] pinned to one broker (Java
    /// `DescribeProducersOptions.brokerId`).
    ///
    /// Sends one DescribeProducers RPC to `broker_id` for every
    /// partition. `NOT_LEADER_OR_FOLLOWER` (6) is returned on that
    /// partition and is not retried on the Metadata leader.
    pub async fn describe_producers_for_on_broker(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<crate::TopicPartition>>,
        broker_id: i32,
    ) -> Result<Vec<DescribeProducersTopic>> {
        let timeout = self.cfg.request_timeout;
        self.describe_producers_for_with(partitions, timeout, Some(broker_id))
            .await
    }

    /// [`Self::describe_producers_for_on_broker`] with its own deadline.
    ///
    /// `NOT_LEADER_OR_FOLLOWER` is not retried onto another broker.
    pub async fn describe_producers_for_on_broker_timeout(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<crate::TopicPartition>>,
        broker_id: i32,
        timeout: Duration,
    ) -> Result<Vec<DescribeProducersTopic>> {
        self.describe_producers_for_with(partitions, timeout, Some(broker_id))
            .await
    }

    async fn describe_producers_for_with(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<crate::TopicPartition>>,
        timeout: Duration,
        broker_id: Option<i32>,
    ) -> Result<Vec<DescribeProducersTopic>> {
        let partitions = collect_topic_partitions(partitions);
        if partitions.is_empty() {
            return Ok(Vec::new());
        }
        let version = self.describe_producers_version.ok_or_else(|| {
            Error::Unsupported("broker does not support DescribeProducers".into())
        })?;
        let deadline = Instant::now() + timeout;
        let mut attempt = 0u32;
        let mut out: Vec<Option<DescribeProducersPartition>> = open_result_slots(partitions.len());
        let mut pending = pending_indexes(partitions.len());
        let pin_broker = broker_id.is_some();
        loop {
            if pending.is_empty() {
                break;
            }
            if !pin_broker {
                let need = topics_missing_leaders(
                    &self.cluster,
                    pending.iter().filter_map(|&i| {
                        partitions
                            .get(i)
                            .map(|tp| (tp.topic.as_str(), tp.partition))
                    }),
                );
                if !need.is_empty() {
                    let known_nodes = self.known_leader_nodes(pending.iter().filter_map(|&i| {
                        partitions
                            .get(i)
                            .map(|tp| (tp.topic.as_str(), tp.partition))
                    }));
                    self.refresh_topics_while_dialing(&need, &known_nodes, deadline)
                        .await?;
                }
            }
            let mut by_node: HashMap<i32, Vec<usize>> = HashMap::new();
            let mut nodes: Vec<i32> = Vec::new();
            if let Some(id) = broker_id {
                let _prev = by_node.insert(id, pending.clone());
                nodes.push(id);
            } else {
                let mut present = 0usize;
                (nodes, by_node) = group_pending_by_leader(
                    &self.cluster,
                    pending.iter().filter_map(|&i| {
                        let tp = partitions.get(i)?;
                        present = present.saturating_add(1);
                        Some((i, tp.topic.as_str(), tp.partition))
                    }),
                )?;
                if present != pending.len() {
                    return Err(Error::protocol("missing DescribeProducers query"));
                }
            }
            let mut still = Vec::new();
            if nodes.len() > 1 {
                let mut grouped = HashMap::new();
                for &node in &nodes {
                    let idxs = by_node.get(&node).map(Vec::as_slice).unwrap_or(&[]);
                    let topics = describe_producers_topics(&partitions, idxs);
                    let mut payload = BytesMut::new();
                    encode_describe_producers_topics_request(&mut payload, &topics)?;
                    let _ = grouped.insert(node, payload.freeze());
                }
                let mut finished = self
                    .exchange_leaders(&nodes, deadline, |_admin, node, _conn, _timeout| {
                        let payload = grouped.get(&node).cloned().unwrap_or_default();
                        Ok(LeaderFrame::ready(DESCRIBE_PRODUCERS, version, payload))
                    })
                    .await;
                for node in &nodes {
                    let idxs = by_node.get(node).cloned().unwrap_or_default();
                    let Some((_version, body)) = finished.remove(node) else {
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
                            let (done, retry) = self.apply_describe_producers_body(
                                &partitions,
                                &idxs,
                                body,
                                pin_broker,
                            )?;
                            for (i, part) in done {
                                if let Some(slot) = out.get_mut(i) {
                                    *slot = Some(part);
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
                        .describe_producers_on_node(
                            node,
                            version,
                            &partitions,
                            &idxs,
                            deadline,
                            pin_broker,
                        )
                        .await
                    {
                        Ok((done, retry)) => {
                            for (i, part) in done {
                                if let Some(slot) = out.get_mut(i) {
                                    *slot = Some(part);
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
            if pin_broker {
                continue;
            }
            let known_nodes = self.known_leader_nodes(pending.iter().filter_map(|&i| {
                partitions
                    .get(i)
                    .map(|tp| (tp.topic.as_str(), tp.partition))
            }));
            let topics = unique_names(
                pending
                    .iter()
                    .filter_map(|&i| partitions.get(i).map(|tp| tp.topic.as_str())),
            );
            self.cluster.invalidate_topics(topics.iter().copied());
            if !topics.is_empty() {
                self.refresh_topics_while_dialing(&topics, &known_nodes, deadline)
                    .await?;
            }
        }
        let mut grouped: Vec<DescribeProducersTopic> = Vec::new();
        for (tp, part) in partitions.into_iter().zip(out) {
            let part = part.ok_or_else(|| Error::protocol("DescribeProducers missing result"))?;
            match grouped.last_mut() {
                Some(topic) if topic.name == tp.topic => topic.partitions.push(part),
                _ => grouped.push(DescribeProducersTopic::new(tp.topic, vec![part])),
            }
        }
        Ok(grouped)
    }

    async fn describe_producers_on_node(
        &mut self,
        node: i32,
        version: i16,
        partitions: &[crate::TopicPartition],
        idxs: &[usize],
        deadline: Instant,
        pin_broker: bool,
    ) -> Result<DescribeProducersNodeOutcome> {
        let topics = describe_producers_topics(partitions, idxs);
        let mut payload = BytesMut::new();
        encode_describe_producers_topics_request(&mut payload, &topics)?;
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let body = self
            .roundtrip_known_node(
                node,
                deadline,
                DESCRIBE_PRODUCERS,
                version,
                |buf| {
                    buf.extend_from_slice(&payload);
                    Ok(())
                },
                timeout,
            )
            .await?;
        self.apply_describe_producers_body(partitions, idxs, body, pin_broker)
    }

    fn apply_describe_producers_body(
        &mut self,
        partitions: &[crate::TopicPartition],
        idxs: &[usize],
        body: Bytes,
        pin_broker: bool,
    ) -> Result<DescribeProducersNodeOutcome> {
        let resp = decode_describe_producers_response(&mut body.clone())?;
        let mut by_tp = index_described_producers(resp.topics);
        let mut order = Vec::with_capacity(idxs.len());
        for &i in idxs {
            let tp = partitions
                .get(i)
                .ok_or_else(|| Error::protocol("missing DescribeProducers query"))?;
            order.push((i, tp.topic.as_str(), tp.partition));
        }
        let popped = pop_described_producers(&mut by_tp, &order);
        let mut done = Vec::new();
        let mut retry = Vec::new();
        for ((i, topic, partition), part) in order.into_iter().zip(popped) {
            let part = part.ok_or_else(|| {
                Error::protocol(format!("DescribeProducers missing {topic}-{partition}"))
            })?;
            if part.error_code == 0 {
                done.push((i, part));
            } else {
                let e = Error::broker(part.error_code, format!("{topic}-{partition}"));
                if !pin_broker && e.is_retriable() {
                    retry.push(i);
                } else {
                    done.push((i, part));
                }
            }
        }
        Ok((done, retry))
    }
}

type DescribedProducerIndex = HashMap<String, HashMap<i32, DescribeProducersPartition>>;

fn pop_described_producers(
    indexed: &mut DescribedProducerIndex,
    order: &[(usize, &str, i32)],
) -> Vec<Option<DescribeProducersPartition>> {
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

fn index_described_producers(topics: Vec<DescribeProducersTopic>) -> DescribedProducerIndex {
    let mut by_tp: DescribedProducerIndex = HashMap::new();
    for topic in topics {
        let parts = by_tp.entry(topic.name).or_default();
        for part in topic.partitions {
            let _ = parts.insert(part.partition_index, part);
        }
    }
    by_tp
}

#[cfg(test)]
mod tests;
