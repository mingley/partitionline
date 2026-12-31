//! Leader elections.

use super::helpers::group_by_name;
use super::Admin;
use crate::error::{Error, Result};
use crate::protocol::admin::{
    encode_elect_leaders_request, ElectLeadersPartitionResult, ElectLeadersRequest,
    ElectLeadersResponse, ElectLeadersResult, ElectLeadersTopic,
};
use crate::{error, TopicPartition};
use bytes::BytesMut;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

/// Leader-election policy (Apache `ElectionType`, KIP-460).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ElectionType {
    /// Elect the preferred replica; supported by ElectLeaders v0 and later.
    #[default]
    Preferred,
    /// Elect a live replica even when it is outside the ISR. This can lose data.
    /// Requires ElectLeaders v1 or later.
    Unclean,
}

impl ElectionType {
    fn wire(self) -> i8 {
        match self {
            Self::Preferred => crate::protocol::admin::ELECTION_PREFERRED,
            Self::Unclean => crate::protocol::admin::ELECTION_UNCLEAN,
        }
    }
}

/// Selection, policy and total deadline for [`Admin::elect_leaders`].
#[derive(Debug, Clone, Default)]
pub struct ElectLeadersOptions {
    /// Preferred or unclean election. Defaults to preferred.
    pub election_type: ElectionType,
    /// `None` selects all partitions; `Some(vec![])` selects no partitions.
    pub partitions: Option<Vec<TopicPartition>>,
    /// Total operation deadline, including discovery, connects and retries.
    /// `None` uses [`AdminConfig::request_timeout`](crate::admin::AdminConfig::request_timeout).
    pub timeout: Option<Duration>,
}

impl Admin {
    /// Elect leaders with typed policy and partition selection (KIP-460).
    ///
    /// Routes to the Metadata controller and negotiates v0–v2 on that node,
    /// including after a controller change. v0 supports preferred elections
    /// only; an unclean request never silently downgrades to preferred.
    /// Successful and terminal partition results survive retries of other
    /// partitions. Only NOT_CONTROLLER and retriable transport failures retry.
    ///
    /// The response retains individual broker codes/messages. A top-level
    /// error on a known selection becomes each outstanding partition's error;
    /// when selecting all partitions and the broker cannot enumerate them,
    /// that error is returned as [`Error::Broker`]. A deadline failure can be
    /// ambiguous: an election may have happened before the response was lost.
    /// Unclean election can lose data; use it only with explicit operator intent.
    pub async fn elect_leaders(
        &mut self,
        options: ElectLeadersOptions,
    ) -> Result<ElectLeadersResponse> {
        if let Some(partitions) = &options.partitions {
            if partitions.iter().any(|tp| tp.partition < 0) {
                return Err(Error::protocol("election partition must be nonnegative"));
            }
        }
        let timeout = options.timeout.unwrap_or(self.cfg.request_timeout);
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::protocol("election timeout exceeds clock range"))?;
        self.elect_leaders_until(options, deadline).await
    }

    async fn elect_leaders_until(
        &mut self,
        options: ElectLeadersOptions,
        deadline: Instant,
    ) -> Result<ElectLeadersResponse> {
        let mut selection = ElectionSelection::default();
        let (mut order, mut pending) = if let Some(partitions) = options.partitions {
            let order = record_election_partitions(&mut selection, partitions);
            (order.clone(), Some(order))
        } else {
            (Vec::new(), None)
        };
        let mut finished: HashMap<String, HashMap<i32, ElectLeadersPartitionResult>> =
            HashMap::new();
        let mut throttle_time_ms = 0;
        let mut attempt = 0;
        loop {
            if self.cluster.controller().is_err() {
                self.refresh_broker_directory(deadline).await?;
            }
            let node = self.cluster.controller()?;
            self.prepare_node_until(node, deadline).await?;
            // The controller socket's own handshake selects the schema.
            // The bootstrap handshake is that socket when the controller is the bootstrap broker.
            let version = self
                .negotiated_on(node, crate::protocol::api_keys::ELECT_LEADERS, 0, 2)
                .ok_or_else(|| {
                    Error::Unsupported("controller does not support ElectLeaders v0-2".into())
                })?;
            if version == 0 && options.election_type == ElectionType::Unclean {
                return Err(Error::Unsupported(
                    "unclean election requires ElectLeaders v1+".into(),
                ));
            }
            let topics = pending
                .as_ref()
                .map(|partitions| election_request_topics(&selection.names, partitions));
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error::Timeout);
            }
            let election_type = options.election_type.wire();
            let timeout_ms = crate::consumer::duration_millis_i32(remaining);
            let mut payload = BytesMut::new();
            encode_elect_leaders_request(
                &mut payload,
                version,
                &ElectLeadersRequest {
                    election_type,
                    topics,
                    timeout_ms,
                },
            )?;
            let body = self
                .roundtrip_known_node(
                    node,
                    deadline,
                    crate::protocol::api_keys::ELECT_LEADERS,
                    version,
                    |buf| {
                        buf.extend_from_slice(&payload);
                        Ok(())
                    },
                    remaining,
                )
                .await;
            let body = match body {
                Ok(body) => body,
                Err(err) if err.is_retriable() || matches!(err, Error::Closed) => {
                    self.drop_node_conn(node).await;
                    self.forget_controller();
                    self.wait_retry(&mut attempt, deadline).await?;
                    continue;
                }
                Err(err) => return Err(err),
            };
            let mut response =
                crate::protocol::admin::decode_elect_leaders_response(&mut body.clone(), version)?;
            throttle_time_ms = throttle_time_ms.max(response.throttle_time_ms);
            if response.error_code == error::NOT_CONTROLLER {
                self.drop_node_conn(node).await;
                self.forget_controller();
                self.wait_retry(&mut attempt, deadline).await?;
                continue;
            }
            if response.error_code != 0 {
                let Some(partitions) = &pending else {
                    return Err(Error::broker(response.error_code, "ElectLeaders"));
                };
                // Keep earlier results when a retry receives a terminal global error.
                let mut results: Vec<ElectLeadersResult> = Vec::new();
                let mut slots: Vec<Option<usize>> = Vec::new();
                for &(index, partition) in partitions {
                    let part = ElectLeadersPartitionResult {
                        partition_id: partition,
                        error_code: response.error_code,
                        error_message: None,
                    };
                    if let Some(Some(slot)) = slots.get(index).copied() {
                        if let Some(topic) = results.get_mut(slot) {
                            topic.partitions.push(part);
                            continue;
                        }
                    }
                    let Some(name) = selection.names.get(index) else {
                        return Err(Error::protocol("missing ElectLeaders topic"));
                    };
                    let slot = results.len();
                    if slots.len() <= index {
                        slots.resize_with(index.saturating_add(1), || None);
                    }
                    if let Some(entry) = slots.get_mut(index) {
                        *entry = Some(slot);
                    }
                    results.push(ElectLeadersResult {
                        topic: name.clone(),
                        partitions: vec![part],
                    });
                }
                response.results = results;
            }
            let mut returned: Vec<HashSet<i32>> = Vec::new();
            let mut retry = Vec::new();
            for topic in response.results {
                let mut added = Vec::new();
                for partition in topic.partitions {
                    let index = selection.name_index(&topic.topic);
                    let duplicate = !mark_returned(&mut returned, index, partition.partition_id);
                    let unexpected =
                        pending.is_some() && !selection.contains(index, partition.partition_id);
                    if duplicate || unexpected {
                        return Err(Error::protocol(
                            "unexpected or duplicate ElectLeaders partition result",
                        ));
                    }
                    if !selection.contains(index, partition.partition_id) {
                        if let Some(parts) = selection.parts.get_mut(index) {
                            let _ = parts.insert(partition.partition_id);
                        }
                        order.push((index, partition.partition_id));
                    }
                    if partition.error_code == error::NOT_CONTROLLER {
                        retry.push((index, partition.partition_id));
                    } else {
                        added.push(partition);
                    }
                }
                if added.is_empty() {
                    continue;
                }
                if let Some(parts) = finished.get_mut(topic.topic.as_str()) {
                    for partition in added {
                        let _ = parts.insert(partition.partition_id, partition);
                    }
                } else {
                    let mut parts = HashMap::new();
                    for partition in added {
                        let _ = parts.insert(partition.partition_id, partition);
                    }
                    let _ = finished.insert(topic.topic, parts);
                }
            }
            if pending.as_ref().is_some_and(|ps| {
                ps.iter().any(|&(index, partition)| {
                    returned
                        .get(index)
                        .is_none_or(|parts| !parts.contains(&partition))
                })
            }) {
                return Err(Error::protocol("missing ElectLeaders partition result"));
            }
            if !retry.is_empty() {
                pending = Some(retry);
                self.discard_node_conn(node).await;
                self.forget_controller();
                self.wait_retry(&mut attempt, deadline).await?;
                continue;
            }
            let grouped = {
                let mut grouped: Vec<(usize, Vec<ElectLeadersPartitionResult>)> = Vec::new();
                let mut slots: Vec<Option<usize>> = Vec::new();
                for &(name_index, partition_id) in &order {
                    let name = selection
                        .names
                        .get(name_index)
                        .map(String::as_str)
                        .ok_or_else(|| Error::protocol("missing final ElectLeaders result"))?;
                    let partition = finished
                        .get_mut(name)
                        .and_then(|parts| parts.remove(&partition_id))
                        .ok_or_else(|| Error::protocol("missing final ElectLeaders result"))?;
                    if let Some(Some(slot)) = slots.get(name_index).copied() {
                        if let Some((_, parts)) = grouped.get_mut(slot) {
                            parts.push(partition);
                            continue;
                        }
                    }
                    let slot = grouped.len();
                    if slots.len() <= name_index {
                        slots.resize_with(name_index.saturating_add(1), || None);
                    }
                    if let Some(entry) = slots.get_mut(name_index) {
                        *entry = Some(slot);
                    }
                    grouped.push((name_index, vec![partition]));
                }
                grouped
            };
            let mut results = Vec::with_capacity(grouped.len());
            for (index, partitions) in grouped {
                let topic = selection
                    .names
                    .get_mut(index)
                    .map(std::mem::take)
                    .ok_or_else(|| Error::protocol("missing final ElectLeaders result"))?;
                results.push(ElectLeadersResult { topic, partitions });
            }
            return Ok(ElectLeadersResponse::new(throttle_time_ms, 0, results));
        }
    }
}

fn record_election_partitions(
    selection: &mut ElectionSelection,
    partitions: Vec<TopicPartition>,
) -> Vec<(usize, i32)> {
    partitions
        .into_iter()
        .filter_map(|tp| {
            let index = selection.adopt(tp.topic, tp.partition)?;
            Some((index, tp.partition))
        })
        .collect()
}

/// Topic names for one election, stored once. Partitions remember the name's index.
#[derive(Default)]
struct ElectionSelection {
    names: Vec<String>,
    parts: Vec<HashSet<i32>>,
    slots: HashMap<String, usize>,
}

impl ElectionSelection {
    /// Keep `topic` when it is new. A repeated partition returns `None`.
    fn adopt(&mut self, topic: String, partition: i32) -> Option<usize> {
        let index = if let Some(&index) = self.slots.get(&topic) {
            index
        } else {
            let index = self.names.len();
            let _ = self.slots.insert(topic.clone(), index);
            self.names.push(topic);
            self.parts.push(HashSet::new());
            index
        };
        let parts = self.parts.get_mut(index)?;
        if !parts.insert(partition) {
            return None;
        }
        Some(index)
    }

    fn name_index(&mut self, topic: &str) -> usize {
        if let Some(&index) = self.slots.get(topic) {
            return index;
        }
        let index = self.names.len();
        let _ = self.slots.insert(topic.to_owned(), index);
        self.names.push(topic.to_owned());
        self.parts.push(HashSet::new());
        index
    }

    fn contains(&self, index: usize, partition: i32) -> bool {
        self.parts
            .get(index)
            .is_some_and(|parts| parts.contains(&partition))
    }
}

fn mark_returned(returned: &mut Vec<HashSet<i32>>, index: usize, partition: i32) -> bool {
    if returned.len() <= index {
        returned.resize_with(index.saturating_add(1), HashSet::new);
    }
    returned
        .get_mut(index)
        .is_some_and(|parts| parts.insert(partition))
}

fn election_request_topics(names: &[String], pending: &[(usize, i32)]) -> Vec<ElectLeadersTopic> {
    let rows = pending
        .iter()
        .filter_map(|&(index, partition)| Some((names.get(index)?.as_str(), partition)));
    group_by_name(rows)
        .into_iter()
        .map(|(topic, partitions)| ElectLeadersTopic {
            topic: topic.into(),
            partitions,
        })
        .collect()
}

#[cfg(test)]
mod tests;
