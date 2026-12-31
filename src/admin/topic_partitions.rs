//! Page through DescribeTopicPartitions.

use super::topics::TopicDescription;
use super::Admin;
use crate::error::{Error, Result};
use crate::protocol::admin::{
    decode_describe_topic_partitions_response, encode_describe_topic_partitions_names,
    DescribeTopicPartitionsResponse, DescribedTopicPartitions, TopicPartitionCursor,
    AUTHORIZED_OPERATIONS_OMITTED,
};
use crate::protocol::api_keys::DESCRIBE_TOPIC_PARTITIONS;
use bytes::BytesMut;
use std::collections::HashSet;
use std::hash::BuildHasher;
use std::time::Duration;

fn dtp_remaining(deadline: tokio::time::Instant) -> Result<Duration> {
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        Err(Error::Timeout)
    } else {
        Ok(remaining)
    }
}

impl Admin {
    /// Describe topic partitions (DescribeTopicPartitions api 75, KIP-966).
    ///
    /// Any broker can answer. Java `describeTopics` is
    /// [`Self::describe_topics_timeout`].
    pub async fn describe_topic_partitions(
        &mut self,
        topics: &[&str],
        response_partition_limit: i32,
        cursor: Option<&TopicPartitionCursor>,
    ) -> Result<DescribeTopicPartitionsResponse> {
        let timeout = self.cfg.request_timeout;
        self.describe_topic_partitions_timeout(topics, response_partition_limit, cursor, timeout)
            .await
    }

    /// [`Self::describe_topic_partitions`] with its own deadline.
    ///
    /// Java `Admin.describeTopics` uses [`Self::describe_topics_timeout`]. This
    /// overload returns one raw DescribeTopicPartitions (api 75) page, including
    /// its next cursor.
    pub async fn describe_topic_partitions_timeout(
        &mut self,
        topics: &[&str],
        response_partition_limit: i32,
        cursor: Option<&TopicPartitionCursor>,
        timeout: Duration,
    ) -> Result<DescribeTopicPartitionsResponse> {
        self.describe_topic_partitions_once(topics, response_partition_limit, cursor, timeout)
            .await
    }

    async fn describe_topic_partitions_once<T: AsRef<str> + Sync>(
        &mut self,
        names: &[T],
        response_partition_limit: i32,
        cursor: Option<&TopicPartitionCursor>,
        timeout: Duration,
    ) -> Result<DescribeTopicPartitionsResponse> {
        let version = self.describe_topic_partitions_version.ok_or_else(|| {
            Error::Unsupported("broker does not support DescribeTopicPartitions".into())
        })?;
        let deadline = tokio::time::Instant::now()
            .checked_add(timeout)
            .ok_or(Error::Timeout)?;
        tokio::time::timeout_at(
            deadline,
            self.describe_topic_partitions_until(
                names,
                response_partition_limit,
                cursor,
                version,
                deadline,
            ),
        )
        .await
        .map_err(|_| Error::Timeout)?
    }

    async fn describe_topic_partitions_until<T: AsRef<str> + Sync>(
        &mut self,
        names: &[T],
        response_partition_limit: i32,
        cursor: Option<&TopicPartitionCursor>,
        version: i16,
        deadline: tokio::time::Instant,
    ) -> Result<DescribeTopicPartitionsResponse> {
        let _remaining = dtp_remaining(deadline)?;
        let mut encoded = BytesMut::new();
        encode_describe_topic_partitions_names(
            &mut encoded,
            names,
            response_partition_limit,
            cursor,
        )?;
        let body = self
            .roundtrip_bootstrap(
                DESCRIBE_TOPIC_PARTITIONS,
                version,
                |buf| {
                    buf.extend_from_slice(&encoded);
                    Ok(())
                },
                dtp_remaining(deadline)?,
            )
            .await?;
        let response = decode_describe_topic_partitions_response(&mut body.clone())?;
        let _remaining = dtp_remaining(deadline)?;
        Ok(response)
    }

    pub(super) async fn describe_topics_dtp<T: AsRef<str> + Sync>(
        &mut self,
        names: &[T],
        include_authorized_operations: bool,
        response_partition_limit: i32,
        timeout: Duration,
    ) -> Result<Vec<TopicDescription>> {
        let version = self.describe_topic_partitions_version.ok_or_else(|| {
            Error::Unsupported("broker does not support DescribeTopicPartitions".into())
        })?;
        let deadline = tokio::time::Instant::now()
            .checked_add(timeout)
            .ok_or(Error::Timeout)?;
        tokio::time::timeout_at(deadline, async {
            let _remaining = dtp_remaining(deadline)?;
            let mut requested_names = RequestedDtpNames::new(names);
            let mut cursor: Option<TopicPartitionCursor> = None;
            let mut cursor_history = DtpCursorHistory::new();
            let mut out: Vec<TopicDescription> = Vec::new();
            let mut described = DescribedTopicIndex::new();
            loop {
                let resp = self
                    .describe_topic_partitions_until(
                        names,
                        response_partition_limit,
                        cursor.as_ref(),
                        version,
                        deadline,
                    )
                    .await?;
                if resp.next_cursor.is_some() && resp.next_cursor.as_ref() == cursor.as_ref() {
                    return Err(Error::protocol("repeated DescribeTopicPartitions cursor"));
                }
                if resp
                    .next_cursor
                    .as_ref()
                    .is_some_and(|next| cursor_history.contains(next))
                {
                    let _remaining = dtp_remaining(deadline)?;
                    return Err(Error::protocol("repeated DescribeTopicPartitions cursor"));
                }
                let mut page = Vec::with_capacity(resp.topics.len());
                if let Some(unrequested) = convert_described_topic_page(
                    &resp.topics,
                    &mut requested_names,
                    include_authorized_operations,
                    &mut page,
                    deadline,
                )
                .await?
                {
                    if remaining_dtp_has_unnamed(resp.topics.iter().skip(unrequested + 1)) {
                        return Err(reject_unnamed_described_topic(deadline));
                    }
                    return Err(reject_unrequested_described_topic(
                        deadline,
                        "DescribeTopicPartitions returned an unrequested topic",
                    ));
                }
                let next_name = if let Some(next) = resp.next_cursor.as_ref() {
                    let Some(name) = requested_names.canonical(next.topic_name.as_str()) else {
                        return Err(reject_unrequested_described_topic(
                            deadline,
                            "DescribeTopicPartitions returned an unrequested cursor topic",
                        ));
                    };
                    Some(name)
                } else {
                    None
                };
                if let Err(error) = extend_described_topics(&mut out, &mut described, page) {
                    let _remaining = dtp_remaining(deadline)?;
                    return Err(error);
                }
                if let (Some(next), Some(name)) = (resp.next_cursor.as_ref(), next_name) {
                    cursor_history.remember(name, next.partition_index);
                }
                match resp.next_cursor {
                    Some(next) => cursor = Some(next),
                    None => {
                        let _remaining = dtp_remaining(deadline)?;
                        return Ok(out);
                    }
                }
            }
        })
        .await
        .map_err(|_| Error::Timeout)?
    }
}

/// Java DescribeTopicPartitions default ResponsePartitionLimit.
pub(super) const DESCRIBE_TOPIC_PARTITIONS_LIMIT: i32 = 2000;

async fn convert_described_topic_page<T: AsRef<str> + Sync>(
    topics: &[DescribedTopicPartitions],
    requested_names: &mut RequestedDtpNames<'_, T>,
    include_authorized_operations: bool,
    page: &mut Vec<TopicDescription>,
    deadline: tokio::time::Instant,
) -> Result<Option<usize>> {
    for (index, topic) in topics.iter().enumerate() {
        let Some(name) = topic.name.as_deref() else {
            return Err(reject_unnamed_described_topic(deadline));
        };
        if !requested_names.contains(name).await {
            return Ok(Some(index));
        }
        page.push(topic_description_from_dtp(
            topic,
            include_authorized_operations,
        ));
    }
    Ok(None)
}

fn topic_description_from_dtp(
    t: &DescribedTopicPartitions,
    include_authorized_operations: bool,
) -> TopicDescription {
    let name = t.name.clone().unwrap_or_default();
    let mut partitions = Vec::new();
    if t.error_code == 0 {
        partitions.reserve(t.partitions.len());
        for partition in &t.partitions {
            partitions.push(crate::PartitionInfo {
                topic: name.clone(),
                partition: partition.partition_index,
                leader: partition.leader_id,
                leader_epoch: partition.leader_epoch,
                replicas: partition.replica_nodes.clone(),
                isr: partition.isr_nodes.clone(),
                offline_replicas: partition.offline_replicas.clone(),
            });
        }
    }
    TopicDescription {
        name,
        topic_id: t.topic_id,
        is_internal: t.is_internal,
        error_code: t.error_code,
        partitions,
        authorized_operations: if include_authorized_operations {
            t.topic_authorized_operations
        } else {
            AUTHORIZED_OPERATIONS_OMITTED
        },
    }
}

pub(super) fn index_requested_dtp_names<'a, T: AsRef<str>>(
    names: &'a [T],
    requested: &mut HashSet<&'a str>,
) {
    // Not `extend`: it reserves for the input length, and repeated names may
    // make that far larger than the distinct set.
    for name in names {
        let _new = requested.insert(name.as_ref());
    }
}

// A fixed recent window and a Brent checkpoint for cursor cycles. Names are
// borrowed from requested inputs, so broker-controlled cursors cannot grow
// this state. A nonperiodic repeat outside both retained sets can still pass.
pub(super) struct DtpCursorHistory<'a> {
    pub(super) recent: [Option<(&'a str, i32)>; 16],
    pub(super) next_slot: usize,
    pub(super) checkpoint: Option<(&'a str, i32)>,
    pub(super) power: usize,
    pub(super) distance: usize,
}

impl<'a> DtpCursorHistory<'a> {
    fn new() -> Self {
        Self {
            recent: [None; 16],
            next_slot: 0,
            checkpoint: None,
            power: 1,
            distance: 0,
        }
    }

    fn contains(&self, cursor: &TopicPartitionCursor) -> bool {
        let same = |(name, partition): (&str, i32)| {
            partition == cursor.partition_index && name == cursor.topic_name
        };
        self.recent.iter().flatten().copied().any(same) || self.checkpoint.is_some_and(same)
    }

    fn remember(&mut self, name: &'a str, partition: i32) {
        if let Some(slot) = self.recent.get_mut(self.next_slot) {
            *slot = Some((name, partition));
        }
        self.next_slot = (self.next_slot + 1) % self.recent.len();
        if self.checkpoint.is_none() {
            self.checkpoint = Some((name, partition));
            return;
        }
        self.distance = self.distance.saturating_add(1);
        if self.distance == self.power {
            self.checkpoint = Some((name, partition));
            self.power = self.power.saturating_mul(2);
            self.distance = 0;
        }
    }
}

pub(super) struct RequestedDtpNames<'a, T> {
    pub(super) names: &'a [T],
    pub(super) index: Option<HashSet<&'a str>>,
    pub(super) hint: usize,
}

impl<'a, T: AsRef<str>> RequestedDtpNames<'a, T> {
    fn new(names: &'a [T]) -> Self {
        Self {
            names,
            index: None,
            hint: 0,
        }
    }

    async fn contains(&mut self, name: &str) -> bool {
        if let Some(index) = &self.index {
            return index.contains(name);
        }
        if self
            .names
            .get(self.hint)
            .is_some_and(|candidate| candidate.as_ref() == name)
        {
            return true;
        }
        if self
            .names
            .get(self.hint + 1)
            .is_some_and(|candidate| candidate.as_ref() == name)
        {
            self.hint += 1;
            return true;
        }
        if self.names.len() <= 8 {
            return self
                .names
                .iter()
                .any(|candidate| candidate.as_ref() == name);
        }
        let mut index = HashSet::with_capacity(self.names.len().min(32));
        index_requested_dtp_names(self.names, &mut index);
        let contains = index.contains(name);
        self.index = Some(index);
        contains
    }

    // Match with the same hint/index rules as contains while returning a name
    // borrowed from the caller's input, never from a broker response.
    fn canonical(&mut self, name: &str) -> Option<&'a str> {
        if let Some(index) = &self.index {
            return index.get(name).copied();
        }
        if let Some(candidate) = self.names.get(self.hint) {
            let candidate = candidate.as_ref();
            if candidate == name {
                return Some(candidate);
            }
        }
        if let Some(candidate) = self.names.get(self.hint + 1) {
            let candidate = candidate.as_ref();
            if candidate == name {
                self.hint += 1;
                return Some(candidate);
            }
        }
        if self.names.len() <= 8 {
            return self
                .names
                .iter()
                .map(|candidate| candidate.as_ref())
                .find(|candidate| *candidate == name);
        }
        let mut index = HashSet::with_capacity(self.names.len().min(32));
        index_requested_dtp_names(self.names, &mut index);
        let matched = index.get(name).copied();
        self.index = Some(index);
        matched
    }
}

fn remaining_dtp_has_unnamed<'a>(
    mut topics: impl Iterator<Item = &'a DescribedTopicPartitions>,
) -> bool {
    topics.any(|topic| topic.name.is_none())
}

// Topic names live in the output vector. Slots stay valid when the vector
// reallocates and replacement descriptions have the same name. Keep the
// hash so table growth does not need to rehash those names. A zero topic ID
// means the broker did not supply an identity; keep the first nonzero ID
// separately from the public first-page description.
pub(super) struct DescribedTopicEntry {
    hash: u64,
    slot: usize,
    known_id: [u8; 16],
}

pub(super) struct DescribedTopicIndex<S = std::collections::hash_map::RandomState> {
    pub(super) table: hashbrown::HashTable<DescribedTopicEntry>,
    pub(super) hash_builder: S,
}

impl DescribedTopicIndex {
    fn new() -> Self {
        Self::with_hasher(std::collections::hash_map::RandomState::new())
    }
}

impl<S: BuildHasher> DescribedTopicIndex<S> {
    fn with_hasher(hash_builder: S) -> Self {
        Self {
            table: hashbrown::HashTable::new(),
            hash_builder,
        }
    }

    fn hash(&self, name: &str) -> u64 {
        self.hash_builder.hash_one(name)
    }

    fn insert_hashed(&mut self, hash: u64, slot: usize, known_id: [u8; 16]) {
        let _entry = self.table.insert_unique(
            hash,
            DescribedTopicEntry {
                hash,
                slot,
                known_id,
            },
            |entry| entry.hash,
        );
    }
}

fn reject_unnamed_described_topic(deadline: tokio::time::Instant) -> Error {
    match dtp_remaining(deadline) {
        Ok(_) => Error::Unsupported(
            "cannot aggregate DescribeTopicPartitions without a topic name".into(),
        ),
        Err(error) => error,
    }
}

fn reject_unrequested_described_topic(
    deadline: tokio::time::Instant,
    message: &'static str,
) -> Error {
    match dtp_remaining(deadline) {
        Ok(_) => Error::protocol(message),
        Err(error) => error,
    }
}

pub(super) fn place_described_topic<S: BuildHasher>(
    out: &mut Vec<TopicDescription>,
    index: &mut DescribedTopicIndex<S>,
    desc: TopicDescription,
) -> Result<()> {
    let hash = index.hash(desc.name.as_str());
    let mut missing_slot = false;
    let found = index.table.find_mut(hash, |entry| {
        if entry.hash != hash {
            return false;
        }
        match out.get(entry.slot) {
            Some(existing) => existing.name == desc.name,
            None => {
                missing_slot = true;
                false
            }
        }
    });
    if missing_slot {
        return Err(Error::protocol(
            "DescribeTopicPartitions index references a missing topic",
        ));
    }
    if let Some(entry) = found {
        let Some(existing) = out.get_mut(entry.slot) else {
            return Err(Error::protocol(
                "DescribeTopicPartitions index references a missing topic",
            ));
        };
        if existing.error_code != 0 {
            return Ok(());
        }
        if desc.error_code != 0 {
            *existing = desc;
        } else {
            if desc.topic_id != [0; 16] {
                if entry.known_id == [0; 16] {
                    entry.known_id = desc.topic_id;
                } else if entry.known_id != desc.topic_id {
                    return Err(Error::protocol(
                        "DescribeTopicPartitions returned different topic IDs for the same topic",
                    ));
                }
            }
            existing.partitions.extend(desc.partitions);
        }
        return Ok(());
    }
    let slot = out.len();
    index.insert_hashed(hash, slot, desc.topic_id);
    out.push(desc);
    Ok(())
}

fn extend_described_topics<S: BuildHasher>(
    out: &mut Vec<TopicDescription>,
    index: &mut DescribedTopicIndex<S>,
    incoming: Vec<TopicDescription>,
) -> Result<()> {
    for desc in incoming {
        place_described_topic(out, index, desc)?;
    }
    Ok(())
}

#[cfg(test)]
mod pagination_tests;
#[cfg(test)]
mod tests;
