//! AddPartitionsToTxn codec.

use super::remember_topic;
use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::{HashMap, HashSet};

/// One topic in AddPartitionsToTxn v0–v3.
///
/// [`Self::error_result`] is Java `AddPartitionsToTxnRequest.getErrorResponse`
/// / `errorResponseForTopics` one topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnPartitionsTopic {
    /// Topic name.
    pub topic: String,
    /// Partition indexes to add to the transaction.
    pub partitions: Vec<i32>,
}

impl TxnPartitionsTopic {
    /// Java `AddPartitionsToTxnRequest.getErrorResponse` / `errorResponseForTopics`
    /// one topic.
    ///
    /// Copies `Name` and each `PartitionIndex`. Nested body is PartitionIndex and
    /// PartitionErrorCode (no English message). Throttle on the response is the
    /// JSON default (`0`).
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> AddPartitionsToTxnTopicResult {
        AddPartitionsToTxnTopicResult {
            topic: self.topic.clone(),
            partitions: self
                .partitions
                .iter()
                .copied()
                .map(|p| AddPartitionsToTxnPartitionResult::error(p, error_code))
                .collect(),
        }
    }

    /// Java `AddPartitionsToTxnRequest.getErrorResponse` /
    /// `errorResponseForTopics` Topics.
    ///
    /// Maps each request topic through [`Self::error_result`].
    #[must_use]
    pub fn error_results(topics: &[Self], error_code: i16) -> Vec<AddPartitionsToTxnTopicResult> {
        topics
            .iter()
            .map(|topic| topic.error_result(error_code))
            .collect()
    }
}

/// One partition in an AddPartitionsToTxn v0–v3 response.
///
/// [`Self::error`] is Java `AddPartitionsToTxnRequest.getErrorResponse`
/// / `errorResponseForTopics` partition body (PartitionIndex +
/// PartitionErrorCode).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddPartitionsToTxnPartitionResult {
    /// Partition index.
    pub partition: i32,
    /// Kafka error code (`0` is success). Java `PartitionErrorCode`.
    pub error_code: i16,
}

impl AddPartitionsToTxnPartitionResult {
    /// Java `AddPartitionsToTxnRequest.getErrorResponse` /
    /// `errorResponseForTopics` partition body.
    ///
    /// Sets `PartitionIndex` and `PartitionErrorCode`. The nested body
    /// has no error message field.
    #[must_use]
    pub fn error(partition: i32, error_code: i16) -> Self {
        Self {
            partition,
            error_code,
        }
    }

    /// Java `AddPartitionsToTxnPartitionResult.partitionIndex`.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Java `AddPartitionsToTxnPartitionResult.partitionErrorCode`.
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }
}

/// One topic in an AddPartitionsToTxn v0–v3 response.
///
/// [`TxnPartitionsTopic::error_result`] is Java
/// `AddPartitionsToTxnRequest.getErrorResponse` /
/// `errorResponseForTopics` one topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddPartitionsToTxnTopicResult {
    /// Topic name (Java `Name`).
    pub topic: String,
    /// Per-partition results.
    pub partitions: Vec<AddPartitionsToTxnPartitionResult>,
}

impl AddPartitionsToTxnTopicResult {
    /// Java `AddPartitionsToTxnTopicResult.name`.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic.as_str()
    }

    /// Java `AddPartitionsToTxnTopicResult.resultsByPartition`.
    #[must_use]
    pub fn partitions(&self) -> &[AddPartitionsToTxnPartitionResult] {
        &self.partitions
    }
}

/// `true` when AddPartitionsToTxn `version` is flexible (v3).
///
/// v0–v2 are classic. v3 is compact strings/arrays plus tagged fields (Apache
/// JSON `flexibleVersions: "3+"`).
fn add_partitions_to_txn_flexible(version: i16) -> Result<bool> {
    match version {
        0..=2 => Ok(false),
        3 => Ok(true),
        other => Err(Error::protocol(format!(
            "AddPartitionsToTxn version {other} is not implemented"
        ))),
    }
}

/// Java `AddPartitionsToTxnRequest` helpers.
pub struct AddPartitionsToTxnRequest;

impl AddPartitionsToTxnRequest {
    /// Java `AddPartitionsToTxnRequest.getPartitions`.
    ///
    /// Each `(topic, partition)` in request order. Duplicate pairs are
    /// kept (Java `ArrayList`).
    #[must_use]
    pub fn partitions(topics: &[TxnPartitionsTopic]) -> Vec<(String, i32)> {
        let mut partitions = Vec::new();
        for topic in topics {
            for &partition in &topic.partitions {
                partitions.push((topic.topic.clone(), partition));
            }
        }
        partitions
    }

    /// Java `AddPartitionsToTxnRequest.buildTxnTopicCollection`.
    ///
    /// Groups `(topic, partition)` by name. A later entry for the same
    /// topic appends (Java `HashMap.compute` then `List.add`). Topic
    /// order is first-seen (Java `HashMap.entrySet` order is
    /// unspecified). Duplicate partitions for the same pair are kept
    /// (`ArrayList` of `Partitions`).
    #[must_use]
    pub fn from_partitions<'a, I>(partitions: I) -> Vec<TxnPartitionsTopic>
    where
        I: IntoIterator<Item = (&'a str, i32)>,
    {
        let mut groups: Vec<(String, Vec<i32>)> = Vec::new();
        let mut slots = HashMap::new();
        for (topic, partition) in partitions {
            remember_topic(&mut groups, &mut slots, topic, partition);
        }
        groups
            .into_iter()
            .map(|(topic, partitions)| TxnPartitionsTopic { topic, partitions })
            .collect()
    }

    /// Java `AddPartitionsToTxnRequest.LAST_CLIENT_VERSION`.
    ///
    /// Latest version [`Self::for_client`] will negotiate. Broker
    /// verification requests start at v4 and are not spoken.
    pub const LAST_CLIENT_VERSION: i16 = 3;

    /// Java `AddPartitionsToTxnRequest.Builder.forClient`.
    ///
    /// Oldest allowed version is 0 (Java
    /// `ApiKeys.ADD_PARTITIONS_TO_TXN.oldestVersion()` on Kafka 4.0). Latest is
    /// [`Self::LAST_CLIENT_VERSION`]. Topics are [`Self::from_partitions`]. This
    /// crate speaks 0–3. This is not [`Self::partitions`] /
    /// [`Self::from_partitions`] / [`Self::error_response`] / `forBroker`.
    #[must_use]
    pub const fn for_client() -> (i16, i16) {
        (0, Self::LAST_CLIENT_VERSION)
    }

    /// Java `AddPartitionsToTxnRequest.getErrorResponse`.
    ///
    /// ThrottleTimeMs is `throttle_time_ms` on every spoken version (JSON `0+`).
    /// [`encode_add_partitions_to_txn_response`] still writes throttle `0`. This
    /// crate speaks 0–3. This is not [`Self::partitions`] /
    /// [`Self::from_partitions`] / [`Self::for_client`] /
    /// [`TxnPartitionsTopic::error_results`] / EndTxn / AddOffsetsToTxn
    /// getErrorResponse.
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        topics: &[TxnPartitionsTopic],
        error_code: i16,
        throttle_time_ms: i32,
    ) -> Result<()> {
        encode_add_partitions_to_txn_error_response(
            buf,
            version,
            topics,
            error_code,
            throttle_time_ms,
        )
    }
}

/// Java `AddPartitionsToTxnResponse` helpers.
pub struct AddPartitionsToTxnResponse;

struct TxnPartitionErrorGroup {
    topic: String,
    seen: HashSet<i32>,
    partitions: Vec<AddPartitionsToTxnPartitionResult>,
}

impl AddPartitionsToTxnResponse {
    /// Java `AddPartitionsToTxnResponse.V3_AND_BELOW_TXN_ID`.
    ///
    /// Key for [`Self::errors`] when the response is v0–v3
    /// (`resultsByTopicV3AndBelow`).
    pub const V3_AND_BELOW_TXN_ID: &'static str = "";

    /// Java `AddPartitionsToTxnResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 1
    }

    /// Java `AddPartitionsToTxnResponse.errorCounts` for v0–v3
    /// (`resultsByTopicV3AndBelow`).
    ///
    /// Counts partition-level error codes (including `NONE`). v4+ also
    /// counts the top-level `errorCode`; this crate does not speak v4+.
    #[must_use]
    pub fn error_counts(topics: &[AddPartitionsToTxnTopicResult]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for topic in topics {
            for partition in &topic.partitions {
                let count = counts.entry(partition.error_code).or_insert(0);
                *count += 1;
            }
        }
        counts
    }

    /// Java `AddPartitionsToTxnResponse.errorsForTransaction`.
    ///
    /// Each `(topic, partition)` maps to that partition's error code
    /// (including `NONE`). A later partition overwrites an earlier one
    /// for the same pair (Java `HashMap.put`).
    #[must_use]
    pub fn errors_for_transaction(
        topics: &[AddPartitionsToTxnTopicResult],
    ) -> HashMap<(String, i32), i16> {
        let mut scratch: HashMap<&str, HashMap<i32, i16>> = HashMap::new();
        for topic in topics {
            let parts = scratch.entry(topic.topic.as_str()).or_default();
            for partition in &topic.partitions {
                let _prev = parts.insert(partition.partition, partition.error_code);
            }
        }
        let mut topic_results = HashMap::new();
        for (topic, parts) in scratch {
            for (partition, error_code) in parts {
                let _prev = topic_results.insert((topic.to_owned(), partition), error_code);
            }
        }
        topic_results
    }

    /// Java `AddPartitionsToTxnResponse.errors` for v0–v3
    /// (`resultsByTopicV3AndBelow`).
    ///
    /// Empty Topics is an empty map. Otherwise the only key is
    /// [`Self::V3_AND_BELOW_TXN_ID`].
    #[must_use]
    pub fn errors(
        topics: &[AddPartitionsToTxnTopicResult],
    ) -> HashMap<String, HashMap<(String, i32), i16>> {
        let mut errors_map = HashMap::new();
        if !topics.is_empty() {
            let _prev = errors_map.insert(
                Self::V3_AND_BELOW_TXN_ID.to_string(),
                Self::errors_for_transaction(topics),
            );
        }
        errors_map
    }

    /// Java `AddPartitionsToTxnResponse.topicCollectionForErrors` /
    /// `resultForTransaction` topic results.
    ///
    /// Groups `(topic, partition, error)` by name. A later entry for the
    /// same topic appends (Java `HashMap.getOrDefault` then collection
    /// `add`). A later partition with the same index is ignored (Java
    /// `AddPartitionsToTxnPartitionResultCollection` mapKey
    /// `PartitionIndex`; `ImplicitLinkedHashCollection.add` keeps the
    /// first). Topic order is first-seen (Java `HashMap.entrySet` order
    /// is unspecified). This crate does not speak v4+
    /// `resultsByTransaction`, so the transactional id wrapper is not
    /// part of this helper.
    #[must_use]
    pub fn from_errors<'a, I>(errors: I) -> Vec<AddPartitionsToTxnTopicResult>
    where
        I: IntoIterator<Item = (&'a str, i32, i16)>,
    {
        let mut groups: Vec<TxnPartitionErrorGroup> = Vec::new();
        let mut slots: HashMap<&str, usize> = HashMap::new();
        for (topic, partition, error_code) in errors {
            if let Some(&slot) = slots.get(topic) {
                if let Some(group) = groups.get_mut(slot) {
                    if !group.seen.insert(partition) {
                        continue;
                    }
                    group.partitions.push(AddPartitionsToTxnPartitionResult {
                        partition,
                        error_code,
                    });
                    continue;
                }
            }
            let slot = groups.len();
            let _ = slots.insert(topic, slot);
            let mut seen = HashSet::new();
            let _ = seen.insert(partition);
            groups.push(TxnPartitionErrorGroup {
                topic: topic.to_owned(),
                seen,
                partitions: vec![AddPartitionsToTxnPartitionResult {
                    partition,
                    error_code,
                }],
            });
        }
        groups
            .into_iter()
            .map(|group| AddPartitionsToTxnTopicResult {
                topic: group.topic,
                partitions: group.partitions,
            })
            .collect()
    }

    /// Encode [`Self::from_errors`] from the caller's topic names.
    ///
    /// A topic that owns several partitions is written once. A later
    /// partition with the same index is ignored. ThrottleTimeMs is written
    /// on every spoken version from `throttle_time_ms`.
    pub fn encode_from_errors<'a, I>(
        buf: &mut BytesMut,
        version: i16,
        errors: I,
        throttle_time_ms: i32,
    ) -> Result<()>
    where
        I: IntoIterator<Item = (&'a str, i32, i16)>,
    {
        encode_add_partitions_to_txn_grouped_errors(buf, version, errors, throttle_time_ms)
    }
}

/// One AddPartitionsToTxn topic whose name is borrowed from the caller.
pub(crate) struct BorrowedTxnTopic<'a> {
    /// Topic name.
    pub topic: &'a str,
    /// Partition indexes.
    pub partitions: Vec<i32>,
}

trait AddPartitionsTopicView {
    fn add_partitions_topic(&self) -> &str;
    fn add_partitions(&self) -> &[i32];
}

impl AddPartitionsTopicView for TxnPartitionsTopic {
    fn add_partitions_topic(&self) -> &str {
        &self.topic
    }

    fn add_partitions(&self) -> &[i32] {
        &self.partitions
    }
}

impl AddPartitionsTopicView for BorrowedTxnTopic<'_> {
    fn add_partitions_topic(&self) -> &str {
        self.topic
    }

    fn add_partitions(&self) -> &[i32] {
        &self.partitions
    }
}

/// Encode AddPartitionsToTxn v0–v2 (classic) or v3 (flexible).
pub fn encode_add_partitions_to_txn_request(
    buf: &mut BytesMut,
    version: i16,
    transactional_id: &str,
    producer_id: i64,
    producer_epoch: i16,
    topics: &[TxnPartitionsTopic],
) -> crate::error::Result<()> {
    encode_add_partitions_to_txn_views(
        buf,
        version,
        transactional_id,
        producer_id,
        producer_epoch,
        topics,
    )
}

/// Encode AddPartitionsToTxn from topic names the caller already holds.
pub(crate) fn encode_add_partitions_to_txn_borrowed(
    buf: &mut BytesMut,
    version: i16,
    transactional_id: &str,
    producer_id: i64,
    producer_epoch: i16,
    topics: &[BorrowedTxnTopic<'_>],
) -> crate::error::Result<()> {
    encode_add_partitions_to_txn_views(
        buf,
        version,
        transactional_id,
        producer_id,
        producer_epoch,
        topics,
    )
}

fn encode_add_partitions_to_txn_views<T: AddPartitionsTopicView>(
    buf: &mut BytesMut,
    version: i16,
    transactional_id: &str,
    producer_id: i64,
    producer_epoch: i16,
    topics: &[T],
) -> crate::error::Result<()> {
    let flexible = add_partitions_to_txn_flexible(version)?;
    // Upper bound, so a cold buffer grows once.
    let topic_bytes = topics
        .iter()
        .map(|t| t.add_partitions_topic().len() + 4 * t.add_partitions().len() + 11)
        .sum::<usize>();
    buf.reserve(transactional_id.len() + topic_bytes + 21);
    buf::put_string(buf, flexible, Some(transactional_id))?;
    buf.put_i64(producer_id);
    buf.put_i16(producer_epoch);
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        buf::put_string(buf, flexible, Some(topic.add_partitions_topic()))?;
        let partitions = topic.add_partitions();
        buf::put_array_len(buf, flexible, Some(partitions.len()))?;
        for partition in partitions {
            buf.put_i32(*partition);
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode AddPartitionsToTxn: `(transactional_id, producer_id, producer_epoch, topics)`.
pub fn decode_add_partitions_to_txn_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(String, i64, i16, Vec<TxnPartitionsTopic>)> {
    let flexible = add_partitions_to_txn_flexible(version)?;
    let tid = buf::get_string(buf, flexible)?.unwrap_or_default();
    let pid = buf::get_i64(buf)?;
    let epoch = buf::get_i16(buf)?;
    let tn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(tn);
    for _ in 0..tn {
        let topic = buf::get_string(buf, flexible)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            partitions.push(buf::get_i32(buf)?);
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topics.push(TxnPartitionsTopic { topic, partitions });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((tid, pid, epoch, topics))
}

/// Encode AddPartitionsToTxn: one error code applied to every partition.
///
/// Topic names and partition indexes are written from the caller.
/// Throttle is the JSON default (`0`).
pub fn encode_add_partitions_to_txn_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[TxnPartitionsTopic],
    error: i16,
) -> Result<()> {
    encode_add_partitions_to_txn_error_response(buf, version, topics, error, 0)
}

/// AddPartitionsToTxn error body written from the request topics.
///
/// The bytes match [`TxnPartitionsTopic::error_result`]: partition index
/// and error code.
fn encode_add_partitions_to_txn_error_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[TxnPartitionsTopic],
    error_code: i16,
    throttle_time_ms: i32,
) -> Result<()> {
    let flexible = add_partitions_to_txn_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        write_add_partitions_error_topic(buf, flexible, topic, error_code)?;
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn write_add_partitions_error_topic(
    buf: &mut BytesMut,
    flexible: bool,
    topic: &TxnPartitionsTopic,
    error_code: i16,
) -> Result<()> {
    buf::put_string(buf, flexible, Some(&topic.topic))?;
    buf::put_array_len(buf, flexible, Some(topic.partitions.len()))?;
    for partition in &topic.partitions {
        write_add_partitions_error_partition(buf, flexible, *partition, error_code)?;
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn write_add_partitions_error_partition(
    buf: &mut BytesMut,
    flexible: bool,
    partition: i32,
    error_code: i16,
) -> Result<()> {
    buf.put_i32(partition);
    buf.put_i16(error_code);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn encode_add_partitions_to_txn_grouped_errors<'a, I>(
    buf: &mut BytesMut,
    version: i16,
    errors: I,
    throttle_time_ms: i32,
) -> Result<()>
where
    I: IntoIterator<Item = (&'a str, i32, i16)>,
{
    let flexible = add_partitions_to_txn_flexible(version)?;
    let mut groups: Vec<(&str, Vec<(i32, i16)>)> = Vec::new();
    let mut seen: HashMap<&str, HashSet<i32>> = HashMap::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    for (topic, partition, error_code) in errors {
        if let Some(parts) = seen.get_mut(topic) {
            if !parts.insert(partition) {
                continue;
            }
            if let Some(&slot) = slots.get(topic) {
                if let Some((_, stored)) = groups.get_mut(slot) {
                    stored.push((partition, error_code));
                }
            }
            continue;
        }
        let mut parts = HashSet::new();
        let _ = parts.insert(partition);
        let _ = seen.insert(topic, parts);
        let slot = groups.len();
        let _ = slots.insert(topic, slot);
        groups.push((topic, vec![(partition, error_code)]));
    }
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(groups.len()))?;
    for (topic, parts) in &groups {
        buf::put_string(buf, flexible, Some(topic))?;
        buf::put_array_len(buf, flexible, Some(parts.len()))?;
        for (partition, error_code) in parts {
            buf.put_i32(*partition);
            buf.put_i16(*error_code);
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Encode AddPartitionsToTxn v0–3 from response Topics.
///
/// ThrottleTimeMs is the JSON default (`0`) on every spoken version
/// (JSON `0+`). Nested body is PartitionIndex and PartitionErrorCode
/// (`ResultsByTopicV3AndBelow`).
pub fn encode_add_partitions_to_txn_topics_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[AddPartitionsToTxnTopicResult],
) -> Result<()> {
    encode_add_partitions_to_txn_topics_response_with_throttle(buf, version, topics, 0)
}

/// Encode AddPartitionsToTxn v0–v3 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on every spoken version. v0–v2 are
/// classic. v3 is flexible. This crate speaks 0–3. There is no top-level
/// ErrorCode on spoken versions.
pub fn encode_add_partitions_to_txn_topics_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    topics: &[AddPartitionsToTxnTopicResult],
    throttle_time_ms: i32,
) -> Result<()> {
    let flexible = add_partitions_to_txn_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for t in topics {
        buf::put_string(buf, flexible, Some(&t.topic))?;
        buf::put_array_len(buf, flexible, Some(t.partitions.len()))?;
        for p in &t.partitions {
            buf.put_i32(p.partition);
            buf.put_i16(p.error_code);
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode AddPartitionsToTxn: first non-zero partition error, or `0`.
pub fn decode_add_partitions_to_txn_response<B: Buf>(buf: &mut B, version: i16) -> Result<i16> {
    let (topics, ..) = decode_add_partitions_to_txn_topics_response(buf, version)?;
    let mut first_err = 0i16;
    for t in &topics {
        for p in &t.partitions {
            if first_err == 0 && p.error_code != 0 {
                first_err = p.error_code;
            }
        }
    }
    Ok(first_err)
}

/// Decode AddPartitionsToTxn: every v0–3 topic result.
///
/// Returns `(topics, throttle_time_ms)`. ThrottleTimeMs is JSON `0+`
/// (always on the wire). There is no top-level ErrorCode on spoken
/// versions.
pub fn decode_add_partitions_to_txn_topics_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<AddPartitionsToTxnTopicResult>, i32)> {
    let flexible = add_partitions_to_txn_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let tn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(tn);
    for _ in 0..tn {
        let topic = buf::get_string(buf, flexible)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let partition = buf::get_i32(buf)?;
            let error_code = buf::get_i16(buf)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            partitions.push(AddPartitionsToTxnPartitionResult {
                partition,
                error_code,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topics.push(AddPartitionsToTxnTopicResult { topic, partitions });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((topics, throttle_time_ms))
}

#[cfg(test)]
mod tests;
