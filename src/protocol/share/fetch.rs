//! ShareFetch codec.

use super::{
    add_share_len, check_renew_version, decode_ack_batches, decode_leader, encode_ack_batches,
    encode_leader, reserve_share_body, share_array_len, share_nullable_string_len,
    share_string_len, AcknowledgementBatch, ACK_RENEW, SHARE_FETCH_SUPPORTED_VERSIONS,
};
use crate::error::{Error, Result};
use crate::protocol::api::NodeEndpoint;
use crate::protocol::records::RecordBatch;
use crate::protocol::{buf, records};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::collections::HashMap;

/// Reject versions outside the implemented ShareFetch v0–v2 range.
pub fn check_share_fetch_version(version: i16) -> Result<i16> {
    if SHARE_FETCH_SUPPORTED_VERSIONS.contains(&version) {
        Ok(version)
    } else {
        Err(Error::protocol(format!(
            "ShareFetch version {version} is not implemented (crate speaks 0-2)"
        )))
    }
}

/// Additional ShareFetch request fields introduced by Kafka 4.3.1 v2.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ShareFetchRequestOptions {
    /// 0: batch optimized; 1: record limit. Apache marks this field ignorable
    /// on older versions; callers requiring record-limit semantics must gate
    /// the negotiated version themselves.
    pub acquire_mode: i8,
    /// Whether acknowledgement batches contain Renew (type 4). True requires
    /// version 2; it is never silently omitted on an older peer.
    pub is_renew_ack: bool,
}

/// One partition in a ShareFetch request.
///
/// [`Self::partition_max_bytes`] is Java `PartitionMaxBytes` (v0). v1
/// omits the field (decode fills `0`). Encode writes this value on v0,
/// not the request-level MaxBytes. [`ShareFetchRequest::for_consumer`]
/// fills it from `fetchSize` (or `0` for ack-only partitions when the
/// share session is closing).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareFetchPartition {
    /// Partition index.
    pub partition: i32,
    /// Java `ShareFetchRequestData.FetchPartition.partitionMaxBytes` (v0).
    /// v1 omits the field; decode fills `0`.
    pub partition_max_bytes: i32,
    /// Acknowledgements piggybacked on this fetch.
    pub acknowledgements: Vec<AcknowledgementBatch>,
}

/// One topic in a ShareFetch request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareFetchTopic {
    /// Topic id (UUID).
    pub topic_id: [u8; 16],
    /// Partitions to fetch.
    pub partitions: Vec<ShareFetchPartition>,
}

/// One forgotten topic in a ShareFetch request (session increment).
///
/// Java `ShareFetchRequestData.ForgottenTopic`.
/// [`encode_share_fetch_request_with_forgotten`] writes this list;
/// [`encode_share_fetch_request`] still writes empty. This type is also
/// the in-memory list [`ShareFetchRequest::forgotten_topics`] reads and
/// [`ShareFetchRequest::update_forgotten_data`] builds from a forget
/// list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareForgottenTopic {
    /// Topic id (UUID).
    pub topic_id: [u8; 16],
    /// Partitions to forget.
    pub partitions: Vec<i32>,
}

/// Java `ShareFetchRequest` helpers.
pub struct ShareFetchRequest;

impl ShareFetchRequest {
    /// Java `ShareFetchRequest.forgottenTopics`.
    ///
    /// Looks up each topic id in `topic_names` (`None` when missing; Java
    /// still inserts that `TopicIdPartition`). Duplicate partitions are
    /// kept (`ArrayList`). [`encode_share_fetch_request_with_forgotten`]
    /// writes the list; [`encode_share_fetch_request`] still writes empty.
    /// Unlike [`ShareFetchResponse::response_data`], a missing name
    /// is not skipped.
    #[must_use]
    pub fn forgotten_topics(
        forgotten: &[ShareForgottenTopic],
        topic_names: &HashMap<[u8; 16], String>,
    ) -> Vec<([u8; 16], Option<String>, i32)> {
        let mut to_forget = Vec::new();
        for topic in forgotten {
            let mut name = topic_names.get(&topic.topic_id).cloned();
            let count = topic.partitions.len();
            for (index, partition) in topic.partitions.iter().enumerate() {
                let owned = if index.saturating_add(1) == count {
                    std::mem::take(&mut name)
                } else {
                    name.clone()
                };
                to_forget.push((topic.topic_id, owned, *partition));
            }
        }
        to_forget
    }

    /// Java `ShareFetchRequest.Builder.updateForgottenData`.
    ///
    /// Groups the forget list by topic id (Java `HashMap`; first-seen id
    /// order — `HashMap.forEach` order is unspecified). Partitions for
    /// the same id append (`ArrayList`, duplicates kept). The grouped
    /// entries are **appended** to `forgotten` (a second call with the
    /// same id is another list entry, not a merge).
    /// [`encode_share_fetch_request_with_forgotten`] writes the list;
    /// [`encode_share_fetch_request`] still writes empty. Distinct from
    /// [`Self::forgotten_topics`], which flattens an already-built list
    /// and looks up names, and from
    /// [`crate::protocol::fetch::FetchRequest::forgotten_from_removed`],
    /// which groups by topic **name**.
    #[must_use]
    pub fn update_forgotten_data<I>(
        forgotten: &[ShareForgottenTopic],
        forget: I,
    ) -> Vec<ShareForgottenTopic>
    where
        I: IntoIterator<Item = ([u8; 16], i32)>,
    {
        let mut out = forgotten.to_vec();
        let mut order: Vec<[u8; 16]> = Vec::new();
        let mut by_id: HashMap<[u8; 16], Vec<i32>> = HashMap::new();
        for (topic_id, partition) in forget {
            by_id
                .entry(topic_id)
                .or_insert_with(|| {
                    order.push(topic_id);
                    Vec::new()
                })
                .push(partition);
        }
        for topic_id in order {
            if let Some(partitions) = by_id.remove(&topic_id) {
                out.push(ShareForgottenTopic {
                    topic_id,
                    partitions,
                });
            }
        }
        out
    }

    /// Java `ShareFetchRequest.shareFetchData`.
    ///
    /// Looks up each topic id in `topic_names` (`None` when missing; Java
    /// still inserts that `TopicIdPartition`). Values are
    /// `PartitionMaxBytes` (Java `SharePartitionData.maxBytes`). A later
    /// partition overwrites the same triple (Java `LinkedHashMap.put`).
    /// Unlike [`ShareFetchResponse::response_data`], a missing name is
    /// not skipped. Distinct from [`Self::forgotten_topics`], which
    /// keeps duplicate partitions (`ArrayList`).
    #[must_use]
    pub fn share_fetch_data(
        topics: &[ShareFetchTopic],
        topic_names: &HashMap<[u8; 16], String>,
    ) -> HashMap<([u8; 16], Option<String>, i32), i32> {
        let mut share_fetch_data = HashMap::new();
        for topic in topics {
            let name = topic_names.get(&topic.topic_id).map(String::as_str);
            let mut parts = HashMap::new();
            for partition in &topic.partitions {
                let _prev = parts.insert(partition.partition, partition.partition_max_bytes);
            }
            for (partition, max_bytes) in parts {
                let _prev = share_fetch_data.insert(
                    (topic.topic_id, name.map(str::to_owned), partition),
                    max_bytes,
                );
            }
        }
        share_fetch_data
    }

    /// Java `ShareFetchRequest.Builder.forConsumer` Topics.
    ///
    /// Groups send partitions and piggybacked acknowledgements by topic
    /// id (Java `HashMap`; first-seen id order — `HashMap.forEach`
    /// order is unspecified). A later partition for the same id appends
    /// in first-seen partition order. Duplicate `(id, partition)` on
    /// send **replaces** the partition body (Java `HashMap.put`, last
    /// wins). An acknowledgement for an existing partition replaces the
    /// batches (`setAcknowledgementBatches`) and keeps that partition's
    /// `PartitionMaxBytes`. An acknowledgement-only partition uses
    /// `fetch_size`, or `0` when `is_closing_share_session` (Java
    /// `ShareRequestMetadata.isFinalEpoch`). Closing skips the send
    /// list. Empty is empty Topics. Topic name is not used (Java
    /// `TopicIdPartition.topicId` / `partition` only). GroupId,
    /// MemberId, ShareSessionEpoch, MaxWaitMs / MinBytes / MaxBytes,
    /// MaxRecords / BatchSize, and ForgottenTopicsData stay with the
    /// encode caller.
    /// [`Self::update_forgotten_data`] is the forget-list half.
    /// Encode writes each partition's `partition_max_bytes` on v0.
    /// Distinct from [`ShareAcknowledgeRequest::for_consumer`](crate::protocol::share::ShareAcknowledgeRequest::for_consumer), which
    /// has no send list or `PartitionMaxBytes`, and from
    /// [`ShareFetchResponse::to_message`], which groups response bodies.
    #[must_use]
    pub fn for_consumer<S, A>(
        is_closing_share_session: bool,
        fetch_size: i32,
        send: S,
        acknowledgements: A,
    ) -> Vec<ShareFetchTopic>
    where
        S: IntoIterator<Item = ([u8; 16], i32)>,
        A: IntoIterator<Item = ([u8; 16], i32, Vec<AcknowledgementBatch>)>,
    {
        let ack_only_partition_max_bytes = if is_closing_share_session {
            0
        } else {
            fetch_size
        };
        let mut topic_order = Vec::new();
        let mut by_id = HashMap::new();
        if is_closing_share_session {
            drop(send);
        } else {
            for (topic_id, partition) in send {
                let (part_order, part_map) = by_id.entry(topic_id).or_insert_with(|| {
                    topic_order.push(topic_id);
                    (Vec::new(), HashMap::new())
                });
                if part_map
                    .insert(
                        partition,
                        ShareFetchPartition {
                            partition,
                            partition_max_bytes: fetch_size,
                            acknowledgements: Vec::new(),
                        },
                    )
                    .is_none()
                {
                    part_order.push(partition);
                }
            }
        }
        for (topic_id, partition, batches) in acknowledgements {
            let (part_order, part_map) = by_id.entry(topic_id).or_insert_with(|| {
                topic_order.push(topic_id);
                (Vec::new(), HashMap::new())
            });
            if let Some(existing) = part_map.get_mut(&partition) {
                existing.acknowledgements = batches;
            } else {
                part_order.push(partition);
                let _prev = part_map.insert(
                    partition,
                    ShareFetchPartition {
                        partition,
                        partition_max_bytes: ack_only_partition_max_bytes,
                        acknowledgements: batches,
                    },
                );
            }
        }
        let mut topics = Vec::with_capacity(topic_order.len());
        for topic_id in topic_order {
            let Some((part_order, mut part_map)) = by_id.remove(&topic_id) else {
                continue;
            };
            let mut partitions = Vec::with_capacity(part_order.len());
            for partition in part_order {
                if let Some(part) = part_map.remove(&partition) {
                    partitions.push(part);
                }
            }
            topics.push(ShareFetchTopic {
                topic_id,
                partitions,
            });
        }
        topics
    }

    /// Java `ShareFetchRequest.getErrorResponse`.
    ///
    /// Empty Responses. ThrottleTimeMs is `throttle_time_ms` (JSON `0+`). Top-level
    /// ErrorCode is `error_code`. v1 AcquisitionLockTimeoutMs stays `0` (Java
    /// `ShareFetchResponse.of` last argument), not the success-path 15000.
    /// [`encode_share_fetch_error`] still writes `0`. This crate speaks 0–2. This
    /// is not [`encode_share_fetch_response_with_throttle`] /
    /// [`encode_share_fetch_response_with_error_code`] / ShareAcknowledge
    /// getErrorResponse.
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_share_fetch_error_with_throttle(buf, version, error_code, throttle_time_ms)
    }
}

/// Acquired offset range in a ShareFetch response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcquiredRange {
    /// First acquired offset.
    pub first_offset: i64,
    /// Last acquired offset (inclusive).
    pub last_offset: i64,
    /// Delivery count for this range.
    pub delivery_count: i16,
}

/// One partition in a ShareFetch response.
///
/// [`Self::partition_response`] is Java `ShareFetchResponse.partitionResponse`
/// (`PartitionIndex` and `ErrorCode`). Records and acquired ranges stay empty.
/// Crate encode writes ErrorMessage from the partition fields (JSON default
/// null), AcknowledgeErrorCode from the partition fields (JSON default 0),
/// AcknowledgeErrorMessage from the partition fields (JSON default null),
/// CurrentLeader from the partition fields (JSON default 0/0), empty Records,
/// empty AcquiredRecords. NodeEndpoints stay empty on
/// [`encode_share_fetch_response`];
/// [`encode_share_fetch_response_with_endpoints`] writes a non-empty list. v1
/// AcquisitionLockTimeoutMs is JSON `1+`
/// ([`encode_share_fetch_response_with_acquisition_lock_timeout`];
/// [`encode_share_fetch_response`] still writes 15000). Top-level ErrorCode is
/// JSON `0+` ([`encode_share_fetch_response_with_error_code`];
/// [`encode_share_fetch_response`] still writes `0`). ThrottleTimeMs is JSON
/// `0+` ([`encode_share_fetch_response_with_throttle`];
/// [`encode_share_fetch_response`] still writes `0`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareFetchedPartition {
    /// Partition index.
    pub partition: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// ShareFetch partition `ErrorMessage` (JSON `0+` nullable compact
    /// STRING). JSON default is null. This is not the top-level
    /// `ErrorMessage`.
    pub error_message: Option<String>,
    /// ShareFetch `AcknowledgeErrorCode` (JSON `0+`). JSON default is `0`.
    /// This is not fetch `ErrorCode`. JSON lists `INVALID_RECORD_STATE` as
    /// acknowledge-only.
    pub acknowledge_error_code: i16,
    /// ShareFetch `AcknowledgeErrorMessage` (JSON `0+` nullable compact
    /// STRING). JSON default is null. This is not fetch `ErrorMessage`.
    pub acknowledge_error_message: Option<String>,
    /// ShareFetch CurrentLeader `LeaderId` (JSON `0+` untagged nested
    /// `LeaderIdAndEpoch`). JSON default is `0` (`-1` means unknown).
    pub current_leader_id: i32,
    /// ShareFetch CurrentLeader `LeaderEpoch` (JSON `0+` untagged nested
    /// `LeaderIdAndEpoch`). JSON default is `0`.
    pub current_leader_epoch: i32,
    /// Record batches.
    pub records: Vec<RecordBatch>,
    /// Offsets acquired by this member.
    pub acquired: Vec<AcquiredRange>,
}

impl ShareFetchedPartition {
    /// Java `ShareFetchResponse.partitionResponse(int, Errors)`.
    ///
    /// Sets `PartitionIndex` and `ErrorCode`. Records and acquired ranges stay
    /// empty. Crate encode writes ErrorMessage from the partition fields (JSON
    /// default null), AcknowledgeErrorCode from the partition fields (JSON default
    /// 0), AcknowledgeErrorMessage from the partition fields (JSON default null),
    /// CurrentLeader from the partition fields (JSON default 0/0), empty Records,
    /// empty AcquiredRecords. NodeEndpoints stay empty on
    /// [`encode_share_fetch_response`];
    /// [`encode_share_fetch_response_with_endpoints`] writes a non-empty list. v1
    /// AcquisitionLockTimeoutMs is JSON `1+`
    /// ([`encode_share_fetch_response_with_acquisition_lock_timeout`];
    /// [`encode_share_fetch_response`] still writes 15000). Top-level ErrorCode is
    /// JSON `0+` ([`encode_share_fetch_response_with_error_code`];
    /// [`encode_share_fetch_response`] still writes `0`). ThrottleTimeMs is JSON
    /// `0+` ([`encode_share_fetch_response_with_throttle`];
    /// [`encode_share_fetch_response`] still writes `0`).
    #[must_use]
    pub fn partition_response(partition: i32, error_code: i16) -> Self {
        Self {
            partition,
            error_code,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }
    }

    /// Java `ShareFetchResponse.recordsSize`.
    ///
    /// `0` when records are empty (Java `null` or `MemoryRecords.EMPTY`).
    /// Otherwise the encoded size of the records blob.
    pub fn records_size(&self) -> Result<i32> {
        if self.records.is_empty() {
            return Ok(0);
        }
        let mut recs = BytesMut::new();
        for batch in &self.records {
            records::encode_record_batch(&mut recs, batch)?;
        }
        buf::i32_from_usize(recs.len())
    }
}

/// One topic in a ShareFetch response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareFetchedTopic {
    /// Topic id (UUID).
    pub topic_id: [u8; 16],
    /// Partition bodies.
    pub partitions: Vec<ShareFetchedPartition>,
}

/// Java `ShareFetchResponse` helpers.
pub struct ShareFetchResponse;

impl ShareFetchResponse {
    /// Java `ShareFetchResponse.errorCounts`.
    ///
    /// Counts the top-level `errorCode` (including `NONE`) plus each
    /// partition-level code (including `NONE`). Decode returns the
    /// top-level code and does not fail on a non-zero value. Convenience
    /// encode still writes `0`.
    #[must_use]
    pub fn error_counts(error_code: i16, topics: &[ShareFetchedTopic]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        let count = counts.entry(error_code).or_insert(0);
        *count += 1;
        for topic in topics {
            for partition in &topic.partitions {
                let count = counts.entry(partition.error_code).or_insert(0);
                *count += 1;
            }
        }
        counts
    }

    /// Java `ShareFetchResponse.responseData`.
    ///
    /// Looks up each topic id in `topic_names` and skips a topic whose
    /// id is missing (Java `name != null`). Keys are
    /// `(topic_id, name, partition)` (Java `TopicIdPartition`). A later
    /// partition overwrites the same triple (Java `LinkedHashMap.put`).
    #[must_use]
    pub fn response_data(
        topics: &[ShareFetchedTopic],
        topic_names: &HashMap<[u8; 16], String>,
    ) -> HashMap<([u8; 16], String, i32), ShareFetchedPartition> {
        let mut response_data = HashMap::new();
        for topic in topics {
            let Some(name) = topic_names.get(&topic.topic_id).map(String::as_str) else {
                continue;
            };
            let mut parts: HashMap<i32, &ShareFetchedPartition> = HashMap::new();
            for partition in &topic.partitions {
                let _prev = parts.insert(partition.partition, partition);
            }
            for (partition, data) in parts {
                let _prev = response_data
                    .insert((topic.topic_id, name.to_owned(), partition), data.clone());
            }
        }
        response_data
    }

    /// Java `ShareFetchResponse.toMessage` Responses grouping.
    ///
    /// `entries` are `(topic_id, partition)` plus a body. Java
    /// `setPartitionIndex` copies the key partition onto each body.
    /// Topics are grouped by id in first-seen order (Java
    /// `LinkedHashMap`). A later entry for an already-seen topic is
    /// appended, including when another topic sits in between. Throttle,
    /// top-level error, and NodeEndpoints stay with crate encode (`0` /
    /// empty).
    #[must_use]
    pub fn to_message(
        entries: &[([u8; 16], i32, ShareFetchedPartition)],
    ) -> Vec<ShareFetchedTopic> {
        let mut topics: Vec<ShareFetchedTopic> = Vec::with_capacity(entries.len());
        let mut slots: HashMap<[u8; 16], usize> = HashMap::with_capacity(entries.len());
        for (topic_id, partition, body) in entries {
            let mut body = body.clone();
            body.partition = *partition;
            if let Some(&slot) = slots.get(topic_id) {
                if let Some(topic) = topics.get_mut(slot) {
                    topic.partitions.push(body);
                }
                continue;
            }
            let slot = topics.len();
            let _previous = slots.insert(*topic_id, slot);
            topics.push(ShareFetchedTopic {
                topic_id: *topic_id,
                partitions: vec![body],
            });
        }
        topics
    }

    /// Java `ShareFetchResponse.sizeOf`.
    ///
    /// `4` plus the encoded body from [`Self::to_message`] then
    /// [`encode_share_fetch_response`] (Java `toMessage(NONE, 0, iterator,
    /// empty)` then `data.size` plus the INT32 size prefix). Throttle /
    /// ErrorCode stay convenience-encode `0`; AcquisitionLockTimeoutMs
    /// stays convenience-encode 15000 on v1 (Java `toMessage` leaves the
    /// generated default `0`). Those fields have fixed width so the
    /// values do not change the size. Empty NodeEndpoints. This crate
    /// speaks 0–2. This is not [`Self::to_message`] /
    /// [`ShareFetchedPartition::records_size`] /
    /// [`ShareFetchRequest::error_response`].
    pub fn size_of(
        version: i16,
        entries: &[([u8; 16], i32, ShareFetchedPartition)],
    ) -> Result<i32> {
        let topics = Self::to_message(entries);
        let mut buf = BytesMut::new();
        encode_share_fetch_response(&mut buf, version, &topics)?;
        let n = buf
            .len()
            .checked_add(4)
            .ok_or_else(|| Error::protocol("ShareFetchResponse.sizeOf overflow"))?;
        buf::i32_from_usize(n)
    }

    /// Java `ShareFetchResponse.of`.
    ///
    /// Responses from [`Self::to_message`]. ThrottleTimeMs and ErrorCode
    /// are the arguments. AcquisitionLockTimeoutMs stays the generated
    /// Java default (`0`); [`encode_share_fetch_response`] still writes
    /// 15000 on v1. ErrorMessage stays null. NodeEndpoints are the
    /// `endpoints` argument (Java `of` always takes that list;
    /// convenience encode still writes empty). This crate speaks 0–2.
    /// This is not [`Self::to_message`] / [`Self::size_of`] /
    /// [`encode_share_fetch_response_with_throttle`] /
    /// [`encode_share_fetch_response_with_endpoints`] /
    /// [`ShareFetchRequest::error_response`].
    pub fn of(
        buf: &mut BytesMut,
        version: i16,
        error_code: i16,
        throttle_time_ms: i32,
        entries: &[([u8; 16], i32, ShareFetchedPartition)],
        endpoints: &[NodeEndpoint],
    ) -> Result<()> {
        let topics = Self::to_message(entries);
        encode_share_fetch_response_full(
            buf,
            version,
            &topics,
            endpoints,
            throttle_time_ms,
            None,
            0,
            error_code,
        )
    }
}

fn share_fetch_flexible(version: i16) -> Result<bool> {
    check_share_fetch_version(version).map(|_| true)
}

#[expect(
    clippy::too_many_arguments,
    reason = "ShareFetch v0–v2 body fields are a single wire encode"
)]
/// Encode a ShareFetch request (`version` 0–2).
///
/// Kafka 4.0 JSON (`apiKey: 78`, `validVersions: "0"`,
/// `flexibleVersions: "0+"`, `latestVersionUnstable: true`) and Kafka
/// 4.1 JSON (`validVersions: "1"` — v0 removed). This crate speaks 0–2.
/// v1 adds MaxRecords / BatchSize after MaxBytes and omits
/// PartitionMaxBytes (v0 only). [`encode_share_fetch_request`] still
/// writes BatchSize as MaxRecords ([`encode_share_fetch_request_with_batch_size`]
/// writes a distinct value). v0 PartitionMaxBytes is each partition's
/// [`ShareFetchPartition::partition_max_bytes`] (Java
/// `Builder.forConsumer` `fetchSize`, not request-level MaxBytes).
/// ForgottenTopicsData stays empty ([`encode_share_fetch_request_with_forgotten`]
/// writes a non-empty list). MaxWaitMs is JSON `0+` (decode returns it).
/// MinBytes is JSON `0+` (decode returns it; encode already takes `min_bytes`).
/// MaxBytes is JSON `0+` (decode returns it; encode already takes `max_bytes`;
/// JSON default `0x7fffffff`).
/// v2 adds acquire mode / Renew fields; this overload selects their defaults.
pub fn encode_share_fetch_request(
    buf: &mut BytesMut,
    version: i16,
    group_id: &str,
    member_id: &str,
    share_session_epoch: i32,
    max_wait_ms: i32,
    min_bytes: i32,
    max_bytes: i32,
    max_records: i32,
    topics: &[ShareFetchTopic],
) -> crate::error::Result<()> {
    encode_share_fetch_request_with_forgotten(
        buf,
        version,
        group_id,
        member_id,
        share_session_epoch,
        max_wait_ms,
        min_bytes,
        max_bytes,
        max_records,
        topics,
        &[],
    )
}

/// Encode ShareFetch plus ForgottenTopicsData.
///
/// ForgottenTopicsData is JSON `0+` (on the wire for every spoken
/// version). [`encode_share_fetch_request`] still writes empty.
/// Duplicate partition indexes are kept. v1 BatchSize stays equal to
/// MaxRecords on this helper
/// ([`encode_share_fetch_request_with_batch_size`] writes a distinct
/// value).
#[expect(
    clippy::too_many_arguments,
    reason = "ShareFetch ForgottenTopicsData is encoded with the rest of the v0–v2 body"
)]
pub fn encode_share_fetch_request_with_forgotten(
    buf: &mut BytesMut,
    version: i16,
    group_id: &str,
    member_id: &str,
    share_session_epoch: i32,
    max_wait_ms: i32,
    min_bytes: i32,
    max_bytes: i32,
    max_records: i32,
    topics: &[ShareFetchTopic],
    forgotten: &[ShareForgottenTopic],
) -> crate::error::Result<()> {
    encode_share_fetch_request_fields(
        buf,
        version,
        group_id,
        member_id,
        share_session_epoch,
        max_wait_ms,
        min_bytes,
        max_bytes,
        max_records,
        topics,
        forgotten,
        max_records,
        ShareFetchRequestOptions::default(),
    )
}

/// Encode ShareFetch v0–v2 with BatchSize.
///
/// BatchSize is JSON `1+` (INT32 after MaxRecords). Kafka 4.1.0 JSON has no
/// default; generated Java int32 default is `0`. [`encode_share_fetch_request`]
/// still writes BatchSize as MaxRecords. v0 omits the field even when the body
/// is non-zero; decode fills `0`. ForgottenTopicsData stays empty on this
/// helper. This is not MaxRecords, not MaxBytes, not v0 PartitionMaxBytes, and
/// not response AcquisitionLockTimeoutMs.
#[expect(
    clippy::too_many_arguments,
    reason = "ShareFetch BatchSize is encoded with the rest of the v0–v2 body"
)]
pub fn encode_share_fetch_request_with_batch_size(
    buf: &mut BytesMut,
    version: i16,
    group_id: &str,
    member_id: &str,
    share_session_epoch: i32,
    max_wait_ms: i32,
    min_bytes: i32,
    max_bytes: i32,
    max_records: i32,
    topics: &[ShareFetchTopic],
    batch_size: i32,
) -> crate::error::Result<()> {
    encode_share_fetch_request_fields(
        buf,
        version,
        group_id,
        member_id,
        share_session_epoch,
        max_wait_ms,
        min_bytes,
        max_bytes,
        max_records,
        topics,
        &[],
        batch_size,
        ShareFetchRequestOptions::default(),
    )
}

/// Encode ShareFetch with explicit v2 acquire/renew fields and forgotten topics.
/// Existing overloads retain batch-optimized acquire mode and infer Renew from
/// their acknowledgement batches. Non-default acquire mode is omitted on v0/v1,
/// as Apache's schema specifies. Renew on v0/v1 fails before writing bytes.
#[expect(
    clippy::too_many_arguments,
    reason = "ShareFetch fields form one wire request"
)]
pub fn encode_share_fetch_request_with_options(
    buf: &mut BytesMut,
    version: i16,
    group_id: &str,
    member_id: &str,
    share_session_epoch: i32,
    max_wait_ms: i32,
    min_bytes: i32,
    max_bytes: i32,
    max_records: i32,
    topics: &[ShareFetchTopic],
    forgotten: &[ShareForgottenTopic],
    batch_size: i32,
    options: ShareFetchRequestOptions,
) -> Result<()> {
    encode_share_fetch_request_fields(
        buf,
        version,
        group_id,
        member_id,
        share_session_epoch,
        max_wait_ms,
        min_bytes,
        max_bytes,
        max_records,
        topics,
        forgotten,
        batch_size,
        options,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "ShareFetch request body fields are a single wire encode"
)]
fn encode_share_fetch_request_fields(
    buf: &mut BytesMut,
    version: i16,
    group_id: &str,
    member_id: &str,
    share_session_epoch: i32,
    max_wait_ms: i32,
    min_bytes: i32,
    max_bytes: i32,
    max_records: i32,
    topics: &[ShareFetchTopic],
    forgotten: &[ShareForgottenTopic],
    batch_size: i32,
    options: ShareFetchRequestOptions,
) -> crate::error::Result<()> {
    let flexible = share_fetch_flexible(version)?;
    let is_renew_ack = options.is_renew_ack
        || topics.iter().any(|t| {
            t.partitions.iter().any(|p| {
                p.acknowledgements
                    .iter()
                    .any(|b| b.types.contains(&ACK_RENEW))
            })
        });
    check_renew_version(version, is_renew_ack)?;
    buf::put_string(buf, flexible, Some(group_id))?;
    buf::put_string(buf, flexible, Some(member_id))?;
    buf.put_i32(share_session_epoch);
    buf.put_i32(max_wait_ms);
    buf.put_i32(min_bytes);
    buf.put_i32(max_bytes);
    if version >= 1 {
        buf.put_i32(max_records);
        buf.put_i32(batch_size);
    }
    if version >= 2 {
        buf.put_i8(options.acquire_mode);
        buf.put_u8(u8::from(is_renew_ack));
    }
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for t in topics {
        buf.extend_from_slice(&t.topic_id);
        buf::put_array_len(buf, flexible, Some(t.partitions.len()))?;
        for p in &t.partitions {
            buf.put_i32(p.partition);
            if version == 0 {
                buf.put_i32(p.partition_max_bytes);
            }
            encode_ack_batches(buf, &p.acknowledgements)?;
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    buf::put_array_len(buf, flexible, Some(forgotten.len()))?;
    for t in forgotten {
        buf.extend_from_slice(&t.topic_id);
        buf::put_array_len(buf, flexible, Some(t.partitions.len()))?;
        for p in &t.partitions {
            buf.put_i32(*p);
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

/// Decode a ShareFetch request (`version` 0–2):
/// `(group_id, member_id, epoch, max_records, topics, forgotten,
/// batch_size, max_wait_ms, min_bytes, max_bytes)`.
///
/// `max_records` is the v1 MaxRecords field; v0 omits it and decode
/// fills `0`. `batch_size` is the v1 BatchSize field; v0 omits it and
/// decode fills `0`. `partition_max_bytes` is the v0 PartitionMaxBytes field;
/// v1 omits it and decode fills `0`. ForgottenTopicsData is JSON `0+`
/// (on the wire for every spoken version). MaxWaitMs is JSON `0+` (INT32
/// after ShareSessionEpoch; official Java `ShareFetchRequest.maxWait`).
/// MinBytes is JSON `0+` (INT32 after MaxWaitMs; official Java
/// `ShareFetchRequest.minBytes`). MaxBytes is JSON `0+` (INT32 after
/// MinBytes; JSON default `0x7fffffff`; official Java
/// `ShareFetchRequest.maxBytes`).
#[expect(
    clippy::type_complexity,
    reason = "ShareFetch request decode returns group, member, epoch, max records, topics, forgotten, batch size, max wait, min bytes, and max bytes together"
)]
pub fn decode_share_fetch_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(
    String,
    String,
    i32,
    i32,
    Vec<ShareFetchTopic>,
    Vec<ShareForgottenTopic>,
    i32,
    i32,
    i32,
    i32,
)> {
    let (gid, member, epoch, max_records, topics, forgotten, batch_size, wait, min, max, _) =
        decode_share_fetch_request_with_options(buf, version)?;
    Ok((
        gid,
        member,
        epoch,
        max_records,
        topics,
        forgotten,
        batch_size,
        wait,
        min,
        max,
    ))
}

/// Decode all ShareFetch fields, retaining the v2 options. Older versions
/// return default acquire mode 0 and IsRenewAck false.
#[expect(
    clippy::type_complexity,
    reason = "Preserves the existing decoded request tuple plus v2 options"
)]
pub fn decode_share_fetch_request_with_options<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(
    String,
    String,
    i32,
    i32,
    Vec<ShareFetchTopic>,
    Vec<ShareForgottenTopic>,
    i32,
    i32,
    i32,
    i32,
    ShareFetchRequestOptions,
)> {
    let flexible = share_fetch_flexible(version)?;
    let group_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    let member_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    let epoch = buf::get_i32(buf)?;
    let max_wait_ms = buf::get_i32(buf)?;
    let min_bytes = buf::get_i32(buf)?;
    let max_bytes = buf::get_i32(buf)?;
    let (max_records, batch_size) = if version >= 1 {
        (buf::get_i32(buf)?, buf::get_i32(buf)?)
    } else {
        (0, 0)
    };
    let options = if version >= 2 {
        ShareFetchRequestOptions {
            acquire_mode: buf::get_i8(buf)?,
            is_renew_ack: buf::get_bool(buf)?,
        }
    } else {
        ShareFetchRequestOptions::default()
    };
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let topic_id = buf::get_uuid(buf)?;
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let partition = buf::get_i32(buf)?;
            let partition_max_bytes = if version == 0 { buf::get_i32(buf)? } else { 0 };
            let acknowledgements = decode_ack_batches(buf)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            partitions.push(ShareFetchPartition {
                partition,
                partition_max_bytes,
                acknowledgements,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topics.push(ShareFetchTopic {
            topic_id,
            partitions,
        });
    }
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut forgotten_out = Vec::with_capacity(n);
    for _ in 0..n {
        let topic_id = buf::get_uuid(buf)?;
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            partitions.push(buf::get_i32(buf)?);
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        forgotten_out.push(ShareForgottenTopic {
            topic_id,
            partitions,
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((
        group_id,
        member_id,
        epoch,
        max_records,
        topics,
        forgotten_out,
        batch_size,
        max_wait_ms,
        min_bytes,
        max_bytes,
        options,
    ))
}

/// Encode a successful ShareFetch response (`version` 0–2).
///
/// v1 adds AcquisitionLockTimeoutMs after ErrorMessage. v0 omits it.
/// Top-level ErrorCode is 0 on this helper
/// ([`encode_share_fetch_response_with_error_code`] writes a non-zero
/// code).
/// [`ShareFetchedPartition::partition_response`] is Java
/// `ShareFetchResponse.partitionResponse` (PartitionIndex and ErrorCode;
/// crate encode writes CurrentLeader from the partition fields, JSON
/// default 0/0, partition ErrorMessage from the partition fields, JSON
/// default null, and v1 AcquisitionLockTimeoutMs 15000). NodeEndpoints stay
/// empty ([`encode_share_fetch_response_with_endpoints`] writes a non-empty
/// list). NodeEndpoints is JSON `0+` (untagged compact array, not Fetch
/// v16 tagged field 0). CurrentLeader is JSON `0+` (untagged nested
/// `LeaderIdAndEpoch`, not Fetch v12+ tagged field 1). Partition
/// ErrorMessage is JSON `0+` (nullable compact STRING, not the top-level
/// ErrorMessage). AcknowledgeErrorCode is JSON `0+` (not fetch
/// `ErrorCode`). AcknowledgeErrorMessage is JSON `0+` (nullable compact
/// STRING, not fetch `ErrorMessage`). ThrottleTimeMs is JSON `0+`
/// ([`encode_share_fetch_response_with_throttle`]; this helper still
/// writes `0`). Top-level ErrorMessage is JSON `0+` (nullable compact
/// STRING; [`encode_share_fetch_response_with_error_message`]; this helper
/// still writes null). AcquisitionLockTimeoutMs is JSON `1+`
/// ([`encode_share_fetch_response_with_acquisition_lock_timeout`]; this
/// helper still writes 15000 on v1). Top-level ErrorCode is JSON `0+`
/// ([`encode_share_fetch_response_with_error_code`]; this helper still
/// writes `0`). Records is JSON `records` (Kafka 4.0 `nullableVersions`
/// `0+`; Kafka 4.1 `nullableVersions` `0` only). This helper always
/// writes empty as compact non-null (Java `toMessage` /
/// `MemoryRecords.EMPTY`), not null.
pub fn encode_share_fetch_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[ShareFetchedTopic],
) -> crate::error::Result<()> {
    encode_share_fetch_response_with_endpoints(buf, version, topics, &[])
}

/// Encode ShareFetch plus NodeEndpoints.
///
/// NodeEndpoints is JSON `0+` (on the wire for every spoken version).
/// Inner layout matches Produce / Fetch (`NodeId` INT32 + `Host` compact
/// STRING + `Port` INT32 + `Rack` compact nullable STRING + nested tagged
/// fields). [`encode_share_fetch_response`] still writes empty. This is
/// not Fetch v16 tagged field 0. CurrentLeader is JSON `0+` (untagged
/// nested `LeaderIdAndEpoch` from each partition, not Fetch v12+ tagged
/// field 1). Partition ErrorMessage is JSON `0+` (nullable compact STRING
/// from each partition, not the top-level ErrorMessage).
/// AcknowledgeErrorCode is JSON `0+` (from each partition, not fetch
/// `ErrorCode`). AcknowledgeErrorMessage is JSON `0+` (nullable compact
/// STRING from each partition, not fetch `ErrorMessage`). ThrottleTimeMs
/// is JSON `0+` ([`encode_share_fetch_response_with_throttle`]; this
/// helper still writes `0`). Top-level ErrorMessage is JSON `0+`
/// ([`encode_share_fetch_response_with_error_message`]; this helper still
/// writes null).
pub fn encode_share_fetch_response_with_endpoints(
    buf: &mut BytesMut,
    version: i16,
    topics: &[ShareFetchedTopic],
    endpoints: &[NodeEndpoint],
) -> crate::error::Result<()> {
    encode_share_fetch_response_full(buf, version, topics, endpoints, 0, None, 15_000, 0)
}

/// Encode ShareFetch v0–v2 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on every spoken version.
/// [`encode_share_fetch_response`] still writes `0`. NodeEndpoints stay
/// empty on this helper ([`encode_share_fetch_response_with_endpoints`]
/// writes a non-empty list and still writes ThrottleTimeMs `0`). This is
/// not the top-level ErrorMessage and not v1 AcquisitionLockTimeoutMs.
pub fn encode_share_fetch_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    topics: &[ShareFetchedTopic],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    encode_share_fetch_response_full(buf, version, topics, &[], throttle_time_ms, None, 15_000, 0)
}

/// Encode ShareFetch v0–v2 with top-level ErrorMessage.
///
/// ErrorMessage is JSON `0+` (nullable compact STRING on every spoken
/// version). JSON default is null. [`encode_share_fetch_response`] still
/// writes null. ThrottleTimeMs stays `0` and NodeEndpoints stay empty.
/// This is not partition ErrorMessage, not AcknowledgeErrorMessage, and
/// not ShareAcknowledge top-level ErrorMessage. This helper still writes
/// ErrorCode `0`.
pub fn encode_share_fetch_response_with_error_message(
    buf: &mut BytesMut,
    version: i16,
    topics: &[ShareFetchedTopic],
    error_message: Option<&str>,
) -> crate::error::Result<()> {
    encode_share_fetch_response_full(buf, version, topics, &[], 0, error_message, 15_000, 0)
}

/// Encode ShareFetch v0–v2 with AcquisitionLockTimeoutMs.
///
/// AcquisitionLockTimeoutMs is JSON `1+` (INT32 after ErrorMessage). Kafka
/// 4.1.0 JSON has no default; generated Java int32 default is `0`.
/// [`encode_share_fetch_response`] still writes 15000 on v1. v0 omits the field
/// even when the body is non-zero; decode fills `0`. ThrottleTimeMs stays `0`,
/// ErrorMessage stays null, and NodeEndpoints stay empty. Error-path encode
/// still writes `0` (Java `of` last argument). This is not ThrottleTimeMs and
/// not ShareAcknowledge.
pub fn encode_share_fetch_response_with_acquisition_lock_timeout(
    buf: &mut BytesMut,
    version: i16,
    topics: &[ShareFetchedTopic],
    acquisition_lock_timeout_ms: i32,
) -> crate::error::Result<()> {
    encode_share_fetch_response_full(
        buf,
        version,
        topics,
        &[],
        0,
        None,
        acquisition_lock_timeout_ms,
        0,
    )
}

/// Encode ShareFetch v0–v2 with top-level ErrorCode.
///
/// ErrorCode is JSON `0+` (INT16 after ThrottleTimeMs). JSON default is `0`.
/// [`encode_share_fetch_response`] still writes `0`. Decode returns it and does
/// not fail on a non-zero code. ThrottleTimeMs stays `0`, ErrorMessage stays
/// null, NodeEndpoints stay empty, and v1 AcquisitionLockTimeoutMs stays 15000
/// on this helper. [`encode_share_fetch_error`] still writes empty Responses
/// and v1 AcquisitionLockTimeoutMs `0`. This is not partition `ErrorCode` and
/// not ShareAcknowledge ErrorCode.
pub fn encode_share_fetch_response_with_error_code(
    buf: &mut BytesMut,
    version: i16,
    topics: &[ShareFetchedTopic],
    error_code: i16,
) -> crate::error::Result<()> {
    encode_share_fetch_response_full(buf, version, topics, &[], 0, None, 15_000, error_code)
}

#[expect(
    clippy::too_many_arguments,
    reason = "ShareFetch response body fields are a single wire encode"
)]
fn encode_share_fetch_response_full(
    buf: &mut BytesMut,
    version: i16,
    topics: &[ShareFetchedTopic],
    endpoints: &[NodeEndpoint],
    throttle_time_ms: i32,
    error_message: Option<&str>,
    acquisition_lock_timeout_ms: i32,
    error_code: i16,
) -> crate::error::Result<()> {
    let flexible = share_fetch_flexible(version)?;
    let body_start = buf.len();
    let plan = share_fetch_response_plan(version, topics, endpoints, error_message)?;
    reserve_share_body(buf, plan.len);
    let mut staged = plan.staged.into_iter();
    buf.put_i32(throttle_time_ms);
    buf.put_i16(error_code);
    buf::put_string(buf, flexible, error_message)?;
    if version >= 1 {
        buf.put_i32(acquisition_lock_timeout_ms);
    }
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for t in topics {
        buf.extend_from_slice(&t.topic_id);
        buf::put_array_len(buf, flexible, Some(t.partitions.len()))?;
        for p in &t.partitions {
            buf.put_i32(p.partition);
            buf.put_i16(p.error_code);
            buf::put_string(buf, flexible, p.error_message.as_deref())?;
            buf.put_i16(p.acknowledge_error_code);
            buf::put_string(buf, flexible, p.acknowledge_error_message.as_deref())?;
            encode_leader(buf, p.current_leader_id, p.current_leader_epoch);
            let ready = staged.next().flatten();
            let records_len = match ready.as_ref() {
                Some(ready) => ready.len(),
                None => share_uncompressed_records_len(&p.records)?,
            };
            let mark = buf.len();
            if let Err(error) = write_share_records(buf, &p.records, records_len, ready) {
                buf.truncate(mark);
                return Err(error);
            }
            buf::put_array_len(buf, flexible, Some(p.acquired.len()))?;
            for a in &p.acquired {
                buf.put_i64(a.first_offset);
                buf.put_i64(a.last_offset);
                buf.put_i16(a.delivery_count);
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
    }
    crate::protocol::api::put_compact_node_endpoints(buf, endpoints)?;
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    debug_assert_eq!(buf.len().saturating_sub(body_start), plan.len);
    Ok(())
}

struct ShareFetchResponsePlan {
    len: usize,
    /// One entry per partition when any batch is compressed. `None` means the
    /// partition's batches are uncompressed and are encoded into the response.
    staged: Vec<Option<BytesMut>>,
}

fn share_batch_is_compressed(batch: &RecordBatch) -> Result<bool> {
    Ok(!matches!(
        records::Compression::from_attributes(batch.attributes)?,
        records::Compression::None
    ))
}

fn share_uncompressed_batch_len(batch: &RecordBatch) -> Result<usize> {
    records::uncompressed_batch_len(
        &records::BatchHeader {
            base_offset: batch.base_offset,
            partition_leader_epoch: batch.partition_leader_epoch,
            attributes: batch.attributes,
            base_timestamp: batch.base_timestamp,
            max_timestamp: batch.max_timestamp,
            producer_id: batch.producer_id,
            producer_epoch: batch.producer_epoch,
            base_sequence: batch.base_sequence,
            count: buf::i32_from_usize(batch.records.len())?,
        },
        batch.records.iter().map(records::EncodeRecord::from_record),
    )
}

fn share_uncompressed_records_len(batches: &[RecordBatch]) -> Result<usize> {
    let mut total = 0usize;
    for batch in batches {
        total = add_share_len(total, share_uncompressed_batch_len(batch)?)?;
    }
    Ok(total)
}

fn share_records_are_compressed(batches: &[RecordBatch]) -> Result<bool> {
    for batch in batches {
        if share_batch_is_compressed(batch)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn share_response_has_compressed_batch(topics: &[ShareFetchedTopic]) -> Result<bool> {
    for topic in topics {
        for part in &topic.partitions {
            if share_records_are_compressed(&part.records)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn share_bytes_prefix_len(len: usize) -> Result<usize> {
    let encoded = buf::u32_from_usize(len)?
        .checked_add(1)
        .ok_or_else(|| Error::protocol("compact bytes overflow"))?;
    Ok(buf::unsigned_varint_size(encoded))
}

fn share_endpoints_len(endpoints: &[NodeEndpoint]) -> Result<usize> {
    let mut total = share_array_len(endpoints.len())?;
    for endpoint in endpoints {
        total = add_share_len(total, 4)?;
        total = add_share_len(total, share_string_len(&endpoint.host)?)?;
        total = add_share_len(total, 4)?;
        total = add_share_len(total, share_nullable_string_len(endpoint.rack.as_deref())?)?;
        total = add_share_len(total, buf::unsigned_varint_size(0))?;
    }
    Ok(total)
}

fn plan_share_fetch_partition(
    mut total: usize,
    compressed: bool,
    part: &ShareFetchedPartition,
    staged: &mut Vec<Option<BytesMut>>,
) -> Result<usize> {
    total = add_share_len(total, 6)?;
    total = add_share_len(
        total,
        share_nullable_string_len(part.error_message.as_deref())?,
    )?;
    total = add_share_len(total, 2)?;
    total = add_share_len(
        total,
        share_nullable_string_len(part.acknowledge_error_message.as_deref())?,
    )?;
    total = add_share_len(total, 9)?;
    let (records_len, encoded) = if compressed && share_records_are_compressed(&part.records)? {
        let mut encoded = BytesMut::new();
        for batch in &part.records {
            records::encode_record_batch(&mut encoded, batch)?;
        }
        let records_len = encoded.len();
        (records_len, Some(encoded))
    } else {
        (share_uncompressed_records_len(&part.records)?, None)
    };
    if compressed {
        staged.push(encoded);
    }
    total = add_share_len(total, share_bytes_prefix_len(records_len)?)?;
    total = add_share_len(total, records_len)?;
    total = add_share_len(total, share_array_len(part.acquired.len())?)?;
    let mut acquired = 18usize;
    acquired += buf::unsigned_varint_size(0);
    total = add_share_len(
        total,
        acquired
            .checked_mul(part.acquired.len())
            .ok_or_else(|| Error::protocol("share fetch response size overflow"))?,
    )?;
    total = add_share_len(total, buf::unsigned_varint_size(0))?;
    Ok(total)
}

fn share_fetch_response_plan(
    version: i16,
    topics: &[ShareFetchedTopic],
    endpoints: &[NodeEndpoint],
    error_message: Option<&str>,
) -> Result<ShareFetchResponsePlan> {
    let compressed = share_response_has_compressed_batch(topics)?;
    let mut staged = Vec::new();
    let mut total = 6usize;
    total = add_share_len(total, share_nullable_string_len(error_message)?)?;
    if version >= 1 {
        total = add_share_len(total, 4)?;
    }
    total = add_share_len(total, share_array_len(topics.len())?)?;
    for topic in topics {
        total = add_share_len(total, 16)?;
        total = add_share_len(total, share_array_len(topic.partitions.len())?)?;
        for part in &topic.partitions {
            total = plan_share_fetch_partition(total, compressed, part, &mut staged)?;
        }
        total = add_share_len(total, buf::unsigned_varint_size(0))?;
    }
    total = add_share_len(total, share_endpoints_len(endpoints)?)?;
    total = add_share_len(total, buf::unsigned_varint_size(0))?;
    Ok(ShareFetchResponsePlan { len: total, staged })
}

fn write_share_records(
    buf: &mut BytesMut,
    batches: &[RecordBatch],
    records_len: usize,
    ready: Option<BytesMut>,
) -> Result<()> {
    buf::put_unsigned_varint(buf, share_compact_bytes_count(records_len)?);
    let start = buf.len();
    if let Some(ready) = ready {
        buf.extend_from_slice(&ready);
    } else {
        for batch in batches {
            records::encode_record_batch(buf, batch)?;
        }
    }
    if buf.len().saturating_sub(start) != records_len {
        return Err(Error::protocol("share fetch records length mismatch"));
    }
    Ok(())
}

fn share_compact_bytes_count(len: usize) -> Result<u32> {
    buf::u32_from_usize(len)?
        .checked_add(1)
        .ok_or_else(|| Error::protocol("compact bytes overflow"))
}

/// Decode a ShareFetch response (`version` 0–2):
/// `(topics, node_endpoints, throttle_time_ms, error_message,
/// acquisition_lock_timeout_ms, error_code)`.
///
/// NodeEndpoints is JSON `0+` (untagged compact array). ThrottleTimeMs is
/// JSON `0+` (always on the wire). Top-level ErrorMessage is JSON `0+`
/// (nullable compact STRING). AcquisitionLockTimeoutMs is JSON `1+`
/// (INT32 after ErrorMessage). v0 omits it; decode fills `0`. ErrorCode
/// is JSON `0+` (INT16 after ThrottleTimeMs). Decode does not fail on a
/// non-zero top-level ErrorCode; callers decide. Records is JSON
/// `records`. Kafka 4.0 `nullableVersions` is `0+`; Kafka 4.1
/// `nullableVersions` is `0` only (v1 not nullable). Compact null is
/// empty on v0 (Java `recordsOrFail` / `MemoryRecords.EMPTY`). v1 null
/// is [`crate::Error::protocol`] (Java generated `non-nullable field records
/// was serialized as null`). Encode still writes empty, not null.
#[expect(
    clippy::type_complexity,
    reason = "ShareFetch response decode returns topics, node endpoints, throttle, ErrorMessage, AcquisitionLockTimeoutMs, and ErrorCode together"
)]
pub fn decode_share_fetch_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(
    Vec<ShareFetchedTopic>,
    Vec<NodeEndpoint>,
    i32,
    Option<String>,
    i32,
    i16,
)> {
    decode_share_fetch_response_with_limit(
        buf,
        version,
        records::DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES,
    )
}

/// Decode a ShareFetch response with one aggregate logical decoded-byte limit
/// across its batches and partitions. Record storage and batch framing consume
/// this allowance; oversized record counts are rejected before allocation.
/// This bounds retained data, not process RSS or codec scratch memory.
#[expect(
    clippy::type_complexity,
    reason = "Preserves the existing ShareFetch response tuple"
)]
pub fn decode_share_fetch_response_with_limit<B: Buf>(
    buf: &mut B,
    version: i16,
    max_decode_bytes: usize,
) -> Result<(
    Vec<ShareFetchedTopic>,
    Vec<NodeEndpoint>,
    i32,
    Option<String>,
    i32,
    i16,
)> {
    let (reply, _) = decode_share_fetch_response_with_budget(buf, version, max_decode_bytes)?;
    Ok(reply)
}

type ShareFetchDecoded = (
    Vec<ShareFetchedTopic>,
    Vec<NodeEndpoint>,
    i32,
    Option<String>,
    i32,
    i16,
);

/// Internal accounting preserves one allowance across broker responses too.
pub(crate) fn decode_share_fetch_response_with_budget<B: Buf>(
    buf: &mut B,
    version: i16,
    max_decode_bytes: usize,
) -> Result<(ShareFetchDecoded, usize)> {
    let (decoded, used, _spare) =
        decode_share_fetch_response_reusing(buf, version, max_decode_bytes, Vec::new())?;
    Ok((decoded, used))
}

/// Decode a ShareFetch response, refilling `topics` when it already has room.
///
/// An empty topic array leaves `topics` untouched and returns it as the spare
/// so the next response can refill those shells. A non-empty array reuses
/// topic, partition, record-batch, and acquired-range buffers and returns an
/// empty spare. The decoded-byte budget matches
/// [`decode_share_fetch_response_with_budget`].
pub(crate) fn decode_share_fetch_response_reusing<B: Buf>(
    buf: &mut B,
    version: i16,
    max_decode_bytes: usize,
    mut topics: Vec<ShareFetchedTopic>,
) -> Result<(ShareFetchDecoded, usize, Vec<ShareFetchedTopic>)> {
    let mut remaining_decode_bytes =
        max_decode_bytes.min(records::DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES);
    let flexible = share_fetch_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let error_message = buf::get_string(buf, flexible)?;
    let acquisition_lock_timeout_ms = if version >= 1 { buf::get_i32(buf)? } else { 0 };
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    charge_share_storage(
        &mut remaining_decode_bytes,
        n,
        std::mem::size_of::<ShareFetchedTopic>(),
    )?;
    let used = max_decode_bytes.min(records::DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES)
        - remaining_decode_bytes;
    if n == 0 {
        let endpoints = crate::protocol::api::get_compact_node_endpoints(buf)?;
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        return Ok((
            (
                Vec::new(),
                endpoints,
                throttle_time_ms,
                error_message,
                acquisition_lock_timeout_ms,
                error_code,
            ),
            used,
            topics,
        ));
    }
    if topics.len() > n {
        topics.truncate(n);
    }
    reserve_share_slots(&mut topics, n)?;
    for topic_index in 0..n {
        let topic_id = buf::get_uuid(buf)?;
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        charge_share_storage(
            &mut remaining_decode_bytes,
            pn,
            std::mem::size_of::<ShareFetchedPartition>(),
        )?;
        let mut partitions = if topic_index < topics.len() {
            topics
                .get_mut(topic_index)
                .map(|topic| std::mem::take(&mut topic.partitions))
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        if partitions.len() > pn {
            partitions.truncate(pn);
        }
        reserve_share_slots(&mut partitions, pn)?;
        for part_index in 0..pn {
            let (mut records, mut acquired) = if part_index < partitions.len() {
                partitions.get_mut(part_index).map_or_else(
                    || (Vec::new(), Vec::new()),
                    |part| {
                        (
                            std::mem::take(&mut part.records),
                            std::mem::take(&mut part.acquired),
                        )
                    },
                )
            } else {
                (Vec::new(), Vec::new())
            };
            acquired.clear();
            let partition = buf::get_i32(buf)?;
            let error_code = buf::get_i16(buf)?;
            let error_message = buf::get_string(buf, flexible)?;
            let acknowledge_error_code = buf::get_i16(buf)?;
            let acknowledge_error_message = buf::get_string(buf, flexible)?;
            let (current_leader_id, current_leader_epoch) = decode_leader(buf)?;
            let rec_opt = if flexible {
                buf::take_compact_bytes(buf)?
            } else {
                buf::take_classic_bytes(buf)?
            };
            let rec_bytes = match rec_opt {
                Some(b) => b,
                None if version == 0 => Bytes::new(),
                None => {
                    return Err(Error::protocol(
                        "non-nullable field records was serialized as null",
                    ));
                }
            };
            let mut used_batches = 0usize;
            if !rec_bytes.is_empty() {
                let mut rec_buf = rec_bytes;
                reserve_small_share_batch_list(&rec_buf, &mut records, remaining_decode_bytes)?;
                consume_share_batches(
                    &mut rec_buf,
                    &mut remaining_decode_bytes,
                    &mut records,
                    &mut used_batches,
                )?;
            }
            records.truncate(used_batches);
            let an = buf::get_array_len(buf, flexible)?.unwrap_or(0);
            charge_share_storage(
                &mut remaining_decode_bytes,
                an,
                std::mem::size_of::<AcquiredRange>(),
            )?;
            reserve_share_slots(&mut acquired, an)?;
            for _ in 0..an {
                let first_offset = buf::get_i64(buf)?;
                let last_offset = buf::get_i64(buf)?;
                let delivery_count = buf::get_i16(buf)?;
                if flexible {
                    buf::skip_tagged_fields(buf)?;
                }
                acquired.push(AcquiredRange {
                    first_offset,
                    last_offset,
                    delivery_count,
                });
            }
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            let built = ShareFetchedPartition {
                partition,
                error_code,
                error_message,
                acknowledge_error_code,
                acknowledge_error_message,
                current_leader_id,
                current_leader_epoch,
                records,
                acquired,
            };
            if part_index < partitions.len() {
                if let Some(slot) = partitions.get_mut(part_index) {
                    *slot = built;
                }
            } else {
                partitions.push(built);
            }
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        if topic_index < topics.len() {
            if let Some(slot) = topics.get_mut(topic_index) {
                slot.topic_id = topic_id;
                slot.partitions = partitions;
            }
        } else {
            topics.push(ShareFetchedTopic {
                topic_id,
                partitions,
            });
        }
    }
    let endpoints = crate::protocol::api::get_compact_node_endpoints(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((
        (
            topics,
            endpoints,
            throttle_time_ms,
            error_message,
            acquisition_lock_timeout_ms,
            error_code,
        ),
        max_decode_bytes.min(records::DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES)
            - remaining_decode_bytes,
        Vec::new(),
    ))
}

/// Decode framed batches until `budget` input bytes have been consumed.
fn consume_share_batches(
    rec_buf: &mut Bytes,
    remaining_decode_bytes: &mut usize,
    records: &mut Vec<RecordBatch>,
    used_batches: &mut usize,
) -> Result<()> {
    while rec_buf.has_remaining() {
        let count_bytes = rec_buf
            .get(57..61)
            .ok_or_else(|| Error::protocol("truncated ShareFetch record batch"))?;
        let count = i32::from_be_bytes(
            count_bytes
                .try_into()
                .map_err(|_| Error::protocol("short record count"))?,
        );
        let count = usize::try_from(count).map_err(|_| Error::protocol("negative record count"))?;
        if count > *remaining_decode_bytes / std::mem::size_of::<records::Record>().max(1) {
            return Err(Error::protocol("ShareFetch decoded-record budget exceeded"));
        }
        let spare_records = if *used_batches < records.len() {
            records
                .get_mut(*used_batches)
                .map(|batch| std::mem::take(&mut batch.records))
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let batch =
            records::decode_record_batch_reusing(rec_buf, *remaining_decode_bytes, spare_records)?;
        let mut logical_bytes = 61usize;
        for record in &batch.records {
            let offset_delta = i32::try_from(record.offset.saturating_sub(batch.base_offset))
                .map_err(|_| Error::protocol("ShareFetch record offset delta exceeds int32"))?;
            let encoded = usize::try_from(record.size_in_bytes(
                offset_delta,
                record.timestamp.saturating_sub(batch.base_timestamp),
            )?)
            .map_err(|_| Error::protocol("negative decoded record size"))?;
            let header_storage = record
                .headers
                .len()
                .saturating_mul(std::mem::size_of::<records::Header>());
            logical_bytes = logical_bytes.saturating_add(
                encoded
                    .max(std::mem::size_of::<records::Record>())
                    .saturating_add(header_storage),
            );
        }
        *remaining_decode_bytes = remaining_decode_bytes
            .checked_sub(logical_bytes)
            .ok_or_else(|| Error::protocol("ShareFetch decoded-record budget exceeded"))?;
        if *used_batches < records.len() {
            if let Some(slot) = records.get_mut(*used_batches) {
                *slot = batch;
            }
        } else {
            records.push(batch);
        }
        *used_batches = used_batches.saturating_add(1);
    }
    Ok(())
}

fn reserve_small_share_batch_list(
    bytes: &Bytes,
    batches: &mut Vec<RecordBatch>,
    remaining_decode_bytes: usize,
) -> Result<()> {
    let Some(count) = records::small_framed_batch_count(bytes) else {
        return Ok(());
    };
    // A hint must not turn a malformed short record set into a large
    // speculative allocation or change its first decoding error.
    if count <= 256 && count <= remaining_decode_bytes / std::mem::size_of::<RecordBatch>().max(1) {
        reserve_share_slots(batches, count)?;
    }
    Ok(())
}

fn reserve_share_slots<T>(slots: &mut Vec<T>, needed: usize) -> Result<()> {
    if slots.capacity() < needed {
        let extra = needed - slots.len();
        slots
            .try_reserve_exact(extra)
            .map_err(|_| Error::protocol("ShareFetch response reserve"))?;
    }
    Ok(())
}

fn charge_share_storage(remaining: &mut usize, count: usize, width: usize) -> Result<()> {
    let bytes = count
        .checked_mul(width)
        .ok_or_else(|| Error::protocol("ShareFetch storage size overflow"))?;
    *remaining = remaining
        .checked_sub(bytes)
        .ok_or_else(|| Error::protocol("ShareFetch decoded-record budget exceeded"))?;
    Ok(())
}

/// Top-level ShareFetch error (session not found / bad epoch).
///
/// ThrottleTimeMs is the JSON default (`0`). AcquisitionLockTimeoutMs stays `0`
/// on this path (Java `of` last argument), not the success-path 15000.
pub fn encode_share_fetch_error(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
) -> crate::error::Result<()> {
    encode_share_fetch_error_with_throttle(buf, version, error_code, 0)
}

/// Encode a top-level ShareFetch error with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+` (first field). Convenience encode still writes
/// `0`. Empty Responses and NodeEndpoints. ErrorMessage stays null. v1
/// AcquisitionLockTimeoutMs stays `0` (Java `of` last argument), not 15000.
/// Decode returns the top-level ErrorCode and does not fail on a non-zero code.
/// This is not [`encode_share_fetch_response_with_throttle`] and not
/// [`encode_share_fetch_response_with_error_code`].
pub fn encode_share_fetch_error_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = share_fetch_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf.put_i16(error_code);
    buf::put_string(buf, flexible, None)?;
    if version >= 1 {
        buf.put_i32(0);
    }
    buf::put_array_len(buf, flexible, Some(0))?;
    buf::put_array_len(buf, flexible, Some(0))?;
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
