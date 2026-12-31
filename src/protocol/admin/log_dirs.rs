//! Log directory codecs: DescribeLogDirs, AlterReplicaLogDirs and AssignReplicasToDirs.

use std::collections::HashMap;
use std::fmt;

use bytes::{Buf, BufMut, BytesMut};

use crate::error::{Error, Result};
use crate::protocol::buf;

/// One partition in an AssignReplicasToDirs (api 73) request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssignReplicasToDirsPartition {
    /// Partition index.
    pub partition_index: i32,
}

impl AssignReplicasToDirsPartition {
    /// Construct [`Self`].
    pub fn new(partition_index: i32) -> Self {
        Self { partition_index }
    }

    /// Partition index.
    #[must_use]
    pub fn partition_index(&self) -> i32 {
        self.partition_index
    }
}

/// One topic in an AssignReplicasToDirs (api 73) request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssignReplicasToDirsTopic {
    /// Topic id (UUID), or zeros.
    pub topic_id: [u8; 16],
    /// Partitions in this topic.
    pub partitions: Vec<AssignReplicasToDirsPartition>,
}

impl AssignReplicasToDirsTopic {
    /// Construct [`Self`].
    pub fn new(
        topic_id: impl Into<[u8; 16]>,
        partitions: Vec<AssignReplicasToDirsPartition>,
    ) -> Self {
        Self {
            topic_id: topic_id.into(),
            partitions,
        }
    }

    /// Partitions in this topic.
    #[must_use]
    pub fn partitions(&self) -> &[AssignReplicasToDirsPartition] {
        &self.partitions
    }
}

/// One directory in an AssignReplicasToDirs (api 73) request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssignReplicasToDirsDirectory {
    /// Directory or topic UUID.
    pub id: [u8; 16],
    /// Topics in this request or response.
    pub topics: Vec<AssignReplicasToDirsTopic>,
}

impl AssignReplicasToDirsDirectory {
    /// Construct [`Self`].
    pub fn new(id: impl Into<[u8; 16]>, topics: Vec<AssignReplicasToDirsTopic>) -> Self {
        Self {
            id: id.into(),
            topics,
        }
    }

    /// Topics in this directory.
    #[must_use]
    pub fn topics(&self) -> &[AssignReplicasToDirsTopic] {
        &self.topics
    }
}

/// AssignReplicasToDirs (api 73) v0 request body.
///
/// Official Apache JSON (`apiKey: 73`, request `listeners: ["controller"]`,
/// `validVersions: "0"`, `flexibleVersions: "0+"`). Official JSON lists
/// no `errorCodes`. Request has no ErrorCode field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssignReplicasToDirsRequest {
    /// Broker id.
    pub broker_id: i32,
    /// Broker epoch.
    pub broker_epoch: i64,
    /// Log directories.
    pub directories: Vec<AssignReplicasToDirsDirectory>,
}

impl AssignReplicasToDirsRequest {
    /// Java `AssignReplicasToDirsRequest.MAX_ASSIGNMENTS_PER_REQUEST`.
    ///
    /// Chosen so a request with 10 directory IDs still fits in a
    /// single TCP packet (64KB). Encode does not enforce this cap.
    /// This is not [`Self::error_response`].
    pub const MAX_ASSIGNMENTS_PER_REQUEST: i32 = 2250;

    /// Construct [`Self`].
    pub fn new(
        broker_id: i32,
        broker_epoch: i64,
        directories: Vec<AssignReplicasToDirsDirectory>,
    ) -> Self {
        Self {
            broker_id,
            broker_epoch,
            directories,
        }
    }

    /// Broker id.
    #[must_use]
    pub fn broker_id(&self) -> i32 {
        self.broker_id
    }

    /// Broker epoch.
    #[must_use]
    pub fn broker_epoch(&self) -> i64 {
        self.broker_epoch
    }

    /// Log directories.
    #[must_use]
    pub fn directories(&self) -> &[AssignReplicasToDirsDirectory] {
        &self.directories
    }

    /// Java `AssignReplicasToDirsRequest.getErrorResponse`.
    ///
    /// Sets the top-level `ErrorCode`. Directories stay empty (JSON
    /// default). Request BrokerId / BrokerEpoch / Directories are not
    /// copied. ThrottleTimeMs is JSON `0+` (JSON default `0`;
    /// [`AssignReplicasToDirsResponse::new`] fills `0`). Official Java
    /// `getErrorResponse` sets `throttleTimeMs` from the argument. This
    /// is not [`AssignReplicasToDirsResponse::error_counts`] /
    /// PushTelemetry `getErrorResponse`.
    #[must_use]
    pub fn error_response(error_code: i16) -> AssignReplicasToDirsResponse {
        AssignReplicasToDirsResponse::new(error_code, Vec::new())
    }
}

/// One partition in an AssignReplicasToDirs (api 73) response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssignReplicasToDirsResponsePartition {
    /// Partition index.
    pub partition_index: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
}

impl AssignReplicasToDirsResponsePartition {
    /// Construct [`Self`].
    pub fn new(partition_index: i32, error_code: i16) -> Self {
        Self {
            partition_index,
            error_code,
        }
    }

    /// Partition index.
    #[must_use]
    pub fn partition_index(&self) -> i32 {
        self.partition_index
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }
}

/// One topic in an AssignReplicasToDirs (api 73) response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssignReplicasToDirsResponseTopic {
    /// Topic id (UUID), or zeros.
    pub topic_id: [u8; 16],
    /// Partitions in this topic.
    pub partitions: Vec<AssignReplicasToDirsResponsePartition>,
}

impl AssignReplicasToDirsResponseTopic {
    /// Construct [`Self`].
    pub fn new(
        topic_id: impl Into<[u8; 16]>,
        partitions: Vec<AssignReplicasToDirsResponsePartition>,
    ) -> Self {
        Self {
            topic_id: topic_id.into(),
            partitions,
        }
    }

    /// Partitions in this topic.
    #[must_use]
    pub fn partitions(&self) -> &[AssignReplicasToDirsResponsePartition] {
        &self.partitions
    }
}

/// One directory in an AssignReplicasToDirs (api 73) response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssignReplicasToDirsResponseDirectory {
    /// Directory or topic UUID.
    pub id: [u8; 16],
    /// Topics in this request or response.
    pub topics: Vec<AssignReplicasToDirsResponseTopic>,
}

impl AssignReplicasToDirsResponseDirectory {
    /// Construct [`Self`].
    pub fn new(id: impl Into<[u8; 16]>, topics: Vec<AssignReplicasToDirsResponseTopic>) -> Self {
        Self {
            id: id.into(),
            topics,
        }
    }

    /// Topics in this directory.
    #[must_use]
    pub fn topics(&self) -> &[AssignReplicasToDirsResponseTopic] {
        &self.topics
    }
}

/// AssignReplicasToDirs (api 73) v0 response body.
///
/// **ErrorCode is top-level**, after throttle — not a first-directory
/// field and not a first-partition field. Official JSON then lists
/// compact `Directories` with a nested per-partition ErrorCode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssignReplicasToDirsResponse {
    /// AssignReplicasToDirs `ThrottleTimeMs` (JSON `0+`). JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Log directories.
    pub directories: Vec<AssignReplicasToDirsResponseDirectory>,
}

impl AssignReplicasToDirsResponse {
    /// Construct [`Self`].
    pub fn new(error_code: i16, directories: Vec<AssignReplicasToDirsResponseDirectory>) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
            directories,
        }
    }

    /// AssignReplicasToDirs `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Log directories.
    #[must_use]
    pub fn directories(&self) -> &[AssignReplicasToDirsResponseDirectory] {
        &self.directories
    }

    /// Java `AssignReplicasToDirsResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE`. Nested per-partition
    /// codes are not counted (Java `Collections.singletonMap`).
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        HashMap::from([(self.error_code, 1)])
    }
}

/// AssignReplicasToDirs v0 (flexible from v0; KIP-858).
///
/// Official Apache JSON (`apiKey: 73`, request `listeners: ["controller"]`,
/// `validVersions: "0"`, `flexibleVersions: "0+"`). Official JSON lists
/// **no** `errorCodes`. Official Java
/// `AssignReplicasToDirsRequest.getErrorResponse` writes
/// `Errors.forException(e).code()` onto the top-level `ErrorCode`.
/// Official Java `QuorumController.assignReplicasToDirs` is an
/// `appendWriteEvent`; `ControllerWriteEvent.run` throws
/// `ControllerExceptions.newWrongControllerException` (a
/// `NotControllerException`) when the node is not the active
/// controller, which `getErrorResponse` writes as `NOT_CONTROLLER`
/// (41) on the top-level ErrorCode. Official Java
/// `ReplicationControlManager.handleAssignReplicasToDirs` does not
/// write 41 or `NOT_COORDINATOR` (16); handler-observed per-partition
/// codes are `UNKNOWN_TOPIC_ID`, `UNKNOWN_TOPIC_OR_PARTITION`, and
/// `NOT_LEADER_OR_FOLLOWER` (6) when the broker is not a replica.
/// kafka-protocol 0.18.0 (`AssignReplicasToDirsRequest` /
/// `AssignReplicasToDirsResponse`, `VERSIONS` min=0 max=0). This crate
/// targets v0, the version a client encodes (`VERSIONS.max`).
/// Request encode used `features = ["client"]`; response encode used
/// `broker`. Request: `BrokerId` INT32, `BrokerEpoch` INT64, compact
/// `Directories` of `{Id UUID, Topics compact [{TopicId UUID,
/// Partitions compact [{PartitionIndex INT32, tagged}], tagged}],
/// tagged}`, tagged. Response: `ThrottleTimeMs` INT32, top-level
/// `ErrorCode` INT16, compact `Directories` of `{Id UUID, Topics
/// compact [{TopicId UUID, Partitions compact [{PartitionIndex INT32,
/// ErrorCode INT16, tagged}], tagged}], tagged}`, tagged.
/// **ErrorCode is top-level**, after throttle — not a first-directory
/// field (directory `Id` is a UUID) and not a first-partition field.
/// Measured independently from kafka-protocol 0.18.0 (`broker` encodes
/// the response) on leftover-empty fixture throttle `0`, error
/// `NOT_CONTROLLER` (41), empty `Directories`: the top-level ErrorCode
/// is the INT16 at **bytes 4–5**. The leftover-empty body is 8 bytes
/// (throttle + INT16 + compact empty array + tagged), so there is no
/// first-directory ErrorCode and no first-partition ErrorCode and no
/// INT16 at bytes 7–8 (DeleteGroups), 8–9
/// (DescribeShareGroupOffsets), 12–13 (DescribeProducers), or 27–28
/// (DescribeTopicPartitions first-partition). i16=41 hits only at
/// byte 4. A one-directory / one-topic / one-partition fixture still
/// has 41 only at bytes 4–5; the first-partition ErrorCode is at
/// bytes 45–46. This offset happens to match PushTelemetry /
/// GetTelemetrySubscriptions / ListConfigResources / ListGroups
/// top-level INT16; it was measured on this API's official top-level
/// field, not copied. Because 41 is the hop written by
/// `getErrorResponse` on `NotControllerException` and listeners are
/// controller only, this is a controller hop via Metadata
/// `controller_id`. No FindCoordinator, no `key_type`, no
/// partition-leader hop on 6 (6 is a per-partition handler code and
/// is not listed in the official JSON).
pub fn encode_assign_replicas_to_dirs_request(
    buf: &mut BytesMut,
    req: &AssignReplicasToDirsRequest,
) -> crate::error::Result<()> {
    buf.put_i32(req.broker_id);
    buf.put_i64(req.broker_epoch);
    buf::put_array_len(buf, true, Some(req.directories.len()))?;
    for dir in &req.directories {
        buf.extend_from_slice(&dir.id);
        buf::put_array_len(buf, true, Some(dir.topics.len()))?;
        for topic in &dir.topics {
            buf.extend_from_slice(&topic.topic_id);
            buf::put_array_len(buf, true, Some(topic.partitions.len()))?;
            for part in &topic.partitions {
                buf.put_i32(part.partition_index);
                buf::put_empty_tagged_fields(buf);
            }
            buf::put_empty_tagged_fields(buf);
        }
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode an AssignReplicasToDirs request.
pub fn decode_assign_replicas_to_dirs_request<B: Buf>(
    buf: &mut B,
) -> Result<AssignReplicasToDirsRequest> {
    let broker_id = buf::get_i32(buf)?;
    let broker_epoch = buf::get_i64(buf)?;
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut directories = Vec::with_capacity(n);
    for _ in 0..n {
        let id = buf::get_uuid(buf)?;
        let tn = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut topics = Vec::with_capacity(tn);
        for _ in 0..tn {
            let topic_id = buf::get_uuid(buf)?;
            let pn = buf::get_array_len(buf, true)?.unwrap_or(0);
            let mut partitions = Vec::with_capacity(pn);
            for _ in 0..pn {
                let partition_index = buf::get_i32(buf)?;
                buf::skip_tagged_fields(buf)?;
                partitions.push(AssignReplicasToDirsPartition { partition_index });
            }
            buf::skip_tagged_fields(buf)?;
            topics.push(AssignReplicasToDirsTopic {
                topic_id,
                partitions,
            });
        }
        buf::skip_tagged_fields(buf)?;
        directories.push(AssignReplicasToDirsDirectory { id, topics });
    }
    buf::skip_tagged_fields(buf)?;
    Ok(AssignReplicasToDirsRequest {
        broker_id,
        broker_epoch,
        directories,
    })
}

/// Encode an AssignReplicasToDirs response.
///
/// ThrottleTimeMs is JSON `0+` (from [`AssignReplicasToDirsResponse::throttle_time_ms`];
/// JSON default `0`).
pub fn encode_assign_replicas_to_dirs_response(
    buf: &mut BytesMut,
    resp: &AssignReplicasToDirsResponse,
) -> crate::error::Result<()> {
    buf.put_i32(resp.throttle_time_ms);
    buf.put_i16(resp.error_code);
    buf::put_array_len(buf, true, Some(resp.directories.len()))?;
    for dir in &resp.directories {
        buf.extend_from_slice(&dir.id);
        buf::put_array_len(buf, true, Some(dir.topics.len()))?;
        for topic in &dir.topics {
            buf.extend_from_slice(&topic.topic_id);
            buf::put_array_len(buf, true, Some(topic.partitions.len()))?;
            for part in &topic.partitions {
                buf.put_i32(part.partition_index);
                buf.put_i16(part.error_code);
                buf::put_empty_tagged_fields(buf);
            }
            buf::put_empty_tagged_fields(buf);
        }
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode an AssignReplicasToDirs response.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire).
pub fn decode_assign_replicas_to_dirs_response<B: Buf>(
    buf: &mut B,
) -> Result<AssignReplicasToDirsResponse> {
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut directories = Vec::with_capacity(n);
    for _ in 0..n {
        let id = buf::get_uuid(buf)?;
        let tn = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut topics = Vec::with_capacity(tn);
        for _ in 0..tn {
            let topic_id = buf::get_uuid(buf)?;
            let pn = buf::get_array_len(buf, true)?.unwrap_or(0);
            let mut partitions = Vec::with_capacity(pn);
            for _ in 0..pn {
                let partition_index = buf::get_i32(buf)?;
                let error_code = buf::get_i16(buf)?;
                buf::skip_tagged_fields(buf)?;
                partitions.push(AssignReplicasToDirsResponsePartition {
                    partition_index,
                    error_code,
                });
            }
            buf::skip_tagged_fields(buf)?;
            topics.push(AssignReplicasToDirsResponseTopic {
                topic_id,
                partitions,
            });
        }
        buf::skip_tagged_fields(buf)?;
        directories.push(AssignReplicasToDirsResponseDirectory { id, topics });
    }
    buf::skip_tagged_fields(buf)?;
    Ok(AssignReplicasToDirsResponse {
        throttle_time_ms,
        error_code,
        directories,
    })
}

/// One topic in an AlterReplicaLogDirs (api 34) request.
///
/// [`Self::error_result`] is Java `AlterReplicaLogDirsRequest.getErrorResponse`
/// one topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterReplicaLogDirsTopic {
    /// Topic, resource, group, or feature name.
    pub name: String,
    /// Partitions in this topic.
    pub partitions: Vec<i32>,
}

impl AlterReplicaLogDirsTopic {
    /// Construct [`Self`].
    pub fn new(name: impl Into<String>, partitions: Vec<i32>) -> Self {
        Self {
            name: name.into(),
            partitions,
        }
    }

    /// Topic name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Partitions in this topic.
    #[must_use]
    pub fn partitions(&self) -> &[i32] {
        &self.partitions
    }

    /// Java `AlterReplicaLogDirsRequest.getErrorResponse` one topic.
    ///
    /// Each partition is [`AlterReplicaLogDirsResponsePartition::new`].
    /// Throttle on the response is the JSON default (`0`).
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> AlterReplicaLogDirsResponseTopic {
        AlterReplicaLogDirsResponseTopic::new(
            self.name.clone(),
            self.partitions
                .iter()
                .map(|&p| AlterReplicaLogDirsResponsePartition::new(p, error_code))
                .collect(),
        )
    }
}

/// One directory in an AlterReplicaLogDirs (api 34) request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterReplicaLogDirsDirectory {
    /// Log directory path.
    pub path: String,
    /// Topics in this request or response.
    pub topics: Vec<AlterReplicaLogDirsTopic>,
}

impl AlterReplicaLogDirsDirectory {
    /// Construct [`Self`].
    pub fn new(path: impl Into<String>, topics: Vec<AlterReplicaLogDirsTopic>) -> Self {
        Self {
            path: path.into(),
            topics,
        }
    }

    /// Log directory path.
    #[must_use]
    pub fn path(&self) -> &str {
        self.path.as_str()
    }

    /// Topics in this directory.
    #[must_use]
    pub fn topics(&self) -> &[AlterReplicaLogDirsTopic] {
        &self.topics
    }
}

/// AlterReplicaLogDirs (api 34) v1–v2 request body.
///
/// Official Apache JSON (`apiKey: 34`, request `listeners: ["broker"]`,
/// `validVersions: "1-2"`, `flexibleVersions: "2+"`). Official JSON lists
/// no `errorCodes`. Request has no ErrorCode field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterReplicaLogDirsRequest {
    /// Log directories in this request.
    pub dirs: Vec<AlterReplicaLogDirsDirectory>,
}

impl AlterReplicaLogDirsRequest {
    /// Construct [`Self`].
    pub fn new(dirs: Vec<AlterReplicaLogDirsDirectory>) -> Self {
        Self { dirs }
    }

    /// Log directories in this request.
    #[must_use]
    pub fn dirs(&self) -> &[AlterReplicaLogDirsDirectory] {
        &self.dirs
    }

    /// Java `AlterReplicaLogDirsRequest.getErrorResponse`.
    ///
    /// Flattens each directory's topics (Java `dirs().stream().flatMap`).
    /// Throttle on the response is the JSON default (`0`).
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> AlterReplicaLogDirsResponse {
        AlterReplicaLogDirsResponse::new(
            self.dirs
                .iter()
                .flat_map(|d| d.topics.iter().map(|t| t.error_result(error_code)))
                .collect(),
        )
    }

    /// Java `AlterReplicaLogDirsRequest.partitionDirs`.
    ///
    /// Each `(topic, partition)` maps to that directory's path. A later
    /// directory overwrites an earlier one for the same pair (Java
    /// `HashMap.put`).
    #[must_use]
    pub fn partition_dirs(&self) -> HashMap<(String, i32), String> {
        let mut scratch: HashMap<&str, HashMap<i32, &str>> = HashMap::new();
        for dir in &self.dirs {
            for topic in &dir.topics {
                let parts = scratch.entry(topic.name.as_str()).or_default();
                for &partition in &topic.partitions {
                    let _prev = parts.insert(partition, dir.path.as_str());
                }
            }
        }
        let mut result = HashMap::new();
        for (topic, parts) in scratch {
            for (partition, path) in parts {
                let _prev = result.insert((topic.to_owned(), partition), path.to_owned());
            }
        }
        result
    }
}

/// One partition in an AlterReplicaLogDirs (api 34) response.
///
/// [`Self::new`] is Java `AlterReplicaLogDirsRequest.getErrorResponse`
/// partition body (`PartitionIndex` / `ErrorCode`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterReplicaLogDirsResponsePartition {
    /// Partition index.
    pub partition_index: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
}

impl AlterReplicaLogDirsResponsePartition {
    /// Java `AlterReplicaLogDirsRequest.getErrorResponse` partition body.
    pub fn new(partition_index: i32, error_code: i16) -> Self {
        Self {
            partition_index,
            error_code,
        }
    }

    /// Partition index.
    #[must_use]
    pub fn partition_index(&self) -> i32 {
        self.partition_index
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }
}

/// One topic in an AlterReplicaLogDirs (api 34) response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterReplicaLogDirsResponseTopic {
    /// Topic name.
    pub topic_name: String,
    /// Partitions in this topic.
    pub partitions: Vec<AlterReplicaLogDirsResponsePartition>,
}

impl AlterReplicaLogDirsResponseTopic {
    /// Construct [`Self`].
    pub fn new(
        topic_name: impl Into<String>,
        partitions: Vec<AlterReplicaLogDirsResponsePartition>,
    ) -> Self {
        Self {
            topic_name: topic_name.into(),
            partitions,
        }
    }

    /// Topic name.
    #[must_use]
    pub fn topic_name(&self) -> &str {
        self.topic_name.as_str()
    }

    /// Partitions in this topic.
    #[must_use]
    pub fn partitions(&self) -> &[AlterReplicaLogDirsResponsePartition] {
        &self.partitions
    }
}

/// AlterReplicaLogDirs (api 34) v1–v2 response body.
///
/// **ErrorCode is first-partition**, not top-level and not a
/// first-directory field. Official JSON has no top-level ErrorCode;
/// throttle is followed by compact `Results` of `{TopicName,
/// Partitions of {PartitionIndex, ErrorCode}}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterReplicaLogDirsResponse {
    /// AlterReplicaLogDirs `ThrottleTimeMs` (JSON `0+`). JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Per-item results.
    pub results: Vec<AlterReplicaLogDirsResponseTopic>,
}

impl AlterReplicaLogDirsResponse {
    /// Construct [`Self`].
    pub fn new(results: Vec<AlterReplicaLogDirsResponseTopic>) -> Self {
        Self {
            throttle_time_ms: 0,
            results,
        }
    }

    /// AlterReplicaLogDirs `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
    }

    /// Java `AlterReplicaLogDirsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 1
    }

    /// Per-item results.
    #[must_use]
    pub fn results(&self) -> &[AlterReplicaLogDirsResponseTopic] {
        &self.results
    }

    /// Java `AlterReplicaLogDirsResponse.errorCounts`.
    ///
    /// Counts partition-level error codes (including `NONE`). Official
    /// JSON has no top-level `errorCode`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for topic in &self.results {
            for partition in &topic.partitions {
                let count = counts.entry(partition.error_code).or_insert(0);
                *count += 1;
            }
        }
        counts
    }
}

/// `true` when AlterReplicaLogDirs `version` is flexible.
///
/// v1 is classic. v2 is the first flexible version. Kafka 4.0
/// `validVersions` is `1-2` (v0 removed). This crate speaks 1–2.
/// v0 and v3+ are not spoken.
fn alter_replica_log_dirs_flexible(version: i16) -> Result<bool> {
    match version {
        1 => Ok(false),
        2 => Ok(true),
        other => Err(Error::protocol(format!(
            "AlterReplicaLogDirs version {other} is not implemented"
        ))),
    }
}

/// AlterReplicaLogDirs v1–2 (classic at v1; flexible from v2; KIP-113).
///
/// Official Apache JSON (`apiKey: 34`, request `listeners: ["broker"]`,
/// `validVersions: "1-2"`, `flexibleVersions: "2+"`). Official JSON lists
/// **no** `errorCodes`. Official Java
/// `AlterReplicaLogDirsRequest.getErrorResponse` writes
/// `Errors.forException(e).code()` onto each **partition** ErrorCode
/// (no top-level field). Official Java
/// `KafkaApis.handleAlterReplicaLogDirsRequest` answers from the
/// connected broker (`replicaManager.alterReplicaLogDirs`); it does
/// not look up a controller or a coordinator. Auth failure uses
/// `getErrorResponse` with `CLUSTER_AUTHORIZATION_FAILED` (31).
/// Official `ReplicaManager.alterReplicaLogDirs` handler-observed
/// codes: `INVALID_TOPIC_EXCEPTION` (17) on a too-long topic name,
/// `KAFKA_STORAGE_ERROR` (56) when the destination dir or partition
/// is offline, `INVALID_REPLICA_ASSIGNMENT` (39) when the dir is
/// cordoned, `LOG_DIR_NOT_FOUND` (57), `REPLICA_NOT_AVAILABLE` (9)
/// when `getPartitionOrException` throws
/// `NotLeaderOrFollowerException` (retained as 9 for compatibility;
/// 6 is **not** written). `NOT_COORDINATOR` (16) is **not** listed.
/// `NOT_CONTROLLER` (41) is **not** listed. kafka-protocol 0.18.0
/// (`AlterReplicaLogDirsRequest` / `AlterReplicaLogDirsResponse`,
/// `VERSIONS` min=1 max=2). Kafka 4.0 max is 2; this crate speaks 1–2.
/// v0 was removed in Kafka 4.0. v3+ is not spoken. Request encode
/// used `features = ["client"]`; response encode used `broker`. Same
/// fields on v1 and v2. Request: `Dirs` of `{Path STRING, Topics
/// [{Name STRING, Partitions INT32[], tagged (v2+)}], tagged (v2+)}`,
/// tagged (v2+). Response: `ThrottleTimeMs` INT32, `Results` of
/// `{TopicName STRING, Partitions [{PartitionIndex INT32, ErrorCode
/// INT16, tagged (v2+)}], tagged (v2+)}`, tagged (v2+).
/// **ErrorCode is first-partition**, after throttle, results length,
/// topic name, partitions length, and PartitionIndex — not a
/// top-level field and not a first-directory field (request
/// directories are paths; the response has no directory array).
/// Measured independently from kafka-protocol 0.18.0 (`broker`
/// encodes the response) on leftover-empty fixture throttle `0`,
/// empty `Results` at **v2**: the leftover-empty body is **6 bytes**
/// (throttle + compact empty array + tagged) and has **no
/// ErrorCode**. On leftover-empty fixture topic `"t"` partition `0`,
/// error `CLUSTER_AUTHORIZATION_FAILED` (31) at **v2**: the
/// first-partition ErrorCode is the INT16 at **bytes 12–13**. Classic
/// **v1** places that ErrorCode later (bytes 19–20 on the same
/// fixture). i16=31 hits only at byte 12 on v2. There is no top-level
/// ErrorCode and no INT16 at bytes 4–5 (AssignReplicasToDirs /
/// PushTelemetry / GetTelemetrySubscriptions / ListConfigResources),
/// 5–6 (DescribeTopicPartitions / ShareGroupDescribe), 7–8
/// (DeleteGroups), 8–9 (DescribeShareGroupOffsets), 27–28
/// (DescribeTopicPartitions first-partition), or 45–46
/// (AssignReplicasToDirs first-partition). This offset happens to
/// match DescribeProducers first-partition INT16; it was measured
/// on this API's official first-partition field, not copied.
/// Because 41 is not listed, 16 is not listed, and 6 is converted
/// to 9 as a per-partition handler code (not a client hop), this is
/// broker-only: no FindCoordinator, no `key_type`, no controller
/// hop, no partition-leader hop.
pub fn encode_alter_replica_log_dirs_request(
    buf: &mut BytesMut,
    version: i16,
    req: &AlterReplicaLogDirsRequest,
) -> crate::error::Result<()> {
    let dirs = &req.dirs;
    let flexible = alter_replica_log_dirs_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(dirs.len()))?;
    for directory in dirs {
        buf::put_string(buf, flexible, Some(&directory.path))?;
        let topics = &directory.topics;
        buf::put_array_len(buf, flexible, Some(topics.len()))?;
        for topic in topics {
            buf::put_string(buf, flexible, Some(&topic.name))?;
            let partitions = &topic.partitions;
            buf::put_array_len(buf, flexible, Some(partitions.len()))?;
            for part in partitions {
                buf.put_i32(*part);
            }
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

/// Decode an AlterReplicaLogDirs request.
pub fn decode_alter_replica_log_dirs_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<AlterReplicaLogDirsRequest> {
    let flexible = alter_replica_log_dirs_flexible(version)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut dirs = Vec::with_capacity(n);
    for _ in 0..n {
        let path = buf::get_string(buf, flexible)?.unwrap_or_default();
        let tn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut topics = Vec::with_capacity(tn);
        for _ in 0..tn {
            let name = buf::get_string(buf, flexible)?.unwrap_or_default();
            let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
            let mut partitions = Vec::with_capacity(pn);
            for _ in 0..pn {
                partitions.push(buf::get_i32(buf)?);
            }
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            topics.push(AlterReplicaLogDirsTopic { name, partitions });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        dirs.push(AlterReplicaLogDirsDirectory { path, topics });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(AlterReplicaLogDirsRequest { dirs })
}

/// Encode an AlterReplicaLogDirs response (v1–2).
///
/// ThrottleTimeMs is JSON `0+` (from [`AlterReplicaLogDirsResponse::throttle_time_ms`];
/// JSON default `0`). KIP-219 only changes
/// [`AlterReplicaLogDirsResponse::should_client_throttle`] (v1+).
pub fn encode_alter_replica_log_dirs_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &AlterReplicaLogDirsResponse,
) -> crate::error::Result<()> {
    let flexible = alter_replica_log_dirs_flexible(version)?;
    buf.put_i32(resp.throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(resp.results.len()))?;
    for topic in &resp.results {
        buf::put_string(buf, flexible, Some(&topic.topic_name))?;
        buf::put_array_len(buf, flexible, Some(topic.partitions.len()))?;
        for part in &topic.partitions {
            buf.put_i32(part.partition_index);
            buf.put_i16(part.error_code);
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

/// Decode an AlterReplicaLogDirs response.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire for spoken v1–v2).
pub fn decode_alter_replica_log_dirs_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<AlterReplicaLogDirsResponse> {
    let flexible = alter_replica_log_dirs_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut results = Vec::with_capacity(n);
    for _ in 0..n {
        let topic_name = buf::get_string(buf, flexible)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let partition_index = buf::get_i32(buf)?;
            let error_code = buf::get_i16(buf)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            partitions.push(AlterReplicaLogDirsResponsePartition {
                partition_index,
                error_code,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        results.push(AlterReplicaLogDirsResponseTopic {
            topic_name,
            partitions,
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(AlterReplicaLogDirsResponse {
        throttle_time_ms,
        results,
    })
}

/// One topic in a DescribeLogDirs (api 35) request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribableLogDirTopic {
    /// Topic, resource, group, or feature name.
    pub name: String,
    /// Partitions in this topic.
    pub partitions: Vec<i32>,
}

impl DescribableLogDirTopic {
    /// Construct [`Self`].
    pub fn new(name: impl Into<String>, partitions: Vec<i32>) -> Self {
        Self {
            name: name.into(),
            partitions,
        }
    }
}

/// DescribeLogDirs (api 35) v1–v4 request body.
///
/// Official Apache JSON (`apiKey: 35`, request `listeners: ["broker"]`,
/// `validVersions: "1-4"`, `flexibleVersions: "2+"`). Official JSON
/// lists no `errorCodes`. Request has no ErrorCode field. `Topics` is
/// nullable: null means all topics. v5 is a named STATUS hole and is
/// not spoken.
/// [`Self::is_all_topic_partitions`] is Java
/// `DescribeLogDirsRequest.isAllTopicPartitions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeLogDirsRequest {
    /// Topics in this request or response.
    pub topics: Option<Vec<DescribableLogDirTopic>>,
}

impl DescribeLogDirsRequest {
    /// Construct [`Self`].
    pub fn new(topics: Option<Vec<DescribableLogDirTopic>>) -> Self {
        Self { topics }
    }

    /// Java `DescribeLogDirsRequest.isAllTopicPartitions`.
    ///
    /// Null `Topics` means every topic-partition. An empty list is not
    /// all topics.
    #[must_use]
    pub fn is_all_topic_partitions(&self) -> bool {
        self.topics.is_none()
    }

    /// Java `DescribeLogDirsRequest.getErrorResponse`.
    ///
    /// Sets the top-level `ErrorCode`. Results stay empty (JSON
    /// default). Request Topics are not copied. ThrottleTimeMs is JSON
    /// `0+` (JSON default `0`; [`DescribeLogDirsResponse::new`] fills
    /// `0`). Official Java `getErrorResponse` sets `throttleTimeMs` from
    /// the argument. Encode omits ErrorCode below v3 (KIP-784; decode
    /// fills `0`). This is not [`Self::is_all_topic_partitions`] /
    /// [`DescribeLogDirsResponse::error_counts`] / AssignReplicasToDirs
    /// `getErrorResponse`.
    #[must_use]
    pub fn error_response(error_code: i16) -> DescribeLogDirsResponse {
        DescribeLogDirsResponse::new(error_code, Vec::new())
    }
}

/// Java `DescribeLogDirsResponse.UNKNOWN_VOLUME_BYTES` (`-1`).
pub const UNKNOWN_VOLUME_BYTES: i64 = -1;

/// Java `DescribeLogDirsResponse.INVALID_OFFSET_LAG` (`-1`).
pub const INVALID_OFFSET_LAG: i64 = -1;

/// One partition in a DescribeLogDirs (api 35) response.
///
/// Java `ReplicaInfo`. Official JSON has no partition ErrorCode. Fields
/// are PartitionIndex, PartitionSize, OffsetLag, IsFutureKey.
///
/// [`std::fmt::Display`] is Java `ReplicaInfo.toString` (no partition index; that
/// is the `replicaInfos` map key).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeLogDirsPartition {
    /// Partition index.
    pub partition_index: i32,
    /// Partition log size in bytes.
    pub partition_size: i64,
    /// Offset lag on this replica.
    pub offset_lag: i64,
    /// When true, this replica is a future log directory.
    pub is_future_key: bool,
}

impl DescribeLogDirsPartition {
    /// Construct [`Self`].
    pub fn new(
        partition_index: i32,
        partition_size: i64,
        offset_lag: i64,
        is_future_key: bool,
    ) -> Self {
        Self {
            partition_index,
            partition_size,
            offset_lag,
            is_future_key,
        }
    }

    /// Partition index.
    #[must_use]
    pub fn partition_index(&self) -> i32 {
        self.partition_index
    }

    /// Java `ReplicaInfo.size`.
    #[must_use]
    pub fn size(&self) -> i64 {
        self.partition_size
    }

    /// Java `ReplicaInfo.offsetLag`.
    #[must_use]
    pub fn offset_lag(&self) -> i64 {
        self.offset_lag
    }

    /// Java `ReplicaInfo.isFuture`.
    #[must_use]
    pub fn is_future(&self) -> bool {
        self.is_future_key
    }
}

impl fmt::Display for DescribeLogDirsPartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ReplicaInfo(size=")?;
        write!(f, "{}", self.size())?;
        f.write_str(", offsetLag=")?;
        write!(f, "{}", self.offset_lag())?;
        f.write_str(", isFuture=")?;
        write!(f, "{}", self.is_future())?;
        f.write_str(")")
    }
}

/// One topic in a DescribeLogDirs (api 35) response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeLogDirsTopic {
    /// Topic, resource, group, or feature name.
    pub name: String,
    /// Partitions in this topic.
    pub partitions: Vec<DescribeLogDirsPartition>,
}

impl DescribeLogDirsTopic {
    /// Construct [`Self`].
    pub fn new(name: impl Into<String>, partitions: Vec<DescribeLogDirsPartition>) -> Self {
        Self {
            name: name.into(),
            partitions,
        }
    }

    /// Topic name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Per-partition replica info in this directory.
    #[must_use]
    pub fn partitions(&self) -> &[DescribeLogDirsPartition] {
        &self.partitions
    }
}

/// One directory in a DescribeLogDirs (api 35) response.
///
/// Java `LogDirDescription`. First-directory ErrorCode is this struct's
/// `error_code`, not a first-partition field. `total_bytes` /
/// `usable_bytes` are v4 (official JSON default `-1`; decode fills `-1`
/// on v1–v3). [`Self::total_bytes`] / [`Self::usable_bytes`] are `None`
/// when the wire value is [`UNKNOWN_VOLUME_BYTES`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeLogDirsResult {
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Log directory path.
    pub log_dir: String,
    /// Topics in this request or response.
    pub topics: Vec<DescribeLogDirsTopic>,
    /// Total bytes on this log directory.
    pub total_bytes: i64,
    /// Usable bytes on this log directory.
    pub usable_bytes: i64,
    /// Whether the broker has cordoned this directory (v5+).
    /// Older versions decode the Apache default `false`.
    pub is_cordoned: bool,
}

impl DescribeLogDirsResult {
    /// Construct [`Self`].
    pub fn new(
        error_code: i16,
        log_dir: impl Into<String>,
        topics: Vec<DescribeLogDirsTopic>,
        total_bytes: i64,
        usable_bytes: i64,
    ) -> Self {
        Self {
            error_code,
            log_dir: log_dir.into(),
            topics,
            total_bytes,
            usable_bytes,
            is_cordoned: false,
        }
    }

    /// Set the v5 cordoned state; older wire versions omit this ignorable field.
    #[must_use]
    pub const fn with_cordoned(mut self, is_cordoned: bool) -> Self {
        self.is_cordoned = is_cordoned;
        self
    }

    /// Java `LogDirDescription.isCordoned` (default `false` on older versions).
    #[must_use]
    pub const fn is_cordoned(&self) -> bool {
        self.is_cordoned
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Log directory path.
    #[must_use]
    pub fn log_dir(&self) -> &str {
        self.log_dir.as_str()
    }

    /// Topics in this log directory.
    #[must_use]
    pub fn topics(&self) -> &[DescribeLogDirsTopic] {
        &self.topics
    }

    /// Java `LogDirDescription.totalBytes` (`None` when [`UNKNOWN_VOLUME_BYTES`]).
    #[must_use]
    pub fn total_bytes(&self) -> Option<i64> {
        (self.total_bytes != UNKNOWN_VOLUME_BYTES).then_some(self.total_bytes)
    }

    /// Java `LogDirDescription.usableBytes` (`None` when [`UNKNOWN_VOLUME_BYTES`]).
    #[must_use]
    pub fn usable_bytes(&self) -> Option<i64> {
        (self.usable_bytes != UNKNOWN_VOLUME_BYTES).then_some(self.usable_bytes)
    }
}

/// DescribeLogDirs (api 35) v1–v5 response body.
///
/// **ErrorCode is top-level**, after throttle. Official JSON adds
/// top-level ErrorCode at versions `3+`. Each result also has a
/// first-directory ErrorCode. There is no first-partition ErrorCode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeLogDirsResponse {
    /// DescribeLogDirs `ThrottleTimeMs` (JSON `0+`). JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Per-item results.
    pub results: Vec<DescribeLogDirsResult>,
}

impl DescribeLogDirsResponse {
    /// Java `DescribeLogDirsResponse.UNKNOWN_VOLUME_BYTES`.
    pub const UNKNOWN_VOLUME_BYTES: i64 = -1;
    /// Java `DescribeLogDirsResponse.INVALID_OFFSET_LAG`.
    pub const INVALID_OFFSET_LAG: i64 = -1;

    /// Construct [`Self`].
    pub fn new(error_code: i16, results: Vec<DescribeLogDirsResult>) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
            results,
        }
    }

    /// DescribeLogDirs `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
    }

    /// Java `DescribeLogDirsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 1
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Per-directory results.
    #[must_use]
    pub fn results(&self) -> &[DescribeLogDirsResult] {
        &self.results
    }

    /// Java `DescribeLogDirsResponse.errorCounts`.
    ///
    /// Counts the top-level `errorCode` (including `NONE`) plus each
    /// directory-level code (including `NONE`). Partition rows are not
    /// counted (Java `results` only).
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        let count = counts.entry(self.error_code).or_insert(0);
        *count += 1;
        for result in &self.results {
            let count = counts.entry(result.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }
}

/// `true` when DescribeLogDirs `version` is flexible.
///
/// v1 is classic. v2–v5 are flexible. Kafka 4.0 `validVersions` is
/// `1-4` (v0 removed). This crate speaks 1–5. v0 and v6+ are not spoken.
/// Kafka 4.3.1 adds IsCordoned at v5; older versions default false.
fn describe_log_dirs_flexible(version: i16) -> Result<bool> {
    match version {
        1 => Ok(false),
        2..=5 => Ok(true),
        other => Err(Error::protocol(format!(
            "DescribeLogDirs version {other} is not implemented"
        ))),
    }
}

/// DescribeLogDirs v1–5 (classic at v1; flexible from v2; KIP-113 /
/// KIP-784 / KIP-827).
///
/// Official Apache JSON (`apiKey: 35`, request `listeners: ["broker"]`,
/// `validVersions: "1-5"`, `flexibleVersions: "2+"`). Official JSON lists
/// **no** `errorCodes`. Official Java `KafkaApis.handleDescribeLogDirsRequest`
/// answers from the connected broker (`replicaManager.describeLogDirs`);
/// it does not look up a controller or a coordinator. Auth failure
/// writes `CLUSTER_AUTHORIZATION_FAILED` (31) onto the **top-level**
/// ErrorCode (KIP-784, v3+). Official `ReplicaManager.describeLogDirs`
/// writes `KAFKA_STORAGE_ERROR` (56) onto a **first-directory**
/// ErrorCode when that dir is offline, or `Errors.forException(t).code()`
/// for other throwables. `NOT_COORDINATOR` (16) is **not** listed.
/// `NOT_CONTROLLER` (41) is **not** listed. `NOT_LEADER_OR_FOLLOWER`
/// (6) is **not** a client hop. Apache Kafka 4.3.1 source and independent
/// Java serializers pin the v5 IsCordoned field. Kafka 4.0–4.2 max is 4;
/// this crate speaks 1–5. v0 was removed in Kafka 4.0. Older versions
/// omit IsCordoned and decode its Apache default false.
/// Request encode used `features = ["client"]`; response encode used
/// `broker`. Request: nullable `Topics` of `{Topic STRING, Partitions
/// INT32[], tagged (v2+)}`, tagged (v2+). Same request fields on
/// v1–v5. Response: `ThrottleTimeMs` INT32, **top-level `ErrorCode`
/// INT16 (v3+)**, `Results` of `{ErrorCode INT16, LogDir STRING,
/// Topics [{Name STRING, Partitions [{PartitionIndex INT32,
/// PartitionSize INT64, OffsetLag INT64, IsFutureKey BOOLEAN, tagged
/// (v2+)}], tagged (v2+)}], TotalBytes INT64 (v4+), UsableBytes INT64
/// (v4+), tagged (v2+)}`, tagged (v2+). v4 directory fields are
/// TotalBytes and UsableBytes (official JSON default `-1`; decode
/// fills `-1` on v1–v3). v1–v2 omit the top-level ErrorCode (decode
/// fills `0`). **ErrorCode is top-level on v3+**, after throttle —
/// not a first-directory field and not a first-partition field.
/// Measured independently from kafka-protocol 0.18.0 (`broker`
/// encodes the response) on leftover-empty fixture throttle `0`,
/// empty `Results`, error `CLUSTER_AUTHORIZATION_FAILED` (31) at
/// **v4**: the leftover-empty body is **8 bytes** (throttle +
/// top-level INT16 + compact empty array + tagged) and the top-level
/// ErrorCode is the INT16 at **bytes 4–5**. i16=31 hits only at byte
/// 4. v3 empty-Results matches v4 (TotalBytes/UsableBytes are
/// per-directory). v2 leftover-empty empty-Results is **6 bytes** and
/// has no top-level ErrorCode. Classic **v1** empty-Results is **8
/// bytes** (throttle + INT32 0) with no ErrorCode. On leftover-empty
/// fixture directory `"/d"` topic `"t"` partition `0`, top-level 31
/// and first-directory 0 at **v4**: the first-directory ErrorCode is
/// the INT16 at **bytes 7–8**. There is no first-partition ErrorCode.
/// Do not assume bytes 4–5 from AssignReplicasToDirs / PushTelemetry /
/// GetTelemetrySubscriptions / ListConfigResources: this offset was
/// measured on this API's official top-level field (versions 3+).
/// Not bytes 5–6 (DescribeTopicPartitions / ShareGroupDescribe), 7–8
/// as the hop/auth code (DeleteGroups after GroupId; 7–8 here is
/// first-directory, not the top-level hop field), 8–9
/// (DescribeShareGroupOffsets), 12–13 (AlterReplicaLogDirs /
/// DescribeProducers first-partition), 27–28, or 45–46. Because 41
/// is not listed, 16 is not listed, and 6 is not a client hop, this
/// is broker-only: no FindCoordinator, no `key_type`, no controller
/// hop, no partition-leader hop.
pub fn encode_describe_log_dirs_request(
    buf: &mut BytesMut,
    version: i16,
    req: &DescribeLogDirsRequest,
) -> crate::error::Result<()> {
    let topics = req.topics.as_deref();
    let flexible = describe_log_dirs_flexible(version)?;
    match topics {
        None => buf::put_array_len(buf, flexible, None)?,
        Some(topics) => {
            buf::put_array_len(buf, flexible, Some(topics.len()))?;
            for topic in topics {
                buf::put_string(buf, flexible, Some(&topic.name))?;
                let partitions = &topic.partitions;
                buf::put_array_len(buf, flexible, Some(partitions.len()))?;
                for part in partitions {
                    buf.put_i32(*part);
                }
                if flexible {
                    buf::put_empty_tagged_fields(buf);
                }
            }
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a DescribeLogDirs request.
pub fn decode_describe_log_dirs_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<DescribeLogDirsRequest> {
    let flexible = describe_log_dirs_flexible(version)?;
    let topics = match buf::get_array_len(buf, flexible)? {
        None => None,
        Some(n) => {
            let mut topics = Vec::with_capacity(n);
            for _ in 0..n {
                let name = buf::get_string(buf, flexible)?.unwrap_or_default();
                let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
                let mut partitions = Vec::with_capacity(pn);
                for _ in 0..pn {
                    partitions.push(buf::get_i32(buf)?);
                }
                if flexible {
                    buf::skip_tagged_fields(buf)?;
                }
                topics.push(DescribableLogDirTopic { name, partitions });
            }
            Some(topics)
        }
    };
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(DescribeLogDirsRequest { topics })
}

/// Encode a DescribeLogDirs response (v1–5). Top-level ErrorCode is
/// v3+. TotalBytes / UsableBytes are v4+; IsCordoned is v5+.
///
/// ThrottleTimeMs is JSON `0+` (from [`DescribeLogDirsResponse::throttle_time_ms`];
/// JSON default `0`). KIP-219 only changes
/// [`DescribeLogDirsResponse::should_client_throttle`] (v1+).
pub fn encode_describe_log_dirs_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &DescribeLogDirsResponse,
) -> crate::error::Result<()> {
    let flexible = describe_log_dirs_flexible(version)?;
    buf.put_i32(resp.throttle_time_ms);
    if version >= 3 {
        buf.put_i16(resp.error_code);
    }
    buf::put_array_len(buf, flexible, Some(resp.results.len()))?;
    for dir in &resp.results {
        buf.put_i16(dir.error_code);
        buf::put_string(buf, flexible, Some(&dir.log_dir))?;
        buf::put_array_len(buf, flexible, Some(dir.topics.len()))?;
        for topic in &dir.topics {
            buf::put_string(buf, flexible, Some(&topic.name))?;
            buf::put_array_len(buf, flexible, Some(topic.partitions.len()))?;
            for part in &topic.partitions {
                buf.put_i32(part.partition_index);
                buf.put_i64(part.partition_size);
                buf.put_i64(part.offset_lag);
                buf.put_u8(u8::from(part.is_future_key));
                if flexible {
                    buf::put_empty_tagged_fields(buf);
                }
            }
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if version >= 4 {
            buf.put_i64(dir.total_bytes);
            buf.put_i64(dir.usable_bytes);
        }
        if version >= 5 {
            buf.put_i8(i8::from(dir.is_cordoned));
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

/// Decode a DescribeLogDirs response.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire for spoken v1–v5).
pub fn decode_describe_log_dirs_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<DescribeLogDirsResponse> {
    let flexible = describe_log_dirs_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = if version >= 3 { buf::get_i16(buf)? } else { 0 };
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut results = Vec::with_capacity(n);
    for _ in 0..n {
        let dir_error = buf::get_i16(buf)?;
        let log_dir = buf::get_string(buf, flexible)?.unwrap_or_default();
        let tn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut topics = Vec::with_capacity(tn);
        for _ in 0..tn {
            let name = buf::get_string(buf, flexible)?.unwrap_or_default();
            let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
            let mut partitions = Vec::with_capacity(pn);
            for _ in 0..pn {
                let partition_index = buf::get_i32(buf)?;
                let partition_size = buf::get_i64(buf)?;
                let offset_lag = buf::get_i64(buf)?;
                let is_future_key = buf::get_bool(buf)?;
                if flexible {
                    buf::skip_tagged_fields(buf)?;
                }
                partitions.push(DescribeLogDirsPartition {
                    partition_index,
                    partition_size,
                    offset_lag,
                    is_future_key,
                });
            }
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            topics.push(DescribeLogDirsTopic { name, partitions });
        }
        let (total_bytes, usable_bytes) = if version >= 4 {
            (buf::get_i64(buf)?, buf::get_i64(buf)?)
        } else {
            (-1, -1)
        };
        let is_cordoned = if version >= 5 {
            buf::get_bool(buf)?
        } else {
            false
        };
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        results.push(DescribeLogDirsResult {
            error_code: dir_error,
            log_dir,
            topics,
            total_bytes,
            usable_bytes,
            is_cordoned,
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(DescribeLogDirsResponse {
        throttle_time_ms,
        error_code,
        results,
    })
}

#[cfg(test)]
mod tests;
