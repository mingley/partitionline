//! Metadata codec.

use super::metadata_legacy;
use super::nodes::Broker;
use super::reserve_additional;
use crate::error::{Error, Result};
use crate::protocol::buf;
use crate::protocol::records::RecordBatch;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::{HashMap, HashSet};
use std::fmt;

/// One partition in a Metadata response.
///
/// [`Self::new`] is Java `MetadataResponse.PartitionMetadata` (Java
/// `TopicPartition` is not stored; callers pass `partitionIndex`.
/// `Optional.empty` leader is [`MetadataResponse::NO_LEADER_ID`];
/// `Optional.empty` epoch is [`RecordBatch::NO_PARTITION_LEADER_EPOCH`]).
/// [`Self::without_leader_epoch`] is Java
/// `MetadataResponse.PartitionMetadata.withoutLeaderEpoch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionMetadata {
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Partition index.
    pub partition_index: i32,
    /// Leader broker id, or [`MetadataResponse::NO_LEADER_ID`].
    pub leader_id: i32,
    /// Leader epoch (v7+), or [`RecordBatch::NO_PARTITION_LEADER_EPOCH`].
    pub leader_epoch: i32,
    /// Replica broker ids.
    pub replica_nodes: Vec<i32>,
    /// In-sync replica broker ids.
    pub isr_nodes: Vec<i32>,
    /// Offline replica broker ids (v5+). Java `offlineReplicas`.
    pub offline_replicas: Vec<i32>,
}

impl PartitionMetadata {
    /// Java `MetadataResponse.PartitionMetadata`.
    ///
    /// Java takes `TopicPartition`; this type stores `partitionIndex` only
    /// (topic name lives on [`TopicMetadata`]). `leaderId` /
    /// `leaderEpoch` `None` is Java `Optional.empty`
    /// ([`MetadataResponse::NO_LEADER_ID`] /
    /// [`RecordBatch::NO_PARTITION_LEADER_EPOCH`]). Encode below v5 omits
    /// `offlineReplicas`; decode fills empty. Encode below v7 omits
    /// `leaderEpoch`; decode fills
    /// [`RecordBatch::NO_PARTITION_LEADER_EPOCH`]. Encode still writes
    /// independently. This crate speaks 1–13. This is not
    /// [`Self::without_leader_epoch`] / [`TopicMetadata::new`] /
    /// [`MetadataResponse::errors`].
    #[must_use]
    pub fn new(
        error_code: i16,
        partition_index: i32,
        leader_id: Option<i32>,
        leader_epoch: Option<i32>,
        replica_nodes: Vec<i32>,
        isr_nodes: Vec<i32>,
        offline_replicas: Vec<i32>,
    ) -> Self {
        Self {
            error_code,
            partition_index,
            leader_id: leader_id.unwrap_or(MetadataResponse::NO_LEADER_ID),
            leader_epoch: leader_epoch.unwrap_or(RecordBatch::NO_PARTITION_LEADER_EPOCH),
            replica_nodes,
            isr_nodes,
            offline_replicas,
        }
    }

    /// Java `MetadataResponse.PartitionMetadata.withoutLeaderEpoch`.
    ///
    /// Sets [`Self::leader_epoch`] to [`RecordBatch::NO_PARTITION_LEADER_EPOCH`]
    /// (Java `Optional.empty`).
    #[must_use]
    pub fn without_leader_epoch(&self) -> Self {
        Self {
            leader_epoch: RecordBatch::NO_PARTITION_LEADER_EPOCH,
            ..self.clone()
        }
    }
}

/// One topic in a Metadata response.
///
/// [`Self::error`] is Java `MetadataRequest.getErrorResponse` one topic
/// (empty Name when the request Name is null, `isInternal` false, empty
/// partitions, JSON default `AUTHORIZED_OPERATIONS_OMITTED`).
/// [`Self::new`] is Java `MetadataResponse.TopicMetadata(Errors, String, boolean, List)`
/// (zero TopicId, JSON default `AUTHORIZED_OPERATIONS_OMITTED`).
/// [`Self::with_topic_id`] is Java
/// `MetadataResponse.TopicMetadata(Errors, String, Uuid, boolean, List, int)`.
/// [`std::fmt::Display`] is Java `MetadataResponse.TopicMetadata.toString`. Nested
/// `PartitionMetadata.toString` uses this topic's name (`null` when
/// [`Self::name`] is `None`) so the crate type does not store a
/// `TopicPartition`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicMetadata {
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Topic name.
    pub name: Option<String>,
    /// Topic id (v10+), or zeros.
    pub topic_id: [u8; 16],
    /// Internal topic (v1+).
    pub is_internal: bool,
    /// Partitions.
    pub partitions: Vec<PartitionMetadata>,
    /// Topic authorized operations (v8+).
    /// [`MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED`] when omitted.
    pub topic_authorized_operations: i32,
}

impl TopicMetadata {
    /// Java `MetadataRequest.getErrorResponse` one topic.
    ///
    /// Name is empty when the request Name is null (Java: the response does
    /// not allow null). `isInternal` is false, partitions are empty, and
    /// `topicAuthorizedOperations` is the JSON default
    /// [`MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED`].
    #[must_use]
    pub fn error(error_code: i16, name: Option<&str>, topic_id: [u8; 16]) -> Self {
        Self {
            error_code,
            name: Some(name.map(str::to_owned).unwrap_or_default()),
            topic_id,
            is_internal: false,
            partitions: Vec::new(),
            topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        }
    }

    /// Java `MetadataResponse.TopicMetadata(Errors, String, boolean, List)`.
    ///
    /// TopicId is zeros (`Uuid.ZERO_UUID`). `authorizedOperations` is
    /// [`MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED`]. Name is the
    /// argument (Java `String` is non-null). The six-argument Java
    /// constructor takes TopicId and authorizedOperations; this helper
    /// is the four-argument overload. Encode still writes independently
    /// (below v8 omits `topicAuthorizedOperations`; decode fills
    /// [`MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED`]; below v10
    /// omits TopicId; decode fills zeros). This crate speaks 1–13. This
    /// is not [`Self::error`] / [`MetadataResponse::errors`] /
    /// [`MetadataRequest::error_response`].
    #[must_use]
    pub fn new(
        error_code: i16,
        topic: impl Into<String>,
        is_internal: bool,
        partitions: Vec<PartitionMetadata>,
    ) -> Self {
        Self::with_topic_id(
            error_code,
            topic,
            [0; 16],
            is_internal,
            partitions,
            MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        )
    }

    /// Java `MetadataResponse.TopicMetadata(Errors, String, Uuid, boolean, List, int)`.
    ///
    /// Sets TopicId and `authorizedOperations` from the arguments. Name is
    /// the argument (Java `String` is non-null). The four-argument Java
    /// constructor is [`Self::new`]. Encode still writes independently
    /// (below v8 omits `topicAuthorizedOperations`; decode fills
    /// [`MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED`]; below v10
    /// omits TopicId; decode fills zeros). This crate speaks 1–13. This
    /// is not [`Self::error`] / [`Self::new`] / [`MetadataResponse::errors`] /
    /// [`MetadataRequest::error_response`].
    #[must_use]
    pub fn with_topic_id(
        error_code: i16,
        topic: impl Into<String>,
        topic_id: [u8; 16],
        is_internal: bool,
        partitions: Vec<PartitionMetadata>,
        topic_authorized_operations: i32,
    ) -> Self {
        Self {
            error_code,
            name: Some(topic.into()),
            topic_id,
            is_internal,
            partitions,
            topic_authorized_operations,
        }
    }
}

fn write_java_uuid_bytes(f: &mut fmt::Formatter<'_>, bytes: &[u8; 16]) -> fmt::Result {
    f.write_str(&base64::Engine::encode(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        bytes.as_slice(),
    ))
}

fn write_java_optional_i32(f: &mut fmt::Formatter<'_>, value: Option<i32>) -> fmt::Result {
    match value {
        None => f.write_str("Optional.empty"),
        Some(n) => write!(f, "Optional[{n}]"),
    }
}

fn write_java_int_csv(f: &mut fmt::Formatter<'_>, ids: &[i32]) -> fmt::Result {
    for (i, id) in ids.iter().enumerate() {
        if i > 0 {
            f.write_str(",")?;
        }
        write!(f, "{id}")?;
    }
    Ok(())
}

fn write_java_partition_metadata(
    f: &mut fmt::Formatter<'_>,
    topic: Option<&str>,
    p: &PartitionMetadata,
) -> fmt::Result {
    f.write_str("PartitionMetadata(error=")?;
    f.write_str(crate::error::for_code(p.error_code))?;
    f.write_str(", partition=")?;
    match topic {
        Some(name) => write!(f, "{name}-{}", p.partition_index)?,
        None => write!(f, "null-{}", p.partition_index)?,
    }
    f.write_str(", leader=")?;
    write_java_optional_i32(f, (p.leader_id >= 0).then_some(p.leader_id))?;
    f.write_str(", leaderEpoch=")?;
    write_java_optional_i32(
        f,
        (p.leader_epoch != RecordBatch::NO_PARTITION_LEADER_EPOCH).then_some(p.leader_epoch),
    )?;
    f.write_str(", replicas=")?;
    write_java_int_csv(f, &p.replica_nodes)?;
    f.write_str(", isr=")?;
    write_java_int_csv(f, &p.isr_nodes)?;
    f.write_str(", offlineReplicas=")?;
    write_java_int_csv(f, &p.offline_replicas)?;
    f.write_str(")")
}

impl fmt::Display for TopicMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TopicMetadata{error=")?;
        f.write_str(crate::error::for_code(self.error_code))?;
        f.write_str(", topic='")?;
        match self.name.as_deref() {
            Some(name) => f.write_str(name)?,
            None => f.write_str("null")?,
        }
        f.write_str("', topicId='")?;
        write_java_uuid_bytes(f, &self.topic_id)?;
        write!(f, "', isInternal={}, partitionMetadata=[", self.is_internal)?;
        for (i, p) in self.partitions.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write_java_partition_metadata(f, self.name.as_deref(), p)?;
        }
        write!(
            f,
            "], authorizedOperations={}}}",
            self.topic_authorized_operations
        )
    }
}

/// Metadata response body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataResponse {
    /// Throttle time (v3+).
    pub throttle_time_ms: i32,
    /// Brokers in the cluster.
    pub brokers: Vec<Broker>,
    /// Cluster id (v2+).
    pub cluster_id: Option<String>,
    /// Controller broker id (v1+), or [`Self::NO_CONTROLLER_ID`].
    pub controller_id: i32,
    /// Topics.
    pub topics: Vec<TopicMetadata>,
    /// Cluster authorized operations (JSON `8-10`; default
    /// [`Self::AUTHORIZED_OPERATIONS_OMITTED`]).
    pub cluster_authorized_operations: i32,
    /// Top-level error (v13+). `0` on v1–v12.
    pub error_code: i16,
}

impl MetadataResponse {
    pub(crate) fn blank() -> Self {
        Self {
            throttle_time_ms: 0,
            brokers: Vec::new(),
            cluster_id: None,
            controller_id: Self::NO_CONTROLLER_ID,
            topics: Vec::new(),
            cluster_authorized_operations: Self::AUTHORIZED_OPERATIONS_OMITTED,
            error_code: 0,
        }
    }

    /// Java `MetadataResponse.NO_CONTROLLER_ID`.
    pub const NO_CONTROLLER_ID: i32 = -1;
    /// Java `MetadataResponse.NO_LEADER_ID`.
    pub const NO_LEADER_ID: i32 = -1;
    /// Java `MetadataResponse.AUTHORIZED_OPERATIONS_OMITTED`.
    pub const AUTHORIZED_OPERATIONS_OMITTED: i32 = i32::MIN;

    /// Java `MetadataResponse.hasReliableLeaderEpochs(short)` (private static).
    /// Public instance `hasReliableLeaderEpochs()` is this check at parse time.
    ///
    /// Prior to Metadata v9 (Kafka 2.4), brokers do not propagate leader epoch
    /// accurately while a reassignment is in progress. Clients must not retain
    /// those epochs for Fetch, ListOffsets, or OffsetsForLeaderEpoch.
    #[must_use]
    pub const fn has_reliable_leader_epochs(version: i16) -> bool {
        version >= 9
    }

    /// Java `MetadataResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 6
    }

    /// Java `MetadataResponse.errors`.
    ///
    /// Topics whose `errorCode` is not `NONE`. Values are Kafka error codes.
    /// Any topic with `name` `None` is Java `IllegalStateException`
    /// (`Use errorsByTopicId() when managing topic using topic id`); use
    /// [`Self::errors_by_topic_id`].
    pub fn errors(&self) -> Result<HashMap<String, i16>> {
        let mut errors = HashMap::new();
        for topic in &self.topics {
            let Some(name) = topic.name.as_ref() else {
                return Err(Error::protocol(
                    "Use errorsByTopicId() when managing topic using topic id",
                ));
            };
            if topic.error_code != 0 {
                let _prev = errors.insert(name.clone(), topic.error_code);
            }
        }
        Ok(errors)
    }

    /// Java `MetadataResponse.errorsByTopicId`.
    ///
    /// Topics whose `errorCode` is not `NONE`, keyed by topic id. Any zero
    /// topic id is Java `IllegalStateException`
    /// (`Use errors() when managing topic using topic name`); use
    /// [`Self::errors`].
    pub fn errors_by_topic_id(&self) -> Result<HashMap<[u8; 16], i16>> {
        let mut errors = HashMap::new();
        for topic in &self.topics {
            if topic.topic_id == [0u8; 16] {
                return Err(Error::protocol(
                    "Use errors() when managing topic using topic name",
                ));
            }
            if topic.error_code != 0 {
                let _prev = errors.insert(topic.topic_id, topic.error_code);
            }
        }
        Ok(errors)
    }

    /// Java `MetadataResponse.topicsByError`.
    ///
    /// Topic names whose `errorCode` matches. Skips `name` `None` (Java
    /// `HashSet` can hold `null`).
    #[must_use]
    pub fn topics_by_error(&self, error_code: i16) -> HashSet<String> {
        self.topics
            .iter()
            .filter(|topic| topic.error_code == error_code)
            .filter_map(|topic| topic.name.clone())
            .collect()
    }

    /// Java `MetadataResponse.errorCounts`.
    ///
    /// Counts topic-level and partition-level error codes (including `NONE`).
    /// Does not include the v13+ top-level [`Self::error_code`].
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for topic in &self.topics {
            for partition in &topic.partitions {
                let count = counts.entry(partition.error_code).or_insert(0);
                *count += 1;
            }
            let count = counts.entry(topic.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }

    /// Java `MetadataResponse.topicAuthorizedOperations`.
    ///
    /// First topic whose `name` matches; `None` when no such topic.
    #[must_use]
    pub fn topic_authorized_operations(&self, topic_name: &str) -> Option<i32> {
        self.topics
            .iter()
            .find(|topic| topic.name.as_deref() == Some(topic_name))
            .map(|topic| topic.topic_authorized_operations)
    }

    /// Java `MetadataResponse.clusterAuthorizedOperations`.
    #[must_use]
    pub fn cluster_authorized_operations(&self) -> i32 {
        self.cluster_authorized_operations
    }

    /// Java `MetadataResponse.brokersById`.
    #[must_use]
    pub fn brokers_by_id(&self) -> HashMap<i32, Broker> {
        self.brokers
            .iter()
            .map(|broker| (broker.node_id, broker.clone()))
            .collect()
    }

    /// Java `MetadataResponse.controller`.
    ///
    /// The broker whose `nodeId` is [`Self::controller_id`], or `None` when
    /// that id is missing (Java returns null). Duplicate ids keep the last
    /// broker, matching [`Self::brokers_by_id`]. Encode still writes
    /// independently. This crate speaks 1–13. This is not
    /// [`Self::brokers_by_id`] / [`Self::NO_CONTROLLER_ID`] /
    /// [`Broker::no_node`].
    #[must_use]
    pub fn controller(&self) -> Option<&Broker> {
        self.brokers
            .iter()
            .rfind(|broker| broker.node_id == self.controller_id)
    }

    /// Fail when the v13+ top-level ErrorCode is non-zero.
    pub(crate) fn check(&self) -> Result<()> {
        if self.error_code == 0 {
            Ok(())
        } else {
            Err(Error::broker(self.error_code, "Metadata"))
        }
    }
}

/// One topic in a Metadata request (v10+ TopicId + nullable Name).
///
/// Java `describeTopics(Collection<String>)` sends [`Self::by_name`]
/// (Name set, TopicId zero). Java `describeTopics(TopicCollection.ofTopicIds)`
/// sends [`Self::by_id`] (Name null, TopicId set).
/// [`Self::convert_from_names`] / [`Self::convert_from_ids`] are Java
/// `MetadataRequest.convertToMetadataRequestTopic` /
/// `convertTopicIdsToMetadataRequestTopic`.
/// [`Self::error_result`] is Java `MetadataRequest.getErrorResponse` one
/// topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataRequestTopic {
    /// Topic name, or `None` when describing by TopicId.
    pub name: Option<String>,
    /// Topic UUID (v10+). Zero when describing by name.
    pub topic_id: [u8; 16],
}

impl MetadataRequestTopic {
    /// Name-based Metadata topic (TopicId zero).
    #[must_use]
    pub fn by_name(name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
            topic_id: [0; 16],
        }
    }

    /// Id-based Metadata topic (Name null). Requires Metadata v12+
    /// (Java `MetadataRequest.Builder`; v10 and v11 must not send TopicId
    /// or a null Name).
    #[must_use]
    pub fn by_id(topic_id: [u8; 16]) -> Self {
        Self {
            name: None,
            topic_id,
        }
    }

    /// Java `MetadataRequest.convertToMetadataRequestTopic`.
    #[must_use]
    pub fn convert_from_names<I>(names: I) -> Vec<Self>
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        names.into_iter().map(Self::by_name).collect()
    }

    /// Java `MetadataRequest.convertTopicIdsToMetadataRequestTopic`.
    #[must_use]
    pub fn convert_from_ids(ids: impl IntoIterator<Item = [u8; 16]>) -> Vec<Self> {
        ids.into_iter().map(Self::by_id).collect()
    }

    /// Java `MetadataRequest.getErrorResponse` one topic.
    ///
    /// Throttle on the response is the JSON default (`0`). Top-level
    /// `ErrorCode` (Metadata v13) is the same `error_code`.
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> TopicMetadata {
        TopicMetadata::error(error_code, self.name.as_deref(), self.topic_id)
    }
}

/// Java `MetadataRequest` helpers.
pub struct MetadataRequest;

impl MetadataRequest {
    /// Java `MetadataRequest.isAllTopics`.
    ///
    /// Null Topics is all topics. An empty Topics list is all topics only on
    /// Metadata v0. Raw v0 encoding is separate from Java's builder policy,
    /// which rejects v0.
    #[must_use]
    pub const fn is_all_topics(version: i16, topics: Option<&[MetadataRequestTopic]>) -> bool {
        match topics {
            None => true,
            Some(topics) => topics.is_empty() && version == 0,
        }
    }

    /// Java `MetadataRequest.Builder.allTopics`.
    ///
    /// Topics is null (all topics). AllowAutoTopicCreation is `true` (JSON
    /// default; Java sets it so v2 and older round-trip consistently).
    /// IncludeTopicAuthorizedOperations and
    /// IncludeClusterAuthorizedOperations stay false. Encode still writes
    /// `allow_auto` independently. This crate speaks 1–13. This is not
    /// [`Self::is_all_topics`] / [`Self::topics`] / [`Self::topic_ids`] /
    /// [`Self::for_topic_ids`] / [`Self::for_topic_names`] /
    /// [`Self::for_topic_names_version`] / [`Self::for_topic_names_range`] /
    /// getErrorResponse / AllowAutoTopicCreation decode.
    #[must_use]
    pub const fn all_topics() -> (Option<&'static [MetadataRequestTopic]>, bool) {
        (None, true)
    }

    /// Java `MetadataRequest.Builder(List<Uuid> topicIds)`.
    ///
    /// `None` is null Topics (all topics). `Some` is
    /// [`MetadataRequestTopic::convert_from_ids`] (Name null).
    /// AllowAutoTopicCreation is `false` (Java: it is impossible to
    /// create a topic by TopicId). Distinct from [`Self::all_topics`],
    /// which is null Topics with AllowAutoTopicCreation `true`.
    /// IncludeTopicAuthorizedOperations and
    /// IncludeClusterAuthorizedOperations stay false. Encode still writes
    /// `allow_auto` independently; `allow_auto` false is rejected below
    /// v4 and a non-zero TopicId is rejected below v12. This crate
    /// speaks 1–13. This is not [`Self::all_topics`] /
    /// [`Self::for_topic_names`] / [`Self::for_topic_names_version`] /
    /// [`Self::for_topic_names_range`] /
    /// [`MetadataRequestTopic::convert_from_ids`] / [`Self::topic_ids`] /
    /// getErrorResponse.
    #[must_use]
    pub fn for_topic_ids(ids: Option<&[[u8; 16]]>) -> (Option<Vec<MetadataRequestTopic>>, bool) {
        (
            ids.map(|ids| MetadataRequestTopic::convert_from_ids(ids.iter().copied())),
            false,
        )
    }

    /// Java `MetadataRequest.Builder(List names, boolean allowAutoTopicCreation)`.
    ///
    /// `None` is null Topics (all topics). `Some` is
    /// [`MetadataRequestTopic::convert_from_names`]. AllowAutoTopicCreation
    /// is the argument. [`Self::all_topics`] is this helper with `None`
    /// and `true`. [`Self::for_topic_ids`] with `None` is this helper
    /// with `None` and `false`. IncludeTopicAuthorizedOperations and
    /// IncludeClusterAuthorizedOperations stay false. Encode still writes
    /// `allow_auto` independently; `allow_auto` false is rejected below
    /// v4. This crate speaks 1–13. This is not [`Self::all_topics`] /
    /// [`Self::for_topic_ids`] / [`Self::for_topic_names_version`] /
    /// [`Self::for_topic_names_range`] /
    /// [`MetadataRequestTopic::convert_from_names`] / getErrorResponse.
    #[must_use]
    pub fn for_topic_names(
        names: Option<&[String]>,
        allow_auto: bool,
    ) -> (Option<Vec<MetadataRequestTopic>>, bool) {
        (
            names.map(|names| MetadataRequestTopic::convert_from_names(names.iter().cloned())),
            allow_auto,
        )
    }

    /// Java `MetadataRequest.Builder(List names, boolean allowAuto, short allowedVersion)`.
    ///
    /// Topics and AllowAutoTopicCreation match [`Self::for_topic_names`].
    /// Oldest and latest allowed versions are both `allowed_version`
    /// (Java `minVersion` / `maxVersion`). This is
    /// [`Self::for_topic_names_range`] with the same version twice.
    /// Distinct from [`Self::for_topic_names`], which uses
    /// `ApiKeys.METADATA.oldestVersion` through `latestVersion`.
    /// IncludeTopicAuthorizedOperations and
    /// IncludeClusterAuthorizedOperations stay false. Encode still writes
    /// independently of this Builder range; `allow_auto` false is
    /// rejected below v4. This crate speaks 1–13. This is not
    /// [`Self::all_topics`] / [`Self::for_topic_ids`] /
    /// [`Self::for_topic_names`] / [`Self::for_topic_names_range`] /
    /// getErrorResponse.
    #[must_use]
    pub fn for_topic_names_version(
        names: Option<&[String]>,
        allow_auto: bool,
        allowed_version: i16,
    ) -> (Option<Vec<MetadataRequestTopic>>, bool, i16, i16) {
        Self::for_topic_names_range(names, allow_auto, allowed_version, allowed_version)
    }

    /// Java `MetadataRequest.Builder(List names, boolean allowAuto, short minVersion, short maxVersion)`.
    ///
    /// Topics and AllowAutoTopicCreation match [`Self::for_topic_names`].
    /// Oldest is `min_version` and latest is `max_version` (Java
    /// `AbstractRequest.Builder`). Distinct from
    /// [`Self::for_topic_names_version`], which pins both to
    /// `allowedVersion`, and from [`Self::for_topic_names`], which uses
    /// `ApiKeys.METADATA.oldestVersion` through `latestVersion`.
    /// IncludeTopicAuthorizedOperations and
    /// IncludeClusterAuthorizedOperations stay false. Encode still writes
    /// independently of this Builder range; `allow_auto` false is
    /// rejected below v4. This crate speaks 1–13. This is not
    /// [`Self::all_topics`] / [`Self::for_topic_ids`] /
    /// [`Self::for_topic_names`] / [`Self::for_topic_names_version`] /
    /// getErrorResponse.
    #[must_use]
    pub fn for_topic_names_range(
        names: Option<&[String]>,
        allow_auto: bool,
        min_version: i16,
        max_version: i16,
    ) -> (Option<Vec<MetadataRequestTopic>>, bool, i16, i16) {
        let (topics, allow_auto) = Self::for_topic_names(names, allow_auto);
        (topics, allow_auto, min_version, max_version)
    }

    /// Java `MetadataRequest.topicIds`.
    ///
    /// Empty when [`Self::is_all_topics`] or below Metadata v10. Otherwise
    /// each request topic's TopicId (zeros when describing by name).
    #[must_use]
    pub fn topic_ids(version: i16, topics: Option<&[MetadataRequestTopic]>) -> Vec<[u8; 16]> {
        if Self::is_all_topics(version, topics) || version < 10 {
            Vec::new()
        } else {
            topics
                .unwrap_or(&[])
                .iter()
                .map(|topic| topic.topic_id)
                .collect()
        }
    }

    /// Java `MetadataRequest.topics`.
    ///
    /// `None` when [`Self::is_all_topics`]. Otherwise each topic Name (`None`
    /// when describing by TopicId).
    #[must_use]
    pub fn topics(
        version: i16,
        topics: Option<&[MetadataRequestTopic]>,
    ) -> Option<Vec<Option<&str>>> {
        if Self::is_all_topics(version, topics) {
            None
        } else {
            Some(
                topics
                    .unwrap_or(&[])
                    .iter()
                    .map(|topic| topic.name.as_deref())
                    .collect(),
            )
        }
    }

    /// Java `MetadataRequest.getErrorResponse`.
    ///
    /// Null Topics is empty Topics (not all-topics). Each request topic is
    /// [`MetadataRequestTopic::error_result`] (null Name becomes empty;
    /// duplicate names are kept). Brokers / ClusterId stay empty;
    /// ControllerId is [`MetadataResponse::NO_CONTROLLER_ID`]. Top-level
    /// ErrorCode (Metadata v13) is the same `error_code`. Throttle is the
    /// JSON default (`0`). ClusterAuthorizedOperations stays the JSON
    /// default ([`MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED`]). Distinct
    /// from [`MetadataRequestTopic::error_result`],
    /// which is one topic. Java constructs
    /// `new MetadataResponse(data, true)`, so `hasReliableLeaderEpochs` is
    /// true even below Metadata v9; this crate does not store that flag on
    /// the body ([`MetadataResponse::has_reliable_leader_epochs`] is the
    /// request version).
    #[must_use]
    pub fn error_response(
        topics: Option<&[MetadataRequestTopic]>,
        error_code: i16,
    ) -> MetadataResponse {
        MetadataResponse {
            throttle_time_ms: 0,
            brokers: Vec::new(),
            cluster_id: None,
            controller_id: MetadataResponse::NO_CONTROLLER_ID,
            topics: topics
                .unwrap_or(&[])
                .iter()
                .map(|topic| topic.error_result(error_code))
                .collect(),
            cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
            error_code,
        }
    }

    /// Java `MetadataRequest.Builder.build`.
    ///
    /// Versions older than 1 are `UnsupportedVersionException`.
    /// `allowAutoTopicCreation` false below v4 is
    /// `UnsupportedVersionException`. A null Name or non-zero TopicId
    /// below v12 is `UnsupportedVersionException`. Null Topics (all
    /// topics) skips the Name / TopicId walk. Encode still writes
    /// independently after this helper. This crate speaks 1–13. This is
    /// not [`Self::all_topics`] / [`Self::for_topic_ids`] /
    /// [`Self::for_topic_names`] / [`Self::for_topic_names_version`] /
    /// [`Self::for_topic_names_range`] / [`Self::error_response`].
    pub fn build(
        version: i16,
        topics: Option<&[MetadataRequestTopic]>,
        allow_auto: bool,
    ) -> Result<()> {
        if version < 1 {
            return Err(Error::Unsupported(
                "MetadataRequest versions older than 1 are not supported.".into(),
            ));
        }
        if !allow_auto && version < 4 {
            return Err(Error::Unsupported(
                "MetadataRequest versions older than 4 don't support the allowAutoTopicCreation field"
                    .into(),
            ));
        }
        if let Some(topics) = topics {
            for t in topics {
                if t.name.is_none() && version < 12 {
                    return Err(Error::Unsupported(format!(
                        "MetadataRequest version {version} does not support null topic names."
                    )));
                }
                if t.topic_id != [0; 16] && version < 12 {
                    return Err(Error::Unsupported(format!(
                        "MetadataRequest version {version} does not support non-zero topic IDs."
                    )));
                }
            }
        }
        Ok(())
    }
}

/// Reject a Metadata v0 name list that [`encode_metadata_request`] would reject.
///
/// Authorization flags stay unset, matching [`encode_metadata_request`].
/// The check does not write a body, so a caller can fail before a round-trip
/// that would close the socket on an encode error.
#[cfg(test)]
pub(crate) fn metadata_v0_names_acceptable(
    topics: Option<&[String]>,
    allow_auto: bool,
) -> crate::error::Result<()> {
    metadata_v0_names_ref(topics, allow_auto)
}

/// [`metadata_v0_names_acceptable`] for topic names the caller already holds.
pub(crate) fn metadata_v0_names_ref<T: AsRef<str>>(
    topics: Option<&[T]>,
    allow_auto: bool,
) -> crate::error::Result<()> {
    metadata_legacy::accept_names(topics, allow_auto)
}

/// Encode Metadata. `topics = None` asks for all topics.
///
/// `IncludeTopicAuthorizedOperations` is false (Java default). Use
/// [`encode_metadata_request_with`] for `DescribeTopicsOptions`.
pub fn encode_metadata_request(
    buf: &mut BytesMut,
    version: i16,
    topics: Option<&[String]>,
    allow_auto: bool,
) -> crate::error::Result<()> {
    encode_metadata_request_with(buf, version, topics, allow_auto, false)
}

/// Encode Metadata with `IncludeTopicAuthorizedOperations` (v8+).
///
/// Below v8 the flag is omitted. Cluster authorized operations stay
/// unset (`false` on v8–v10); use
/// [`encode_metadata_request_topics_with_include_cluster_authorized_operations`]
/// for a non-default `IncludeClusterAuthorizedOperations`. Name-based: v10+
/// sends TopicId zero. For TopicId describes, use
/// [`encode_metadata_request_topics`]. The topic text is written from
/// `topics`; this does not build an owned topic list first.
pub fn encode_metadata_request_with(
    buf: &mut BytesMut,
    version: i16,
    topics: Option<&[String]>,
    allow_auto: bool,
    include_topic_authorized_operations: bool,
) -> crate::error::Result<()> {
    encode_named_metadata_request(
        buf,
        version,
        topics,
        allow_auto,
        include_topic_authorized_operations,
    )
}

pub(super) fn metadata_array_len(flexible: bool, len: Option<usize>) -> Result<usize> {
    match len {
        None => Ok(if flexible {
            buf::unsigned_varint_size(0)
        } else {
            4
        }),
        Some(len) => {
            if flexible {
                let value = buf::u32_from_usize(len)?
                    .checked_add(1)
                    .ok_or_else(|| Error::protocol("compact array overflow"))?;
                Ok(buf::unsigned_varint_size(value))
            } else {
                let _len = buf::i32_from_usize(len)?;
                Ok(4)
            }
        }
    }
}

pub(super) fn metadata_string_len(flexible: bool, value: Option<&str>) -> Result<usize> {
    match value {
        None => Ok(if flexible {
            buf::unsigned_varint_size(0)
        } else {
            2
        }),
        Some(value) => {
            if flexible {
                let encoded = buf::u32_from_usize(value.len())?
                    .checked_add(1)
                    .ok_or_else(|| Error::protocol("compact string overflow"))?;
                Ok(buf::unsigned_varint_size(encoded).saturating_add(value.len()))
            } else {
                let _len = buf::i16_from_usize(value.len())?;
                Ok(2usize.saturating_add(value.len()))
            }
        }
    }
}

/// Encode a name-based Metadata request from text the caller already holds.
///
/// The bytes match [`encode_metadata_request`] for the same names.
/// `topics = None` asks for all topics.
#[cfg(test)]
pub(crate) fn encode_metadata_request_names(
    buf: &mut BytesMut,
    version: i16,
    topics: Option<&[&str]>,
    allow_auto: bool,
) -> crate::error::Result<()> {
    encode_metadata_request_ref(buf, version, topics, allow_auto)
}

pub(crate) fn encode_metadata_request_ref<T: AsRef<str>>(
    buf: &mut BytesMut,
    version: i16,
    topics: Option<&[T]>,
    allow_auto: bool,
) -> crate::error::Result<()> {
    encode_named_metadata_request(buf, version, topics, allow_auto, false)
}

/// Encode Metadata from caller topic names, including the authorized-operations flag.
pub(crate) fn encode_metadata_request_named<T: AsRef<str>>(
    buf: &mut BytesMut,
    version: i16,
    topics: Option<&[T]>,
    allow_auto: bool,
    include_topic_authorized_operations: bool,
) -> crate::error::Result<()> {
    encode_named_metadata_request(
        buf,
        version,
        topics,
        allow_auto,
        include_topic_authorized_operations,
    )
}

fn encode_named_metadata_request<T: AsRef<str>>(
    buf: &mut BytesMut,
    version: i16,
    topics: Option<&[T]>,
    allow_auto: bool,
    include_topic_authorized_operations: bool,
) -> crate::error::Result<()> {
    if version == 0 {
        return metadata_legacy::encode_names(
            buf,
            topics,
            allow_auto,
            include_topic_authorized_operations,
        );
    }
    // Every name is present and every topic id is zero, so the per-topic
    // builder checks cannot fail. `None` still runs the version checks.
    MetadataRequest::build(version, None, allow_auto)?;
    let flexible = version >= 9;
    match topics {
        None => buf::put_array_len(buf, flexible, None)?,
        Some(topics) => {
            buf::put_array_len(buf, flexible, Some(topics.len()))?;
            for topic in topics {
                if version >= 10 {
                    buf.extend_from_slice(&[0; 16]);
                }
                buf::put_string(buf, flexible, Some(topic.as_ref()))?;
                if flexible {
                    buf::put_empty_tagged_fields(buf);
                }
            }
        }
    }
    write_metadata_request_tail(
        buf,
        version,
        allow_auto,
        include_topic_authorized_operations,
        false,
    )?;
    Ok(())
}

fn write_metadata_request_tail(
    buf: &mut BytesMut,
    version: i16,
    allow_auto: bool,
    include_topic_authorized_operations: bool,
    include_cluster_authorized_operations: bool,
) -> crate::error::Result<()> {
    if version >= 4 {
        buf.put_u8(u8::from(allow_auto));
    }
    if (8..=10).contains(&version) {
        buf.put_u8(u8::from(include_cluster_authorized_operations));
    }
    if version >= 8 {
        buf.put_u8(u8::from(include_topic_authorized_operations));
    }
    if version >= 9 {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Encode Metadata Topics of Name and/or TopicId (v10+).
///
/// Java `describeTopics(TopicCollection.ofTopicIds)` sends Name null
/// and TopicId set. `topics = None` asks for all topics.
///
/// Java `MetadataRequest.Builder.build` rejects versions older than 1,
/// `allowAutoTopicCreation` false below v4, and a null Name or non-zero
/// TopicId below v12 ([`MetadataRequest::build`]).
///
/// `IncludeClusterAuthorizedOperations` is false (JSON default). Use
/// [`encode_metadata_request_topics_with_include_cluster_authorized_operations`]
/// for v8–v10.
pub fn encode_metadata_request_topics(
    buf: &mut BytesMut,
    version: i16,
    topics: Option<&[MetadataRequestTopic]>,
    allow_auto: bool,
    include_topic_authorized_operations: bool,
) -> crate::error::Result<()> {
    encode_metadata_request_topics_with_include_cluster_authorized_operations(
        buf,
        version,
        topics,
        allow_auto,
        include_topic_authorized_operations,
        false,
    )
}

/// Encode Metadata with `IncludeClusterAuthorizedOperations` (JSON `8-10`).
///
/// Below v8 and above v10 the flag is omitted even when true; decode fills
/// `false`. [`encode_metadata_request_topics`] still writes `false`. This is
/// not IncludeTopicAuthorizedOperations / ClusterAuthorizedOperations /
/// DescribeCluster `cluster_authorized_operations`.
pub fn encode_metadata_request_topics_with_include_cluster_authorized_operations(
    buf: &mut BytesMut,
    version: i16,
    topics: Option<&[MetadataRequestTopic]>,
    allow_auto: bool,
    include_topic_authorized_operations: bool,
    include_cluster_authorized_operations: bool,
) -> crate::error::Result<()> {
    if version == 0 {
        return metadata_legacy::encode_topics(
            buf,
            topics,
            allow_auto,
            include_topic_authorized_operations,
            include_cluster_authorized_operations,
        );
    }
    MetadataRequest::build(version, topics, allow_auto)?;
    let flexible = version >= 9;
    match topics {
        None => buf::put_array_len(buf, flexible, None)?,
        Some(topics) => {
            buf::put_array_len(buf, flexible, Some(topics.len()))?;
            for t in topics {
                if version >= 10 {
                    buf.extend_from_slice(&t.topic_id);
                }
                buf::put_string(buf, flexible, t.name.as_deref())?;
                if flexible {
                    buf::put_empty_tagged_fields(buf);
                }
            }
        }
    }
    write_metadata_request_tail(
        buf,
        version,
        allow_auto,
        include_topic_authorized_operations,
        include_cluster_authorized_operations,
    )?;
    Ok(())
}

/// Decode Metadata request: topic names (`None` is all topics),
/// `allow.auto.create.topics`, `IncludeTopicAuthorizedOperations`, and
/// `IncludeClusterAuthorizedOperations` (last; `false` outside v8–v10).
///
/// v10+ Topics entries with a null Name are skipped (id-based describes).
/// See [`decode_metadata_request_topics`] for every Topics entry.
pub fn decode_metadata_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Option<Vec<String>>, bool, bool, bool)> {
    let (topics, allow_auto, include_topic_authorized, include_cluster_authorized) =
        decode_metadata_request_topics(buf, version)?;
    let names = topics.map(|ts| ts.into_iter().filter_map(|t| t.name).collect());
    Ok((
        names,
        allow_auto,
        include_topic_authorized,
        include_cluster_authorized,
    ))
}

/// Decode Metadata: every topic (Name and/or TopicId) plus flags.
///
/// AllowAutoTopicCreation is JSON `4+` (JSON default `true`). Below v4 the
/// field is omitted and decode fills `true`. The last flag is
/// `IncludeClusterAuthorizedOperations` (JSON `8-10`; `false` outside that
/// range).
pub fn decode_metadata_request_topics<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Option<Vec<MetadataRequestTopic>>, bool, bool, bool)> {
    if version == 0 {
        let body = metadata_legacy::take_body(buf)?;
        return Ok((
            Some(metadata_legacy::decode_request(&body)?),
            true,
            false,
            false,
        ));
    }
    let flexible = version >= 9;
    let topics = match buf::get_array_len(buf, flexible)? {
        None => None,
        Some(n) => {
            let mut topics = Vec::with_capacity(n);
            for _ in 0..n {
                let topic_id = if version >= 10 {
                    buf::get_uuid(buf)?
                } else {
                    [0; 16]
                };
                let name = buf::get_string(buf, flexible)?;
                if flexible {
                    buf::skip_tagged_fields(buf)?;
                }
                topics.push(MetadataRequestTopic { name, topic_id });
            }
            Some(topics)
        }
    };
    let allow_auto = if version >= 4 {
        buf::need(buf, 1)?;
        buf.get_u8() != 0
    } else {
        true
    };
    let include_cluster_authorized = if (8..=10).contains(&version) {
        buf::need(buf, 1)?;
        buf.get_u8() != 0
    } else {
        false
    };
    let include_topic_authorized = if version >= 8 {
        buf::need(buf, 1)?;
        buf.get_u8() != 0
    } else {
        false
    };
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((
        topics,
        allow_auto,
        include_topic_authorized,
        include_cluster_authorized,
    ))
}

fn read_int32_array_into<B: Buf>(buf: &mut B, flexible: bool, out: &mut Vec<i32>) -> Result<()> {
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    out.clear();
    if n > out.capacity() {
        out.try_reserve(n)
            .map_err(|_| Error::protocol("metadata int array reserve"))?;
    }
    for _ in 0..n {
        out.push(buf::get_i32(buf)?);
    }
    Ok(())
}

fn read_optional_string_into<B: Buf>(
    buf: &mut B,
    flexible: bool,
    slot: &mut Option<String>,
) -> Result<()> {
    let present = if let Some(text) = slot.as_mut() {
        buf::read_nullable_string_into(buf, flexible, text)?
    } else {
        *slot = buf::get_string(buf, flexible)?;
        return Ok(());
    };
    if !present {
        *slot = None;
    }
    Ok(())
}

fn put_int32_array(buf: &mut BytesMut, flexible: bool, items: &[i32]) -> crate::error::Result<()> {
    buf::put_array_len(buf, flexible, Some(items.len()))?;
    for v in items {
        buf.put_i32(*v);
    }
    Ok(())
}

/// Decode Metadata.
pub fn decode_metadata_response<B: Buf>(buf: &mut B, version: i16) -> Result<MetadataResponse> {
    let mut out = MetadataResponse::blank();
    decode_metadata_response_into(buf, version, &mut out)?;
    Ok(out)
}

/// Decode Metadata into `out`, reusing broker, topic, and replica buffers.
///
/// A stable cluster keeps the host string, topic name, and replica lists from
/// the previous response. A failed decode may leave `out` partially filled;
/// callers should drop it.
pub(crate) fn decode_metadata_response_into<B: Buf>(
    buf: &mut B,
    version: i16,
    out: &mut MetadataResponse,
) -> Result<()> {
    if version == 0 {
        let body = metadata_legacy::take_body(buf)?;
        *out = metadata_legacy::decode_response(&body)?;
        return Ok(());
    }
    let flexible = version >= 9;
    let throttle_time_ms = if version >= 3 { buf::get_i32(buf)? } else { 0 };
    let broker_count = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    if out.brokers.len() > broker_count {
        out.brokers.truncate(broker_count);
    }
    let new_brokers = broker_count.saturating_sub(out.brokers.len());
    reserve_additional(&mut out.brokers, new_brokers)?;
    for index in 0..broker_count {
        let node_id = buf::get_i32(buf)?;
        if out.brokers.get(index).is_some() {
            let broker = out
                .brokers
                .get_mut(index)
                .ok_or_else(|| Error::protocol("metadata broker slot"))?;
            broker.node_id = node_id;
            if !buf::read_nullable_string_into(buf, flexible, &mut broker.host)? {
                return Err(Error::protocol("null broker host"));
            }
            broker.port = buf::get_i32(buf)?;
            if version >= 1 {
                read_optional_string_into(buf, flexible, &mut broker.rack)?;
            } else {
                broker.rack = None;
            }
        } else {
            let host = buf::get_string(buf, flexible)?
                .ok_or_else(|| Error::protocol("null broker host"))?;
            let port = buf::get_i32(buf)?;
            let rack = if version >= 1 {
                buf::get_string(buf, flexible)?
            } else {
                None
            };
            out.brokers.push(Broker {
                node_id,
                host,
                port,
                rack,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
    }
    if version >= 2 {
        read_optional_string_into(buf, flexible, &mut out.cluster_id)?;
    } else {
        out.cluster_id = None;
    }
    out.controller_id = if version >= 1 {
        buf::get_i32(buf)?
    } else {
        MetadataResponse::NO_CONTROLLER_ID
    };
    let topic_count = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    if out.topics.len() > topic_count {
        out.topics.truncate(topic_count);
    }
    let new_topics = topic_count.saturating_sub(out.topics.len());
    reserve_additional(&mut out.topics, new_topics)?;
    for index in 0..topic_count {
        let error_code = buf::get_i16(buf)?;
        if out.topics.get(index).is_some() {
            let topic = out
                .topics
                .get_mut(index)
                .ok_or_else(|| Error::protocol("metadata topic slot"))?;
            topic.error_code = error_code;
            read_optional_string_into(buf, flexible, &mut topic.name)?;
            topic.topic_id = if version >= 10 {
                buf::get_uuid(buf)?
            } else {
                [0u8; 16]
            };
            topic.is_internal = if version >= 1 {
                buf::get_bool(buf)?
            } else {
                false
            };
            read_metadata_partitions(buf, version, flexible, &mut topic.partitions)?;
            topic.topic_authorized_operations = if version >= 8 {
                buf::get_i32(buf)?
            } else {
                MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED
            };
        } else {
            let name = buf::get_string(buf, flexible)?;
            let topic_id = if version >= 10 {
                buf::get_uuid(buf)?
            } else {
                [0u8; 16]
            };
            let is_internal = if version >= 1 {
                buf::get_bool(buf)?
            } else {
                false
            };
            let mut partitions = Vec::new();
            read_metadata_partitions(buf, version, flexible, &mut partitions)?;
            let topic_authorized_operations = if version >= 8 {
                buf::get_i32(buf)?
            } else {
                MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED
            };
            out.topics.push(TopicMetadata {
                error_code,
                name,
                topic_id,
                is_internal,
                partitions,
                topic_authorized_operations,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
    }
    out.cluster_authorized_operations = if (8..=10).contains(&version) {
        buf::get_i32(buf)?
    } else {
        MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED
    };
    out.error_code = if version >= 13 { buf::get_i16(buf)? } else { 0 };
    out.throttle_time_ms = throttle_time_ms;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(())
}

fn read_metadata_partitions<B: Buf>(
    buf: &mut B,
    version: i16,
    flexible: bool,
    partitions: &mut Vec<PartitionMetadata>,
) -> Result<()> {
    let part_count = begin_metadata_partitions(buf, flexible, partitions)?;
    if part_count > 0 {
        let filled = pull_metadata_partitions(buf, version, flexible, partitions, 0, part_count)?;
        if filled != part_count {
            return Err(Error::protocol("metadata partition count"));
        }
    }
    Ok(())
}

fn begin_metadata_partitions<B: Buf>(
    buf: &mut B,
    flexible: bool,
    partitions: &mut Vec<PartitionMetadata>,
) -> Result<usize> {
    let part_count = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    if partitions.len() > part_count {
        partitions.truncate(part_count);
    }
    let new_partitions = part_count.saturating_sub(partitions.len());
    reserve_additional(partitions, new_partitions)?;
    Ok(part_count)
}

fn pull_metadata_partitions<B: Buf>(
    buf: &mut B,
    version: i16,
    flexible: bool,
    partitions: &mut Vec<PartitionMetadata>,
    next: usize,
    end: usize,
) -> Result<usize> {
    let mut index = next;
    while index < end {
        if partitions.get(index).is_some() {
            let part = partitions
                .get_mut(index)
                .ok_or_else(|| Error::protocol("metadata partition slot"))?;
            fill_metadata_partition(buf, version, flexible, part)?;
        } else {
            let mut part = PartitionMetadata {
                error_code: 0,
                partition_index: 0,
                leader_id: MetadataResponse::NO_LEADER_ID,
                leader_epoch: RecordBatch::NO_PARTITION_LEADER_EPOCH,
                replica_nodes: Vec::new(),
                isr_nodes: Vec::new(),
                offline_replicas: Vec::new(),
            };
            fill_metadata_partition(buf, version, flexible, &mut part)?;
            partitions.push(part);
        }
        index = index.saturating_add(1);
    }
    Ok(index)
}

fn fill_metadata_partition<B: Buf>(
    buf: &mut B,
    version: i16,
    flexible: bool,
    part: &mut PartitionMetadata,
) -> Result<()> {
    part.error_code = buf::get_i16(buf)?;
    part.partition_index = buf::get_i32(buf)?;
    part.leader_id = buf::get_i32(buf)?;
    part.leader_epoch = if version >= 7 {
        buf::get_i32(buf)?
    } else {
        RecordBatch::NO_PARTITION_LEADER_EPOCH
    };
    read_int32_array_into(buf, flexible, &mut part.replica_nodes)?;
    read_int32_array_into(buf, flexible, &mut part.isr_nodes)?;
    if version >= 5 {
        read_int32_array_into(buf, flexible, &mut part.offline_replicas)?;
    } else {
        part.offline_replicas.clear();
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(())
}

/// Encode Metadata (used by the mock broker).
pub fn encode_metadata_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &MetadataResponse,
) -> crate::error::Result<()> {
    if version == 0 {
        metadata_legacy::validate_response(resp)?;
    }
    let flexible = version >= 9;
    if version >= 3 {
        buf.put_i32(resp.throttle_time_ms);
    }
    buf::put_array_len(buf, flexible, Some(resp.brokers.len()))?;
    for broker in &resp.brokers {
        write_metadata_broker(buf, version, flexible, broker)?;
    }
    if version >= 2 {
        buf::put_string(buf, flexible, resp.cluster_id.as_deref())?;
    }
    if version >= 1 {
        buf.put_i32(resp.controller_id);
    }
    buf::put_array_len(buf, flexible, Some(resp.topics.len()))?;
    for topic in &resp.topics {
        write_metadata_topic(buf, version, flexible, topic)?;
    }
    if (8..=10).contains(&version) {
        buf.put_i32(resp.cluster_authorized_operations);
    }
    if version >= 13 {
        buf.put_i16(resp.error_code);
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn write_metadata_broker(
    buf: &mut BytesMut,
    version: i16,
    flexible: bool,
    broker: &Broker,
) -> Result<()> {
    buf.put_i32(broker.node_id);
    buf::put_string(buf, flexible, Some(&broker.host))?;
    buf.put_i32(broker.port);
    if version >= 1 {
        buf::put_string(buf, flexible, broker.rack.as_deref())?;
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn write_metadata_topic(
    buf: &mut BytesMut,
    version: i16,
    flexible: bool,
    topic: &TopicMetadata,
) -> Result<()> {
    buf.put_i16(topic.error_code);
    buf::put_string(buf, flexible, topic.name.as_deref())?;
    if version >= 10 {
        buf.extend_from_slice(&topic.topic_id);
    }
    if version >= 1 {
        buf.put_u8(u8::from(topic.is_internal));
    }
    buf::put_array_len(buf, flexible, Some(topic.partitions.len()))?;
    for partition in &topic.partitions {
        buf.put_i16(partition.error_code);
        buf.put_i32(partition.partition_index);
        buf.put_i32(partition.leader_id);
        if version >= 7 {
            buf.put_i32(partition.leader_epoch);
        }
        put_int32_array(buf, flexible, &partition.replica_nodes)?;
        put_int32_array(buf, flexible, &partition.isr_nodes)?;
        if version >= 5 {
            put_int32_array(buf, flexible, &partition.offline_replicas)?;
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if version >= 8 {
        buf.put_i32(topic.topic_authorized_operations);
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
