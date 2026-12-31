//! Create, delete, list and describe topics, and add partitions.

use super::helpers::write_java_int_list;
use super::topic_partitions::DESCRIBE_TOPIC_PARTITIONS_LIMIT;
use super::uuid::Uuid;
use super::Admin;
use crate::error::{self, Error, Result};
use crate::protocol::admin::{
    decode_create_partitions_response, decode_create_topics_response,
    decode_delete_topics_response, encode_create_partitions_request, encode_create_topics_request,
    encode_delete_topics_states_request, CreatableTopic, CreatePartitionsTopic,
    CreateTopicsRequest, DeleteTopicState, ReplicaAssignment, TopicConfig, TopicResult,
    AUTHORIZED_OPERATIONS_OMITTED,
};
use crate::protocol::api::{encode_metadata_request_named, MetadataRequestTopic, MetadataResponse};
use crate::protocol::api_keys::{CREATE_PARTITIONS, CREATE_TOPICS, DELETE_TOPICS};
use bytes::BytesMut;
use std::collections::HashMap;
use std::fmt;
use std::time::{Duration, Instant};

/// Topic to create (`CreateTopics`). Java `NewTopic`.
///
/// [`std::fmt::Display`] is Java `NewTopic.toString`. Negative partition count or
/// replication factor prints `default`. Empty assignments and configs
/// print `null`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewTopic {
    /// Topic name.
    pub name: String,
    /// Partition count, or `-1` for broker `num.partitions` (KIP-464) or
    /// when `assignments` is set (Java `NewTopic(String, Map)`).
    pub num_partitions: i32,
    /// Replication factor, or `-1` for broker `default.replication.factor`
    /// (KIP-464) or when `assignments` is set (Java `NewTopic(String, Map)`).
    pub replication_factor: i16,
    /// Manual replica assignments `(partition_index, broker_ids)`.
    ///
    /// Empty is Java `NewTopic(String, int, short)` (broker assigns).
    /// Non-empty is Java `NewTopic(String, Map<Integer, List<Integer>>)`.
    pub assignments: Vec<(i32, Vec<i32>)>,
    /// Optional topic configs `(name, value)`.
    pub configs: Vec<(String, Option<String>)>,
}

impl NewTopic {
    /// `name` with partition count and replication factor.
    ///
    /// Assignments are empty; the broker places replicas. `-1` on either
    /// count is Java `Optional.empty()` (KIP-464 broker default).
    pub fn new(name: impl Into<String>, num_partitions: i32, replication_factor: i16) -> Self {
        Self {
            name: name.into(),
            num_partitions,
            replication_factor,
            assignments: Vec::new(),
            configs: Vec::new(),
        }
    }

    /// Java `NewTopic(String, Optional.empty(), Optional.empty())` (KIP-464).
    ///
    /// Sends NumPartitions `-1` and ReplicationFactor `-1` with an empty
    /// Assignments array so the broker uses `num.partitions` /
    /// `default.replication.factor`.
    #[must_use]
    pub fn broker_defaults(name: impl Into<String>) -> Self {
        Self::new(
            name,
            CreateTopicsRequest::NO_NUM_PARTITIONS,
            CreateTopicsRequest::NO_REPLICATION_FACTOR,
        )
    }

    /// Java `NewTopic(String, Map<Integer, List<Integer>>)`.
    ///
    /// `num_partitions` and `replication_factor` are `-1`. Each pair is
    /// partition index → replica broker ids.
    #[must_use]
    pub fn with_assignments<A, B>(name: impl Into<String>, assignments: A) -> Self
    where
        A: IntoIterator<Item = (i32, B)>,
        B: IntoIterator<Item = i32>,
    {
        Self {
            name: name.into(),
            num_partitions: CreateTopicsRequest::NO_NUM_PARTITIONS,
            replication_factor: CreateTopicsRequest::NO_REPLICATION_FACTOR,
            assignments: assignments
                .into_iter()
                .map(|(partition, brokers)| (partition, brokers.into_iter().collect()))
                .collect(),
            configs: Vec::new(),
        }
    }

    /// Topic config `(name, value)`.
    #[must_use]
    pub fn config(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.configs.push((name.into(), Some(value.into())));
        self
    }

    /// Java `NewTopic.configs(Map)`.
    ///
    /// Replaces any configs set by [`Self::config`]. Each pair is
    /// `(name, value)`.
    #[must_use]
    pub fn configs<I, K, V>(mut self, configs: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        self.configs = configs
            .into_iter()
            .map(|(k, v)| (k.into(), Some(v.into())))
            .collect();
        self
    }

    /// Java `NewTopic.name`.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Java `NewTopic.numPartitions` (`-1` is broker default / assignments).
    #[must_use]
    pub fn num_partitions(&self) -> i32 {
        self.num_partitions
    }

    /// Java `NewTopic.replicationFactor` (`-1` is broker default / assignments).
    #[must_use]
    pub fn replication_factor(&self) -> i16 {
        self.replication_factor
    }

    /// Java `NewTopic.replicasAssignments` (`None` is Java `null`).
    #[must_use]
    pub fn replicas_assignments(&self) -> Option<&[(i32, Vec<i32>)]> {
        if self.assignments.is_empty() {
            None
        } else {
            Some(self.assignments.as_slice())
        }
    }
}

impl fmt::Display for NewTopic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "(name={}, numPartitions=", self.name)?;
        if self.num_partitions < 0 {
            f.write_str("default")?;
        } else {
            write!(f, "{}", self.num_partitions)?;
        }
        f.write_str(", replicationFactor=")?;
        if self.replication_factor < 0 {
            f.write_str("default")?;
        } else {
            write!(f, "{}", self.replication_factor)?;
        }
        f.write_str(", replicasAssignments=")?;
        if self.assignments.is_empty() {
            f.write_str("null")?;
        } else {
            f.write_str("{")?;
            for (i, (partition, brokers)) in self.assignments.iter().enumerate() {
                if i > 0 {
                    f.write_str(", ")?;
                }
                write!(f, "{partition}=")?;
                write_java_int_list(f, brokers)?;
            }
            f.write_str("}")?;
        }
        f.write_str(", configs=")?;
        if self.configs.is_empty() {
            f.write_str("null")?;
        } else {
            f.write_str("{")?;
            for (i, (name, value)) in self.configs.iter().enumerate() {
                if i > 0 {
                    f.write_str(", ")?;
                }
                write!(f, "{name}=")?;
                match value {
                    Some(v) => f.write_str(v)?,
                    None => f.write_str("null")?,
                }
            }
            f.write_str("}")?;
        }
        f.write_str(")")
    }
}

/// Java `org.apache.kafka.common.TopicCollection` (`ofTopicNames` /
/// `ofTopicIds`).
///
/// [`Admin::describe_topics_for`] / [`Admin::delete_topics_for`] dispatch
/// names to DescribeTopicPartitions (Metadata fallback) and ids to
/// Metadata v12+ / DeleteTopics v6. Existing
/// [`Admin::describe_topics_by_id`] / [`Admin::delete_topics_by_id`] keep
/// `&[[u8; 16]]` so `describe_topics_by_id(&[])` still infers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TopicCollection {
    /// Java `TopicCollection.TopicNameCollection`.
    Names(Vec<String>),
    /// Java `TopicCollection.TopicIdCollection`.
    Ids(Vec<Uuid>),
}

impl TopicCollection {
    /// Java `TopicCollection.ofTopicNames`.
    #[must_use]
    pub fn of_topic_names(names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self::Names(names.into_iter().map(Into::into).collect())
    }

    /// Java `TopicCollection.ofTopicIds`.
    ///
    /// `ids` items are [`Uuid`] or `[u8; 16]` ([`From`]). Empty `&[]`
    /// does not infer; use [`Self::Ids`] with `Vec::new` or
    /// `Vec::<Uuid>::new()`.
    #[must_use]
    pub fn of_topic_ids<I, Id>(ids: I) -> Self
    where
        I: IntoIterator<Item = Id>,
        Id: Into<Uuid>,
    {
        Self::Ids(ids.into_iter().map(Into::into).collect())
    }

    /// Java `TopicNameCollection.topicNames` (`None` when this is ids).
    #[must_use]
    pub fn topic_names(&self) -> Option<&[String]> {
        match self {
            Self::Names(names) => Some(names.as_slice()),
            Self::Ids(_) => None,
        }
    }

    /// Java `TopicIdCollection.topicIds` (`None` when this is names).
    #[must_use]
    pub fn topic_ids(&self) -> Option<&[Uuid]> {
        match self {
            Self::Ids(ids) => Some(ids.as_slice()),
            Self::Names(_) => None,
        }
    }
}

/// One topic from [`Admin::list_topics`] (Java `TopicListing`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicListing {
    /// Topic name.
    pub name: String,
    /// Topic id (Metadata v10+), or zeros.
    pub topic_id: [u8; 16],
    /// Internal topic (for example `__consumer_offsets`).
    pub is_internal: bool,
}

impl TopicListing {
    /// Topic `name` with optional id and internal flag.
    #[must_use]
    pub fn new(name: impl Into<String>, topic_id: impl Into<[u8; 16]>, is_internal: bool) -> Self {
        Self {
            name: name.into(),
            topic_id: topic_id.into(),
            is_internal,
        }
    }

    /// Java `TopicListing.name`.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Java `TopicListing.topicId`.
    #[must_use]
    pub fn topic_id(&self) -> Uuid {
        Uuid::from_bytes(self.topic_id)
    }

    /// Java `TopicListing.isInternal`.
    #[must_use]
    pub fn is_internal(&self) -> bool {
        self.is_internal
    }
}

impl fmt::Display for TopicListing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "(name={}, topicId={}, internal={})",
            self.name,
            Uuid::from_bytes(self.topic_id),
            self.is_internal
        )
    }
}

/// One topic from [`Admin::describe_topics`] (Java `TopicDescription`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicDescription {
    /// Topic name (empty when a TopicId describe returns no name).
    pub name: String,
    /// Topic id (Metadata v10+), or zeros.
    pub topic_id: [u8; 16],
    /// Internal topic.
    pub is_internal: bool,
    /// Per-topic Metadata error (`0` is success).
    pub error_code: i16,
    /// Partitions (empty when [`Self::error_code`] is not `0`).
    pub partitions: Vec<crate::PartitionInfo>,
    /// Topic authorized operations (Metadata v8+), or
    /// [`AUTHORIZED_OPERATIONS_OMITTED`] when not requested.
    pub authorized_operations: i32,
}

impl TopicDescription {
    /// Topic `name` with id, internal flag, error, and partitions.
    #[must_use]
    pub fn new(
        name: impl Into<String>,
        topic_id: impl Into<[u8; 16]>,
        is_internal: bool,
        error_code: i16,
        partitions: Vec<crate::PartitionInfo>,
    ) -> Self {
        Self {
            name: name.into(),
            topic_id: topic_id.into(),
            is_internal,
            error_code,
            partitions,
            authorized_operations: AUTHORIZED_OPERATIONS_OMITTED,
        }
    }

    /// Java `TopicDescription.name`.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Java `TopicDescription.topicId`.
    #[must_use]
    pub fn topic_id(&self) -> Uuid {
        Uuid::from_bytes(self.topic_id)
    }

    /// Java `TopicDescription.isInternal`.
    #[must_use]
    pub fn is_internal(&self) -> bool {
        self.is_internal
    }

    /// Per-topic Metadata error (`0` is success). Java `TopicDescription`
    /// throws instead of storing this.
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Java `TopicDescription.partitions`.
    #[must_use]
    pub fn partitions(&self) -> &[crate::PartitionInfo] {
        &self.partitions
    }

    /// Java `TopicDescription.authorizedOperations` as the Metadata
    /// bitfield, or [`AUTHORIZED_OPERATIONS_OMITTED`].
    #[must_use]
    pub fn authorized_operations(&self) -> i32 {
        self.authorized_operations
    }
}

impl TopicResult {
    /// Java `CreateTopicsResult.topicId` (KIP-516). Zero when the broker
    /// omitted TopicId (CreateTopics below v7 / DeleteTopics below v6, or
    /// an error).
    #[must_use]
    pub fn topic_id(&self) -> Uuid {
        Uuid::from_bytes(self.topic_id)
    }
}

/// Increase a topic's partition count (`CreatePartitions`). Java `NewPartitions`.
///
/// [`std::fmt::Display`] is Java `NewPartitions.toString` (no topic name; `None`
/// assignments print `null`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewPartitions {
    /// Topic name.
    pub name: String,
    /// Total partition count after the increase (not a delta).
    pub total_count: i32,
    /// Replica assignments for the new partitions (Java
    /// `NewPartitions.increaseTo(int, List<List<Integer>>)`).
    ///
    /// `None` is a null Assignments array: the broker assigns replicas
    /// (Java `increaseTo(int)`).
    pub assignments: Option<Vec<Vec<i32>>>,
}

impl NewPartitions {
    /// Set `name` to `total_count` partitions (Java `NewPartitions.increaseTo`).
    ///
    /// Assignments are null; the broker picks replicas.
    #[must_use]
    pub fn increase_to(name: impl Into<String>, total_count: i32) -> Self {
        Self {
            name: name.into(),
            total_count,
            assignments: None,
        }
    }

    /// Java `NewPartitions.increaseTo(int, List<List<Integer>>)`.
    ///
    /// Each inner list is the replica broker ids for one new partition.
    #[must_use]
    pub fn with_assignments(
        mut self,
        assignments: impl IntoIterator<Item = impl IntoIterator<Item = i32>>,
    ) -> Self {
        self.assignments = Some(
            assignments
                .into_iter()
                .map(|brokers| brokers.into_iter().collect())
                .collect(),
        );
        self
    }

    /// Topic name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Java `NewPartitions.totalCount`.
    #[must_use]
    pub fn total_count(&self) -> i32 {
        self.total_count
    }

    /// Java `NewPartitions.assignments` (`None` is Java `null`).
    #[must_use]
    pub fn assignments(&self) -> Option<&[Vec<i32>]> {
        self.assignments.as_deref()
    }
}

impl fmt::Display for NewPartitions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "(totalCount={}, newAssignments=", self.total_count)?;
        match &self.assignments {
            None => f.write_str("null")?,
            Some(asns) => {
                f.write_str("[")?;
                for (i, brokers) in asns.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write_java_int_list(f, brokers)?;
                }
                f.write_str("]")?;
            }
        }
        f.write_str(")")
    }
}

pub(super) fn topic_configs(configs: &[(String, Option<String>)]) -> Vec<TopicConfig> {
    configs
        .iter()
        .map(|(name, value)| TopicConfig {
            name: name.clone(),
            value: value.clone(),
        })
        .collect()
}

fn creatable_from_new(topics: &[&NewTopic]) -> Vec<CreatableTopic> {
    topics
        .iter()
        .map(|t| CreatableTopic {
            name: t.name.clone(),
            num_partitions: t.num_partitions,
            replication_factor: t.replication_factor,
            assignments: t
                .assignments
                .iter()
                .map(|(partition_index, broker_ids)| ReplicaAssignment {
                    partition_index: *partition_index,
                    broker_ids: broker_ids.clone(),
                })
                .collect(),
            configs: topic_configs(&t.configs),
        })
        .collect()
}

fn partitions_from_new(topics: &[&NewPartitions]) -> Vec<CreatePartitionsTopic> {
    topics
        .iter()
        .map(|t| CreatePartitionsTopic {
            name: t.name.clone(),
            count: t.total_count,
            assignments: t.assignments.clone(),
        })
        .collect()
}

impl Admin {
    /// Create topics (`CreateTopics`).
    ///
    /// `timeout_ms` is CreateTopics TimeoutMs. Java
    /// `CreateTopicsOptions.retryOnQuotaViolation` defaults to `true` (KIP-599);
    /// use [`Self::create_topics_with_quota_retry`] to disable.
    pub async fn create_topics(
        &mut self,
        topics: &[NewTopic],
        timeout_ms: i32,
        validate_only: bool,
    ) -> Result<Vec<TopicResult>> {
        let timeout = self.cfg.request_timeout;
        self.create_topics_with(topics, timeout_ms, validate_only, timeout, true)
            .await
    }

    /// [`Self::create_topics`] with its own timeout.
    ///
    /// `timeout` is the RPC deadline and CreateTopics TimeoutMs.
    pub async fn create_topics_timeout(
        &mut self,
        topics: &[NewTopic],
        timeout: Duration,
        validate_only: bool,
    ) -> Result<Vec<TopicResult>> {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.create_topics_with(topics, timeout_ms, validate_only, timeout, true)
            .await
    }

    /// [`Self::create_topics`] with Java `CreateTopicsOptions.retryOnQuotaViolation`.
    ///
    /// [`Self::create_topics`] defaults this to `true` (KIP-599). When
    /// true, topics that return `THROTTLING_QUOTA_EXCEEDED` (89) are
    /// retried alone until the RPC deadline.
    pub async fn create_topics_with_quota_retry(
        &mut self,
        topics: &[NewTopic],
        timeout_ms: i32,
        validate_only: bool,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        let timeout = self.cfg.request_timeout;
        self.create_topics_with(
            topics,
            timeout_ms,
            validate_only,
            timeout,
            retry_on_quota_violation,
        )
        .await
    }

    /// [`Self::create_topics_with_quota_retry`] with its own timeout.
    ///
    /// `timeout` is the RPC deadline and CreateTopics TimeoutMs.
    pub async fn create_topics_timeout_with_quota_retry(
        &mut self,
        topics: &[NewTopic],
        timeout: Duration,
        validate_only: bool,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.create_topics_with(
            topics,
            timeout_ms,
            validate_only,
            timeout,
            retry_on_quota_violation,
        )
        .await
    }

    async fn create_topics_with(
        &mut self,
        topics: &[NewTopic],
        timeout_ms: i32,
        validate_only: bool,
        timeout: Duration,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        let version = self.create_version;
        self.call_controller_per_topic(
            (CREATE_TOPICS, version),
            topics,
            Instant::now() + timeout,
            retry_on_quota_violation,
            |buf, topics| {
                let request = CreateTopicsRequest {
                    topics: creatable_from_new(topics),
                    timeout_ms,
                    validate_only,
                };
                encode_create_topics_request(buf, version, &request)
            },
            |body| Ok(decode_create_topics_response(body, version)?.0),
        )
        .await
    }

    /// Delete topics (`DeleteTopics`).
    ///
    /// Name-based deletes send a zero UUID at v6 (Java
    /// `deleteTopics(Collection<String>)`). For TopicId deletes (Java
    /// `TopicCollection.ofTopicIds`), use [`Self::delete_topics_by_id`].
    ///
    /// Sent to the controller. `timeout_ms` is DeleteTopics TimeoutMs. Java
    /// `DeleteTopicsOptions.retryOnQuotaViolation` defaults to `true` (KIP-599);
    /// use [`Self::delete_topics_with_quota_retry`] to disable.
    pub async fn delete_topics(
        &mut self,
        names: &[impl AsRef<str>],
        timeout_ms: i32,
    ) -> Result<Vec<TopicResult>> {
        let timeout = self.cfg.request_timeout;
        self.delete_topics_with(names, timeout_ms, timeout, true)
            .await
    }

    /// [`Self::delete_topics`] with its own timeout.
    ///
    /// `timeout` is the RPC deadline and DeleteTopics TimeoutMs.
    pub async fn delete_topics_timeout(
        &mut self,
        names: &[impl AsRef<str>],
        timeout: Duration,
    ) -> Result<Vec<TopicResult>> {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.delete_topics_with(names, timeout_ms, timeout, true)
            .await
    }

    /// [`Self::delete_topics`] with Java `DeleteTopicsOptions.retryOnQuotaViolation`.
    ///
    /// [`Self::delete_topics`] defaults this to `true` (KIP-599). When
    /// true, topics that return `THROTTLING_QUOTA_EXCEEDED` (89) are
    /// retried alone until the RPC deadline.
    pub async fn delete_topics_with_quota_retry(
        &mut self,
        names: &[impl AsRef<str>],
        timeout_ms: i32,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        let timeout = self.cfg.request_timeout;
        self.delete_topics_with(names, timeout_ms, timeout, retry_on_quota_violation)
            .await
    }

    /// [`Self::delete_topics_with_quota_retry`] with its own timeout.
    ///
    /// `timeout` is the RPC deadline and DeleteTopics TimeoutMs.
    pub async fn delete_topics_timeout_with_quota_retry(
        &mut self,
        names: &[impl AsRef<str>],
        timeout: Duration,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.delete_topics_with(names, timeout_ms, timeout, retry_on_quota_violation)
            .await
    }

    /// Delete topics by TopicId (Java `deleteTopics(TopicCollection.ofTopicIds)`).
    ///
    /// DeleteTopics v6 sends Topics of null Name + TopicId. Brokers that only speak
    /// v0–v5 return [`Error::Unsupported`]. Empty `ids` is a no-op. Unknown ids
    /// return `UNKNOWN_TOPIC_ID` (100) per topic. `timeout_ms` is DeleteTopics
    /// TimeoutMs. Java `DeleteTopicsOptions.retryOnQuotaViolation` defaults to
    /// `true` (KIP-599); use [`Self::delete_topics_by_id_with_quota_retry`] to
    /// disable.
    pub async fn delete_topics_by_id(
        &mut self,
        ids: &[[u8; 16]],
        timeout_ms: i32,
    ) -> Result<Vec<TopicResult>> {
        let timeout = self.cfg.request_timeout;
        self.delete_topics_by_id_with(ids, timeout_ms, timeout, true)
            .await
    }

    /// [`Self::delete_topics_by_id`] with its own timeout.
    pub async fn delete_topics_by_id_timeout(
        &mut self,
        ids: &[[u8; 16]],
        timeout: Duration,
    ) -> Result<Vec<TopicResult>> {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.delete_topics_by_id_with(ids, timeout_ms, timeout, true)
            .await
    }

    /// [`Self::delete_topics_by_id`] with Java
    /// `DeleteTopicsOptions.retryOnQuotaViolation`.
    ///
    /// [`Self::delete_topics_by_id`] defaults this to `true` (KIP-599).
    /// When true, topics that return `THROTTLING_QUOTA_EXCEEDED` (89)
    /// are retried alone until the RPC deadline.
    pub async fn delete_topics_by_id_with_quota_retry(
        &mut self,
        ids: &[[u8; 16]],
        timeout_ms: i32,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        let timeout = self.cfg.request_timeout;
        self.delete_topics_by_id_with(ids, timeout_ms, timeout, retry_on_quota_violation)
            .await
    }

    /// [`Self::delete_topics_by_id_with_quota_retry`] with its own timeout.
    ///
    /// `timeout` is the RPC deadline and DeleteTopics TimeoutMs.
    pub async fn delete_topics_by_id_timeout_with_quota_retry(
        &mut self,
        ids: &[[u8; 16]],
        timeout: Duration,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.delete_topics_by_id_with(ids, timeout_ms, timeout, retry_on_quota_violation)
            .await
    }

    /// Java `deleteTopics(TopicCollection)`.
    ///
    /// [`TopicCollection::Names`] is [`Self::delete_topics`].
    /// [`TopicCollection::Ids`] is [`Self::delete_topics_by_id`]. Empty collections
    /// are a no-op. `timeout_ms` is DeleteTopics TimeoutMs. Java
    /// `DeleteTopicsOptions.retryOnQuotaViolation` defaults to `true` (KIP-599);
    /// use [`Self::delete_topics_for_with_quota_retry`] to disable.
    pub async fn delete_topics_for(
        &mut self,
        topics: &TopicCollection,
        timeout_ms: i32,
    ) -> Result<Vec<TopicResult>> {
        let timeout = self.cfg.request_timeout;
        self.delete_topics_for_inner(topics, timeout_ms, timeout, true)
            .await
    }

    /// [`Self::delete_topics_for`] with its own timeout.
    ///
    /// `timeout` is the RPC deadline and DeleteTopics TimeoutMs.
    pub async fn delete_topics_for_timeout(
        &mut self,
        topics: &TopicCollection,
        timeout: Duration,
    ) -> Result<Vec<TopicResult>> {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.delete_topics_for_inner(topics, timeout_ms, timeout, true)
            .await
    }

    /// [`Self::delete_topics_for`] with Java
    /// `DeleteTopicsOptions.retryOnQuotaViolation`.
    pub async fn delete_topics_for_with_quota_retry(
        &mut self,
        topics: &TopicCollection,
        timeout_ms: i32,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        let timeout = self.cfg.request_timeout;
        self.delete_topics_for_inner(topics, timeout_ms, timeout, retry_on_quota_violation)
            .await
    }

    /// [`Self::delete_topics_for_with_quota_retry`] with its own timeout.
    pub async fn delete_topics_for_timeout_with_quota_retry(
        &mut self,
        topics: &TopicCollection,
        timeout: Duration,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.delete_topics_for_inner(topics, timeout_ms, timeout, retry_on_quota_violation)
            .await
    }

    async fn delete_topics_for_inner(
        &mut self,
        topics: &TopicCollection,
        timeout_ms: i32,
        timeout: Duration,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        match topics {
            TopicCollection::Names(names) => {
                self.delete_topics_with(names, timeout_ms, timeout, retry_on_quota_violation)
                    .await
            }
            TopicCollection::Ids(ids) => {
                let ids: Vec<[u8; 16]> = ids.iter().copied().map(Uuid::to_bytes).collect();
                self.delete_topics_by_id_with(&ids, timeout_ms, timeout, retry_on_quota_violation)
                    .await
            }
        }
    }

    async fn delete_topics_by_id_with(
        &mut self,
        ids: &[[u8; 16]],
        timeout_ms: i32,
        timeout: Duration,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        if self.delete_version < 6 {
            return Err(Error::Unsupported(
                "broker does not support DeleteTopics v6 topic IDs".into(),
            ));
        }
        let topics: Vec<DeleteTopicState> =
            ids.iter().copied().map(DeleteTopicState::by_id).collect();
        self.delete_topics_states_with(&topics, timeout_ms, timeout, retry_on_quota_violation)
            .await
    }

    async fn delete_topics_with<T: AsRef<str>>(
        &mut self,
        names: &[T],
        timeout_ms: i32,
        timeout: Duration,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        let topics: Vec<DeleteTopicState> = names
            .iter()
            .map(|name| DeleteTopicState::by_name(name.as_ref()))
            .collect();
        self.delete_topics_states_with(&topics, timeout_ms, timeout, retry_on_quota_violation)
            .await
    }

    async fn delete_topics_states_with(
        &mut self,
        topics: &[DeleteTopicState],
        timeout_ms: i32,
        timeout: Duration,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        let version = self.delete_version;
        self.call_controller_per_topic(
            (DELETE_TOPICS, version),
            topics,
            Instant::now() + timeout,
            retry_on_quota_violation,
            |buf, topics| {
                let topics: Vec<DeleteTopicState> = topics.iter().copied().cloned().collect();
                encode_delete_topics_states_request(buf, version, &topics, timeout_ms)
            },
            |body| Ok(decode_delete_topics_response(body, version)?.0),
        )
        .await
    }

    /// Cluster topics (Java `Admin.listTopics`).
    ///
    /// Sends Metadata with a null topic array (all topics) on the bootstrap
    /// connection. Includes internal topics; [`TopicListing::is_internal`] is
    /// Metadata `IsInternal`. For Java `ListTopicsOptions.listInternal`, use
    /// [`Self::list_topics_with`].
    pub async fn list_topics(&mut self) -> Result<Vec<TopicListing>> {
        let timeout = self.cfg.request_timeout;
        self.list_topics_with_timeout(true, timeout).await
    }

    /// [`Self::list_topics`] filtered by Java `ListTopicsOptions.listInternal`.
    ///
    /// Metadata still returns every topic; this crate drops rows with
    /// `IsInternal` when `list_internal` is false. [`Self::list_topics`]
    /// keeps internals (Java's default `listInternal` is false).
    pub async fn list_topics_with(&mut self, list_internal: bool) -> Result<Vec<TopicListing>> {
        let timeout = self.cfg.request_timeout;
        self.list_topics_with_timeout(list_internal, timeout).await
    }

    /// [`Self::list_topics`] with its own deadline.
    ///
    /// Includes internal topics, matching [`Self::list_topics`].
    pub async fn list_topics_timeout(&mut self, timeout: Duration) -> Result<Vec<TopicListing>> {
        self.list_topics_with_timeout(true, timeout).await
    }

    /// [`Self::list_topics`] with Java `ListTopicsOptions.listInternal` and
    /// `timeoutMs`.
    pub async fn list_topics_with_timeout(
        &mut self,
        list_internal: bool,
        timeout: Duration,
    ) -> Result<Vec<TopicListing>> {
        self.fetch_metadata_request_with(None, false, timeout)
            .await?;
        Ok(topic_listings_from(&self.metadata_image, list_internal))
    }

    /// Topic partition layouts (Java `Admin.describeTopics`).
    ///
    /// Sends DescribeTopicPartitions (api 75, KIP-966) when the broker advertises
    /// it (Java `TopicCollection.ofTopicNames`). Otherwise Metadata for the named
    /// topics (Java fallback before KIP-966). `ResponsePartitionLimit` is 2000; a
    /// `NextCursor` is followed until the broker is done. Empty input is a no-op
    /// (no RPC). Per-topic errors live on [`TopicDescription::error_code`];
    /// [`TopicDescription::partitions`] is filled only when that code is `0`.
    /// DescribeTopicPartitions has no IncludeTopicAuthorizedOperations request
    /// flag; [`TopicDescription::authorized_operations`] is
    /// [`AUTHORIZED_OPERATIONS_OMITTED`] unless [`Self::describe_topics_with`] is
    /// used. For TopicId describes (Java `TopicCollection.ofTopicIds`), use
    /// [`Self::describe_topics_by_id`].
    pub async fn describe_topics<'a, S>(
        &mut self,
        topics: impl IntoIterator<Item = &'a S>,
    ) -> Result<Vec<TopicDescription>>
    where
        S: AsRef<str> + ?Sized + 'a,
    {
        self.describe_topics_with(topics, false).await
    }

    /// [`Self::describe_topics`] with its own deadline.
    pub async fn describe_topics_timeout<'a, S>(
        &mut self,
        topics: impl IntoIterator<Item = &'a S>,
        timeout: Duration,
    ) -> Result<Vec<TopicDescription>>
    where
        S: AsRef<str> + ?Sized + 'a,
    {
        self.describe_topics_with_timeout(topics, false, timeout)
            .await
    }

    /// [`Self::describe_topics`] with Java
    /// `DescribeTopicsOptions.includeAuthorizedOperations`.
    ///
    /// DescribeTopicPartitions always returns TopicAuthorizedOperations.
    /// When `include_authorized_operations` is false, this crate stores
    /// [`AUTHORIZED_OPERATIONS_OMITTED`] (Java Metadata path omits the
    /// request flag; DTP has no equivalent field). The Metadata fallback
    /// sends IncludeTopicAuthorizedOperations when the flag is true.
    pub async fn describe_topics_with<'a, S>(
        &mut self,
        topics: impl IntoIterator<Item = &'a S>,
        include_authorized_operations: bool,
    ) -> Result<Vec<TopicDescription>>
    where
        S: AsRef<str> + ?Sized + 'a,
    {
        let timeout = self.cfg.request_timeout;
        self.describe_topics_with_timeout(topics, include_authorized_operations, timeout)
            .await
    }

    /// [`Self::describe_topics_with`] with its own deadline.
    ///
    /// For DescribeTopicPartitions it also covers cooperative page encoding,
    /// decoding and aggregation across the cursor loop. `ResponsePartitionLimit` is
    /// 2000 (Java `DescribeTopicsOptions.partitionSizeLimitPerResponse` default).
    /// For a custom limit, use
    /// [`Self::describe_topics_with_partition_limit_timeout`].
    pub async fn describe_topics_with_timeout<'a, S>(
        &mut self,
        topics: impl IntoIterator<Item = &'a S>,
        include_authorized_operations: bool,
        timeout: Duration,
    ) -> Result<Vec<TopicDescription>>
    where
        S: AsRef<str> + ?Sized + 'a,
    {
        self.describe_topics_with_partition_limit_timeout(
            topics,
            include_authorized_operations,
            DESCRIBE_TOPIC_PARTITIONS_LIMIT,
            timeout,
        )
        .await
    }

    /// [`Self::describe_topics_with`] with Java
    /// `DescribeTopicsOptions.partitionSizeLimitPerResponse`.
    ///
    /// `partition_size_limit` is DescribeTopicPartitions
    /// `ResponsePartitionLimit` (Java default 2000). The broker may cap
    /// it at `max.request.partition.size.limit`. Ignored on the Metadata
    /// fallback when api 75 is not advertised. Topic-id describes
    /// ([`Self::describe_topics_by_id`]) stay on Metadata (KAFKA-19628).
    pub async fn describe_topics_with_partition_limit<'a, S>(
        &mut self,
        topics: impl IntoIterator<Item = &'a S>,
        include_authorized_operations: bool,
        partition_size_limit: i32,
    ) -> Result<Vec<TopicDescription>>
    where
        S: AsRef<str> + ?Sized + 'a,
    {
        let timeout = self.cfg.request_timeout;
        self.describe_topics_with_partition_limit_timeout(
            topics,
            include_authorized_operations,
            partition_size_limit,
            timeout,
        )
        .await
    }

    /// [`Self::describe_topics_with_partition_limit`] with its own deadline.
    ///
    /// For DescribeTopicPartitions it also covers cooperative page encoding,
    /// decoding and aggregation across the cursor loop. DescribeTopicPartitions
    /// descriptions follow their first appearance in broker responses, which may
    /// differ from request order. A returned topic description keeps its first
    /// reported error and has no partitions on error. A global error, such as a
    /// timeout or a detected repeated cursor, can fail the call before descriptions
    /// are returned.
    ///
    /// Until a topic error is retained, successful pages with differing nonzero IDs
    /// return [`Error::Protocol`] for the entire call. This can happen if a topic
    /// is recreated. [`Error::is_retriable`] returns false for this error; a caller
    /// may retry the whole read after the topic stabilizes. A zero ID is unknown
    /// and cannot establish that page's identity. The returned ID of a successful
    /// description stays that of its first page. Pages need not be a snapshot.
    ///
    /// A null DescribeTopicPartitions name cannot be associated with a requested
    /// name. This aggregate reports [`Error::Unsupported`] unless a global error
    /// takes precedence. It treats a response topic or next cursor outside the
    /// requested names as a client-side [`Error::Protocol`]. This is a client
    /// consistency policy: a detected transient repeat is rejected even if a later
    /// page might have progressed. Its [`Error::Protocol`] is not retriable
    /// according to [`Error::is_retriable`]. Detected repeated cursors are checked
    /// before these name checks. A fixed recent window and one cycle checkpoint
    /// bound additional cursor state; they do not retain all prior cursors, so
    /// nonperiodic repeats outside that state can pass. Periodic cycles can require
    /// more pages to detect, and the deadline may expire first. Within a page, any
    /// null name takes precedence over an unrequested topic, which takes precedence
    /// over an unrequested cursor. These checks precede page ID-conflict detection.
    /// Large, out-of-order responses can require an index whose memory grows with
    /// distinct requested names. For raw pages, use
    /// [`Self::describe_topic_partitions_timeout`], which preserves the response.
    pub async fn describe_topics_with_partition_limit_timeout<'a, S>(
        &mut self,
        topics: impl IntoIterator<Item = &'a S>,
        include_authorized_operations: bool,
        partition_size_limit: i32,
        timeout: Duration,
    ) -> Result<Vec<TopicDescription>>
    where
        S: AsRef<str> + ?Sized + 'a,
    {
        let names: Vec<&str> = topics.into_iter().map(AsRef::as_ref).collect();
        if names.is_empty() {
            return Ok(Vec::new());
        }
        if self.describe_topic_partitions_version.is_some() {
            self.describe_topics_dtp(
                &names,
                include_authorized_operations,
                partition_size_limit,
                timeout,
            )
            .await
        } else {
            self.describe_topics_metadata(&names, include_authorized_operations, timeout)
                .await
        }
    }

    /// Describe topics by TopicId (Java
    /// `describeTopics(TopicCollection.ofTopicIds)`).
    ///
    /// Metadata v12+ sends Topics of null Name + TopicId (Java
    /// `MetadataRequest.Builder`; v10 and v11 must not send TopicId).
    /// `AllowAutoTopicCreation` is false. Brokers that only speak v1–v11 return
    /// [`Error::Unsupported`]. Empty `ids` is a no-op. Unknown ids return
    /// `UNKNOWN_TOPIC_ID` (100) per topic with an empty name. See
    /// [`Self::describe_topics_by_id_with`].
    pub async fn describe_topics_by_id(
        &mut self,
        ids: &[[u8; 16]],
    ) -> Result<Vec<TopicDescription>> {
        self.describe_topics_by_id_with(ids, false).await
    }

    /// [`Self::describe_topics_by_id`] with Java
    /// `DescribeTopicsOptions.includeAuthorizedOperations`.
    ///
    /// Metadata v12+ sends IncludeTopicAuthorizedOperations (the flag exists from
    /// v8; TopicId on the request requires v12).
    pub async fn describe_topics_by_id_with(
        &mut self,
        ids: &[[u8; 16]],
        include_authorized_operations: bool,
    ) -> Result<Vec<TopicDescription>> {
        let timeout = self.cfg.request_timeout;
        self.describe_topics_by_id_with_timeout(ids, include_authorized_operations, timeout)
            .await
    }

    /// [`Self::describe_topics_by_id`] with its own deadline.
    pub async fn describe_topics_by_id_timeout(
        &mut self,
        ids: &[[u8; 16]],
        timeout: Duration,
    ) -> Result<Vec<TopicDescription>> {
        self.describe_topics_by_id_with_timeout(ids, false, timeout)
            .await
    }

    /// [`Self::describe_topics_by_id_with`] with its own deadline.
    pub async fn describe_topics_by_id_with_timeout(
        &mut self,
        ids: &[[u8; 16]],
        include_authorized_operations: bool,
        timeout: Duration,
    ) -> Result<Vec<TopicDescription>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        if self.metadata_version < 12 {
            return Err(Error::Unsupported(
                "broker does not support Metadata v12 topic IDs".into(),
            ));
        }
        let topics = MetadataRequestTopic::convert_from_ids(ids.iter().copied());
        self.fetch_metadata_request_with(Some(&topics), include_authorized_operations, timeout)
            .await?;
        Ok(topic_descriptions_including_unnamed(&self.metadata_image))
    }

    /// Java `describeTopics(TopicCollection)`.
    ///
    /// [`TopicCollection::Names`] is [`Self::describe_topics`]
    /// (DescribeTopicPartitions, Metadata fallback). [`TopicCollection::Ids`] is
    /// [`Self::describe_topics_by_id`] (Metadata v12+). Empty collections are a
    /// no-op.
    pub async fn describe_topics_for(
        &mut self,
        topics: &TopicCollection,
    ) -> Result<Vec<TopicDescription>> {
        self.describe_topics_for_with(topics, false).await
    }

    /// [`Self::describe_topics_for`] with its own deadline.
    pub async fn describe_topics_for_timeout(
        &mut self,
        topics: &TopicCollection,
        timeout: Duration,
    ) -> Result<Vec<TopicDescription>> {
        self.describe_topics_for_with_timeout(topics, false, timeout)
            .await
    }

    /// [`Self::describe_topics_for`] with Java
    /// `DescribeTopicsOptions.includeAuthorizedOperations`.
    pub async fn describe_topics_for_with(
        &mut self,
        topics: &TopicCollection,
        include_authorized_operations: bool,
    ) -> Result<Vec<TopicDescription>> {
        let timeout = self.cfg.request_timeout;
        self.describe_topics_for_with_timeout(topics, include_authorized_operations, timeout)
            .await
    }

    /// [`Self::describe_topics_for_with`] with its own deadline.
    pub async fn describe_topics_for_with_timeout(
        &mut self,
        topics: &TopicCollection,
        include_authorized_operations: bool,
        timeout: Duration,
    ) -> Result<Vec<TopicDescription>> {
        match topics {
            TopicCollection::Names(names) => {
                self.describe_topics_with_timeout(names, include_authorized_operations, timeout)
                    .await
            }
            TopicCollection::Ids(ids) => {
                let ids: Vec<[u8; 16]> = ids.iter().copied().map(Uuid::to_bytes).collect();
                self.describe_topics_by_id_with_timeout(
                    &ids,
                    include_authorized_operations,
                    timeout,
                )
                .await
            }
        }
    }

    /// Increase partition count (`CreatePartitions`).
    ///
    /// [`NewPartitions::total_count`] is the new total, not a delta. Sent to the
    /// controller. `timeout_ms` is CreatePartitions TimeoutMs. Java
    /// `CreatePartitionsOptions.retryOnQuotaViolation` defaults to `true`
    /// (KIP-599); use [`Self::create_partitions_with_quota_retry`] to disable.
    pub async fn create_partitions(
        &mut self,
        topics: &[NewPartitions],
        timeout_ms: i32,
        validate_only: bool,
    ) -> Result<Vec<TopicResult>> {
        let timeout = self.cfg.request_timeout;
        self.create_partitions_with(topics, timeout_ms, validate_only, timeout, true)
            .await
    }

    /// [`Self::create_partitions`] with its own timeout.
    ///
    /// `timeout` is the RPC deadline and CreatePartitions TimeoutMs.
    pub async fn create_partitions_timeout(
        &mut self,
        topics: &[NewPartitions],
        timeout: Duration,
        validate_only: bool,
    ) -> Result<Vec<TopicResult>> {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.create_partitions_with(topics, timeout_ms, validate_only, timeout, true)
            .await
    }

    /// [`Self::create_partitions`] with Java `CreatePartitionsOptions.retryOnQuotaViolation`.
    ///
    /// [`Self::create_partitions`] defaults this to `true` (KIP-599). When
    /// true, topics that return `THROTTLING_QUOTA_EXCEEDED` (89) are
    /// retried alone until the RPC deadline.
    pub async fn create_partitions_with_quota_retry(
        &mut self,
        topics: &[NewPartitions],
        timeout_ms: i32,
        validate_only: bool,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        let timeout = self.cfg.request_timeout;
        self.create_partitions_with(
            topics,
            timeout_ms,
            validate_only,
            timeout,
            retry_on_quota_violation,
        )
        .await
    }

    /// [`Self::create_partitions_with_quota_retry`] with its own timeout.
    ///
    /// `timeout` is the RPC deadline and CreatePartitions TimeoutMs.
    pub async fn create_partitions_timeout_with_quota_retry(
        &mut self,
        topics: &[NewPartitions],
        timeout: Duration,
        validate_only: bool,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.create_partitions_with(
            topics,
            timeout_ms,
            validate_only,
            timeout,
            retry_on_quota_violation,
        )
        .await
    }

    async fn create_partitions_with(
        &mut self,
        topics: &[NewPartitions],
        timeout_ms: i32,
        validate_only: bool,
        timeout: Duration,
        retry_on_quota_violation: bool,
    ) -> Result<Vec<TopicResult>> {
        let version = self.partitions_version.ok_or_else(|| {
            Error::Unsupported("broker does not support CreatePartitions v0-3".into())
        })?;
        self.call_controller_per_topic(
            (CREATE_PARTITIONS, version),
            topics,
            Instant::now() + timeout,
            retry_on_quota_violation,
            |buf, topics| {
                let topics = partitions_from_new(topics);
                encode_create_partitions_request(buf, version, &topics, timeout_ms, validate_only)
            },
            |body| Ok(decode_create_partitions_response(body, version)?.0),
        )
        .await
    }

    async fn describe_topics_metadata<T: AsRef<str> + Sync>(
        &mut self,
        names: &[T],
        include_authorized_operations: bool,
        timeout: Duration,
    ) -> Result<Vec<TopicDescription>> {
        let deadline = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        self.ensure_bootstrap(deadline).await?;
        let version = self.metadata_version;
        let mut encoded = BytesMut::new();
        encode_metadata_request_named(
            &mut encoded,
            version,
            Some(names),
            false,
            include_authorized_operations,
        )?;
        self.exchange_prepared_metadata(
            true,
            include_authorized_operations,
            deadline,
            version,
            &encoded,
        )
        .await?;
        Ok(topic_descriptions_for_names(&self.metadata_image, names))
    }
}

fn topic_listings_from(md: &MetadataResponse, list_internal: bool) -> Vec<TopicListing> {
    md.topics
        .iter()
        .filter(|t| t.error_code == 0)
        .filter(|t| list_internal || !t.is_internal)
        .filter_map(|t| {
            t.name.as_ref().map(|name| TopicListing {
                name: name.clone(),
                topic_id: t.topic_id,
                is_internal: t.is_internal,
            })
        })
        .collect()
}

fn topic_descriptions_including_unnamed(md: &MetadataResponse) -> Vec<TopicDescription> {
    let mut out = Vec::with_capacity(md.topics.len());
    for topic in &md.topics {
        out.push(topic_description_from(topic));
    }
    out
}

fn topic_descriptions_for_names<T: AsRef<str>>(
    md: &MetadataResponse,
    names: &[T],
) -> Vec<TopicDescription> {
    let mut slots: HashMap<&str, usize> = HashMap::with_capacity(md.topics.len());
    for (index, topic) in md.topics.iter().enumerate() {
        let Some(name) = topic.name.as_deref() else {
            continue;
        };
        if slots.contains_key(name) {
            continue;
        }
        let _ = slots.insert(name, index);
    }
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        let name = name.as_ref();
        out.push(
            match slots.get(name).and_then(|index| md.topics.get(*index)) {
                Some(topic) => topic_description_from(topic),
                None => TopicDescription::new(
                    name,
                    [0; 16],
                    false,
                    error::UNKNOWN_TOPIC_OR_PARTITION,
                    Vec::new(),
                ),
            },
        );
    }
    out
}

fn topic_description_from(t: &crate::protocol::api::TopicMetadata) -> TopicDescription {
    let name = t.name.clone().unwrap_or_default();
    let mut partitions = Vec::new();
    if t.error_code == 0 {
        partitions.reserve(t.partitions.len());
        for partition in &t.partitions {
            partitions.push(crate::PartitionInfo::from_partition_metadata(
                name.as_str(),
                partition,
            ));
        }
    }
    TopicDescription {
        name,
        topic_id: t.topic_id,
        is_internal: t.is_internal,
        error_code: t.error_code,
        partitions,
        authorized_operations: t.topic_authorized_operations,
    }
}

#[cfg(test)]
mod tests;
