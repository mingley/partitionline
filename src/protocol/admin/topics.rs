//! Topic codecs: CreateTopics, DeleteTopics and CreatePartitions.

use std::collections::HashMap;
use std::fmt;

use bytes::{Buf, BufMut, BytesMut};

use super::configs::{
    Config, ConfigEntry, ConfigSource, CONFIG_SOURCE_DEFAULT, CONFIG_TYPE_UNKNOWN,
};
use super::{get_i32_array, put_i32_array, response_vec};
use crate::error::{Error, Result};
use crate::protocol::buf;

/// Manual replica assignment for one CreateTopics partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaAssignment {
    /// Partition index.
    pub partition_index: i32,
    /// Replica broker ids.
    pub broker_ids: Vec<i32>,
}

/// Topic config key/value for CreateTopics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicConfig {
    /// Topic, resource, group, or feature name.
    pub name: String,
    /// Config value, or `None` when unset.
    pub value: Option<String>,
}

/// One topic in a CreateTopics request.
///
/// [`Self::error_result`] is Java `CreateTopicsRequest.getErrorResponse`
/// one topic (copy `Name`; TopicId stays zero; v5+ NumPartitions /
/// ReplicationFactor stay `-1`; Configs stay empty; `ErrorMessage` stays
/// the JSON default, null).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatableTopic {
    /// Topic, resource, group, or feature name.
    pub name: String,
    /// Partition count, or `-1` to use cluster default.
    pub num_partitions: i32,
    /// Replication factor, or `-1` to use cluster default.
    pub replication_factor: i16,
    /// Manual replica assignments. Empty means broker default.
    pub assignments: Vec<ReplicaAssignment>,
    /// Topic configs to set at create time.
    pub configs: Vec<TopicConfig>,
}

impl CreatableTopic {
    /// Java `CreateTopicsRequest.getErrorResponse` one topic.
    ///
    /// Sets `Name` and `ErrorCode`. TopicId stays zero. v5+
    /// `NumPartitions` / `ReplicationFactor` stay `-1`; Configs stay
    /// empty. `ErrorMessage` is the JSON default (null); official Java
    /// also sets the English `Errors.message` string. ThrottleTimeMs is
    /// a top-level field ([`CreateTopicsRequest::error_response`]); below
    /// v2 it is omitted even when that value is non-zero.
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> TopicResult {
        TopicResult::error(error_code, Some(self.name.as_str()), [0; 16])
    }
}

/// CreateTopics request body (classic v0–4; flexible v5–v7).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTopicsRequest {
    /// Topics in this request or response.
    pub topics: Vec<CreatableTopic>,
    /// Broker-side operation timeout in milliseconds.
    pub timeout_ms: i32,
    /// When true, validate without applying the change.
    pub validate_only: bool,
}

impl CreateTopicsRequest {
    /// Java `CreateTopicsRequest.NO_NUM_PARTITIONS`.
    pub const NO_NUM_PARTITIONS: i32 = -1;
    /// Java `CreateTopicsRequest.NO_REPLICATION_FACTOR`.
    pub const NO_REPLICATION_FACTOR: i16 = -1;

    /// Java `CreateTopicsRequest.getErrorResponse` Topics.
    ///
    /// Maps each request topic through [`CreatableTopic::error_result`].
    #[must_use]
    pub fn error_results(&self, error_code: i16) -> Vec<TopicResult> {
        self.topics
            .iter()
            .map(|topic| topic.error_result(error_code))
            .collect()
    }

    /// Java `CreateTopicsRequest.getErrorResponse`.
    ///
    /// Each topic name is written from the caller. TopicId stays zero.
    /// `ErrorMessage` stays the JSON default (null); official Java also
    /// sets the English `Errors.message` string. v5+ `NumPartitions` /
    /// `ReplicationFactor` stay `-1` and Configs stay empty.
    /// ThrottleTimeMs is written on v2+ from `throttle_time_ms`. Below v2
    /// the field is omitted even when that value is non-zero (Java only
    /// calls `setThrottleTimeMs` when `version() >= 2`). Decode fills `0`.
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        topics: &[CreatableTopic],
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_create_topics_error_response(buf, version, topics, error_code, throttle_time_ms)
    }

    /// Java `CreateTopicsRequest.Builder.build`.
    ///
    /// `validateOnly` on v0 is `UnsupportedVersionException`. Default
    /// partitions / replication factor ([`Self::NO_NUM_PARTITIONS`] /
    /// [`Self::NO_REPLICATION_FACTOR`]) below v4 when Assignments is
    /// empty is `UnsupportedVersionException` (Java's message says
    /// `CreateTopicRequest`). Non-empty Assignments skip that check.
    /// Empty Topics is success. Encode still writes independently after
    /// this helper. This crate speaks 0–7. This is not
    /// [`Self::error_response`] / [`Self::error_results`].
    pub fn build(version: i16, topics: &[CreatableTopic], validate_only: bool) -> Result<()> {
        create_topics_build_check(version, topics, validate_only)
    }
}

/// Per-topic result of CreateTopics / DeleteTopics.
///
/// Java `CreateTopicsResult.TopicMetadataAndConfig` plus the per-topic
/// error. DeleteTopics leaves [`Self::num_partitions`],
/// [`Self::replication_factor`], and [`Self::configs`] omitted (`-1` /
/// empty).
/// [`Self::error`] is Java `DeleteTopicsRequest.getErrorResponse` one topic
/// (empty Name when the request Name is null; `errorMessage` omitted).
/// [`CreatableTopic::error_result`] is Java `CreateTopicsRequest.getErrorResponse`
/// one topic (Name set, TopicId zero, v5+ fields omitted).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicResult {
    /// Topic name.
    pub name: String,
    /// Per-topic error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
    /// Topic UUID from CreateTopics v7 / DeleteTopics v6. Zero when omitted.
    pub topic_id: [u8; 16],
    /// Partition count from CreateTopics v5+, or `-1` when omitted.
    pub num_partitions: i32,
    /// Replication factor from CreateTopics v5+, or `-1` when omitted.
    pub replication_factor: i16,
    /// Topic configs from CreateTopics v5+ (KIP-525).
    pub configs: Vec<CreatedTopicConfig>,
}

impl TopicResult {
    /// Name plus per-topic error. CreateTopics v5+ fields are omitted.
    #[must_use]
    pub fn new(name: impl Into<String>, error_code: i16, error_message: Option<String>) -> Self {
        Self {
            name: name.into(),
            error_code,
            error_message,
            topic_id: [0; 16],
            num_partitions: CreateTopicsRequest::NO_NUM_PARTITIONS,
            replication_factor: CreateTopicsRequest::NO_REPLICATION_FACTOR,
            configs: Vec::new(),
        }
    }

    /// Java `DeleteTopicsRequest.getErrorResponse` one topic.
    ///
    /// Name is empty when the request Name is null (DeleteTopics v6 Name is
    /// nullable; encode writes null for an empty name). `errorMessage` is the
    /// JSON default (`null`). CreateTopics v5+ fields are omitted.
    #[must_use]
    pub fn error(error_code: i16, name: Option<&str>, topic_id: [u8; 16]) -> Self {
        Self {
            name: name.map(str::to_owned).unwrap_or_default(),
            error_code,
            error_message: None,
            topic_id,
            num_partitions: CreateTopicsRequest::NO_NUM_PARTITIONS,
            replication_factor: CreateTopicsRequest::NO_REPLICATION_FACTOR,
            configs: Vec::new(),
        }
    }

    /// Topic name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Per-topic error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Broker error message, when present.
    #[must_use]
    pub fn error_message(&self) -> Option<&str> {
        self.error_message.as_deref()
    }

    /// Java `CreateTopicsResult.numPartitions` (`-1` when omitted).
    #[must_use]
    pub fn num_partitions(&self) -> i32 {
        self.num_partitions
    }

    /// Java `CreateTopicsResult.replicationFactor` (`-1` when omitted).
    #[must_use]
    pub fn replication_factor(&self) -> i16 {
        self.replication_factor
    }

    /// CreateTopics v5+ Configs (KIP-525). Empty on DeleteTopics and
    /// on CreateTopics below v5.
    #[must_use]
    pub fn configs(&self) -> &[CreatedTopicConfig] {
        &self.configs
    }

    /// Java `CreateTopicsResult.config`.
    ///
    /// Builds [`Config`] from CreateTopics v5+ Configs (KIP-525). Type and
    /// documentation on each entry are unknown (Java `null`). Empty when
    /// the broker omitted Configs or the topic failed.
    #[must_use]
    pub fn config(&self) -> Config {
        Config::new(self.configs.iter().map(CreatedTopicConfig::to_config_entry))
    }
}

/// One config entry on a CreateTopics v5+ response (KIP-525).
///
/// [`std::fmt::Display`] is Java `ConfigEntry.toString` (type and documentation are
/// unknown). [`Debug`] redacts [`Self::value`] when [`Self::is_sensitive`]
/// is set.
#[derive(Clone, PartialEq, Eq)]
pub struct CreatedTopicConfig {
    /// Config key.
    pub name: String,
    /// Config value, or `None` when unset / sensitive.
    pub value: Option<String>,
    /// True when the broker will not change this key.
    pub read_only: bool,
    /// Kafka config source (`CONFIG_SOURCE_DYNAMIC_TOPIC`, …).
    pub config_source: i8,
    /// True when the value is redacted.
    pub is_sensitive: bool,
}

impl CreatedTopicConfig {
    /// Config key.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Config value, or `None` when unset / sensitive on the wire.
    #[must_use]
    pub fn value(&self) -> Option<&str> {
        self.value.as_deref()
    }

    /// Java `ConfigEntry.isReadOnly()`.
    #[must_use]
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Java `ConfigEntry.source()`.
    #[must_use]
    pub fn source(&self) -> ConfigSource {
        ConfigSource::from_id(self.config_source)
    }

    /// Java `ConfigEntry.isSensitive()`.
    #[must_use]
    pub fn is_sensitive(&self) -> bool {
        self.is_sensitive
    }

    /// Java `ConfigEntry.isDefault()`.
    #[must_use]
    pub fn is_default(&self) -> bool {
        self.config_source == CONFIG_SOURCE_DEFAULT
    }

    fn to_config_entry(&self) -> ConfigEntry {
        ConfigEntry {
            name: self.name.clone(),
            value: self.value.clone(),
            read_only: self.read_only,
            source: self.config_source,
            is_sensitive: self.is_sensitive,
            synonyms: Vec::new(),
            config_type: CONFIG_TYPE_UNKNOWN,
            documentation: None,
        }
    }
}

impl fmt::Debug for CreatedTopicConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Java `ConfigEntry.toString` prints `Redacted` when `isSensitive`.
        let value = if self.is_sensitive {
            Some("Redacted")
        } else {
            self.value.as_deref()
        };
        f.debug_struct("CreatedTopicConfig")
            .field("name", &self.name)
            .field("value", &value)
            .field("read_only", &self.read_only)
            .field("config_source", &self.config_source)
            .field("is_sensitive", &self.is_sensitive)
            .finish()
    }
}

impl fmt::Display for CreatedTopicConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.to_config_entry(), f)
    }
}

/// `true` when CreateTopics `version` is flexible.
///
/// v0–v4 are classic. v5 is the first flexible version (KIP-525 configs on
/// the response). v6 is the same layout (KIP-599 THROTTLING_QUOTA_EXCEEDED).
/// v7 adds TopicId UUID on the response (KIP-516). Kafka 4.0
/// `validVersions` is `2-7` (v0–v1 removed). This crate speaks 0–7.
/// v8+ is not spoken.
fn create_topics_flexible(version: i16) -> Result<bool> {
    match version {
        0..=4 => Ok(false),
        5..=7 => Ok(true),
        other => Err(Error::protocol(format!(
            "CreateTopics version {other} is not implemented"
        ))),
    }
}

/// Java `CreateTopicsResponse` helpers.
pub struct CreateTopicsResponse;

impl CreateTopicsResponse {
    /// Java `CreateTopicsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 3
    }

    /// Java `CreateTopicsResponse.errorCounts`.
    ///
    /// Counts per-topic error codes (including `NONE`).
    #[must_use]
    pub fn error_counts(topics: &[TopicResult]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for topic in topics {
            let count = counts.entry(topic.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }
}

fn create_topics_build_check(
    version: i16,
    topics: &[CreatableTopic],
    validate_only: bool,
) -> Result<()> {
    if validate_only && version == 0 {
        return Err(Error::Unsupported(
            "validateOnly is not supported in version 0 of CreateTopicsRequest".into(),
        ));
    }
    if version < 4 {
        let topics_with_defaults: Vec<&str> = topics
            .iter()
            .filter(|topic| topic.assignments.is_empty())
            .filter(|topic| {
                topic.num_partitions == CreateTopicsRequest::NO_NUM_PARTITIONS
                    || topic.replication_factor == CreateTopicsRequest::NO_REPLICATION_FACTOR
            })
            .map(|topic| topic.name.as_str())
            .collect();
        if !topics_with_defaults.is_empty() {
            return Err(Error::Unsupported(format!(
                "Creating topics with default partitions/replication factor are only supported in CreateTopicRequest version 4+. The following topics need values for partitions and replicas: [{}]",
                topics_with_defaults.join(", ")
            )));
        }
    }
    Ok(())
}

/// CreateTopics v0–7 (classic through v4; flexible from v5).
///
/// [`CreateTopicsRequest::build`] is Java
/// `CreateTopicsRequest.Builder.build` (rejects `validateOnly` on v0
/// and default partitions / replication factor below v4 when Assignments
/// is empty). Encode still writes independently after that helper.
pub fn encode_create_topics_request(
    buf: &mut BytesMut,
    version: i16,
    req: &CreateTopicsRequest,
) -> crate::error::Result<()> {
    let validate_only = req.validate_only;
    let timeout_ms = req.timeout_ms;
    let topics = &req.topics;
    let flexible = create_topics_flexible(version)?;
    create_topics_build_check(version, topics, validate_only)?;
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        buf::put_string(buf, flexible, Some(&topic.name))?;
        buf.put_i32(topic.num_partitions);
        buf.put_i16(topic.replication_factor);
        let assignments = &topic.assignments;
        buf::put_array_len(buf, flexible, Some(assignments.len()))?;
        for assignment in assignments {
            buf.put_i32(assignment.partition_index);
            put_i32_array(buf, flexible, &assignment.broker_ids)?;
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        let configs = &topic.configs;
        buf::put_array_len(buf, flexible, Some(configs.len()))?;
        for config in configs {
            buf::put_string(buf, flexible, Some(&config.name))?;
            buf::put_string(buf, flexible, config.value.as_deref())?;
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    buf.put_i32(timeout_ms);
    if version >= 1 {
        buf.put_u8(u8::from(validate_only));
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a CreateTopics request.
pub fn decode_create_topics_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<CreateTopicsRequest> {
    let flexible = create_topics_flexible(version)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = buf::get_string(buf, flexible)?.unwrap_or_default();
        let num_partitions = buf::get_i32(buf)?;
        let replication_factor = buf::get_i16(buf)?;
        let an = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut assignments = Vec::with_capacity(an);
        for _ in 0..an {
            let partition_index = buf::get_i32(buf)?;
            let broker_ids = get_i32_array(buf, flexible)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            assignments.push(ReplicaAssignment {
                partition_index,
                broker_ids,
            });
        }
        let cn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut configs = Vec::with_capacity(cn);
        for _ in 0..cn {
            let name = buf::get_string(buf, flexible)?.unwrap_or_default();
            let value = buf::get_string(buf, flexible)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            configs.push(TopicConfig { name, value });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topics.push(CreatableTopic {
            name,
            num_partitions,
            replication_factor,
            assignments,
            configs,
        });
    }
    let timeout_ms = buf::get_i32(buf)?;
    let validate_only = if version >= 1 {
        buf::get_bool(buf)?
    } else {
        false
    };
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(CreateTopicsRequest {
        topics,
        timeout_ms,
        validate_only,
    })
}

/// Encode a CreateTopics response.
///
/// Throttle is the JSON default (`0`) on v2+.
pub fn encode_create_topics_response(
    buf: &mut BytesMut,
    version: i16,
    results: &[TopicResult],
) -> crate::error::Result<()> {
    encode_create_topics_response_with_throttle(buf, version, results, 0)
}

/// Encode CreateTopics v0–v7 with ThrottleTimeMs.
///
/// Below v2 ThrottleTimeMs is omitted even when the body has a non-zero
/// value. Decode fills `0`. v5+ is flexible. v7 writes TopicId. Kafka
/// 4.0 `validVersions` is `2-7` (v0–v1 removed); this crate still
/// speaks 0–7.
pub fn encode_create_topics_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    results: &[TopicResult],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = create_topics_flexible(version)?;
    if version >= 2 {
        buf.put_i32(throttle_time_ms);
    }
    buf::put_array_len(buf, flexible, Some(results.len()))?;
    for r in results {
        buf::put_string(buf, flexible, Some(&r.name))?;
        if version >= 7 {
            buf.extend_from_slice(&r.topic_id);
        }
        buf.put_i16(r.error_code);
        if version >= 1 {
            buf::put_string(buf, flexible, r.error_message.as_deref())?;
        }
        if version >= 5 {
            buf.put_i32(r.num_partitions);
            buf.put_i16(r.replication_factor);
            buf::put_array_len(buf, true, Some(r.configs.len()))?;
            for c in &r.configs {
                buf::put_compact_string(buf, Some(&c.name))?;
                buf::put_compact_string(buf, c.value.as_deref())?;
                buf.put_u8(u8::from(c.read_only));
                buf.put_i8(c.config_source);
                buf.put_u8(u8::from(c.is_sensitive));
                buf::put_empty_tagged_fields(buf);
            }
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// CreateTopics error body written from the request names.
///
/// The bytes match [`CreatableTopic::error_result`]: zero topic id, null
/// error message, and the v5+ partition, replication, and config defaults.
fn encode_create_topics_error_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[CreatableTopic],
    error_code: i16,
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = create_topics_flexible(version)?;
    if version >= 2 {
        buf.put_i32(throttle_time_ms);
    }
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        buf::put_string(buf, flexible, Some(&topic.name))?;
        if version >= 7 {
            buf.extend_from_slice(&[0u8; 16]);
        }
        buf.put_i16(error_code);
        if version >= 1 {
            buf::put_string(buf, flexible, None)?;
        }
        if version >= 5 {
            buf.put_i32(CreateTopicsRequest::NO_NUM_PARTITIONS);
            buf.put_i16(CreateTopicsRequest::NO_REPLICATION_FACTOR);
            buf::put_array_len(buf, true, Some(0))?;
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a CreateTopics response.
///
/// Returns `(topics, throttle_time_ms)`. Below v2 ThrottleTimeMs is
/// omitted; decode fills `0`. v0 fills `ErrorMessage` `None`. Below v5
/// NumPartitions / ReplicationFactor are `-1` and Configs empty. Below
/// v7 TopicId is zeros.
pub fn decode_create_topics_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<TopicResult>, i32)> {
    let flexible = create_topics_flexible(version)?;
    let throttle_time_ms = if version >= 2 { buf::get_i32(buf)? } else { 0 };
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut out = response_vec(n);
    for _ in 0..n {
        let name = buf::get_string(buf, flexible)?.unwrap_or_default();
        let topic_id = if version >= 7 {
            buf::get_uuid(buf)?
        } else {
            [0u8; 16]
        };
        let error_code = buf::get_i16(buf)?;
        let error_message = if version >= 1 {
            buf::get_string(buf, flexible)?
        } else {
            None
        };
        let (num_partitions, replication_factor, configs) = if version >= 5 {
            let num_partitions = buf::get_i32(buf)?;
            let replication_factor = buf::get_i16(buf)?;
            let cn = buf::get_array_len(buf, true)?.unwrap_or(0);
            let mut configs = response_vec(cn);
            for _ in 0..cn {
                let cname = buf::get_compact_string(buf)?.unwrap_or_default();
                let value = buf::get_compact_string(buf)?;
                let read_only = buf::get_bool(buf)?;
                let config_source = buf::get_i8(buf)?;
                let is_sensitive = buf::get_bool(buf)?;
                buf::skip_tagged_fields(buf)?;
                configs.push(CreatedTopicConfig {
                    name: cname,
                    value,
                    read_only,
                    config_source,
                    is_sensitive,
                });
            }
            buf::skip_tagged_fields(buf)?;
            (num_partitions, replication_factor, configs)
        } else {
            (-1, -1, Vec::new())
        };
        out.push(TopicResult {
            name,
            error_code,
            error_message,
            topic_id,
            num_partitions,
            replication_factor,
            configs,
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((out, throttle_time_ms))
}

/// `true` when DeleteTopics `version` is flexible.
///
/// v0–v3 are classic TopicNames. v4 is the first flexible version.
/// v5 is the same request (ErrorMessage on the response, KIP-599).
/// v6 replaces TopicNames with Topics of Name + TopicId (KIP-516).
/// Kafka 4.0 `validVersions` is `1-6` (v0 removed). This crate speaks
/// 0–6. v7+ is not spoken.
fn delete_topics_flexible(version: i16) -> Result<bool> {
    match version {
        0..=3 => Ok(false),
        4..=6 => Ok(true),
        other => Err(Error::protocol(format!(
            "DeleteTopics version {other} is not implemented"
        ))),
    }
}

/// Java `DeleteTopicsResponse` helpers.
pub struct DeleteTopicsResponse;

impl DeleteTopicsResponse {
    /// Java `DeleteTopicsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 2
    }

    /// Java `DeleteTopicsResponse.errorCounts`.
    ///
    /// Counts per-topic error codes (including `NONE`).
    #[must_use]
    pub fn error_counts(topics: &[TopicResult]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for topic in topics {
            let count = counts.entry(topic.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }
}

/// One topic in a DeleteTopics v6 Topics array (KIP-516).
///
/// Java `deleteTopics(Collection<String>)` sends [`Self::by_name`]
/// (Name set, TopicId zero). Java `deleteTopics(TopicCollection.ofTopicIds)`
/// sends [`Self::by_id`] (Name null, TopicId set).
/// [`Self::error_result`] is Java `DeleteTopicsRequest.getErrorResponse` one
/// topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteTopicState {
    /// Topic name, or `None` when deleting by TopicId.
    pub name: Option<String>,
    /// Topic UUID. Zero when deleting by name.
    pub topic_id: [u8; 16],
}

impl DeleteTopicState {
    /// Name-based delete (TopicId zero).
    #[must_use]
    pub fn by_name(name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
            topic_id: [0; 16],
        }
    }

    /// Id-based delete (Name null).
    #[must_use]
    pub fn by_id(topic_id: [u8; 16]) -> Self {
        Self {
            name: None,
            topic_id,
        }
    }

    /// Java `DeleteTopicsRequest.getErrorResponse` one topic.
    ///
    /// ThrottleTimeMs is a top-level field
    /// ([`DeleteTopicsRequest::error_response`]); below v1 it is omitted
    /// even when that value is non-zero.
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> TopicResult {
        TopicResult::error(error_code, self.name.as_deref(), self.topic_id)
    }
}

/// Java `DeleteTopicsRequest` helpers.
pub struct DeleteTopicsRequest;

impl DeleteTopicsRequest {
    /// Java `DeleteTopicsRequest.topicIds`.
    ///
    /// Empty below DeleteTopics v6. Otherwise each request topic's TopicId
    /// (zeros when deleting by name).
    #[must_use]
    pub fn topic_ids(version: i16, topics: &[DeleteTopicState]) -> Vec<[u8; 16]> {
        if version >= 6 {
            topics.iter().map(|topic| topic.topic_id).collect()
        } else {
            Vec::new()
        }
    }

    /// Java `DeleteTopicsRequest.topicNames`.
    ///
    /// v6+ each Topic's Name (`None` when deleting by TopicId). Below v6 Java
    /// returns the TopicNames list, so id-only (null Name) entries are
    /// omitted.
    #[must_use]
    pub fn topic_names(version: i16, topics: &[DeleteTopicState]) -> Vec<Option<&str>> {
        if version >= 6 {
            topics.iter().map(|topic| topic.name.as_deref()).collect()
        } else {
            topics
                .iter()
                .filter_map(|topic| topic.name.as_deref())
                .map(Some)
                .collect()
        }
    }

    /// Java `DeleteTopicsRequest.topics`.
    ///
    /// v6+ is `topics` as-is (including empty; TopicId kept). Below v6 Java
    /// reads TopicNames, not Topics: each Name becomes a `DeleteTopicState`
    /// with TopicId zeros (JSON default). Id-only (null Name) entries below
    /// v6 are dropped, unlike v6+ which keeps them. A named entry's TopicId
    /// is zeroed below v6 even when the input had one. Distinct from
    /// [`Self::topic_names`], which returns names, and [`Self::topic_ids`],
    /// which is empty below v6 rather than a filtered state list.
    #[must_use]
    pub fn topics(version: i16, topics: &[DeleteTopicState]) -> Vec<DeleteTopicState> {
        if version >= 6 {
            topics.to_vec()
        } else {
            topics
                .iter()
                .filter_map(|topic| topic.name.as_deref().map(DeleteTopicState::by_name))
                .collect()
        }
    }

    /// Java `DeleteTopicsRequest.numberOfTopics`.
    ///
    /// v6+ is `data.topics().size()`. Below v6 is `data.topicNames().size()`.
    /// Distinct from [`Self::topics`], which below v6 drops id-only
    /// (null Name) entries: this count uses the raw TopicNames list,
    /// including empty strings. v6+ ignores `topic_names` even when
    /// non-empty ([`Self::build`] is the rewrite that copies names into
    /// Topics). Empty is 0. This crate speaks 0–6. This is not
    /// [`Self::topic_ids`] / [`Self::topic_names`] / [`Self::topics`] /
    /// [`Self::build`].
    #[must_use]
    pub fn number_of_topics(
        version: i16,
        topic_names: &[String],
        topics: &[DeleteTopicState],
    ) -> usize {
        if version >= 6 {
            topics.len()
        } else {
            topic_names.len()
        }
    }

    /// Java `DeleteTopicsRequest.Builder.build`.
    ///
    /// v6+ with a non-empty TopicNames list **replaces** Topics with one
    /// `DeleteTopicState` per name (TopicId zeros). An empty TopicNames
    /// list leaves Topics as-is, including id-only deletes. A list of
    /// empty strings is still present (`!isEmpty()`) and replaces Topics.
    /// Below v6 Topics is not rewritten. Encode still has separate name
    /// and state paths; this is the Builder rewrite. Distinct from
    /// [`Self::topics`], which reads the version-appropriate field.
    #[must_use]
    pub fn build(
        version: i16,
        topic_names: &[String],
        topics: &[DeleteTopicState],
    ) -> Vec<DeleteTopicState> {
        if version >= 6 && !topic_names.is_empty() {
            topic_names
                .iter()
                .map(|name| DeleteTopicState::by_name(name.clone()))
                .collect()
        } else {
            topics.to_vec()
        }
    }

    /// Java `DeleteTopicsRequest.getErrorResponse`.
    ///
    /// Each topic name and TopicId is written from the caller.
    /// `ErrorMessage` stays the JSON default (null); official Java does
    /// not set it. ThrottleTimeMs is written on v1+ from
    /// `throttle_time_ms`. Below v1 the field is omitted even when that
    /// value is non-zero (Java only calls `setThrottleTimeMs` when
    /// `version() >= 1`). Decode fills `0`.
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        topics: &[DeleteTopicState],
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_delete_topics_error_response(buf, version, topics, error_code, throttle_time_ms)
    }
}

/// DeleteTopics v0–6 (classic through v3; flexible from v4).
///
/// Name-based: v6 sends Topics of Name + zero TopicId (Java
/// `deleteTopics(Collection<String>)`). For TopicId deletes, use
/// [`encode_delete_topics_states_request`].
pub fn encode_delete_topics_request(
    buf: &mut BytesMut,
    version: i16,
    names: &[String],
    timeout_ms: i32,
) -> crate::error::Result<()> {
    let flexible = delete_topics_flexible(version)?;
    if version >= 6 {
        buf::put_array_len(buf, true, Some(names.len()))?;
        for name in names {
            buf::put_compact_string(buf, Some(name))?;
            buf.extend_from_slice(&[0u8; 16]);
            buf::put_empty_tagged_fields(buf);
        }
    } else {
        buf::put_array_len(buf, flexible, Some(names.len()))?;
        for name in names {
            buf::put_string(buf, flexible, Some(name))?;
        }
    }
    buf.put_i32(timeout_ms);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// DeleteTopics Topics of N (v6 Name + TopicId; v0–5 TopicNames).
///
/// Java `deleteTopics(TopicCollection.ofTopicIds)` sends Name null and
/// TopicId set. Brokers below v6 have no TopicId field: Name-only.
pub fn encode_delete_topics_states_request(
    buf: &mut BytesMut,
    version: i16,
    topics: &[DeleteTopicState],
    timeout_ms: i32,
) -> crate::error::Result<()> {
    encode_delete_topic_list(buf, version, topics, timeout_ms)
}

pub(crate) fn encode_delete_topic_list(
    buf: &mut BytesMut,
    version: i16,
    topics: &[DeleteTopicState],
    timeout_ms: i32,
) -> crate::error::Result<()> {
    let flexible = delete_topics_flexible(version)?;
    if version >= 6 {
        buf::put_array_len(buf, true, Some(topics.len()))?;
        for topic in topics {
            buf::put_compact_string(buf, topic.name.as_deref())?;
            buf.extend_from_slice(&topic.topic_id);
            buf::put_empty_tagged_fields(buf);
        }
    } else {
        buf::put_array_len(buf, flexible, Some(topics.len()))?;
        for topic in topics {
            buf::put_string(buf, flexible, topic.name.as_deref())?;
        }
    }
    buf.put_i32(timeout_ms);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a DeleteTopics request: `(names, timeout_ms)`.
///
/// v6 Topics entries with a null Name are skipped (id-based deletes).
/// See [`decode_delete_topics_states_request`] for every Topics entry.
pub fn decode_delete_topics_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<String>, i32)> {
    let (topics, timeout_ms) = decode_delete_topics_states_request(buf, version)?;
    let names = topics
        .into_iter()
        .filter_map(|t| t.name.filter(|n| !n.is_empty()))
        .collect();
    Ok((names, timeout_ms))
}

/// Decode DeleteTopics: every topic (Name and/or TopicId) plus TimeoutMs.
pub fn decode_delete_topics_states_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<DeleteTopicState>, i32)> {
    let flexible = delete_topics_flexible(version)?;
    let mut topics = Vec::new();
    if version >= 6 {
        let n = buf::get_array_len(buf, true)?.unwrap_or(0);
        topics.reserve(n);
        for _ in 0..n {
            let name = buf::get_compact_string(buf)?;
            let topic_id = buf::get_uuid(buf)?;
            buf::skip_tagged_fields(buf)?;
            topics.push(DeleteTopicState { name, topic_id });
        }
    } else {
        let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        topics.reserve(n);
        for _ in 0..n {
            topics.push(DeleteTopicState {
                name: buf::get_string(buf, flexible)?,
                topic_id: [0; 16],
            });
        }
    }
    let timeout_ms = buf::get_i32(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((topics, timeout_ms))
}

/// Encode a DeleteTopics response.
///
/// Throttle is the JSON default (`0`) on v1+.
pub fn encode_delete_topics_response(
    buf: &mut BytesMut,
    version: i16,
    results: &[TopicResult],
) -> crate::error::Result<()> {
    encode_delete_topics_response_with_throttle(buf, version, results, 0)
}

/// Encode DeleteTopics v0–v6 with ThrottleTimeMs.
///
/// Below v1 ThrottleTimeMs is omitted even when the body has a non-zero
/// value. Decode fills `0`. v4+ is flexible. v5 writes ErrorMessage. v6
/// writes TopicId. Kafka 4.0 `validVersions` is `1-6` (v0 removed); this
/// crate still speaks 0–6.
pub fn encode_delete_topics_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    results: &[TopicResult],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = delete_topics_flexible(version)?;
    if version >= 1 {
        buf.put_i32(throttle_time_ms);
    }
    buf::put_array_len(buf, flexible, Some(results.len()))?;
    for r in results {
        if version >= 6 {
            buf::put_compact_string(
                buf,
                if r.name.is_empty() {
                    None
                } else {
                    Some(r.name.as_str())
                },
            )?;
            buf.extend_from_slice(&r.topic_id);
        } else {
            buf::put_string(buf, flexible, Some(&r.name))?;
        }
        buf.put_i16(r.error_code);
        if version >= 5 {
            buf::put_string(buf, true, r.error_message.as_deref())?;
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

/// DeleteTopics error body written from the request topics.
///
/// The bytes match [`DeleteTopicState::error_result`]: a missing name is
/// an empty string below v6 and a null name on v6+, and the error message
/// stays null.
fn encode_delete_topics_error_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[DeleteTopicState],
    error_code: i16,
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = delete_topics_flexible(version)?;
    if version >= 1 {
        buf.put_i32(throttle_time_ms);
    }
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        if version >= 6 {
            let name = topic.name.as_deref().filter(|name| !name.is_empty());
            buf::put_compact_string(buf, name)?;
            buf.extend_from_slice(&topic.topic_id);
        } else {
            buf::put_string(buf, flexible, Some(topic.name.as_deref().unwrap_or("")))?;
        }
        buf.put_i16(error_code);
        if version >= 5 {
            buf::put_string(buf, true, None)?;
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

/// Decode a DeleteTopics response.
///
/// Returns `(topics, throttle_time_ms)`. Below v1 ThrottleTimeMs is
/// omitted; decode fills `0`. Below v5 ErrorMessage is `None`. Below v6
/// TopicId is zeros.
pub fn decode_delete_topics_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<TopicResult>, i32)> {
    let flexible = delete_topics_flexible(version)?;
    let throttle_time_ms = if version >= 1 { buf::get_i32(buf)? } else { 0 };
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut out = response_vec(n);
    for _ in 0..n {
        let (name, topic_id) = if version >= 6 {
            let name = buf::get_compact_string(buf)?.unwrap_or_default();
            let topic_id = buf::get_uuid(buf)?;
            (name, topic_id)
        } else {
            (
                buf::get_string(buf, flexible)?.unwrap_or_default(),
                [0u8; 16],
            )
        };
        let error_code = buf::get_i16(buf)?;
        let error_message = if version >= 5 {
            buf::get_string(buf, true)?
        } else {
            None
        };
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        out.push(TopicResult {
            name,
            error_code,
            error_message,
            topic_id,
            num_partitions: -1,
            replication_factor: -1,
            configs: Vec::new(),
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((out, throttle_time_ms))
}

/// `true` when CreatePartitions `version` is flexible.
///
/// v0–v1 are classic (v1 is quota-throttle timing only). v2 is the
/// first flexible version. v3 is the same layout (KIP-599
/// THROTTLING_QUOTA_EXCEEDED). Kafka 4.0 `validVersions` is `0-3`.
/// This crate speaks 0–3. v4+ is not spoken.
fn create_partitions_flexible(version: i16) -> Result<bool> {
    match version {
        0..=1 => Ok(false),
        2..=3 => Ok(true),
        other => Err(Error::protocol(format!(
            "CreatePartitions version {other} is not implemented"
        ))),
    }
}

/// Java `CreatePartitionsResponse` helpers.
pub struct CreatePartitionsResponse;

impl CreatePartitionsResponse {
    /// Java `CreatePartitionsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 1
    }

    /// Java `CreatePartitionsResponse.errorCounts`.
    ///
    /// Counts per-topic error codes (including `NONE`).
    #[must_use]
    pub fn error_counts(topics: &[TopicResult]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for topic in topics {
            let count = counts.entry(topic.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }
}

/// One CreatePartitions topic (name, new total count, replica assignments).
///
/// `assignments = None` is a null Assignments array: the broker assigns
/// replicas (Java `NewPartitions.increaseTo(int)`). `Some` is Java
/// `increaseTo(int, List<List<Integer>>)`.
/// [`Self::error_result`] is Java `CreatePartitionsRequest.getErrorResponse`
/// one topic (copy `Name`; `ErrorMessage` stays the JSON default, null).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatePartitionsTopic {
    /// Topic name.
    pub name: String,
    /// New total partition count (not a delta).
    pub count: i32,
    /// Replica assignments for the new partitions, or `None` (null).
    pub assignments: Option<Vec<Vec<i32>>>,
}

impl CreatePartitionsTopic {
    /// Topic `name` at `count` partitions; broker assigns replicas.
    #[must_use]
    pub fn new(name: impl Into<String>, count: i32) -> Self {
        Self {
            name: name.into(),
            count,
            assignments: None,
        }
    }

    /// Java `CreatePartitionsRequest.getErrorResponse` one topic.
    ///
    /// Sets `Name` and `ErrorCode`. `ErrorMessage` is the JSON default
    /// (null); official Java also sets the English `Errors.message`
    /// string. Request count and assignments are not copied. Throttle
    /// is the JSON default (`0`); [`encode_create_partitions_response`]
    /// still writes `0`. Official Java `getErrorResponse` also sets
    /// `throttleTimeMs` from the argument.
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> TopicResult {
        TopicResult::error(error_code, Some(self.name.as_str()), [0; 16])
    }

    /// Java `CreatePartitionsRequest.getErrorResponse` Results.
    ///
    /// Maps each request topic through [`Self::error_result`].
    #[must_use]
    pub fn error_results(topics: &[Self], error_code: i16) -> Vec<TopicResult> {
        topics
            .iter()
            .map(|topic| topic.error_result(error_code))
            .collect()
    }
}

/// Java `CreatePartitionsRequest` helpers.
pub struct CreatePartitionsRequest;

impl CreatePartitionsRequest {
    /// Java `CreatePartitionsRequest.getErrorResponse`.
    ///
    /// Each topic name is written from the caller. `ErrorMessage` stays
    /// the JSON default (null); official Java also sets the English
    /// `Errors.message` string. Request count and assignments are not
    /// written. ThrottleTimeMs is written on every spoken version from
    /// `throttle_time_ms` (Java always calls `setThrottleTimeMs`).
    /// Convenience encode still writes `0`. This crate speaks 0–3. This
    /// is not [`CreatePartitionsTopic::error_result`] /
    /// [`CreatePartitionsTopic::error_results`] leftover /
    /// [`CreatePartitionsResponse::error_counts`].
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        topics: &[CreatePartitionsTopic],
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_create_partitions_error_response(buf, version, topics, error_code, throttle_time_ms)
    }
}

/// Topics, TimeoutMs, and ValidateOnly from a CreatePartitions request.
type CreatePartitionsDecoded = (Vec<CreatePartitionsTopic>, i32, bool);

/// CreatePartitions v0–3 (classic through v1; flexible from v2).
pub fn encode_create_partitions_request(
    buf: &mut BytesMut,
    version: i16,
    topics: &[CreatePartitionsTopic],
    timeout_ms: i32,
    validate_only: bool,
) -> crate::error::Result<()> {
    let flexible = create_partitions_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        buf::put_string(buf, flexible, Some(&topic.name))?;
        buf.put_i32(topic.count);
        match topic.assignments.as_deref() {
            None => buf::put_array_len(buf, flexible, None)?,
            Some(assignments) => {
                buf::put_array_len(buf, flexible, Some(assignments.len()))?;
                for brokers in assignments {
                    put_i32_array(buf, flexible, brokers)?;
                    if flexible {
                        buf::put_empty_tagged_fields(buf);
                    }
                }
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    buf.put_i32(timeout_ms);
    buf.put_u8(u8::from(validate_only));
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a CreatePartitions request: topics, TimeoutMs, and
/// `validate_only`.
pub fn decode_create_partitions_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<CreatePartitionsDecoded> {
    let flexible = create_partitions_flexible(version)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = buf::get_string(buf, flexible)?.unwrap_or_default();
        let count = buf::get_i32(buf)?;
        let assignments = match buf::get_array_len(buf, flexible)? {
            None => None,
            Some(an) => {
                let mut assignments = Vec::with_capacity(an);
                for _ in 0..an {
                    let brokers = get_i32_array(buf, flexible)?;
                    if flexible {
                        buf::skip_tagged_fields(buf)?;
                    }
                    assignments.push(brokers);
                }
                Some(assignments)
            }
        };
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topics.push(CreatePartitionsTopic {
            name,
            count,
            assignments,
        });
    }
    let timeout_ms = buf::get_i32(buf)?;
    let validate_only = buf::get_bool(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((topics, timeout_ms, validate_only))
}

/// Encode a CreatePartitions response.
///
/// ThrottleTimeMs is the JSON default (`0`) on every spoken version
/// (JSON `0+`).
pub fn encode_create_partitions_response(
    buf: &mut BytesMut,
    version: i16,
    results: &[TopicResult],
) -> crate::error::Result<()> {
    encode_create_partitions_response_with_throttle(buf, version, results, 0)
}

/// Encode CreatePartitions v0–v3 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on every spoken version.
/// v0–v1 are classic. v2–v3 are flexible. v3 is the same layout
/// (KIP-599). Kafka 4.0 `validVersions` is `0-3`. This crate speaks
/// 0–3. v4+ is not spoken.
pub fn encode_create_partitions_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    results: &[TopicResult],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = create_partitions_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(results.len()))?;
    for r in results {
        buf::put_string(buf, flexible, Some(&r.name))?;
        buf.put_i16(r.error_code);
        buf::put_string(buf, flexible, r.error_message.as_deref())?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// CreatePartitions error body written from the request topic names.
///
/// The bytes match [`CreatePartitionsTopic::error_result`]: null error
/// message. Request counts and assignments are omitted.
fn encode_create_partitions_error_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[CreatePartitionsTopic],
    error_code: i16,
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = create_partitions_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        buf::put_string(buf, flexible, Some(&topic.name))?;
        buf.put_i16(error_code);
        buf::put_string(buf, flexible, None)?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a CreatePartitions response.
///
/// Returns `(topics, throttle_time_ms)`. ThrottleTimeMs is JSON `0+`
/// (always on the wire).
pub fn decode_create_partitions_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<TopicResult>, i32)> {
    let flexible = create_partitions_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut out = response_vec(n);
    for _ in 0..n {
        let name = buf::get_string(buf, flexible)?.unwrap_or_default();
        let error_code = buf::get_i16(buf)?;
        let error_message = buf::get_string(buf, flexible)?;
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        out.push(TopicResult::new(name, error_code, error_message));
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((out, throttle_time_ms))
}

#[cfg(test)]
mod tests;
