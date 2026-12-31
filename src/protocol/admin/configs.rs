//! Config codecs: DescribeConfigs, AlterConfigs, IncrementalAlterConfigs and ListConfigResources.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;

use bytes::{Buf, BufMut, BytesMut};

use super::topics::TopicConfig;
use super::{
    get_string_array, put_string_array, response_vec, write_java_bracket_list,
    write_java_nullable_str,
};
use crate::error::{ApiError, Error, Result};
use crate::protocol::buf;

/// Config resource type for a topic (`DescribeConfigs` / `AlterConfigs`).
pub const RESOURCE_TOPIC: i8 = 2;

/// Config resource type for a broker.
pub const RESOURCE_BROKER: i8 = 4;

/// Config resource type for broker logger (KIP-1142 ListConfigResources).
pub const RESOURCE_BROKER_LOGGER: i8 = 8;

/// Config resource type for client metrics (KIP-714 / KIP-1142).
pub const RESOURCE_CLIENT_METRICS: i8 = 16;

/// Config resource type for consumer groups (KIP-1142).
pub const RESOURCE_GROUP: i8 = 32;

/// Config source: unknown (Java `ConfigSource.UNKNOWN`; alterConfigs entries).
pub const CONFIG_SOURCE_UNKNOWN: i8 = 0;

/// Config source: dynamic topic config (Java `DYNAMIC_TOPIC_CONFIG`).
pub const CONFIG_SOURCE_DYNAMIC_TOPIC: i8 = 1;

/// Config source: dynamic broker config.
pub const CONFIG_SOURCE_DYNAMIC_BROKER: i8 = 2;

/// Config source: dynamic default broker config.
pub const CONFIG_SOURCE_DYNAMIC_DEFAULT_BROKER: i8 = 3;

/// Config source: static broker config (`server.properties`).
pub const CONFIG_SOURCE_STATIC_BROKER: i8 = 4;

/// Config source: default (Java `DEFAULT_CONFIG`).
pub const CONFIG_SOURCE_DEFAULT: i8 = 5;

/// Config source: dynamic broker logger config.
pub const CONFIG_SOURCE_DYNAMIC_BROKER_LOGGER: i8 = 6;

/// Config source: dynamic client metrics config.
pub const CONFIG_SOURCE_DYNAMIC_CLIENT_METRICS: i8 = 7;

/// Config source: dynamic group config.
pub const CONFIG_SOURCE_DYNAMIC_GROUP: i8 = 8;

/// DescribeConfigs v3+ ConfigType: unknown (Java `ConfigType.UNKNOWN`).
pub const CONFIG_TYPE_UNKNOWN: i8 = 0;

/// DescribeConfigs v3+ ConfigType: boolean.
pub const CONFIG_TYPE_BOOLEAN: i8 = 1;

/// DescribeConfigs v3+ ConfigType: string.
pub const CONFIG_TYPE_STRING: i8 = 2;

/// DescribeConfigs v3+ ConfigType: int.
pub const CONFIG_TYPE_INT: i8 = 3;

/// DescribeConfigs v3+ ConfigType: short.
pub const CONFIG_TYPE_SHORT: i8 = 4;

/// DescribeConfigs v3+ ConfigType: long.
pub const CONFIG_TYPE_LONG: i8 = 5;

/// DescribeConfigs v3+ ConfigType: double.
pub const CONFIG_TYPE_DOUBLE: i8 = 6;

/// DescribeConfigs v3+ ConfigType: list.
pub const CONFIG_TYPE_LIST: i8 = 7;

/// DescribeConfigs v3+ ConfigType: class.
pub const CONFIG_TYPE_CLASS: i8 = 8;

/// DescribeConfigs v3+ ConfigType: password.
pub const CONFIG_TYPE_PASSWORD: i8 = 9;

/// Java `ConfigEntry.ConfigSource` (DescribeConfigs ConfigSource on the wire).
///
/// Wire ids match `DescribeConfigsResponse.ConfigSource.id`, not Java enum
/// ordinals (`DYNAMIC_TOPIC_CONFIG` is `1`, not `0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i8)]
pub enum ConfigSource {
    /// Java `UNKNOWN` (wire `0`).
    Unknown = CONFIG_SOURCE_UNKNOWN,
    /// Java `DYNAMIC_TOPIC_CONFIG` (wire `1`).
    DynamicTopic = CONFIG_SOURCE_DYNAMIC_TOPIC,
    /// Java `DYNAMIC_BROKER_CONFIG` (wire `2`).
    DynamicBroker = CONFIG_SOURCE_DYNAMIC_BROKER,
    /// Java `DYNAMIC_DEFAULT_BROKER_CONFIG` (wire `3`).
    DynamicDefaultBroker = CONFIG_SOURCE_DYNAMIC_DEFAULT_BROKER,
    /// Java `STATIC_BROKER_CONFIG` (wire `4`).
    StaticBroker = CONFIG_SOURCE_STATIC_BROKER,
    /// Java `DEFAULT_CONFIG` (wire `5`).
    Default = CONFIG_SOURCE_DEFAULT,
    /// Java `DYNAMIC_BROKER_LOGGER_CONFIG` (wire `6`).
    DynamicBrokerLogger = CONFIG_SOURCE_DYNAMIC_BROKER_LOGGER,
    /// Java `DYNAMIC_CLIENT_METRICS_CONFIG` (wire `7`).
    DynamicClientMetrics = CONFIG_SOURCE_DYNAMIC_CLIENT_METRICS,
    /// Java `DYNAMIC_GROUP_CONFIG` (wire `8`).
    DynamicGroup = CONFIG_SOURCE_DYNAMIC_GROUP,
}

impl ConfigSource {
    /// Java `DescribeConfigsResponse.ConfigSource.forId` (out of range is
    /// [`Self::Unknown`]).
    #[must_use]
    pub const fn from_id(id: i8) -> Self {
        match id {
            CONFIG_SOURCE_UNKNOWN => Self::Unknown,
            CONFIG_SOURCE_DYNAMIC_TOPIC => Self::DynamicTopic,
            CONFIG_SOURCE_DYNAMIC_BROKER => Self::DynamicBroker,
            CONFIG_SOURCE_DYNAMIC_DEFAULT_BROKER => Self::DynamicDefaultBroker,
            CONFIG_SOURCE_STATIC_BROKER => Self::StaticBroker,
            CONFIG_SOURCE_DEFAULT => Self::Default,
            CONFIG_SOURCE_DYNAMIC_BROKER_LOGGER => Self::DynamicBrokerLogger,
            CONFIG_SOURCE_DYNAMIC_CLIENT_METRICS => Self::DynamicClientMetrics,
            CONFIG_SOURCE_DYNAMIC_GROUP => Self::DynamicGroup,
            _ => Self::Unknown,
        }
    }
}

impl From<ConfigSource> for i8 {
    fn from(source: ConfigSource) -> Self {
        source as i8
    }
}

/// Java `ConfigEntry.ConfigType` (DescribeConfigs ConfigType on the wire).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i8)]
pub enum ConfigType {
    /// Java `UNKNOWN` (wire `0`; below v3).
    Unknown = CONFIG_TYPE_UNKNOWN,
    /// Java `BOOLEAN`.
    Boolean = CONFIG_TYPE_BOOLEAN,
    /// Java `STRING`.
    String = CONFIG_TYPE_STRING,
    /// Java `INT`.
    Int = CONFIG_TYPE_INT,
    /// Java `SHORT`.
    Short = CONFIG_TYPE_SHORT,
    /// Java `LONG`.
    Long = CONFIG_TYPE_LONG,
    /// Java `DOUBLE`.
    Double = CONFIG_TYPE_DOUBLE,
    /// Java `LIST`.
    List = CONFIG_TYPE_LIST,
    /// Java `CLASS`.
    Class = CONFIG_TYPE_CLASS,
    /// Java `PASSWORD`.
    Password = CONFIG_TYPE_PASSWORD,
}

impl ConfigType {
    /// Java `DescribeConfigsResponse.ConfigType.forId` (out of range is
    /// [`Self::Unknown`]).
    #[must_use]
    pub const fn from_id(id: i8) -> Self {
        match id {
            CONFIG_TYPE_UNKNOWN => Self::Unknown,
            CONFIG_TYPE_BOOLEAN => Self::Boolean,
            CONFIG_TYPE_STRING => Self::String,
            CONFIG_TYPE_INT => Self::Int,
            CONFIG_TYPE_SHORT => Self::Short,
            CONFIG_TYPE_LONG => Self::Long,
            CONFIG_TYPE_DOUBLE => Self::Double,
            CONFIG_TYPE_LIST => Self::List,
            CONFIG_TYPE_CLASS => Self::Class,
            CONFIG_TYPE_PASSWORD => Self::Password,
            _ => Self::Unknown,
        }
    }
}

impl From<ConfigType> for i8 {
    fn from(ty: ConfigType) -> Self {
        ty as i8
    }
}

impl fmt::Display for ConfigSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            Self::Unknown => "UNKNOWN",
            Self::DynamicTopic => "DYNAMIC_TOPIC_CONFIG",
            Self::DynamicBroker => "DYNAMIC_BROKER_CONFIG",
            Self::DynamicDefaultBroker => "DYNAMIC_DEFAULT_BROKER_CONFIG",
            Self::StaticBroker => "STATIC_BROKER_CONFIG",
            Self::Default => "DEFAULT_CONFIG",
            Self::DynamicBrokerLogger => "DYNAMIC_BROKER_LOGGER_CONFIG",
            Self::DynamicClientMetrics => "DYNAMIC_CLIENT_METRICS_CONFIG",
            Self::DynamicGroup => "DYNAMIC_GROUP_CONFIG",
        })
    }
}

impl fmt::Display for ConfigType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            Self::Unknown => "UNKNOWN",
            Self::Boolean => "BOOLEAN",
            Self::String => "STRING",
            Self::Int => "INT",
            Self::Short => "SHORT",
            Self::Long => "LONG",
            Self::Double => "DOUBLE",
            Self::List => "LIST",
            Self::Class => "CLASS",
            Self::Password => "PASSWORD",
        })
    }
}

/// One resource in a DescribeConfigs request.
///
/// [`Self::error_result`] is Java `DescribeConfigsRequest.getErrorResponse`
/// one resource (copy `ResourceName` / `ResourceType`; Configs stay JSON
/// default empty; `ErrorMessage` stays the JSON default, null).
/// ThrottleTimeMs is a top-level field
/// ([`DescribeConfigsRequest::error_response`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeConfigsResource {
    /// Kafka resource type (`CONFIG_RESOURCE_TOPIC`, …).
    pub resource_type: i8,
    /// Resource name (topic, broker id, …).
    pub name: String,
    /// Keys to return, or `None` for every key on the resource.
    pub keys: Option<Vec<String>>,
}

impl DescribeConfigsResource {
    /// Java `DescribeConfigsRequest.getErrorResponse` one resource.
    ///
    /// Copies `ResourceName` / `ResourceType` and sets `ErrorCode`.
    /// `ErrorMessage` is the JSON default (null); official Java also
    /// sets the English `Errors.message` string. Configs stay JSON
    /// default empty. Request `configurationKeys` are not copied.
    /// ThrottleTimeMs is a top-level field
    /// ([`DescribeConfigsRequest::error_response`]).
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> DescribeConfigsResult {
        DescribeConfigsResult::error(self.resource_type, self.name.clone(), error_code)
    }
}

/// A config key that is an alias or parent of a [`ConfigEntry`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigSynonym {
    /// Config key.
    pub name: String,
    /// Config value, or `None` when unset.
    pub value: Option<String>,
    /// Kafka config source (`CONFIG_SOURCE_DYNAMIC_TOPIC`, …).
    pub source: i8,
}

impl ConfigSynonym {
    /// Java `ConfigSynonym.name()`.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Java `ConfigSynonym.value()` (`None` is Java `null`).
    #[must_use]
    pub fn value(&self) -> Option<&str> {
        self.value.as_deref()
    }

    /// Java `ConfigSynonym.source()`.
    #[must_use]
    pub fn source(&self) -> ConfigSource {
        ConfigSource::from_id(self.source)
    }
}

impl fmt::Display for ConfigSynonym {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ConfigSynonym(name={}, value={}, source={})",
            self.name,
            self.value.as_deref().unwrap_or("null"),
            self.source()
        )
    }
}

/// One key from DescribeConfigs.
///
/// [`Debug`] redacts [`Self::value`] when [`Self::is_sensitive`] is set
/// (Java `ConfigEntry.toString`).
#[derive(Clone, PartialEq, Eq)]
pub struct ConfigEntry {
    /// Config key.
    pub name: String,
    /// Config value, or `None` when unset.
    pub value: Option<String>,
    /// When true, the broker will not apply a write to this key.
    pub read_only: bool,
    /// Kafka config source (`CONFIG_SOURCE_DYNAMIC_TOPIC`, …).
    pub source: i8,
    /// When true, the value is redacted by the broker.
    pub is_sensitive: bool,
    /// Synonyms / parents of this key.
    pub synonyms: Vec<ConfigSynonym>,
    /// Kafka config type (`CONFIG_TYPE_STRING`, …). `0` below v3.
    pub config_type: i8,
    /// Broker documentation, when present (v3+ IncludeDocumentation).
    pub documentation: Option<String>,
}

impl ConfigEntry {
    /// Java `ConfigEntry(String, String)` for [`Config`]. `value` `None` is
    /// Java `null`. Source is [`ConfigSource::Unknown`]; type is
    /// [`ConfigType::Unknown`].
    #[must_use]
    pub fn new(name: impl Into<String>, value: Option<String>) -> Self {
        Self {
            name: name.into(),
            value,
            read_only: false,
            source: CONFIG_SOURCE_UNKNOWN,
            is_sensitive: false,
            synonyms: Vec::new(),
            config_type: CONFIG_TYPE_UNKNOWN,
            documentation: None,
        }
    }

    /// Java `ConfigEntry.source()`.
    #[must_use]
    pub fn source(&self) -> ConfigSource {
        ConfigSource::from_id(self.source)
    }

    /// Java `ConfigEntry.type()`.
    #[must_use]
    pub fn config_type(&self) -> ConfigType {
        ConfigType::from_id(self.config_type)
    }

    /// Java `ConfigEntry.isDefault()`.
    #[must_use]
    pub fn is_default(&self) -> bool {
        self.source == CONFIG_SOURCE_DEFAULT
    }

    /// Java `ConfigEntry.name()`.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Java `ConfigEntry.value()` (`None` is Java `null`).
    #[must_use]
    pub fn value(&self) -> Option<&str> {
        self.value.as_deref()
    }

    /// Java `ConfigEntry.isSensitive()`.
    #[must_use]
    pub fn is_sensitive(&self) -> bool {
        self.is_sensitive
    }

    /// Java `ConfigEntry.isReadOnly()`.
    #[must_use]
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Java `ConfigEntry.synonyms()`.
    #[must_use]
    pub fn synonyms(&self) -> &[ConfigSynonym] {
        &self.synonyms
    }

    /// Java `ConfigEntry.documentation()` (`None` is Java `null`).
    #[must_use]
    pub fn documentation(&self) -> Option<&str> {
        self.documentation.as_deref()
    }
}

impl fmt::Debug for ConfigEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Java `ConfigEntry.toString` prints `Redacted` when `isSensitive`.
        let value = if self.is_sensitive {
            Some("Redacted")
        } else {
            self.value.as_deref()
        };
        f.debug_struct("ConfigEntry")
            .field("name", &self.name)
            .field("value", &value)
            .field("read_only", &self.read_only)
            .field("source", &self.source)
            .field("is_sensitive", &self.is_sensitive)
            .field("synonyms", &self.synonyms)
            .field("config_type", &self.config_type)
            .field("documentation", &self.documentation)
            .finish()
    }
}

impl fmt::Display for ConfigEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ConfigEntry(name=")?;
        f.write_str(self.name.as_str())?;
        f.write_str(", value=")?;
        if self.is_sensitive {
            f.write_str("Redacted")?;
        } else {
            write_java_nullable_str(f, self.value.as_deref())?;
        }
        write!(f, ", source={}", self.source())?;
        write!(f, ", isSensitive={}", self.is_sensitive)?;
        write!(f, ", isReadOnly={}", self.read_only)?;
        f.write_str(", synonyms=")?;
        write_java_bracket_list(f, &self.synonyms)?;
        write!(f, ", type={}", self.config_type())?;
        f.write_str(", documentation=")?;
        write_java_nullable_str(f, self.documentation.as_deref())?;
        f.write_str(")")
    }
}

/// Java `org.apache.kafka.clients.admin.Config`: entries for one resource.
///
/// [`Self::new`] is Java `Config(Collection)`. [`Self::entries`] /
/// [`Self::get`] are Java `entries()` / `get(String)`. Use with
/// [`crate::Admin::alter_configs_with`] (`alterConfigs(Map)` one resource)
/// and [`DescribeConfigsResult::config`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    entries: Vec<ConfigEntry>,
}

impl Config {
    /// Java `Config(Collection)`.
    #[must_use]
    pub fn new(entries: impl IntoIterator<Item = ConfigEntry>) -> Self {
        Self {
            entries: entries.into_iter().collect(),
        }
    }

    /// Java `Config.entries()`.
    #[must_use]
    pub fn entries(&self) -> &[ConfigEntry] {
        &self.entries
    }

    /// Java `Config.get(String)`.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&ConfigEntry> {
        self.entries.iter().find(|e| e.name == name)
    }
}

impl fmt::Display for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Config(entries=")?;
        write_java_bracket_list(f, &self.entries)?;
        f.write_str(")")
    }
}

/// Per-resource result of DescribeConfigs.
///
/// [`Self::error`] is Java `DescribeConfigsRequest.getErrorResponse` one
/// resource (`ErrorMessage` stays the JSON default, null; Configs stay
/// JSON default empty). ThrottleTimeMs is a top-level field
/// ([`DescribeConfigsRequest::error_response`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeConfigsResult {
    /// Per-resource error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
    /// Kafka resource type (`CONFIG_RESOURCE_TOPIC`, …).
    pub resource_type: i8,
    /// Resource name.
    pub name: String,
    /// Config keys on this resource.
    pub entries: Vec<ConfigEntry>,
}

impl DescribeConfigsResult {
    /// Java `DescribeConfigsRequest.getErrorResponse` one resource.
    ///
    /// Sets `ResourceType`, `ResourceName`, and `ErrorCode`.
    /// `ErrorMessage` is the JSON default (null); official Java also
    /// sets the English `Errors.message` string. Configs stay JSON
    /// default empty. ThrottleTimeMs is a top-level field
    /// ([`DescribeConfigsRequest::error_response`]).
    #[must_use]
    pub fn error(resource_type: i8, name: impl Into<String>, error_code: i16) -> Self {
        Self {
            error_code,
            error_message: None,
            resource_type,
            name: name.into(),
            entries: Vec::new(),
        }
    }

    /// Java `DescribeConfigsRequest.getErrorResponse` Results.
    ///
    /// Maps each request resource through [`DescribeConfigsResource::error_result`].
    #[must_use]
    pub fn error_results(resources: &[DescribeConfigsResource], error_code: i16) -> Vec<Self> {
        resources
            .iter()
            .map(|resource| resource.error_result(error_code))
            .collect()
    }

    /// Java `Config` for this resource (`describeConfigs` result value).
    #[must_use]
    pub fn config(&self) -> Config {
        Config::new(self.entries.iter().cloned())
    }

    /// Per-resource error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Broker error message, when present.
    #[must_use]
    pub fn error_message(&self) -> Option<&str> {
        self.error_message.as_deref()
    }

    /// Resource name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Config keys on this resource.
    #[must_use]
    pub fn entries(&self) -> &[ConfigEntry] {
        &self.entries
    }
}

/// `true` when DescribeConfigs `version` is flexible.
///
/// v0–v3 are classic. ThrottleTimeMs is JSON `0+` (on the wire for
/// v0–v4). v1 adds IncludeSynonyms / ConfigSource / Synonyms.
/// v2 is the same layout as v1 (quota throttle timing; KIP-219
/// `shouldClientThrottle` is v2+). v3 adds IncludeDocumentation,
/// ConfigType, and Documentation (KIP-226). v4 is the first flexible
/// version. Kafka 4.0 `validVersions` is `1-4` (v0 removed). This crate
/// speaks 0–4. v5+ is not spoken.
fn describe_configs_flexible(version: i16) -> Result<bool> {
    match version {
        0..=3 => Ok(false),
        4 => Ok(true),
        other => Err(Error::protocol(format!(
            "DescribeConfigs version {other} is not implemented"
        ))),
    }
}

/// Java `DescribeConfigsResponse` helpers.
pub struct DescribeConfigsResponse;

impl DescribeConfigsResponse {
    /// Java `DescribeConfigsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 2
    }

    /// Java `DescribeConfigsResponse.errorCounts`.
    ///
    /// Counts per-resource error codes (including `NONE`).
    #[must_use]
    pub fn error_counts(results: &[DescribeConfigsResult]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for result in results {
            let count = counts.entry(result.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }
}

/// DescribeConfigs v0–4 (classic through v3; flexible from v4).
pub fn encode_describe_configs_request(
    buf: &mut BytesMut,
    version: i16,
    resources: &[DescribeConfigsResource],
    include_synonyms: bool,
    include_documentation: bool,
) -> crate::error::Result<()> {
    let flexible = describe_configs_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(resources.len()))?;
    for resource in resources {
        buf.put_i8(resource.resource_type);
        buf::put_string(buf, flexible, Some(&resource.name))?;
        put_string_array(buf, flexible, resource.keys.as_deref())?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if version >= 1 {
        buf.put_u8(u8::from(include_synonyms));
    }
    if version >= 3 {
        buf.put_u8(u8::from(include_documentation));
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a DescribeConfigs request: `(resources, include_synonyms, include_documentation)`.
pub fn decode_describe_configs_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<DescribeConfigsResource>, bool, bool)> {
    let flexible = describe_configs_flexible(version)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut resources = Vec::with_capacity(n);
    for _ in 0..n {
        let resource_type = buf::get_i8(buf)?;
        let name = buf::get_string(buf, flexible)?.unwrap_or_default();
        let keys = get_string_array(buf, flexible)?;
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        resources.push(DescribeConfigsResource {
            resource_type,
            name,
            keys,
        });
    }
    let include_synonyms = if version >= 1 {
        buf::get_bool(buf)?
    } else {
        false
    };
    let include_documentation = if version >= 3 {
        buf::get_bool(buf)?
    } else {
        false
    };
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((resources, include_synonyms, include_documentation))
}

/// Java `DescribeConfigsRequest` helpers.
pub struct DescribeConfigsRequest;

impl DescribeConfigsRequest {
    /// Java `DescribeConfigsRequest.getErrorResponse`.
    ///
    /// Each resource name and type is written from the caller.
    /// `ErrorMessage` stays the JSON default (null); official Java also
    /// sets the English `Errors.message` string. Configs stay JSON
    /// default empty. Request configuration keys are not written.
    /// ThrottleTimeMs is written on every spoken version from
    /// `throttle_time_ms` (Java always calls `setThrottleTimeMs`).
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        resources: &[DescribeConfigsResource],
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_describe_configs_error_response(
            buf,
            version,
            resources,
            error_code,
            throttle_time_ms,
        )
    }
}

/// Encode a DescribeConfigs response.
///
/// ThrottleTimeMs is the JSON default (`0`) on every spoken version
/// (JSON `0+`). v4 adds compact arrays/strings plus tagged fields.
pub fn encode_describe_configs_response(
    buf: &mut BytesMut,
    version: i16,
    results: &[DescribeConfigsResult],
) -> crate::error::Result<()> {
    encode_describe_configs_response_with_throttle(buf, version, results, 0)
}

/// Encode DescribeConfigs v0–v4 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on every spoken version,
/// including v0. KIP-219 only changes
/// [`DescribeConfigsResponse::should_client_throttle`] (v2+). v4 is
/// flexible. Kafka 4.0 `validVersions` is `1-4` (v0 removed); this crate
/// still speaks 0–4.
pub fn encode_describe_configs_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    results: &[DescribeConfigsResult],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = describe_configs_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(results.len()))?;
    for r in results {
        buf.put_i16(r.error_code);
        buf::put_string(buf, flexible, r.error_message.as_deref())?;
        buf.put_i8(r.resource_type);
        buf::put_string(buf, flexible, Some(&r.name))?;
        buf::put_array_len(buf, flexible, Some(r.entries.len()))?;
        for e in &r.entries {
            buf::put_string(buf, flexible, Some(&e.name))?;
            buf::put_string(buf, flexible, e.value.as_deref())?;
            buf.put_u8(u8::from(e.read_only));
            if version == 0 {
                buf.put_u8(u8::from(e.source == CONFIG_SOURCE_DEFAULT));
            } else {
                buf.put_i8(e.source);
            }
            buf.put_u8(u8::from(e.is_sensitive));
            if version >= 1 {
                buf::put_array_len(buf, flexible, Some(e.synonyms.len()))?;
                for s in &e.synonyms {
                    buf::put_string(buf, flexible, Some(&s.name))?;
                    buf::put_string(buf, flexible, s.value.as_deref())?;
                    buf.put_i8(s.source);
                    if flexible {
                        buf::put_empty_tagged_fields(buf);
                    }
                }
            }
            if version >= 3 {
                buf.put_i8(e.config_type);
                buf::put_string(buf, flexible, e.documentation.as_deref())?;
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

/// DescribeConfigs error body written from the request resources.
///
/// The bytes match [`DescribeConfigsResource::error_result`]: null error
/// message and an empty config list. Request configuration keys are omitted.
fn encode_describe_configs_error_response(
    buf: &mut BytesMut,
    version: i16,
    resources: &[DescribeConfigsResource],
    error_code: i16,
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = describe_configs_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(resources.len()))?;
    for resource in resources {
        buf.put_i16(error_code);
        buf::put_string(buf, flexible, None)?;
        buf.put_i8(resource.resource_type);
        buf::put_string(buf, flexible, Some(&resource.name))?;
        buf::put_array_len(buf, flexible, Some(0))?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a DescribeConfigs response.
///
/// Returns `(results, throttle_time_ms)`. ThrottleTimeMs is JSON `0+`
/// (always on the wire).
pub fn decode_describe_configs_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<DescribeConfigsResult>, i32)> {
    let flexible = describe_configs_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut out = response_vec(n);
    for _ in 0..n {
        let error_code = buf::get_i16(buf)?;
        let error_message = buf::get_string(buf, flexible)?;
        let resource_type = buf::get_i8(buf)?;
        let name = buf::get_string(buf, flexible)?.unwrap_or_default();
        let en = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut entries = response_vec(en);
        for _ in 0..en {
            let ename = buf::get_string(buf, flexible)?.unwrap_or_default();
            let value = buf::get_string(buf, flexible)?;
            let read_only = buf::get_bool(buf)?;
            let source = if version == 0 {
                if buf::get_bool(buf)? {
                    CONFIG_SOURCE_DEFAULT
                } else {
                    CONFIG_SOURCE_DYNAMIC_TOPIC
                }
            } else {
                buf::get_i8(buf)?
            };
            let is_sensitive = buf::get_bool(buf)?;
            let mut synonyms = Vec::new();
            if version >= 1 {
                let sn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
                synonyms = response_vec(sn);
                for _ in 0..sn {
                    let sname = buf::get_string(buf, flexible)?.unwrap_or_default();
                    let svalue = buf::get_string(buf, flexible)?;
                    let ssource = buf::get_i8(buf)?;
                    if flexible {
                        buf::skip_tagged_fields(buf)?;
                    }
                    synonyms.push(ConfigSynonym {
                        name: sname,
                        value: svalue,
                        source: ssource,
                    });
                }
            }
            let (config_type, documentation) = if version >= 3 {
                (buf::get_i8(buf)?, buf::get_string(buf, flexible)?)
            } else {
                (CONFIG_TYPE_UNKNOWN, None)
            };
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            entries.push(ConfigEntry {
                name: ename,
                value,
                read_only,
                source,
                is_sensitive,
                synonyms,
                config_type,
                documentation,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        out.push(DescribeConfigsResult {
            error_code,
            error_message,
            resource_type,
            name,
            entries,
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((out, throttle_time_ms))
}

/// Incremental AlterConfigs op: set a key (Java `AlterConfigOp.OpType.SET`).
pub const ALTER_CONFIG_SET: i8 = 0;

/// Incremental AlterConfigs op: delete a key (Java `AlterConfigOp.OpType.DELETE`).
pub const ALTER_CONFIG_DELETE: i8 = 1;

/// Incremental AlterConfigs op: append to a list (Java `AlterConfigOp.OpType.APPEND`).
pub const ALTER_CONFIG_APPEND: i8 = 2;

/// Incremental AlterConfigs op: subtract from a list (Java `AlterConfigOp.OpType.SUBTRACT`).
pub const ALTER_CONFIG_SUBTRACT: i8 = 3;

/// Java `AlterConfigOp.OpType` (IncrementalAlterConfigs ConfigOperation).
///
/// [`std::fmt::Display`] is Java `AlterConfigOp.OpType.toString` (`SET`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i8)]
pub enum AlterConfigOpType {
    /// Java `SET` (wire `0`).
    Set = ALTER_CONFIG_SET,
    /// Java `DELETE` (wire `1`).
    Delete = ALTER_CONFIG_DELETE,
    /// Java `APPEND` (wire `2`).
    Append = ALTER_CONFIG_APPEND,
    /// Java `SUBTRACT` (wire `3`).
    Subtract = ALTER_CONFIG_SUBTRACT,
}

impl AlterConfigOpType {
    /// Java `AlterConfigOp.OpType.id`.
    #[must_use]
    pub const fn id(self) -> i8 {
        self as i8
    }

    /// Java `AlterConfigOp.OpType.toString`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Set => "SET",
            Self::Delete => "DELETE",
            Self::Append => "APPEND",
            Self::Subtract => "SUBTRACT",
        }
    }

    /// Java `AlterConfigOp.OpType.forId` (`None` when the id is unknown).
    #[must_use]
    pub const fn from_id(id: i8) -> Option<Self> {
        match id {
            ALTER_CONFIG_SET => Some(Self::Set),
            ALTER_CONFIG_DELETE => Some(Self::Delete),
            ALTER_CONFIG_APPEND => Some(Self::Append),
            ALTER_CONFIG_SUBTRACT => Some(Self::Subtract),
            _ => None,
        }
    }
}

impl From<AlterConfigOpType> for i8 {
    fn from(op: AlterConfigOpType) -> Self {
        op as i8
    }
}

impl fmt::Display for AlterConfigOpType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One incremental config change (`AlterConfigOp`).
///
/// [`std::fmt::Display`] is Java `AlterConfigOp.toString`. Unknown op ids print
/// `null`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterConfig {
    /// Config key.
    pub name: String,
    /// `ALTER_CONFIG_SET`, `ALTER_CONFIG_DELETE`, `ALTER_CONFIG_APPEND`,
    /// or `ALTER_CONFIG_SUBTRACT`.
    pub op: i8,
    /// New value. `None` for delete.
    pub value: Option<String>,
}

impl AlterConfig {
    /// Set `name` to `value` (`ALTER_CONFIG_SET`).
    #[must_use]
    pub fn set(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            op: ALTER_CONFIG_SET,
            value: Some(value.into()),
        }
    }

    /// Delete `name` (`ALTER_CONFIG_DELETE`).
    #[must_use]
    pub fn delete(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            op: ALTER_CONFIG_DELETE,
            value: None,
        }
    }

    /// Append comma-separated `value` to a LIST config (`ALTER_CONFIG_APPEND`).
    ///
    /// Java `AlterConfigOp.OpType.APPEND`. Duplicates already in the
    /// current value are not added again.
    #[must_use]
    pub fn append(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            op: ALTER_CONFIG_APPEND,
            value: Some(value.into()),
        }
    }

    /// Remove comma-separated `value` from a LIST config
    /// (`ALTER_CONFIG_SUBTRACT`).
    ///
    /// Java `AlterConfigOp.OpType.SUBTRACT`. Removing every entry leaves
    /// an empty list; it does not revert to the default.
    #[must_use]
    pub fn subtract(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            op: ALTER_CONFIG_SUBTRACT,
            value: Some(value.into()),
        }
    }

    /// Java `AlterConfigOp(ConfigEntry, OpType)`.
    #[must_use]
    pub fn from_entry(entry: &ConfigEntry, op: AlterConfigOpType) -> Self {
        Self {
            name: entry.name.clone(),
            op: i8::from(op),
            value: entry.value.clone(),
        }
    }

    /// Java `AlterConfigOp.opType()`.
    #[must_use]
    pub fn op_type(&self) -> Option<AlterConfigOpType> {
        AlterConfigOpType::from_id(self.op)
    }

    /// Java `AlterConfigOp.configEntry()` (name and value; source unknown).
    #[must_use]
    pub fn config_entry(&self) -> ConfigEntry {
        ConfigEntry::new(self.name.clone(), self.value.clone())
    }
}

impl fmt::Display for AlterConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AlterConfigOp{opType=")?;
        match self.op_type() {
            Some(op) => write!(f, "{op}")?,
            None => f.write_str("null")?,
        }
        f.write_str(", configEntry=")?;
        write!(f, "{}", self.config_entry())?;
        f.write_str("}")
    }
}

/// Java `AlterConfigOp`. Same wire as [`AlterConfig`].
pub type AlterConfigOp = AlterConfig;

/// One IncrementalAlterConfigs resource (Resources array element).
///
/// [`Self::error_result`] is Java `IncrementalAlterConfigsRequest.getErrorResponse`
/// one resource (copy `ResourceName` / `ResourceType`; `ErrorMessage`
/// stays the JSON default, null).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterableResource {
    /// Resource type (`RESOURCE_TOPIC`, …).
    pub resource_type: i8,
    /// Resource name.
    pub name: String,
    /// Incremental ops for this resource.
    pub configs: Vec<AlterConfig>,
}

impl AlterableResource {
    /// Java `IncrementalAlterConfigsRequest.getErrorResponse` one resource.
    ///
    /// Copies `ResourceName` / `ResourceType` and sets `ErrorCode`.
    /// `ErrorMessage` is the JSON default (null); official Java also
    /// sets the English `Errors.message` string. Request configs are
    /// not copied. Throttle on the response is the JSON default (`0`);
    /// official Java does not set `ThrottleTimeMs`.
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> AlterConfigsResourceResult {
        AlterConfigsResourceResult::error(self.resource_type, self.name.clone(), error_code)
    }
}

/// Per-resource IncrementalAlterConfigs / AlterConfigs result.
///
/// [`Self::error`] is Java `IncrementalAlterConfigsRequest.getErrorResponse`
/// / `AlterConfigsRequest.getErrorResponse` one resource (`ErrorMessage`
/// stays the JSON default, null).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterConfigsResourceResult {
    /// Resource error, or `0`.
    pub error_code: i16,
    /// Resource error message.
    pub error_message: Option<String>,
    /// Resource type (`RESOURCE_TOPIC`, …).
    pub resource_type: i8,
    /// Resource name.
    pub name: String,
}

impl AlterConfigsResourceResult {
    /// Java `IncrementalAlterConfigsRequest.getErrorResponse` /
    /// `AlterConfigsRequest.getErrorResponse` one resource.
    ///
    /// Sets `ResourceType`, `ResourceName`, and `ErrorCode`.
    /// `ErrorMessage` is the JSON default (null); official Java also
    /// sets the English `Errors.message` string. Throttle on the
    /// response is a top-level field. IncrementalAlterConfigs Java
    /// does not set `ThrottleTimeMs`. AlterConfigs Java sets it from
    /// the `getErrorResponse` argument (JSON `0+`; crate convenience
    /// encode writes `0`).
    #[must_use]
    pub fn error(resource_type: i8, name: impl Into<String>, error_code: i16) -> Self {
        Self {
            error_code,
            error_message: None,
            resource_type,
            name: name.into(),
        }
    }

    /// Java `IncrementalAlterConfigsRequest.getErrorResponse` Responses.
    ///
    /// Maps each request resource through [`AlterableResource::error_result`].
    #[must_use]
    pub fn error_results(resources: &[AlterableResource], error_code: i16) -> Vec<Self> {
        resources
            .iter()
            .map(|resource| resource.error_result(error_code))
            .collect()
    }

    /// Resource error, or `0`.
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Resource error message.
    #[must_use]
    pub fn error_message(&self) -> Option<&str> {
        self.error_message.as_deref()
    }

    /// Resource name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }
}

/// `true` when IncrementalAlterConfigs `version` is flexible.
///
/// v0 is classic. v1 is the first flexible version. Kafka 4.0
/// `validVersions` is `0-1`. This crate speaks 0–1. v2+ is not spoken.
fn incremental_alter_configs_flexible(version: i16) -> Result<bool> {
    match version {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(Error::protocol(format!(
            "IncrementalAlterConfigs version {other} is not implemented"
        ))),
    }
}

/// Java `IncrementalAlterConfigsResponse` helpers.
///
/// [`Self::from_errors`] is Java `IncrementalAlterConfigsResponse`
/// constructed from a result map.
pub struct IncrementalAlterConfigsResponse;

impl IncrementalAlterConfigsResponse {
    /// Java `IncrementalAlterConfigsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 0
    }

    /// Java `IncrementalAlterConfigsResponse.errorCounts`.
    ///
    /// Counts per-resource error codes (including `NONE`).
    #[must_use]
    pub fn error_counts(results: &[AlterConfigsResourceResult]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for result in results {
            let count = counts.entry(result.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }

    /// Java `IncrementalAlterConfigsResponse` constructor from a result map.
    ///
    /// Each item is one `ConfigResource` (type id + name) plus
    /// `ApiError`. Order is iterator order (Java `HashMap.forEach` order
    /// is unspecified). Duplicate type/name pairs are kept
    /// (`ArrayList.add`). `ErrorCode` / `ErrorMessage` come from
    /// [`ApiError::error`] / [`ApiError::message`] (the message is
    /// copied; contrast [`AlterConfigsResourceResult::error`], which
    /// leaves `ErrorMessage` null). Inverse of [`Self::from_response_data`].
    /// Throttle is the JSON default (`0`).
    /// [`Self::encode_from_errors`] writes the Java `requestThrottleMs`
    /// argument.
    #[must_use]
    pub fn from_errors<'a, I>(results: I) -> Vec<AlterConfigsResourceResult>
    where
        I: IntoIterator<Item = (i8, &'a str, ApiError)>,
    {
        results
            .into_iter()
            .map(|(resource_type, name, error)| AlterConfigsResourceResult {
                error_code: error.error(),
                error_message: error.message().map(str::to_string),
                resource_type,
                name: name.to_string(),
            })
            .collect()
    }

    /// Java `IncrementalAlterConfigsResponse(int, Map)` encode.
    ///
    /// Each resource name and error message is written from the caller.
    /// ThrottleTimeMs is written from `throttle_time_ms` on every spoken
    /// version (JSON `0+`). Convenience
    /// [`encode_incremental_alter_configs_resource_results`] still writes
    /// throttle `0`. Distinct from
    /// [`IncrementalAlterConfigsRequest::error_response`] (null
    /// ErrorMessage; Java does not set throttle). This crate speaks 0–1.
    /// This is not [`Self::from_errors`] / Request getErrorResponse /
    /// [`IncrementalAlterConfigsRequest::from_configs`].
    pub fn encode_from_errors<'a, I>(
        buf: &mut BytesMut,
        version: i16,
        results: I,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()>
    where
        I: IntoIterator<Item = (i8, &'a str, ApiError)>,
    {
        let flexible = incremental_alter_configs_flexible(version)?;
        let rows: Vec<(i8, &str, ApiError)> = results.into_iter().collect();
        buf.put_i32(throttle_time_ms);
        buf::put_array_len(buf, flexible, Some(rows.len()))?;
        for (resource_type, name, error) in &rows {
            buf.put_i16(error.error());
            buf::put_string(buf, flexible, error.message())?;
            buf.put_i8(*resource_type);
            buf::put_string(buf, flexible, Some(name))?;
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
        Ok(())
    }
}

/// Java `IncrementalAlterConfigsRequest` helpers.
pub struct IncrementalAlterConfigsRequest;

impl IncrementalAlterConfigsRequest {
    /// Java `IncrementalAlterConfigsRequest.Builder` from a resource list
    /// and configs map.
    ///
    /// Iterates `resources`. Ops come from `configs` keyed by
    /// `(type, name)`. A resource missing from `configs` is
    /// [`crate::Error::protocol`] (Java `NullPointerException` on `Map.get`).
    /// A configs entry whose resource is not in `resources` is omitted.
    /// Duplicate `(type, name)` in `resources`: later `Resources.add` is
    /// ignored (Java mapKey `ResourceType`+`ResourceName`; first stays).
    /// Duplicate `(name, op)` ops: later `AlterableConfigCollection.add`
    /// is ignored (mapKey `Name`+`ConfigOperation`; first stays). Same
    /// name with a different op is kept. `ValidateOnly` is not part of
    /// this helper.
    pub fn from_configs<'a, I>(
        resources: I,
        configs: &HashMap<(i8, String), Vec<AlterConfig>>,
    ) -> Result<Vec<AlterableResource>>
    where
        I: IntoIterator<Item = (i8, &'a str)>,
    {
        let mut built = Vec::new();
        let mut seen_resources: HashSet<(i8, &str)> = HashSet::new();
        for (resource_type, name) in resources {
            let key = (resource_type, name.to_owned());
            let Some(ops) = configs.get(&key) else {
                return Err(Error::protocol(format!(
                    "no IncrementalAlterConfigs ops for resource type {resource_type} name {name}"
                )));
            };
            if !seen_resources.insert((resource_type, name)) {
                continue;
            }
            let mut seen_ops: HashSet<(&str, i8)> = HashSet::new();
            let mut deduped = Vec::new();
            for op in ops {
                if !seen_ops.insert((op.name.as_str(), op.op)) {
                    continue;
                }
                deduped.push(op.clone());
            }
            built.push(AlterableResource {
                resource_type,
                name: key.1,
                configs: deduped,
            });
        }
        Ok(built)
    }

    /// Java `IncrementalAlterConfigsRequest.getErrorResponse`.
    ///
    /// Each resource name and type is written from the caller.
    /// `ErrorMessage` stays the JSON default (null); official Java also
    /// sets the English `Errors.message` string. Request configs are not
    /// written. ThrottleTimeMs stays the JSON default (`0`); official
    /// Java does not set `ThrottleTimeMs` from the argument. Convenience
    /// encode still writes `0`. This crate speaks 0–1. This is not
    /// [`Self::from_configs`] / [`AlterableResource::error_result`]
    /// leftover / [`IncrementalAlterConfigsResponse::from_errors`].
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        resources: &[AlterableResource],
        error_code: i16,
    ) -> crate::error::Result<()> {
        encode_incremental_alter_configs_error_response(buf, version, resources, error_code)
    }
}

/// IncrementalAlterConfigs v0–1 (classic at v0; flexible from v1).
pub fn encode_incremental_alter_configs_request(
    buf: &mut BytesMut,
    version: i16,
    resource_type: i8,
    name: &str,
    configs: &[AlterConfig],
    validate_only: bool,
) -> crate::error::Result<()> {
    let flexible = incremental_alter_configs_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(1))?;
    buf.put_i8(resource_type);
    buf::put_string(buf, flexible, Some(name))?;
    buf::put_array_len(buf, flexible, Some(configs.len()))?;
    for config in configs {
        buf::put_string(buf, flexible, Some(&config.name))?;
        buf.put_i8(config.op);
        buf::put_string(buf, flexible, config.value.as_deref())?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    buf.put_u8(u8::from(validate_only));
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// IncrementalAlterConfigs Resources of N (Java `incrementalAlterConfigs(Map)`).
pub fn encode_incremental_alter_configs_resources_request(
    buf: &mut BytesMut,
    version: i16,
    resources: &[AlterableResource],
    validate_only: bool,
) -> crate::error::Result<()> {
    let flexible = incremental_alter_configs_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(resources.len()))?;
    for resource in resources {
        buf.put_i8(resource.resource_type);
        buf::put_string(buf, flexible, Some(&resource.name))?;
        let configs = &resource.configs;
        buf::put_array_len(buf, flexible, Some(configs.len()))?;
        for config in configs {
            buf::put_string(buf, flexible, Some(&config.name))?;
            buf.put_i8(config.op);
            buf::put_string(buf, flexible, config.value.as_deref())?;
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    buf.put_u8(u8::from(validate_only));
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode an IncrementalAlterConfigs request (first resource).
pub fn decode_incremental_alter_configs_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(i8, String, Vec<AlterConfig>, bool)> {
    let (resources, validate_only) =
        decode_incremental_alter_configs_resources_request(buf, version)?;
    let first = resources.into_iter().next();
    match first {
        Some(r) => Ok((r.resource_type, r.name, r.configs, validate_only)),
        None => Ok((0, String::new(), Vec::new(), validate_only)),
    }
}

/// Decode IncrementalAlterConfigs: every resource plus ValidateOnly.
pub fn decode_incremental_alter_configs_resources_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<AlterableResource>, bool)> {
    let flexible = incremental_alter_configs_flexible(version)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut resources = Vec::with_capacity(n);
    for _ in 0..n {
        let resource_type = buf::get_i8(buf)?;
        let name = buf::get_string(buf, flexible)?.unwrap_or_default();
        let cn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut configs = Vec::with_capacity(cn);
        for _ in 0..cn {
            let cname = buf::get_string(buf, flexible)?.unwrap_or_default();
            let op = buf::get_i8(buf)?;
            let value = buf::get_string(buf, flexible)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            configs.push(AlterConfig {
                name: cname,
                op,
                value,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        resources.push(AlterableResource {
            resource_type,
            name,
            configs,
        });
    }
    let validate_only = buf::get_bool(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((resources, validate_only))
}

/// Encode an IncrementalAlterConfigs response (one resource).
pub fn encode_incremental_alter_configs_response(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    name: &str,
) -> crate::error::Result<()> {
    let flexible = incremental_alter_configs_flexible(version)?;
    buf.put_i32(0);
    encode_one_alter_configs_result(buf, flexible, error_code, RESOURCE_TOPIC, name)?;
    Ok(())
}

/// Encode IncrementalAlterConfigs Responses of N.
///
/// ThrottleTimeMs is the JSON default (`0`) on every spoken version
/// (JSON `0+`).
pub fn encode_incremental_alter_configs_resource_results(
    buf: &mut BytesMut,
    version: i16,
    results: &[AlterConfigsResourceResult],
) -> crate::error::Result<()> {
    encode_incremental_alter_configs_resource_results_with_throttle(buf, version, results, 0)
}

/// Encode IncrementalAlterConfigs v0–v1 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on every spoken version. v0 is
/// classic. v1 is flexible. Kafka 4.0 `validVersions` is `0-1`. This
/// crate speaks 0–1. v2+ is not spoken.
pub fn encode_incremental_alter_configs_resource_results_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    results: &[AlterConfigsResourceResult],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = incremental_alter_configs_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(results.len()))?;
    for r in results {
        buf.put_i16(r.error_code);
        buf::put_string(buf, flexible, r.error_message.as_deref())?;
        buf.put_i8(r.resource_type);
        buf::put_string(buf, flexible, Some(&r.name))?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// IncrementalAlterConfigs error body written from the request resources.
///
/// The bytes match [`AlterableResource::error_result`] with ThrottleTimeMs
/// `0`. Request configs are omitted.
fn encode_incremental_alter_configs_error_response(
    buf: &mut BytesMut,
    version: i16,
    resources: &[AlterableResource],
    error_code: i16,
) -> crate::error::Result<()> {
    let flexible = incremental_alter_configs_flexible(version)?;
    buf.put_i32(0);
    buf::put_array_len(buf, flexible, Some(resources.len()))?;
    for resource in resources {
        buf.put_i16(error_code);
        buf::put_string(buf, flexible, None)?;
        buf.put_i8(resource.resource_type);
        buf::put_string(buf, flexible, Some(&resource.name))?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode an IncrementalAlterConfigs response (first resource error).
pub fn decode_incremental_alter_configs_response<B: Buf>(buf: &mut B, version: i16) -> Result<i16> {
    let (results, ..) = decode_incremental_alter_configs_resource_results(buf, version)?;
    Ok(results.first().map(|r| r.error_code).unwrap_or(0))
}

/// Decode IncrementalAlterConfigs: every resource result.
///
/// Returns `(results, throttle_time_ms)`. ThrottleTimeMs is JSON `0+`
/// (always on the wire).
pub fn decode_incremental_alter_configs_resource_results<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<AlterConfigsResourceResult>, i32)> {
    let flexible = incremental_alter_configs_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut out = response_vec(n);
    for _ in 0..n {
        let error_code = buf::get_i16(buf)?;
        let error_message = buf::get_string(buf, flexible)?;
        let resource_type = buf::get_i8(buf)?;
        let name = buf::get_string(buf, flexible)?.unwrap_or_default();
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        out.push(AlterConfigsResourceResult {
            error_code,
            error_message,
            resource_type,
            name,
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((out, throttle_time_ms))
}

/// `true` when AlterConfigs `version` is flexible.
///
/// v0–v1 are classic. ThrottleTimeMs is JSON `0+` (on the wire for every
/// spoken version). [`AlterConfigsResponse::should_client_throttle`] is
/// v1+ (KIP-219). v2 is the first flexible version. Kafka 4.0
/// `validVersions` is `0-2`. This crate speaks 0–2. v3+ is not spoken.
fn alter_configs_flexible(version: i16) -> Result<bool> {
    match version {
        0 | 1 => Ok(false),
        2 => Ok(true),
        other => Err(Error::protocol(format!(
            "AlterConfigs version {other} is not implemented"
        ))),
    }
}

/// Java `AlterConfigsResponse` helpers.
pub struct AlterConfigsResponse;

impl AlterConfigsResponse {
    /// Java `AlterConfigsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 1
    }

    /// Java `AlterConfigsResponse.errorCounts`.
    ///
    /// Counts per-resource error codes (including `NONE`). Java
    /// `apiErrorCounts` over `errors()` is the same tally.
    #[must_use]
    pub fn error_counts(results: &[AlterConfigsResourceResult]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for result in results {
            let count = counts.entry(result.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }
}

/// Java `AlterConfigsRequest` helpers.
pub struct AlterConfigsRequest;

impl AlterConfigsRequest {
    /// Java `AlterConfigsRequest.Builder` from a configs map.
    ///
    /// Iterates caller order (Java `HashMap` iteration is unspecified).
    /// Duplicate `(type, name)`: later `Resources.add` is ignored (Java
    /// mapKey `ResourceType`+`ResourceName`; first stays). Duplicate
    /// config names: later `Configs.add` is ignored (mapKey `Name` only;
    /// first stays). A `None` value is [`crate::Error::protocol`] (Java
    /// `ConfigEntry` constructor `NullPointerException` on Value). Inverse
    /// of [`Self::configs`]. `ValidateOnly` is not part of this helper.
    pub fn from_configs<'a, I>(configs: I) -> Result<Vec<AlterConfigsResource>>
    where
        I: IntoIterator<Item = (i8, &'a str, Vec<TopicConfig>)>,
    {
        let mut built = Vec::new();
        let mut seen_resources: HashSet<(i8, &str)> = HashSet::new();
        for (resource_type, name, entries) in configs {
            for entry in &entries {
                if entry.value.is_none() {
                    return Err(Error::protocol(format!(
                        "AlterConfigs ConfigEntry value for {} is null",
                        entry.name
                    )));
                }
            }
            if !seen_resources.insert((resource_type, name)) {
                continue;
            }
            let indexes = {
                let mut seen_names: HashSet<&str> = HashSet::new();
                let mut indexes = Vec::new();
                for (index, entry) in entries.iter().enumerate() {
                    if seen_names.insert(entry.name.as_str()) {
                        indexes.push(index);
                    }
                }
                indexes
            };
            let mut entries = entries;
            let mut deduped = Vec::with_capacity(indexes.len());
            for index in indexes {
                let Some(entry) = entries.get_mut(index) else {
                    continue;
                };
                deduped.push(TopicConfig {
                    name: std::mem::take(&mut entry.name),
                    value: entry.value.take(),
                });
            }
            built.push(AlterConfigsResource {
                resource_type,
                name: name.to_owned(),
                configs: deduped,
            });
        }
        Ok(built)
    }

    /// Java `AlterConfigsRequest.getErrorResponse`.
    ///
    /// Each resource name and type is written from the caller.
    /// `ErrorMessage` stays the JSON default (null); official Java also
    /// sets the English `Errors.message` string. Request configs are not
    /// written. ThrottleTimeMs is written on every spoken version from
    /// `throttle_time_ms` (Java always calls `setThrottleTimeMs`).
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        resources: &[AlterConfigsResource],
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_alter_configs_error_response(buf, version, resources, error_code, throttle_time_ms)
    }
}

/// One AlterConfigs resource (Resources array element).
///
/// [`Self::error_result`] is Java `AlterConfigsRequest.getErrorResponse`
/// one resource (copy `ResourceName` / `ResourceType`; `ErrorMessage`
/// stays the JSON default, null).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterConfigsResource {
    /// Resource type (`RESOURCE_TOPIC`, …).
    pub resource_type: i8,
    /// Resource name.
    pub name: String,
    /// Replacement configs for this resource.
    pub configs: Vec<TopicConfig>,
}

impl AlterConfigsResource {
    /// Java `AlterConfigsRequest.getErrorResponse` one resource.
    ///
    /// Copies `ResourceName` / `ResourceType` and sets `ErrorCode`.
    /// `ErrorMessage` is the JSON default (null); official Java also
    /// sets the English `Errors.message` string. Request configs are
    /// not copied. ThrottleTimeMs is a top-level field
    /// ([`AlterConfigsRequest::error_response`]).
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> AlterConfigsResourceResult {
        AlterConfigsResourceResult::error(self.resource_type, self.name.clone(), error_code)
    }

    /// Java `AlterConfigsRequest.getErrorResponse` Responses.
    ///
    /// Maps each request resource through [`Self::error_result`].
    #[must_use]
    pub fn error_results(resources: &[Self], error_code: i16) -> Vec<AlterConfigsResourceResult> {
        resources
            .iter()
            .map(|resource| resource.error_result(error_code))
            .collect()
    }
}

/// Encode an AlterConfigs request (v0–2; classic through v1; flexible from v2).
pub fn encode_alter_configs_request(
    buf: &mut BytesMut,
    version: i16,
    resource_type: i8,
    name: &str,
    configs: &[TopicConfig],
    validate_only: bool,
) -> crate::error::Result<()> {
    let flexible = alter_configs_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(1))?;
    buf.put_i8(resource_type);
    buf::put_string(buf, flexible, Some(name))?;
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
    buf.put_u8(u8::from(validate_only));
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// AlterConfigs Resources of N (Java `alterConfigs(Map)`).
pub fn encode_alter_configs_resources_request(
    buf: &mut BytesMut,
    version: i16,
    resources: &[AlterConfigsResource],
    validate_only: bool,
) -> crate::error::Result<()> {
    let flexible = alter_configs_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(resources.len()))?;
    for resource in resources {
        buf.put_i8(resource.resource_type);
        buf::put_string(buf, flexible, Some(&resource.name))?;
        let configs = &resource.configs;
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
    buf.put_u8(u8::from(validate_only));
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode an AlterConfigs request (first resource).
pub fn decode_alter_configs_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(i8, String, Vec<TopicConfig>, bool)> {
    let (resources, validate_only) = decode_alter_configs_resources_request(buf, version)?;
    match resources.into_iter().next() {
        Some(r) => Ok((r.resource_type, r.name, r.configs, validate_only)),
        None => Ok((0, String::new(), Vec::new(), validate_only)),
    }
}

/// Decode AlterConfigs: every resource plus ValidateOnly.
pub fn decode_alter_configs_resources_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<AlterConfigsResource>, bool)> {
    let flexible = alter_configs_flexible(version)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut resources = Vec::with_capacity(n);
    for _ in 0..n {
        let resource_type = buf::get_i8(buf)?;
        let name = buf::get_string(buf, flexible)?.unwrap_or_default();
        let cn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut configs = Vec::with_capacity(cn);
        for _ in 0..cn {
            let cname = buf::get_string(buf, flexible)?.unwrap_or_default();
            let value = buf::get_string(buf, flexible)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            configs.push(TopicConfig { name: cname, value });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        resources.push(AlterConfigsResource {
            resource_type,
            name,
            configs,
        });
    }
    let validate_only = buf::get_bool(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((resources, validate_only))
}

/// Encode an AlterConfigs response (one resource).
///
/// ThrottleTimeMs is the JSON default (`0`) on every spoken version
/// (JSON `0+`). v2 adds compact arrays/strings plus tagged fields.
pub fn encode_alter_configs_response(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    name: &str,
) -> crate::error::Result<()> {
    let flexible = alter_configs_flexible(version)?;
    buf.put_i32(0);
    encode_one_alter_configs_result(buf, flexible, error_code, RESOURCE_TOPIC, name)?;
    Ok(())
}

fn encode_one_alter_configs_result(
    buf: &mut BytesMut,
    flexible: bool,
    error_code: i16,
    resource_type: i8,
    name: &str,
) -> Result<()> {
    buf::put_array_len(buf, flexible, Some(1))?;
    buf.put_i16(error_code);
    buf::put_string(buf, flexible, None)?;
    buf.put_i8(resource_type);
    buf::put_string(buf, flexible, Some(name))?;
    if flexible {
        buf::put_empty_tagged_fields(buf);
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Encode AlterConfigs Responses of N.
///
/// Throttle is the JSON default (`0`).
pub fn encode_alter_configs_resource_results(
    buf: &mut BytesMut,
    version: i16,
    results: &[AlterConfigsResourceResult],
) -> crate::error::Result<()> {
    encode_alter_configs_resource_results_with_throttle(buf, version, results, 0)
}

/// Encode AlterConfigs v0–v2 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on every spoken version,
/// including v0. KIP-219 only changes
/// [`AlterConfigsResponse::should_client_throttle`] (v1+). v2 is
/// flexible.
pub fn encode_alter_configs_resource_results_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    results: &[AlterConfigsResourceResult],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = alter_configs_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(results.len()))?;
    for r in results {
        buf.put_i16(r.error_code);
        buf::put_string(buf, flexible, r.error_message.as_deref())?;
        buf.put_i8(r.resource_type);
        buf::put_string(buf, flexible, Some(&r.name))?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// AlterConfigs error body written from the request resources.
///
/// The bytes match [`AlterConfigsResource::error_result`]. Request configs
/// are omitted.
fn encode_alter_configs_error_response(
    buf: &mut BytesMut,
    version: i16,
    resources: &[AlterConfigsResource],
    error_code: i16,
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = alter_configs_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(resources.len()))?;
    for resource in resources {
        buf.put_i16(error_code);
        buf::put_string(buf, flexible, None)?;
        buf.put_i8(resource.resource_type);
        buf::put_string(buf, flexible, Some(&resource.name))?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode an AlterConfigs response (first resource error).
pub fn decode_alter_configs_response<B: Buf>(buf: &mut B, version: i16) -> Result<i16> {
    let (results, ..) = decode_alter_configs_resource_results(buf, version)?;
    Ok(results.first().map(|r| r.error_code).unwrap_or(0))
}

/// Decode AlterConfigs: every resource result.
///
/// Returns `(results, throttle_time_ms)`. ThrottleTimeMs is JSON `0+`
/// (always on the wire).
pub fn decode_alter_configs_resource_results<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<AlterConfigsResourceResult>, i32)> {
    let flexible = alter_configs_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut out = response_vec(n);
    for _ in 0..n {
        let error_code = buf::get_i16(buf)?;
        let error_message = buf::get_string(buf, flexible)?;
        let resource_type = buf::get_i8(buf)?;
        let name = buf::get_string(buf, flexible)?.unwrap_or_default();
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        out.push(AlterConfigsResourceResult {
            error_code,
            error_message,
            resource_type,
            name,
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((out, throttle_time_ms))
}

/// One listed resource in ListConfigResources (api 74).
///
/// There is no per-resource ErrorCode. The response error sits at the
/// top of the body, after throttle. `resource_type` is v1+; v0 decode
/// fills `RESOURCE_CLIENT_METRICS` (16). [`std::fmt::Display`] is Java
/// `ConfigResource.toString` (`listConfigResources` returns
/// `ConfigResource`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedConfigResource {
    /// Config resource name.
    pub resource_name: String,
    /// Config resource type (`RESOURCE_*`).
    pub resource_type: i8,
}

impl ListedConfigResource {
    /// Construct [`Self`].
    pub fn new(resource_name: impl Into<String>, resource_type: i8) -> Self {
        Self {
            resource_name: resource_name.into(),
            resource_type,
        }
    }
}

/// ListConfigResources (api 74) response body.
///
/// **ErrorCode is top-level**, after throttle — not a first-resource
/// field and not a first-config field. Resources have no ErrorCode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListConfigResourcesResponse {
    /// ListConfigResources `ThrottleTimeMs` (JSON `0+`). JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Matching config resources.
    pub config_resources: Vec<ListedConfigResource>,
}

impl ListConfigResourcesResponse {
    /// Construct [`Self`].
    pub fn new(error_code: i16, config_resources: Vec<ListedConfigResource>) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
            config_resources,
        }
    }

    /// Java `ListConfigResourcesResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `errorCounts(Errors.forCode)` / `Collections.singletonMap`).
    /// Config resources are not counted (no per-resource `errorCode`).
    /// [`Self::error`] is Java `error()` (`ApiError` from the top-level
    /// code). This is not GetTelemetrySubscriptions / PushTelemetry
    /// / DescribeConfigs `errorCounts`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        HashMap::from([(self.error_code, 1)])
    }

    /// Java `ListConfigResourcesResponse.error`.
    ///
    /// `ApiError(Errors.forCode(errorCode))`. Unknown codes become
    /// [`crate::error::UNKNOWN_SERVER_ERROR`]. The JSON has no
    /// ErrorMessage; this crate fills a null message. Official Java's
    /// one-arg `ApiError(Errors)` also sets the English `Errors.message`
    /// string. This is not [`Self::error_counts`] / DescribeAcls `error`
    /// / DescribeConfigs `error`.
    #[must_use]
    pub fn error(&self) -> ApiError {
        ApiError::from_code(self.error_code, None)
    }
}

/// Java `ListConfigResourcesRequest` helpers.
pub struct ListConfigResourcesRequest;

impl ListConfigResourcesRequest {
    /// Java `ListConfigResourcesRequest.getErrorResponse`.
    ///
    /// ConfigResources stay empty (request ResourceTypes are not copied).
    /// `ErrorCode` is the argument. ThrottleTimeMs is JSON `0+` (JSON
    /// default `0`; [`ListConfigResourcesResponse::new`] fills `0`).
    /// Official Java `getErrorResponse` sets `throttleTimeMs` from the
    /// argument. This is not [`ListConfigResourcesResponse::error`] /
    /// [`ListConfigResourcesResponse::error_counts`] /
    /// DescribeTopicPartitions `getErrorResponse`.
    #[must_use]
    pub fn error_response(error_code: i16) -> ListConfigResourcesResponse {
        ListConfigResourcesResponse::new(error_code, Vec::new())
    }

    /// Java `ListConfigResourcesRequest.supportedResourceTypes`.
    ///
    /// v0 is `CLIENT_METRICS` only. v1 is `TOPIC`, `BROKER`,
    /// `BROKER_LOGGER`, `CLIENT_METRICS`, and `GROUP`. `UNKNOWN` is not
    /// included. Java branches on `version() == 0`. This crate speaks
    /// 0–1. This is not [`Self::error_response`] / Builder `build` /
    /// DescribeConfigs resource types.
    #[must_use]
    pub fn supported_resource_types(version: i16) -> BTreeSet<i8> {
        if version == 0 {
            BTreeSet::from([RESOURCE_CLIENT_METRICS])
        } else {
            BTreeSet::from([
                RESOURCE_TOPIC,
                RESOURCE_BROKER,
                RESOURCE_BROKER_LOGGER,
                RESOURCE_CLIENT_METRICS,
                RESOURCE_GROUP,
            ])
        }
    }

    /// Java `ListConfigResourcesRequest.Builder.build`.
    ///
    /// v0 is `UnsupportedVersionException` unless the ResourceTypes set
    /// is exactly `CLIENT_METRICS` (Java `HashSet`; duplicates collapse).
    /// Encode still omits ResourceTypes on v0; this is the Builder check.
    /// v1 does not check ResourceTypes. This crate speaks 0–1. This is
    /// not [`Self::supported_resource_types`] / [`Self::error_response`]
    /// / ListGroups `Builder.build`.
    pub fn build(version: i16, resource_types: &[i8]) -> Result<()> {
        if version == 0 {
            let types: BTreeSet<i8> = resource_types.iter().copied().collect();
            if types.len() != 1 || !types.contains(&RESOURCE_CLIENT_METRICS) {
                return Err(Error::Unsupported(
                    "The v0 ListConfigResources only supports CLIENT_METRICS".into(),
                ));
            }
        }
        Ok(())
    }
}

/// Reject ListConfigResources versions this crate does not speak.
///
/// Flexible from v0. Kafka 4.0 api 74 is ListClientMetricsResources
/// `validVersions` `0`. Kafka 4.1 renames the key and adds v1
/// ResourceTypes / ResourceType (KIP-1142). This crate speaks 0–1.
/// v2+ is not spoken.
fn list_config_resources_spoken(version: i16) -> Result<()> {
    match version {
        0..=1 => Ok(()),
        other => Err(Error::protocol(format!(
            "ListConfigResources version {other} is not implemented"
        ))),
    }
}

/// ListConfigResources v0–1 (flexible from v0; KIP-1142, formerly
/// ListClientMetricsResources).
///
/// Official Apache JSON (`apiKey: 74`, request `listeners: ["broker"]`,
/// `validVersions: "0-1"`, `flexibleVersions: "0+"`). Official JSON
/// lists **no** `errorCodes`. Official Java
/// `KafkaApis.handleListConfigResources` answers from the connected
/// broker (`DESCRIBE_CONFIGS` on `CLUSTER`, then
/// `groupConfigManager` / `clientMetricsManager` / `metadataCache`).
/// Official Java `ListConfigResourcesRequest.getErrorResponse` writes
/// the exception onto the top-level `ErrorCode`. Handler-observed
/// codes: `CLUSTER_AUTHORIZATION_FAILED` (31), `UNSUPPORTED_VERSION`
/// (35). `NOT_COORDINATOR` (16) is **not** listed. kafka-protocol
/// 0.18.0 (`ListConfigResourcesRequest` /
/// `ListConfigResourcesResponse`, `VERSIONS` min=0 max=1). This crate
/// speaks 0–1. v0 is Kafka 4.0 ListClientMetricsResources (empty
/// request; response names only). v1 adds ResourceTypes / ResourceType.
/// Request encode used `features = ["client"]`; response encode used
/// `broker`. Request: compact `ResourceTypes` of INT8 (v1+), tagged.
/// Response: `ThrottleTimeMs` INT32, top-level `ErrorCode` INT16,
/// compact `ConfigResources` of `{compact ResourceName, ResourceType
/// INT8 (v1+), tagged}`, tagged.
/// **ErrorCode is top-level**, after throttle — not a first-resource
/// field. Resources have no ErrorCode. Measured independently from
/// kafka-protocol 0.18.0 (`broker` encodes the response) on leftover-
/// empty fixture resource `"r"` type `CLIENT_METRICS` (16): the top-
/// level ErrorCode is the INT16 at **bytes 4–5** — not bytes 5–6
/// (DescribeTopicPartitions / ShareGroupDescribe first-topic / first-
/// group), 7–8 (DeleteGroups after GroupId), 8–9
/// (DescribeShareGroupOffsets first-group after GroupId and Topics),
/// or 12–13 (DescribeProducers first partition). The leftover-empty
/// body is 12 bytes, so those later offsets are not a first ErrorCode
/// here. This offset happens to match DeleteShareGroupOffsets /
/// AlterShareGroupOffsets / ListGroups top-level INT16; it was
/// measured on this API's official top-level field, not copied.
/// Because 16 is not listed, this is broker-only: no FindCoordinator,
/// no controller hop, no partition-leader hop.
pub fn encode_list_config_resources_request(
    buf: &mut BytesMut,
    version: i16,
    resource_types: &[i8],
) -> crate::error::Result<()> {
    list_config_resources_spoken(version)?;
    if version >= 1 {
        buf::put_array_len(buf, true, Some(resource_types.len()))?;
        for ty in resource_types {
            buf.put_i8(*ty);
        }
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a ListConfigResources request.
pub fn decode_list_config_resources_request<B: Buf>(buf: &mut B, version: i16) -> Result<Vec<i8>> {
    list_config_resources_spoken(version)?;
    let resource_types = if version >= 1 {
        let n = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut resource_types = Vec::with_capacity(n);
        for _ in 0..n {
            resource_types.push(buf::get_i8(buf)?);
        }
        resource_types
    } else {
        Vec::new()
    };
    buf::skip_tagged_fields(buf)?;
    Ok(resource_types)
}

/// Encode a ListConfigResources response (v0–1). ResourceType is v1+.
///
/// ThrottleTimeMs is JSON `0+` (from [`ListConfigResourcesResponse::throttle_time_ms`];
/// JSON default `0`).
pub fn encode_list_config_resources_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &ListConfigResourcesResponse,
) -> crate::error::Result<()> {
    list_config_resources_spoken(version)?;
    buf.put_i32(resp.throttle_time_ms);
    buf.put_i16(resp.error_code);
    buf::put_array_len(buf, true, Some(resp.config_resources.len()))?;
    for r in &resp.config_resources {
        buf::put_compact_string(buf, Some(&r.resource_name))?;
        if version >= 1 {
            buf.put_i8(r.resource_type);
        }
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a ListConfigResources response.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire).
pub fn decode_list_config_resources_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<ListConfigResourcesResponse> {
    list_config_resources_spoken(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut config_resources = Vec::with_capacity(n);
    for _ in 0..n {
        let resource_name = buf::get_compact_string(buf)?.unwrap_or_default();
        let resource_type = if version >= 1 {
            buf::get_i8(buf)?
        } else {
            RESOURCE_CLIENT_METRICS
        };
        buf::skip_tagged_fields(buf)?;
        config_resources.push(ListedConfigResource {
            resource_name,
            resource_type,
        });
    }
    buf::skip_tagged_fields(buf)?;
    Ok(ListConfigResourcesResponse {
        throttle_time_ms,
        error_code,
        config_resources,
    })
}

#[cfg(test)]
mod tests;
