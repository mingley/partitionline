//! Client quota codecs: DescribeClientQuotas and AlterClientQuotas.

use std::collections::HashMap;
use std::fmt;

use bytes::{Buf, BufMut, BytesMut};

use super::{write_java_bracket_list, write_java_client_quota_entity, write_java_double};
use crate::error::{ApiError, Error, Result};
use crate::protocol::buf;

/// One quota entity component (type + optional name). Null name is the default.
///
/// Java `ClientQuotaEntity` is a type-to-name map; this is one map entry.
/// [`Self::USER`] / [`Self::CLIENT_ID`] / [`Self::IP`] match the Java
/// constants. [`std::fmt::Display`] is Java `ClientQuotaEntity.toString` for this
/// one pair (`entries={user=alice}`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientQuotaEntity {
    /// Quota entity type (for example `client-id`).
    pub entity_type: String,
    /// Topic, resource, group, or feature name.
    pub name: Option<String>,
}

impl ClientQuotaEntity {
    /// Java `ClientQuotaEntity.USER`.
    pub const USER: &'static str = "user";
    /// Java `ClientQuotaEntity.CLIENT_ID`.
    pub const CLIENT_ID: &'static str = "client-id";
    /// Java `ClientQuotaEntity.IP`.
    pub const IP: &'static str = "ip";

    /// Construct [`Self`].
    #[must_use]
    pub fn new(entity_type: impl Into<String>, name: Option<String>) -> Self {
        Self {
            entity_type: entity_type.into(),
            name,
        }
    }

    /// Java `ClientQuotaEntity.isValidEntityType`.
    #[must_use]
    pub fn is_valid_entity_type(entity_type: &str) -> bool {
        entity_type == Self::USER || entity_type == Self::CLIENT_ID || entity_type == Self::IP
    }

    /// Entity type string (Java map key in `ClientQuotaEntity.entries`).
    #[must_use]
    pub fn entity_type(&self) -> &str {
        self.entity_type.as_str()
    }

    /// Entity name, or `None` for the built-in default (Java null map value).
    #[must_use]
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }
}

impl fmt::Display for ClientQuotaEntity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_java_client_quota_entity(f, std::slice::from_ref(self))
    }
}

/// MatchType 0: exact entity name (DescribeClientQuotas, KIP-219).
pub const QUOTA_MATCH_EXACT: i8 = 0;

/// MatchType 1: default entity (DescribeClientQuotas, KIP-219).
pub const QUOTA_MATCH_DEFAULT: i8 = 1;

/// MatchType 2: any specified name (DescribeClientQuotas, KIP-219).
pub const QUOTA_MATCH_ANY: i8 = 2;

/// One filter component in DescribeClientQuotas (api 48).
///
/// [`Self::of_entity`] / [`Self::of_default_entity`] / [`Self::of_entity_type`]
/// are Java `ClientQuotaFilterComponent` factories. [`std::fmt::Display`] is Java
/// `ClientQuotaFilterComponent.toString` (`match` is `Optional[name]`,
/// `Optional.empty`, or `null`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientQuotaFilterComponent {
    /// Quota entity type (for example `client-id`).
    pub entity_type: String,
    /// Quota filter match type (`QUOTA_MATCH_*`).
    pub match_type: i8,
    /// Quota filter match value.
    pub match_value: Option<String>,
}

impl ClientQuotaFilterComponent {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(
        entity_type: impl Into<String>,
        match_type: i8,
        match_value: Option<String>,
    ) -> Self {
        Self {
            entity_type: entity_type.into(),
            match_type,
            match_value,
        }
    }

    /// Java `ClientQuotaFilterComponent.ofEntity`.
    #[must_use]
    pub fn of_entity(entity_type: impl Into<String>, entity_name: impl Into<String>) -> Self {
        Self::new(entity_type, QUOTA_MATCH_EXACT, Some(entity_name.into()))
    }

    /// Java `ClientQuotaFilterComponent.ofDefaultEntity`.
    #[must_use]
    pub fn of_default_entity(entity_type: impl Into<String>) -> Self {
        Self::new(entity_type, QUOTA_MATCH_DEFAULT, None)
    }

    /// Java `ClientQuotaFilterComponent.ofEntityType` (any specified name).
    #[must_use]
    pub fn of_entity_type(entity_type: impl Into<String>) -> Self {
        Self::new(entity_type, QUOTA_MATCH_ANY, None)
    }

    /// Java `ClientQuotaFilterComponent.entityType`.
    #[must_use]
    pub fn entity_type(&self) -> &str {
        self.entity_type.as_str()
    }

    /// Java `ClientQuotaFilterComponent.match`.
    ///
    /// Present inner is an exact name ([`Self::of_entity`]). Empty inner is
    /// the default entity ([`Self::of_default_entity`]). Outer `None` is any
    /// specified name ([`Self::of_entity_type`]).
    #[must_use]
    pub fn matched(&self) -> Option<Option<&str>> {
        match self.match_type {
            QUOTA_MATCH_EXACT => Some(self.match_value.as_deref()),
            QUOTA_MATCH_DEFAULT => Some(None),
            _ => None,
        }
    }
}

impl fmt::Display for ClientQuotaFilterComponent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ClientQuotaFilterComponent(entityType={}, match=",
            self.entity_type
        )?;
        match self.matched() {
            Some(Some(name)) => write!(f, "Optional[{name}]")?,
            Some(None) => f.write_str("Optional.empty")?,
            None => f.write_str("null")?,
        }
        f.write_str(")")
    }
}

/// Java `ClientQuotaFilter` for [`crate::Admin::describe_client_quotas`].
///
/// [`Self::all`] is empty components and `strict = false`.
/// [`Self::contains`] is those components and `strict = false`.
/// [`Self::contains_only`] is those components and `strict = true`.
/// [`std::fmt::Display`] is Java `ClientQuotaFilter.toString`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientQuotaFilter {
    components: Vec<ClientQuotaFilterComponent>,
    strict: bool,
}

impl ClientQuotaFilter {
    /// Java `ClientQuotaFilter.all()`.
    #[must_use]
    pub fn all() -> Self {
        Self {
            components: Vec::new(),
            strict: false,
        }
    }

    /// Java `ClientQuotaFilter.contains(Collection)`.
    #[must_use]
    pub fn contains(components: impl IntoIterator<Item = ClientQuotaFilterComponent>) -> Self {
        Self {
            components: components.into_iter().collect(),
            strict: false,
        }
    }

    /// Java `ClientQuotaFilter.containsOnly(Collection)`.
    #[must_use]
    pub fn contains_only(components: impl IntoIterator<Item = ClientQuotaFilterComponent>) -> Self {
        Self {
            components: components.into_iter().collect(),
            strict: true,
        }
    }

    /// Filter components (Java `ClientQuotaFilter.components()`).
    #[must_use]
    pub fn components(&self) -> &[ClientQuotaFilterComponent] {
        &self.components
    }

    /// Strict match (Java `ClientQuotaFilter.strict()`).
    #[must_use]
    pub fn strict(&self) -> bool {
        self.strict
    }
}

impl fmt::Display for ClientQuotaFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ClientQuotaFilter(components=")?;
        write_java_bracket_list(f, &self.components)?;
        write!(f, ", strict={})", self.strict)
    }
}

/// Java `DescribeClientQuotasRequest` helpers.
///
/// [`Self::filter`] rebuilds [`ClientQuotaFilter`] from request
/// Components and Strict (Java `ofEntity` / `ofDefaultEntity` /
/// `ofEntityType`, then `containsOnly` or `contains`). Unknown
/// MatchType is [`crate::Error::protocol`] (`Unexpected match type: …`).
/// [`Self::from_filter`] is Java `DescribeClientQuotasRequest.Builder`
/// from a filter (MatchType from [`ClientQuotaFilterComponent::matched`]).
pub struct DescribeClientQuotasRequest;

impl DescribeClientQuotasRequest {
    /// Java `DescribeClientQuotasRequest.MATCH_TYPE_EXACT`.
    pub const MATCH_TYPE_EXACT: i8 = QUOTA_MATCH_EXACT;
    /// Java `DescribeClientQuotasRequest.MATCH_TYPE_DEFAULT`.
    pub const MATCH_TYPE_DEFAULT: i8 = QUOTA_MATCH_DEFAULT;
    /// Java `DescribeClientQuotasRequest.MATCH_TYPE_SPECIFIED`.
    pub const MATCH_TYPE_SPECIFIED: i8 = QUOTA_MATCH_ANY;

    /// Java `DescribeClientQuotasRequest.filter`.
    ///
    /// Exact MatchType uses Match as the entity name (a null Match is
    /// the empty name; official Java `ofEntity` NPEs). Default and
    /// specified MatchType ignore Match. Unknown MatchType is
    /// [`crate::Error::protocol`] (`Unexpected match type: {id}`).
    pub fn filter(
        components: &[ClientQuotaFilterComponent],
        strict: bool,
    ) -> Result<ClientQuotaFilter> {
        let mut out = Vec::with_capacity(components.len());
        for c in components {
            let rebuilt = match c.match_type {
                Self::MATCH_TYPE_EXACT => ClientQuotaFilterComponent::of_entity(
                    c.entity_type.as_str(),
                    c.match_value.as_deref().unwrap_or(""),
                ),
                Self::MATCH_TYPE_DEFAULT => {
                    ClientQuotaFilterComponent::of_default_entity(c.entity_type.as_str())
                }
                Self::MATCH_TYPE_SPECIFIED => {
                    ClientQuotaFilterComponent::of_entity_type(c.entity_type.as_str())
                }
                other => {
                    return Err(Error::protocol(format!("Unexpected match type: {other}")));
                }
            };
            out.push(rebuilt);
        }
        Ok(if strict {
            ClientQuotaFilter::contains_only(out)
        } else {
            ClientQuotaFilter::contains(out)
        })
    }

    /// Java `DescribeClientQuotasRequest.Builder` from a
    /// [`ClientQuotaFilter`].
    ///
    /// MatchType / Match come from [`ClientQuotaFilterComponent::matched`]
    /// (Java `match()`: present is exact, empty Optional is default,
    /// `None` is specified). Leftover Match on default/specified is
    /// null. Unknown crate MatchType follows specified (Java has no
    /// MatchType on the filter component). Duplicate components are
    /// kept (`ArrayList.add`). Inverse of [`Self::filter`] for factory
    /// components. `Strict` is [`ClientQuotaFilter::strict`].
    #[must_use]
    pub fn from_filter(filter: &ClientQuotaFilter) -> (Vec<ClientQuotaFilterComponent>, bool) {
        let components = filter
            .components()
            .iter()
            .map(|c| {
                let (match_type, match_value) = match c.matched() {
                    Some(Some(name)) => (Self::MATCH_TYPE_EXACT, Some(name.to_string())),
                    Some(None) => (Self::MATCH_TYPE_DEFAULT, None),
                    None => (Self::MATCH_TYPE_SPECIFIED, None),
                };
                ClientQuotaFilterComponent::new(c.entity_type.clone(), match_type, match_value)
            })
            .collect();
        (components, filter.strict())
    }

    /// Java `DescribeClientQuotasRequest.getErrorResponse`.
    ///
    /// Writes [`DescribeClientQuotasResponse::error`] (`Entries` null, not
    /// empty). `ErrorMessage` stays the JSON default (null); official Java
    /// also sets the English `Errors.message` string. ThrottleTimeMs is
    /// written on every spoken version from `throttle_time_ms` (Java
    /// always calls `setThrottleTimeMs`).
    /// [`DescribeClientQuotasResponse::error`] fills throttle `0`; encode
    /// writes `resp.throttle_time_ms`. This crate speaks 0–1. This is not
    /// [`Self::filter`] / [`Self::from_filter`] leftover /
    /// [`DescribeClientQuotasResponse::from_quota_entities`].
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        let mut resp = DescribeClientQuotasResponse::error(error_code);
        resp.throttle_time_ms = throttle_time_ms;
        encode_describe_client_quotas_response(buf, version, &resp)
    }
}

/// One quota key/value in a DescribeClientQuotas entry.
#[derive(Debug, Clone, PartialEq)]
pub struct ClientQuotaValue {
    /// Quota or config key.
    pub key: String,
    /// Quota value.
    pub value: f64,
}

impl ClientQuotaValue {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(key: impl Into<String>, value: f64) -> Self {
        Self {
            key: key.into(),
            value,
        }
    }

    /// Quota key.
    #[must_use]
    pub fn key(&self) -> &str {
        self.key.as_str()
    }

    /// Quota value.
    #[must_use]
    pub fn value(&self) -> f64 {
        self.value
    }
}

/// One described quota entity plus its values.
#[derive(Debug, Clone, PartialEq)]
pub struct ClientQuotaEntry {
    /// Quota entity entries.
    pub entity: Vec<ClientQuotaEntity>,
    /// Quota key/value pairs.
    pub values: Vec<ClientQuotaValue>,
}

impl ClientQuotaEntry {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(entity: Vec<ClientQuotaEntity>, values: Vec<ClientQuotaValue>) -> Self {
        Self { entity, values }
    }

    /// Entity type/name pairs (Java `ClientQuotaEntity.entries` as a list).
    #[must_use]
    pub fn entity(&self) -> &[ClientQuotaEntity] {
        &self.entity
    }

    /// Quota key/value pairs.
    #[must_use]
    pub fn values(&self) -> &[ClientQuotaValue] {
        &self.values
    }
}

/// DescribeClientQuotas v1 response body (top-level ErrorCode).
///
/// [`Self::error`] is Java `DescribeClientQuotasRequest.getErrorResponse`
/// (`Entries` null, not empty).
/// [`Self::from_quota_entities`] is Java
/// `DescribeClientQuotasResponse.fromQuotaEntities`.
#[derive(Debug, Clone, PartialEq)]
pub struct DescribeClientQuotasResponse {
    /// DescribeClientQuotas `ThrottleTimeMs` (JSON `0+`). First field.
    /// JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
    /// Matching quota entries.
    pub entries: Option<Vec<ClientQuotaEntry>>,
}

impl DescribeClientQuotasResponse {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(
        error_code: i16,
        error_message: Option<String>,
        entries: Option<Vec<ClientQuotaEntry>>,
    ) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
            error_message,
            entries,
        }
    }

    /// Java `DescribeClientQuotasRequest.getErrorResponse`.
    ///
    /// Sets `ErrorCode`. `ErrorMessage` is the JSON default (null);
    /// official Java also sets the English `Errors.message` string.
    /// `Entries` is null (not an empty array). ThrottleTimeMs is a
    /// top-level field
    /// ([`DescribeClientQuotasRequest::error_response`]).
    /// [`encode_describe_client_quotas_response`] writes
    /// `resp.throttle_time_ms`.
    #[must_use]
    pub fn error(error_code: i16) -> Self {
        Self::new(error_code, None, None)
    }

    /// Java `DescribeClientQuotasResponse.fromQuotaEntities`.
    ///
    /// Each outer item is one Java `ClientQuotaEntity` (type/name map
    /// entries) plus that entity's values. Entity pairs and values keep
    /// caller order (Java `HashMap` iteration is unspecified). Duplicate
    /// type keys and value keys are kept (`ArrayList.add`). `ErrorCode`
    /// is `0`. `ErrorMessage` is null. Empty input is empty `Entries`,
    /// not null (contrast [`Self::error`]). Throttle is unused in this
    /// helper (crate encode writes `0`).
    #[must_use]
    pub fn from_quota_entities<'a, I, E, V>(entities: I) -> Self
    where
        I: IntoIterator<Item = (E, V)>,
        E: IntoIterator<Item = (&'a str, Option<&'a str>)>,
        V: IntoIterator<Item = (&'a str, f64)>,
    {
        let entries = entities
            .into_iter()
            .map(|(entity, values)| ClientQuotaEntry {
                entity: entity
                    .into_iter()
                    .map(|(entity_type, name)| {
                        ClientQuotaEntity::new(entity_type, name.map(str::to_string))
                    })
                    .collect(),
                values: values
                    .into_iter()
                    .map(|(key, value)| ClientQuotaValue::new(key, value))
                    .collect(),
            })
            .collect();
        Self::new(0, None, Some(entries))
    }

    /// DescribeClientQuotas `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Broker error message, when present.
    #[must_use]
    pub fn error_message(&self) -> Option<&str> {
        self.error_message.as_deref()
    }

    /// Matching quota entries (`None` is Java null `Entries`).
    #[must_use]
    pub fn entries(&self) -> Option<&[ClientQuotaEntry]> {
        self.entries.as_deref()
    }

    /// Java `DescribeClientQuotasResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `Collections.singletonMap`). Quota entries are not counted. This
    /// is not [`Self::error`] (Java `getErrorResponse`) / AlterClientQuotas
    /// `errorCounts`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        HashMap::from([(self.error_code, 1)])
    }
}

/// One quota key to set or remove (AlterClientQuotas).
///
/// `value` is ignored when `remove` is true. [`std::fmt::Display`] is Java
/// `ClientQuotaAlteration.Op.toString`.
#[derive(Debug, Clone, PartialEq)]
pub struct ClientQuotaOp {
    /// Quota or config key.
    pub key: String,
    /// Quota value.
    pub value: f64,
    /// When true, delete this quota key.
    pub remove: bool,
}

impl ClientQuotaOp {
    /// Quota op that sets `key` to `value`.
    #[must_use]
    pub fn set(key: impl Into<String>, value: f64) -> Self {
        Self {
            key: key.into(),
            value,
            remove: false,
        }
    }

    /// Quota op that deletes `key`.
    #[must_use]
    pub fn remove(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            value: 0.0,
            remove: true,
        }
    }

    /// Java `ClientQuotaAlteration.Op.key`.
    #[must_use]
    pub fn key(&self) -> &str {
        self.key.as_str()
    }

    /// Java `ClientQuotaAlteration.Op.value` (`None` clears the key).
    #[must_use]
    pub fn value(&self) -> Option<f64> {
        if self.remove {
            None
        } else {
            Some(self.value)
        }
    }
}

impl fmt::Display for ClientQuotaOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ClientQuotaAlteration.Op(key={}, value=", self.key)?;
        match self.value() {
            Some(v) => write_java_double(f, v)?,
            None => f.write_str("null")?,
        }
        f.write_str(")")
    }
}

/// One entity plus its ops in AlterClientQuotas.
///
/// [`std::fmt::Display`] is Java `ClientQuotaAlteration.toString`. The entity list
/// prints as one `ClientQuotaEntity(entries={...})` map.
/// [`Self::error_result`] is Java `AlterClientQuotasRequest.getErrorResponse`
/// one entry (copy entity type/name; `ErrorMessage` stays the JSON default,
/// null).
#[derive(Debug, Clone, PartialEq)]
pub struct ClientQuotaAlteration {
    /// Quota entity entries.
    pub entity: Vec<ClientQuotaEntity>,
    /// Quota alterations.
    pub ops: Vec<ClientQuotaOp>,
}

impl ClientQuotaAlteration {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(entity: Vec<ClientQuotaEntity>, ops: Vec<ClientQuotaOp>) -> Self {
        Self { entity, ops }
    }

    /// Java `ClientQuotaAlteration.entity` (one type/name pair per entry).
    #[must_use]
    pub fn entity(&self) -> &[ClientQuotaEntity] {
        &self.entity
    }

    /// Java `ClientQuotaAlteration.ops`.
    #[must_use]
    pub fn ops(&self) -> &[ClientQuotaOp] {
        &self.ops
    }

    /// Java `AlterClientQuotasRequest.getErrorResponse` one entry.
    ///
    /// Copies this entry's entity type/name list and sets `ErrorCode`.
    /// `ErrorMessage` is the JSON default (null); official Java also
    /// sets the English `Errors.message` string. Request ops are not
    /// copied. ThrottleTimeMs is a top-level field
    /// ([`AlterClientQuotasRequest::error_response`]).
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> ClientQuotaAlterationResult {
        ClientQuotaAlterationResult::error(self.entity.iter().cloned(), error_code)
    }
}

impl fmt::Display for ClientQuotaAlteration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ClientQuotaAlteration(entity=")?;
        write_java_client_quota_entity(f, &self.entity)?;
        f.write_str(", ops=")?;
        write_java_bracket_list(f, &self.ops)?;
        f.write_str(")")
    }
}

/// Per-entry result of AlterClientQuotas. Error sits on the entry;
/// there is no top-level response error_code.
///
/// [`Self::error`] is Java `AlterClientQuotasRequest.getErrorResponse`
/// one entry (`ErrorMessage` stays the JSON default, null).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientQuotaAlterationResult {
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
    /// Quota entity entries.
    pub entity: Vec<ClientQuotaEntity>,
}

impl ClientQuotaAlterationResult {
    /// Java `AlterClientQuotasRequest.getErrorResponse` one entry.
    ///
    /// Sets `Entity` (type/name pairs) and `ErrorCode`. `ErrorMessage`
    /// is the JSON default (null); official Java also sets the English
    /// `Errors.message` string. Throttle on the response is the JSON
    /// default (`0`).
    #[must_use]
    pub fn error(entity: impl IntoIterator<Item = ClientQuotaEntity>, error_code: i16) -> Self {
        Self {
            error_code,
            error_message: None,
            entity: entity.into_iter().collect(),
        }
    }

    /// Java `AlterClientQuotasRequest.getErrorResponse` Entries.
    ///
    /// Maps each request entry through [`ClientQuotaAlteration::error_result`].
    #[must_use]
    pub fn error_results(entries: &[ClientQuotaAlteration], error_code: i16) -> Vec<Self> {
        entries
            .iter()
            .map(|entry| entry.error_result(error_code))
            .collect()
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Broker error message, when present.
    #[must_use]
    pub fn error_message(&self) -> Option<&str> {
        self.error_message.as_deref()
    }

    /// Quota entity entries.
    #[must_use]
    pub fn entity(&self) -> &[ClientQuotaEntity] {
        &self.entity
    }
}

/// `true` when AlterClientQuotas `version` is flexible.
///
/// v0 is classic. v1 is the first flexible version. Kafka 4.0
/// `validVersions` is `0-1`. This crate speaks 0–1. v2+ is not spoken.
fn alter_client_quotas_flexible(version: i16) -> Result<bool> {
    match version {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(Error::protocol(format!(
            "AlterClientQuotas version {other} is not implemented"
        ))),
    }
}

/// Java `AlterClientQuotasResponse` helpers.
///
/// [`Self::from_quota_entities`] is Java
/// `AlterClientQuotasResponse.fromQuotaEntities`.
pub struct AlterClientQuotasResponse;

impl AlterClientQuotasResponse {
    /// Java `AlterClientQuotasResponse.errorCounts`.
    ///
    /// Counts per-entry error codes (including `NONE`). There is no
    /// top-level `errorCode`.
    #[must_use]
    pub fn error_counts(entries: &[ClientQuotaAlterationResult]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for entry in entries {
            let count = counts.entry(entry.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }

    /// Java `AlterClientQuotasResponse.fromQuotaEntities`.
    ///
    /// Each outer item is one Java `ClientQuotaEntity` (type/name map
    /// entries) plus that entity's `ApiError`. Entity pairs keep caller
    /// order (Java `HashMap` iteration is unspecified). Duplicate type
    /// keys are kept (`ArrayList.add`). `ErrorCode` / `ErrorMessage` come
    /// from [`ApiError::error`] / [`ApiError::message`] (the message is
    /// copied; contrast [`ClientQuotaAlterationResult::error`], which
    /// leaves `ErrorMessage` null). Throttle is unused in this helper
    /// (crate encode writes `0`).
    #[must_use]
    pub fn from_quota_entities<'a, I, E>(entities: I) -> Vec<ClientQuotaAlterationResult>
    where
        I: IntoIterator<Item = (E, ApiError)>,
        E: IntoIterator<Item = (&'a str, Option<&'a str>)>,
    {
        entities
            .into_iter()
            .map(|(entity, error)| ClientQuotaAlterationResult {
                error_code: error.error(),
                error_message: error.message().map(str::to_string),
                entity: entity
                    .into_iter()
                    .map(|(entity_type, name)| {
                        ClientQuotaEntity::new(entity_type, name.map(str::to_string))
                    })
                    .collect(),
            })
            .collect()
    }
}

/// Java `AlterClientQuotasRequest` helpers.
pub struct AlterClientQuotasRequest;

impl AlterClientQuotasRequest {
    /// Java `AlterClientQuotasRequest.entries`.
    ///
    /// Rebuilds each request entry. Duplicate `EntityType` in one
    /// entity: later `HashMap.put` wins. Entity order is first-seen
    /// (Java `HashMap` iteration is unspecified). Ops keep caller
    /// order (`ArrayList.add`). A remove op ignores leftover `Value`
    /// (Java `Op` value is null). Duplicate entries are kept.
    #[must_use]
    pub fn entries(entries: &[ClientQuotaAlteration]) -> Vec<ClientQuotaAlteration> {
        entries
            .iter()
            .map(|entry| {
                let mut entity: Vec<ClientQuotaEntity> = Vec::new();
                let mut slots: HashMap<&str, usize> = HashMap::new();
                for ent in &entry.entity {
                    if let Some(&slot) = slots.get(ent.entity_type.as_str()) {
                        if let Some(stored) = entity.get_mut(slot) {
                            stored.name = ent.name.clone();
                            continue;
                        }
                    }
                    let slot = entity.len();
                    let _ = slots.insert(ent.entity_type.as_str(), slot);
                    entity.push(ClientQuotaEntity::new(
                        ent.entity_type.clone(),
                        ent.name.clone(),
                    ));
                }
                let ops = entry
                    .ops
                    .iter()
                    .map(|op| {
                        if op.remove {
                            ClientQuotaOp::remove(op.key.clone())
                        } else {
                            ClientQuotaOp::set(op.key.clone(), op.value)
                        }
                    })
                    .collect();
                ClientQuotaAlteration::new(entity, ops)
            })
            .collect()
    }

    /// Java `AlterClientQuotasRequest.getErrorResponse`.
    ///
    /// Each entry's entity type and name are written from the caller.
    /// `ErrorMessage` stays the JSON default (null); official Java also
    /// sets the English `Errors.message` string. Request ops are not
    /// written. ThrottleTimeMs is written on every spoken version from
    /// `throttle_time_ms` (Java always calls `setThrottleTimeMs`).
    /// Convenience encode still writes `0`. This crate speaks 0–1. This
    /// is not [`Self::entries`] / [`ClientQuotaAlteration::error_result`]
    /// leftover / [`AlterClientQuotasResponse::from_quota_entities`].
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        entries: &[ClientQuotaAlteration],
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_alter_client_quotas_error_response(
            buf,
            version,
            entries,
            error_code,
            throttle_time_ms,
        )
    }
}

/// AlterClientQuotas v0–1 (classic at v0; flexible from v1; KIP-546 / KIP-599).
///
/// Official Apache JSON (`apiKey: 49`, `validVersions: "0-1"`,
/// `flexibleVersions: "1+"`) and kafka-protocol 0.18.0
/// (`AlterClientQuotasRequest` / `AlterClientQuotasResponse`).
/// Kafka 4.0 max is 1; this crate speaks 0–1.
/// Request: `Entries` of `{Entity [{EntityType, EntityName nullable,
/// tagged (v1+)}], Ops [{Key, Value FLOAT64, Remove BOOLEAN, tagged
/// (v1+)}], tagged (v1+)}`, `ValidateOnly` BOOLEAN, tagged (v1+). No
/// timeout field. Response: `ThrottleTimeMs` INT32, `Entries` of
/// `{ErrorCode INT16, ErrorMessage nullable, Entity, tagged (v1+)}`,
/// tagged (v1+). There is no top-level `error_code` — 41 is the first
/// entry ErrorCode, after throttle and the entries length (bytes 5–6
/// on leftover-empty v1 compact; classic v0 places that ErrorCode
/// later).
pub fn encode_alter_client_quotas_request(
    buf: &mut BytesMut,
    version: i16,
    entries: &[ClientQuotaAlteration],
    validate_only: bool,
) -> crate::error::Result<()> {
    let flexible = alter_client_quotas_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(entries.len()))?;
    for e in entries {
        buf::put_array_len(buf, flexible, Some(e.entity.len()))?;
        for ent in &e.entity {
            buf::put_string(buf, flexible, Some(&ent.entity_type))?;
            buf::put_string(buf, flexible, ent.name.as_deref())?;
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        buf::put_array_len(buf, flexible, Some(e.ops.len()))?;
        for op in &e.ops {
            buf::put_string(buf, flexible, Some(&op.key))?;
            buf.put_f64(op.value);
            buf.put_u8(u8::from(op.remove));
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

/// Decode an AlterClientQuotas request.
pub fn decode_alter_client_quotas_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<ClientQuotaAlteration>, bool)> {
    let flexible = alter_client_quotas_flexible(version)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut entries = Vec::with_capacity(n);
    for _ in 0..n {
        let en = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut entity = Vec::with_capacity(en);
        for _ in 0..en {
            let entity_type = buf::get_string(buf, flexible)?.unwrap_or_default();
            let name = buf::get_string(buf, flexible)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            entity.push(ClientQuotaEntity { entity_type, name });
        }
        let on = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut ops = Vec::with_capacity(on);
        for _ in 0..on {
            let key = buf::get_string(buf, flexible)?.unwrap_or_default();
            let value = buf::get_f64(buf)?;
            let remove = buf::get_bool(buf)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            ops.push(ClientQuotaOp { key, value, remove });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        entries.push(ClientQuotaAlteration { entity, ops });
    }
    let validate_only = buf::get_bool(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((entries, validate_only))
}

/// Encode an AlterClientQuotas response (v0–1).
///
/// ThrottleTimeMs is the JSON default (`0`) on every spoken version
/// (JSON `0+`).
pub fn encode_alter_client_quotas_response(
    buf: &mut BytesMut,
    version: i16,
    results: &[ClientQuotaAlterationResult],
) -> crate::error::Result<()> {
    encode_alter_client_quotas_response_with_throttle(buf, version, results, 0)
}

/// Encode AlterClientQuotas v0–v1 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on every spoken version. v0 is
/// classic. v1 is flexible. Kafka 4.0 `validVersions` is `0-1`. This
/// crate speaks 0–1. v2+ is not spoken. There is no top-level ErrorCode.
pub fn encode_alter_client_quotas_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    results: &[ClientQuotaAlterationResult],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = alter_client_quotas_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(results.len()))?;
    for r in results {
        buf.put_i16(r.error_code);
        buf::put_string(buf, flexible, r.error_message.as_deref())?;
        buf::put_array_len(buf, flexible, Some(r.entity.len()))?;
        for ent in &r.entity {
            buf::put_string(buf, flexible, Some(&ent.entity_type))?;
            buf::put_string(buf, flexible, ent.name.as_deref())?;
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

/// AlterClientQuotas error body written from the request entries.
///
/// The bytes match [`ClientQuotaAlteration::error_result`]: null error
/// message. Request ops are omitted.
fn encode_alter_client_quotas_error_response(
    buf: &mut BytesMut,
    version: i16,
    entries: &[ClientQuotaAlteration],
    error_code: i16,
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = alter_client_quotas_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(entries.len()))?;
    for entry in entries {
        buf.put_i16(error_code);
        buf::put_string(buf, flexible, None)?;
        buf::put_array_len(buf, flexible, Some(entry.entity.len()))?;
        for entity in &entry.entity {
            buf::put_string(buf, flexible, Some(&entity.entity_type))?;
            buf::put_string(buf, flexible, entity.name.as_deref())?;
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

/// Decode an AlterClientQuotas response.
///
/// Returns `(entries, throttle_time_ms)`. ThrottleTimeMs is JSON `0+`
/// (always on the wire). There is no top-level ErrorCode.
pub fn decode_alter_client_quotas_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<ClientQuotaAlterationResult>, i32)> {
    let flexible = alter_client_quotas_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut results = Vec::with_capacity(n);
    for _ in 0..n {
        let error_code = buf::get_i16(buf)?;
        let error_message = buf::get_string(buf, flexible)?;
        let en = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut entity = Vec::with_capacity(en);
        for _ in 0..en {
            let entity_type = buf::get_string(buf, flexible)?.unwrap_or_default();
            let name = buf::get_string(buf, flexible)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            entity.push(ClientQuotaEntity { entity_type, name });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        results.push(ClientQuotaAlterationResult {
            error_code,
            error_message,
            entity,
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((results, throttle_time_ms))
}

/// `true` when DescribeClientQuotas `version` is flexible.
///
/// v0 is classic. v1 is the first flexible version. Kafka 4.0
/// `validVersions` is `0-1`. This crate speaks 0–1. v2+ is not spoken.
fn describe_client_quotas_flexible(version: i16) -> Result<bool> {
    match version {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(Error::protocol(format!(
            "DescribeClientQuotas version {other} is not implemented"
        ))),
    }
}

/// DescribeClientQuotas v0–1 (classic at v0; flexible from v1; KIP-219).
///
/// Official Apache JSON (`apiKey: 48`, `validVersions: "0-1"`,
/// `flexibleVersions: "1+"`, listeners `broker` only) and
/// kafka-protocol 0.18.0. Request: `Components` of `{EntityType,
/// MatchType INT8 (0 exact / 1 default / 2 any), Match nullable,
/// tagged (v1+)}`, `Strict` BOOLEAN, tagged (v1+). Response:
/// `ThrottleTimeMs` INT32, **top-level `ErrorCode` INT16**, nullable
/// `ErrorMessage`, nullable `Entries` of `{Entity [{EntityType,
/// EntityName nullable, tagged (v1+)}], Values [{Key, Value FLOAT64,
/// tagged (v1+)}], tagged (v1+)}`, tagged (v1+). Measured
/// independently from kafka-protocol 0.18.0 (`client` encodes the
/// request; `broker` encodes the response): **the top-level ErrorCode
/// is the INT16 at bytes 4–5**, after throttle — not a first-result
/// field (AlterClientQuotas puts the first-entry code at bytes 5–6
/// on v1). This is not a controller hop.
pub fn encode_describe_client_quotas_request(
    buf: &mut BytesMut,
    version: i16,
    components: &[ClientQuotaFilterComponent],
    strict: bool,
) -> crate::error::Result<()> {
    let flexible = describe_client_quotas_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(components.len()))?;
    for c in components {
        buf::put_string(buf, flexible, Some(&c.entity_type))?;
        buf.put_i8(c.match_type);
        buf::put_string(buf, flexible, c.match_value.as_deref())?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    buf.put_u8(u8::from(strict));
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a DescribeClientQuotas request.
pub fn decode_describe_client_quotas_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<ClientQuotaFilterComponent>, bool)> {
    let flexible = describe_client_quotas_flexible(version)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut components = Vec::with_capacity(n);
    for _ in 0..n {
        let entity_type = buf::get_string(buf, flexible)?.unwrap_or_default();
        let match_type = buf::get_i8(buf)?;
        let match_value = buf::get_string(buf, flexible)?;
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        components.push(ClientQuotaFilterComponent {
            entity_type,
            match_type,
            match_value,
        });
    }
    let strict = buf::get_bool(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((components, strict))
}

/// Encode a DescribeClientQuotas response (v0–1).
///
/// ThrottleTimeMs is JSON `0+` (`resp.throttle_time_ms`; JSON default
/// `0`). v0 is classic. v1 is flexible. Kafka 4.0 `validVersions` is
/// `0-1`. This crate speaks 0–1. v2+ is not spoken.
pub fn encode_describe_client_quotas_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &DescribeClientQuotasResponse,
) -> crate::error::Result<()> {
    let flexible = describe_client_quotas_flexible(version)?;
    buf.put_i32(resp.throttle_time_ms);
    buf.put_i16(resp.error_code);
    buf::put_string(buf, flexible, resp.error_message.as_deref())?;
    match &resp.entries {
        None => buf::put_array_len(buf, flexible, None)?,
        Some(entries) => {
            buf::put_array_len(buf, flexible, Some(entries.len()))?;
            for e in entries {
                buf::put_array_len(buf, flexible, Some(e.entity.len()))?;
                for ent in &e.entity {
                    buf::put_string(buf, flexible, Some(&ent.entity_type))?;
                    buf::put_string(buf, flexible, ent.name.as_deref())?;
                    if flexible {
                        buf::put_empty_tagged_fields(buf);
                    }
                }
                buf::put_array_len(buf, flexible, Some(e.values.len()))?;
                for v in &e.values {
                    buf::put_string(buf, flexible, Some(&v.key))?;
                    buf.put_f64(v.value);
                    if flexible {
                        buf::put_empty_tagged_fields(buf);
                    }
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

/// Decode a DescribeClientQuotas response.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire). Top-level ErrorCode
/// is at bytes 4–5.
pub fn decode_describe_client_quotas_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<DescribeClientQuotasResponse> {
    let flexible = describe_client_quotas_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let error_message = buf::get_string(buf, flexible)?;
    let entries = match buf::get_array_len(buf, flexible)? {
        None => None,
        Some(n) => {
            let mut entries = Vec::with_capacity(n);
            for _ in 0..n {
                let en = buf::get_array_len(buf, flexible)?.unwrap_or(0);
                let mut entity = Vec::with_capacity(en);
                for _ in 0..en {
                    let entity_type = buf::get_string(buf, flexible)?.unwrap_or_default();
                    let name = buf::get_string(buf, flexible)?;
                    if flexible {
                        buf::skip_tagged_fields(buf)?;
                    }
                    entity.push(ClientQuotaEntity { entity_type, name });
                }
                let vn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
                let mut values = Vec::with_capacity(vn);
                for _ in 0..vn {
                    let key = buf::get_string(buf, flexible)?.unwrap_or_default();
                    let value = buf::get_f64(buf)?;
                    if flexible {
                        buf::skip_tagged_fields(buf)?;
                    }
                    values.push(ClientQuotaValue { key, value });
                }
                if flexible {
                    buf::skip_tagged_fields(buf)?;
                }
                entries.push(ClientQuotaEntry { entity, values });
            }
            Some(entries)
        }
    };
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(DescribeClientQuotasResponse {
        throttle_time_ms,
        error_code,
        error_message,
        entries,
    })
}

#[cfg(test)]
mod tests;
