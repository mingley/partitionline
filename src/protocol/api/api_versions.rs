//! ApiVersions codec and version negotiation.

use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api_keys::{pick_version, API_VERSIONS};
use crate::protocol::buf;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::HashMap;
use std::time::Duration;

/// One key in an ApiVersions response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiVersion {
    /// Kafka api key.
    pub api_key: i16,
    /// Lowest version the broker speaks.
    pub min_version: i16,
    /// Highest version the broker speaks.
    pub max_version: i16,
}

impl ApiVersion {
    /// Java `ApiVersionsResponseData.ApiVersion.apiKey`.
    #[must_use]
    pub fn api_key(&self) -> i16 {
        self.api_key
    }

    /// Java `ApiVersionsResponseData.ApiVersion.minVersion`.
    #[must_use]
    pub fn min_version(&self) -> i16 {
        self.min_version
    }

    /// Java `ApiVersionsResponseData.ApiVersion.maxVersion`.
    #[must_use]
    pub fn max_version(&self) -> i16 {
        self.max_version
    }
}

/// One broker-supported feature in ApiVersions v3+ tagged field 0 (KIP-482).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupportedFeatureKey {
    /// Feature name (for example `metadata.version`).
    pub name: String,
    /// Lowest version the broker supports.
    pub min_version: i16,
    /// Highest version the broker supports.
    pub max_version: i16,
}

impl SupportedFeatureKey {
    /// Java `ApiVersionsResponseData.SupportedFeatureKey.name`.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Java `ApiVersionsResponseData.SupportedFeatureKey.minVersion`.
    #[must_use]
    pub fn min_version(&self) -> i16 {
        self.min_version
    }

    /// Java `ApiVersionsResponseData.SupportedFeatureKey.maxVersion`.
    #[must_use]
    pub fn max_version(&self) -> i16 {
        self.max_version
    }
}

/// One finalized feature in ApiVersions v3+ tagged field 2 (KIP-482).
///
/// Wire order is `max_version_level` then `min_version_level`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinalizedFeatureKey {
    /// Feature name (for example `metadata.version`).
    pub name: String,
    /// Highest finalized version.
    pub max_version_level: i16,
    /// Lowest finalized version.
    pub min_version_level: i16,
}

impl FinalizedFeatureKey {
    /// Java `ApiVersionsResponseData.FinalizedFeatureKey.name`.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Java `ApiVersionsResponseData.FinalizedFeatureKey.maxVersionLevel`.
    #[must_use]
    pub fn max_version_level(&self) -> i16 {
        self.max_version_level
    }

    /// Java `ApiVersionsResponseData.FinalizedFeatureKey.minVersionLevel`.
    #[must_use]
    pub fn min_version_level(&self) -> i16 {
        self.min_version_level
    }
}

/// ApiVersions response body.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ApiVersionsResponse {
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Supported api keys.
    pub api_keys: Vec<ApiVersion>,
    /// Throttle time (v1+).
    pub throttle_time_ms: i32,
    /// Supported features (v3+ tagged field 0). Empty when omitted.
    pub supported_features: Vec<SupportedFeatureKey>,
    /// Finalized-features epoch (v3+ tagged field 1). `None` when omitted or `-1`.
    pub finalized_features_epoch: Option<i64>,
    /// Finalized features (v3+ tagged field 2). Empty when omitted.
    pub finalized_features: Vec<FinalizedFeatureKey>,
    /// ZooKeeper migration ready (v3+ tagged field 3, KIP-866).
    pub zk_migration_ready: bool,
}

impl ApiVersionsResponse {
    /// Java `ApiVersionsResponse.UNKNOWN_FINALIZED_FEATURES_EPOCH`.
    pub const UNKNOWN_FINALIZED_FEATURES_EPOCH: i64 = -1;

    /// Java `ApiVersionsResponse.apiVersion` (`None` when the key is absent).
    #[must_use]
    pub fn api_version(&self, api_key: i16) -> Option<&ApiVersion> {
        self.api_keys.iter().find(|k| k.api_key == api_key)
    }

    /// Java `ApiVersionsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 2
    }

    /// Java `ApiVersionsResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `errorCounts(Errors.forCode)` / `Collections.singletonMap`). Api
    /// keys and features are not counted. Java `ApiVersionsResponse`
    /// has no `error()` helper. This is not Metadata / Produce
    /// `errorCounts`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        HashMap::from([(self.error_code, 1)])
    }

    /// Java `ApiVersionsResponse.zkMigrationReady`.
    #[must_use]
    pub fn zk_migration_ready(&self) -> bool {
        self.zk_migration_ready
    }

    /// Java `ApiVersionsResponse.intersect`.
    ///
    /// `None` for either side is Java `null` (`Optional.empty`). Overlapping
    /// ranges return the common min/max. No overlap is `None`. Different
    /// api keys are Java `IllegalArgumentException`.
    pub fn intersect(
        this_version: Option<&ApiVersion>,
        other: Option<&ApiVersion>,
    ) -> Result<Option<ApiVersion>> {
        let (Some(this_version), Some(other)) = (this_version, other) else {
            return Ok(None);
        };
        if this_version.api_key() != other.api_key() {
            return Err(Error::protocol(format!(
                "thisVersion.apiKey: {} must be equal to other.apiKey: {}",
                this_version.api_key(),
                other.api_key()
            )));
        }
        let min_version = this_version.min_version().max(other.min_version());
        let max_version = this_version.max_version().min(other.max_version());
        if min_version > max_version {
            Ok(None)
        } else {
            Ok(Some(ApiVersion {
                api_key: this_version.api_key(),
                min_version,
                max_version,
            }))
        }
    }

    /// Java `ApiVersionsResponse.createFinalizedFeatureKeys`.
    ///
    /// Last-wins on feature name (Java `HashMap.put`). Order is first-seen
    /// (Java `HashMap.entrySet` order is unspecified). Level `0` is omitted
    /// (`if (versionLevel != 0)`). Surviving names copy that level onto
    /// both `min_version_level` and `max_version_level`. Encode still writes
    /// FinalizedFeatures as-is.
    #[must_use]
    pub fn create_finalized_feature_keys<'a, I>(finalized_features: I) -> Vec<FinalizedFeatureKey>
    where
        I: IntoIterator<Item = (&'a str, i16)>,
    {
        let mut order: Vec<&str> = Vec::new();
        let mut levels: HashMap<&str, i16> = HashMap::new();
        for (name, level) in finalized_features {
            if let Some(stored) = levels.get_mut(name) {
                *stored = level;
                continue;
            }
            order.push(name);
            let _ = levels.insert(name, level);
        }
        order
            .into_iter()
            .filter_map(|name| {
                let level = levels.remove(name)?;
                (level != 0).then_some(FinalizedFeatureKey {
                    name: name.to_owned(),
                    max_version_level: level,
                    min_version_level: level,
                })
            })
            .collect()
    }

    /// Java `ApiVersionsResponse.maybeFilterSupportedFeatureKeys`.
    ///
    /// When `alter_feature_level_0` is true, omit features whose
    /// `min_version` is `0` (KAFKA-17492: older clients cannot
    /// deserialize min 0; Java Builder sets this for ApiVersions before
    /// v4). Other features are copied as-is. Names are not uniqued (Java
    /// `Features.features()` is already a unique Map). Encode already
    /// applies the equivalent filter (`version >= 4 || min_version != 0`).
    #[must_use]
    pub fn maybe_filter_supported_feature_keys(
        supported_features: &[SupportedFeatureKey],
        alter_feature_level_0: bool,
    ) -> Vec<SupportedFeatureKey> {
        supported_features
            .iter()
            .filter(|feature| !(alter_feature_level_0 && feature.min_version == 0))
            .cloned()
            .collect()
    }
}

/// Java `ApiVersionsRequest` helpers.
pub struct ApiVersionsRequest;

impl ApiVersionsRequest {
    /// Java `ApiVersionsRequest.isValid`.
    ///
    /// v3+ requires ClientSoftwareName and ClientSoftwareVersion to start and
    /// end with an ASCII alphanumeric, with interior `-` and `.` allowed.
    /// Empty is invalid. Below v3 this is always true. Encode does not reject
    /// invalid names; Java Builder does not either.
    #[must_use]
    pub fn is_valid(version: i16, software_name: &str, software_version: &str) -> bool {
        version < 3
            || (client_software_name_or_version_ok(software_name)
                && client_software_name_or_version_ok(software_version))
    }

    /// Java `ApiVersionsRequest.getErrorResponse`.
    ///
    /// `UNSUPPORTED_VERSION` (35) fills ApiKeys with Java
    /// `ApiVersionsResponse.toApiVersion(API_VERSIONS)` (this crate /
    /// Kafka 4.0: min 0, max 4). Any other error, including `NONE`,
    /// leaves ApiKeys empty. SupportedFeatures / FinalizedFeatures /
    /// ZkMigrationReady stay at JSON defaults (omitted / empty /
    /// false). Throttle is the JSON default (`0`); crate encode omits
    /// the field on v0. Encode still writes the caller's `api_keys`
    /// as-is.
    #[must_use]
    pub fn error_response(error_code: i16) -> ApiVersionsResponse {
        ApiVersionsResponse {
            error_code,
            api_keys: if error_code == crate::error::UNSUPPORTED_VERSION {
                vec![ApiVersion {
                    api_key: API_VERSIONS,
                    min_version: 0,
                    max_version: 4,
                }]
            } else {
                Vec::new()
            },
            ..Default::default()
        }
    }
}

/// Java `ApiVersionsRequest` `SOFTWARE_NAME_VERSION_PATTERN`.
fn client_software_name_or_version_ok(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_alphanumeric() {
        return false;
    }
    let Some(last) = chars.next_back() else {
        return true;
    };
    last.is_ascii_alphanumeric() && chars.all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '.')
}

/// `true` when ApiVersions `version` is flexible (v3+).
///
/// v0–v2 are classic (empty request). v3–v4 send ClientSoftwareName /
/// ClientSoftwareVersion. v4 allows SupportedFeatures.MinVersion 0
/// (KAFKA-17011).
fn api_versions_flexible(version: i16) -> Result<bool> {
    match version {
        0..=2 => Ok(false),
        3..=4 => Ok(true),
        other => Err(Error::protocol(format!(
            "ApiVersions version {other} is not implemented"
        ))),
    }
}

/// Encode ApiVersions v0–v4.
///
/// Kafka 4.0 JSON: `validVersions: "0-4"`, `flexibleVersions: "3+"`. v0–v2 are
/// empty. v3 and v4 request match (ClientSoftwareName / ClientSoftwareVersion).
/// v4 lets the broker return features with MinVersion 0 (KAFKA-17011). This
/// crate speaks 0–4.
pub fn encode_api_versions_request(
    buf: &mut BytesMut,
    version: i16,
    software_name: &str,
    software_version: &str,
) -> crate::error::Result<()> {
    let flexible = api_versions_flexible(version)?;
    if version >= 3 {
        buf::put_string(buf, flexible, Some(software_name))?;
        buf::put_string(buf, flexible, Some(software_version))?;
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode ApiVersions v0–v4: `(software_name, software_version)`.
/// Empty on v0–v2.
pub fn decode_api_versions_request<B: Buf>(buf: &mut B, version: i16) -> Result<(String, String)> {
    let flexible = api_versions_flexible(version)?;
    if version >= 3 {
        let name = buf::get_string(buf, flexible)?.unwrap_or_default();
        let software_version = buf::get_string(buf, flexible)?.unwrap_or_default();
        buf::skip_tagged_fields(buf)?;
        return Ok((name, software_version));
    }
    Ok((String::new(), String::new()))
}

/// Decode ApiVersions v0–v4 (classic v0–2, flexible v3–v4).
///
/// The decoded API-version and feature metadata is limited to 128 MiB,
/// independently of the input frame limit. Oversized metadata returns a
/// protocol error; allocator bookkeeping and the input buffer are separate.
pub fn decode_api_versions_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<ApiVersionsResponse> {
    decode_api_versions_response_with_metadata_limit(buf, version, API_VERSIONS_METADATA_BUDGET)
}

/// Decode an ApiVersions response with an explicit limit for decoded array
/// slots and feature-name allocations, in bytes. This low-level setting does
/// not change the limit used by connection negotiation. The input buffer,
/// transient errors and allocator bookkeeping are not included in the limit.
pub fn decode_api_versions_response_with_metadata_limit<B: Buf>(
    buf: &mut B,
    version: i16,
    max_metadata_bytes: usize,
) -> Result<ApiVersionsResponse> {
    let flexible = api_versions_flexible(version)?;
    let error_code = buf::get_i16(buf)?;
    let count = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut budget = ApiVersionsDecodeBudget {
        charged: 0,
        limit: max_metadata_bytes,
    };
    let mut api_keys = bounded_api_versions_vec::<ApiVersion, _>(
        buf,
        count,
        if flexible { 7 } else { 6 },
        &mut budget,
    )?;
    for _ in 0..count {
        reserve_api_versions_item(&mut api_keys, count, &mut budget)?;
        let api_key = buf::get_i16(buf)?;
        let min_version = buf::get_i16(buf)?;
        let max_version = buf::get_i16(buf)?;
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        api_keys.push(ApiVersion {
            api_key,
            min_version,
            max_version,
        });
    }
    let throttle_time_ms = if version >= 1 { buf::get_i32(buf)? } else { 0 };
    let tagged = if flexible {
        decode_api_versions_tagged_fields(buf, &mut budget)?
    } else {
        ApiVersionsTaggedFields {
            supported: Vec::new(),
            epoch: None,
            finalized: Vec::new(),
            zk_migration_ready: false,
        }
    };
    Ok(ApiVersionsResponse {
        error_code,
        api_keys,
        throttle_time_ms,
        supported_features: tagged.supported,
        finalized_features_epoch: tagged.epoch,
        finalized_features: tagged.finalized,
        zk_migration_ready: tagged.zk_migration_ready,
    })
}

// ApiVersions runs before authentication. Bound retained vector slots and
// feature-name storage independently of the framed input buffer. The network
// frame limit is separate, and allocator bookkeeping is not included here.
const API_VERSIONS_METADATA_BUDGET: usize = 128 * 1024 * 1024;

const API_VERSIONS_INITIAL_SLOTS: usize = 256;

struct ApiVersionsDecodeBudget {
    charged: usize,
    limit: usize,
}

#[cfg(test)]
impl Default for ApiVersionsDecodeBudget {
    fn default() -> Self {
        Self {
            charged: 0,
            limit: API_VERSIONS_METADATA_BUDGET,
        }
    }
}

impl ApiVersionsDecodeBudget {
    pub(super) fn charge(&mut self, bytes: usize) -> Result<()> {
        let next = self
            .charged
            .checked_add(bytes)
            .ok_or_else(|| Error::protocol("ApiVersions metadata size overflow"))?;
        if next > self.limit {
            return Err(Error::protocol("ApiVersions metadata budget exceeded"));
        }
        self.charged = next;
        Ok(())
    }
}

fn bounded_api_versions_vec<T, B: Buf>(
    buf: &B,
    count: usize,
    minimum_wire_bytes: usize,
    budget: &mut ApiVersionsDecodeBudget,
) -> Result<Vec<T>> {
    if count > buf.remaining() / minimum_wire_bytes {
        return Err(Error::protocol("ApiVersions array exceeds remaining bytes"));
    }
    let slots = count
        .checked_mul(std::mem::size_of::<T>())
        .ok_or_else(|| Error::protocol("ApiVersions metadata size overflow"))?;
    budget.charge(slots)?;
    Ok(Vec::new())
}

// Reserve at most a small initial chunk, then grow after earlier elements
// have parsed. Geometric growth keeps large responses amortized linear. The
// declared slot count is already charged; account for any reported excess.
fn reserve_api_versions_item<T>(
    out: &mut Vec<T>,
    count: usize,
    budget: &mut ApiVersionsDecodeBudget,
) -> Result<()> {
    if out.len() < out.capacity() {
        return Ok(());
    }
    let target = out
        .capacity()
        .saturating_mul(2)
        .max(API_VERSIONS_INITIAL_SLOTS)
        .min(count);
    let additional = target.saturating_sub(out.len());
    out.try_reserve_exact(additional)
        .map_err(|_| Error::protocol("ApiVersions array allocation failed"))?;
    if out.capacity() > count {
        let excess = out
            .capacity()
            .saturating_sub(count)
            .checked_mul(std::mem::size_of::<T>())
            .ok_or_else(|| Error::protocol("ApiVersions metadata size overflow"))?;
        budget.charge(excess)?;
    }
    Ok(())
}

fn api_versions_feature_name<B: Buf>(
    buf: &mut B,
    budget: &mut ApiVersionsDecodeBudget,
) -> Result<String> {
    let encoded = buf::get_unsigned_varint(buf)?;
    if encoded == 0 {
        return Ok(String::new());
    }
    let len = buf::usize_from_u32(encoded - 1)?;
    if len > buf.remaining() {
        return Err(Error::protocol(
            "ApiVersions feature name exceeds remaining bytes",
        ));
    }
    budget.charge(len)?;
    let bytes = buf::copy_exact(buf, len)?;
    budget.charge(bytes.capacity().saturating_sub(len))?;
    String::from_utf8(bytes).map_err(|error| Error::protocol(error.to_string()))
}

/// Parse an ApiVersions body, falling back to v0 when the sent version does
/// not (KIP-511: brokers 2.4+ answer an unsupported request
/// with a v0 UNSUPPORTED_VERSION body).
pub fn decode_api_versions_handshake(bytes: &[u8], version: i16) -> Result<ApiVersionsResponse> {
    let mut cur = bytes;
    if let Ok(resp) = decode_api_versions_response(&mut cur, version) {
        if !cur.has_remaining() {
            return Ok(resp);
        }
    }
    if version != 0 {
        let mut cur = bytes;
        if let Ok(resp) = decode_api_versions_response(&mut cur, 0) {
            if !cur.has_remaining() {
                return Ok(resp);
            }
        }
    }
    let mut cur = bytes;
    decode_api_versions_response(&mut cur, version)
}

/// Send ApiVersions at client max (v4) and retry once on
/// `UNSUPPORTED_VERSION` (KIP-511).
///
/// Brokers older than v4 respond with a v0 body listing the supported
/// ApiVersions range. The client then re-issues at
/// `pick_version(broker_min, broker_max, 0, 4)`.
pub async fn negotiate_api_versions(
    conn: &mut BrokerConn,
    request_timeout: Duration,
) -> Result<ApiVersionsResponse> {
    const SENT: i16 = 4;
    let body = conn
        .roundtrip(
            API_VERSIONS,
            SENT,
            |buf| encode_api_versions_request(buf, SENT, "partitionline", "0.1.0"),
            request_timeout,
        )
        .await?;
    let resp = decode_api_versions_handshake(body.as_ref(), SENT)?;
    if resp.error_code == 0 {
        return Ok(resp);
    }
    if resp.error_code != crate::error::UNSUPPORTED_VERSION {
        return Err(Error::broker(resp.error_code, "ApiVersions"));
    }
    let retry = resp
        .api_version(API_VERSIONS)
        .and_then(|v| pick_version(v.min_version, v.max_version, 0, SENT))
        .unwrap_or(0);
    if retry == SENT {
        return Err(Error::broker(resp.error_code, "ApiVersions"));
    }
    let body = conn
        .roundtrip(
            API_VERSIONS,
            retry,
            |buf| encode_api_versions_request(buf, retry, "partitionline", "0.1.0"),
            request_timeout,
        )
        .await?;
    let resp = decode_api_versions_handshake(body.as_ref(), retry)?;
    if resp.error_code != 0 {
        return Err(Error::broker(resp.error_code, "ApiVersions"));
    }
    Ok(resp)
}

/// Encode ApiVersions v0–v4 (used by the mock broker).
///
/// v0–v3 omit SupportedFeatures with MinVersion 0 (KAFKA-17011 / KAFKA-17492).
pub fn encode_api_versions_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &ApiVersionsResponse,
) -> crate::error::Result<()> {
    let flexible = api_versions_flexible(version)?;
    // Enough for every API row, so a cold buffer grows once.
    buf.reserve(resp.api_keys.len() * 7 + 32);
    buf.put_i16(resp.error_code);
    buf::put_array_len(buf, flexible, Some(resp.api_keys.len()))?;
    for api in &resp.api_keys {
        buf.put_i16(api.api_key);
        buf.put_i16(api.min_version);
        buf.put_i16(api.max_version);
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if version >= 1 {
        buf.put_i32(resp.throttle_time_ms);
    }
    if flexible {
        encode_api_versions_tagged_fields(buf, version, resp)?;
    }
    Ok(())
}

fn api_versions_compact_array_len(len: usize) -> Result<usize> {
    let value = buf::u32_from_usize(len)?
        .checked_add(1)
        .ok_or_else(|| Error::protocol("compact array overflow"))?;
    Ok(buf::unsigned_varint_size(value))
}

fn api_versions_compact_string_len(value: &str) -> Result<usize> {
    let encoded = buf::u32_from_usize(value.len())?
        .checked_add(1)
        .ok_or_else(|| Error::protocol("compact string overflow"))?;
    add_api_versions_len(buf::unsigned_varint_size(encoded), value.len())
}

fn add_api_versions_len(total: usize, next: usize) -> Result<usize> {
    total
        .checked_add(next)
        .ok_or_else(|| Error::protocol("api versions size overflow"))
}

fn keep_supported_feature(version: i16, feature: &SupportedFeatureKey) -> bool {
    version >= 4 || feature.min_version != 0
}

fn supported_features_payload_len(
    version: i16,
    features: &[SupportedFeatureKey],
) -> Result<Option<usize>> {
    let mut kept = 0usize;
    let mut body = 0usize;
    for feature in features {
        if keep_supported_feature(version, feature) {
            kept += 1;
            body = add_api_versions_len(body, feature_key_len(&feature.name)?)?;
        }
    }
    if kept == 0 {
        return Ok(None);
    }
    let header = api_versions_compact_array_len(kept)?;
    Ok(Some(add_api_versions_len(header, body)?))
}

fn finalized_features_payload_len(features: &[FinalizedFeatureKey]) -> Result<usize> {
    let mut body = api_versions_compact_array_len(features.len())?;
    for feature in features {
        body = add_api_versions_len(body, feature_key_len(&feature.name)?)?;
    }
    Ok(body)
}

/// Compact feature name, two `i16`s, and an empty tagged-field section.
fn feature_key_len(name: &str) -> Result<usize> {
    add_api_versions_len(api_versions_compact_string_len(name)?, 5)
}

struct ApiVersionsTaggedFields {
    supported: Vec<SupportedFeatureKey>,
    epoch: Option<i64>,
    finalized: Vec<FinalizedFeatureKey>,
    zk_migration_ready: bool,
}

pub(super) fn expect_end<B: Buf>(buf: &B, what: &'static str) -> Result<()> {
    if buf.has_remaining() {
        Err(Error::protocol(format!("{what} leftover")))
    } else {
        Ok(())
    }
}

fn write_supported_features(
    buf: &mut BytesMut,
    version: i16,
    features: &[SupportedFeatureKey],
) -> Result<()> {
    let kept = features
        .iter()
        .filter(|feature| keep_supported_feature(version, feature))
        .count();
    buf::put_array_len(buf, true, Some(kept))?;
    for feature in features {
        if !keep_supported_feature(version, feature) {
            continue;
        }
        buf::put_compact_string(buf, Some(&feature.name))?;
        buf.put_i16(feature.min_version);
        buf.put_i16(feature.max_version);
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn decode_supported_feature_keys<B: Buf>(
    buf: &mut B,
    budget: &mut ApiVersionsDecodeBudget,
) -> Result<Vec<SupportedFeatureKey>> {
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut out = bounded_api_versions_vec::<SupportedFeatureKey, _>(buf, n, 6, budget)?;
    for _ in 0..n {
        reserve_api_versions_item(&mut out, n, budget)?;
        let name = api_versions_feature_name(buf, budget)?;
        let min_version = buf::get_i16(buf)?;
        let max_version = buf::get_i16(buf)?;
        buf::skip_tagged_fields(buf)?;
        out.push(SupportedFeatureKey {
            name,
            min_version,
            max_version,
        });
    }
    Ok(out)
}

fn write_finalized_features(buf: &mut BytesMut, features: &[FinalizedFeatureKey]) -> Result<()> {
    buf::put_array_len(buf, true, Some(features.len()))?;
    for feature in features {
        buf::put_compact_string(buf, Some(&feature.name))?;
        buf.put_i16(feature.max_version_level);
        buf.put_i16(feature.min_version_level);
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn decode_finalized_feature_keys<B: Buf>(
    buf: &mut B,
    budget: &mut ApiVersionsDecodeBudget,
) -> Result<Vec<FinalizedFeatureKey>> {
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut out = bounded_api_versions_vec::<FinalizedFeatureKey, _>(buf, n, 6, budget)?;
    for _ in 0..n {
        reserve_api_versions_item(&mut out, n, budget)?;
        let name = api_versions_feature_name(buf, budget)?;
        let max_version_level = buf::get_i16(buf)?;
        let min_version_level = buf::get_i16(buf)?;
        buf::skip_tagged_fields(buf)?;
        out.push(FinalizedFeatureKey {
            name,
            max_version_level,
            min_version_level,
        });
    }
    Ok(out)
}

fn encode_api_versions_tagged_fields(
    buf: &mut BytesMut,
    version: i16,
    resp: &ApiVersionsResponse,
) -> Result<()> {
    let supported = supported_features_payload_len(version, &resp.supported_features)?;
    let epoch = resp.finalized_features_epoch.filter(|epoch| *epoch >= 0);
    let finalized = if resp.finalized_features.is_empty() {
        None
    } else {
        Some(finalized_features_payload_len(&resp.finalized_features)?)
    };
    let mut count = 0u32;
    if supported.is_some() {
        count += 1;
    }
    if epoch.is_some() {
        count += 1;
    }
    if finalized.is_some() {
        count += 1;
    }
    if resp.zk_migration_ready {
        count += 1;
    }
    buf::put_unsigned_varint(buf, count);
    if let Some(payload) = supported {
        put_api_versions_tag(buf, 0, payload)?;
        write_supported_features(buf, version, &resp.supported_features)?;
    }
    if let Some(epoch) = epoch {
        put_api_versions_tag(buf, 1, 8)?;
        buf.put_i64(epoch);
    }
    if let Some(payload) = finalized {
        put_api_versions_tag(buf, 2, payload)?;
        write_finalized_features(buf, &resp.finalized_features)?;
    }
    if resp.zk_migration_ready {
        put_api_versions_tag(buf, 3, 1)?;
        buf.put_u8(1);
    }
    Ok(())
}

fn put_api_versions_tag(buf: &mut BytesMut, tag: u32, payload: usize) -> Result<()> {
    buf::put_unsigned_varint(buf, tag);
    buf::put_unsigned_varint(buf, buf::u32_from_usize(payload)?);
    Ok(())
}

fn decode_api_versions_tagged_fields<B: Buf>(
    buf: &mut B,
    budget: &mut ApiVersionsDecodeBudget,
) -> Result<ApiVersionsTaggedFields> {
    let tags = buf::usize_from_u32(buf::get_unsigned_varint(buf)?)?;
    // Every tag needs at least one byte for its ID and one for its size.
    if tags > buf.remaining() / 2 {
        return Err(Error::protocol(
            "ApiVersions tagged field count exceeds remaining bytes",
        ));
    }
    let mut supported = Vec::new();
    let mut epoch = None;
    let mut finalized = Vec::new();
    let mut zk = false;
    let mut previous = None;
    for _ in 0..tags {
        let tag = buf::get_unsigned_varint(buf)?;
        if previous.is_some_and(|old| tag <= old) {
            return Err(Error::protocol(
                "tagged fields must be in ascending tag order",
            ));
        }
        previous = Some(tag);
        let size = buf::usize_from_u32(buf::get_unsigned_varint(buf)?)?;
        if size > buf.remaining() {
            return Err(Error::protocol("ApiVersions tag exceeds remaining bytes"));
        }
        // Take limits reads to this field without collecting every unknown tag
        // or copying large fields, including when B is a segmented buffer.
        let mut value = (&mut *buf).take(size);
        match tag {
            0 => {
                supported = decode_supported_feature_keys(&mut value, budget)?;
                expect_end(&value, "supported_features")?;
            }
            1 => {
                let v = buf::get_i64(&mut value)?;
                expect_end(&value, "finalized_features_epoch")?;
                epoch = (v != ApiVersionsResponse::UNKNOWN_FINALIZED_FEATURES_EPOCH && v >= 0)
                    .then_some(v);
            }
            2 => {
                finalized = decode_finalized_feature_keys(&mut value, budget)?;
                expect_end(&value, "finalized_features")?;
            }
            3 => {
                zk = buf::get_bool(&mut value)?;
                expect_end(&value, "zk_migration_ready")?;
            }
            _ => value.advance(size),
        }
    }
    Ok(ApiVersionsTaggedFields {
        supported,
        epoch,
        finalized,
        zk_migration_ready: zk,
    })
}

#[cfg(test)]
mod tests;
