//! UpdateFeatures codec.

use std::collections::HashMap;
use std::fmt;

use bytes::{Buf, BufMut, BytesMut};

use crate::error::{ApiError, Error, Result};
use crate::protocol::buf;

/// UpdateFeatures upgrade type: upgrade only (v1+ default).
pub const UPGRADE_TYPE_UPGRADE: i8 = 1;

/// UpdateFeatures upgrade type: safe (lossless) downgrade.
pub const UPGRADE_TYPE_SAFE_DOWNGRADE: i8 = 2;

/// UpdateFeatures upgrade type: unsafe (lossy) downgrade.
pub const UPGRADE_TYPE_UNSAFE_DOWNGRADE: i8 = 3;

/// UpdateFeatures `UpgradeType` (v1+). `1` = upgrade, `2` = safe downgrade,
/// `3` = unsafe downgrade.
///
/// [`std::fmt::Display`] is Java `FeatureUpdate.UpgradeType.toString` (`UPGRADE`,
/// `SAFE_DOWNGRADE`, `UNSAFE_DOWNGRADE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i8)]
pub enum UpgradeType {
    /// Upgrade only (`1`).
    Upgrade = 1,
    /// Safe lossless downgrade (`2`).
    SafeDowngrade = 2,
    /// Unsafe lossy downgrade (`3`).
    UnsafeDowngrade = 3,
}

impl From<UpgradeType> for i8 {
    fn from(ty: UpgradeType) -> Self {
        ty as i8
    }
}

impl UpgradeType {
    /// Java `FeatureUpdate.UpgradeType.code`.
    #[must_use]
    pub const fn code(self) -> i8 {
        self as i8
    }

    /// Java `FeatureUpdate.UpgradeType.fromCode`. Unknown codes (including
    /// Java `UNKNOWN` `0`) return `None`.
    #[must_use]
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            1 => Some(Self::Upgrade),
            2 => Some(Self::SafeDowngrade),
            3 => Some(Self::UnsafeDowngrade),
            _ => None,
        }
    }

    /// Java `FeatureUpdate.UpgradeType.toString`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Upgrade => "UPGRADE",
            Self::SafeDowngrade => "SAFE_DOWNGRADE",
            Self::UnsafeDowngrade => "UNSAFE_DOWNGRADE",
        }
    }
}

impl fmt::Display for UpgradeType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

fn upgrade_type_from_allow_downgrade(allow_downgrade: bool) -> i8 {
    if allow_downgrade {
        UPGRADE_TYPE_SAFE_DOWNGRADE
    } else {
        UPGRADE_TYPE_UPGRADE
    }
}

/// One finalized-feature update in UpdateFeatures (flexible; KIP-584).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeatureUpdateKey {
    /// Topic, resource, group, or feature name.
    pub name: String,
    /// Maximum feature version to set.
    pub max_version_level: i16,
    /// When true, the broker may lower the feature level (v0 `AllowDowngrade`).
    pub allow_downgrade: bool,
    /// Upgrade type (v1+ `UpgradeType`). `1` upgrade, `2` safe downgrade,
    /// `3` unsafe downgrade.
    pub upgrade_type: i8,
}

impl FeatureUpdateKey {
    /// Construct [`Self`]. v1+ `upgrade_type` follows `allow_downgrade`
    /// (Java `FeatureUpdate(short, boolean)`).
    pub fn new(name: impl Into<String>, max_version_level: i16, allow_downgrade: bool) -> Self {
        Self {
            name: name.into(),
            max_version_level,
            allow_downgrade,
            upgrade_type: upgrade_type_from_allow_downgrade(allow_downgrade),
        }
    }
}

/// Per-feature result of UpdateFeatures v0.
///
/// [`Self::error`] is Java `UpdateFeaturesResponse.createWithErrors` one
/// result (filled only when the top-level error is `ApiError.NONE`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdatableFeatureResult {
    /// Topic, resource, group, or feature name.
    pub name: String,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
}

impl UpdatableFeatureResult {
    /// Java `UpdateFeaturesResponse.createWithErrors` one result.
    ///
    /// Sets `Feature` and `ErrorCode`. `ErrorMessage` is the JSON default
    /// (null); official Java also sets the English `Errors.message`
    /// string when the top-level error is not NONE. Java fills Results
    /// only when that top-level error is NONE.
    #[must_use]
    pub fn error(name: impl Into<String>, error_code: i16) -> Self {
        Self {
            name: name.into(),
            error_code,
            error_message: None,
        }
    }

    /// Feature name (Java `UpdatableFeatureResult.feature`).
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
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
}

/// UpdateFeatures response (top-level error after throttle).
///
/// v2 omits per-feature Results.
/// [`Self::create_with_errors`] / [`Self::error`] are Java
/// `UpdateFeaturesResponse.createWithErrors` /
/// `UpdateFeaturesRequest.getErrorResponse`. ThrottleTimeMs is JSON
/// `0+` ([`Self::throttle_time_ms`]; [`Self::new`] /
/// [`Self::create_with_errors`] / [`Self::error`] fill `0`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateFeaturesResponse {
    /// UpdateFeatures `ThrottleTimeMs` (JSON `0+`). First field. JSON
    /// default is `0`.
    pub throttle_time_ms: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
    /// Per-item results.
    pub results: Vec<UpdatableFeatureResult>,
}

impl UpdateFeaturesResponse {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(
        error_code: i16,
        error_message: Option<String>,
        results: Vec<UpdatableFeatureResult>,
    ) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
            error_message,
            results,
        }
    }

    /// Java `UpdateFeaturesResponse.createWithErrors`.
    ///
    /// Results are filled only when `error_code` is 0 (Java
    /// `ApiError.NONE`): each name is copied onto an
    /// [`UpdatableFeatureResult`] with that code. Otherwise Results stay
    /// empty (Java `UpdateFeaturesRequest.getErrorResponse` passes
    /// `Collections.emptySet`). Top-level `ErrorMessage` is the JSON
    /// default (null); official Java also sets the English
    /// `Errors.message` string. Throttle is the JSON default (`0`) from
    /// [`Self::new`]; official Java also sets `throttleTimeMs` from the
    /// argument. [`encode_update_features_response`] writes
    /// `resp.throttle_time_ms`. v2 omits Results on the wire.
    #[must_use]
    pub fn create_with_errors<I>(error_code: i16, updates: I) -> Self
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        Self::new(
            error_code,
            None,
            if error_code == crate::error::NONE {
                updates
                    .into_iter()
                    .map(|name| UpdatableFeatureResult::error(name, error_code))
                    .collect()
            } else {
                Vec::new()
            },
        )
    }

    /// Java `UpdateFeaturesRequest.getErrorResponse`.
    ///
    /// [`Self::create_with_errors`] with an empty feature-name set, so
    /// Results stay empty even when `error_code` is 0.
    #[must_use]
    pub fn error(error_code: i16) -> Self {
        Self::create_with_errors(error_code, std::iter::empty::<String>())
    }

    /// UpdateFeatures `ThrottleTimeMs` (JSON `0+`).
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

    /// Java `UpdateFeaturesResponse.topLevelError`.
    ///
    /// Unknown codes become [`crate::error::UNKNOWN_SERVER_ERROR`] (Java
    /// `Errors.forCode`).
    #[must_use]
    pub fn top_level_error(&self) -> ApiError {
        ApiError::from_code(self.error_code, self.error_message.clone())
    }

    /// Per-feature Results (empty on v2 decode; v2 omits them on the wire).
    #[must_use]
    pub fn results(&self) -> &[UpdatableFeatureResult] {
        &self.results
    }

    /// Java `UpdateFeaturesResponse.errorCounts`.
    ///
    /// Counts the top-level `errorCode` (including `NONE`) plus each
    /// per-feature code (including `NONE`). v2 decode leaves Results
    /// empty.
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

/// Java `UpdateFeaturesRequest` helpers.
pub struct UpdateFeaturesRequest;

impl UpdateFeaturesRequest {
    /// Java `UpdateFeaturesRequest.getFeature`.
    ///
    /// First matching `Feature` name (Java `FeatureUpdates.find`). A
    /// missing name is [`crate::Error::protocol`] (Java NPE on the null
    /// `FeatureUpdateKey`). v0 rewrites `UpgradeType` from
    /// `AllowDowngrade` (`true` is [`UPGRADE_TYPE_SAFE_DOWNGRADE`],
    /// `false` is [`UPGRADE_TYPE_UPGRADE`]) and ignores a stored
    /// `UpgradeType`. v1+ is `UpgradeType.fromCode` on the stored
    /// `UpgradeType` (unknown codes, including Java `UNKNOWN` `0`,
    /// become `0`) and sets `AllowDowngrade` from `UpgradeType != 1`.
    /// Encode still writes FeatureUpdates as-is (`AllowDowngrade` on
    /// v0, `UpgradeType` on v1+).
    pub fn get_feature(
        version: i16,
        updates: &[FeatureUpdateKey],
        name: &str,
    ) -> Result<FeatureUpdateKey> {
        updates
            .iter()
            .find(|update| update.name == name)
            .map(|update| feature_update_item(version, update))
            .ok_or_else(|| Error::protocol(format!("null FeatureUpdateKey for {name}")))
    }

    /// Java `UpdateFeaturesRequest.featureUpdates`.
    ///
    /// Each FeatureUpdates entry is [`Self::get_feature`] of that
    /// entry's name. Duplicate names all become the first match
    /// (Java `find` then `FeatureUpdateItem`). Empty is empty.
    /// Encode still writes FeatureUpdates as-is.
    #[must_use]
    pub fn feature_updates(version: i16, updates: &[FeatureUpdateKey]) -> Vec<FeatureUpdateKey> {
        updates
            .iter()
            .map(|update| {
                updates
                    .iter()
                    .find(|candidate| candidate.name == update.name)
                    .map(|found| feature_update_item(version, found))
                    .unwrap_or_else(|| feature_update_item(version, update))
            })
            .collect()
    }
}

/// Java `UpdateFeaturesRequest.getFeature` rewrite of one found key.
fn feature_update_item(version: i16, update: &FeatureUpdateKey) -> FeatureUpdateKey {
    if version == 0 {
        FeatureUpdateKey {
            name: update.name.clone(),
            max_version_level: update.max_version_level,
            allow_downgrade: update.allow_downgrade,
            upgrade_type: upgrade_type_from_allow_downgrade(update.allow_downgrade),
        }
    } else {
        let upgrade_type = match update.upgrade_type {
            UPGRADE_TYPE_UPGRADE | UPGRADE_TYPE_SAFE_DOWNGRADE | UPGRADE_TYPE_UNSAFE_DOWNGRADE => {
                update.upgrade_type
            }
            _ => 0,
        };
        FeatureUpdateKey {
            name: update.name.clone(),
            max_version_level: update.max_version_level,
            allow_downgrade: upgrade_type != UPGRADE_TYPE_UPGRADE,
            upgrade_type,
        }
    }
}

/// Check that UpdateFeatures `version` is spoken (0–2).
///
/// Flexible from v0. v0 encodes `AllowDowngrade`. v1+ replaces it with
/// `UpgradeType` and adds top-level `ValidateOnly`. v2 omits per-feature
/// Results. Kafka 4.0 `validVersions` is `0-2`. This crate speaks 0–2.
/// v3+ is not spoken.
fn update_features_spoken(version: i16) -> Result<i16> {
    match version {
        0..=2 => Ok(version),
        other => Err(Error::protocol(format!(
            "UpdateFeatures version {other} is not implemented"
        ))),
    }
}

/// Encode an UpdateFeatures request (v0–2; flexible from v0).
///
/// Java `FeatureUpdate` constructor rejects maxVersionLevel 0 with
/// `UpgradeType.UPGRADE` and a negative maxVersionLevel.
pub fn encode_update_features_request(
    buf: &mut BytesMut,
    version: i16,
    timeout_ms: i32,
    updates: &[FeatureUpdateKey],
    validate_only: bool,
) -> crate::error::Result<()> {
    let _ = update_features_spoken(version)?;
    if version == 0 && validate_only {
        return Err(Error::Unsupported(
            "validateOnly is not supported in version 0 of UpdateFeaturesRequest".into(),
        ));
    }
    for update in updates {
        if update.max_version_level == 0 && update.upgrade_type == UPGRADE_TYPE_UPGRADE {
            return Err(Error::protocol(format!(
                "The upgradeType flag should be set to SAFE_DOWNGRADE or UNSAFE_DOWNGRADE when the provided maxVersionLevel:{} is < 1.",
                update.max_version_level
            )));
        }
        if update.max_version_level < 0 {
            return Err(Error::protocol("Cannot specify a negative version level."));
        }
    }
    buf.put_i32(timeout_ms);
    buf::put_array_len(buf, true, Some(updates.len()))?;
    for update in updates {
        buf::put_compact_string(buf, Some(&update.name))?;
        buf.put_i16(update.max_version_level);
        if version == 0 {
            buf.put_u8(u8::from(update.allow_downgrade));
        } else {
            buf.put_i8(update.upgrade_type);
        }
        buf::put_empty_tagged_fields(buf);
    }
    if version >= 1 {
        buf.put_u8(u8::from(validate_only));
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode an UpdateFeatures request.
///
/// Returns `(timeout_ms, updates, validate_only)`. v0 fills `validate_only`
/// = `false` and `upgrade_type` from `AllowDowngrade`. v1+ fills
/// `allow_downgrade` from `UpgradeType != 1`.
pub fn decode_update_features_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(i32, Vec<FeatureUpdateKey>, bool)> {
    let _ = update_features_spoken(version)?;
    let timeout_ms = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, true)?
        .ok_or_else(|| Error::protocol("UpdateFeatures array cannot be null"))?;
    let mut updates = Vec::with_capacity(n);
    for _ in 0..n {
        let name = buf::get_compact_string(buf)?
            .ok_or_else(|| Error::protocol("UpdateFeatures feature name cannot be null"))?;
        let max_version_level = buf::get_i16(buf)?;
        let (allow_downgrade, upgrade_type) = if version == 0 {
            let allow = buf::get_bool(buf)?;
            (allow, upgrade_type_from_allow_downgrade(allow))
        } else {
            let upgrade_type = buf::get_i8(buf)?;
            (upgrade_type != UPGRADE_TYPE_UPGRADE, upgrade_type)
        };
        buf::skip_tagged_fields(buf)?;
        updates.push(FeatureUpdateKey {
            name,
            max_version_level,
            allow_downgrade,
            upgrade_type,
        });
    }
    let validate_only = if version >= 1 {
        buf::get_bool(buf)?
    } else {
        false
    };
    buf::skip_tagged_fields(buf)?;
    Ok((timeout_ms, updates, validate_only))
}

/// Encode an UpdateFeatures response (v0–2; flexible from v0).
///
/// v2 omits Results (Kafka 4.0 JSON `versions: "0-1"`).
pub fn encode_update_features_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &UpdateFeaturesResponse,
) -> crate::error::Result<()> {
    let _ = update_features_spoken(version)?;
    buf.put_i32(resp.throttle_time_ms);
    buf.put_i16(resp.error_code);
    buf::put_compact_string(buf, resp.error_message.as_deref())?;
    if version < 2 {
        buf::put_array_len(buf, true, Some(resp.results.len()))?;
        for r in &resp.results {
            buf::put_compact_string(buf, Some(&r.name))?;
            buf.put_i16(r.error_code);
            buf::put_compact_string(buf, r.error_message.as_deref())?;
            buf::put_empty_tagged_fields(buf);
        }
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode an UpdateFeatures response.
///
/// v2 fills `results` empty (no Results array on the wire).
pub fn decode_update_features_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<UpdateFeaturesResponse> {
    let _ = update_features_spoken(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let error_message = buf::get_compact_string(buf)?;
    let mut results = Vec::new();
    if version < 2 {
        let n = buf::get_array_len(buf, true)?
            .ok_or_else(|| Error::protocol("UpdateFeatures array cannot be null"))?;
        results.reserve(n);
        for _ in 0..n {
            let name = buf::get_compact_string(buf)?
                .ok_or_else(|| Error::protocol("UpdateFeatures feature name cannot be null"))?;
            let feat_err = buf::get_i16(buf)?;
            let feat_msg = buf::get_compact_string(buf)?;
            buf::skip_tagged_fields(buf)?;
            results.push(UpdatableFeatureResult {
                name,
                error_code: feat_err,
                error_message: feat_msg,
            });
        }
    }
    buf::skip_tagged_fields(buf)?;
    Ok(UpdateFeaturesResponse {
        throttle_time_ms,
        error_code,
        error_message,
        results,
    })
}

#[cfg(test)]
mod tests;
