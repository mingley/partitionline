//! Cluster feature levels.

use super::Admin;
use crate::error::{self, Error, Result};
use crate::protocol::admin::{
    decode_update_features_response, encode_update_features_request, FeatureUpdateKey,
    UPGRADE_TYPE_SAFE_DOWNGRADE, UPGRADE_TYPE_UNSAFE_DOWNGRADE, UPGRADE_TYPE_UPGRADE,
};
use crate::protocol::api::{decode_api_versions_response, encode_api_versions_request};
use crate::protocol::api_keys::{pick_version, API_VERSIONS, UPDATE_FEATURES};
use std::fmt;
use std::time::{Duration, Instant};

/// Java `FeatureMetadata.mapToString`: `{(name -> range), ...}`.
fn write_java_feature_map<T, N>(f: &mut fmt::Formatter<'_>, items: &[T], name: N) -> fmt::Result
where
    T: fmt::Display,
    N: Fn(&T) -> &str,
{
    f.write_str("{")?;
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            f.write_str(", ")?;
        }
        f.write_str("(")?;
        f.write_str(name(item))?;
        f.write_str(" -> ")?;
        write!(f, "{item}")?;
        f.write_str(")")?;
    }
    f.write_str("}")
}

/// One finalized-feature update for `Admin::update_features`.
///
/// [`std::fmt::Display`] is Java `FeatureUpdate.toString` (no feature name; that is
/// the `updateFeatures` map key). Unknown upgrade-type codes print
/// `UNKNOWN`. Java `FeatureUpdate` constructor rejects maxVersionLevel 0
/// with [`UPGRADE_TYPE_UPGRADE`] and a negative maxVersionLevel; this crate
/// checks those rules when encoding UpdateFeatures.
/// [`Self::is_delete_request`] is Java
/// `UpdateFeaturesRequest.FeatureUpdateItem.isDeleteRequest`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeatureUpdate {
    /// Feature name (for example `metadata.version`).
    pub name: String,
    /// Target finalized version.
    pub max_version_level: i16,
    /// When true, allow a downgrade (v0 `AllowDowngrade`; Java maps this
    /// to safe downgrade).
    pub allow_downgrade: bool,
    /// Upgrade type (v1+). [`UPGRADE_TYPE_UPGRADE`] / safe / unsafe.
    pub upgrade_type: i8,
}

impl FeatureUpdate {
    /// Feature `name` at `max_version_level` (upgrade only).
    #[must_use]
    pub fn new(name: impl Into<String>, max_version_level: i16) -> Self {
        Self {
            name: name.into(),
            max_version_level,
            allow_downgrade: false,
            upgrade_type: UPGRADE_TYPE_UPGRADE,
        }
    }

    /// Allow a downgrade of this feature (Java `FeatureUpdate(short, true)` → safe
    /// downgrade).
    #[must_use]
    pub fn allow_downgrade(mut self, allow: bool) -> Self {
        self.allow_downgrade = allow;
        self.upgrade_type = if allow {
            UPGRADE_TYPE_SAFE_DOWNGRADE
        } else {
            UPGRADE_TYPE_UPGRADE
        };
        self
    }

    /// Set v1+ [`UpgradeType`](crate::admin::UpgradeType) (`1` upgrade, `2` safe, `3` unsafe).
    /// v0 sends `AllowDowngrade` when the type is not upgrade-only.
    #[must_use]
    pub fn upgrade_type(mut self, upgrade_type: impl Into<i8>) -> Self {
        let upgrade_type = upgrade_type.into();
        self.upgrade_type = upgrade_type;
        self.allow_downgrade = upgrade_type != UPGRADE_TYPE_UPGRADE;
        self
    }

    /// Feature name (Java map key for `updateFeatures`).
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Java `FeatureUpdate.maxVersionLevel`.
    #[must_use]
    pub fn max_version_level(&self) -> i16 {
        self.max_version_level
    }

    /// Java `UpdateFeaturesRequest.FeatureUpdateItem.isDeleteRequest`.
    ///
    /// True when `maxVersionLevel` is below 1 and the upgrade type is not
    /// [`UPGRADE_TYPE_UPGRADE`]. Encode still rejects level 0 with
    /// `UpgradeType.UPGRADE` and a negative level.
    #[must_use]
    pub fn is_delete_request(&self) -> bool {
        self.max_version_level < 1 && self.upgrade_type != UPGRADE_TYPE_UPGRADE
    }
}

impl fmt::Display for FeatureUpdate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FeatureUpdate{maxVersionLevel:")?;
        write!(f, "{}", self.max_version_level)?;
        f.write_str(", upgradeType:")?;
        f.write_str(match self.upgrade_type {
            UPGRADE_TYPE_UPGRADE => "UPGRADE",
            UPGRADE_TYPE_SAFE_DOWNGRADE => "SAFE_DOWNGRADE",
            UPGRADE_TYPE_UNSAFE_DOWNGRADE => "UNSAFE_DOWNGRADE",
            _ => "UNKNOWN",
        })?;
        f.write_str("}")
    }
}

/// Per-feature result of UpdateFeatures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeatureUpdateResult {
    /// Feature name.
    pub name: String,
    /// Per-feature error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
}

impl FeatureUpdateResult {
    /// Feature name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Per-feature error code (`0` is success).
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

/// Supported version range from [`Admin::describe_features`] (Java `SupportedVersionRange`).
///
/// [`std::fmt::Display`] is Java `SupportedVersionRange.toString` (no feature name;
/// that is the `supportedFeatures` map key). Java constructor requires a
/// non-negative min through max; [`Self::new`] checks that.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupportedVersionRange {
    /// Feature name (for example `metadata.version`).
    pub name: String,
    /// Lowest version the broker supports.
    pub min_version: i16,
    /// Highest version the broker supports.
    pub max_version: i16,
}

impl SupportedVersionRange {
    /// Feature `name` supported from `min_version` through `max_version`.
    ///
    /// Java `SupportedVersionRange(short, short)` rejects a negative min
    /// or max, or max below min.
    pub fn new(name: impl Into<String>, min_version: i16, max_version: i16) -> Result<Self> {
        if min_version < 0 || max_version < 0 || max_version < min_version {
            return Err(Error::protocol(format!(
                "Expected 0 <= minVersion <= maxVersion but received minVersion:{min_version}, maxVersion:{max_version}."
            )));
        }
        Ok(Self {
            name: name.into(),
            min_version,
            max_version,
        })
    }

    /// Feature name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Java `SupportedVersionRange.min`.
    #[must_use]
    pub fn min_version(&self) -> i16 {
        self.min_version
    }

    /// Java `SupportedVersionRange.max`.
    #[must_use]
    pub fn max_version(&self) -> i16 {
        self.max_version
    }
}

impl fmt::Display for SupportedVersionRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SupportedVersionRange[min_version:")?;
        write!(f, "{}", self.min_version())?;
        f.write_str(", max_version:")?;
        write!(f, "{}", self.max_version())?;
        f.write_str("]")
    }
}

/// Finalized version range from [`Admin::describe_features`] (Java `FinalizedVersionRange`).
///
/// [`std::fmt::Display`] is Java `FinalizedVersionRange.toString` (no feature name;
/// that is the `finalizedFeatures` map key). Java constructor requires
/// non-negative min/max and max at least min; [`Self::new`] checks that.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinalizedVersionRange {
    /// Feature name (for example `metadata.version`).
    pub name: String,
    /// Lowest finalized version.
    pub min_version_level: i16,
    /// Highest finalized version.
    pub max_version_level: i16,
}

impl FinalizedVersionRange {
    /// Feature `name` finalized from `min_version_level` through `max_version_level`.
    ///
    /// Java `FinalizedVersionRange(short, short)` rejects a negative min
    /// or max, or max below min.
    pub fn new(
        name: impl Into<String>,
        min_version_level: i16,
        max_version_level: i16,
    ) -> Result<Self> {
        if min_version_level < 0 || max_version_level < 0 || max_version_level < min_version_level {
            return Err(Error::protocol(format!(
                "Expected minVersionLevel >= 0, maxVersionLevel >= 0 and maxVersionLevel >= minVersionLevel, but received minVersionLevel: {min_version_level}, maxVersionLevel: {max_version_level}"
            )));
        }
        Ok(Self {
            name: name.into(),
            min_version_level,
            max_version_level,
        })
    }

    /// Feature name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Java `FinalizedVersionRange.minVersionLevel`.
    #[must_use]
    pub fn min_version_level(&self) -> i16 {
        self.min_version_level
    }

    /// Java `FinalizedVersionRange.maxVersionLevel`.
    #[must_use]
    pub fn max_version_level(&self) -> i16 {
        self.max_version_level
    }
}

impl fmt::Display for FinalizedVersionRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FinalizedVersionRange[min_version_level:")?;
        write!(f, "{}", self.min_version_level())?;
        f.write_str(", max_version_level:")?;
        write!(f, "{}", self.max_version_level())?;
        f.write_str("]")
    }
}

/// Cluster feature metadata from [`Admin::describe_features`] (Java `FeatureMetadata`).
///
/// There is no DescribeFeatures api key. Java and this client re-issue
/// ApiVersions v3–v4 and read KIP-482 tagged fields.
///
/// [`std::fmt::Display`] is Java `FeatureMetadata.toString` (crate vec order;
/// empty epoch prints a space; omits `zk_migration_ready`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeatureMetadata {
    /// Features the broker supports (`supportedFeatures`).
    pub supported_features: Vec<SupportedVersionRange>,
    /// Finalized features (`finalizedFeatures`).
    pub finalized_features: Vec<FinalizedVersionRange>,
    /// Monotonic finalized-features epoch. `None` when the broker sends `-1`.
    pub finalized_features_epoch: Option<i64>,
    /// ApiVersions tagged field 3 (`zkMigrationReady`, KIP-866).
    pub zk_migration_ready: bool,
}

impl FeatureMetadata {
    /// Java `FeatureMetadata.supportedFeatures`.
    #[must_use]
    pub fn supported_features(&self) -> &[SupportedVersionRange] {
        &self.supported_features
    }

    /// Java `FeatureMetadata.finalizedFeatures`.
    #[must_use]
    pub fn finalized_features(&self) -> &[FinalizedVersionRange] {
        &self.finalized_features
    }

    /// Java `FeatureMetadata.finalizedFeaturesEpoch`.
    #[must_use]
    pub fn finalized_features_epoch(&self) -> Option<i64> {
        self.finalized_features_epoch
    }

    /// ApiVersions tagged field 3 (`zkMigrationReady`).
    #[must_use]
    pub fn zk_migration_ready(&self) -> bool {
        self.zk_migration_ready
    }
}

impl fmt::Display for FeatureMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FeatureMetadata{finalizedFeatures:")?;
        write_java_feature_map(f, self.finalized_features(), FinalizedVersionRange::name)?;
        f.write_str(", finalizedFeaturesEpoch:")?;
        match self.finalized_features_epoch() {
            Some(epoch) => write!(f, "{epoch}")?,
            None => f.write_str(" ")?,
        }
        f.write_str(", supportedFeatures:")?;
        write_java_feature_map(f, self.supported_features(), SupportedVersionRange::name)?;
        f.write_str("}")
    }
}

fn feature_update_keys(updates: &[FeatureUpdate]) -> Vec<FeatureUpdateKey> {
    updates
        .iter()
        .map(|update| FeatureUpdateKey {
            name: update.name.clone(),
            max_version_level: update.max_version_level,
            allow_downgrade: update.allow_downgrade,
            upgrade_type: update.upgrade_type,
        })
        .collect()
}

impl Admin {
    /// Update finalized feature versions using UpdateFeatures v0–v2.
    ///
    /// Requests go to the metadata controller. A top-level `NOT_CONTROLLER`
    /// refreshes metadata and retries; per-feature errors remain in the returned
    /// results. Successful responses without result rows produce one success
    /// result for each requested feature.
    ///
    /// `timeout_ms` sets the broker timeout, capped by the remaining operation
    /// budget. [`AdminConfig::request_timeout`](crate::admin::AdminConfig::request_timeout) bounds discovery, connections,
    /// requests, and retries together. [`Self::update_features_timeout`] sets
    /// both budgets for one call. [`Self::update_features_with`] adds validation.
    ///
    /// An empty update list or a blank feature name returns [`Error::Protocol`].
    /// A broker without UpdateFeatures returns [`Error::Unsupported`].
    pub async fn update_features(
        &mut self,
        updates: &[FeatureUpdate],
        timeout_ms: i32,
    ) -> Result<Vec<FeatureUpdateResult>> {
        let timeout = self.cfg.request_timeout;
        self.update_features_inner(updates, timeout_ms, false, timeout)
            .await
    }

    /// [`Self::update_features`] with its own timeout.
    ///
    /// `timeout` bounds the whole operation, including controller discovery and
    /// retries. Each request sends the smaller of the requested TimeoutMs and
    /// remaining budget.
    pub async fn update_features_timeout(
        &mut self,
        updates: &[FeatureUpdate],
        timeout: Duration,
    ) -> Result<Vec<FeatureUpdateResult>> {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.update_features_inner(updates, timeout_ms, false, timeout)
            .await
    }

    /// UpdateFeatures with validate-only (Java `updateFeatures` plus
    /// `UpdateFeaturesOptions.validateOnly`).
    ///
    /// v0 rejects validation-only requests before encoding. `timeout_ms` is
    /// UpdateFeatures TimeoutMs.
    pub async fn update_features_with(
        &mut self,
        updates: &[FeatureUpdate],
        timeout_ms: i32,
        validate_only: bool,
    ) -> Result<Vec<FeatureUpdateResult>> {
        let timeout = self.cfg.request_timeout;
        self.update_features_inner(updates, timeout_ms, validate_only, timeout)
            .await
    }

    /// [`Self::update_features_with`] with its own timeout.
    ///
    /// `timeout` bounds the whole operation, including controller discovery and
    /// retries. Each request sends the smaller of the requested TimeoutMs and
    /// remaining budget.
    pub async fn update_features_with_timeout(
        &mut self,
        updates: &[FeatureUpdate],
        timeout: Duration,
        validate_only: bool,
    ) -> Result<Vec<FeatureUpdateResult>> {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.update_features_inner(updates, timeout_ms, validate_only, timeout)
            .await
    }

    /// Java `KafkaAdminClient.updateFeatures` argument checks.
    fn reject_java_feature_updates(updates: &[FeatureUpdate]) -> Result<()> {
        if updates.is_empty() {
            return Err(Error::protocol("Feature updates can not be null or empty."));
        }
        for u in updates {
            if u.name
                .trim_matches(|character| character <= '\u{0020}')
                .is_empty()
            {
                return Err(Error::protocol("Provided feature can not be empty."));
            }
        }
        Ok(())
    }

    async fn update_features_inner(
        &mut self,
        updates: &[FeatureUpdate],
        timeout_ms: i32,
        validate_only: bool,
        timeout: Duration,
    ) -> Result<Vec<FeatureUpdateResult>> {
        Self::reject_java_feature_updates(updates)?;
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::protocol("UpdateFeatures deadline overflow"))?;
        let keys = feature_update_keys(updates);
        let version = self.update_features_version.ok_or_else(|| {
            Error::Unsupported("broker does not support UpdateFeatures v0-2".into())
        })?;
        let resp = self
            .call_controller(
                (UPDATE_FEATURES, version),
                deadline,
                |buf| {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(Error::Timeout);
                    }
                    let timeout_ms =
                        timeout_ms.min(crate::consumer::duration_millis_i32(remaining).max(1));
                    encode_update_features_request(buf, version, timeout_ms, &keys, validate_only)
                },
                |body| decode_update_features_response(body, version),
                |resp| resp.error_code == error::NOT_CONTROLLER,
            )
            .await?;
        if resp.error_code != 0 {
            return Err(Error::broker(resp.error_code, "UpdateFeatures"));
        }
        if version >= 2 || resp.results.is_empty() {
            return Ok(updates
                .iter()
                .map(|update| FeatureUpdateResult {
                    name: update.name.clone(),
                    error_code: 0,
                    error_message: None,
                })
                .collect());
        }
        Ok(resp
            .results
            .into_iter()
            .map(|r| FeatureUpdateResult {
                name: r.name,
                error_code: r.error_code,
                error_message: r.error_message,
            })
            .collect())
    }

    /// Supported and finalized features (Java `describeFeatures`).
    ///
    /// There is no DescribeFeatures api key. This re-issues ApiVersions v3–v4 on
    /// the bootstrap connection and reads KIP-482 tagged fields
    /// (`supportedFeatures`, `finalizedFeaturesEpoch`, `finalizedFeatures`,
    /// `zkMigrationReady`). v4 includes SupportedFeatures with MinVersion 0
    /// (KAFKA-17011). Java `SupportedVersionRange` / `FinalizedVersionRange`
    /// constructors reject a negative min or max, or max below min.
    pub async fn describe_features(&mut self) -> Result<FeatureMetadata> {
        let timeout = self.cfg.request_timeout;
        self.describe_features_timeout(timeout).await
    }

    /// [`Self::describe_features`] with its own deadline.
    ///
    /// There is no DescribeFeatures api key; this re-issues ApiVersions v3–v4.
    pub async fn describe_features_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<FeatureMetadata> {
        let version = self
            .versions
            .get(&API_VERSIONS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 3, 4))
            .unwrap_or(3);
        let body = self
            .roundtrip_bootstrap(
                API_VERSIONS,
                version,
                |buf| encode_api_versions_request(buf, version, "partitionline", "0.1.0"),
                timeout,
            )
            .await?;
        let resp = decode_api_versions_response(&mut body.clone(), version)?;
        if resp.error_code != 0 {
            return Err(Error::broker(resp.error_code, "ApiVersions"));
        }
        Ok(FeatureMetadata {
            supported_features: resp
                .supported_features
                .into_iter()
                .map(|f| SupportedVersionRange::new(f.name, f.min_version, f.max_version))
                .collect::<Result<Vec<_>>>()?,
            finalized_features: resp
                .finalized_features
                .into_iter()
                .map(|f| {
                    FinalizedVersionRange::new(f.name, f.min_version_level, f.max_version_level)
                })
                .collect::<Result<Vec<_>>>()?,
            finalized_features_epoch: resp.finalized_features_epoch,
            zk_migration_ready: resp.zk_migration_ready,
        })
    }
}

#[cfg(test)]
mod tests;
