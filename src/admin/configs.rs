//! Describe and change broker, topic, group and client configs.

use super::topics::topic_configs;
use super::Admin;
use crate::error::{self, Error, Result};
use crate::protocol::admin::{
    decode_alter_configs_resource_results, decode_describe_configs_response,
    decode_incremental_alter_configs_resource_results, decode_list_config_resources_response,
    encode_alter_configs_resources_request, encode_describe_configs_request,
    encode_incremental_alter_configs_resources_request, encode_list_config_resources_request,
    AlterConfig, AlterConfigsResource, AlterConfigsResourceResult, AlterableResource, Config,
    ConfigEntry, DescribeConfigsResource, DescribeConfigsResult, ListedConfigResource,
    RESOURCE_BROKER, RESOURCE_BROKER_LOGGER, RESOURCE_CLIENT_METRICS, RESOURCE_GROUP,
    RESOURCE_TOPIC,
};
use crate::protocol::api_keys::{
    ALTER_CONFIGS, DESCRIBE_CONFIGS, INCREMENTAL_ALTER_CONFIGS, LIST_CONFIG_RESOURCES,
};
use bytes::BytesMut;
use std::collections::HashMap;
use std::fmt;
use std::time::{Duration, Instant};

/// Kafka config resource type (`ConfigResource.Type`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i8)]
pub enum ConfigResourceType {
    /// Topic.
    Topic = RESOURCE_TOPIC,
    /// Broker (`broker.id` as the name).
    Broker = RESOURCE_BROKER,
    /// Broker logger (KIP-1142).
    BrokerLogger = RESOURCE_BROKER_LOGGER,
    /// Client metrics (KIP-714 / KIP-1142).
    ClientMetrics = RESOURCE_CLIENT_METRICS,
    /// Consumer group.
    Group = RESOURCE_GROUP,
}

impl From<ConfigResourceType> for i8 {
    fn from(ty: ConfigResourceType) -> Self {
        ty as i8
    }
}

impl ConfigResourceType {
    /// Java `ConfigResource.Type.id`.
    #[must_use]
    pub const fn id(self) -> i8 {
        self as i8
    }

    /// Wire id to [`Self`]. Unknown ids are [`None`].
    #[must_use]
    pub const fn from_id(id: i8) -> Option<Self> {
        match id {
            RESOURCE_TOPIC => Some(Self::Topic),
            RESOURCE_BROKER => Some(Self::Broker),
            RESOURCE_BROKER_LOGGER => Some(Self::BrokerLogger),
            RESOURCE_CLIENT_METRICS => Some(Self::ClientMetrics),
            RESOURCE_GROUP => Some(Self::Group),
            _ => None,
        }
    }
}

impl fmt::Display for ConfigResourceType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            Self::Topic => "TOPIC",
            Self::Broker => "BROKER",
            Self::BrokerLogger => "BROKER_LOGGER",
            Self::ClientMetrics => "CLIENT_METRICS",
            Self::Group => "GROUP",
        })
    }
}

/// Resource for DescribeConfigs / IncrementalAlterConfigs / AlterConfigs.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ConfigResource {
    /// Kafka resource type (`CONFIG_RESOURCE_TOPIC`, [`ConfigResourceType::Topic`], …).
    pub resource_type: i8,
    /// Resource name (topic name, or broker id as a string).
    pub name: String,
    /// Config keys to fetch; `None` means all.
    pub keys: Option<Vec<String>>,
}

impl ConfigResource {
    /// Resource of this type. Fetches every config key unless [`Self::keys`] is set.
    #[must_use]
    pub fn of(ty: ConfigResourceType, name: impl Into<String>) -> Self {
        Self {
            resource_type: i8::from(ty),
            name: name.into(),
            keys: None,
        }
    }

    /// Topic resource. Fetches every config key unless [`Self::keys`] is set.
    #[must_use]
    pub fn topic(name: impl Into<String>) -> Self {
        Self::of(ConfigResourceType::Topic, name)
    }

    /// Broker resource (`broker.id` as the name).
    #[must_use]
    pub fn broker(id: i32) -> Self {
        Self::of(ConfigResourceType::Broker, id.to_string())
    }

    /// Consumer-group resource.
    #[must_use]
    pub fn group(name: impl Into<String>) -> Self {
        Self::of(ConfigResourceType::Group, name)
    }

    /// Restrict DescribeConfigs to these keys.
    #[must_use]
    pub fn keys(mut self, keys: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.keys = Some(keys.into_iter().map(Into::into).collect());
        self
    }

    /// Java `ConfigResource.name`.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Java `ConfigResource.type`.
    #[must_use]
    pub fn resource_type(&self) -> Option<ConfigResourceType> {
        ConfigResourceType::from_id(self.resource_type)
    }

    /// Java `ConfigResource.isDefault` (empty name).
    #[must_use]
    pub fn is_default(&self) -> bool {
        self.name.is_empty()
    }
}

impl fmt::Display for ConfigResource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ConfigResource(type=")?;
        match self.resource_type() {
            Some(ty) => write!(f, "{ty}")?,
            None => f.write_str("UNKNOWN")?,
        }
        write!(f, ", name='{}')", self.name)
    }
}

/// Java `ConfigResource.Type.forId` then `ConfigResource(Type, name)`.
///
/// Unknown type ids become `UNKNOWN` (0).
fn config_resource_from_response(resource_type: i8, name: impl Into<String>) -> ConfigResource {
    ConfigResource {
        resource_type: ConfigResourceType::from_id(resource_type)
            .map(ConfigResourceType::id)
            .unwrap_or(0),
        name: name.into(),
        keys: None,
    }
}

fn alter_config_api_errors(
    results: &[AlterConfigsResourceResult],
) -> HashMap<ConfigResource, crate::error::ApiError> {
    let mut map = HashMap::new();
    for result in results {
        map.extend([(
            config_resource_from_response(result.resource_type, result.name.clone()),
            crate::error::ApiError::from_code(result.error_code, result.error_message.clone()),
        )]);
    }
    map
}

impl crate::protocol::admin::AlterConfigsResponse {
    /// Java `AlterConfigsResponse.errors`.
    ///
    /// Each key is a [`ConfigResource`] (Java `Type.forId`; unknown ids are
    /// `UNKNOWN`). Values are [`crate::error::ApiError`].
    #[must_use]
    pub fn errors(
        results: &[AlterConfigsResourceResult],
    ) -> HashMap<ConfigResource, crate::error::ApiError> {
        alter_config_api_errors(results)
    }
}

impl crate::protocol::admin::AlterConfigsRequest {
    /// Java `AlterConfigsRequest.configs`.
    ///
    /// Each key is a [`ConfigResource`] (Java `Type.forId`; unknown ids are
    /// `UNKNOWN`). Each value is [`Config`] of [`ConfigEntry::new`] for that
    /// resource's name/value pairs.
    #[must_use]
    pub fn configs(resources: &[AlterConfigsResource]) -> HashMap<ConfigResource, Config> {
        let mut map = HashMap::new();
        for resource in resources {
            map.extend([(
                config_resource_from_response(resource.resource_type, resource.name.clone()),
                Config::new(
                    resource
                        .configs
                        .iter()
                        .map(|c| ConfigEntry::new(c.name.clone(), c.value.clone())),
                ),
            )]);
        }
        map
    }
}

impl crate::protocol::admin::IncrementalAlterConfigsResponse {
    /// Java `IncrementalAlterConfigsResponse.fromResponseData`.
    ///
    /// Same map as [`crate::protocol::admin::AlterConfigsResponse::errors`].
    #[must_use]
    pub fn from_response_data(
        results: &[AlterConfigsResourceResult],
    ) -> HashMap<ConfigResource, crate::error::ApiError> {
        alter_config_api_errors(results)
    }
}

impl crate::protocol::admin::DescribeConfigsResponse {
    /// Java `DescribeConfigsResponse.resultMap`.
    ///
    /// Each key is a [`ConfigResource`] (Java `Type.forId`; unknown ids are
    /// `UNKNOWN`).
    #[must_use]
    pub fn result_map(
        results: &[DescribeConfigsResult],
    ) -> HashMap<ConfigResource, DescribeConfigsResult> {
        let mut map = HashMap::new();
        for result in results {
            map.extend([(
                config_resource_from_response(result.resource_type, result.name.clone()),
                result.clone(),
            )]);
        }
        map
    }
}

impl crate::protocol::admin::ListConfigResourcesResponse {
    /// Java `ListConfigResourcesResponse.configResources`.
    ///
    /// Each entry is [`ConfigResource`] via `Type.forId` then `ConfigResource(Type,
    /// name)`. Unknown type ids become `UNKNOWN` (`0`). `keys` stays `None`. This
    /// crate speaks 0–1. This is not [`Self::error`] / [`Self::error_counts`] /
    /// [`ListedConfigResource::to_config_resource`] (keeps the wire id).
    #[must_use]
    pub fn config_resources(&self) -> Vec<ConfigResource> {
        self.config_resources
            .iter()
            .map(|r| config_resource_from_response(r.resource_type, r.resource_name.clone()))
            .collect()
    }
}

impl ListedConfigResource {
    /// Java `ConfigResource.name` (`listConfigResources` item).
    #[must_use]
    pub fn name(&self) -> &str {
        self.resource_name.as_str()
    }

    /// Java `ConfigResource.type`. Unknown wire ids are [`None`].
    #[must_use]
    pub fn resource_type(&self) -> Option<ConfigResourceType> {
        ConfigResourceType::from_id(self.resource_type)
    }

    /// This listing as a [`ConfigResource`] with no key filter (Java
    /// `listConfigResources` returns `ConfigResource`).
    #[must_use]
    pub fn to_config_resource(&self) -> ConfigResource {
        ConfigResource {
            resource_type: self.resource_type,
            name: self.resource_name.clone(),
            keys: None,
        }
    }

    /// Java `ConfigResource.isDefault` (empty name).
    #[must_use]
    pub fn is_default(&self) -> bool {
        self.resource_name.is_empty()
    }
}

impl fmt::Display for ListedConfigResource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.to_config_resource(), f)
    }
}

impl From<ListedConfigResource> for ConfigResource {
    fn from(listed: ListedConfigResource) -> Self {
        Self {
            resource_type: listed.resource_type,
            name: listed.resource_name,
            keys: None,
        }
    }
}

/// One resource plus ops for [`Admin::incremental_alter_configs_for`]
/// (Java `incrementalAlterConfigs(Map)`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigResourceUpdate {
    /// Resource to alter.
    pub resource: ConfigResource,
    /// Incremental ops (`AlterConfig::set` / `delete` / `append` / `subtract`).
    pub configs: Vec<AlterConfig>,
}

impl ConfigResourceUpdate {
    /// `resource` with these ops.
    #[must_use]
    pub fn new(resource: ConfigResource, configs: impl IntoIterator<Item = AlterConfig>) -> Self {
        Self {
            resource,
            configs: configs.into_iter().collect(),
        }
    }
}

/// One resource plus replacement entries for [`Admin::alter_configs_for`]
/// (Java `alterConfigs(Map)`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigReplacement {
    /// Resource to replace configs on.
    pub resource: ConfigResource,
    /// Replacement name/value pairs (value `None` clears the key).
    pub configs: Vec<(String, Option<String>)>,
}

impl ConfigReplacement {
    /// `resource` with these entries.
    #[must_use]
    pub fn new(
        resource: ConfigResource,
        configs: impl IntoIterator<Item = (String, Option<String>)>,
    ) -> Self {
        Self {
            resource,
            configs: configs.into_iter().collect(),
        }
    }

    /// Java `alterConfigs(Map)` value: this resource plus [`Config::entries`].
    #[must_use]
    pub fn from_config(resource: ConfigResource, config: &Config) -> Self {
        Self {
            resource,
            configs: config
                .entries()
                .iter()
                .map(|e| (e.name.clone(), e.value.clone()))
                .collect(),
        }
    }
}

fn describe_configs_resources(resources: &[ConfigResource]) -> Vec<DescribeConfigsResource> {
    resources
        .iter()
        .map(|resource| DescribeConfigsResource {
            resource_type: resource.resource_type,
            name: resource.name.clone(),
            keys: resource.keys.clone(),
        })
        .collect()
}

fn alter_configs_resources(updates: &[ConfigReplacement]) -> Vec<AlterConfigsResource> {
    updates
        .iter()
        .map(|update| AlterConfigsResource {
            resource_type: update.resource.resource_type,
            name: update.resource.name.clone(),
            configs: topic_configs(&update.configs),
        })
        .collect()
}

fn alterable_resources(updates: &[ConfigResourceUpdate]) -> Vec<AlterableResource> {
    updates
        .iter()
        .map(|update| AlterableResource {
            resource_type: update.resource.resource_type,
            name: update.resource.name.clone(),
            configs: update.configs.clone(),
        })
        .collect()
}

impl Admin {
    /// Describe broker or topic configs (`DescribeConfigs`).
    ///
    /// Documentation is omitted (`false`); see
    /// [`Self::describe_configs_with_documentation`].
    pub async fn describe_configs(
        &mut self,
        resources: &[ConfigResource],
        include_synonyms: bool,
    ) -> Result<Vec<DescribeConfigsResult>> {
        self.describe_configs_with_documentation(resources, include_synonyms, false)
            .await
    }

    /// [`Self::describe_configs`] with its own deadline.
    pub async fn describe_configs_timeout(
        &mut self,
        resources: &[ConfigResource],
        include_synonyms: bool,
        timeout: Duration,
    ) -> Result<Vec<DescribeConfigsResult>> {
        self.describe_configs_with_documentation_timeout(
            resources,
            include_synonyms,
            false,
            timeout,
        )
        .await
    }

    /// DescribeConfigs with documentation (Java `describeConfigs` plus
    /// `DescribeConfigsOptions.includeDocumentation`).
    ///
    /// v3+ sends IncludeDocumentation. v0–v2 omit the field even when
    /// `include_documentation` is set.
    pub async fn describe_configs_with_documentation(
        &mut self,
        resources: &[ConfigResource],
        include_synonyms: bool,
        include_documentation: bool,
    ) -> Result<Vec<DescribeConfigsResult>> {
        let timeout = self.cfg.request_timeout;
        self.describe_configs_with_documentation_timeout(
            resources,
            include_synonyms,
            include_documentation,
            timeout,
        )
        .await
    }

    /// [`Self::describe_configs_with_documentation`] with its own deadline.
    pub async fn describe_configs_with_documentation_timeout(
        &mut self,
        resources: &[ConfigResource],
        include_synonyms: bool,
        include_documentation: bool,
        timeout: Duration,
    ) -> Result<Vec<DescribeConfigsResult>> {
        let req = describe_configs_resources(resources);
        let version = self.describe_version.ok_or_else(|| {
            Error::Unsupported("broker does not support DescribeConfigs v0-4".into())
        })?;
        let mut payload = BytesMut::new();
        encode_describe_configs_request(
            &mut payload,
            version,
            &req,
            include_synonyms,
            include_documentation,
        )?;
        let body = self
            .roundtrip_bootstrap(
                DESCRIBE_CONFIGS,
                version,
                |buf| {
                    buf.extend_from_slice(&payload);
                    Ok(())
                },
                timeout,
            )
            .await?;
        let (results, ..) = decode_describe_configs_response(&mut body.clone(), version)?;
        Ok(results)
    }

    /// Alter configs incrementally (`IncrementalAlterConfigs`).
    ///
    /// Sent to the controller. Returns the first resource's error code. For several
    /// resources in one RPC (Java `incrementalAlterConfigs(Map)`), use
    /// [`Self::incremental_alter_configs_for`].
    pub async fn incremental_alter_configs(
        &mut self,
        resource: &ConfigResource,
        configs: &[AlterConfig],
        validate_only: bool,
    ) -> Result<i16> {
        let results = self
            .incremental_alter_configs_for(
                &[ConfigResourceUpdate::new(
                    resource.clone(),
                    configs.iter().cloned(),
                )],
                validate_only,
            )
            .await?;
        Ok(results.first().map(|r| r.error_code).unwrap_or(0))
    }

    /// [`Self::incremental_alter_configs`] with its own deadline.
    pub async fn incremental_alter_configs_timeout(
        &mut self,
        resource: &ConfigResource,
        configs: &[AlterConfig],
        timeout: Duration,
        validate_only: bool,
    ) -> Result<i16> {
        let results = self
            .incremental_alter_configs_for_timeout(
                &[ConfigResourceUpdate::new(
                    resource.clone(),
                    configs.iter().cloned(),
                )],
                timeout,
                validate_only,
            )
            .await?;
        Ok(results.first().map(|r| r.error_code).unwrap_or(0))
    }

    /// [`Self::incremental_alter_configs`] for several resources (Java
    /// `incrementalAlterConfigs(Map)`; IncrementalAlterConfigs Resources of N).
    ///
    /// Empty `updates` is a no-op.
    pub async fn incremental_alter_configs_for(
        &mut self,
        updates: &[ConfigResourceUpdate],
        validate_only: bool,
    ) -> Result<Vec<AlterConfigsResourceResult>> {
        let timeout = self.cfg.request_timeout;
        self.incremental_alter_configs_for_timeout(updates, timeout, validate_only)
            .await
    }

    /// [`Self::incremental_alter_configs_for`] with its own deadline.
    ///
    /// Empty `updates` is a no-op.
    pub async fn incremental_alter_configs_for_timeout(
        &mut self,
        updates: &[ConfigResourceUpdate],
        timeout: Duration,
        validate_only: bool,
    ) -> Result<Vec<AlterConfigsResourceResult>> {
        if updates.is_empty() {
            return Ok(Vec::new());
        }
        let version = self.alter_version.ok_or_else(|| {
            Error::Unsupported("broker does not support IncrementalAlterConfigs v0-1".into())
        })?;
        let resources = alterable_resources(updates);
        let deadline = Instant::now() + timeout;
        self.call_controller(
            (INCREMENTAL_ALTER_CONFIGS, version),
            deadline,
            |buf| {
                encode_incremental_alter_configs_resources_request(
                    buf,
                    version,
                    &resources,
                    validate_only,
                )
            },
            |body| Ok(decode_incremental_alter_configs_resource_results(body, version)?.0),
            |results| {
                results
                    .iter()
                    .any(|r| r.error_code == error::NOT_CONTROLLER)
            },
        )
        .await
    }

    /// Replace configs (`AlterConfigs`, legacy api 33).
    ///
    /// Prefer [`Self::incremental_alter_configs`] on modern brokers. Returns the
    /// first resource's error code. For several resources in one RPC (Java
    /// `alterConfigs(Map)`), use [`Self::alter_configs_for`].
    pub async fn alter_configs(
        &mut self,
        resource: &ConfigResource,
        configs: &[(String, Option<String>)],
        validate_only: bool,
    ) -> Result<i16> {
        let results = self
            .alter_configs_for(
                &[ConfigReplacement::new(
                    resource.clone(),
                    configs.iter().cloned(),
                )],
                validate_only,
            )
            .await?;
        Ok(results.first().map(|r| r.error_code).unwrap_or(0))
    }

    /// [`Self::alter_configs`] with its own deadline.
    pub async fn alter_configs_timeout(
        &mut self,
        resource: &ConfigResource,
        configs: &[(String, Option<String>)],
        timeout: Duration,
        validate_only: bool,
    ) -> Result<i16> {
        let results = self
            .alter_configs_for_timeout(
                &[ConfigReplacement::new(
                    resource.clone(),
                    configs.iter().cloned(),
                )],
                timeout,
                validate_only,
            )
            .await?;
        Ok(results.first().map(|r| r.error_code).unwrap_or(0))
    }

    /// [`Self::alter_configs`] with a Java `Config` (`alterConfigs(Map)` one
    /// resource).
    pub async fn alter_configs_with(
        &mut self,
        resource: &ConfigResource,
        config: &Config,
        validate_only: bool,
    ) -> Result<i16> {
        let results = self
            .alter_configs_for(
                &[ConfigReplacement::from_config(resource.clone(), config)],
                validate_only,
            )
            .await?;
        Ok(results.first().map(|r| r.error_code).unwrap_or(0))
    }

    /// [`Self::alter_configs_with`] with its own deadline.
    pub async fn alter_configs_with_timeout(
        &mut self,
        resource: &ConfigResource,
        config: &Config,
        timeout: Duration,
        validate_only: bool,
    ) -> Result<i16> {
        let results = self
            .alter_configs_for_timeout(
                &[ConfigReplacement::from_config(resource.clone(), config)],
                timeout,
                validate_only,
            )
            .await?;
        Ok(results.first().map(|r| r.error_code).unwrap_or(0))
    }

    /// [`Self::alter_configs`] for several resources (Java `alterConfigs(Map)`;
    /// AlterConfigs Resources of N).
    ///
    /// Empty `updates` is a no-op.
    pub async fn alter_configs_for(
        &mut self,
        updates: &[ConfigReplacement],
        validate_only: bool,
    ) -> Result<Vec<AlterConfigsResourceResult>> {
        let timeout = self.cfg.request_timeout;
        self.alter_configs_for_timeout(updates, timeout, validate_only)
            .await
    }

    /// [`Self::alter_configs_for`] with its own deadline.
    ///
    /// Empty `updates` is a no-op.
    pub async fn alter_configs_for_timeout(
        &mut self,
        updates: &[ConfigReplacement],
        timeout: Duration,
        validate_only: bool,
    ) -> Result<Vec<AlterConfigsResourceResult>> {
        if updates.is_empty() {
            return Ok(Vec::new());
        }
        let resources = alter_configs_resources(updates);
        let version = self.legacy_alter_version.ok_or_else(|| {
            Error::Unsupported("broker does not support AlterConfigs v0-2".into())
        })?;
        let mut encoded = BytesMut::new();
        encode_alter_configs_resources_request(&mut encoded, version, &resources, validate_only)?;
        let body = self
            .roundtrip_bootstrap(
                ALTER_CONFIGS,
                version,
                |buf| {
                    buf.extend_from_slice(&encoded);
                    Ok(())
                },
                timeout,
            )
            .await?;
        let (results, ..) = decode_alter_configs_resource_results(&mut body.clone(), version)?;
        Ok(results)
    }

    /// List configuration resources (ListConfigResources api 74, KIP-1142; formerly
    /// ListClientMetricsResources).
    ///
    /// Java `listClientMetricsResources` is [`Self::list_client_metrics_resources`]
    /// (CLIENT_METRICS only).
    ///
    /// Any broker can answer. Kafka 4.0 api 74 is ListClientMetricsResources v0
    /// only (empty request; response names, ResourceType decode-fills
    /// `CLIENT_METRICS`).
    ///
    /// `resource_types` is [`ConfigResourceType`] or a protocol `i8`
    /// (`CONFIG_RESOURCE_TOPIC`, …). Empty is Java `listConfigResources()`
    /// ([`Self::list_config_resources_all`]).
    pub async fn list_config_resources(
        &mut self,
        resource_types: impl IntoIterator<Item = impl Into<i8>>,
    ) -> Result<Vec<ListedConfigResource>> {
        let timeout = self.cfg.request_timeout;
        self.list_config_resources_timeout(resource_types, timeout)
            .await
    }

    /// [`Self::list_config_resources`] with its own deadline.
    pub async fn list_config_resources_timeout(
        &mut self,
        resource_types: impl IntoIterator<Item = impl Into<i8>>,
        timeout: Duration,
    ) -> Result<Vec<ListedConfigResource>> {
        let types: Vec<i8> = resource_types.into_iter().map(Into::into).collect();
        let version = self.list_config_resources_version.ok_or_else(|| {
            Error::Unsupported("broker does not support ListConfigResources v0-1".into())
        })?;
        let body = self
            .roundtrip_bootstrap(
                LIST_CONFIG_RESOURCES,
                version,
                |buf| encode_list_config_resources_request(buf, version, &types),
                timeout,
            )
            .await?;
        let resp = decode_list_config_resources_response(&mut body.clone(), version)?;
        if resp.error_code != 0 {
            return Err(Error::broker(resp.error_code, "ListConfigResources"));
        }
        Ok(resp.config_resources)
    }

    /// List every configuration resource (Java `listConfigResources()`).
    ///
    /// Same wire as [`Self::list_config_resources`] with an empty
    /// ResourceTypes array (Java `Set.of()`). Kafka 4.1 Admin; Kafka 4.0
    /// has [`Self::list_client_metrics_resources`] only.
    pub async fn list_config_resources_all(&mut self) -> Result<Vec<ListedConfigResource>> {
        self.list_config_resources(std::iter::empty::<i8>()).await
    }

    /// [`Self::list_config_resources_all`] with its own deadline.
    pub async fn list_config_resources_all_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Vec<ListedConfigResource>> {
        self.list_config_resources_timeout(std::iter::empty::<i8>(), timeout)
            .await
    }

    /// List client-metrics resources (Java `Admin.listClientMetricsResources`).
    ///
    /// Same wire as [`Self::list_config_resources`] with
    /// [`ConfigResourceType::ClientMetrics`]. Java 4.0 implements the deprecated
    /// `listClientMetricsResources` as ListConfigResources for that type.
    pub async fn list_client_metrics_resources(&mut self) -> Result<Vec<ListedConfigResource>> {
        self.list_config_resources([ConfigResourceType::ClientMetrics])
            .await
    }

    /// [`Self::list_client_metrics_resources`] with its own deadline.
    pub async fn list_client_metrics_resources_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Vec<ListedConfigResource>> {
        self.list_config_resources_timeout([ConfigResourceType::ClientMetrics], timeout)
            .await
    }
}

#[cfg(test)]
mod tests;
