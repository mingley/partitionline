//! Cluster codecs: DescribeCluster and UnregisterBroker.

use std::collections::HashMap;
use std::fmt;

use bytes::{Buf, BufMut, BytesMut};

use super::consumer_groups::AUTHORIZED_OPERATIONS_OMITTED;
use crate::error::{Error, Result};
use crate::protocol::buf;

/// DescribeCluster endpoint type: brokers (KIP-919).
pub const ENDPOINT_TYPE_BROKERS: i8 = 1;

/// DescribeCluster endpoint type: controllers (KIP-919).
pub const ENDPOINT_TYPE_CONTROLLERS: i8 = 2;

/// DescribeCluster `EndpointType` (KIP-919). `1` = brokers, `2` = controllers.
///
/// [`std::fmt::Display`] is Java `EndpointType.toString` (`BROKER`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i8)]
pub enum EndpointType {
    /// Broker listener (`1`).
    Brokers = 1,
    /// Controller listener (`2`).
    Controllers = 2,
}

impl From<EndpointType> for i8 {
    fn from(ty: EndpointType) -> Self {
        ty as i8
    }
}

impl EndpointType {
    /// Java `EndpointType.id`.
    #[must_use]
    pub const fn id(self) -> i8 {
        self as i8
    }

    /// Java `EndpointType.fromId`. Unknown ids (including Java `UNKNOWN`
    /// `0`) return `None`.
    #[must_use]
    pub const fn from_id(id: i8) -> Option<Self> {
        match id {
            ENDPOINT_TYPE_BROKERS => Some(Self::Brokers),
            ENDPOINT_TYPE_CONTROLLERS => Some(Self::Controllers),
            _ => None,
        }
    }

    /// Java `EndpointType.toString` (`BROKER` / `CONTROLLER`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Brokers => "BROKER",
            Self::Controllers => "CONTROLLER",
        }
    }
}

impl fmt::Display for EndpointType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One broker in a DescribeCluster response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeClusterBroker {
    /// Broker id.
    pub node_id: i32,
    /// Hostname or IP.
    pub host: String,
    /// Port.
    pub port: i32,
    /// Rack id, or `None`.
    pub rack: Option<String>,
    /// Whether the broker is fenced (v2 / KIP-1073). `false` on v0–v1.
    pub is_fenced: bool,
}

impl DescribeClusterBroker {
    /// Construct [`Self`].
    pub fn new(
        node_id: i32,
        host: impl Into<String>,
        port: i32,
        rack: Option<String>,
        is_fenced: bool,
    ) -> Self {
        Self {
            node_id,
            host: host.into(),
            port,
            rack,
            is_fenced,
        }
    }

    /// Java `Node.id`.
    #[must_use]
    pub fn id(&self) -> i32 {
        self.node_id
    }

    /// Java `Node.host`.
    #[must_use]
    pub fn host(&self) -> &str {
        self.host.as_str()
    }

    /// Java `Node.port`.
    #[must_use]
    pub fn port(&self) -> i32 {
        self.port
    }

    /// Java `Node.rack`.
    #[must_use]
    pub fn rack(&self) -> Option<&str> {
        self.rack.as_deref()
    }

    /// Java `Node.hasRack`.
    #[must_use]
    pub fn has_rack(&self) -> bool {
        self.rack.is_some()
    }

    /// Whether the broker is fenced (DescribeCluster v2). Java `Node.isFenced`.
    #[must_use]
    pub fn is_fenced(&self) -> bool {
        self.is_fenced
    }

    /// Java `Node.idString` (`Integer.toString(id)`).
    #[must_use]
    pub fn id_string(&self) -> String {
        self.node_id.to_string()
    }

    /// Java `Node.isEmpty` (empty host or negative port).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.host.is_empty() || self.port < 0
    }

    /// Java `Node.noNode` (`id` `-1`, empty host, port `-1`).
    #[must_use]
    pub fn no_node() -> Self {
        Self::new(-1, "", -1, None, false)
    }
}

impl fmt::Display for DescribeClusterBroker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        crate::protocol::api::format_java_node(
            f,
            self.host.as_str(),
            self.port,
            self.node_id,
            self.rack.as_deref(),
            self.is_fenced,
        )
    }
}

impl From<crate::protocol::api::Broker> for DescribeClusterBroker {
    fn from(b: crate::protocol::api::Broker) -> Self {
        Self {
            node_id: b.node_id,
            host: b.host,
            port: b.port,
            rack: b.rack,
            is_fenced: false,
        }
    }
}

impl From<crate::protocol::api::NodeEndpoint> for DescribeClusterBroker {
    fn from(e: crate::protocol::api::NodeEndpoint) -> Self {
        Self {
            node_id: e.node_id,
            host: e.host,
            port: e.port,
            rack: e.rack,
            is_fenced: false,
        }
    }
}

impl From<DescribeClusterBroker> for crate::protocol::api::Broker {
    fn from(n: DescribeClusterBroker) -> Self {
        Self {
            node_id: n.node_id,
            host: n.host,
            port: n.port,
            rack: n.rack,
        }
    }
}

/// Java `org.apache.kafka.common.Node`.
///
/// Same type as [`DescribeClusterBroker`]. Metadata
/// [`crate::protocol::api::Broker`] and Produce/Fetch [`crate::protocol::api::NodeEndpoint`]
/// convert with `From` (`is_fenced` is `false` on those RPCs).
pub type Node = DescribeClusterBroker;

/// Kafka cluster id wrapper (Java `ClusterResource`).
///
/// [`std::fmt::Display`] is Java `ClusterResource.toString`
/// (`ClusterResource(clusterId=...)`). Missing id prints `null`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ClusterResource {
    /// Cluster id, or `None` when the broker omitted it (Java `null`;
    /// pre-0.10.1 brokers).
    pub cluster_id: Option<String>,
}

impl ClusterResource {
    /// Java `ClusterResource(String)` (`None` is Java `null`).
    #[must_use]
    pub fn new(cluster_id: Option<impl Into<String>>) -> Self {
        Self {
            cluster_id: cluster_id.map(Into::into),
        }
    }

    /// Java `ClusterResource.clusterId` (`None` is Java `null`).
    #[must_use]
    pub fn cluster_id(&self) -> Option<&str> {
        self.cluster_id.as_deref()
    }
}

impl fmt::Display for ClusterResource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ClusterResource(clusterId=")?;
        match self.cluster_id.as_deref() {
            Some(id) => f.write_str(id)?,
            None => f.write_str("null")?,
        }
        f.write_str(")")
    }
}

/// DescribeCluster response: cluster id, controller, and brokers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterDescription {
    /// DescribeCluster `ThrottleTimeMs` (JSON `0+`). First field.
    /// JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Top-level error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
    /// Cluster id from DescribeCluster, when known.
    pub cluster_id: Option<String>,
    /// Controller broker id, or `-1`.
    pub controller_id: i32,
    /// Endpoint type described (KIP-919). `1` = brokers, `2` = controllers.
    /// v0 decode fills [`ENDPOINT_TYPE_BROKERS`].
    pub endpoint_type: i8,
    /// 32-bit authorized-operations bitfield, or
    /// [`AUTHORIZED_OPERATIONS_OMITTED`].
    pub cluster_authorized_operations: i32,
    /// Brokers in the cluster.
    pub brokers: Vec<DescribeClusterBroker>,
}

impl ClusterDescription {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(
        error_code: i16,
        error_message: Option<String>,
        cluster_id: Option<String>,
        controller_id: i32,
        endpoint_type: i8,
        cluster_authorized_operations: i32,
        brokers: Vec<DescribeClusterBroker>,
    ) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
            error_message,
            cluster_id,
            controller_id,
            endpoint_type,
            cluster_authorized_operations,
            brokers,
        }
    }

    /// DescribeCluster `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
    }

    /// Top-level error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Java `DescribeClusterResult.clusterId`.
    #[must_use]
    pub fn cluster_id(&self) -> Option<&str> {
        self.cluster_id.as_deref()
    }

    /// Java `ClusterResource` wrapping this DescribeCluster id.
    ///
    /// Not Java `Cluster.clusterResource` (this type is DescribeClusterResult-shaped).
    #[must_use]
    pub fn cluster_resource(&self) -> ClusterResource {
        ClusterResource::new(self.cluster_id.clone())
    }

    /// Java `DescribeClusterResult.controller` as broker id (`-1` if none).
    #[must_use]
    pub fn controller_id(&self) -> i32 {
        self.controller_id
    }

    /// Java `DescribeClusterResult.nodes`.
    #[must_use]
    pub fn brokers(&self) -> &[DescribeClusterBroker] {
        &self.brokers
    }

    /// Java `DescribeClusterResult.nodes`.
    #[must_use]
    pub fn nodes(&self) -> &[Node] {
        self.brokers()
    }

    /// Java `DescribeClusterResult.controller`. Empty when
    /// [`Self::controller_id`] is `-1` or the id is not in [`Self::nodes`].
    #[must_use]
    pub fn controller(&self) -> Option<&Node> {
        if self.controller_id < 0 {
            return None;
        }
        self.brokers
            .iter()
            .find(|b| b.node_id == self.controller_id)
    }

    /// 32-bit authorized-operations bitfield, or [`AUTHORIZED_OPERATIONS_OMITTED`].
    #[must_use]
    pub fn cluster_authorized_operations(&self) -> i32 {
        self.cluster_authorized_operations
    }

    /// Java `DescribeClusterResult.authorizedOperations` as the
    /// DescribeCluster bitfield, or [`AUTHORIZED_OPERATIONS_OMITTED`].
    #[must_use]
    pub fn authorized_operations(&self) -> i32 {
        self.cluster_authorized_operations()
    }

    /// Endpoint type described (KIP-919).
    #[must_use]
    pub fn endpoint_type(&self) -> i8 {
        self.endpoint_type
    }

    /// Broker error message, when present.
    #[must_use]
    pub fn error_message(&self) -> Option<&str> {
        self.error_message.as_deref()
    }
}

/// Java `DescribeClusterResponse` helpers.
pub struct DescribeClusterResponse;

impl DescribeClusterResponse {
    /// Java `DescribeClusterResponse.nodes`.
    ///
    /// Brokers keyed by id (Java `Collectors.toMap(Node::id)`). A
    /// duplicate broker id is [`crate::Error::protocol`] (Java
    /// `IllegalStateException`). Unlike
    /// [`crate::protocol::api::MetadataResponse::brokers_by_id`], this does not
    /// overwrite.
    pub fn nodes(brokers: &[DescribeClusterBroker]) -> Result<HashMap<i32, Node>> {
        let mut nodes = HashMap::with_capacity(brokers.len());
        for broker in brokers {
            let id = broker.id();
            if nodes.insert(id, broker.clone()).is_some() {
                return Err(Error::protocol(format!(
                    "duplicate broker id {id} in DescribeClusterResponse"
                )));
            }
        }
        Ok(nodes)
    }

    /// Java `DescribeClusterResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `Collections.singletonMap`). Brokers are not counted (they have
    /// no ErrorCode). This is not Metadata / ListGroups `errorCounts`.
    #[must_use]
    pub fn error_counts(error_code: i16) -> HashMap<i16, i32> {
        HashMap::from([(error_code, 1)])
    }
}

/// Java `DescribeClusterRequest` helpers.
pub struct DescribeClusterRequest;

impl DescribeClusterRequest {
    /// Java `DescribeClusterRequest.getErrorResponse`.
    ///
    /// Sets the top-level `ErrorCode`. Official Java also calls
    /// `setErrorMessage` from `ApiError.fromThrowable` (`null` when the
    /// exception uses the generic `Errors.message`, or
    /// `UNKNOWN_SERVER_ERROR`); this crate fills the JSON default
    /// (`null`). Brokers stay empty. ClusterId stays the JSON default
    /// (empty string). ControllerId stays `-1`. EndpointType stays
    /// [`ENDPOINT_TYPE_BROKERS`] (JSON default `1`; v0 omits it and
    /// decode fills this). ClusterAuthorizedOperations stays
    /// [`AUTHORIZED_OPERATIONS_OMITTED`]. Request
    /// IncludeClusterAuthorizedOperations / EndpointType /
    /// IncludeFencedBrokers are not copied. ThrottleTimeMs is JSON `0+`
    /// (JSON default `0`; [`ClusterDescription::new`] fills `0`).
    /// Official Java `getErrorResponse` does **not** set
    /// `throttleTimeMs` from the argument. This is not
    /// [`DescribeClusterResponse::error_counts`] / UnregisterBroker
    /// `getErrorResponse` / AllocateProducerIds `getErrorResponse`.
    #[must_use]
    pub fn error_response(error_code: i16) -> ClusterDescription {
        ClusterDescription::new(
            error_code,
            None,
            Some(String::new()),
            -1,
            ENDPOINT_TYPE_BROKERS,
            AUTHORIZED_OPERATIONS_OMITTED,
            Vec::new(),
        )
    }
}

/// Check that DescribeCluster `version` is spoken (0–2).
///
/// Flexible from v0. v1 adds EndpointType (KIP-919). v2 adds
/// IncludeFencedBrokers / IsFenced (KIP-1073). Kafka 4.0 `validVersions`
/// is `0-2`. This crate speaks 0–2. v3+ is not spoken.
fn describe_cluster_spoken(version: i16) -> Result<i16> {
    match version {
        0..=2 => Ok(version),
        other => Err(Error::protocol(format!(
            "DescribeCluster version {other} is not implemented"
        ))),
    }
}

/// Encode a DescribeCluster request (v0–2; flexible from v0).
pub fn encode_describe_cluster_request(
    buf: &mut BytesMut,
    version: i16,
    include_authorized_operations: bool,
    endpoint_type: i8,
    include_fenced_brokers: bool,
) -> crate::error::Result<()> {
    let _ = describe_cluster_spoken(version)?;
    buf.put_u8(u8::from(include_authorized_operations));
    if version >= 1 {
        buf.put_i8(endpoint_type);
    }
    if version >= 2 {
        buf.put_u8(u8::from(include_fenced_brokers));
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a DescribeCluster request.
///
/// v0 fills `endpoint_type` = [`ENDPOINT_TYPE_BROKERS`] and
/// `include_fenced_brokers` = `false`.
pub fn decode_describe_cluster_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(bool, i8, bool)> {
    let _ = describe_cluster_spoken(version)?;
    let include = buf::get_bool(buf)?;
    let endpoint_type = if version >= 1 {
        buf::get_i8(buf)?
    } else {
        ENDPOINT_TYPE_BROKERS
    };
    let include_fenced = if version >= 2 {
        buf::get_bool(buf)?
    } else {
        false
    };
    buf::skip_tagged_fields(buf)?;
    Ok((include, endpoint_type, include_fenced))
}

/// Encode a DescribeCluster response (v0–2; flexible from v0).
///
/// ThrottleTimeMs is JSON `0+` (`desc.throttle_time_ms`; JSON default
/// `0`). Kafka 4.0 `validVersions` is `0-2`. This crate speaks 0–2.
/// v3+ is not spoken. Top-level ErrorCode is at bytes 4–5.
pub fn encode_describe_cluster_response(
    buf: &mut BytesMut,
    version: i16,
    desc: &ClusterDescription,
) -> crate::error::Result<()> {
    let _ = describe_cluster_spoken(version)?;
    buf.put_i32(desc.throttle_time_ms);
    buf.put_i16(desc.error_code);
    buf::put_compact_string(buf, desc.error_message.as_deref())?;
    if version >= 1 {
        buf.put_i8(desc.endpoint_type);
    }
    buf::put_compact_string(buf, Some(desc.cluster_id.as_deref().unwrap_or("")))?;
    buf.put_i32(desc.controller_id);
    buf::put_array_len(buf, true, Some(desc.brokers.len()))?;
    for b in &desc.brokers {
        buf.put_i32(b.node_id);
        buf::put_compact_string(buf, Some(&b.host))?;
        buf.put_i32(b.port);
        buf::put_compact_string(buf, b.rack.as_deref())?;
        if version >= 2 {
            buf.put_u8(u8::from(b.is_fenced));
        }
        buf::put_empty_tagged_fields(buf);
    }
    buf.put_i32(desc.cluster_authorized_operations);
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// UnregisterBroker v0 body (api 64, KIP-500).
///
/// Official Apache JSON (`apiKey: 64`, `validVersions: "0"`,
/// `flexibleVersions: "0+"`, listeners `broker` and `controller`) and
/// kafka-protocol 0.18.0: this crate targets v0, the only version a
/// client encodes (`VERSIONS` min=max=0). v0 is flexible. Request:
/// `BrokerId` INT32, tagged. Response: `ThrottleTimeMs` INT32, top-level
/// `ErrorCode` INT16, compact nullable `ErrorMessage`, tagged.
/// Measured independently from kafka-protocol 0.18.0 (`client` encodes
/// the request; `broker` encodes the response): **41 is the top-level
/// ErrorCode at bytes 4–5**, after throttle. Not a first-result field
/// (AlterUserScramCredentials puts 41 after compact User at bytes
/// 11–12; DescribeTransactions puts the first-result code at bytes
/// 5–6). Fixture broker id only; not a live KRaft unregistration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnregisterBrokerResponse {
    /// UnregisterBroker `ThrottleTimeMs` (JSON `0+`). First field.
    /// JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
}

impl UnregisterBrokerResponse {
    /// Construct [`Self`].
    pub fn new(error_code: i16, error_message: Option<String>) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
            error_message,
        }
    }

    /// UnregisterBroker `ThrottleTimeMs` (JSON `0+`).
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

    /// Java `UnregisterBrokerResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(_version: i16) -> bool {
        true
    }

    /// Java `UnregisterBrokerResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only when it is not `NONE`. Success (`NONE`)
    /// is an empty map (Java does not call `updateErrorCounts` for `0`).
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        if self.error_code == 0 {
            HashMap::new()
        } else {
            HashMap::from([(self.error_code, 1)])
        }
    }
}

/// Java `UnregisterBrokerRequest` helpers.
pub struct UnregisterBrokerRequest;

impl UnregisterBrokerRequest {
    /// Java `UnregisterBrokerRequest.getErrorResponse`.
    ///
    /// Sets the top-level `ErrorCode`. ErrorMessage stays the JSON
    /// default (`null`). Request BrokerId is not copied. ThrottleTimeMs
    /// is JSON `0+` (JSON default `0`; [`UnregisterBrokerResponse::new`]
    /// fills `0`). Official Java `getErrorResponse` sets
    /// `throttleTimeMs` from the argument. This is not
    /// [`UnregisterBrokerResponse::error_counts`] /
    /// AllocateProducerIds `getErrorResponse` / DescribeCluster
    /// `getErrorResponse`.
    #[must_use]
    pub fn error_response(error_code: i16) -> UnregisterBrokerResponse {
        UnregisterBrokerResponse::new(error_code, None)
    }
}

/// Encode an UnregisterBroker request.
pub fn encode_unregister_broker_request(
    buf: &mut BytesMut,
    broker_id: i32,
) -> crate::error::Result<()> {
    buf.put_i32(broker_id);
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode an UnregisterBroker request.
pub fn decode_unregister_broker_request<B: Buf>(buf: &mut B) -> Result<i32> {
    let broker_id = buf::get_i32(buf)?;
    buf::skip_tagged_fields(buf)?;
    Ok(broker_id)
}

/// Encode an UnregisterBroker response.
///
/// ThrottleTimeMs is JSON `0+` (`resp.throttle_time_ms`; JSON default
/// `0`). Kafka 4.0 `validVersions` is `"0"`. This crate speaks v0 only.
/// Top-level ErrorCode is at bytes 4–5.
pub fn encode_unregister_broker_response(
    buf: &mut BytesMut,
    resp: &UnregisterBrokerResponse,
) -> crate::error::Result<()> {
    buf.put_i32(resp.throttle_time_ms);
    buf.put_i16(resp.error_code);
    buf::put_compact_string(buf, resp.error_message.as_deref())?;
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode an UnregisterBroker response.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire). Top-level ErrorCode
/// is at bytes 4–5.
pub fn decode_unregister_broker_response<B: Buf>(buf: &mut B) -> Result<UnregisterBrokerResponse> {
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let error_message = buf::get_compact_string(buf)?;
    buf::skip_tagged_fields(buf)?;
    Ok(UnregisterBrokerResponse {
        throttle_time_ms,
        error_code,
        error_message,
    })
}

/// Decode a DescribeCluster response (v0–2; flexible from v0).
///
/// v0 fills `endpoint_type` = [`ENDPOINT_TYPE_BROKERS`]. v0–v1 fill
/// `is_fenced` = `false`. ThrottleTimeMs is JSON `0+` (always on the
/// wire). Top-level ErrorCode is at bytes 4–5.
pub fn decode_describe_cluster_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<ClusterDescription> {
    let _ = describe_cluster_spoken(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let error_message = buf::get_compact_string(buf)?;
    let endpoint_type = if version >= 1 {
        buf::get_i8(buf)?
    } else {
        ENDPOINT_TYPE_BROKERS
    };
    let cluster_id = buf::get_compact_string(buf)?;
    let controller_id = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut brokers = Vec::with_capacity(n);
    for _ in 0..n {
        let node_id = buf::get_i32(buf)?;
        let host = buf::get_compact_string(buf)?.unwrap_or_default();
        let port = buf::get_i32(buf)?;
        let rack = buf::get_compact_string(buf)?;
        let is_fenced = if version >= 2 {
            buf::get_bool(buf)?
        } else {
            false
        };
        buf::skip_tagged_fields(buf)?;
        brokers.push(DescribeClusterBroker {
            node_id,
            host,
            port,
            rack,
            is_fenced,
        });
    }
    let cluster_authorized_operations = buf::get_i32(buf)?;
    buf::skip_tagged_fields(buf)?;
    Ok(ClusterDescription {
        throttle_time_ms,
        error_code,
        error_message,
        cluster_id,
        controller_id,
        endpoint_type,
        cluster_authorized_operations,
        brokers,
    })
}

#[cfg(test)]
mod tests;
