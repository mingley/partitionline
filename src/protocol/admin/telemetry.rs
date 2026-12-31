//! Client telemetry codecs: GetTelemetrySubscriptions and PushTelemetry.

use std::collections::HashMap;

use bytes::{Buf, BufMut, BytesMut};

use crate::error::{Error, Result};
use crate::protocol::buf;
use crate::protocol::records::Compression;

/// GetTelemetrySubscriptions (api 71) v0 response body.
///
/// **ErrorCode is top-level**, after throttle — not a first-subscription
/// field and not a first-metric field. SubscriptionId is an INT32.
/// RequestedMetrics are compact strings with no ErrorCode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetTelemetrySubscriptionsResponse {
    /// GetTelemetrySubscriptions `ThrottleTimeMs` (JSON `0+`). JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Top-level error code (`0` is success).
    pub error_code: i16,
    /// KIP-714 client instance UUID (Java `clientInstanceId`).
    pub client_instance_id: [u8; 16],
    /// Subscription generation.
    pub subscription_id: i32,
    /// Compression codecs the broker accepts for PushTelemetry.
    pub accepted_compression_types: Vec<i8>,
    /// How often to PushTelemetry, in milliseconds.
    pub push_interval_ms: i32,
    /// Max PushTelemetry payload size.
    pub telemetry_max_bytes: i32,
    /// When true, metric values are deltas since the last push.
    pub delta_temporality: bool,
    /// Metric names the broker wants.
    pub requested_metrics: Vec<String>,
}

impl GetTelemetrySubscriptionsResponse {
    #[expect(
        clippy::too_many_arguments,
        reason = "constructor mirrors official GetTelemetrySubscriptionsResponse fields"
    )]
    /// Construct [`Self`].
    pub fn new(
        error_code: i16,
        client_instance_id: impl Into<[u8; 16]>,
        subscription_id: i32,
        accepted_compression_types: Vec<i8>,
        push_interval_ms: i32,
        telemetry_max_bytes: i32,
        delta_temporality: bool,
        requested_metrics: Vec<String>,
    ) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
            client_instance_id: client_instance_id.into(),
            subscription_id,
            accepted_compression_types,
            push_interval_ms,
            telemetry_max_bytes,
            delta_temporality,
            requested_metrics,
        }
    }

    /// GetTelemetrySubscriptions `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Java `GetTelemetrySubscriptionsResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `updateErrorCounts` / `AbstractResponse.errorCounts`).
    /// ClientInstanceId, compression types, and requested metrics are
    /// not counted. Java `error()` is `Errors.forCode` only (identity
    /// on i16; not mapped). This is not PushTelemetry /
    /// ListConfigResources `errorCounts`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        HashMap::from([(self.error_code, 1)])
    }

    /// Java `GetTelemetrySubscriptionsResponse.hasError`.
    ///
    /// `error() != NONE`. Java `error()` is `Errors.forCode` only
    /// (identity on i16; not mapped). This is not [`Self::error_counts`]
    /// / getErrorResponse / PushTelemetry `hasError`.
    #[must_use]
    pub const fn has_error(&self) -> bool {
        self.error_code != 0
    }

    /// Subscription generation.
    #[must_use]
    pub fn subscription_id(&self) -> i32 {
        self.subscription_id
    }

    /// Compression codecs the broker accepts for PushTelemetry.
    #[must_use]
    pub fn accepted_compression_types(&self) -> &[i8] {
        &self.accepted_compression_types
    }

    /// How often to PushTelemetry, in milliseconds.
    #[must_use]
    pub fn push_interval_ms(&self) -> i32 {
        self.push_interval_ms
    }

    /// Max PushTelemetry payload size.
    #[must_use]
    pub fn telemetry_max_bytes(&self) -> i32 {
        self.telemetry_max_bytes
    }

    /// When true, metric values are deltas since the last push.
    #[must_use]
    pub fn delta_temporality(&self) -> bool {
        self.delta_temporality
    }

    /// Metric names the broker wants.
    #[must_use]
    pub fn requested_metrics(&self) -> &[String] {
        &self.requested_metrics
    }
}

/// Java `GetTelemetrySubscriptionsRequest` helpers.
pub struct GetTelemetrySubscriptionsRequest;

impl GetTelemetrySubscriptionsRequest {
    /// Java `GetTelemetrySubscriptionsRequest.getErrorResponse`.
    ///
    /// Sets the top-level `ErrorCode`. ClientInstanceId stays the JSON
    /// default (zeros). SubscriptionId / compression types / push
    /// interval / max bytes / delta temporality / requested metrics stay
    /// JSON defaults. Request ClientInstanceId is not copied.
    /// ThrottleTimeMs is JSON `0+` (JSON default `0`;
    /// [`GetTelemetrySubscriptionsResponse::new`] fills `0`). Official
    /// Java `getErrorResponse` sets `throttleTimeMs` from the argument.
    /// This is not [`GetTelemetrySubscriptionsResponse::error_counts`] /
    /// ListConfigResources `getErrorResponse` / PushTelemetry
    /// `getErrorResponse`.
    #[must_use]
    pub fn error_response(error_code: i16) -> GetTelemetrySubscriptionsResponse {
        GetTelemetrySubscriptionsResponse::new(
            error_code,
            [0u8; 16],
            0,
            Vec::new(),
            0,
            0,
            false,
            Vec::new(),
        )
    }
}

/// GetTelemetrySubscriptions v0 (flexible from v0; KIP-714).
///
/// Official Apache JSON (`apiKey: 71`, request `listeners: ["broker"]`,
/// `validVersions: "0"`, `flexibleVersions: "0+"`). Official JSON lists
/// **no** `errorCodes`. Official Java
/// `KafkaApis.handleGetTelemetrySubscriptionsRequest` answers from the
/// connected broker (`clientMetricsManager.processGetTelemetrySubscriptionRequest`).
/// Official Java `GetTelemetrySubscriptionsRequest.getErrorResponse`
/// writes the exception onto the top-level `ErrorCode`. Handler-observed
/// codes: `INVALID_REQUEST` (42) on catch-all, `UNSUPPORTED_VERSION`
/// (35) on the older ZooKeeper path, `THROTTLING_QUOTA_EXCEEDED` (89)
/// when a get arrives before the push interval.
/// `NOT_COORDINATOR` (16) is **not** listed. kafka-protocol 0.18.0
/// (`GetTelemetrySubscriptionsRequest` /
/// `GetTelemetrySubscriptionsResponse`, `VERSIONS` min=0 max=0). This
/// crate targets v0, the version a client encodes (`VERSIONS.max`).
/// Request encode used `features = ["client"]`; response encode used
/// `broker`. Request: `ClientInstanceId` UUID, tagged. Response:
/// `ThrottleTimeMs` INT32, top-level `ErrorCode` INT16,
/// `ClientInstanceId` UUID, `SubscriptionId` INT32, compact
/// `AcceptedCompressionTypes` of INT8, `PushIntervalMs` INT32,
/// `TelemetryMaxBytes` INT32, `DeltaTemporality` BOOLEAN, compact
/// `RequestedMetrics` of compact STRING, tagged.
/// **ErrorCode is top-level**, after throttle — not a first-subscription
/// field and not a first-metric field. Measured independently from
/// kafka-protocol 0.18.0 (`broker` encodes the response) on leftover-
/// empty fixture ClientInstanceId `[0x11; 16]`, SubscriptionId `1`,
/// accepted compression `[1]`, PushIntervalMs `1000`, TelemetryMaxBytes
/// `100`, DeltaTemporality `true`, RequestedMetrics `["m"]`, error
/// `UNSUPPORTED_VERSION` (35): the top-level ErrorCode is the INT16 at
/// **bytes 4–5** — not bytes 5–6 (DescribeTopicPartitions /
/// ShareGroupDescribe first-topic / first-group), 7–8 (DeleteGroups
/// after GroupId), 8–9 (DescribeShareGroupOffsets first-group after
/// GroupId and Topics), 12–13 (DescribeProducers first partition), or
/// 27–28 (DescribeTopicPartitions first-partition). i16=35 hits only
/// at byte 4. This offset happens to match ListConfigResources /
/// DeleteShareGroupOffsets / AlterShareGroupOffsets / ListGroups
/// top-level INT16; it was measured on this API's official top-level
/// field, not copied. Because 16 is not listed, this is broker-only:
/// no FindCoordinator, no controller hop, no partition-leader hop.
pub fn encode_get_telemetry_subscriptions_request(
    buf: &mut BytesMut,
    client_instance_id: &[u8; 16],
) -> crate::error::Result<()> {
    buf.extend_from_slice(client_instance_id);
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a GetTelemetrySubscriptions request.
pub fn decode_get_telemetry_subscriptions_request<B: Buf>(buf: &mut B) -> Result<[u8; 16]> {
    let client_instance_id = buf::get_uuid(buf)?;
    buf::skip_tagged_fields(buf)?;
    Ok(client_instance_id)
}

/// Encode a GetTelemetrySubscriptions response.
///
/// ThrottleTimeMs is JSON `0+` (from [`GetTelemetrySubscriptionsResponse::throttle_time_ms`];
/// JSON default `0`).
pub fn encode_get_telemetry_subscriptions_response(
    buf: &mut BytesMut,
    resp: &GetTelemetrySubscriptionsResponse,
) -> crate::error::Result<()> {
    buf.put_i32(resp.throttle_time_ms);
    buf.put_i16(resp.error_code);
    buf.extend_from_slice(&resp.client_instance_id);
    buf.put_i32(resp.subscription_id);
    buf::put_array_len(buf, true, Some(resp.accepted_compression_types.len()))?;
    for ty in &resp.accepted_compression_types {
        buf.put_i8(*ty);
    }
    buf.put_i32(resp.push_interval_ms);
    buf.put_i32(resp.telemetry_max_bytes);
    buf.put_u8(u8::from(resp.delta_temporality));
    buf::put_array_len(buf, true, Some(resp.requested_metrics.len()))?;
    for m in &resp.requested_metrics {
        buf::put_compact_string(buf, Some(m))?;
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a GetTelemetrySubscriptions response.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire).
pub fn decode_get_telemetry_subscriptions_response<B: Buf>(
    buf: &mut B,
) -> Result<GetTelemetrySubscriptionsResponse> {
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let client_instance_id = buf::get_uuid(buf)?;
    let subscription_id = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut accepted_compression_types = Vec::with_capacity(n);
    for _ in 0..n {
        accepted_compression_types.push(buf::get_i8(buf)?);
    }
    let push_interval_ms = buf::get_i32(buf)?;
    let telemetry_max_bytes = buf::get_i32(buf)?;
    let delta_temporality = buf::get_bool(buf)?;
    let mn = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut requested_metrics = Vec::with_capacity(mn);
    for _ in 0..mn {
        requested_metrics.push(buf::get_compact_string(buf)?.unwrap_or_default());
    }
    buf::skip_tagged_fields(buf)?;
    Ok(GetTelemetrySubscriptionsResponse {
        throttle_time_ms,
        error_code,
        client_instance_id,
        subscription_id,
        accepted_compression_types,
        push_interval_ms,
        telemetry_max_bytes,
        delta_temporality,
        requested_metrics,
    })
}

/// PushTelemetry (api 72) v0 request body.
///
/// Official Apache JSON (`apiKey: 72`, request `listeners: ["broker"]`,
/// `validVersions: "0"`, `flexibleVersions: "0+"`). Metrics are compact
/// BYTES (OTLP MetricsData). There is no per-metric ErrorCode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushTelemetryRequest {
    /// KIP-714 client instance UUID.
    pub client_instance_id: [u8; 16],
    /// Telemetry subscription generation.
    pub subscription_id: i32,
    /// When true, this is the last PushTelemetry for the process.
    pub terminating: bool,
    /// Compression codec for the metrics payload.
    pub compression_type: i8,
    /// Encoded client metrics payload.
    pub metrics: Vec<u8>,
}

impl PushTelemetryRequest {
    /// Construct [`Self`].
    ///
    /// `client_instance_id` is a 16-byte Kafka UUID (Java `Uuid`).
    pub fn new(
        client_instance_id: impl Into<[u8; 16]>,
        subscription_id: i32,
        terminating: bool,
        compression_type: i8,
        metrics: Vec<u8>,
    ) -> Self {
        Self {
            client_instance_id: client_instance_id.into(),
            subscription_id,
            terminating,
            compression_type,
            metrics,
        }
    }

    /// Telemetry subscription generation.
    #[must_use]
    pub fn subscription_id(&self) -> i32 {
        self.subscription_id
    }

    /// When true, this is the last PushTelemetry for the process.
    #[must_use]
    pub fn terminating(&self) -> bool {
        self.terminating
    }

    /// Compression codec for the metrics payload.
    #[must_use]
    pub fn compression_type(&self) -> i8 {
        self.compression_type
    }

    /// Encoded client metrics payload.
    #[must_use]
    pub fn metrics(&self) -> &[u8] {
        &self.metrics
    }

    /// Java `PushTelemetryRequest.metricsContentType`.
    ///
    /// Currently always `"OTLP"` (KIP-714; the request has no
    /// content-type field). This is not [`Self::error_response`] /
    /// [`Self::metrics_data`].
    #[must_use]
    pub const fn metrics_content_type(&self) -> &'static str {
        "OTLP"
    }

    /// Java `PushTelemetryRequest.metricsData`.
    ///
    /// `CompressionType.NONE` returns the stored metrics bytes. gzip /
    /// snappy / lz4 decompress via the record codecs (Java
    /// `ClientTelemetryUtils.decompress`). Unknown ids are Java
    /// `IllegalArgumentException` (`Unknown compression type id: {id}`).
    /// zstd (`4`) is not spoken (Java `CompressionType.forId` returns
    /// `ZSTD`). Decompress failures are Java
    /// `KafkaException("Failed to decompress metrics data")`. This is
    /// not [`Self::metrics_content_type`] / [`Self::error_response`].
    pub fn metrics_data(&self) -> Result<Vec<u8>> {
        let id = i32::from(self.compression_type);
        match Compression::from_id(id) {
            Some(Compression::None) => Ok(self.metrics.clone()),
            Some(codec) => codec
                .codec_decompress(&self.metrics)
                .map_err(|_| Error::protocol("Failed to decompress metrics data")),
            None => Err(Error::protocol(format!(
                "Unknown compression type id: {id}"
            ))),
        }
    }

    /// Java `PushTelemetryRequest.getErrorResponse`.
    ///
    /// Sets the top-level `ErrorCode`. Request ClientInstanceId /
    /// SubscriptionId / terminating / compression / metrics are not
    /// copied. ThrottleTimeMs is JSON `0+` (JSON default `0`;
    /// [`PushTelemetryResponse::new`] fills `0`). Official Java
    /// `getErrorResponse` delegates to `errorResponse` and sets
    /// `throttleTimeMs` from the argument. This is not
    /// [`PushTelemetryResponse::error_counts`] /
    /// GetTelemetrySubscriptions `getErrorResponse`.
    #[must_use]
    pub fn error_response(error_code: i16) -> PushTelemetryResponse {
        PushTelemetryResponse::new(error_code)
    }
}

/// PushTelemetry (api 72) v0 response body.
///
/// **ErrorCode is top-level**, after throttle — not a first-metric
/// field and not a first-payload field. The response has no Metrics
/// array. Official JSON lists only `ThrottleTimeMs` and `ErrorCode`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushTelemetryResponse {
    /// PushTelemetry `ThrottleTimeMs` (JSON `0+`). JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
}

impl PushTelemetryResponse {
    /// Construct [`Self`].
    pub fn new(error_code: i16) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
        }
    }

    /// PushTelemetry `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Java `PushTelemetryResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `updateErrorCounts` / `AbstractResponse.errorCounts`). The
    /// response has no metrics array. Java `error()` is
    /// `Errors.forCode` only (identity on i16; not mapped). This is
    /// not GetTelemetrySubscriptions / ListConfigResources
    /// `errorCounts`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        HashMap::from([(self.error_code, 1)])
    }

    /// Java `PushTelemetryResponse.hasError`.
    ///
    /// `error() != NONE`. Java `error()` is `Errors.forCode` only
    /// (identity on i16; not mapped). This is not [`Self::error_counts`]
    /// / getErrorResponse / GetTelemetrySubscriptions `hasError`.
    #[must_use]
    pub const fn has_error(&self) -> bool {
        self.error_code != 0
    }
}

/// PushTelemetry v0 (flexible from v0; KIP-714).
///
/// Official Apache JSON (`apiKey: 72`, request `listeners: ["broker"]`,
/// `validVersions: "0"`, `flexibleVersions: "0+"`). Official JSON lists
/// **no** `errorCodes`. Official Java
/// `KafkaApis.handlePushTelemetryRequest` answers from the connected
/// broker (`clientMetricsManager.processPushTelemetryRequest`).
/// Official Java `PushTelemetryRequest.getErrorResponse` writes the
/// exception onto the top-level `ErrorCode`. Handler-observed codes:
/// `INVALID_REQUEST` (42) on catch-all / reserved ClientInstanceId /
/// already-terminating, `UNKNOWN_SUBSCRIPTION_ID` (117) on subscription
/// mismatch, `THROTTLING_QUOTA_EXCEEDED` (89) when a push arrives
/// before the interval, `UNSUPPORTED_COMPRESSION_TYPE` (76) on unknown
/// compression, `TELEMETRY_TOO_LARGE` (118) when metrics exceed
/// `client.telemetry.max.bytes`, `INVALID_RECORD` (87) on plugin
/// export failure. `NOT_COORDINATOR` (16) is **not** listed.
/// kafka-protocol 0.18.0 (`PushTelemetryRequest` /
/// `PushTelemetryResponse`, `VERSIONS` min=0 max=0). This crate
/// targets v0, the version a client encodes (`VERSIONS.max`).
/// Request encode used `features = ["client"]`; response encode used
/// `broker`. Request: `ClientInstanceId` UUID, `SubscriptionId` INT32,
/// `Terminating` BOOLEAN, `CompressionType` INT8, compact `Metrics`
/// BYTES, tagged. Response: `ThrottleTimeMs` INT32, top-level
/// `ErrorCode` INT16, tagged.
/// **ErrorCode is top-level**, after throttle — not a first-metric
/// field and not a first-payload field. Measured independently from
/// kafka-protocol 0.18.0 (`broker` encodes the response) on leftover-
/// empty fixture throttle `0`, error `INVALID_REQUEST` (42): the
/// top-level ErrorCode is the INT16 at **bytes 4–5**. The leftover-
/// empty body is 7 bytes, so there is no first-metric / first-payload
/// ErrorCode and no INT16 at bytes 7–8 (DeleteGroups), 8–9
/// (DescribeShareGroupOffsets), 12–13 (DescribeProducers), or 27–28
/// (DescribeTopicPartitions first-partition). i16=42 hits only at
/// byte 4. This offset happens to match GetTelemetrySubscriptions /
/// ListConfigResources / DeleteShareGroupOffsets /
/// AlterShareGroupOffsets / ListGroups top-level INT16; it was
/// measured on this API's official top-level field, not copied.
/// Because 16 is not listed, this is broker-only: no
/// FindCoordinator, no controller hop, no partition-leader hop.
pub fn encode_push_telemetry_request(
    buf: &mut BytesMut,
    req: &PushTelemetryRequest,
) -> crate::error::Result<()> {
    encode_push_telemetry_metrics(
        buf,
        &req.client_instance_id,
        req.subscription_id,
        req.terminating,
        req.compression_type,
        &req.metrics,
    )
}

/// Encode PushTelemetry from a borrowed metrics payload.
pub(crate) fn encode_push_telemetry_metrics(
    buf: &mut BytesMut,
    client_instance_id: &[u8; 16],
    subscription_id: i32,
    terminating: bool,
    compression_type: i8,
    metrics: &[u8],
) -> crate::error::Result<()> {
    buf.extend_from_slice(client_instance_id);
    buf.put_i32(subscription_id);
    buf.put_u8(u8::from(terminating));
    buf.put_i8(compression_type);
    buf::put_compact_bytes(buf, Some(metrics))?;
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a PushTelemetry request.
pub fn decode_push_telemetry_request<B: Buf>(buf: &mut B) -> Result<PushTelemetryRequest> {
    let client_instance_id = buf::get_uuid(buf)?;
    let subscription_id = buf::get_i32(buf)?;
    let terminating = buf::get_bool(buf)?;
    let compression_type = buf::get_i8(buf)?;
    let metrics = buf::get_compact_bytes(buf)?.unwrap_or_default();
    buf::skip_tagged_fields(buf)?;
    Ok(PushTelemetryRequest {
        client_instance_id,
        subscription_id,
        terminating,
        compression_type,
        metrics,
    })
}

/// Encode a PushTelemetry response.
///
/// ThrottleTimeMs is JSON `0+` (from [`PushTelemetryResponse::throttle_time_ms`];
/// JSON default `0`).
pub fn encode_push_telemetry_response(
    buf: &mut BytesMut,
    resp: &PushTelemetryResponse,
) -> crate::error::Result<()> {
    buf.put_i32(resp.throttle_time_ms);
    buf.put_i16(resp.error_code);
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a PushTelemetry response.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire).
pub fn decode_push_telemetry_response<B: Buf>(buf: &mut B) -> Result<PushTelemetryResponse> {
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    buf::skip_tagged_fields(buf)?;
    Ok(PushTelemetryResponse {
        throttle_time_ms,
        error_code,
    })
}

#[cfg(test)]
mod tests;
