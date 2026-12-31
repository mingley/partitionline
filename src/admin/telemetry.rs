//! Client telemetry and client instance IDs.

use super::connection::startup_remaining;
use super::uuid::Uuid;
use super::Admin;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::admin::{
    decode_get_telemetry_subscriptions_response, decode_push_telemetry_response,
    encode_get_telemetry_subscriptions_request, encode_push_telemetry_metrics,
    GetTelemetrySubscriptionsResponse, PushTelemetryRequest, PushTelemetryResponse,
};
use crate::protocol::api_keys::{GET_TELEMETRY_SUBSCRIPTIONS, PUSH_TELEMETRY};
use std::time::{Duration, Instant};

impl GetTelemetrySubscriptionsResponse {
    /// Java `clientInstanceId` (KIP-714). Wire field stays `[u8; 16]`.
    #[must_use]
    pub fn client_instance_id(&self) -> Uuid {
        Uuid::from_bytes(self.client_instance_id)
    }
}

impl PushTelemetryRequest {
    /// Java `clientInstanceId` (KIP-714). Wire field stays `[u8; 16]`.
    #[must_use]
    pub fn client_instance_id(&self) -> Uuid {
        Uuid::from_bytes(self.client_instance_id)
    }
}

pub(crate) async fn fetch_client_instance_id(
    conn: &mut BrokerConn,
    version: i16,
    timeout: Duration,
    known: [u8; 16],
) -> Result<[u8; 16]> {
    let body = conn
        .roundtrip(
            GET_TELEMETRY_SUBSCRIPTIONS,
            version,
            |buf| encode_get_telemetry_subscriptions_request(buf, &known),
            timeout,
        )
        .await?;
    let resp = decode_get_telemetry_subscriptions_response(&mut body.clone())?;
    if resp.error_code != 0 {
        return Err(Error::broker(resp.error_code, "GetTelemetrySubscriptions"));
    }
    Ok(resp.client_instance_id)
}

impl Admin {
    /// Java `clientInstanceId` (KIP-714 GetTelemetrySubscriptions).
    ///
    /// Returns [`Uuid`] (Java `Uuid`). The first call sends a zero UUID; the broker
    /// assigns one. Later calls return the cached id without another round-trip.
    /// Waits up to [`AdminConfig::request_timeout`](crate::admin::AdminConfig::request_timeout).
    pub async fn client_instance_id(&mut self) -> Result<Uuid> {
        let timeout = self.cfg.request_timeout;
        self.client_instance_id_timeout(timeout).await
    }

    /// [`Self::client_instance_id`] with its own timeout (Java
    /// `clientInstanceId(Duration)`).
    ///
    /// `timeout` is the GetTelemetrySubscriptions RPC deadline. Cached after the
    /// first successful call; later calls ignore `timeout`.
    pub async fn client_instance_id_timeout(&mut self, timeout: Duration) -> Result<Uuid> {
        if let Some(id) = self.cached_client_instance_id {
            return Ok(Uuid::from_bytes(id));
        }
        let deadline = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        self.ensure_bootstrap(deadline).await?;
        let version = self.get_telemetry_subscriptions_version.ok_or_else(|| {
            Error::Unsupported("broker does not support GetTelemetrySubscriptions".into())
        })?;
        let id = fetch_client_instance_id(
            &mut self.conn,
            version,
            startup_remaining(deadline)?,
            [0; 16],
        )
        .await?;
        self.cached_client_instance_id = Some(id);
        Ok(Uuid::from_bytes(id))
    }

    /// Get client telemetry subscriptions (GetTelemetrySubscriptions api 71,
    /// KIP-714).
    ///
    /// Any broker can answer. `client_instance_id` is Java `Uuid` ([`Uuid`]) or
    /// `[u8; 16]`.
    pub async fn get_telemetry_subscriptions(
        &mut self,
        client_instance_id: impl Into<[u8; 16]>,
    ) -> Result<GetTelemetrySubscriptionsResponse> {
        let version = self.get_telemetry_subscriptions_version.ok_or_else(|| {
            Error::Unsupported("broker does not support GetTelemetrySubscriptions".into())
        })?;
        let timeout = self.cfg.request_timeout;
        let client_instance_id = client_instance_id.into();
        let body = self
            .roundtrip_bootstrap(
                GET_TELEMETRY_SUBSCRIPTIONS,
                version,
                |buf| encode_get_telemetry_subscriptions_request(buf, &client_instance_id),
                timeout,
            )
            .await?;
        let resp = decode_get_telemetry_subscriptions_response(&mut body.clone())?;
        if resp.error_code != 0 {
            return Err(Error::broker(resp.error_code, "GetTelemetrySubscriptions"));
        }
        Ok(resp)
    }

    /// Push client telemetry metrics (PushTelemetry api 72, KIP-714).
    ///
    /// Any broker can answer. `client_instance_id` is Java `Uuid` ([`Uuid`]) or
    /// `[u8; 16]`.
    pub async fn push_telemetry(
        &mut self,
        client_instance_id: impl Into<[u8; 16]>,
        subscription_id: i32,
        terminating: bool,
        compression_type: i8,
        metrics: &[u8],
    ) -> Result<PushTelemetryResponse> {
        let version = self
            .push_telemetry_version
            .ok_or_else(|| Error::Unsupported("broker does not support PushTelemetry".into()))?;
        let timeout = self.cfg.request_timeout;
        let client_instance_id = client_instance_id.into();
        let body = self
            .roundtrip_bootstrap(
                PUSH_TELEMETRY,
                version,
                |buf| {
                    encode_push_telemetry_metrics(
                        buf,
                        &client_instance_id,
                        subscription_id,
                        terminating,
                        compression_type,
                        metrics,
                    )
                },
                timeout,
            )
            .await?;
        let resp = decode_push_telemetry_response(&mut body.clone())?;
        if resp.error_code != 0 {
            return Err(Error::broker(resp.error_code, "PushTelemetry"));
        }
        Ok(resp)
    }
}
