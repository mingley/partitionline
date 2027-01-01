//! Opening, checking and retiring broker connections.

use super::config::ProducerConfig;
use super::coordinator::requests::timeout_remaining;
use super::coordinator::ProducerHandshake;
use super::shared::Shared;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api::{ApiVersion, ApiVersionsResponse, ProduceRequest};
use crate::protocol::api_keys::{pick_version, END_TXN, METADATA, PRODUCE};
use std::collections::HashMap;
use std::time::Instant;

pub(crate) fn pick(
    versions: &HashMap<i16, ApiVersion>,
    api_key: i16,
    client_min: i16,
    client_max: i16,
) -> Option<i16> {
    versions
        .get(&api_key)
        .and_then(|v| pick_version(v.min_version, v.max_version, client_min, client_max))
}

fn configure_produce_conn(
    conn: &mut BrokerConn,
    versions_resp: &ApiVersionsResponse,
    cfg: &ProducerConfig,
    transaction_v2: bool,
) {
    // Topic identity requires Metadata10+, and transactionV1 must retain the
    // v11 ceiling: v12/13 imply transactionV2 on the partition leader.
    // A supported EndTxn range alone does not enable the finalized feature.
    let mut produce_max = if versions_resp
        .api_version(METADATA)
        .is_some_and(|v| v.max_version >= 10)
    {
        13
    } else {
        12
    };
    if cfg.transactional_id.is_some()
        && (!transaction_v2
            || versions_resp
                .api_version(END_TXN)
                .is_none_or(|v| v.max_version < 5))
    {
        produce_max = ProduceRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2;
    }
    if let Some(pv) = versions_resp
        .api_version(PRODUCE)
        .and_then(|v| pick_version(v.min_version, v.max_version, 3, produce_max))
    {
        conn.set_produce_version(pv);
    }
    crate::protocol::sasl::apply_api_keys(conn, &versions_resp.api_keys);
}

pub(crate) async fn open_idle_replacement(
    addr: &str,
    cfg: &ProducerConfig,
    _keys: &[ApiVersion],
    transaction_v2: bool,
    deadline: Instant,
) -> Result<(BrokerConn, ApiVersionsResponse)> {
    let opened = async {
        let remaining = timeout_remaining(deadline)?;
        let mut conn = tokio::time::timeout(
            remaining,
            BrokerConn::connect_tls(
                addr,
                &cfg.client_id,
                cfg.connect_timeout.min(remaining),
                cfg.tls.as_ref(),
            ),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        let remaining = timeout_remaining(deadline)?;
        let versions_resp = tokio::time::timeout(
            remaining,
            crate::protocol::api::negotiate_api_versions(&mut conn, remaining),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        configure_produce_conn(&mut conn, &versions_resp, cfg, transaction_v2);
        let remaining = timeout_remaining(deadline)?;
        tokio::time::timeout(
            remaining,
            crate::protocol::sasl::authenticate(
                &mut conn,
                cfg.sasl_plain.as_ref(),
                cfg.sasl_scram.as_ref(),
                cfg.sasl_scram_sha512.as_ref(),
                cfg.sasl_oauthbearer.as_deref(),
                cfg.sasl_oauthbearer_oidc.as_ref(),
                remaining,
            ),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        Ok((conn, versions_resp))
    }
    .await;
    // A failed replacement drops its socket in this call. Yield so the broker
    // observes that close before the error returns.
    if opened.is_err() {
        crate::net::settle_closed_socket().await;
    }
    opened
}

pub(crate) async fn open_conn_with_known_versions(
    addr: &str,
    cfg: &ProducerConfig,
    transaction_v2: bool,
    _keys: &[ApiVersion],
) -> Result<(BrokerConn, ApiVersionsResponse)> {
    // A broker can be upgraded or replaced at the same address. Cached API
    // ranges describe the old connection and cannot qualify this new socket.
    open_conn_with_versions(addr, cfg, transaction_v2).await
}

pub(crate) async fn open_produce_socket(shared: &Shared, addr: &str) -> Result<BrokerConn> {
    let (conn, versions) =
        open_conn_with_versions(addr, &shared.cfg, shared.transaction_v2).await?;
    let _stored = shared
        .produce_keys
        .lock()
        .insert(addr.to_string(), versions.api_keys);
    Ok(conn)
}

pub(crate) async fn open_conn_with_versions(
    addr: &str,
    cfg: &ProducerConfig,
    transaction_v2: bool,
) -> Result<(BrokerConn, ApiVersionsResponse)> {
    let opened = async {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        let remaining = timeout_remaining(deadline)?;
        let mut conn = tokio::time::timeout(
            remaining,
            BrokerConn::connect_tls(
                addr,
                &cfg.client_id,
                cfg.connect_timeout.min(remaining),
                cfg.tls.as_ref(),
            ),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        let remaining = timeout_remaining(deadline)?;
        let versions_resp = tokio::time::timeout(
            remaining,
            crate::protocol::api::negotiate_api_versions(&mut conn, remaining),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        configure_produce_conn(&mut conn, &versions_resp, cfg, transaction_v2);
        let remaining = timeout_remaining(deadline)?;
        tokio::time::timeout(
            remaining,
            crate::protocol::sasl::authenticate(
                &mut conn,
                cfg.sasl_plain.as_ref(),
                cfg.sasl_scram.as_ref(),
                cfg.sasl_scram_sha512.as_ref(),
                cfg.sasl_oauthbearer.as_deref(),
                cfg.sasl_oauthbearer_oidc.as_ref(),
                remaining,
            ),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        Ok((conn, versions_resp))
    }
    .await;
    // A failed handshake drops its socket in this call. Yield so the broker
    // observes that close before the error returns. A successful dial keeps
    // the socket and does not wait.
    if opened.is_err() {
        crate::net::settle_closed_socket().await;
    }
    opened
}

pub(crate) fn remembered_produce_keys(shared: &Shared, addr: &str) -> Option<Vec<ApiVersion>> {
    shared.produce_keys.lock().get(addr).cloned()
}

pub(crate) fn remember_produce_keys(shared: &Shared, addr: &str, keys: &[ApiVersion]) {
    if keys.is_empty() {
        return;
    }
    let mut known = shared.produce_keys.lock();
    let _stored = known.insert(addr.to_string(), keys.to_vec());
}

/// One idle poll. A queued response leaves the socket connected.
///
/// Returns true when the caller should wait before looking again. A close
/// shuts the socket down. The poll does not wait: the metadata lock has to
/// be free for a refresh.
pub(crate) async fn idle_socket_quiet(conn: &mut BrokerConn) -> bool {
    if conn.is_closed() {
        conn.release_if_closed().await;
        return false;
    }
    let left = tokio::select! {
        biased;
        result = conn.inbound_ready() => result.is_err() || conn.is_closed(),
        () = std::future::ready(()) => false,
    };
    if !left {
        return true;
    }
    if !conn.is_closed() {
        conn.close();
    }
    conn.release_if_closed().await;
    false
}

/// Whether a produce socket failed in a way a new connection can fix.
///
/// The idle watch can see a disconnect before the worker does. The worker then
/// finds its own connection closed instead of reading the I/O error.
pub(crate) fn lost_connection(error: &Error) -> bool {
    error.is_retriable() || matches!(error, Error::Closed)
}

/// Watch a produce socket during linger.
///
/// With requests in flight, the next response byte should be read. With
/// nothing in flight, only a close ends the wait. A queued response must
/// not replace a live broker before the batch is due.
pub(crate) async fn linger_socket_left(conn: &mut BrokerConn, in_flight: bool) -> Result<()> {
    if in_flight {
        conn.inbound_ready().await
    } else {
        conn.peer_left().await
    }
}

/// Shut a produce socket down before another connection replaces it.
///
/// Assignment drops the previous connection. The idle watch is aborted with
/// that drop, so the broker stays in its read until the watch is scheduled.
pub(crate) async fn retire_produce_conn(current: &mut BrokerConn) {
    current.close();
    current.release_if_closed().await;
}

/// Shut a coordinator socket down before another connection replaces it.
///
/// Dropping the connection aborts its idle watch, so the broker stays in its
/// read until that watch is scheduled.
pub(crate) async fn retire_owned_conn(mut conn: BrokerConn) {
    retire_produce_conn(&mut conn).await;
}

pub(crate) async fn retire_ready_handshakes(ready: &mut [Option<Result<ProducerHandshake>>]) {
    for slot in ready {
        if let Some(Ok((conn, _))) = slot.take() {
            retire_owned_conn(conn).await;
        }
    }
}

#[cfg(test)]
mod tests;
