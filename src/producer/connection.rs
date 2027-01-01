//! Opening, checking and retiring broker connections.

use super::config::ProducerConfig;
use super::coordinator::requests::timeout_remaining;
use super::shared::Shared;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api::{ApiVersionsResponse, ProduceRequest};
use crate::protocol::api_keys::{pick_version, END_TXN, METADATA, PRODUCE};
use std::time::Instant;

/// An open connection and the API versions its broker answered with.
pub(crate) type ProducerHandshake = (BrokerConn, ApiVersionsResponse);

/// The newest version of an API that both sides support.
pub(crate) fn pick(
    versions: &ApiVersionsResponse,
    api_key: i16,
    client_min: i16,
    client_max: i16,
) -> Option<i16> {
    versions
        .api_version(api_key)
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
    if let Some(pv) = pick(versions_resp, PRODUCE, 3, produce_max) {
        conn.set_produce_version(pv);
    }
    crate::protocol::sasl::apply_api_keys(conn, &versions_resp.api_keys);
}

/// Connect to `addr`, negotiate API versions and sign in.
pub(crate) async fn open_conn(
    addr: &str,
    cfg: &ProducerConfig,
    transaction_v2: bool,
    deadline: Instant,
) -> Result<ProducerHandshake> {
    let remaining = timeout_remaining(deadline)?;
    let dial = BrokerConn::connect_tls(
        addr,
        &cfg.client_id,
        cfg.connect_timeout.min(remaining),
        cfg.tls.as_ref(),
    );
    let opened = match within(deadline, dial).await {
        Ok(mut conn) => match handshake(&mut conn, cfg, transaction_v2, deadline).await {
            Ok(versions) => Ok((conn, versions)),
            Err(error) => {
                retire_produce_conn(&mut conn).await;
                Err(error)
            }
        },
        Err(error) => Err(error),
    };
    // Yield so the broker observes a failed socket closing before the error
    // returns. A successful dial keeps the socket and does not wait.
    if opened.is_err() {
        crate::net::settle_closed_socket().await;
    }
    opened
}

async fn handshake(
    conn: &mut BrokerConn,
    cfg: &ProducerConfig,
    transaction_v2: bool,
    deadline: Instant,
) -> Result<ApiVersionsResponse> {
    let remaining = timeout_remaining(deadline)?;
    let versions = within(
        deadline,
        crate::protocol::api::negotiate_api_versions(conn, remaining),
    )
    .await?;
    configure_produce_conn(conn, &versions, cfg, transaction_v2);
    let remaining = timeout_remaining(deadline)?;
    let sign_in = crate::protocol::sasl::authenticate(
        conn,
        cfg.sasl_plain.as_ref(),
        cfg.sasl_scram.as_ref(),
        cfg.sasl_scram_sha512.as_ref(),
        cfg.sasl_oauthbearer.as_deref(),
        cfg.sasl_oauthbearer_oidc.as_ref(),
        remaining,
    );
    within(deadline, sign_in).await?;
    Ok(versions)
}

/// Run one connection step, failing with a timeout at `deadline`.
async fn within<T>(
    deadline: Instant,
    step: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    tokio::time::timeout(timeout_remaining(deadline)?, step)
        .await
        .map_err(|_| Error::Timeout)?
}

pub(crate) async fn open_produce_socket(shared: &Shared, addr: &str) -> Result<BrokerConn> {
    let deadline = Instant::now()
        .checked_add(shared.cfg.request_timeout)
        .ok_or(Error::Timeout)?;
    let (conn, _) = open_conn(addr, &shared.cfg, shared.versions.transaction_v2, deadline).await?;
    Ok(conn)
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
