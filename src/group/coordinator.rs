//! Finding, dialing and replacing the group coordinator.

use super::versions::{
    coordinator_error, spoken_consumer_group_heartbeat, spoken_heartbeat, spoken_join_group,
    spoken_leave_group, spoken_sync_group,
};
use super::MAX_COORDINATOR_STARTUP_ATTEMPTS;
use crate::consumer::{Consumer, ConsumerConfig};
use crate::error;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::net::{deadline_after, time_left};
use crate::protocol::api::ApiVersionsResponse;
use crate::protocol::api_keys::{
    pick_version, CONSUMER_GROUP_HEARTBEAT, FIND_COORDINATOR, HEARTBEAT, JOIN_GROUP, LEAVE_GROUP,
    OFFSET_COMMIT, OFFSET_FETCH, SHARE_GROUP_HEARTBEAT, SYNC_GROUP,
};
use crate::protocol::group::{
    decode_find_coordinator_response, encode_find_coordinator_request_typed, COORDINATOR_GROUP,
};
use crate::protocol::sasl;
use bytes::{Bytes, BytesMut};
use std::time::{Duration, Instant};

// Preserve error categories while identifying a malformed response without
// retaining broker addresses, group identities, or wire payloads.
pub(super) fn group_decode_context(error: Error, api: &str, version: i16, length: usize) -> Error {
    match error {
        Error::Protocol(message) => Error::protocol(format!(
            "{api} v{version} response ({length} bytes): {message}"
        )),
        other => other,
    }
}

pub(super) fn peek_error_code(body: &[u8]) -> Option<i16> {
    if body.len() >= 6 {
        let b4 = *body.get(4)?;
        let b5 = *body.get(5)?;
        Some(i16::from_be_bytes([b4, b5]))
    } else if body.len() >= 2 {
        let b0 = *body.first()?;
        let b1 = *body.get(1)?;
        Some(i16::from_be_bytes([b0, b1]))
    } else {
        None
    }
}

/// Race coordinator handshakes and return once the losers have stopped.
///
/// A later join continues with group RPCs, which hides a handshake that was
/// only aborted.
#[doc(hidden)]
pub async fn test_race_coordinator(cfg: &ConsumerConfig, group_id: &str) -> Result<()> {
    let _conn = discover_coord(cfg, group_id).await?;
    Ok(())
}

pub(crate) async fn discover_coord(cfg: &ConsumerConfig, group_id: &str) -> Result<BrokerConn> {
    let deadline = deadline_after(cfg.request_timeout)?;
    discover_coord_within(cfg, group_id, deadline).await
}

type MemberCoordinatorConnection = (Consumer, Result<BrokerConn>);

/// Find a coordinator using only the time still left on `deadline`.
/// Open the member socket and find the group coordinator together.
///
/// The member dial is required first when both fail. A coordinator error is
/// returned only after the member socket has connected.
pub(crate) fn connect_member_and_coordinator<'a>(
    cfg: &'a ConsumerConfig,
    group_id: &'a str,
    topics: &'a [String],
    prefetch_all: bool,
    deadline: Instant,
) -> impl std::future::Future<Output = Result<MemberCoordinatorConnection>> + Send + 'a {
    Box::pin(async move {
        let started = async {
    let member = Consumer::connect_within(cfg.clone(), deadline);
    let coordinator = async move {
        discover_coord_within(cfg, group_id, deadline)
            .await
    };
    tokio::pin!(member);
    tokio::pin!(coordinator);
    let mut opened_member = None;
    let mut opened_coordinator = None;
    let mut coordinator_error = None;
    loop {
        if opened_member.is_some() {
            break;
        }
        tokio::select! {
            biased;
            result = &mut member, if opened_member.is_none() => {
                opened_member = Some(result?);
            }
            result = &mut coordinator, if opened_coordinator.is_none() && coordinator_error.is_none() => {
                match result {
                    Ok(coord) => opened_coordinator = Some(coord),
                    Err(error) => coordinator_error = Some(error),
                }
            }
        }
    }
    let mut consumer = opened_member.ok_or_else(|| Error::protocol("member connection"))?;
    if !topics.is_empty() || prefetch_all {
        let timeout = time_left(deadline)?;
        let refresh = if topics.is_empty() {
            consumer.refresh_metadata_timeout(None, timeout)
        } else {
            consumer.refresh_metadata_timeout(Some(topics), timeout)
        };
        tokio::pin!(refresh);
        let mut metadata = None;
        loop {
            if metadata.is_some() && (opened_coordinator.is_some() || coordinator_error.is_some()) {
                break;
            }
            tokio::select! {
                biased;
                result = &mut refresh, if metadata.is_none() => {
                    metadata = Some(result);
                }
                result = &mut coordinator, if opened_coordinator.is_none() && coordinator_error.is_none() => {
                    match result {
                        Ok(coord) => opened_coordinator = Some(coord),
                        Err(error) => coordinator_error = Some(error),
                    }
                }
            }
        }
        if coordinator_error.is_none() {
            metadata.ok_or_else(|| Error::protocol("member metadata"))??;
        }
    } else {
        loop {
            if opened_coordinator.is_some() || coordinator_error.is_some() {
                break;
            }
            tokio::select! {
                biased;
                result = &mut coordinator, if opened_coordinator.is_none() && coordinator_error.is_none() => {
                    match result {
                        Ok(coord) => opened_coordinator = Some(coord),
                        Err(error) => coordinator_error = Some(error),
                    }
                }
            }
        }
    }
    if let Some(error) = coordinator_error {
        return Ok((consumer, Err(error)));
    }
    Ok((
        consumer,
        Ok(opened_coordinator.ok_or_else(|| Error::protocol("coordinator connection"))?),
    ))
    }
    .await;
        crate::net::settle_closed_socket().await;
        started
    })
}

/// Wait until the coordinator closes `conn`.
///
/// A response that is already buffered does not finish this wait. The
/// heartbeat interval stays armed beside it and reads those bytes. The wait
/// ends when the peer later closes, after the idle watch has shut the
/// socket down.
pub(crate) async fn coordinator_lost(conn: &mut Option<BrokerConn>) -> bool {
    let Some(current) = conn.as_mut() else {
        return std::future::pending::<bool>().await;
    };
    if !current.has_queued_response() {
        match current.inbound_ready().await {
            Err(_) => return true,
            Ok(()) if current.is_closed() => return true,
            Ok(()) => {}
        }
    }
    current.wait_until_closed().await;
    true
}

pub(super) async fn retire_group_conn(conn: &mut Option<BrokerConn>) {
    if let Some(mut current) = conn.take() {
        current.close();
        current.release_if_closed().await;
    }
}

/// Shut a lookup socket down before another connection replaces it.
///
/// Dropping the connection aborts its idle watch, so the broker stays in its
/// read until that watch is scheduled.
pub(super) async fn retire_lookup_conn(mut conn: BrokerConn) {
    conn.close();
    conn.release_if_closed().await;
}

/// Reconnect an idle coordinator while its address is checked again.
///
/// The first connection uses a normal lookup. An idle socket keeps its
/// address, which is dialed during that lookup.
pub(super) async fn reopen_idle_coordinator(
    conn: &mut Option<BrokerConn>,
    cfg: &ConsumerConfig,
    group_id: &str,
    deadline: Instant,
) {
    let idle = conn
        .as_ref()
        .filter(|conn| conn.idle_expired(cfg.connections_max_idle))
        .map(|conn| conn.addr().to_string());
    if let Some(previous) = idle {
        retire_group_conn(conn).await;
        *conn = Box::pin(rediscover_coord(cfg, group_id, &previous))
            .await
            .ok();
    } else if conn.is_none() {
        *conn = discover_coord_within(cfg, group_id, deadline).await.ok();
    }
}

/// Find and open the group coordinator, retrying until `deadline`.
pub(crate) async fn discover_coord_within(
    cfg: &ConsumerConfig,
    group_id: &str,
    deadline: Instant,
) -> Result<BrokerConn> {
    let discovered = async {
        if cfg.bootstrap.len() > 16 || group_id.len() > i16::MAX as usize {
            return Err(Error::protocol(
                "bootstrap/group key exceeds discovery limit",
            ));
        }
        let mut attempt = 0u32;
        loop {
            if attempt >= MAX_COORDINATOR_STARTUP_ATTEMPTS {
                return Err(Error::protocol("coordinator discovery retry limit"));
            }
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let result = discover_coord_once(cfg, group_id, deadline).await;
            match result {
                Err(error)
                    if matches!(error, Error::Io(_) | Error::Timeout)
                        || error
                            .broker_code()
                            .is_some_and(error::coordinator_retriable) =>
                {
                    crate::config::sleep_retry_backoff(
                        cfg.retry_backoff.max(Duration::from_millis(1)),
                        cfg.retry_backoff_max.max(Duration::from_millis(1)),
                        attempt,
                        deadline,
                    )
                    .await;
                    attempt = attempt.saturating_add(1);
                }
                result => return result,
            }
        }
    }
    .await;
    crate::net::settle_closed_socket().await;
    discovered
}

async fn discover_coord_once(
    cfg: &ConsumerConfig,
    group_id: &str,
    deadline: Instant,
) -> Result<BrokerConn> {
    let deadline = crate::net::Deadline::from_std(deadline);
    match cfg.bootstrap.as_slice() {
        [] => Err(Error::protocol("find coordinator failed")),
        [addr] => {
            let hop = open_coord(&bounded_coord_config(cfg, deadline)?, addr).await?;
            coordinator_through(cfg, hop, group_id, deadline, &mut []).await
        }
        _ => discover_coord_raced(cfg, group_id, deadline).await,
    }
}

async fn finish_aborted_group_handshakes(
    mut set: tokio::task::JoinSet<(usize, Result<BrokerConn>)>,
) {
    set.abort_all();
    let mut extra = 0u32;
    while !set.is_empty() {
        tokio::select! {
            biased;
            joined = set.join_next() => {
                let Some(joined) = joined else {
                    break;
                };
                if let Ok((_, Ok(conn))) = joined {
                    retire_lookup_conn(conn).await;
                }
            }
            () = tokio::task::yield_now() => {
                extra = extra.saturating_add(1);
                if extra >= 8 {
                    break;
                }
            }
        }
    }
    // A cancelled group handshake drops its socket when the task is polled.
    // The idle watch then has to run before that broker sees the close.
    crate::net::settle_closed_socket().await;
}

/// Dial every bootstrap server at once and ask them in order as they open.
async fn discover_coord_raced(
    cfg: &ConsumerConfig,
    group_id: &str,
    deadline: crate::net::Deadline,
) -> Result<BrokerConn> {
    let mut inflight = tokio::task::JoinSet::new();
    for (index, addr) in cfg.bootstrap.iter().enumerate() {
        let bounded = bounded_coord_config(cfg, deadline)?;
        let addr = addr.clone();
        let _ = inflight.spawn(async move { (index, open_coord(&bounded, &addr).await) });
    }
    let mut ready = Vec::new();
    ready.resize_with(inflight.len(), || None);
    let found = ask_opened_servers(cfg, group_id, deadline, &mut inflight, &mut ready).await;
    for conn in ready.into_iter().flatten().flatten() {
        retire_lookup_conn(conn).await;
    }
    finish_aborted_group_handshakes(inflight).await;
    found
}

async fn ask_opened_servers(
    cfg: &ConsumerConfig,
    group_id: &str,
    deadline: crate::net::Deadline,
    inflight: &mut tokio::task::JoinSet<(usize, Result<BrokerConn>)>,
    ready: &mut [Option<Result<BrokerConn>>],
) -> Result<BrokerConn> {
    let mut last = Error::protocol("find coordinator failed");
    while !inflight.is_empty() {
        let mut joined = tokio::time::timeout_at(deadline.target(), inflight.join_next())
            .await
            .map_err(|_| Error::Timeout)?;
        // A fast terminal error on an earlier bootstrap must be observed
        // before a later broker is asked. Handshakes that finish together
        // are gathered before that choice.
        let gather_end = tokio::time::Instant::now() + Duration::from_millis(5);
        while let Some(done) = joined {
            if let Ok((index, opened)) = done {
                if let Some(slot) = ready.get_mut(index) {
                    *slot = Some(opened);
                }
            }
            joined = tokio::time::timeout_at(gather_end, inflight.join_next())
                .await
                .unwrap_or(None);
        }
        for index in 0..ready.len() {
            match ready.get_mut(index).and_then(Option::take) {
                None => {}
                Some(Err(error)) => last = error,
                Some(Ok(hop)) => {
                    match coordinator_through(cfg, hop, group_id, deadline, ready).await {
                        Err(error)
                            if error.broker_code().is_none_or(error::coordinator_retriable) =>
                        {
                            last = error;
                        }
                        answered => return answered,
                    }
                }
            }
        }
    }
    deadline.check_expired()?;
    Err(last)
}

/// Ask `hop` for the coordinator and return a connection to it: `hop`
/// itself, one of the `ready` connections, or a new one.
async fn coordinator_through(
    cfg: &ConsumerConfig,
    mut hop: BrokerConn,
    group_id: &str,
    deadline: crate::net::Deadline,
    ready: &mut [Option<Result<BrokerConn>>],
) -> Result<BrokerConn> {
    let found = match coordinator_address_of(&mut hop, group_id, deadline).await {
        Ok(addr) if addr == hop.addr() => return Ok(hop),
        Ok(addr) => match take_ready_handshake(ready, &addr) {
            Some(conn) => Ok(conn),
            None => match bounded_coord_config(cfg, deadline) {
                Ok(bounded) => open_coord(&bounded, &addr).await,
                Err(error) => Err(error),
            },
        },
        Err(error) => Err(error),
    };
    retire_lookup_conn(hop).await;
    found
}

/// Take a bootstrap handshake whose address is already the coordinator.
fn take_ready_handshake(
    ready: &mut [Option<Result<BrokerConn>>],
    addr: &str,
) -> Option<BrokerConn> {
    let index = ready.iter().position(|slot| {
        slot.as_ref()
            .and_then(|result| result.as_ref().ok())
            .is_some_and(|conn| conn.addr() == addr)
    })?;
    ready.get_mut(index)?.take()?.ok()
}

/// The versions a coordinator connection negotiated.
struct CoordVersions {
    offset_commit_range: Option<(i16, i16)>,
    offset_fetch_range: Option<(i16, i16)>,
    offset_commit: i16,
    offset_fetch: i16,
    heartbeat: i16,
    sync_group: i16,
    join_group: i16,
    leave_group: i16,
    consumer_group_heartbeat: i16,
    share_group_heartbeat: i16,
    sasl_handshake: i16,
    sasl_authenticate: i16,
    find_coordinator: i16,
}

impl CoordVersions {
    fn of(conn: &BrokerConn) -> Self {
        Self {
            offset_commit_range: conn.offset_commit_range,
            offset_fetch_range: conn.offset_fetch_range,
            offset_commit: conn.offset_commit_version,
            offset_fetch: conn.offset_fetch_version,
            heartbeat: conn.heartbeat_version,
            sync_group: conn.sync_group_version,
            join_group: conn.join_group_version,
            leave_group: conn.leave_group_version,
            consumer_group_heartbeat: conn.consumer_group_heartbeat_version,
            share_group_heartbeat: conn.share_group_heartbeat_version,
            sasl_handshake: conn.sasl_handshake_version,
            sasl_authenticate: conn.sasl_authenticate_version,
            find_coordinator: conn.find_coordinator_version,
        }
    }

    fn apply(&self, conn: &mut BrokerConn) {
        conn.offset_commit_range = self.offset_commit_range;
        conn.offset_fetch_range = self.offset_fetch_range;
        conn.offset_commit_version = self.offset_commit;
        conn.offset_fetch_version = self.offset_fetch;
        conn.heartbeat_version = self.heartbeat;
        conn.sync_group_version = self.sync_group;
        conn.join_group_version = self.join_group;
        conn.leave_group_version = self.leave_group;
        conn.consumer_group_heartbeat_version = self.consumer_group_heartbeat;
        conn.share_group_heartbeat_version = self.share_group_heartbeat;
        conn.sasl_handshake_version = self.sasl_handshake;
        conn.sasl_authenticate_version = self.sasl_authenticate;
        conn.find_coordinator_version = self.find_coordinator;
    }
}

/// Owns a newly opened coordinator until negotiation and authentication finish.
/// A canceled handshake must not leave a partially initialized socket reusable.
struct PendingCoordinatorReplacement<'a> {
    conn: &'a mut BrokerConn,
    previous: CoordVersions,
    ready: bool,
}

impl Drop for PendingCoordinatorReplacement<'_> {
    fn drop(&mut self) {
        if !self.ready {
            self.previous.apply(self.conn);
            self.conn.clear_sasl_session();
            let _retired = self.conn.try_retire_physical();
        }
    }
}

/// Retire the old coordinator before opening and negotiating its replacement.
/// On failure or cancellation, the slot remains closed and can be retried.
pub(super) async fn replace_known_coord(
    coord: &mut BrokerConn,
    cfg: &ConsumerConfig,
    deadline: crate::net::Deadline,
) -> Result<()> {
    let previous = CoordVersions::of(coord);
    let addr = coord.addr().to_string();
    coord.clear_sasl_session();
    coord.retire_physical_deadline(deadline).await?;
    let remaining = deadline.remaining()?;
    let replacement = tokio::time::timeout_at(
        deadline.target(),
        BrokerConn::connect_tls(
            &addr,
            &cfg.client_id,
            cfg.connect_timeout.min(remaining),
            cfg.tls.as_ref(),
        ),
    )
    .await
    .map_err(|_| Error::Timeout)??;

    // Install the new socket before the first handshake await. The guard owns
    // cleanup if this future is dropped while ApiVersions or SASL is pending.
    *coord = replacement;
    let mut pending = PendingCoordinatorReplacement {
        conn: coord,
        previous,
        ready: false,
    };
    pending.previous.apply(pending.conn);
    let remaining = deadline.remaining()?;
    let response = tokio::time::timeout_at(
        deadline.target(),
        crate::protocol::api::negotiate_api_versions(pending.conn, remaining),
    )
    .await
    .map_err(|_| Error::Timeout)??;
    deadline.check_expired()?;
    stamp_coord_versions(pending.conn, &response)?;
    authenticate_coord(pending.conn, cfg, deadline).await?;
    deadline.check_expired()?;
    pending.ready = true;
    Ok(())
}

/// Find the coordinator again and replace `coord` if it moved.
///
/// An open connection to a bootstrap server answers the lookup itself. Any
/// other lookup dials again.
pub(super) async fn refresh_coord(
    coord: &mut BrokerConn,
    cfg: &ConsumerConfig,
    group_id: &str,
    deadline: crate::net::Deadline,
) -> Result<()> {
    let usable = !coord.is_closed()
        && coord.find_coordinator_version >= 0
        && cfg.bootstrap.iter().any(|addr| addr == coord.addr());
    let mut replacement = None;
    if usable {
        let attempt = async {
            let addr = coordinator_address_of(coord, group_id, deadline).await?;
            if addr == coord.addr() {
                return Ok(None);
            }
            let bounded = bounded_coord_config(cfg, deadline)?;
            open_coord(&bounded, &addr).await.map(Some)
        }
        .await;
        match attempt {
            Ok(None) => return Ok(()),
            Ok(moved) => replacement = moved,
            Err(error) if rediscovery_retryable(&error, cfg.bootstrap.len() > 1) => {}
            Err(error) => return Err(error),
        }
    }
    let replacement = match replacement {
        Some(conn) => conn,
        None => {
            let bounded = bounded_coord_config(cfg, deadline)?;
            Box::pin(rediscover_coord(&bounded, group_id, coord.addr())).await?
        }
    };
    retire_lookup_conn(std::mem::replace(coord, replacement)).await;
    Ok(())
}

fn rediscovery_retryable(error: &Error, multiple_bootstraps: bool) -> bool {
    match error {
        Error::Broker { code, .. } => crate::error::coordinator_retriable(*code),
        Error::Io(_) | Error::Timeout | Error::Closed => true,
        // Raced discovery already tries the remaining bootstraps for other
        // non-broker failures, including malformed and unsupported responses.
        _ => multiple_bootstraps,
    }
}

/// Find the coordinator again while the previous address is dialed.
///
/// A coordinator that stays put reuses that handshake. A moved coordinator
/// is dialed after the lookup.
pub(crate) async fn rediscover_coord(
    cfg: &ConsumerConfig,
    group_id: &str,
    previous: &str,
) -> Result<BrokerConn> {
    let deadline = deadline_after(cfg.request_timeout)?;
    let bound = crate::net::Deadline::from_std(deadline);
    let bounded = bounded_coord_config(cfg, bound)?;
    let bootstrap = match cfg.bootstrap.as_slice() {
        [bootstrap] if bootstrap != previous => bootstrap,
        // The lookup itself dials the previous address, or races several
        // bootstrap servers.
        _ => {
            let found = Box::pin(discover_coord_once(&bounded, group_id, deadline)).await;
            crate::net::settle_closed_socket().await;
            return found;
        }
    };
    // The lookup has to finish, including a broker error, before this
    // returns, and an unused socket has to be gone by then.
    let found = async {
        let lookup = locate_coordinator(&bounded, bootstrap, group_id, bound);
        let dial = open_coord(&bounded, previous);
        tokio::pin!(lookup);
        tokio::pin!(dial);
        let mut dialed = None;
        let located = loop {
            tokio::select! {
                biased;
                located = &mut lookup => break located,
                opened = &mut dial, if dialed.is_none() => dialed = Some(opened),
            }
        };
        let (addr, hop) = match located {
            Ok(located) => located,
            Err(error) => {
                retire_dialed(dialed).await;
                return Err(error);
            }
        };
        if addr == hop.addr() {
            retire_dialed(dialed).await;
            return Ok(hop);
        }
        retire_lookup_conn(hop).await;
        let opened = if addr == previous {
            match dialed {
                Some(opened) => opened,
                None => dial.await,
            }
        } else {
            retire_dialed(dialed).await;
            open_coord(&bounded_coord_config(cfg, bound)?, &addr).await
        };
        opened
    }
    .await;
    crate::net::settle_closed_socket().await;
    found
}

async fn retire_dialed(dialed: Option<Result<BrokerConn>>) {
    if let Some(Ok(conn)) = dialed {
        retire_lookup_conn(conn).await;
    }
}

/// Ask `bootstrap` for the coordinator's address. The connection that
/// answered is returned too, because that broker may be the coordinator.
async fn locate_coordinator(
    cfg: &ConsumerConfig,
    bootstrap: &str,
    group_id: &str,
    deadline: crate::net::Deadline,
) -> Result<(String, BrokerConn)> {
    let mut hop = open_coord(cfg, bootstrap).await?;
    match coordinator_address_of(&mut hop, group_id, deadline).await {
        Ok(addr) => Ok((addr, hop)),
        Err(error) => {
            retire_lookup_conn(hop).await;
            Err(error)
        }
    }
}

pub(super) async fn coordinator_address_of(
    hop: &mut BrokerConn,
    group_id: &str,
    deadline: crate::net::Deadline,
) -> Result<String> {
    let version = hop.find_coordinator_version;
    let body = hop
        .roundtrip_deadline(
            FIND_COORDINATOR,
            version,
            |buf| encode_find_coordinator_request_typed(buf, version, group_id, COORDINATOR_GROUP),
            deadline,
        )
        .await?;
    let (err, _node, host, port) = decode_find_coordinator_response(&mut body.clone(), version)
        .map_err(|e| group_decode_context(e, "FindCoordinator", version, body.len()))?;
    if err != 0 {
        return Err(Error::broker(err, "FindCoordinator"));
    }
    crate::cluster::dial_address(&host, port)
        .ok_or_else(|| Error::protocol("invalid coordinator address"))
}

fn stamp_coord_versions(conn: &mut BrokerConn, resp: &ApiVersionsResponse) -> Result<()> {
    let version = resp
        .api_version(FIND_COORDINATOR)
        .and_then(|v| pick_version(v.min_version, v.max_version, 0, 6))
        .ok_or_else(|| Error::Unsupported("broker does not support FindCoordinator v0-6".into()))?;
    conn.offset_commit_range = resp
        .api_version(OFFSET_COMMIT)
        .map(|v| (v.min_version, v.max_version));
    conn.offset_fetch_range = resp
        .api_version(OFFSET_FETCH)
        .map(|v| (v.min_version, v.max_version));
    conn.offset_commit_version = resp
        .api_version(OFFSET_COMMIT)
        .and_then(|v| pick_version(v.min_version, v.max_version, 2, 10))
        .unwrap_or(0);
    conn.offset_fetch_version = resp
        .api_version(OFFSET_FETCH)
        .and_then(|v| pick_version(v.min_version, v.max_version, 1, 10))
        .unwrap_or(0);
    conn.heartbeat_version = resp
        .api_version(HEARTBEAT)
        .and_then(|v| pick_version(v.min_version, v.max_version, 0, 4))
        .unwrap_or(-1);
    conn.sync_group_version = resp
        .api_version(SYNC_GROUP)
        .and_then(|v| pick_version(v.min_version, v.max_version, 0, 5))
        .unwrap_or(-1);
    conn.join_group_version = resp
        .api_version(JOIN_GROUP)
        .and_then(|v| pick_version(v.min_version, v.max_version, 2, 9))
        .unwrap_or(0);
    conn.leave_group_version = resp
        .api_version(LEAVE_GROUP)
        .and_then(|v| pick_version(v.min_version, v.max_version, 0, 5))
        .unwrap_or(-1);
    conn.consumer_group_heartbeat_version = resp
        .api_version(CONSUMER_GROUP_HEARTBEAT)
        .and_then(|v| pick_version(v.min_version, v.max_version, 0, 1))
        .unwrap_or(-1);
    conn.share_group_heartbeat_version = resp
        .api_version(SHARE_GROUP_HEARTBEAT)
        .and_then(|v| pick_version(v.min_version, v.max_version, 0, 1))
        .unwrap_or(-1);
    conn.find_coordinator_version = version;
    sasl::apply_api_keys(conn, &resp.api_keys);
    Ok(())
}

async fn open_coord_socket(
    cfg: &ConsumerConfig,
    addr: &str,
) -> Result<(BrokerConn, crate::net::Deadline)> {
    let deadline = deadline_after(cfg.request_timeout)?;
    let bound = crate::net::Deadline::from_std(deadline);
    let remaining = bound.remaining()?;
    let conn = tokio::time::timeout(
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
    Ok((conn, bound))
}

async fn authenticate_coord(
    conn: &mut BrokerConn,
    cfg: &ConsumerConfig,
    bound: crate::net::Deadline,
) -> Result<()> {
    let remaining = bound.remaining()?;
    tokio::time::timeout(
        remaining,
        sasl::authenticate(
            conn,
            cfg.sasl_plain.as_ref(),
            cfg.sasl_scram.as_ref(),
            cfg.sasl_scram_sha512.as_ref(),
            cfg.sasl_oauthbearer.as_deref(),
            cfg.sasl_oauthbearer_oidc.as_ref(),
            remaining,
        ),
    )
    .await
    .map_err(|_| Error::Timeout)?
}

/// Dial `addr`, negotiate versions and authenticate.
pub(crate) async fn open_coord(cfg: &ConsumerConfig, addr: &str) -> Result<BrokerConn> {
    let opened = async {
        let (mut conn, bound) = open_coord_socket(cfg, addr).await?;
        let remaining = bound.remaining()?;
        let resp = tokio::time::timeout(
            remaining,
            crate::protocol::api::negotiate_api_versions(&mut conn, remaining),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        stamp_coord_versions(&mut conn, &resp)?;
        authenticate_coord(&mut conn, cfg, bound).await?;
        Ok(conn)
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

/// Send a group request to the coordinator.
///
/// A lost connection is reopened once. If the response says the coordinator
/// moved, it is looked up again and asked once more. One deadline covers all
/// of it.
pub(crate) fn coord_roundtrip<'a, F>(
    coord: &'a mut BrokerConn,
    cfg: &'a ConsumerConfig,
    group_id: &'a str,
    api_key: i16,
    mut encode_body: F,
    request_timeout: Duration,
) -> impl std::future::Future<Output = Result<(i16, Bytes)>> + Send + 'a
where
    F: FnMut(i16, &mut BytesMut) -> Result<()> + Send + 'a,
{
    Box::pin(async move {
        let deadline = crate::net::Deadline::from_std(deadline_after(request_timeout)?);
        if coord.idle_expired(cfg.connections_max_idle) {
            replace_known_coord(coord, cfg, deadline).await?;
        }
        let mut version = negotiated_coord_version(coord, api_key)?;
        let mut body = match coord
            .roundtrip_deadline(api_key, version, |buf| encode_body(version, buf), deadline)
            .await
        {
            Err(e) if e.is_retriable() || matches!(e, Error::Closed) => {
                replace_known_coord(coord, cfg, deadline).await?;
                version = negotiated_coord_version(coord, api_key)?;
                coord
                    .roundtrip_deadline(api_key, version, |buf| encode_body(version, buf), deadline)
                    .await?
            }
            sent => sent?,
        };
        if coordinator_error(api_key, version, &body).is_some_and(error::coordinator_retriable) {
            refresh_coord(coord, cfg, group_id, deadline).await?;
            version = negotiated_coord_version(coord, api_key)?;
            body = coord
                .roundtrip_deadline(api_key, version, |buf| encode_body(version, buf), deadline)
                .await?;
        }
        Ok((version, body))
    })
}

fn bounded_coord_config(
    cfg: &ConsumerConfig,
    deadline: crate::net::Deadline,
) -> Result<ConsumerConfig> {
    let remaining = deadline.remaining()?;
    let mut bounded = cfg.clone();
    bounded.request_timeout = remaining;
    bounded.connect_timeout = cfg.connect_timeout.min(remaining);
    Ok(bounded)
}

pub(crate) fn negotiated_coord_version(coord: &BrokerConn, api_key: i16) -> Result<i16> {
    match api_key {
        JOIN_GROUP => spoken_join_group(coord.join_group_version),
        SYNC_GROUP => spoken_sync_group(coord.sync_group_version),
        HEARTBEAT => spoken_heartbeat(coord.heartbeat_version),
        LEAVE_GROUP => spoken_leave_group(coord.leave_group_version),
        CONSUMER_GROUP_HEARTBEAT => {
            spoken_consumer_group_heartbeat(coord.consumer_group_heartbeat_version)
        }
        SHARE_GROUP_HEARTBEAT => {
            if (0..=1).contains(&coord.share_group_heartbeat_version) {
                Ok(coord.share_group_heartbeat_version)
            } else {
                Err(Error::Unsupported(
                    "broker does not support ShareGroupHeartbeat v0-1".into(),
                ))
            }
        }
        _ => Err(Error::protocol(format!(
            "coordinator api {api_key} has no negotiated version"
        ))),
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod replacement_tests;

#[cfg(test)]
mod stop_tests;

#[cfg(test)]
mod lookup_tests;
