//! Finding, dialing and replacing the group coordinator.

use super::leave::leave_coordinator;
use super::versions::{
    coordinator_error, offset_commit_error, offset_fetch_error, spoken_consumer_group_heartbeat,
    spoken_heartbeat, spoken_join_group, spoken_leave_group, spoken_offset_commit,
    spoken_offset_fetch, spoken_sync_group,
};
use super::MAX_COORDINATOR_STARTUP_ATTEMPTS;
use crate::consumer::{Consumer, ConsumerConfig};
use crate::error;
use crate::error::{Error, Result};
use crate::group::offsets;
use crate::net::BrokerConn;
use crate::protocol::api::{ApiVersion, ApiVersionsResponse};
use crate::protocol::api_keys::{
    pick_version, CONSUMER_GROUP_HEARTBEAT, FIND_COORDINATOR, HEARTBEAT, JOIN_GROUP, LEAVE_GROUP,
    OFFSET_COMMIT, OFFSET_FETCH, SHARE_GROUP_HEARTBEAT, SYNC_GROUP,
};
use crate::protocol::group::{
    decode_find_coordinator_response, encode_find_coordinator_request_typed, COORDINATOR_GROUP,
};
use crate::protocol::sasl;
use bytes::{Bytes, BytesMut};
use std::collections::HashMap;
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
    let _conn = discover_coord(cfg, group_id, COORDINATOR_GROUP).await?;
    Ok(())
}

pub(crate) async fn discover_coord(
    cfg: &ConsumerConfig,
    group_id: &str,
    key_type: i8,
) -> Result<BrokerConn> {
    let deadline = Instant::now()
        .checked_add(cfg.request_timeout)
        .ok_or(Error::Timeout)?;
    discover_coord_within(cfg, group_id, key_type, deadline).await
}

type MemberCoordinatorConnection = (Consumer, Result<(BrokerConn, Vec<ApiVersion>)>);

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
        discover_coord_with_versions(cfg, group_id, COORDINATOR_GROUP, deadline)
            .await
            .map(|(conn, versions)| (conn, versions.api_keys))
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
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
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
/// The first connection still uses a normal lookup. An idle socket keeps its
/// address and is dialed during that lookup.
pub(super) async fn reopen_idle_coordinator(
    conn: &mut Option<BrokerConn>,
    cfg: &ConsumerConfig,
    group_id: &str,
    deadline: Instant,
    bootstrap_keys: &[ApiVersion],
    address_keys: &HashMap<String, Vec<ApiVersion>>,
    prior: &mut HashMap<String, KnownCoord>,
) {
    let known = if conn
        .as_ref()
        .is_some_and(|c| c.idle_expired(cfg.connections_max_idle))
    {
        let snap = conn.as_ref().map(|conn| {
            KnownCoord::capture(conn)
                .with_bootstrap_keys(bootstrap_keys)
                .with_address_keys(address_keys)
        });
        retire_group_conn(conn).await;
        snap
    } else {
        None
    };
    if conn.is_some() {
        return;
    }
    *conn = if let Some(known) = known {
        Box::pin(rediscover_known_coord(
            cfg,
            group_id,
            COORDINATOR_GROUP,
            &known,
            prior,
        ))
        .await
        .ok()
    } else if !prior.is_empty() && !bootstrap_keys.is_empty() {
        leave_coordinator(cfg, group_id, deadline, bootstrap_keys, prior).await
    } else {
        discover_coord_within(cfg, group_id, COORDINATOR_GROUP, deadline)
            .await
            .ok()
    };
}

pub(crate) async fn discover_coord_within(
    cfg: &ConsumerConfig,
    group_id: &str,
    key_type: i8,
    deadline: Instant,
) -> Result<BrokerConn> {
    discover_coord_with_versions(cfg, group_id, key_type, deadline)
        .await
        .map(|(conn, _)| conn)
}

pub(crate) async fn discover_coord_with_versions(
    cfg: &ConsumerConfig,
    group_id: &str,
    key_type: i8,
    deadline: Instant,
) -> Result<(BrokerConn, crate::protocol::api::ApiVersionsResponse)> {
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
            let result = discover_coord_once(cfg, group_id, key_type, deadline).await;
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
    key_type: i8,
    deadline: Instant,
) -> Result<(BrokerConn, crate::protocol::api::ApiVersionsResponse)> {
    let deadline = crate::net::Deadline::from_std(deadline);
    if cfg.bootstrap.len() > 1 {
        return discover_coord_raced(cfg, group_id, key_type, deadline, None, &HashMap::new())
            .await;
    }
    let mut last = Error::protocol("find coordinator failed");
    for addr in &cfg.bootstrap {
        match probe_bootstrap(cfg, addr, group_id, key_type, deadline).await {
            Ok(found) => return Ok(found),
            Err(error) => {
                let fatal = error
                    .broker_code()
                    .is_some_and(|code| !error::coordinator_retriable(code));
                last = error;
                if fatal {
                    return Err(last);
                }
            }
        }
    }
    Err(last)
}

/// How to open one broker while a coordinator is rediscovered.
enum RememberedDial {
    /// The coordinator address was previously contacted.
    Known(KnownCoord),
    /// Versions were previously learned for the address.
    Keys(Vec<ApiVersion>),
    /// First contact.
    Negotiate,
}

fn remembered_dial(
    addr: &str,
    cfg: &ConsumerConfig,
    known: Option<&KnownCoord>,
    prior: &HashMap<String, KnownCoord>,
) -> RememberedDial {
    let Some(known) = known else {
        return RememberedDial::Negotiate;
    };
    if addr == known.addr && known.find_coordinator_version >= 0 {
        return RememberedDial::Known(known.clone());
    }
    if let Some(previous) = prior.get(addr) {
        if previous.find_coordinator_version >= 0 {
            return RememberedDial::Known(previous.clone());
        }
    }
    if let Some(keys) = known.address_keys.get(addr).filter(|keys| !keys.is_empty()) {
        return RememberedDial::Keys(keys.clone());
    }
    if cfg
        .bootstrap
        .first()
        .is_some_and(|bootstrap| bootstrap == addr)
        && !known.bootstrap_keys.is_empty()
    {
        return RememberedDial::Keys(known.bootstrap_keys.clone());
    }
    RememberedDial::Negotiate
}

async fn open_remembered_dial(
    cfg: &ConsumerConfig,
    addr: &str,
    dial: RememberedDial,
) -> Result<CoordHandshake> {
    match dial {
        RememberedDial::Known(known) => open_coord_with_find_version(cfg, &known.addr).await,
        RememberedDial::Keys(keys) => open_coord_with_keys(cfg, addr, &keys).await,
        RememberedDial::Negotiate => open_coord_with_find_version(cfg, addr).await,
    }
}

async fn finish_aborted_group_handshakes(
    mut set: tokio::task::JoinSet<(usize, Result<CoordHandshake>)>,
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
                if let Ok((_, Ok((conn, _, _)))) = joined {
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

async fn discover_coord_raced(
    cfg: &ConsumerConfig,
    group_id: &str,
    key_type: i8,
    deadline: crate::net::Deadline,
    known: Option<&KnownCoord>,
    prior: &HashMap<String, KnownCoord>,
) -> Result<(BrokerConn, crate::protocol::api::ApiVersionsResponse)> {
    let mut inflight = tokio::task::JoinSet::<(usize, Result<CoordHandshake>)>::new();
    for (index, addr) in cfg.bootstrap.iter().enumerate() {
        let cfg_task = cfg.clone();
        let addr_task = addr.clone();
        let dial = remembered_dial(addr, cfg, known, prior);
        let _ = inflight.spawn(async move {
            let result = match bounded_coord_config(&cfg_task, deadline) {
                Ok(bounded) => open_remembered_dial(&bounded, &addr_task, dial).await,
                Err(error) => Err(error),
            };
            (index, result)
        });
    }
    let mut ready: Vec<Option<Result<CoordHandshake>>> = Vec::new();
    ready.resize_with(inflight.len(), || None);
    let mut last = Error::protocol("find coordinator failed");
    while !inflight.is_empty() {
        if deadline.remaining().is_err() {
            retire_ready_lookups(&mut ready).await;
            finish_aborted_group_handshakes(inflight).await;
            return Err(Error::Timeout);
        }
        let rest = deadline.remaining().unwrap_or(Duration::ZERO);
        let joined = tokio::select! {
            joined = inflight.join_next() => joined,
            _ = tokio::time::sleep(rest) => {
                retire_ready_lookups(&mut ready).await;
                finish_aborted_group_handshakes(inflight).await;
                return Err(Error::Timeout);
            }
        };
        let Some(Ok((index, result))) = joined else {
            break;
        };
        if let Some(slot) = ready.get_mut(index) {
            *slot = Some(result);
        }
        // A fast terminal error on an earlier bootstrap must be observed
        // before a later broker is asked. Handshakes that finish together
        // are gathered before that choice.
        let gather = deadline
            .remaining()
            .unwrap_or(Duration::ZERO)
            .min(Duration::from_millis(5));
        let gather_done = tokio::time::sleep(gather);
        tokio::pin!(gather_done);
        loop {
            tokio::select! {
                biased;
                joined = inflight.join_next(), if !inflight.is_empty() => {
                    if let Some(Ok((index, result))) = joined {
                        if let Some(slot) = ready.get_mut(index) {
                            *slot = Some(result);
                        }
                    }
                }
                _ = &mut gather_done => break,
            }
        }
        let mut cursor = 0usize;
        while cursor < ready.len() {
            match ready.get(cursor).and_then(|slot| slot.as_ref()) {
                None => {
                    let later =
                        ready
                            .iter()
                            .enumerate()
                            .skip(cursor + 1)
                            .find_map(|(index, slot)| match slot {
                                Some(Ok(_)) => Some(index),
                                _ => None,
                            });
                    let Some(index) = later else {
                        break;
                    };
                    match ask_ready_coordinator(
                        cfg, group_id, key_type, deadline, &mut ready, index, known, prior,
                    )
                    .await
                    {
                        CoordAsk::Found(found) => {
                            retire_ready_lookups(&mut ready).await;
                            finish_aborted_group_handshakes(inflight).await;
                            return Ok(*found);
                        }
                        CoordAsk::Fatal(error) => {
                            retire_ready_lookups(&mut ready).await;
                            finish_aborted_group_handshakes(inflight).await;
                            return Err(error);
                        }
                        CoordAsk::Retry(error) => last = error,
                    }
                    break;
                }
                Some(_) => {
                    match ask_ready_coordinator(
                        cfg, group_id, key_type, deadline, &mut ready, cursor, known, prior,
                    )
                    .await
                    {
                        CoordAsk::Found(found) => {
                            retire_ready_lookups(&mut ready).await;
                            finish_aborted_group_handshakes(inflight).await;
                            return Ok(*found);
                        }
                        CoordAsk::Fatal(error) => {
                            retire_ready_lookups(&mut ready).await;
                            finish_aborted_group_handshakes(inflight).await;
                            return Err(error);
                        }
                        CoordAsk::Retry(error) => {
                            last = error;
                            cursor = cursor.saturating_add(1);
                        }
                    }
                }
            }
        }
    }
    retire_ready_lookups(&mut ready).await;
    finish_aborted_group_handshakes(inflight).await;
    if deadline.remaining().is_err() {
        return Err(Error::Timeout);
    }
    Err(last)
}

type CoordHandshake = (BrokerConn, i16, crate::protocol::api::ApiVersionsResponse);

async fn retire_ready_lookups(ready: &mut [Option<Result<CoordHandshake>>]) {
    for slot in ready {
        if let Some(Ok((conn, _, _))) = slot.take() {
            retire_lookup_conn(conn).await;
        }
    }
}

enum CoordAsk {
    Found(Box<(BrokerConn, crate::protocol::api::ApiVersionsResponse)>),
    Fatal(Error),
    Retry(Error),
}

#[expect(
    clippy::too_many_arguments,
    reason = "rediscovery carries the coordinator versions learned on earlier visits"
)]
async fn ask_ready_coordinator(
    cfg: &ConsumerConfig,
    group_id: &str,
    key_type: i8,
    deadline: crate::net::Deadline,
    ready: &mut [Option<Result<CoordHandshake>>],
    index: usize,
    known: Option<&KnownCoord>,
    prior: &HashMap<String, KnownCoord>,
) -> CoordAsk {
    let Some(slot) = ready.get_mut(index).and_then(Option::take) else {
        return CoordAsk::Retry(Error::protocol("missing coordinator handshake"));
    };
    let (hop, version, versions) = match slot {
        Ok(handshake) => handshake,
        Err(error) => return CoordAsk::Retry(error),
    };
    let asked = find_coordinator_on(
        cfg,
        hop,
        version,
        versions,
        group_id,
        key_type,
        deadline,
        Some(ready),
        known,
        prior,
    )
    .await;
    match asked {
        Ok(found) => CoordAsk::Found(Box::new(found)),
        Err(error)
            if error
                .broker_code()
                .is_some_and(|code| !error::coordinator_retriable(code)) =>
        {
            CoordAsk::Fatal(error)
        }
        Err(error) => CoordAsk::Retry(error),
    }
}

async fn probe_bootstrap(
    cfg: &ConsumerConfig,
    addr: &str,
    group_id: &str,
    key_type: i8,
    deadline: crate::net::Deadline,
) -> Result<(BrokerConn, crate::protocol::api::ApiVersionsResponse)> {
    let bounded = bounded_coord_config(cfg, deadline)?;
    let (hop, version, versions) = open_coord_with_find_version(&bounded, addr).await?;
    find_coordinator_on(
        cfg,
        hop,
        version,
        versions,
        group_id,
        key_type,
        deadline,
        None,
        None,
        &HashMap::new(),
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "coordinator lookup can reuse a bootstrap handshake that is already open"
)]
async fn find_coordinator_on(
    cfg: &ConsumerConfig,
    mut hop: BrokerConn,
    version: i16,
    versions: crate::protocol::api::ApiVersionsResponse,
    group_id: &str,
    key_type: i8,
    deadline: crate::net::Deadline,
    ready: Option<&mut [Option<Result<CoordHandshake>>]>,
    known: Option<&KnownCoord>,
    prior: &HashMap<String, KnownCoord>,
) -> Result<(BrokerConn, crate::protocol::api::ApiVersionsResponse)> {
    let rest = match deadline.remaining() {
        Ok(rest) => rest,
        Err(error) => {
            retire_lookup_conn(hop).await;
            return Err(error);
        }
    };
    let body = match hop
        .roundtrip(
            FIND_COORDINATOR,
            version,
            |buf| encode_find_coordinator_request_typed(buf, version, group_id, key_type),
            rest,
        )
        .await
    {
        Ok(body) => body,
        Err(error) => {
            retire_lookup_conn(hop).await;
            return Err(error);
        }
    };
    let (err, _node, host, port) =
        match decode_find_coordinator_response(&mut body.clone(), version) {
            Ok(decoded) => decoded,
            Err(error) => {
                let error = group_decode_context(error, "FindCoordinator", version, body.len());
                retire_lookup_conn(hop).await;
                return Err(error);
            }
        };
    if err != 0 {
        let error = Err(Error::broker(err, "FindCoordinator"));
        retire_lookup_conn(hop).await;
        return error;
    }
    let Some(coord_addr) = crate::cluster::dial_address(&host, port) else {
        let error = Err(Error::protocol("invalid coordinator address"));
        retire_lookup_conn(hop).await;
        return error;
    };
    if coord_addr == hop.addr() {
        return Ok((hop, versions));
    }
    if let Some(ready) = ready {
        if let Some((conn, _, versions)) = take_ready_handshake(ready, &coord_addr) {
            retire_lookup_conn(hop).await;
            return Ok((conn, versions));
        }
    }
    let bounded = bounded_coord_config(cfg, deadline)?;
    let opened = open_remembered_dial(
        &bounded,
        &coord_addr,
        remembered_dial(&coord_addr, cfg, known, prior),
    )
    .await;
    retire_lookup_conn(hop).await;
    let (conn, _, versions) = opened?;
    Ok((conn, versions))
}

/// Take a bootstrap handshake whose address is already the coordinator.
fn take_ready_handshake(
    ready: &mut [Option<Result<CoordHandshake>>],
    addr: &str,
) -> Option<CoordHandshake> {
    let index = ready.iter().position(|slot| {
        slot.as_ref()
            .and_then(|result| result.as_ref().ok())
            .is_some_and(|(conn, _, _)| conn.addr() == addr)
    })?;
    ready.get_mut(index)?.take()?.ok()
}

/// Versions already learned for one coordinator address.
#[derive(Clone)]
pub(crate) struct KnownCoord {
    pub(super) addr: String,
    pub(super) offset_commit_version: i16,
    pub(super) offset_fetch_version: i16,
    pub(super) heartbeat_version: i16,
    sync_group_version: i16,
    join_group_version: i16,
    pub(super) leave_group_version: i16,
    pub(super) consumer_group_heartbeat_version: i16,
    share_group_heartbeat_version: i16,
    sasl_handshake_version: i16,
    sasl_authenticate_version: i16,
    find_coordinator_version: i16,
    /// ApiVersions for the bootstrap broker, used when this coordinator is elsewhere.
    pub(super) bootstrap_keys: Vec<ApiVersion>,
    /// ApiVersions already learned for other broker addresses, usually the
    /// other bootstrap servers from startup.
    pub(super) address_keys: HashMap<String, Vec<ApiVersion>>,
}

impl KnownCoord {
    /// Copy the negotiated versions off `conn`.
    pub(crate) fn capture(conn: &BrokerConn) -> Self {
        Self {
            addr: conn.addr().to_string(),
            offset_commit_version: conn.offset_commit_version,
            offset_fetch_version: conn.offset_fetch_version,
            heartbeat_version: conn.heartbeat_version,
            sync_group_version: conn.sync_group_version,
            join_group_version: conn.join_group_version,
            leave_group_version: conn.leave_group_version,
            consumer_group_heartbeat_version: conn.consumer_group_heartbeat_version,
            share_group_heartbeat_version: conn.share_group_heartbeat_version,
            sasl_handshake_version: conn.sasl_handshake_version,
            sasl_authenticate_version: conn.sasl_authenticate_version,
            find_coordinator_version: conn.find_coordinator_version,
            bootstrap_keys: Vec::new(),
            address_keys: HashMap::new(),
        }
    }

    pub(crate) fn with_bootstrap_keys(mut self, keys: &[ApiVersion]) -> Self {
        self.bootstrap_keys = keys.to_vec();
        self
    }

    pub(crate) fn with_address_keys(mut self, keys: &HashMap<String, Vec<ApiVersion>>) -> Self {
        self.address_keys = keys.clone();
        self
    }

    fn apply(&self, conn: &mut BrokerConn) {
        conn.offset_commit_version = self.offset_commit_version;
        conn.offset_fetch_version = self.offset_fetch_version;
        conn.heartbeat_version = self.heartbeat_version;
        conn.sync_group_version = self.sync_group_version;
        conn.join_group_version = self.join_group_version;
        conn.leave_group_version = self.leave_group_version;
        conn.consumer_group_heartbeat_version = self.consumer_group_heartbeat_version;
        conn.share_group_heartbeat_version = self.share_group_heartbeat_version;
        conn.sasl_handshake_version = self.sasl_handshake_version;
        conn.sasl_authenticate_version = self.sasl_authenticate_version;
        conn.find_coordinator_version = self.find_coordinator_version;
    }
}

/// Owns a newly opened coordinator until negotiation and authentication finish.
/// A canceled handshake must not leave a partially initialized socket reusable.
struct PendingCoordinatorReplacement<'a> {
    conn: &'a mut BrokerConn,
    known: KnownCoord,
    offset_commit_range: Option<(i16, i16)>,
    offset_fetch_range: Option<(i16, i16)>,
    ready: bool,
}

impl Drop for PendingCoordinatorReplacement<'_> {
    fn drop(&mut self) {
        if !self.ready {
            self.known.apply(self.conn);
            self.conn.offset_commit_range = self.offset_commit_range;
            self.conn.offset_fetch_range = self.offset_fetch_range;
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
    let known = KnownCoord::capture(coord);
    let offset_commit_range = coord.offset_commit_range;
    let offset_fetch_range = coord.offset_fetch_range;
    coord.clear_sasl_session();
    coord.retire_physical_deadline(deadline).await?;
    let remaining = deadline.remaining()?;
    let replacement = tokio::time::timeout_at(
        deadline.target(),
        BrokerConn::connect_tls(
            &known.addr,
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
        known,
        offset_commit_range,
        offset_fetch_range,
        ready: false,
    };
    pending.known.apply(pending.conn);
    let remaining = deadline.remaining()?;
    let response = tokio::time::timeout_at(
        deadline.target(),
        crate::protocol::api::negotiate_api_versions(pending.conn, remaining),
    )
    .await
    .map_err(|_| Error::Timeout)??;
    deadline.check_expired()?;
    let _version = stamp_coord_versions(pending.conn, &response)?;
    authenticate_coord(pending.conn, cfg, deadline).await?;
    deadline.check_expired()?;
    pending.ready = true;
    Ok(())
}

/// Dial `known.addr` and negotiate versions on the new socket.
pub(crate) async fn connect_known_coord(
    cfg: &ConsumerConfig,
    known: &KnownCoord,
) -> Result<BrokerConn> {
    let opened = async {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        let bound = crate::net::Deadline::from_std(deadline);
        let remaining = bound.remaining()?;
        let mut conn = tokio::time::timeout(
            remaining,
            BrokerConn::connect_tls(
                &known.addr,
                &cfg.client_id,
                cfg.connect_timeout.min(remaining),
                cfg.tls.as_ref(),
            ),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        known.apply(&mut conn);
        let remaining = bound.remaining()?;
        let resp = tokio::time::timeout(
            remaining,
            crate::protocol::api::negotiate_api_versions(&mut conn, remaining),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        let _version = stamp_coord_versions(&mut conn, &resp)?;
        let remaining = bound.remaining()?;
        tokio::time::timeout(
            remaining,
            sasl::authenticate(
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
        Ok(conn)
    }
    .await;
    if opened.is_err() {
        crate::net::settle_closed_socket().await;
    }
    opened
}

/// Discover through an authenticated live bootstrap socket when possible.
/// A returned `None` keeps the existing coordinator connection; a new address
/// is opened and negotiated before it can replace that connection.
pub(super) async fn rediscover_with_live_bootstrap(
    coord: &mut BrokerConn,
    cfg: &ConsumerConfig,
    group_id: &str,
    key_type: i8,
    known: &KnownCoord,
    prior: &mut HashMap<String, KnownCoord>,
    deadline: crate::net::Deadline,
) -> Result<Option<BrokerConn>> {
    let usable = !coord.is_closed()
        && coord.find_coordinator_version >= 0
        && cfg.bootstrap.iter().any(|addr| addr == coord.addr());
    if usable {
        let _stored = prior.insert(known.addr.clone(), known.clone());
        let version = coord.find_coordinator_version;
        let attempt = async {
            let addr = coordinator_address_of(coord, version, group_id, key_type, deadline).await?;
            if addr == coord.addr() {
                return Ok(None);
            }
            let bounded = bounded_coord_config(cfg, deadline)?;
            open_discovered_coord(&bounded, &addr, known, prior)
                .await
                .map(Some)
        }
        .await;
        match attempt {
            Ok(conn) => return Ok(conn),
            Err(error) if rediscovery_retryable(&error, cfg.bootstrap.len() > 1) => {}
            Err(error) => return Err(error),
        }
    }
    let bounded = bounded_coord_config(cfg, deadline)?;
    let conn = Box::pin(rediscover_known_coord(
        &bounded, group_id, key_type, known, prior,
    ))
    .await?;
    Ok(Some(conn))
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
pub(crate) async fn rediscover_known_coord(
    cfg: &ConsumerConfig,
    group_id: &str,
    key_type: i8,
    known: &KnownCoord,
    prior: &mut HashMap<String, KnownCoord>,
) -> Result<BrokerConn> {
    let _stored = prior.insert(known.addr.clone(), known.clone());
    if known.find_coordinator_version < 0 {
        // Heap-allocate the full handshake. Inlining it here makes the
        // caller's state machine large enough to overflow the stack.
        return Box::pin(rediscover_coord(cfg, group_id, key_type, &known.addr)).await;
    }
    if cfg.bootstrap.len() != 1 {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        let deadline = crate::net::Deadline::from_std(deadline);
        let bounded = bounded_coord_config(cfg, deadline)?;
        let (conn, _) = Box::pin(discover_coord_raced(
            &bounded,
            group_id,
            key_type,
            deadline,
            Some(known),
            prior,
        ))
        .await?;
        return Ok(conn);
    }
    let deadline = Instant::now()
        .checked_add(cfg.request_timeout)
        .ok_or(Error::Timeout)?;
    let bounded = bounded_coord_config(cfg, crate::net::Deadline::from_std(deadline))?;
    // The lookup and the previous address are dialed together. The lookup
    // future has to finish, including a broker error, before this returns,
    // and the speculative socket has to be gone by then.
    let discovered = async {
        let speculative = connect_known_coord(&bounded, known);
        let located = locate_known_coordinator(&bounded, group_id, key_type, deadline, known);
        tokio::pin!(speculative);
        tokio::pin!(located);
        let (addr, hop) = tokio::select! {
            biased;
            located = &mut located => located?,
            opened = &mut speculative => {
                let (addr, hop) = match located.await {
                    Ok(located) => located,
                    Err(error) => {
                        if let Ok(conn) = opened {
                            retire_lookup_conn(conn).await;
                        }
                        return Err(error);
                    }
                };
                if addr == hop.addr() {
                    if let Ok(conn) = opened {
                        retire_lookup_conn(conn).await;
                    }
                    return finish_reused_lookup(hop, crate::net::Deadline::from_std(deadline)).await;
                }
                retire_lookup_conn(hop).await;
                if addr == known.addr {
                    return opened;
                }
                if let Ok(conn) = opened {
                    retire_lookup_conn(conn).await;
                }
                let remaining = bounded_coord_config(cfg, crate::net::Deadline::from_std(deadline))?;
                return open_discovered_coord(&remaining, &addr, known, prior).await;
            }
        };
        if addr == hop.addr() {
            return finish_reused_lookup(hop, crate::net::Deadline::from_std(deadline)).await;
        }
        retire_lookup_conn(hop).await;
        if addr == known.addr {
            return speculative.await;
        }
        let remaining = bounded_coord_config(cfg, crate::net::Deadline::from_std(deadline))?;
        open_discovered_coord(&remaining, &addr, known, prior).await
    }
    .await;
    crate::net::settle_closed_socket().await;
    match discovered {
        Ok(conn) => finish_reused_lookup(conn, crate::net::Deadline::from_std(deadline)).await,
        Err(error) => Err(error),
    }
}

async fn finish_reused_lookup(
    hop: BrokerConn,
    deadline: crate::net::Deadline,
) -> Result<BrokerConn> {
    if let Err(error) = deadline.remaining() {
        retire_lookup_conn(hop).await;
        return Err(error);
    }
    Ok(hop)
}

/// Dial a coordinator found by lookup.
///
/// Every newly opened coordinator socket negotiates its own versions.
async fn open_discovered_coord(
    cfg: &ConsumerConfig,
    addr: &str,
    known: &KnownCoord,
    prior: &HashMap<String, KnownCoord>,
) -> Result<BrokerConn> {
    if cfg
        .bootstrap
        .first()
        .is_some_and(|bootstrap| bootstrap == addr)
        && !known.bootstrap_keys.is_empty()
    {
        let (conn, _, _) = open_coord_with_keys(cfg, addr, &known.bootstrap_keys).await?;
        return Ok(conn);
    }
    if let Some(keys) = known.address_keys.get(addr).filter(|keys| !keys.is_empty()) {
        let (conn, _, _) = open_coord_with_keys(cfg, addr, keys).await?;
        return Ok(conn);
    }
    if let Some(previous) = prior.get(addr) {
        return connect_known_coord(cfg, previous).await;
    }
    let (conn, _, _) = open_coord_with_find_version(cfg, addr).await?;
    Ok(conn)
}

async fn locate_known_coordinator(
    cfg: &ConsumerConfig,
    group_id: &str,
    key_type: i8,
    deadline: Instant,
    known: &KnownCoord,
) -> Result<(String, BrokerConn)> {
    let bootstrap = cfg
        .bootstrap
        .first()
        .ok_or_else(|| Error::protocol("find coordinator failed"))?;
    let deadline = crate::net::Deadline::from_std(deadline);
    let bounded = bounded_coord_config(cfg, deadline)?;
    let (mut hop, version) = if bootstrap == &known.addr {
        let conn = connect_known_coord(&bounded, known).await?;
        let version = conn.find_coordinator_version;
        (conn, version)
    } else if known.bootstrap_keys.is_empty() {
        let (conn, version, _) = open_coord_with_find_version(&bounded, bootstrap).await?;
        (conn, version)
    } else {
        let (conn, version, _) =
            open_coord_with_keys(&bounded, bootstrap, &known.bootstrap_keys).await?;
        (conn, version)
    };
    match coordinator_address_of(&mut hop, version, group_id, key_type, deadline).await {
        Ok(addr) => Ok((addr, hop)),
        Err(error) => {
            retire_lookup_conn(hop).await;
            Err(error)
        }
    }
}

async fn rediscover_coord(
    cfg: &ConsumerConfig,
    group_id: &str,
    key_type: i8,
    previous: &str,
) -> Result<BrokerConn> {
    if cfg.bootstrap.len() != 1 {
        return discover_coord(cfg, group_id, key_type).await;
    }
    let deadline = Instant::now()
        .checked_add(cfg.request_timeout)
        .ok_or(Error::Timeout)?;
    let bounded = bounded_coord_config(cfg, crate::net::Deadline::from_std(deadline))?;
    let discovered = async {
        let speculative = open_coord_with_find_version(&bounded, previous);
        let located = locate_coordinator_address(&bounded, group_id, key_type, deadline);
        tokio::pin!(speculative);
        tokio::pin!(located);
        let addr = tokio::select! {
            biased;
            addr = &mut located => addr?,
            opened = &mut speculative => {
                let addr = located.await?;
                if addr == previous {
                    return Ok(opened?.0);
                }
                let next = open_coord_with_find_version(&bounded, &addr).await;
                if let Ok((conn, _, _)) = opened {
                    retire_lookup_conn(conn).await;
                }
                return Ok(next?.0);
            }
        };
        if addr == previous {
            return Ok(speculative.await?.0);
        }
        Ok(open_coord_with_find_version(&bounded, &addr).await?.0)
    }
    .await;
    crate::net::settle_closed_socket().await;
    discovered
}

async fn locate_coordinator_address(
    cfg: &ConsumerConfig,
    group_id: &str,
    key_type: i8,
    deadline: Instant,
) -> Result<String> {
    let deadline = crate::net::Deadline::from_std(deadline);
    let bounded = bounded_coord_config(cfg, deadline)?;
    let Some(addr) = cfg.bootstrap.first() else {
        return Err(Error::protocol("find coordinator failed"));
    };
    let (mut hop, version, _) = open_coord_with_find_version(&bounded, addr).await?;
    let address = coordinator_address_of(&mut hop, version, group_id, key_type, deadline).await;
    retire_lookup_conn(hop).await;
    address
}

pub(super) async fn coordinator_address_of(
    hop: &mut BrokerConn,
    version: i16,
    group_id: &str,
    key_type: i8,
    deadline: crate::net::Deadline,
) -> Result<String> {
    let body = hop
        .roundtrip_deadline(
            FIND_COORDINATOR,
            version,
            |buf| encode_find_coordinator_request_typed(buf, version, group_id, key_type),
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

fn stamp_coord_versions(conn: &mut BrokerConn, resp: &ApiVersionsResponse) -> Result<i16> {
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
    Ok(version)
}

async fn open_coord_socket(
    cfg: &ConsumerConfig,
    addr: &str,
) -> Result<(BrokerConn, crate::net::Deadline)> {
    let deadline = Instant::now()
        .checked_add(cfg.request_timeout)
        .ok_or(Error::Timeout)?;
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

pub(super) async fn open_coord_with_keys(
    cfg: &ConsumerConfig,
    addr: &str,
    _keys: &[ApiVersion],
) -> Result<(BrokerConn, i16, ApiVersionsResponse)> {
    open_coord_with_find_version(cfg, addr).await
}

pub(super) async fn open_coord_with_find_version(
    cfg: &ConsumerConfig,
    addr: &str,
) -> Result<(BrokerConn, i16, ApiVersionsResponse)> {
    let opened = async {
        let (mut conn, bound) = open_coord_socket(cfg, addr).await?;
        let remaining = bound.remaining()?;
        let resp = tokio::time::timeout(
            remaining,
            crate::protocol::api::negotiate_api_versions(&mut conn, remaining),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        let version = stamp_coord_versions(&mut conn, &resp)?;
        authenticate_coord(&mut conn, cfg, bound).await?;
        Ok((conn, version, resp))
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

#[expect(
    clippy::too_many_arguments,
    reason = "coordinator RPC carries the learned bootstrap versions"
)]
pub(crate) fn coord_roundtrip_with_bootstrap<'a, F>(
    coord: &'a mut BrokerConn,
    cfg: &'a ConsumerConfig,
    group_id: &'a str,
    key_type: i8,
    api_key: i16,
    mut encode_body: F,
    bootstrap_keys: &'a [ApiVersion],
    address_keys: &'a HashMap<String, Vec<ApiVersion>>,
    prior: &'a mut HashMap<String, KnownCoord>,
    request_timeout: Duration,
) -> impl std::future::Future<Output = Result<(i16, Bytes)>> + Send + 'a
where
    F: FnMut(i16, &mut BytesMut) -> Result<()> + Send + 'a,
{
    Box::pin(async move {
        let deadline = crate::net::Deadline::from_std(
            Instant::now()
                .checked_add(request_timeout)
                .ok_or(Error::Timeout)?,
        );
        if api_key == OFFSET_COMMIT || api_key == OFFSET_FETCH {
            let version = negotiated_coord_version(coord, api_key)?;
            return offsets::coord_offsets_legacy(
                coord,
                cfg,
                group_id,
                key_type,
                api_key,
                version,
                |version, buf| encode_body(version, buf),
                bootstrap_keys,
                address_keys,
                prior,
                deadline.remaining()?,
            )
            .await;
        }
        if coord.idle_expired(cfg.connections_max_idle) {
            replace_known_coord(coord, cfg, deadline).await?;
        }
        let version = negotiated_coord_version(coord, api_key)?;
        let body = match coord
            .roundtrip_deadline(api_key, version, |buf| encode_body(version, buf), deadline)
            .await
        {
            Ok(body) => body,
            Err(e) if e.is_retriable() || matches!(e, Error::Closed) => {
                replace_known_coord(coord, cfg, deadline).await?;
                let version = negotiated_coord_version(coord, api_key)?;
                let body = coord
                    .roundtrip_deadline(api_key, version, |buf| encode_body(version, buf), deadline)
                    .await?;
                return finish_coord_roundtrip(
                    coord,
                    cfg,
                    group_id,
                    key_type,
                    api_key,
                    version,
                    body,
                    &mut encode_body,
                    bootstrap_keys,
                    address_keys,
                    prior,
                    deadline,
                )
                .await;
            }
            Err(e) => return Err(e),
        };
        finish_coord_roundtrip(
            coord,
            cfg,
            group_id,
            key_type,
            api_key,
            version,
            body,
            &mut encode_body,
            bootstrap_keys,
            address_keys,
            prior,
            deadline,
        )
        .await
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

#[expect(
    clippy::too_many_arguments,
    reason = "coordinator rediscovery carries startup addresses and earlier visits"
)]
async fn finish_coord_roundtrip(
    coord: &mut BrokerConn,
    cfg: &ConsumerConfig,
    group_id: &str,
    key_type: i8,
    api_key: i16,
    version: i16,
    body: Bytes,
    encode_body: &mut (impl FnMut(i16, &mut BytesMut) -> Result<()> + Send),
    bootstrap_keys: &[ApiVersion],
    address_keys: &HashMap<String, Vec<ApiVersion>>,
    prior: &mut HashMap<String, KnownCoord>,
    deadline: crate::net::Deadline,
) -> Result<(i16, Bytes)> {
    let coordinator = if api_key == OFFSET_FETCH {
        offset_fetch_error(version, &body)
    } else if api_key == OFFSET_COMMIT {
        offset_commit_error(version, &body)
    } else {
        coordinator_error(api_key, version, &body)
    };
    if coordinator.is_some_and(error::coordinator_retriable) {
        let known = KnownCoord::capture(coord)
            .with_bootstrap_keys(bootstrap_keys)
            .with_address_keys(address_keys);
        if let Some(replacement) = Box::pin(rediscover_with_live_bootstrap(
            coord, cfg, group_id, key_type, &known, prior, deadline,
        ))
        .await?
        {
            let previous = std::mem::replace(coord, replacement);
            retire_lookup_conn(previous).await;
        }
        let version = negotiated_coord_version(coord, api_key)?;
        let body = coord
            .roundtrip_deadline(api_key, version, |buf| encode_body(version, buf), deadline)
            .await?;
        Ok((version, body))
    } else {
        Ok((version, body))
    }
}

pub(crate) fn negotiated_coord_version(coord: &BrokerConn, api_key: i16) -> Result<i16> {
    match api_key {
        OFFSET_FETCH => spoken_offset_fetch(coord.offset_fetch_version),
        OFFSET_COMMIT => spoken_offset_commit(coord.offset_commit_version),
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
