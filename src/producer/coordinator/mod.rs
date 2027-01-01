//! Finding the group or transaction coordinator.

pub(super) mod requests;

use super::config::ProducerConfig;
use super::connection::{
    open_conn_with_known_versions, open_conn_with_versions, remember_produce_keys,
    remembered_produce_keys, retire_owned_conn, retire_ready_handshakes,
};
use super::metadata::reopen_meta_if_idle;
use super::shared::Shared;
use super::Producer;
use crate::error;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api::{ApiVersion, ApiVersionsResponse};
use crate::protocol::api_keys::{pick_version, FIND_COORDINATOR, INIT_PRODUCER_ID};
use crate::protocol::group::{
    decode_find_coordinator_response, encode_find_coordinator_request_typed, COORDINATOR_GROUP,
};
use requests::{bounded_producer_config, timeout_remaining};
use std::collections::HashMap;
use std::time::{Duration, Instant};

// Keep the exact coordinator negotiation beside its connection, so a moved
// coordinator cannot inherit an InitProducerId version from the old socket.
pub(crate) struct CoordinatorConnection {
    pub(crate) conn: BrokerConn,
    pub(crate) init_producer_id_version: Option<i16>,
    /// ApiVersions learned on this coordinator. A later socket to the same
    /// address reuses them.
    pub(crate) keys: Vec<ApiVersion>,
}

pub(crate) async fn discover_typed_coord(
    cfg: &ProducerConfig,
    key: &str,
    key_type: i8,
    version: i16,
    deadline: Instant,
    known: Option<&RediscoverProducer<'_>>,
) -> Result<CoordinatorConnection> {
    let discovered = async {
        let mut attempt = 0u32;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let result =
                discover_typed_coord_once(cfg, key, key_type, version, deadline, known).await;
            match result {
                Err(error)
                    if error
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

async fn discover_typed_coord_once(
    cfg: &ProducerConfig,
    key: &str,
    key_type: i8,
    version: i16,
    deadline: Instant,
    known: Option<&RediscoverProducer<'_>>,
) -> Result<CoordinatorConnection> {
    if cfg.bootstrap.len() > 1 {
        return discover_typed_coord_raced(cfg, key, key_type, version, deadline, known).await;
    }
    let mut last = Error::protocol("find coordinator failed");
    for addr in &cfg.bootstrap {
        let bounded = bounded_producer_config(cfg, deadline)?;
        let (hop, hop_versions) = match open_conn_with_versions(addr, &bounded, false).await {
            Ok(c) => c,
            Err(e) => {
                last = e;
                continue;
            }
        };
        match find_producer_coordinator(
            cfg,
            hop,
            hop_versions,
            key,
            key_type,
            version,
            deadline,
            None,
            None,
        )
        .await
        {
            HopFind::Found(found) => return Ok(*found),
            HopFind::Continue(error) => last = error,
            HopFind::Stop(error) => return Err(error),
        }
    }
    Err(last)
}

pub(crate) type ProducerHandshake = (BrokerConn, ApiVersionsResponse);

enum HopFind {
    Found(Box<CoordinatorConnection>),
    Continue(Error),
    Stop(Error),
}

enum ProducerCoordAsk {
    Found(Box<CoordinatorConnection>),
    Fatal(Error),
    Retry(Error),
}

async fn discover_typed_coord_raced(
    cfg: &ProducerConfig,
    key: &str,
    key_type: i8,
    version: i16,
    deadline: Instant,
    known: Option<&RediscoverProducer<'_>>,
) -> Result<CoordinatorConnection> {
    let mut inflight = tokio::task::JoinSet::<(usize, Result<ProducerHandshake>)>::new();
    for (index, addr) in cfg.bootstrap.iter().enumerate() {
        let cfg_task = cfg.clone();
        let addr_task = addr.clone();
        let known_keys =
            known.and_then(|known| keys_for_rediscover(known, cfg, addr).map(|keys| keys.to_vec()));
        let _ = inflight.spawn(async move {
            let result = match bounded_producer_config(&cfg_task, deadline) {
                Ok(bounded) => match known_keys.as_deref() {
                    Some(keys) if !keys.is_empty() => {
                        open_conn_with_known_versions(&addr_task, &bounded, false, keys).await
                    }
                    _ => open_conn_with_versions(&addr_task, &bounded, false).await,
                },
                Err(error) => Err(error),
            };
            (index, result)
        });
    }
    let mut ready: Vec<Option<Result<ProducerHandshake>>> = Vec::new();
    ready.resize_with(inflight.len(), || None);
    let mut last = Error::protocol("find coordinator failed");
    while !inflight.is_empty() {
        if Instant::now() >= deadline {
            retire_ready_handshakes(&mut ready).await;
            Producer::finish_aborted_coord_handshakes(inflight).await;
            return Err(Error::Timeout);
        }
        let rest = timeout_remaining(deadline).unwrap_or(Duration::ZERO);
        let joined = tokio::select! {
            joined = inflight.join_next() => joined,
            () = tokio::time::sleep(rest) => {
                retire_ready_handshakes(&mut ready).await;
                Producer::finish_aborted_coord_handshakes(inflight).await;
                return Err(Error::Timeout);
            }
        };
        let Some(Ok((index, result))) = joined else {
            break;
        };
        if let Some(slot) = ready.get_mut(index) {
            *slot = Some(result);
        }
        // Handshakes that finish together are gathered so an earlier
        // terminal FindCoordinator error is seen before a later broker
        // is asked. A handshake that is still running does not block a
        // later broker that is already up.
        let gather = timeout_remaining(deadline)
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
                () = &mut gather_done => break,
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
                    match ask_ready_producer_coordinator(
                        cfg, key, key_type, version, deadline, &mut ready, index, known,
                    )
                    .await
                    {
                        ProducerCoordAsk::Found(found) => {
                            retire_ready_handshakes(&mut ready).await;
                            Producer::finish_aborted_coord_handshakes(inflight).await;
                            return Ok(*found);
                        }
                        ProducerCoordAsk::Fatal(error) => {
                            retire_ready_handshakes(&mut ready).await;
                            Producer::finish_aborted_coord_handshakes(inflight).await;
                            return Err(error);
                        }
                        ProducerCoordAsk::Retry(error) => last = error,
                    }
                    break;
                }
                Some(_) => {
                    match ask_ready_producer_coordinator(
                        cfg, key, key_type, version, deadline, &mut ready, cursor, known,
                    )
                    .await
                    {
                        ProducerCoordAsk::Found(found) => {
                            retire_ready_handshakes(&mut ready).await;
                            Producer::finish_aborted_coord_handshakes(inflight).await;
                            return Ok(*found);
                        }
                        ProducerCoordAsk::Fatal(error) => {
                            retire_ready_handshakes(&mut ready).await;
                            Producer::finish_aborted_coord_handshakes(inflight).await;
                            return Err(error);
                        }
                        ProducerCoordAsk::Retry(error) => {
                            last = error;
                            cursor = cursor.saturating_add(1);
                        }
                    }
                }
            }
        }
    }
    retire_ready_handshakes(&mut ready).await;
    Producer::finish_aborted_coord_handshakes(inflight).await;
    if Instant::now() >= deadline {
        return Err(Error::Timeout);
    }
    Err(last)
}

#[expect(
    clippy::too_many_arguments,
    reason = "a rediscovery can reuse versions already learned for each bootstrap"
)]
async fn ask_ready_producer_coordinator(
    cfg: &ProducerConfig,
    key: &str,
    key_type: i8,
    version: i16,
    deadline: Instant,
    ready: &mut [Option<Result<ProducerHandshake>>],
    index: usize,
    known: Option<&RediscoverProducer<'_>>,
) -> ProducerCoordAsk {
    let Some(slot) = ready.get_mut(index).and_then(Option::take) else {
        return ProducerCoordAsk::Retry(Error::protocol("missing coordinator handshake"));
    };
    let (hop, versions) = match slot {
        Ok(handshake) => handshake,
        Err(error) => return ProducerCoordAsk::Retry(error),
    };
    match find_producer_coordinator(
        cfg,
        hop,
        versions,
        key,
        key_type,
        version,
        deadline,
        Some(ready),
        known,
    )
    .await
    {
        HopFind::Found(found) => ProducerCoordAsk::Found(found),
        HopFind::Stop(error) => ProducerCoordAsk::Fatal(error),
        HopFind::Continue(error) => ProducerCoordAsk::Retry(error),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "coordinator lookup can reuse a bootstrap handshake that is already open"
)]
async fn find_producer_coordinator(
    cfg: &ProducerConfig,
    mut hop: BrokerConn,
    hop_versions: ApiVersionsResponse,
    key: &str,
    key_type: i8,
    _version: i16,
    deadline: Instant,
    ready: Option<&mut [Option<Result<ProducerHandshake>>]>,
    known: Option<&RediscoverProducer<'_>>,
) -> HopFind {
    let rest = match timeout_remaining(deadline) {
        Ok(rest) => rest,
        Err(error) => {
            retire_owned_conn(hop).await;
            return HopFind::Stop(error);
        }
    };
    let version = match find_version_for_peer(&hop_versions) {
        Ok(version) => version,
        Err(error) => {
            retire_owned_conn(hop).await;
            return HopFind::Stop(error);
        }
    };
    let body = match hop
        .roundtrip(
            FIND_COORDINATOR,
            version,
            |buf| encode_find_coordinator_request_typed(buf, version, key, key_type),
            rest,
        )
        .await
    {
        Ok(body) => body,
        Err(error) => {
            retire_owned_conn(hop).await;
            return HopFind::Continue(error);
        }
    };
    let (err, _node, host, port) =
        match decode_find_coordinator_response(&mut body.clone(), version) {
            Ok(decoded) => decoded,
            Err(error) => {
                retire_owned_conn(hop).await;
                return HopFind::Stop(error);
            }
        };
    if err != 0 {
        let error = Error::broker(err, "FindCoordinator");
        retire_owned_conn(hop).await;
        if error::coordinator_retriable(err) {
            return HopFind::Continue(error);
        }
        return HopFind::Stop(error);
    }
    let coord_addr = crate::net::format_address(&host, port);
    if coord_addr == hop.addr() {
        return HopFind::Found(Box::new(coordinator_connection(hop, &hop_versions)));
    }
    if let Some(ready) = ready {
        if let Some((conn, versions)) = take_ready_producer_handshake(ready, &coord_addr) {
            retire_owned_conn(hop).await;
            return HopFind::Found(Box::new(coordinator_connection(conn, &versions)));
        }
    }
    let bounded = match bounded_producer_config(cfg, deadline) {
        Ok(bounded) => bounded,
        Err(error) => {
            retire_owned_conn(hop).await;
            return HopFind::Stop(error);
        }
    };
    let opened =
        if let Some(keys) = known.and_then(|known| keys_for_rediscover(known, cfg, &coord_addr)) {
            open_conn_with_known_versions(&coord_addr, &bounded, false, keys).await
        } else {
            open_conn_with_versions(&coord_addr, &bounded, false).await
        };
    retire_owned_conn(hop).await;
    match opened {
        Ok((conn, versions)) => HopFind::Found(Box::new(coordinator_connection(conn, &versions))),
        Err(error) => HopFind::Stop(error),
    }
}

/// Take a bootstrap handshake whose address is already the coordinator.
fn take_ready_producer_handshake(
    ready: &mut [Option<Result<ProducerHandshake>>],
    addr: &str,
) -> Option<ProducerHandshake> {
    let index = ready.iter().position(|slot| {
        slot.as_ref()
            .and_then(|result| result.as_ref().ok())
            .is_some_and(|(conn, _)| conn.addr() == addr)
    })?;
    ready.get_mut(index)?.take()?.ok()
}

async fn open_producer_peer(
    addr: &str,
    cfg: &ProducerConfig,
    keys: &[ApiVersion],
) -> Result<(BrokerConn, ApiVersionsResponse)> {
    if keys.is_empty() {
        open_conn_with_versions(addr, cfg, false).await
    } else {
        open_conn_with_known_versions(addr, cfg, false, keys).await
    }
}

pub(crate) struct RediscoverProducer<'a> {
    pub(crate) previous: &'a str,
    pub(crate) previous_keys: &'a [ApiVersion],
    pub(crate) bootstrap_keys: &'a [ApiVersion],
    /// Versions already learned for other broker addresses.
    pub(crate) known_by_addr: &'a HashMap<String, Vec<ApiVersion>>,
}

async fn open_recorded_peer(
    addr: &str,
    cfg: &ProducerConfig,
    known: &HashMap<String, Vec<ApiVersion>>,
    bootstrap_keys: &[ApiVersion],
) -> Result<(BrokerConn, ApiVersionsResponse)> {
    if let Some(keys) = known.get(addr).filter(|keys| !keys.is_empty()) {
        return open_conn_with_known_versions(addr, cfg, false, keys).await;
    }
    if cfg
        .bootstrap
        .first()
        .is_some_and(|bootstrap| bootstrap == addr)
        && !bootstrap_keys.is_empty()
    {
        return open_conn_with_known_versions(addr, cfg, false, bootstrap_keys).await;
    }
    open_conn_with_versions(addr, cfg, false).await
}

/// Versions already learned for `addr` during this producer session.
fn keys_for_rediscover<'a>(
    known: &'a RediscoverProducer<'a>,
    cfg: &ProducerConfig,
    addr: &str,
) -> Option<&'a [ApiVersion]> {
    if addr == known.previous && !known.previous_keys.is_empty() {
        return Some(known.previous_keys);
    }
    if let Some(keys) = known
        .known_by_addr
        .get(addr)
        .filter(|keys| !keys.is_empty())
    {
        return Some(keys.as_slice());
    }
    if cfg
        .bootstrap
        .first()
        .is_some_and(|bootstrap| bootstrap == addr)
        && !known.bootstrap_keys.is_empty()
    {
        return Some(known.bootstrap_keys);
    }
    None
}

pub(crate) async fn rediscover_producer_coordinator(
    cfg: &ProducerConfig,
    key: &str,
    key_type: i8,
    version: i16,
    known: RediscoverProducer<'_>,
    deadline: Instant,
) -> Result<CoordinatorConnection> {
    if cfg.bootstrap.len() != 1 {
        return discover_typed_coord_raced(cfg, key, key_type, version, deadline, Some(&known))
            .await;
    }
    let bounded = bounded_producer_config(cfg, deadline)?;
    // The lookup and the previous coordinator are dialed together. A lookup
    // error has to finish that dial before this returns.
    let discovered = async {
        let speculative = open_producer_peer(known.previous, &bounded, known.previous_keys);
        let located = locate_producer_coordinator(cfg, key, key_type, version, &known, deadline);
        tokio::pin!(speculative);
        tokio::pin!(located);
        let addr = tokio::select! {
            biased;
            addr = &mut located => addr?,
            opened = &mut speculative => {
                let addr = located.await?;
                if addr == known.previous {
                    let (conn, versions) = opened?;
                    return Ok(coordinator_connection(conn, &versions));
                }
                let recorded = open_recorded_peer(
                    &addr,
                    &bounded,
                    known.known_by_addr,
                    known.bootstrap_keys,
                )
                .await;
                if let Ok((conn, _)) = opened {
                    retire_owned_conn(conn).await;
                }
                let (conn, versions) = recorded?;
                return Ok(coordinator_connection(conn, &versions));
            }
        };
        if addr == known.previous {
            let (conn, versions) = speculative.await?;
            return Ok(coordinator_connection(conn, &versions));
        }
        let (conn, versions) =
            open_recorded_peer(&addr, &bounded, known.known_by_addr, known.bootstrap_keys).await?;
        Ok(coordinator_connection(conn, &versions))
    }
    .await;
    crate::net::settle_closed_socket().await;
    discovered
}

async fn locate_producer_coordinator(
    cfg: &ProducerConfig,
    key: &str,
    key_type: i8,
    _version: i16,
    known: &RediscoverProducer<'_>,
    deadline: Instant,
) -> Result<String> {
    let Some(addr) = cfg.bootstrap.first() else {
        return Err(Error::protocol("find coordinator failed"));
    };
    let bounded = bounded_producer_config(cfg, deadline)?;
    let keys = if addr == known.previous {
        known.previous_keys
    } else {
        known.bootstrap_keys
    };
    let (mut hop, versions) = open_producer_peer(addr, &bounded, keys).await?;
    let version = match find_version_for_peer(&versions) {
        Ok(version) => version,
        Err(error) => {
            retire_owned_conn(hop).await;
            return Err(error);
        }
    };
    let body = hop
        .roundtrip(
            FIND_COORDINATOR,
            version,
            |buf| encode_find_coordinator_request_typed(buf, version, key, key_type),
            timeout_remaining(deadline)?,
        )
        .await?;
    let (err, _node, host, port) = decode_find_coordinator_response(&mut body.clone(), version)?;
    if err != 0 {
        let error = Err(Error::broker(err, "FindCoordinator"));
        retire_owned_conn(hop).await;
        return error;
    }
    let address = crate::net::format_address(&host, port);
    retire_owned_conn(hop).await;
    Ok(address)
}

pub(crate) fn coordinator_connection(
    conn: BrokerConn,
    versions: &ApiVersionsResponse,
) -> CoordinatorConnection {
    let init_producer_id_version = versions
        .api_version(INIT_PRODUCER_ID)
        .and_then(|v| pick_version(v.min_version, v.max_version, 0, 6));
    CoordinatorConnection {
        conn,
        init_producer_id_version,
        keys: versions.api_keys.clone(),
    }
}

pub(crate) fn require_coord_version(
    coord: &CoordinatorConnection,
    api_key: i16,
    version: i16,
) -> Result<()> {
    if coord.keys.iter().any(|api| {
        api.api_key == api_key && api.min_version <= version && version <= api.max_version
    }) {
        Ok(())
    } else {
        Err(Error::Unsupported(format!(
            "coordinator does not support API {api_key} version {version}"
        )))
    }
}

pub(crate) fn required_find_coordinator(version: Option<i16>) -> Result<i16> {
    version.filter(|version| *version >= 1).ok_or_else(|| {
        Error::Unsupported("transaction discovery requires FindCoordinator v1-6".into())
    })
}

fn find_version_for_peer(versions: &ApiVersionsResponse) -> Result<i16> {
    required_find_coordinator(
        versions
            .api_version(FIND_COORDINATOR)
            .and_then(|api| pick_version(api.min_version, api.max_version, 0, 6)),
    )
}

pub(crate) async fn discover_group_coordinator(
    shared: &Shared,
    group_id: &str,
    version: i16,
    deadline: Instant,
) -> Result<CoordinatorConnection> {
    if shared.cfg.bootstrap.len() != 1 {
        let recorded = shared.produce_keys.lock().clone();
        let found = discover_typed_coord(
            &shared.cfg,
            group_id,
            COORDINATOR_GROUP,
            version,
            deadline,
            Some(&RediscoverProducer {
                previous: "",
                previous_keys: &[],
                bootstrap_keys: &shared.api_keys,
                known_by_addr: &recorded,
            }),
        )
        .await?;
        remember_produce_keys(shared, found.conn.addr(), &found.keys);
        return Ok(found);
    }
    if shared.cfg.bootstrap.is_empty() {
        return Err(Error::protocol("find coordinator failed"));
    }
    let find_body = {
        let remaining = timeout_remaining(deadline)?;
        let mut meta = tokio::time::timeout(remaining, shared.meta.lock())
            .await
            .map_err(|_| Error::Timeout)?;
        reopen_meta_if_idle(shared, &mut meta, deadline).await?;
        meta.roundtrip(
            FIND_COORDINATOR,
            version,
            |buf| encode_find_coordinator_request_typed(buf, version, group_id, COORDINATOR_GROUP),
            timeout_remaining(deadline)?,
        )
        .await?
    };
    let (err, _node, host, port) =
        decode_find_coordinator_response(&mut find_body.clone(), version)?;
    if err != 0 {
        return Err(Error::broker(err, "FindCoordinator"));
    }
    let coord_addr = crate::net::format_address(&host, port);
    let bounded = bounded_producer_config(&shared.cfg, deadline)?;
    if let Some(keys) = remembered_produce_keys(shared, &coord_addr) {
        let (conn, versions) =
            open_conn_with_known_versions(&coord_addr, &bounded, false, &keys).await?;
        remember_produce_keys(shared, &coord_addr, &versions.api_keys);
        return Ok(coordinator_connection(conn, &versions));
    }
    let (conn, opened) = open_conn_with_versions(&coord_addr, &bounded, false).await?;
    remember_produce_keys(shared, &coord_addr, &opened.api_keys);
    Ok(coordinator_connection(conn, &opened))
}

pub(crate) async fn discover_within(
    cfg: &ProducerConfig,
    key: &str,
    key_type: i8,
    version: i16,
    deadline: Instant,
) -> Result<CoordinatorConnection> {
    discover_typed_coord(cfg, key, key_type, version, deadline, None).await
}

#[cfg(test)]
mod tests;
