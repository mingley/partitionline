//! Requests to a coordinator, with retries.

use super::super::config::ProducerConfig;
use super::super::connection::{remember_produce_keys, retire_owned_conn};
use super::super::coordinator::{
    discover_group_coordinator, discover_within, rediscover_producer_coordinator,
    require_coord_version, required_find_coordinator, CoordinatorConnection, RediscoverProducer,
};
use super::super::shared::Shared;
use super::super::transaction::reject_java_no_transaction_manager;
use crate::error;
use crate::error::{Error, Result};
use crate::protocol::group::{COORDINATOR_GROUP, COORDINATOR_TRANSACTION};
use bytes::{Bytes, BytesMut};
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

/// Bounded Java `reenqueue` for transactional RPCs: backoff between retries
/// of a retriable broker code. Retries never invent identities: every
/// attempt reuses the broker-authorized producer id and epoch.
pub(crate) async fn txn_retry_sleep(shared: &Shared, attempt: u32, deadline: Instant) {
    let delay = crate::config::retry_backoff_delay(
        shared.cfg.retry_backoff,
        shared.cfg.retry_backoff_max,
        attempt,
    );
    if delay.is_zero() || Instant::now() >= deadline {
        return;
    }
    let rest = delay.min(deadline.saturating_duration_since(Instant::now()));
    let sleep = tokio::time::sleep(rest);
    tokio::pin!(sleep);
    let mut guard = shared.txn.lock().await;
    let Some(coord) = guard.as_mut() else {
        drop(guard);
        sleep.await;
        return;
    };
    if coord.conn.is_closed() {
        coord.conn.release_if_closed().await;
        return;
    }
    tokio::select! {
        biased;
        // A queued response must not finish this wait. The coordinator is
        // still up, and the next attempt reuses this socket after the backoff.
        _ = coord.conn.peer_left() => {}
        () = &mut sleep => {}
    }
}

pub(crate) fn timeout_remaining(deadline: Instant) -> Result<Duration> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        Err(Error::Timeout)
    } else {
        Ok(remaining)
    }
}

pub(crate) fn bounded_producer_config(
    cfg: &ProducerConfig,
    deadline: Instant,
) -> Result<ProducerConfig> {
    let remaining = timeout_remaining(deadline)?;
    let mut bounded = cfg.clone();
    bounded.request_timeout = remaining;
    bounded.connect_timeout = cfg.connect_timeout.min(remaining);
    Ok(bounded)
}

pub(crate) async fn txn_roundtrip(
    shared: &Shared,
    api_key: i16,
    api_version: i16,
    encode_body: impl Fn(&mut BytesMut) -> Result<()>,
    request_timeout: Duration,
    error_of: impl for<'a> Fn(&'a [u8]) -> Pin<Box<dyn Future<Output = Result<i16>> + Send + 'a>>,
) -> Result<Bytes> {
    let deadline = Instant::now() + request_timeout;
    let tid = shared
        .cfg
        .transactional_id
        .clone()
        .ok_or_else(reject_java_no_transaction_manager)?;
    let first = {
        let mut guard = tokio::time::timeout(timeout_remaining(deadline)?, shared.txn.lock())
            .await
            .map_err(|_| Error::Timeout)?;
        let _remaining = timeout_remaining(deadline)?;
        match guard.as_mut() {
            Some(conn) if !conn.conn.is_closed() => {
                require_coord_version(conn, api_key, api_version)?;
                let _remaining = timeout_remaining(deadline)?;
                conn.conn
                    .roundtrip_deadline(
                        api_key,
                        api_version,
                        |buf| encode_body(buf),
                        crate::net::Deadline::from_std(deadline),
                    )
                    .await
            }
            _ => Err(Error::Closed),
        }
    };
    match first {
        Ok(body) if !error::coordinator_retriable(error_of(&body).await?) => return Ok(body),
        Ok(_) => {}
        // `Closed` is a dead socket, not a dead producer: rediscover and
        // retry once like any other transport failure (KL03-10). Without
        // this, one broker-side close bricks the coordinator channel.
        Err(e) if e.is_retriable() || matches!(e, Error::Closed) => {}
        Err(e) => return Err(e),
    }
    let find_version = required_find_coordinator(shared.find_coord_version)?;
    let found = {
        let guard = tokio::time::timeout(timeout_remaining(deadline)?, shared.txn.lock())
            .await
            .map_err(|_| Error::Timeout)?;
        let _remaining = timeout_remaining(deadline)?;
        guard
            .as_ref()
            .map(|coord| (coord.conn.addr().to_string(), coord.keys.clone()))
    };
    let recorded = shared.produce_keys.lock().clone();
    let new = if let Some((previous_addr, previous_keys)) = found {
        rediscover_producer_coordinator(
            &shared.cfg,
            &tid,
            COORDINATOR_TRANSACTION,
            find_version,
            RediscoverProducer {
                previous: &previous_addr,
                previous_keys: &previous_keys,
                bootstrap_keys: &shared.api_keys,
                known_by_addr: &recorded,
            },
            deadline,
        )
        .await?
    } else {
        discover_within(
            &shared.cfg,
            &tid,
            COORDINATOR_TRANSACTION,
            find_version,
            deadline,
        )
        .await?
    };
    remember_produce_keys(shared, new.conn.addr(), &new.keys);
    require_coord_version(&new, api_key, api_version)?;
    let mut guard = replace_txn_coordinator(shared, new, deadline).await?;
    let conn = guard
        .as_mut()
        .ok_or_else(|| Error::protocol("no transaction coordinator"))?;
    conn.conn
        .roundtrip_deadline(
            api_key,
            api_version,
            |buf| encode_body(buf),
            crate::net::Deadline::from_std(deadline),
        )
        .await
}

/// Keep the old coordinator owned until its terminal shutdown completes.
/// Cancellation leaves it closed in the slot, allowing a later rediscovery.
pub(crate) async fn replace_txn_coordinator(
    shared: &Shared,
    new: CoordinatorConnection,
    deadline: Instant,
) -> Result<tokio::sync::MutexGuard<'_, Option<CoordinatorConnection>>> {
    let limit = tokio::time::Instant::from_std(deadline);
    let mut guard = tokio::time::timeout_at(limit, shared.txn.lock())
        .await
        .map_err(|_| Error::Timeout)?;
    let _remaining = timeout_remaining(deadline)?;
    if let Some(previous) = guard.as_mut() {
        previous.conn.close();
        tokio::time::timeout_at(limit, previous.conn.release_if_closed())
            .await
            .map_err(|_| Error::Timeout)?;
    }
    let _remaining = timeout_remaining(deadline)?;
    *guard = Some(new);
    Ok(guard)
}

pub(crate) async fn group_coord_roundtrip(
    shared: &Shared,
    group_id: &str,
    api_key: i16,
    api_version: i16,
    encode_body: impl Fn(&mut BytesMut) -> Result<()>,
    request_timeout: Duration,
    error_of: impl for<'a> Fn(&'a [u8]) -> Pin<Box<dyn Future<Output = Result<i16>> + Send + 'a>>,
) -> Result<Bytes> {
    let deadline = Instant::now() + request_timeout;
    let find_coord_version = required_find_coordinator(shared.find_coord_version)?;
    let mut coord =
        discover_group_coordinator(shared, group_id, find_coord_version, deadline).await?;
    require_coord_version(&coord, api_key, api_version)?;
    let body = coord
        .conn
        .roundtrip(
            api_key,
            api_version,
            |buf| encode_body(buf),
            timeout_remaining(deadline)?,
        )
        .await?;
    if !error::coordinator_retriable(error_of(&body).await?) {
        retire_owned_conn(coord.conn).await;
        return Ok(body);
    }
    let previous = coord.conn.addr().to_string();
    let recorded = shared.produce_keys.lock().clone();
    let mut replacement = rediscover_producer_coordinator(
        &shared.cfg,
        group_id,
        COORDINATOR_GROUP,
        find_coord_version,
        RediscoverProducer {
            previous: &previous,
            previous_keys: &coord.keys,
            bootstrap_keys: &shared.api_keys,
            known_by_addr: &recorded,
        },
        deadline,
    )
    .await?;
    retire_owned_conn(coord.conn).await;
    if let Err(err) = require_coord_version(&replacement, api_key, api_version) {
        retire_owned_conn(replacement.conn).await;
        return Err(err);
    }
    let result = replacement
        .conn
        .roundtrip(
            api_key,
            api_version,
            |buf| encode_body(buf),
            timeout_remaining(deadline)?,
        )
        .await;
    retire_owned_conn(replacement.conn).await;
    result
}
