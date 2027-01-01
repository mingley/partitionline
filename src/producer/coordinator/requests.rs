//! Requests to a coordinator, with retries.

use super::super::complete::clone_err;
use super::super::connection::retire_owned_conn;
use super::super::coordinator::{
    discover_group_coordinator, require_coord_version, required_find_coordinator,
    CoordinatorConnection, CoordinatorLookup,
};
use super::super::identity::watch_backoff;
use super::super::shared::Shared;
use super::super::transaction::reject_java_no_transaction_manager;
use crate::error;
use crate::error::{Error, Result};
use crate::net::Deadline;
use crate::protocol::group::{COORDINATOR_GROUP, COORDINATOR_TRANSACTION};
use crate::protocol::txn::TxnErrorDisposition;
use bytes::{Bytes, BytesMut};
use std::time::{Duration, Instant};

impl Shared {
    /// Decide what follows a broker error on a transactional request.
    ///
    /// Returns `Ok` after a backoff if the same request should be sent again.
    /// Every attempt reuses the producer id and epoch the broker handed out.
    /// Otherwise the producer is fenced or has to abort, and the error comes
    /// back. Running out of time also requires an abort: aborting and retrying
    /// the whole transaction is always safe.
    pub(crate) async fn retry_txn_error(
        &self,
        code: i16,
        api: &str,
        disposition: TxnErrorDisposition,
        attempt: &mut u32,
        deadline: Instant,
    ) -> Result<()> {
        if disposition == TxnErrorDisposition::Retriable && Instant::now() < deadline {
            *attempt += 1;
            self.txn_backoff(*attempt, deadline).await;
            if Instant::now() < deadline {
                return Ok(());
            }
        }
        let error = Error::broker(code, api);
        self.apply_txn_disposition(disposition, clone_err(&error));
        Err(error)
    }

    /// Wait before the next attempt, or until the coordinator leaves.
    async fn txn_backoff(&self, attempt: u32, deadline: Instant) {
        let (base, max) = (self.cfg.retry_backoff, self.cfg.retry_backoff_max);
        let delay = crate::config::retry_backoff_delay(base, max, attempt);
        let until = tokio::time::Instant::from_std((Instant::now() + delay).min(deadline));
        let mut guard = self.txn.lock().await;
        match guard.as_mut() {
            _ if delay.is_zero() => {}
            Some(coord) => {
                let _left = watch_backoff(&mut coord.conn, until).await;
            }
            None => {
                drop(guard);
                tokio::time::sleep_until(until).await;
            }
        }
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

/// Send one request to the transaction coordinator.
///
/// If the coordinator moved or its connection is gone, it is looked up again
/// and the request is sent once more. `error_of` reads the response's error.
pub(crate) async fn txn_roundtrip(
    shared: &Shared,
    api_key: i16,
    api_version: i16,
    encode_body: impl Fn(&mut BytesMut) -> Result<()>,
    request_timeout: Duration,
    error_of: impl Fn(&[u8]) -> Result<i16>,
) -> Result<Bytes> {
    let deadline = Instant::now() + request_timeout;
    let key = shared
        .cfg
        .transactional_id
        .as_deref()
        .ok_or_else(reject_java_no_transaction_manager)?;
    let limit = Deadline::from_std(deadline);
    let (first, previous) = {
        let mut guard = tokio::time::timeout(timeout_remaining(deadline)?, shared.txn.lock())
            .await
            .map_err(|_| Error::Timeout)?;
        let _remaining = timeout_remaining(deadline)?;
        let first = match guard.as_mut() {
            Some(coord) if !coord.conn.is_closed() => {
                require_coord_version(coord, api_key, api_version)?;
                coord
                    .conn
                    .roundtrip_deadline(api_key, api_version, &encode_body, limit)
                    .await
            }
            _ => Err(Error::Closed),
        };
        let previous = guard.as_ref().map(|coord| coord.conn.addr().to_string());
        (first, previous)
    };
    match first {
        Ok(body) if !error::coordinator_retriable(error_of(&body)?) => return Ok(body),
        Ok(_) => {}
        // `Closed` is a dead socket, not a dead producer, so it is retried like
        // any other transport failure (KL03-10).
        Err(e) if e.is_retriable() || matches!(e, Error::Closed) => {}
        Err(e) => return Err(e),
    }
    let _usable = required_find_coordinator(shared.versions.find_coordinator)?;
    let lookup = CoordinatorLookup {
        cfg: &shared.cfg,
        key,
        key_type: COORDINATOR_TRANSACTION,
        deadline,
    };
    let new = match &previous {
        Some(previous) => lookup.rediscover(previous).await?,
        None => lookup.discover().await?,
    };
    require_coord_version(&new, api_key, api_version)?;
    let mut guard = replace_txn_coordinator(shared, new, deadline).await?;
    let coord = guard
        .as_mut()
        .ok_or_else(|| Error::protocol("no transaction coordinator"))?;
    coord
        .conn
        .roundtrip_deadline(api_key, api_version, &encode_body, limit)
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

/// Send one request to a group's coordinator, on a connection of its own.
///
/// A coordinator that moved is looked up again once.
pub(crate) async fn group_coord_roundtrip(
    shared: &Shared,
    group_id: &str,
    api_key: i16,
    api_version: i16,
    encode_body: impl Fn(&mut BytesMut) -> Result<()>,
    request_timeout: Duration,
    error_of: impl Fn(&[u8]) -> Result<i16>,
) -> Result<Bytes> {
    let deadline = Instant::now() + request_timeout;
    let find_version = required_find_coordinator(shared.versions.find_coordinator)?;
    let mut coord = discover_group_coordinator(shared, group_id, find_version, deadline).await?;
    require_coord_version(&coord, api_key, api_version)?;
    let body = coord
        .conn
        .roundtrip(
            api_key,
            api_version,
            &encode_body,
            timeout_remaining(deadline)?,
        )
        .await?;
    if !error::coordinator_retriable(error_of(&body)?) {
        retire_owned_conn(coord.conn).await;
        return Ok(body);
    }
    let lookup = CoordinatorLookup {
        cfg: &shared.cfg,
        key: group_id,
        key_type: COORDINATOR_GROUP,
        deadline,
    };
    let mut moved = lookup.rediscover(coord.conn.addr()).await?;
    retire_owned_conn(coord.conn).await;
    let result = match require_coord_version(&moved, api_key, api_version) {
        Ok(()) => {
            moved
                .conn
                .roundtrip_deadline(
                    api_key,
                    api_version,
                    &encode_body,
                    Deadline::from_std(deadline),
                )
                .await
        }
        Err(error) => Err(error),
    };
    retire_owned_conn(moved.conn).await;
    result
}
