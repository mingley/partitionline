//! Producer ids and epochs.

use super::config::ProducerConfig;
use super::connection::retire_produce_conn;
use super::coordinator::requests::timeout_remaining;
use super::coordinator::{
    discover_within, rediscover_producer_coordinator, required_find_coordinator,
    CoordinatorConnection, RediscoverProducer,
};
use super::metadata::reopen_meta_if_idle;
use super::shared::Shared;
use crate::error;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api::ApiVersion;
use crate::protocol::api_keys::INIT_PRODUCER_ID;
use crate::protocol::group::COORDINATOR_TRANSACTION;
use crate::protocol::idem::{decode_init_producer_id_response, encode_init_producer_id_request};
use crate::protocol::records::RecordBatch;
use crate::protocol::txn::EndTxnRequest;
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

#[expect(
    clippy::too_many_arguments,
    reason = "InitProducerId carries the startup deadline and the learned bootstrap versions"
)]
pub(crate) async fn init_producer_id_roundtrip(
    cfg: &ProducerConfig,
    txn: &mut Option<CoordinatorConnection>,
    mut meta: Option<&mut BrokerConn>,
    version: i16,
    find_coord_version: Option<i16>,
    identity: (i64, i16),
    bootstrap_keys: &[ApiVersion],
    known_by_addr: &HashMap<String, Vec<ApiVersion>>,
    deadline: Instant,
) -> Result<(Bytes, i16)> {
    let txn_id = cfg.transactional_id.clone();
    let txn_timeout_ms = i32::try_from(cfg.transaction_timeout.as_millis())
        .unwrap_or(i32::MAX)
        .max(0);
    let (producer_id, producer_epoch) = identity;
    let mut attempt = 0u32;
    let mut rediscover = false;
    let mut transport_retry_used = false;
    loop {
        if txn_id.is_some() && txn.as_ref().is_none_or(|coord| coord.conn.is_closed()) {
            rediscover = true;
        }
        if rediscover {
            let tid = txn_id
                .as_deref()
                .ok_or_else(|| Error::protocol("no transactional id"))?;
            let find_version = required_find_coordinator(find_coord_version)?;
            let previous_addr = txn.as_ref().map(|coord| coord.conn.addr().to_string());
            let previous_keys = txn
                .as_ref()
                .map(|coord| coord.keys.clone())
                .unwrap_or_default();
            let new = if let Some(previous) = previous_addr.as_deref() {
                rediscover_producer_coordinator(
                    cfg,
                    tid,
                    COORDINATOR_TRANSACTION,
                    find_version,
                    RediscoverProducer {
                        previous,
                        previous_keys: &previous_keys,
                        bootstrap_keys,
                        known_by_addr,
                    },
                    deadline,
                )
                .await?
            } else {
                discover_within(cfg, tid, COORDINATOR_TRANSACTION, find_version, deadline).await?
            };
            if let Some(previous) = txn.as_mut() {
                retire_produce_conn(&mut previous.conn).await;
            }
            *txn = Some(new);
        }
        let timeout = timeout_remaining(deadline)?;
        let (conn, version) = match txn.as_mut() {
            Some(coord) => (
                &mut coord.conn,
                coord.init_producer_id_version.ok_or_else(|| {
                    Error::Unsupported("coordinator does not support InitProducerId v0-6".into())
                })?,
            ),
            None => (
                meta.as_deref_mut()
                    .ok_or_else(|| Error::protocol("missing initialization connection"))?,
                version,
            ),
        };
        if txn_id.is_some() && producer_id >= 0 && version < 3 {
            return Err(Error::Unsupported(
                "coordinator does not support InitProducerId epoch recovery v3+".into(),
            ));
        }
        let result = conn
            .roundtrip(
                INIT_PRODUCER_ID,
                version,
                |buf| {
                    encode_init_producer_id_request(
                        buf,
                        version,
                        txn_id.as_deref(),
                        txn_timeout_ms,
                        producer_id,
                        producer_epoch,
                    )
                },
                timeout,
            )
            .await;
        match result {
            Ok(body) => {
                let err = decode_init_producer_id_response(&mut body.clone(), version)?.0;
                if !error::coordinator_retriable(err) {
                    return Ok((body, version));
                }
                // Loading can recover on the current connection. Missing/moved
                // transactional coordinators require rediscovery before retry.
                rediscover = txn_id.is_some() && err != error::COORDINATOR_LOAD_IN_PROGRESS;
            }
            // Preserve the existing one transport retry for transactions. Typed
            // startup retries do not replay application Produce requests.
            Err(e)
                if txn_id.is_some()
                    && !transport_retry_used
                    && (e.is_retriable() || matches!(e, Error::Closed)) =>
            {
                transport_retry_used = true;
                rediscover = true;
            }
            Err(e) => return Err(e),
        }
        let left = match txn.as_mut() {
            Some(coord) => watch_init_retry(cfg, &mut coord.conn, attempt, deadline).await,
            None => match meta.as_deref_mut() {
                Some(conn) => watch_init_retry(cfg, conn, attempt, deadline).await,
                None => {
                    crate::config::sleep_retry_backoff(
                        cfg.retry_backoff.max(Duration::from_millis(1)),
                        cfg.retry_backoff_max.max(Duration::from_millis(1)),
                        attempt,
                        deadline,
                    )
                    .await;
                    false
                }
            },
        };
        if left && txn.is_some() {
            // The coordinator left during the backoff. The next attempt
            // must dial again instead of writing to the socket just closed.
            rediscover = true;
        }
        attempt = attempt.saturating_add(1);
    }
}

/// Wait out an InitProducerId retry and drop the socket if the broker leaves.
///
/// Returns true when that socket was shut down. A broker that stays up is
/// left connected for the next attempt.
pub(crate) async fn watch_init_retry(
    cfg: &ProducerConfig,
    conn: &mut BrokerConn,
    attempt: u32,
    deadline: Instant,
) -> bool {
    let delay = crate::config::retry_backoff_delay(
        cfg.retry_backoff.max(Duration::from_millis(1)),
        cfg.retry_backoff_max.max(Duration::from_millis(1)),
        attempt,
    );
    if delay.is_zero() || Instant::now() >= deadline {
        return false;
    }
    let rest = delay.min(deadline.saturating_duration_since(Instant::now()));
    let sleep = tokio::time::sleep(rest);
    tokio::pin!(sleep);
    if conn.is_closed() {
        conn.release_if_closed().await;
        return true;
    }
    tokio::select! {
        biased;
        // A queued response must not finish this wait. The broker is still
        // up, and the next attempt reuses this socket after the backoff.
        _ = conn.peer_left() => true,
        () = &mut sleep => false,
    }
}

/// KIP-360 epoch bump: InitProducerId with the last producer id and epoch.
/// Skipped when InitProducerId is below v3 or EndTxn v5 already bumped.
pub(crate) async fn bump_producer_epoch(shared: &Shared) -> Result<()> {
    let version = shared.init_producer_id_version;
    if version < 3
        || shared.end_txn_version > EndTxnRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2
    {
        return Ok(());
    }
    let pid = shared.producer_id.load(Ordering::SeqCst);
    let epoch = shared.producer_epoch.load(Ordering::SeqCst);
    if pid < 0 {
        return Ok(());
    }
    let deadline = Instant::now()
        .checked_add(shared.cfg.request_timeout)
        .ok_or(Error::Timeout)?;
    let recorded = shared.produce_keys.lock().clone();
    let mut txn = shared.txn.lock().await;
    let (body, version) = init_producer_id_roundtrip(
        &shared.cfg,
        &mut txn,
        None,
        version,
        shared.find_coord_version,
        (pid, epoch),
        &shared.api_keys,
        &recorded,
        deadline,
    )
    .await?;
    let (err, new_pid, new_epoch, ..) =
        decode_init_producer_id_response(&mut body.clone(), version)?;
    if err != 0 {
        return Err(Error::broker(err, "InitProducerId"));
    }
    if new_pid < 0 {
        return Err(Error::protocol("InitProducerId returned producer_id=-1"));
    }
    if new_pid != pid || new_epoch != epoch {
        shared.seqs.lock().clear();
        let _ = shared.epoch_gen.fetch_add(1, Ordering::SeqCst);
    }
    shared.producer_id.store(new_pid, Ordering::SeqCst);
    shared.producer_epoch.store(new_epoch, Ordering::SeqCst);
    Ok(())
}

/// Nontransactional epoch-exhaustion recovery (KL03-09): at `i16::MAX` no
/// local epoch bump is possible, so request a brand-new producer identity
/// with `InitProducerId(-1, -1)` and restart sequences at zero under it.
/// This mirrors the pinned Java `TransactionManager` producer-ID reset rule;
/// the transactional KIP-360 bump above is a separate path and is untouched.
pub(crate) async fn renew_nontransactional_identity(shared: &Shared) -> Result<()> {
    let version = shared.init_producer_id_version;
    let deadline = Instant::now()
        .checked_add(shared.cfg.request_timeout)
        .ok_or(Error::Timeout)?;
    let recorded = shared.produce_keys.lock().clone();
    let mut txn: Option<CoordinatorConnection> = None;
    let mut meta = shared.meta.lock().await;
    reopen_meta_if_idle(shared, &mut meta, deadline).await?;
    let (body, version) = init_producer_id_roundtrip(
        &shared.cfg,
        &mut txn,
        Some(&mut meta),
        version,
        shared.find_coord_version,
        (RecordBatch::NO_PRODUCER_ID, RecordBatch::NO_PRODUCER_EPOCH),
        &shared.api_keys,
        &recorded,
        deadline,
    )
    .await?;
    let (err, new_pid, new_epoch, ..) =
        decode_init_producer_id_response(&mut body.clone(), version)?;
    if err != 0 {
        return Err(Error::broker(err, "InitProducerId"));
    }
    if new_pid < 0 {
        return Err(Error::protocol("InitProducerId returned producer_id=-1"));
    }
    shared.seqs.lock().clear();
    shared.producer_id.store(new_pid, Ordering::SeqCst);
    shared.producer_epoch.store(new_epoch, Ordering::SeqCst);
    let _ = shared.epoch_gen.fetch_add(1, Ordering::SeqCst);
    Ok(())
}
