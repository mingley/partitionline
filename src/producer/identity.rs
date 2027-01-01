//! Producer ids and epochs.

use super::config::ProducerConfig;
use super::connection::retire_produce_conn;
use super::coordinator::requests::timeout_remaining;
use super::coordinator::{required_find_coordinator, CoordinatorConnection, CoordinatorLookup};
use super::metadata::reopen_meta_if_idle;
use super::shared::Shared;
use crate::error;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api_keys::INIT_PRODUCER_ID;
use crate::protocol::group::COORDINATOR_TRANSACTION;
use crate::protocol::idem::{decode_init_producer_id_response, encode_init_producer_id_request};
use crate::protocol::records::RecordBatch;
use crate::protocol::txn::EndTxnRequest;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

/// A producer id and its epoch.
pub(crate) type ProducerIdentity = (i64, i16);

/// What a producer sends when it does not have a producer id.
pub(crate) const NO_IDENTITY: ProducerIdentity =
    (RecordBatch::NO_PRODUCER_ID, RecordBatch::NO_PRODUCER_EPOCH);

/// A broker's answer to InitProducerId.
struct InitAnswer {
    code: i16,
    identity: ProducerIdentity,
}

impl InitAnswer {
    fn into_identity(self) -> Result<ProducerIdentity> {
        if self.code != 0 {
            return Err(Error::broker(self.code, "InitProducerId"));
        }
        if self.identity.0 < 0 {
            return Err(Error::protocol("InitProducerId returned producer_id=-1"));
        }
        Ok(self.identity)
    }
}

async fn ask_for_identity(
    cfg: &ProducerConfig,
    conn: &mut BrokerConn,
    version: i16,
    (producer_id, producer_epoch): ProducerIdentity,
    deadline: Instant,
) -> Result<InitAnswer> {
    let txn_timeout_ms = i32::try_from(cfg.transaction_timeout.as_millis()).unwrap_or(i32::MAX);
    let body = conn
        .roundtrip(
            INIT_PRODUCER_ID,
            version,
            |buf| {
                encode_init_producer_id_request(
                    buf,
                    version,
                    cfg.transactional_id.as_deref(),
                    txn_timeout_ms,
                    producer_id,
                    producer_epoch,
                )
            },
            timeout_remaining(deadline)?,
        )
        .await?;
    let (code, id, epoch, ..) = decode_init_producer_id_response(&mut body.as_ref(), version)?;
    Ok(InitAnswer {
        code,
        identity: (id, epoch),
    })
}

/// Get a new producer id for a producer without a transactional id.
pub(crate) async fn init_idempotent_id(
    cfg: &ProducerConfig,
    conn: &mut BrokerConn,
    version: i16,
    deadline: Instant,
) -> Result<ProducerIdentity> {
    let mut attempt = 0u32;
    loop {
        let answer = ask_for_identity(cfg, conn, version, NO_IDENTITY, deadline).await?;
        if !error::coordinator_retriable(answer.code) {
            return answer.into_identity();
        }
        let _left = watch_init_retry(cfg, conn, attempt, deadline).await;
        attempt = attempt.saturating_add(1);
    }
}

/// Get the producer id of a transactional id from its coordinator, or the next
/// epoch when `identity` is the current one.
///
/// A coordinator that moved or went away is looked up again.
pub(crate) async fn init_transactional_id(
    cfg: &ProducerConfig,
    txn: &mut Option<CoordinatorConnection>,
    find_version: Option<i16>,
    identity: ProducerIdentity,
    deadline: Instant,
) -> Result<ProducerIdentity> {
    let mut attempt = 0u32;
    let mut rediscover = false;
    let mut transport_retry_used = false;
    loop {
        if rediscover || txn.as_ref().is_none_or(|coord| coord.conn.is_closed()) {
            let _usable = required_find_coordinator(find_version)?;
            replace_lost_coordinator(cfg, txn, deadline).await?;
        }
        let coord = txn
            .as_mut()
            .ok_or_else(|| Error::protocol("no transaction coordinator"))?;
        let version = coord.init_producer_id_version.ok_or_else(|| {
            Error::Unsupported("coordinator does not support InitProducerId v0-6".into())
        })?;
        if identity.0 >= 0 && version < 3 {
            return Err(Error::Unsupported(
                "coordinator does not support InitProducerId epoch recovery v3+".into(),
            ));
        }
        match ask_for_identity(cfg, &mut coord.conn, version, identity, deadline).await {
            Ok(answer) if !error::coordinator_retriable(answer.code) => {
                return answer.into_identity();
            }
            // A coordinator that is loading answers later on this connection.
            Ok(answer) => rediscover = answer.code != error::COORDINATOR_LOAD_IN_PROGRESS,
            Err(error)
                if !transport_retry_used
                    && (error.is_retriable() || matches!(error, Error::Closed)) =>
            {
                transport_retry_used = true;
                rediscover = true;
            }
            Err(error) => return Err(error),
        }
        rediscover |= watch_init_retry(cfg, &mut coord.conn, attempt, deadline).await;
        attempt = attempt.saturating_add(1);
    }
}

async fn replace_lost_coordinator(
    cfg: &ProducerConfig,
    txn: &mut Option<CoordinatorConnection>,
    deadline: Instant,
) -> Result<()> {
    let lookup = CoordinatorLookup {
        cfg,
        key: cfg
            .transactional_id
            .as_deref()
            .ok_or_else(|| Error::protocol("no transactional id"))?,
        key_type: COORDINATOR_TRANSACTION,
        deadline,
    };
    let found = match txn {
        Some(lost) => {
            let found = lookup.rediscover(lost.conn.addr()).await?;
            retire_produce_conn(&mut lost.conn).await;
            found
        }
        None => lookup.discover().await?,
    };
    *txn = Some(found);
    Ok(())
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
    watch_backoff(conn, tokio::time::Instant::now() + rest).await
}

/// Wait until `until`, or until the broker behind `conn` leaves. True if it left.
///
/// A queued response does not end the wait. The broker is still up then, and the
/// next attempt reuses this connection.
pub(crate) async fn watch_backoff(conn: &mut BrokerConn, until: tokio::time::Instant) -> bool {
    if conn.is_closed() {
        conn.release_if_closed().await;
        return true;
    }
    tokio::select! {
        biased;
        _ = conn.peer_left() => true,
        () = tokio::time::sleep_until(until) => false,
    }
}

/// KIP-360 epoch bump: InitProducerId with the last producer id and epoch.
/// Skipped when InitProducerId is below v3 or EndTxn v5 already bumped.
pub(crate) async fn bump_producer_epoch(shared: &Shared) -> Result<()> {
    let versions = shared.versions;
    if versions.init_producer_id < 3
        || versions.end_txn > EndTxnRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2
    {
        return Ok(());
    }
    let current = (
        shared.producer_id.load(Ordering::SeqCst),
        shared.producer_epoch.load(Ordering::SeqCst),
    );
    if current.0 < 0 {
        return Ok(());
    }
    let deadline = Instant::now()
        .checked_add(shared.cfg.request_timeout)
        .ok_or(Error::Timeout)?;
    let mut txn = shared.txn.lock().await;
    let find = versions.find_coordinator;
    let new = init_transactional_id(&shared.cfg, &mut txn, find, current, deadline).await?;
    if new != current {
        shared.seqs.lock().clear();
        let _ = shared.epoch_gen.fetch_add(1, Ordering::SeqCst);
    }
    shared.producer_id.store(new.0, Ordering::SeqCst);
    shared.producer_epoch.store(new.1, Ordering::SeqCst);
    Ok(())
}

/// Nontransactional epoch-exhaustion recovery (KL03-09): at `i16::MAX` no
/// local epoch bump is possible, so request a brand-new producer identity
/// with `InitProducerId(-1, -1)` and restart sequences at zero under it.
/// This mirrors the pinned Java `TransactionManager` producer-ID reset rule;
/// the transactional KIP-360 bump above is a separate path and is untouched.
pub(crate) async fn renew_nontransactional_identity(shared: &Shared) -> Result<()> {
    let version = shared.versions.init_producer_id;
    let deadline = Instant::now()
        .checked_add(shared.cfg.request_timeout)
        .ok_or(Error::Timeout)?;
    let mut meta = shared.meta.lock().await;
    reopen_meta_if_idle(shared, &mut meta, deadline).await?;
    let (id, epoch) = init_idempotent_id(&shared.cfg, &mut meta, version, deadline).await?;
    shared.seqs.lock().clear();
    shared.producer_id.store(id, Ordering::SeqCst);
    shared.producer_epoch.store(epoch, Ordering::SeqCst);
    let _ = shared.epoch_gen.fetch_add(1, Ordering::SeqCst);
    Ok(())
}
