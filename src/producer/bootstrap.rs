//! Connecting a new producer.

use super::config::ProducerConfig;
use super::connection::{open_conn, pick, retire_produce_conn, ProducerHandshake};
use super::coordinator::{
    coordinator_connection, find_coordinator, required_find_coordinator, CoordinatorConnection,
    CoordinatorLookup, LookupFailure,
};
use super::identity::{init_idempotent_id, init_transactional_id, watch_init_retry, NO_IDENTITY};
use super::metadata::metadata_loop;
use super::retry::retry_loop;
use super::shared::{ProducerVersions, Shared};
use super::worker::slots::connect_loop;
use super::{Inner, Producer};
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api::ApiVersionsResponse;
use crate::protocol::api_keys::{
    ADD_OFFSETS_TO_TXN, ADD_PARTITIONS_TO_TXN, END_TXN, FIND_COORDINATOR, INIT_PRODUCER_ID,
    TXN_OFFSET_COMMIT,
};
use crate::protocol::group::COORDINATOR_TRANSACTION;
use std::sync::Arc;
use std::time::Instant;
use tokio::task::JoinSet;

impl Producer {
    /// Connect with default config to one bootstrap server.
    pub async fn connect(bootstrap: impl Into<String>) -> Result<Self> {
        Self::new(ProducerConfig::bootstrap([bootstrap.into()])).await
    }

    /// Connect using `cfg`. Negotiates ApiVersions, optional SASL/TLS, and
    /// `InitProducerId` when idempotent or transactional.
    /// FindCoordinator is required only when a transactional id is configured.
    ///
    /// Several bootstraps race the handshake. The first one to finish is
    /// kept, so a peer that accepts TCP and then stalls cannot hold a
    /// reachable broker for the whole connect timeout.
    pub async fn new(cfg: ProducerConfig) -> Result<Self> {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        match crate::net::Deadline::from_std(deadline)
            .run(Self::new_until(cfg, deadline))
            .await
        {
            Ok(producer) => Ok(producer),
            Err(err) => {
                crate::net::settle_closed_socket().await;
                Err(err)
            }
        }
    }

    /// Cancel tasks that lost a race and wait until they stop.
    pub(crate) async fn finish_aborted_handshakes<T: 'static>(set: JoinSet<T>) {
        finish_aborted(set, |_| None).await;
    }

    pub(crate) async fn finish_aborted_bootstrap_handshakes(
        set: JoinSet<Result<ProducerHandshake>>,
    ) {
        finish_aborted(set, |opened| opened.ok().map(|(conn, _)| conn)).await;
    }

    pub(crate) async fn finish_aborted_coord_handshakes(
        set: JoinSet<(usize, Result<ProducerHandshake>)>,
    ) {
        finish_aborted(set, |(_, opened)| opened.ok().map(|(conn, _)| conn)).await;
    }

    /// Connect to every bootstrap server at once and keep the first to finish.
    pub(crate) async fn open_bootstrap(
        cfg: &ProducerConfig,
        deadline: Instant,
    ) -> Result<ProducerHandshake> {
        if let [addr] = cfg.bootstrap.as_slice() {
            return open_conn(addr, cfg, false, deadline).await;
        }
        let mut inflight = JoinSet::new();
        for addr in &cfg.bootstrap {
            let (cfg, addr) = (cfg.clone(), addr.clone());
            let _ = inflight.spawn(async move { open_conn(&addr, &cfg, false, deadline).await });
        }
        let mut found = Err(Error::protocol("all bootstrap servers failed"));
        while let Some(joined) = inflight.join_next().await {
            found = joined.unwrap_or_else(|error| {
                Err(Error::protocol(format!("bootstrap handshake: {error}")))
            });
            if found.is_ok() {
                break;
            }
        }
        Self::finish_aborted_bootstrap_handshakes(inflight).await;
        found
    }

    async fn new_until(cfg: ProducerConfig, deadline: Instant) -> Result<Self> {
        let cfg = checked_config(cfg)?;
        let (mut meta, offered) = Self::open_bootstrap(&cfg, deadline).await?;
        let versions = ProducerVersions::choose(&cfg, &offered)?;

        // Finding the coordinator and getting a producer id share the startup
        // deadline. Retries cannot extend it.
        let mut txn = None;
        let identity = if let Some(id) = cfg.transactional_id.as_deref() {
            txn = Some(find_txn_coordinator(&cfg, id, &mut meta, versions, deadline).await?);
            let find = versions.find_coordinator;
            init_transactional_id(&cfg, &mut txn, find, NO_IDENTITY, deadline).await?
        } else if cfg.enable_idempotence {
            init_idempotent_id(&cfg, &mut meta, versions.init_producer_id, deadline).await?
        } else {
            NO_IDENTITY
        };

        let worker_queue = (100_000 / cfg.connections.max(1)).max(4_096);
        let (shared, inputs) = Shared::new(cfg, meta, txn, versions, identity);
        shared.note_metadata_versions(&offered)?;
        let weak = Arc::downgrade(&shared);
        let meta = tokio::spawn(metadata_loop(weak.clone(), inputs.meta));
        let connect = tokio::spawn(connect_loop(weak.clone(), inputs.connect, worker_queue));
        let retry = tokio::spawn(retry_loop(weak, inputs.retry));
        *shared.meta_task.lock() = Some(Arc::new(meta));
        *shared.connect_task.lock() = Some(Arc::new(connect));
        *shared.retry_task.lock() = Some(Arc::new(retry));
        Ok(Self {
            inner: Arc::new(Inner { shared }),
        })
    }
}

/// Check the settings that connecting relies on and apply what they imply.
fn checked_config(mut cfg: ProducerConfig) -> Result<ProducerConfig> {
    if cfg.bootstrap.len() > 16 || cfg.client_id.len() > i16::MAX as usize {
        return Err(Error::protocol(
            "bootstrap/client ID exceeds discovery limit",
        ));
    }
    if !matches!(cfg.acks, -1..=1) {
        return Err(Error::protocol("acks must be -1, 0, or 1"));
    }
    cfg.bootstrap = crate::net::parse_and_validate_addresses(&cfg.bootstrap)?;
    if cfg.transactional_id.is_some() {
        cfg.enable_idempotence = true;
    }
    if cfg.enable_idempotence {
        cfg.acks = -1;
        cfg.max_in_flight = cfg.max_in_flight.min(5);
    }
    Ok(cfg)
}

impl ProducerVersions {
    /// Choose the version of each API that `cfg` needs from what a broker offers.
    fn choose(cfg: &ProducerConfig, offered: &ApiVersionsResponse) -> Result<Self> {
        let required = |api_key, name: &str, max| {
            pick(offered, api_key, 0, max)
                .ok_or_else(|| Error::Unsupported(format!("broker does not support {name}")))
        };
        let finalized = offered
            .finalized_features
            .iter()
            .any(|feature| feature.name == "transaction.version" && feature.max_version_level >= 2);
        let mut versions = Self {
            transaction_v2: finalized && pick(offered, END_TXN, 0, 5) == Some(5),
            find_coordinator: pick(offered, FIND_COORDINATOR, 0, 6),
            ..Self::default()
        };
        if cfg.transactional_id.is_some() {
            let _usable = required_find_coordinator(versions.find_coordinator)?;
            let newest = if versions.transaction_v2 { 5 } else { 4 };
            versions.add_partitions = required(ADD_PARTITIONS_TO_TXN, "AddPartitionsToTxn", 3)?;
            versions.add_offsets = required(ADD_OFFSETS_TO_TXN, "AddOffsetsToTxn", 4)?;
            versions.end_txn = required(END_TXN, "EndTxn", newest)?;
            versions.txn_offset_commit = required(TXN_OFFSET_COMMIT, "TxnOffsetCommit", newest)?;
        }
        if cfg.enable_idempotence {
            versions.init_producer_id = required(INIT_PRODUCER_ID, "InitProducerId", 6)?;
        }
        Ok(versions)
    }
}

/// Cancel tasks and wait until they stop, closing connections they had opened.
///
/// Abort only schedules cancellation. On a current-thread runtime a read
/// stays inside the broker until this caller yields.
async fn finish_aborted<T: 'static>(mut set: JoinSet<T>, opened: impl Fn(T) -> Option<BrokerConn>) {
    set.abort_all();
    let mut extra = 0u32;
    while !set.is_empty() && extra < 8 {
        tokio::select! {
            biased;
            joined = set.join_next() => {
                if let Some(mut conn) = joined.and_then(|task| task.ok()).and_then(&opened) {
                    retire_produce_conn(&mut conn).await;
                }
            }
            () = tokio::task::yield_now() => extra += 1,
        }
    }
    // An aborted task drops its socket when it is polled. The idle watch then
    // has to run before the broker sees the close.
    crate::net::settle_closed_socket().await;
}

/// Connect to the coordinator of `transactional_id`.
///
/// With one bootstrap server, the open metadata connection asks for it.
async fn find_txn_coordinator(
    cfg: &ProducerConfig,
    transactional_id: &str,
    meta: &mut BrokerConn,
    versions: ProducerVersions,
    deadline: Instant,
) -> Result<CoordinatorConnection> {
    let key_type = COORDINATOR_TRANSACTION;
    if cfg.bootstrap.len() != 1 {
        let lookup = CoordinatorLookup {
            cfg,
            key: transactional_id,
            key_type,
            deadline,
        };
        return lookup.discover().await;
    }
    let version = required_find_coordinator(versions.find_coordinator)?;
    let mut attempt = 0u32;
    let addr = loop {
        match find_coordinator(meta, version, transactional_id, key_type, deadline).await {
            Ok(addr) => break addr,
            Err(LookupFailure::TryNext(error)) if error.broker_code().is_some() => {}
            Err(failure) => return Err(failure.into_error()),
        }
        // A broker that leaves during the backoff must not stay unread until it ends.
        if watch_init_retry(cfg, meta, attempt, deadline).await {
            return Err(Error::Closed);
        }
        attempt = attempt.saturating_add(1);
    };
    let (conn, offered) = open_conn(&addr, cfg, false, deadline).await?;
    Ok(coordinator_connection(conn, &offered))
}

#[cfg(test)]
mod tests;
