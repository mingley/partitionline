//! Connecting a new producer.

use super::complete::clone_err;
use super::config::ProducerConfig;
use super::connection::{
    open_conn_with_known_versions, open_conn_with_versions, pick, retire_produce_conn,
};
use super::coordinator::requests::{bounded_producer_config, timeout_remaining};
use super::coordinator::{
    coordinator_connection, discover_typed_coord, required_find_coordinator, CoordinatorConnection,
    ProducerHandshake, RediscoverProducer,
};
use super::identity::{init_producer_id_roundtrip, watch_init_retry};
use super::metadata::{
    publish_meta_err, refresh_queued_topics, watch_idle_metadata_socket, watch_idle_txn_socket,
};
use super::retry::retry_loop;
use super::routes::FastRoutes;
use super::shared::Shared;
use super::sticky::StickyRecordBudget;
use super::worker::handle::WorkerAdmission;
use super::worker::slots::connect_loop;
use super::{Inner, Producer};
use crate::cluster::Cluster;
use crate::error;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::partitioner::StickyState;
use crate::protocol::api::{ApiVersion, ApiVersionsResponse, MetadataResponse};
use crate::protocol::api_keys::{
    ADD_OFFSETS_TO_TXN, ADD_PARTITIONS_TO_TXN, END_TXN, FIND_COORDINATOR,
    GET_TELEMETRY_SUBSCRIPTIONS, INIT_PRODUCER_ID, METADATA, PRODUCE, TXN_OFFSET_COMMIT,
};
use crate::protocol::group::{
    decode_find_coordinator_response, encode_find_coordinator_request_typed,
    COORDINATOR_TRANSACTION,
};
use crate::protocol::idem::decode_init_producer_id_response;
use crate::protocol::records::RecordBatch;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI16, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, Mutex, Notify};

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

    /// Cancel handshakes that lost the bootstrap race and wait until they stop.
    ///
    /// Abort only schedules cancellation. On a current-thread runtime a read
    /// stays inside the broker until this caller yields.
    pub(crate) async fn finish_aborted_handshakes<T: 'static>(mut set: tokio::task::JoinSet<T>) {
        set.abort_all();
        let mut extra = 0u32;
        while !set.is_empty() {
            tokio::select! {
                biased;
                joined = set.join_next() => {
                    if joined.is_none() {
                        break;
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
        // The aborted task drops its socket when it is polled. The idle watch
        // then has to run before the broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    pub(crate) async fn finish_aborted_bootstrap_handshakes(
        mut set: tokio::task::JoinSet<Result<(BrokerConn, ApiVersionsResponse)>>,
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
                    if let Ok(Ok((mut conn, _))) = joined {
                        retire_produce_conn(&mut conn).await;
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
        // A cancelled handshake drops its socket when the task is polled. The
        // idle watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    pub(crate) async fn finish_aborted_coord_handshakes(
        mut set: tokio::task::JoinSet<(usize, Result<ProducerHandshake>)>,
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
                    if let Ok((_, Ok((mut conn, _)))) = joined {
                        retire_produce_conn(&mut conn).await;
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
        // A cancelled coordinator handshake drops its socket when the task is
        // polled. The idle watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    /// TCP, ApiVersions, and SASL on one bootstrap, bounded by `deadline`.
    async fn open_one_bootstrap(
        cfg: &ProducerConfig,
        addr: &str,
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
            let step = async {
                let remaining = timeout_remaining(deadline)?;
                let resp = tokio::time::timeout(
                    remaining,
                    crate::protocol::api::negotiate_api_versions(&mut conn, remaining),
                )
                .await
                .map_err(|_| Error::Timeout)??;
                crate::protocol::sasl::apply_api_keys(&mut conn, &resp.api_keys);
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
                Ok::<_, Error>(resp)
            }
            .await;
            match step {
                Ok(resp) => Ok((conn, resp)),
                Err(error) => {
                    retire_produce_conn(&mut conn).await;
                    Err(error)
                }
            }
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

    /// Handshake every bootstrap together and keep the first full success.
    ///
    /// Completed sibling handshakes contribute learned ranges; their sockets
    /// are retired. A later Produce socket performs its own negotiation.
    pub(crate) async fn open_bootstrap(
        cfg: &ProducerConfig,
        deadline: Instant,
    ) -> Result<(
        BrokerConn,
        ApiVersionsResponse,
        Vec<(String, Vec<ApiVersion>)>,
    )> {
        if cfg.bootstrap.len() <= 1 {
            let addr = cfg
                .bootstrap
                .first()
                .ok_or_else(|| Error::protocol("all bootstrap servers failed"))?;
            let (conn, resp) = Self::open_one_bootstrap(cfg, addr, deadline).await?;
            return Ok((conn, resp, Vec::new()));
        }
        let mut inflight = tokio::task::JoinSet::new();
        for addr in &cfg.bootstrap {
            let cfg = cfg.clone();
            let addr = addr.clone();
            let _ = inflight
                .spawn(async move { Producer::open_one_bootstrap(&cfg, &addr, deadline).await });
        }
        let mut last = Error::protocol("all bootstrap servers failed");
        let mut finished = Vec::new();
        while !inflight.is_empty() {
            let Some(joined) = inflight.join_next().await else {
                break;
            };
            match joined {
                Ok(Ok(opened)) => {
                    finished.push(opened);
                    let gather = deadline
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(5));
                    let gather_done = tokio::time::sleep(gather);
                    tokio::pin!(gather_done);
                    loop {
                        tokio::select! {
                            biased;
                            joined = inflight.join_next(), if !inflight.is_empty() => {
                                match joined {
                                    Some(Ok(Ok(opened))) => finished.push(opened),
                                    Some(Ok(Err(error))) => last = error,
                                    _ => {}
                                }
                            }
                            () = &mut gather_done => break,
                        }
                    }
                    break;
                }
                Ok(Err(error)) => last = error,
                Err(error) => last = Error::protocol(format!("bootstrap handshake: {error}")),
            }
        }
        Self::finish_aborted_bootstrap_handshakes(inflight).await;
        let mut rest = finished.into_iter();
        let Some((conn, resp)) = rest.next() else {
            return Err(last);
        };
        let mut learned = Vec::new();
        for (mut spare, versions) in rest {
            if !versions.api_keys.is_empty() {
                learned.push((spare.addr().to_string(), versions.api_keys));
            }
            retire_produce_conn(&mut spare).await;
        }
        Ok((conn, resp, learned))
    }

    async fn new_until(cfg: ProducerConfig, deadline: Instant) -> Result<Self> {
        if cfg.bootstrap.len() > 16 || cfg.client_id.len() > i16::MAX as usize {
            return Err(Error::protocol(
                "bootstrap/client ID exceeds discovery limit",
            ));
        }
        let mut cfg = cfg;
        if !matches!(cfg.acks, -1..=1) {
            return Err(Error::protocol("acks must be -1, 0, or 1"));
        }
        cfg.bootstrap = crate::net::parse_and_validate_addresses(&cfg.bootstrap)?;
        let (mut meta, resp, siblings) = Self::open_bootstrap(&cfg, deadline).await?;
        let mut versions = HashMap::new();
        for api in &resp.api_keys {
            let _prev = versions.insert(api.api_key, api.clone());
        }
        let mut cfg = cfg;
        if cfg.transactional_id.is_some() {
            cfg.enable_idempotence = true;
        }
        if cfg.enable_idempotence {
            cfg.acks = -1;
            cfg.max_in_flight = cfg.max_in_flight.min(5);
        }
        let find_coord_version = pick(&versions, FIND_COORDINATOR, 0, 6);
        if cfg.transactional_id.is_some() {
            let _version = required_find_coordinator(find_coord_version)?;
        }
        if let Some(pv) = pick(&versions, PRODUCE, 3, 13) {
            meta.set_produce_version(pv);
        }
        let metadata_version = pick(&versions, METADATA, 0, 13)
            .ok_or_else(|| Error::Unsupported("broker does not support Metadata".into()))?;
        let transaction_v2 =
            resp.finalized_features.iter().any(|feature| {
                feature.name == "transaction.version" && feature.max_version_level >= 2
            }) && pick(&versions, END_TXN, 0, 5) == Some(5);
        let transaction_max = if transaction_v2 { 5 } else { 4 };
        let (add_partitions_version, add_offsets_version, end_txn_version, txn_offset_version) =
            if cfg.transactional_id.is_some() {
                let add_p = pick(&versions, ADD_PARTITIONS_TO_TXN, 0, 3).ok_or_else(|| {
                    Error::Unsupported("broker does not support AddPartitionsToTxn".into())
                })?;
                let add_o = pick(&versions, ADD_OFFSETS_TO_TXN, 0, 4).ok_or_else(|| {
                    Error::Unsupported("broker does not support AddOffsetsToTxn".into())
                })?;
                let end = pick(&versions, END_TXN, 0, transaction_max)
                    .ok_or_else(|| Error::Unsupported("broker does not support EndTxn".into()))?;
                let toc =
                    pick(&versions, TXN_OFFSET_COMMIT, 0, transaction_max).ok_or_else(|| {
                        Error::Unsupported("broker does not support TxnOffsetCommit".into())
                    })?;
                (add_p, add_o, end, toc)
            } else {
                (0, 0, 0, 0)
            };

        let mut producer_id = RecordBatch::NO_PRODUCER_ID;
        let mut producer_epoch = RecordBatch::NO_PRODUCER_EPOCH;
        let mut init_producer_id_version = 0i16;
        // Coordinator discovery and producer-ID allocation continue the
        // startup deadline. Rediscovery and backoff cannot renew it.
        let mut txn = if let Some(tid) = cfg.transactional_id.as_deref() {
            let version = required_find_coordinator(find_coord_version)?;
            Some(if cfg.bootstrap.len() == 1 {
                // The bootstrap socket is already negotiated. FindCoordinator
                // runs there, then a dedicated coordinator socket is opened.
                discover_from_bootstrap(
                    &cfg,
                    &mut meta,
                    tid,
                    COORDINATOR_TRANSACTION,
                    version,
                    deadline,
                    &resp.api_keys,
                )
                .await?
            } else {
                let mut known_by_addr = HashMap::new();
                for (addr, keys) in &siblings {
                    if !keys.is_empty() {
                        let _stored = known_by_addr.insert(addr.clone(), keys.clone());
                    }
                }
                let meta_addr = meta.addr().to_string();
                discover_typed_coord(
                    &cfg,
                    tid,
                    COORDINATOR_TRANSACTION,
                    version,
                    deadline,
                    Some(&RediscoverProducer {
                        previous: &meta_addr,
                        previous_keys: &resp.api_keys,
                        bootstrap_keys: &resp.api_keys,
                        known_by_addr: &known_by_addr,
                    }),
                )
                .await?
            })
        } else {
            None
        };
        if cfg.enable_idempotence {
            let ipid_version = pick(&versions, INIT_PRODUCER_ID, 0, 6).ok_or_else(|| {
                Error::Unsupported("broker does not support InitProducerId".into())
            })?;
            let known_brokers = HashMap::new();
            let (body, ipid_version) = init_producer_id_roundtrip(
                &cfg,
                &mut txn,
                Some(&mut meta),
                ipid_version,
                find_coord_version,
                (RecordBatch::NO_PRODUCER_ID, RecordBatch::NO_PRODUCER_EPOCH),
                &resp.api_keys,
                &known_brokers,
                deadline,
            )
            .await?;
            init_producer_id_version = ipid_version;
            let (err, pid, epoch, ..) =
                decode_init_producer_id_response(&mut body.clone(), ipid_version)?;
            if err != 0 {
                return Err(Error::broker(err, "InitProducerId"));
            }
            if pid < 0 {
                return Err(Error::protocol("InitProducerId returned producer_id=-1"));
            }
            producer_id = pid;
            producer_epoch = epoch;
        }

        let n_conn = cfg.connections.max(1);
        let cap = (100_000 / n_conn).max(4_096);
        let (meta_tx, meta_rx) = mpsc::channel(8);
        let (connect_tx, connect_rx) = mpsc::channel(16);
        let (retry_tx, retry_rx) = mpsc::unbounded_channel();
        let sticky_policy = cfg.partitioner.arc().unkeyed_batching_policy();
        let mut seeded_keys = HashMap::new();
        if let Some(coord) = txn.as_ref() {
            if coord.conn.addr() != meta.addr() && !coord.keys.is_empty() {
                let _stored = seeded_keys.insert(coord.conn.addr().to_string(), coord.keys.clone());
            }
        }
        for (addr, keys) in siblings {
            if addr != meta.addr() && !keys.is_empty() && !seeded_keys.contains_key(&addr) {
                let _stored = seeded_keys.insert(addr, keys);
            }
        }
        let shared = Arc::new(Shared {
            cfg: cfg.clone(),
            cluster: parking_lot::Mutex::new(Cluster::default()),
            meta: Mutex::new(meta),
            txn: Mutex::new(txn),
            metadata_version: AtomicI16::new(metadata_version),
            api_keys: resp.api_keys.clone(),
            produce_keys: parking_lot::Mutex::new(seeded_keys),
            metadata_image: parking_lot::Mutex::new(MetadataResponse::blank()),
            transaction_v2,
            add_partitions_version,
            add_offsets_version,
            end_txn_version,
            txn_offset_version,
            find_coord_version,
            init_producer_id_version,
            telemetry_version: AtomicI16::new(
                pick(&versions, GET_TELEMETRY_SUBSCRIPTIONS, 0, 0).unwrap_or(-1),
            ),
            client_instance_id: parking_lot::Mutex::new(None),
            partitioner: cfg.partitioner.arc(),
            sticky: sticky_policy.map(|policy| {
                parking_lot::Mutex::new(StickyState::new(
                    policy,
                    cfg.produce_batch_bytes(),
                    cfg.batch_records,
                ))
            }),
            sticky_records: sticky_policy
                .map(|policy| Arc::new(StickyRecordBudget::new(policy.max_pending_records))),
            producer_id: AtomicI64::new(producer_id),
            producer_epoch: AtomicI16::new(producer_epoch),
            epoch_gen: AtomicU64::new(0),
            settled: parking_lot::Mutex::default(),
            restarts: parking_lot::Mutex::default(),
            epoch_bump_required: AtomicBool::new(false),
            txn_error_state: AtomicU64::new(0),
            txn_error: parking_lot::Mutex::new(None),
            seqs: parking_lot::Mutex::new(HashMap::new()),
            cache_nudge: Notify::new(),
            buffer_nudge: Notify::new(),
            meta_tx,
            connect_tx,
            retry_tx,
            retry_admission: WorkerAdmission::new(),
            meta_task: parking_lot::Mutex::new(None),
            connect_task: parking_lot::Mutex::new(None),
            retry_task: parking_lot::Mutex::new(None),
            last_meta_err: parking_lot::Mutex::new(None),
            meta_err_set: AtomicBool::new(false),
            nodes: parking_lot::Mutex::new(HashMap::new()),
            broker_throttles: parking_lot::Mutex::new(HashMap::new()),
            throttle_metrics: crate::metrics::ThrottleTracker::default(),
            reconnect_fails: parking_lot::Mutex::new(HashMap::new()),
            reconnect_busy: parking_lot::Mutex::new(HashSet::new()),
            reconnect_tasks: parking_lot::Mutex::new(Vec::new()),
            live_workers: AtomicUsize::new(0),
            live_metadata_refreshes: AtomicUsize::new(0),
            metadata_refreshes: parking_lot::Mutex::new(Vec::new()),
            retries_out: AtomicUsize::new(0),
            in_txn: AtomicBool::new(false),
            txn_partitions: parking_lot::Mutex::new(HashMap::new()),
            txn_added: parking_lot::Mutex::new(HashMap::new()),
            fast: parking_lot::RwLock::new(FastRoutes::default()),
            m_queued: AtomicU64::new(0),
            m_acked: AtomicU64::new(0),
            m_errors: AtomicU64::new(0),
            m_bytes: AtomicU64::new(0),
            buffered_bytes: AtomicU64::new(0),
            closed: Arc::new(AtomicBool::new(false)),
            ack_latency: crate::metrics::LatencyTracker::new(),
            interceptors: cfg.interceptors.clone(),
            topics: parking_lot::Mutex::new(HashMap::new()),
            pre_send_fault: parking_lot::Mutex::new(cfg.pre_send_fault),
        });
        let weak = Arc::downgrade(&shared);
        let meta_handle = tokio::spawn(async move {
            let mut meta_rx = meta_rx;
            let mut queued = Vec::new();
            loop {
                let Some(shared) = weak.upgrade() else {
                    break;
                };
                if shared.closed.load(Ordering::SeqCst) {
                    break;
                }
                tokio::select! {
                    biased;
                    topic = meta_rx.recv() => {
                        let Some(topic) = topic else {
                            break;
                        };
                        queued.clear();
                        queued.push(topic);
                        while let Ok(topic) = meta_rx.try_recv() {
                            queued.push(topic);
                        }
                        match refresh_queued_topics(
                            &shared,
                            &queued,
                            shared.cfg.request_timeout,
                        )
                        .await
                        {
                            None => {}
                            Some(Ok(())) => publish_meta_err(&shared, None),
                            Some(Err(error)) => {
                                publish_meta_err(&shared, Some(clone_err(&error)));
                            }
                        }
                        shared.cache_nudge.notify_waiters();
                    }
                    () = watch_idle_metadata_socket(&shared) => {}
                    () = watch_idle_txn_socket(&shared) => {}
                }
            }
        });
        let weak = Arc::downgrade(&shared);
        let connect_handle = tokio::spawn(async move {
            connect_loop(weak, connect_rx, cap).await;
        });
        let weak = Arc::downgrade(&shared);
        let retry_handle = tokio::spawn(retry_loop(weak, retry_rx));

        *shared.meta_task.lock() = Some(Arc::new(meta_handle));
        *shared.connect_task.lock() = Some(Arc::new(connect_handle));
        *shared.retry_task.lock() = Some(Arc::new(retry_handle));

        Ok(Self {
            inner: Arc::new(Inner { shared }),
        })
    }
}

async fn discover_from_bootstrap(
    cfg: &ProducerConfig,
    bootstrap: &mut BrokerConn,
    key: &str,
    key_type: i8,
    version: i16,
    deadline: Instant,
    keys: &[ApiVersion],
) -> Result<CoordinatorConnection> {
    let mut attempt = 0u32;
    loop {
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        let body = bootstrap
            .roundtrip(
                FIND_COORDINATOR,
                version,
                |buf| encode_find_coordinator_request_typed(buf, version, key, key_type),
                timeout_remaining(deadline)?,
            )
            .await?;
        let (err, _node, host, port) =
            decode_find_coordinator_response(&mut body.clone(), version)?;
        if err == 0 {
            let addr = crate::net::format_address(&host, port);
            let bounded = bounded_producer_config(cfg, deadline)?;
            if addr == bootstrap.addr() && !keys.is_empty() {
                let (conn, versions) =
                    open_conn_with_known_versions(&addr, &bounded, false, keys).await?;
                return Ok(coordinator_connection(conn, &versions));
            }
            let (conn, versions) = open_conn_with_versions(&addr, &bounded, false).await?;
            return Ok(coordinator_connection(conn, &versions));
        }
        if !error::coordinator_retriable(err) {
            return Err(Error::broker(err, "FindCoordinator"));
        }
        // The bootstrap socket stays open across these retries. A broker
        // that leaves during the backoff must not stay unread until it ends.
        if watch_init_retry(cfg, bootstrap, attempt, deadline).await {
            return Err(Error::Closed);
        }
        attempt = attempt.saturating_add(1);
    }
}

#[cfg(test)]
mod tests;
