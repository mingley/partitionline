//! Helpers for unit tests.

use super::config::ProducerConfig;
use super::connection::retire_owned_conn;
use super::pending::Pending;
use super::pending::RecordSize;
use super::record::measure_record;
use super::routes::FastRoutes;
use super::shared::Shared;
use super::sticky::StickyRecordBudget;
use super::transaction::partitions::TxnPartSet;
use super::worker::encode::encode_produce_body_async;
use super::worker::handle::WorkerAdmission;
use super::worker::ProduceGroupScratch;
use crate::cluster::Cluster;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::partitioner::StickyState;
use crate::producer::record::ProduceRecord;
use crate::producer::worker::handle::WorkerHandle;
use crate::protocol::api::{ApiVersion, ApiVersionsResponse, MetadataResponse};
use crate::protocol::api_keys::FIND_COORDINATOR;
use crate::protocol::group::{
    decode_find_coordinator_response, encode_find_coordinator_request_typed,
};
use crate::protocol::records::{CompressScratch, Compression, RecordBatch};
use bytes::BytesMut;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI16, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, Mutex, Notify};

#[cfg(test)]
pub(crate) fn known_api_versions(keys: &[ApiVersion]) -> ApiVersionsResponse {
    ApiVersionsResponse {
        error_code: 0,
        api_keys: keys.to_vec(),
        throttle_time_ms: 0,
        supported_features: Vec::new(),
        finalized_features_epoch: None,
        finalized_features: Vec::new(),
        zk_migration_ready: false,
    }
}

#[cfg(test)]
pub(crate) async fn read_producer_find(
    mut hop: BrokerConn,
    version: i16,
    key: &str,
    key_type: i8,
    timeout: Duration,
) -> Result<(BrokerConn, i16, i32, String, i32)> {
    let body = match hop
        .roundtrip(
            FIND_COORDINATOR,
            version,
            |buf| encode_find_coordinator_request_typed(buf, version, key, key_type),
            timeout,
        )
        .await
    {
        Ok(body) => body,
        Err(error) => {
            retire_owned_conn(hop).await;
            return Err(error);
        }
    };
    match decode_find_coordinator_response(&mut body.clone(), version) {
        Ok((err, node, host, port)) => Ok((hop, err, node, host, port)),
        Err(error) => {
            retire_owned_conn(hop).await;
            Err(error)
        }
    }
}

/// KL09-25: open one connection slot on demand instead of all `n_conn`
/// workers up front, so a 1-partition producer holds 1 worker socket.
#[cfg(test)]
pub(crate) fn test_shared(cfg: ProducerConfig, meta: BrokerConn) -> Arc<Shared> {
    let (meta_tx, _meta_rx) = mpsc::channel(1);
    let (connect_tx, _connect_rx) = mpsc::channel(1);
    let (retry_tx, _retry_rx) = mpsc::unbounded_channel();
    let sticky_policy = cfg.partitioner.arc().unkeyed_batching_policy();
    Arc::new(Shared {
        cfg: cfg.clone(),
        cluster: parking_lot::Mutex::new(Cluster::default()),
        meta: Mutex::new(meta),
        txn: Mutex::new(None),
        metadata_version: AtomicI16::new(0),
        api_keys: Vec::new(),
        produce_keys: parking_lot::Mutex::new(HashMap::new()),
        metadata_image: parking_lot::Mutex::new(MetadataResponse::blank()),
        transaction_v2: false,
        add_partitions_version: 0,
        add_offsets_version: 0,
        end_txn_version: 0,
        txn_offset_version: 0,
        find_coord_version: None,
        init_producer_id_version: 0,
        telemetry_version: AtomicI16::new(-1),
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
        producer_id: AtomicI64::new(RecordBatch::NO_PRODUCER_ID),
        producer_epoch: AtomicI16::new(RecordBatch::NO_PRODUCER_EPOCH),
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
        pre_send_fault: parking_lot::Mutex::new(None),
    })
}

#[cfg(test)]
pub(crate) fn remember_txn_part_owned(map: &mut TxnPartSet, topic: Arc<str>, partition: i32) {
    if let Some(parts) = map.get_mut(topic.as_ref()) {
        let _ = parts.insert(partition);
        return;
    }
    let mut parts = HashSet::new();
    let _ = parts.insert(partition);
    let _ = map.insert(topic, parts);
}

#[cfg(test)]
#[expect(
    clippy::too_many_arguments,
    reason = "produce body needs pid, epoch, seq, and batch knobs together"
)]
pub(crate) fn encode_produce_body(
    buf: &mut BytesMut,
    version: i16,
    acks: i16,
    timeout_ms: i32,
    groups: &mut [(Arc<str>, i32, Vec<Pending>)],
    topic_ids: &[(Arc<str>, [u8; 16])],
    compression: Compression,
    now: i64,
    producer_id: i64,
    producer_epoch: i16,
    transactional_id: Option<&str>,
    scratch: &mut CompressScratch,
    groups_scratch: &mut ProduceGroupScratch,
) -> Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| Error::protocol("produce encode runtime"))?
        .block_on(encode_produce_body_async(
            buf,
            version,
            acks,
            timeout_ms,
            groups,
            topic_ids,
            compression,
            now,
            producer_id,
            producer_epoch,
            0,
            transactional_id,
            scratch,
            groups_scratch,
        ))
}

pub(crate) fn queued(topic: &str, partition: Option<i32>) -> Pending {
    let now = Instant::now();
    let mut rec = ProduceRecord::to(topic);
    if let Some(partition) = partition {
        rec = rec.partition(partition);
    }
    {
        let size = record_size(&rec);
        Pending::new(rec, size, None, 0, now, Duration::ZERO)
    }
}

pub(crate) fn admission_worker(
    capacity: usize,
) -> (
    WorkerHandle,
    crate::producer::worker::queue::Receiver<Pending>,
) {
    let (data, rx) = crate::producer::worker::queue::channel(capacity);
    let (ctrl, _ctrl_rx) = mpsc::channel(1);
    (
        WorkerHandle::new(
            Arc::new(()),
            Arc::new(WorkerAdmission::new()),
            data,
            ctrl,
            Arc::new(tokio::spawn(std::future::pending())),
        ),
        rx,
    )
}

pub(crate) async fn stall_after_producer_api_versions(
    mut socket: tokio::net::TcpStream,
    saw_sasl: Arc<std::sync::atomic::AtomicBool>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn frame(socket: &mut tokio::net::TcpStream) -> Vec<u8> {
        let size = socket.read_i32().await.unwrap();
        assert!((8..=4096).contains(&size));
        let mut request = vec![0; usize::try_from(size).unwrap()];
        let _read = socket.read_exact(&mut request).await.unwrap();
        request
    }
    let request = frame(&mut socket).await;
    assert_eq!(i16::from_be_bytes(request[0..2].try_into().unwrap()), 18);
    assert_eq!(i16::from_be_bytes(request[2..4].try_into().unwrap()), 4);
    let keys = [
        ApiVersion {
            api_key: crate::protocol::api_keys::SASL_HANDSHAKE,
            min_version: 0,
            max_version: 1,
        },
        ApiVersion {
            api_key: crate::protocol::api_keys::SASL_AUTHENTICATE,
            min_version: 0,
            max_version: 2,
        },
    ];
    let mut body = BytesMut::new();
    crate::protocol::api::encode_api_versions_response(&mut body, 4, &known_api_versions(&keys))
        .unwrap();
    socket
        .write_i32(i32::try_from(4 + body.len()).unwrap())
        .await
        .unwrap();
    socket.write_all(&request[4..8]).await.unwrap();
    socket.write_all(&body).await.unwrap();
    let request = frame(&mut socket).await;
    assert_eq!(i16::from_be_bytes(request[0..2].try_into().unwrap()), 17);
    saw_sasl.store(true, Ordering::SeqCst);
    let mut buf = [0u8; 64];
    while matches!(socket.read(&mut buf).await, Ok(n) if n > 0) {}
}

pub(crate) struct MetadataRefreshExit(pub(crate) Arc<Shared>);

impl Drop for MetadataRefreshExit {
    fn drop(&mut self) {
        let _left = self
            .0
            .live_metadata_refreshes
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

pub(crate) fn record_size(rec: &ProduceRecord) -> RecordSize {
    measure_record(&ProducerConfig::default(), rec).unwrap()
}
