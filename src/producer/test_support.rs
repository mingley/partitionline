//! Helpers for unit tests.

use super::config::ProducerConfig;
use super::connection::retire_owned_conn;
use super::identity::NO_IDENTITY;
use super::pending::Pending;
use super::pending::RecordSize;
use super::record::measure_record;
use super::shared::{ProducerVersions, Shared};
use super::transaction::partitions::TxnPartSet;
use super::worker::handle::WorkerAdmission;
use crate::error::Result;
use crate::net::BrokerConn;
use crate::producer::record::ProduceRecord;
use crate::producer::worker::handle::WorkerHandle;
use crate::protocol::api::{ApiVersion, ApiVersionsResponse};
use crate::protocol::api_keys::FIND_COORDINATOR;
use crate::protocol::group::{
    decode_find_coordinator_response, encode_find_coordinator_request_typed,
};
use bytes::BytesMut;
use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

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
    Shared::new(cfg, meta, None, ProducerVersions::default(), NO_IDENTITY).0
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

pub(crate) fn record_size(rec: &ProduceRecord) -> RecordSize {
    measure_record(&ProducerConfig::default(), rec).unwrap()
}
