use super::super::cleanup::abort_and_wait;
use super::super::connection::open_conn;
use super::super::identity::init_transactional_id;
use super::super::worker::acks::AckIndex;
use super::super::worker::handle::{Ctrl, WorkerAdmission, WorkerHandle};
use super::super::worker::slots::spawn_slot_worker;
use super::super::worker::throttle::BrokerThrottle;
use super::super::worker::{ProduceGroupScratch, Worker, WorkerLease};
use super::super::Inner;
use super::requests::{replace_txn_coordinator, txn_roundtrip};
use super::*;
use crate::producer::test_support::*;
use crate::protocol::api::encode_api_versions_response;
use crate::protocol::api_keys::{ADD_PARTITIONS_TO_TXN, METADATA, PRODUCE};
use crate::protocol::group::COORDINATOR_TRANSACTION;
use crate::protocol::idem::{decode_init_producer_id_request, encode_init_producer_id_response};
use crate::protocol::txn::decode_add_partitions_to_txn_response;
use crate::protocol::txn::{
    decode_add_partitions_to_txn_request, encode_add_partitions_to_txn_request,
    encode_add_partitions_to_txn_response, TxnPartitionsTopic,
};
use bytes::{Bytes, BytesMut};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::{oneshot, Notify};

struct ThirdLockFixture {
    shared: Arc<Shared>,
    listener: tokio::net::TcpListener,
    meta_peer: tokio::net::TcpStream,
    old_peer: tokio::net::TcpStream,
    new_peer: tokio::net::TcpStream,
    new: CoordinatorConnection,
    release: oneshot::Sender<()>,
    holder: tokio::task::JoinHandle<()>,
}

async fn third_lock_coordinator(
    listener: &tokio::net::TcpListener,
    name: &str,
) -> (CoordinatorConnection, tokio::net::TcpStream) {
    let addr = listener.local_addr().unwrap().to_string();
    let conn = BrokerConn::connect(&addr, name, Duration::from_secs(2))
        .await
        .unwrap();
    let (peer, _) = listener.accept().await.unwrap();
    (
        CoordinatorConnection {
            conn,
            init_producer_id_version: Some(3),
            keys: vec![ApiVersion {
                api_key: ADD_PARTITIONS_TO_TXN,
                min_version: 0,
                max_version: 0,
            }],
        },
        peer,
    )
}

async fn third_lock_fixture() -> ThirdLockFixture {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let meta = BrokerConn::connect(&addr, "third-meta", Duration::from_secs(2))
        .await
        .unwrap();
    let (meta_peer, _) = listener.accept().await.unwrap();
    let (old, old_peer) = third_lock_coordinator(&listener, "third-old").await;
    let (new, new_peer) = third_lock_coordinator(&listener, "third-new").await;
    let (acquired_tx, acquired_rx) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    let holder = tokio::spawn(old.conn.test_hold_stream(acquired_tx, release_rx));
    acquired_rx.await.unwrap();
    let shared = test_shared(ProducerConfig::default().transactional_id("third"), meta);
    *shared.txn.lock().await = Some(old);
    ThirdLockFixture {
        shared,
        listener,
        meta_peer,
        old_peer,
        new_peer,
        new,
        release,
        holder,
    }
}

#[tokio::test(flavor = "current_thread")]
async fn replacement_cancel_retains_closed_coordinator() {
    use std::task::Poll;

    let fixture = third_lock_fixture().await;
    let ThirdLockFixture {
        shared,
        listener: _listener,
        meta_peer: _meta_peer,
        old_peer: _old_peer,
        new_peer: _new_peer,
        new,
        release,
        holder,
    } = fixture;
    let mut call = Box::pin(replace_txn_coordinator(
        &shared,
        new,
        Instant::now() + Duration::from_secs(5),
    ));
    let pending = std::future::poll_fn(|cx| {
        Poll::Ready(std::future::Future::poll(call.as_mut(), cx).is_pending())
    })
    .await;
    assert!(pending);
    assert!(shared.txn.try_lock().is_err());
    println!("PL_REPLACEMENT_RETIREMENT_HELD");
    drop(call);
    let guard = shared.txn.lock().await;
    assert!(
        guard.as_ref().is_some_and(|coord| coord.conn.is_closed()),
        "PL_REPLACEMENT_CANCEL_EMPTIED_COORDINATOR"
    );
    drop(guard);
    assert!(release.send(()).is_ok());
    holder.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn replacement_timeout_retains_coordinator_and_recovers() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let fixture = third_lock_fixture().await;
    let ThirdLockFixture {
        shared,
        listener,
        meta_peer: _meta_peer,
        old_peer: _old_peer,
        new_peer: _new_peer,
        new,
        release,
        holder,
    } = fixture;
    println!("PL_REPLACEMENT_STREAM_HELD");
    let result = tokio::time::timeout(
        Duration::from_secs(4),
        replace_txn_coordinator(&shared, new, Instant::now() + Duration::from_millis(200)),
    )
    .await;
    assert!(
        matches!(result, Ok(Err(Error::Timeout))),
        "PL_REPLACEMENT_TIMEOUT_BROKEN"
    );
    let guard = shared.txn.lock().await;
    assert!(
        guard.as_ref().is_some_and(|coord| coord.conn.is_closed()),
        "PL_REPLACEMENT_TIMEOUT_EMPTIED_COORDINATOR"
    );
    drop(guard);
    assert!(release.send(()).is_ok());
    holder.await.unwrap();

    let (next, mut peer) = third_lock_coordinator(&listener, "third-recovered").await;
    let guard = replace_txn_coordinator(&shared, next, Instant::now() + Duration::from_secs(3))
        .await
        .unwrap();
    assert!(guard.as_ref().is_some_and(|coord| !coord.conn.is_closed()));
    drop(guard);
    let server_stop = Arc::new(Notify::new());
    let server_done = Arc::clone(&server_stop);
    let server = tokio::spawn(async move {
        let len = peer.read_i32().await.unwrap();
        assert!((8..=4096).contains(&len));
        let mut request = vec![0; usize::try_from(len).unwrap()];
        let _read = peer.read_exact(&mut request).await.unwrap();
        peer.write_i32(4).await.unwrap();
        peer.write_all(&request[4..8]).await.unwrap();
        server_done.notified().await;
    });
    let body = txn_roundtrip(
        &shared,
        ADD_PARTITIONS_TO_TXN,
        0,
        |_| Ok(()),
        Duration::from_secs(3),
        |_| Ok(0),
    )
    .await
    .unwrap();
    assert!(body.is_empty());
    server_stop.notify_one();
    server.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn replacement_wait_for_slot_obeys_deadline() {
    let fixture = third_lock_fixture().await;
    let ThirdLockFixture {
        shared,
        listener: _listener,
        meta_peer: _meta_peer,
        old_peer: _old_peer,
        new_peer: _new_peer,
        new,
        release,
        holder,
    } = fixture;
    let guard = shared.txn.lock().await;
    println!("PL_REPLACEMENT_SLOT_HELD");
    let result = tokio::time::timeout(
        Duration::from_secs(4),
        replace_txn_coordinator(&shared, new, Instant::now() + Duration::from_millis(200)),
    )
    .await;
    assert!(
        matches!(result, Ok(Err(Error::Timeout))),
        "PL_REPLACEMENT_SLOT_DEADLINE_BROKEN"
    );
    assert!(guard.as_ref().is_some_and(|coord| !coord.conn.is_closed()));
    drop(guard);
    assert!(release.send(()).is_ok());
    holder.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn closed_transaction_coordinator_does_not_use_stale_api_versions() {
    let fixture = third_lock_fixture().await;
    let ThirdLockFixture {
        shared,
        listener: _listener,
        meta_peer: _meta_peer,
        old_peer: _old_peer,
        new_peer: _new_peer,
        new: _new,
        release,
        holder,
    } = fixture;
    {
        let mut guard = shared.txn.lock().await;
        let old = guard.as_mut().unwrap();
        old.keys.clear();
        old.conn.close();
    }
    let result = txn_roundtrip(
        &shared,
        ADD_PARTITIONS_TO_TXN,
        0,
        |_| Ok(()),
        Duration::from_secs(2),
        |_| Ok(0),
    )
    .await;
    assert!(
        matches!(result, Err(Error::Unsupported(message)) if message.contains("transaction discovery requires")),
        "closed coordinator reused stale API versions"
    );
    assert!(release.send(()).is_ok());
    holder.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn closed_transaction_coordinator_rediscovers_for_epoch_bump() {
    let fixture = third_lock_fixture().await;
    let ThirdLockFixture {
        shared,
        listener: _listener,
        meta_peer: _meta_peer,
        old_peer: _old_peer,
        new_peer: _new_peer,
        new: _new,
        release,
        holder,
    } = fixture;
    let mut guard = shared.txn.lock().await;
    let old = guard.as_mut().unwrap();
    old.init_producer_id_version = None;
    old.conn.close();
    let result = init_transactional_id(
        &shared.cfg,
        &mut guard,
        None,
        (7, 0),
        Instant::now() + Duration::from_secs(2),
    )
    .await;
    assert!(
        matches!(result, Err(Error::Unsupported(message)) if message.contains("transaction discovery requires")),
        "closed coordinator reused stale InitProducerId versions"
    );
    drop(guard);
    assert!(release.send(()).is_ok());
    holder.await.unwrap();
}

struct ThirdDiscoveryMock {
    addr: String,
    finds: Arc<AtomicUsize>,
    adds: Arc<AtomicUsize>,
    inits: Arc<AtomicUsize>,
    old_closed: Arc<Notify>,
    stop: oneshot::Sender<()>,
    server: tokio::task::JoinHandle<()>,
}

async fn third_discovery_mock(retry_first_add: bool) -> ThirdDiscoveryMock {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let finds = Arc::new(AtomicUsize::new(0));
    let adds = Arc::new(AtomicUsize::new(0));
    let inits = Arc::new(AtomicUsize::new(0));
    let old_closed = Arc::new(Notify::new());
    let finds_task = Arc::clone(&finds);
    let adds_task = Arc::clone(&adds);
    let inits_task = Arc::clone(&inits);
    let closed_task = Arc::clone(&old_closed);
    let (stop, mut stop_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut clients = tokio::task::JoinSet::new();
        let mut accepted = 0_usize;
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted_socket = listener.accept() => {
                    let (mut socket, _) = accepted_socket.unwrap();
                    let initial = accepted == 0;
                    accepted += 1;
                    let finds = Arc::clone(&finds_task);
                    let adds = Arc::clone(&adds_task);
                    let inits = Arc::clone(&inits_task);
                    let closed = Arc::clone(&closed_task);
                    let _handler = clients.spawn(async move {
                        while let Ok(len) = socket.read_i32().await {
                            assert!((8..=65_536).contains(&len));
                            let mut frame = vec![0; usize::try_from(len).unwrap()];
                            if socket.read_exact(&mut frame).await.is_err() {
                                break;
                            }
                            let mut input = frame.as_slice();
                            let header = crate::protocol::header::decode_request_header(&mut input).unwrap();
                            let mut body = BytesMut::new();
                            match header.api_key {
                                crate::protocol::api_keys::API_VERSIONS => {
                                    let versions = ApiVersionsResponse {
                                        error_code: 0,
                                        api_keys: vec![
                                            ApiVersion { api_key: FIND_COORDINATOR, min_version: 1, max_version: 1 },
                                            ApiVersion { api_key: ADD_PARTITIONS_TO_TXN, min_version: 0, max_version: 0 },
                                            ApiVersion { api_key: INIT_PRODUCER_ID, min_version: 3, max_version: 3 },
                                        ],
                                        throttle_time_ms: 0,
                                        supported_features: Vec::new(),
                                        finalized_features_epoch: None,
                                        finalized_features: Vec::new(),
                                        zk_migration_ready: false,
                                    };
                                    encode_api_versions_response(&mut body, header.api_version, &versions).unwrap();
                                }
                                FIND_COORDINATOR => {
                                    let _old = finds.fetch_add(1, Ordering::SeqCst);
                                    crate::protocol::group::encode_find_coordinator_response(
                                        &mut body,
                                        header.api_version,
                                        1,
                                        "127.0.0.1",
                                        i32::from(address.port()),
                                        "third",
                                    ).unwrap();
                                }
                                ADD_PARTITIONS_TO_TXN => {
                                    let (tid, pid, epoch, topics) =
                                        decode_add_partitions_to_txn_request(&mut input, header.api_version).unwrap();
                                    assert_eq!((tid.as_str(), pid, epoch), ("third", 7, 1));
                                    assert_eq!(topics.len(), 1);
                                    assert_eq!(topics[0].topic, "events");
                                    assert_eq!(topics[0].partitions, vec![0]);
                                    let call = adds.fetch_add(1, Ordering::SeqCst);
                                    let error = if retry_first_add && call == 0 {
                                        error::NOT_COORDINATOR
                                    } else {
                                        0
                                    };
                                    encode_add_partitions_to_txn_response(&mut body, header.api_version, &topics, error).unwrap();
                                }
                                INIT_PRODUCER_ID => {
                                    let (tid, _timeout, pid, epoch) =
                                        decode_init_producer_id_request(&mut input, header.api_version).unwrap();
                                    assert_eq!(tid.as_deref(), Some("third"));
                                    assert_eq!((pid, epoch), (7, 1));
                                    let _old = inits.fetch_add(1, Ordering::SeqCst);
                                    encode_init_producer_id_response(&mut body, header.api_version, 0, 7, 2).unwrap();
                                }
                                other => panic!("unexpected mock API {other}"),
                            }
                            let mut response = Vec::new();
                            response.extend_from_slice(&header.correlation_id.to_be_bytes());
                            if crate::protocol::header::response_header_version(header.api_key, header.api_version) >= 1 {
                                response.push(0);
                            }
                            response.extend_from_slice(&body);
                            if socket.write_i32(i32::try_from(response.len()).unwrap()).await.is_err()
                                || socket.write_all(&response).await.is_err()
                            {
                                break;
                            }
                        }
                        if initial {
                            closed.notify_one();
                        }
                    });
                }
            }
        }
        clients.abort_all();
        while let Some(result) = clients.join_next().await {
            if let Err(error) = result {
                assert!(error.is_cancelled(), "mock broker handler failed: {error}");
            }
        }
    });
    ThirdDiscoveryMock {
        addr: address.to_string(),
        finds,
        adds,
        inits,
        old_closed,
        stop,
        server,
    }
}

async fn third_discovery_shared(addr: &str) -> (Arc<Shared>, tokio::net::TcpStream) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let meta_addr = listener.local_addr().unwrap().to_string();
    let meta = BrokerConn::connect(&meta_addr, "third-meta", Duration::from_secs(2))
        .await
        .unwrap();
    let (peer, _) = listener.accept().await.unwrap();
    let config = ProducerConfig::bootstrap([addr.to_owned()]).transactional_id("third");
    let mut shared = test_shared(config, meta);
    Arc::get_mut(&mut shared).unwrap().versions.find_coordinator = Some(1);
    (shared, peer)
}

async fn third_discovery_add(shared: &Shared) -> Result<Bytes> {
    let topics = vec![TxnPartitionsTopic {
        topic: "events".into(),
        partitions: vec![0],
    }];
    txn_roundtrip(
        shared,
        ADD_PARTITIONS_TO_TXN,
        0,
        |buf| encode_add_partitions_to_txn_request(buf, 0, "third", 7, 1, &topics),
        Duration::from_secs(5),
        |mut body| decode_add_partitions_to_txn_response(&mut body, 0),
    )
    .await
}

#[tokio::test(flavor = "current_thread")]
async fn replacement_rediscovery_retries_real_coordinator_rpc() {
    let mock = third_discovery_mock(true).await;
    let (shared, _meta_peer) = third_discovery_shared(&mock.addr).await;
    let old = BrokerConn::connect(&mock.addr, "third-old", Duration::from_secs(2))
        .await
        .unwrap();
    *shared.txn.lock().await = Some(CoordinatorConnection {
        conn: old,
        init_producer_id_version: Some(3),
        keys: vec![ApiVersion {
            api_key: ADD_PARTITIONS_TO_TXN,
            min_version: 0,
            max_version: 0,
        }],
    });
    let body = third_discovery_add(&shared).await.unwrap();
    let mut input = body.as_ref();
    assert_eq!(
        crate::protocol::txn::decode_add_partitions_to_txn_response(&mut input, 0).unwrap(),
        0
    );
    assert_eq!(mock.adds.load(Ordering::SeqCst), 2);
    assert!(mock.finds.load(Ordering::SeqCst) >= 1);
    tokio::time::timeout(Duration::from_secs(3), mock.old_closed.notified())
        .await
        .unwrap();
    assert!(mock.stop.send(()).is_ok());
    mock.server.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn missing_transaction_coordinator_rediscovers_before_rpc() {
    let mock = third_discovery_mock(false).await;
    let (shared, _meta_peer) = third_discovery_shared(&mock.addr).await;
    assert!(shared.txn.lock().await.is_none());
    let body = third_discovery_add(&shared).await.unwrap();
    let mut input = body.as_ref();
    assert_eq!(
        crate::protocol::txn::decode_add_partitions_to_txn_response(&mut input, 0).unwrap(),
        0
    );
    assert_eq!(mock.adds.load(Ordering::SeqCst), 1);
    assert!(mock.finds.load(Ordering::SeqCst) >= 1);
    assert!(shared.txn.lock().await.is_some());
    assert!(mock.stop.send(()).is_ok());
    mock.server.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn closed_transaction_coordinator_rediscovers_and_bumps_epoch() {
    let mock = third_discovery_mock(false).await;
    let (shared, _meta_peer) = third_discovery_shared(&mock.addr).await;
    let mut old = BrokerConn::connect(&mock.addr, "third-old", Duration::from_secs(2))
        .await
        .unwrap();
    old.close();
    *shared.txn.lock().await = Some(CoordinatorConnection {
        conn: old,
        init_producer_id_version: None,
        keys: Vec::new(),
    });
    let mut guard = shared.txn.lock().await;
    let identity = init_transactional_id(
        &shared.cfg,
        &mut guard,
        Some(1),
        (7, 1),
        Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(identity, (7, 2));
    assert_eq!(mock.inits.load(Ordering::SeqCst), 1);
    assert!(mock.finds.load(Ordering::SeqCst) >= 1);
    assert!(guard.as_ref().is_some_and(|coord| !coord.conn.is_closed()));
    drop(guard);
    assert!(mock.stop.send(()).is_ok());
    mock.server.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn txn_roundtrip_times_out_waiting_for_initial_lock() {
    use std::task::Poll;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let meta = BrokerConn::connect(&addr, "lock-test", Duration::from_secs(1))
        .await
        .unwrap();
    let (_peer, _) = listener.accept().await.unwrap();
    let shared = test_shared(
        ProducerConfig::default().transactional_id("lock-test"),
        meta,
    );
    let guard = shared.txn.lock().await;
    let encodes = AtomicUsize::new(0);
    let mut call = Box::pin(txn_roundtrip(
        &shared,
        ADD_PARTITIONS_TO_TXN,
        0,
        |_| {
            let _old = encodes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        },
        Duration::from_secs(2),
        |_| Ok(0),
    ));
    let pending = std::future::poll_fn(|cx| {
        Poll::Ready(std::future::Future::poll(call.as_mut(), cx).is_pending())
    })
    .await;
    assert!(pending, "first roundtrip did not reach its lock wait");
    println!("PL_FIRST_LOCK_HELD");

    let result = tokio::time::timeout(Duration::from_secs(8), call.as_mut()).await;
    assert!(
        matches!(result, Ok(Err(Error::Timeout))),
        "PL_FIRST_DEADLINE_BROKEN"
    );
    assert_eq!(encodes.load(Ordering::SeqCst), 0);
    drop(call);
    drop(guard);
    let unlocked = tokio::time::timeout(Duration::from_secs(5), shared.txn.lock())
        .await
        .unwrap();
    assert!(unlocked.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn txn_roundtrip_contended_after_canceled_waiter() {
    use std::task::Poll;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let meta = BrokerConn::connect(&addr, "meta", Duration::from_secs(1))
        .await
        .unwrap();
    let (_meta_peer, _) = listener.accept().await.unwrap();
    let coord = BrokerConn::connect(&addr, "coord", Duration::from_secs(1))
        .await
        .unwrap();
    let (mut coord_peer, _) = listener.accept().await.unwrap();
    let shared = test_shared(
        ProducerConfig::default().transactional_id("lock-test"),
        meta,
    );
    *shared.txn.lock().await = Some(CoordinatorConnection {
        conn: coord,
        init_producer_id_version: None,
        keys: vec![ApiVersion {
            api_key: ADD_PARTITIONS_TO_TXN,
            min_version: 0,
            max_version: 0,
        }],
    });

    let server_stop = Arc::new(Notify::new());
    let server_done = Arc::clone(&server_stop);
    let server = tokio::spawn(async move {
        let len = coord_peer.read_i32().await.unwrap();
        assert!((8..=4096).contains(&len));
        let mut request = vec![0; usize::try_from(len).unwrap()];
        let _read = coord_peer.read_exact(&mut request).await.unwrap();
        coord_peer.write_i32(4).await.unwrap();
        coord_peer.write_all(&request[4..8]).await.unwrap();
        server_done.notified().await;
    });

    let guard = shared.txn.lock().await;
    let encodes = AtomicUsize::new(0);
    let mut canceled = Box::pin(txn_roundtrip(
        &shared,
        ADD_PARTITIONS_TO_TXN,
        0,
        |_| {
            let _old = encodes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        },
        Duration::from_secs(10),
        |_| Ok(0),
    ));
    let pending = std::future::poll_fn(|cx| {
        Poll::Ready(std::future::Future::poll(canceled.as_mut(), cx).is_pending())
    })
    .await;
    assert!(pending, "canceled caller never waited for the lock");

    let mut call = Box::pin(txn_roundtrip(
        &shared,
        ADD_PARTITIONS_TO_TXN,
        0,
        |_| {
            let _old = encodes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        },
        Duration::from_secs(10),
        |_| Ok(0),
    ));
    let pending = std::future::poll_fn(|cx| {
        Poll::Ready(std::future::Future::poll(call.as_mut(), cx).is_pending())
    })
    .await;
    assert!(pending, "replacement caller never waited for the lock");
    drop(canceled);
    assert_eq!(encodes.load(Ordering::SeqCst), 0);
    drop(guard);

    let result = tokio::time::timeout(Duration::from_secs(5), call.as_mut())
        .await
        .unwrap()
        .unwrap();
    drop(call);
    assert!(result.is_empty());
    assert_eq!(encodes.load(Ordering::SeqCst), 1);
    server_stop.notify_one();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn a_raced_coordinator_lookup_lets_the_other_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncReadExt;

    let first = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let first_addr = first.local_addr().unwrap().to_string();
    let second_addr = second.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let first_flag = Arc::clone(&open);
    let second_flag = Arc::clone(&open);
    let first_peer = tokio::spawn(async move {
        use tokio::io::AsyncWriteExt;
        let Ok((mut socket, _)) = first.accept().await else {
            return;
        };
        let _started = first_flag.fetch_add(1, Ordering::SeqCst);
        let mut size_buf = [0u8; 4];
        if socket.read_exact(&mut size_buf).await.is_ok() {
            let size = usize::try_from(i32::from_be_bytes(size_buf).max(0))
                .expect("nonnegative test frame size fits usize");
            let mut request = vec![0u8; size];
            if socket.read_exact(&mut request).await.is_ok() {
                if let Some(bytes) = request.get(4..8) {
                    let correlation = i32::from_be_bytes([
                        bytes.first().copied().unwrap_or(0),
                        bytes.get(1).copied().unwrap_or(0),
                        bytes.get(2).copied().unwrap_or(0),
                        bytes.get(3).copied().unwrap_or(0),
                    ]);
                    let mut response = Vec::with_capacity(8);
                    response.extend_from_slice(&4i32.to_be_bytes());
                    response.extend_from_slice(&correlation.to_be_bytes());
                    let _wrote = socket.write_all(&response).await;
                }
            }
        }
        let mut buf = [0u8; 8];
        loop {
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        let _left = first_flag.fetch_sub(1, Ordering::SeqCst);
    });
    let second_peer = tokio::spawn(async move {
        let Ok((mut socket, _)) = second.accept().await else {
            return;
        };
        let _started = second_flag.fetch_add(1, Ordering::SeqCst);
        let mut buf = [0u8; 8];
        loop {
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        let _left = second_flag.fetch_sub(1, Ordering::SeqCst);
    });
    let cfg = ProducerConfig::bootstrap([first_addr.clone(), second_addr.clone()]);
    let _found = CoordinatorLookup {
        cfg: &cfg,
        key: "group",
        key_type: crate::protocol::group::COORDINATOR_GROUP,
        deadline: Instant::now() + Duration::from_secs(2),
    }
    .discover_raced()
    .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "a raced coordinator lookup left a broker blocked in a read"
    );
    first_peer.abort();
    second_peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn a_bad_producer_lookup_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        let _started = flag.fetch_add(1, Ordering::SeqCst);
        let mut size_buf = [0u8; 4];
        if socket.read_exact(&mut size_buf).await.is_ok() {
            let size = usize::try_from(i32::from_be_bytes(size_buf).max(0))
                .expect("nonnegative test frame size fits usize");
            let mut request = vec![0u8; size];
            if socket.read_exact(&mut request).await.is_ok() {
                if let Some(bytes) = request.get(4..8) {
                    let correlation = i32::from_be_bytes([
                        bytes.first().copied().unwrap_or(0),
                        bytes.get(1).copied().unwrap_or(0),
                        bytes.get(2).copied().unwrap_or(0),
                        bytes.get(3).copied().unwrap_or(0),
                    ]);
                    let mut response = Vec::with_capacity(8);
                    response.extend_from_slice(&4i32.to_be_bytes());
                    response.extend_from_slice(&correlation.to_be_bytes());
                    let _wrote = socket.write_all(&response).await;
                }
            }
        }
        let mut buf = [0u8; 8];
        loop {
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        let _left = flag.fetch_sub(1, Ordering::SeqCst);
    });
    let conn = BrokerConn::connect(&addr, "bad-produce-lookup", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let _found = read_producer_find(
        conn,
        1,
        "group",
        crate::protocol::group::COORDINATOR_GROUP,
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "a bad producer lookup left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn a_producer_coordinator_lookup_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        let _started = flag.fetch_add(1, Ordering::SeqCst);
        let mut size_buf = [0u8; 4];
        if socket.read_exact(&mut size_buf).await.is_err() {
            return;
        }
        let size = usize::try_from(i32::from_be_bytes(size_buf).max(0))
            .expect("nonnegative test frame size fits usize");
        let mut request = vec![0u8; size];
        if socket.read_exact(&mut request).await.is_err() {
            return;
        }
        let correlation = request.get(4..8).map(|bytes| {
            i32::from_be_bytes([
                bytes.first().copied().unwrap_or(0),
                bytes.get(1).copied().unwrap_or(0),
                bytes.get(2).copied().unwrap_or(0),
                bytes.get(3).copied().unwrap_or(0),
            ])
        });
        if let Some(correlation) = correlation {
            let mut response = Vec::with_capacity(8);
            response.extend_from_slice(&4i32.to_be_bytes());
            response.extend_from_slice(&correlation.to_be_bytes());
            if socket.write_all(&response).await.is_err() {
                return;
            }
        }
        let mut buf = [0u8; 8];
        loop {
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        let _left = flag.fetch_sub(1, Ordering::SeqCst);
    });
    let conn = BrokerConn::connect(&addr, "producer-lookup", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let cfg = ProducerConfig::bootstrap(["127.0.0.1:9"]);
    let versions = known_api_versions(&[ApiVersion {
        api_key: FIND_COORDINATOR,
        min_version: 1,
        max_version: 1,
    }]);
    let _found = CoordinatorLookup {
        cfg: &cfg,
        key: "group",
        key_type: crate::protocol::group::COORDINATOR_GROUP,
        deadline: Instant::now() + Duration::from_secs(2),
    }
    .ask((conn, versions), &mut [])
    .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "a producer coordinator lookup left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn replacing_a_coordinator_socket_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        let _started = flag.fetch_add(1, Ordering::SeqCst);
        let mut buf = [0u8; 8];
        loop {
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        let _left = flag.fetch_sub(1, Ordering::SeqCst);
    });
    let conn = BrokerConn::connect(&addr, "coord-replace", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    retire_owned_conn(conn).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "replacing a coordinator socket left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn idle_replacement_timeout_closes_the_socket() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let open_flag = Arc::clone(&open);
    let saw_sasl = Arc::new(AtomicBool::new(false));
    let peer_saw_sasl = Arc::clone(&saw_sasl);
    let peer = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let _started = open_flag.fetch_add(1, Ordering::SeqCst);
        stall_after_producer_api_versions(sock, peer_saw_sasl).await;
        let _left = open_flag.fetch_sub(1, Ordering::SeqCst);
    });
    let mut cfg = ProducerConfig::bootstrap([addr.clone()]);
    cfg.request_timeout = Duration::from_millis(200);
    cfg.connect_timeout = Duration::from_millis(200);
    cfg.sasl_plain = Some(("user".into(), "pass".into()));
    let result = open_conn(
        &addr,
        &cfg,
        false,
        Instant::now() + Duration::from_millis(200),
    )
    .await;
    assert!(matches!(result, Err(Error::Timeout)));
    assert!(saw_sasl.load(Ordering::SeqCst));
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "idle replacement left the socket open"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn failed_lookup_finishes_the_speculative_transaction_dial() {
    use tokio::io::AsyncReadExt;

    let lookup = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let lookup_addr = lookup.local_addr().unwrap().to_string();
    let lookup_peer = tokio::spawn(async move {
        let (mut sock, _) = lookup.accept().await.unwrap();
        let mut buf = [0u8; 64];
        loop {
            match sock.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let slow = listener.local_addr().unwrap().to_string();
    let dropped = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&dropped);
    let peer = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 64];
        loop {
            match sock.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        flag.store(true, Ordering::SeqCst);
    });
    let mut cfg = ProducerConfig::bootstrap([lookup_addr]);
    cfg.request_timeout = Duration::from_millis(200);
    cfg.connect_timeout = Duration::from_millis(200);
    let result = CoordinatorLookup {
        cfg: &cfg,
        key: "txn",
        key_type: COORDINATOR_TRANSACTION,
        deadline: Instant::now() + Duration::from_millis(200),
    }
    .rediscover(&slow)
    .await;
    assert!(result.is_err(), "the stalled lookup should fail");
    assert!(
        dropped.load(Ordering::SeqCst),
        "lookup left the speculative transaction dial blocked in a broker read"
    );
    peer.abort();
    lookup_peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn transaction_discovery_timeout_closes_the_bootstrap_socket() {
    use std::sync::atomic::AtomicUsize;
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let open_flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            let _started = open_flag.fetch_add(1, Ordering::SeqCst);
            let open_flag = Arc::clone(&open_flag);
            let _reader = tokio::spawn(async move {
                let mut buf = [0u8; 64];
                loop {
                    match sock.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => continue,
                    }
                }
                let _left = open_flag.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    let mut cfg = ProducerConfig::bootstrap([addr]);
    cfg.request_timeout = Duration::from_millis(200);
    cfg.connect_timeout = Duration::from_millis(200);
    let result = CoordinatorLookup {
        cfg: &cfg,
        key: "txn",
        key_type: COORDINATOR_TRANSACTION,
        deadline: Instant::now() + Duration::from_millis(200),
    }
    .discover()
    .await;
    assert!(result.is_err(), "transaction discovery should time out");
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "discovery left the bootstrap socket blocked in a broker read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn startup_timeout_finishes_the_bootstrap_dial() {
    use std::sync::atomic::AtomicUsize;
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let open_flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            let _started = open_flag.fetch_add(1, Ordering::SeqCst);
            let open_flag = Arc::clone(&open_flag);
            let _reader = tokio::spawn(async move {
                let mut buf = [0u8; 64];
                loop {
                    match sock.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => continue,
                    }
                }
                let _left = open_flag.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    let mut cfg = ProducerConfig::bootstrap([addr]);
    cfg.request_timeout = Duration::from_millis(200);
    cfg.connect_timeout = Duration::from_millis(200);
    let result = crate::Producer::new(cfg).await;
    assert!(result.is_err(), "startup should time out");
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "startup left the bootstrap dial blocked in a broker read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn a_closed_producer_lets_the_produce_socket_leave() {
    use crate::net::BrokerConn;
    use crate::protocol::api::{encode_api_versions_response, ApiVersion, ApiVersionsResponse};
    use parking_lot::Mutex as SlotMutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::new(AtomicUsize::new(0));
    let slot: Arc<SlotMutex<Option<Arc<Shared>>>> = Arc::new(SlotMutex::new(None));
    let flag = Arc::clone(&open);
    let accepted_flag = Arc::clone(&accepted);
    let peer_slot = Arc::clone(&slot);
    let peer = tokio::spawn(async move {
        let mut first = true;
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let _accepted = accepted_flag.fetch_add(1, Ordering::SeqCst);
            if first {
                first = false;
                let _held = tokio::spawn(async move {
                    let mut buf = [0u8; 8];
                    loop {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => continue,
                        }
                    }
                });
                continue;
            }
            let flag = Arc::clone(&flag);
            let peer_slot = Arc::clone(&peer_slot);
            let _started = flag.fetch_add(1, Ordering::SeqCst);
            let _reader = tokio::spawn(async move {
                let mut size_buf = [0u8; 4];
                if socket.read_exact(&mut size_buf).await.is_ok() {
                    let size = usize::try_from(i32::from_be_bytes(size_buf).max(0))
                        .expect("nonnegative test frame size fits usize");
                    let mut request = vec![0u8; size];
                    if socket.read_exact(&mut request).await.is_ok() {
                        if let Some(bytes) = request.get(4..8) {
                            let correlation = i32::from_be_bytes([
                                bytes.first().copied().unwrap_or(0),
                                bytes.get(1).copied().unwrap_or(0),
                                bytes.get(2).copied().unwrap_or(0),
                                bytes.get(3).copied().unwrap_or(0),
                            ]);
                            let mut body = bytes::BytesMut::new();
                            let encoded = encode_api_versions_response(
                                &mut body,
                                4,
                                &ApiVersionsResponse {
                                    error_code: 0,
                                    api_keys: vec![
                                        ApiVersion {
                                            api_key: METADATA,
                                            min_version: 0,
                                            max_version: 0,
                                        },
                                        ApiVersion {
                                            api_key: PRODUCE,
                                            min_version: 3,
                                            max_version: 12,
                                        },
                                    ],
                                    throttle_time_ms: 0,
                                    supported_features: Vec::new(),
                                    finalized_features_epoch: None,
                                    finalized_features: Vec::new(),
                                    zk_migration_ready: false,
                                },
                            );
                            if encoded.is_ok() {
                                let mut response = Vec::new();
                                let len = i32::try_from(4 + body.len()).unwrap_or(0);
                                response.extend_from_slice(&len.to_be_bytes());
                                response.extend_from_slice(&correlation.to_be_bytes());
                                response.extend_from_slice(&body);
                                let _wrote = socket.write_all(&response).await;
                            }
                        }
                    }
                }
                if let Some(shared) = peer_slot.lock().clone() {
                    shared.closed.store(true, Ordering::SeqCst);
                }
                let mut buf = [0u8; 8];
                loop {
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => continue,
                    }
                }
                let _left = flag.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    let meta = BrokerConn::connect(&addr, "closed-produce", Duration::from_secs(2))
        .await
        .unwrap();
    while accepted.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let cfg = ProducerConfig::bootstrap([addr.clone()]);
    let shared = test_shared(cfg, meta);
    *slot.lock() = Some(Arc::clone(&shared));
    let opened = spawn_slot_worker(&shared, 1, &addr, 8).await;
    assert!(
        matches!(opened, Err(crate::Error::Closed)),
        "the dial should stop because the producer is closed"
    );
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "a closed producer left the produce socket blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn an_unusable_produce_replacement_lets_the_broker_leave() {
    use crate::net::BrokerConn;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let accepted_flag = Arc::clone(&accepted);
    let peer = tokio::spawn(async move {
        let mut seen = 0usize;
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let _accepted = accepted_flag.fetch_add(1, Ordering::SeqCst);
            seen += 1;
            if seen < 3 {
                let _held = tokio::spawn(async move {
                    let mut buf = [0u8; 8];
                    loop {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => continue,
                        }
                    }
                });
                continue;
            }
            let flag = Arc::clone(&flag);
            let _started = flag.fetch_add(1, Ordering::SeqCst);
            let _reader = tokio::spawn(async move {
                let mut size_buf = [0u8; 4];
                if socket.read_exact(&mut size_buf).await.is_ok() {
                    let size = usize::try_from(i32::from_be_bytes(size_buf).max(0))
                        .expect("nonnegative test frame size fits usize");
                    let mut request = vec![0u8; size];
                    if socket.read_exact(&mut request).await.is_ok() {
                        if let Some(bytes) = request.get(4..8) {
                            let correlation = i32::from_be_bytes([
                                bytes.first().copied().unwrap_or(0),
                                bytes.get(1).copied().unwrap_or(0),
                                bytes.get(2).copied().unwrap_or(0),
                                bytes.get(3).copied().unwrap_or(0),
                            ]);
                            let mut body = bytes::BytesMut::new();
                            let encoded = encode_api_versions_response(
                                &mut body,
                                4,
                                &ApiVersionsResponse {
                                    error_code: 0,
                                    api_keys: Vec::new(),
                                    throttle_time_ms: 0,
                                    supported_features: Vec::new(),
                                    finalized_features_epoch: None,
                                    finalized_features: Vec::new(),
                                    zk_migration_ready: false,
                                },
                            );
                            if encoded.is_ok() {
                                let mut response = Vec::new();
                                let len = i32::try_from(4 + body.len()).unwrap_or(0);
                                response.extend_from_slice(&len.to_be_bytes());
                                response.extend_from_slice(&correlation.to_be_bytes());
                                response.extend_from_slice(&body);
                                let _wrote = socket.write_all(&response).await;
                            }
                        }
                    }
                }
                let mut buf = [0u8; 8];
                loop {
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => continue,
                    }
                }
                let _left = flag.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    let meta = BrokerConn::connect(&addr, "replace-meta", Duration::from_secs(2))
        .await
        .unwrap();
    let conn = BrokerConn::connect(&addr, "replace-produce", Duration::from_secs(2))
        .await
        .unwrap();
    while accepted.load(Ordering::SeqCst) < 2 {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(Duration::from_millis(2)).await;
    let cfg =
        ProducerConfig::bootstrap([addr.clone()]).connections_max_idle(Duration::from_nanos(1));
    let shared = test_shared(cfg, meta);
    let (_data_tx, data_rx) = crate::producer::worker::queue::channel(1);
    let (_ctrl_tx, ctrl_rx) = tokio::sync::mpsc::channel(1);
    let mut worker = Worker {
        id: Arc::new(()),
        admission: Arc::new(WorkerAdmission::new()),
        node_id: 1,
        throttle: Arc::new(BrokerThrottle {
            active: AtomicBool::new(false),
            until: parking_lot::Mutex::new(None),
        }),
        conn,
        data: data_rx,
        ctrl: ctrl_rx,
        shared: Arc::clone(&shared),
        write_buf: bytes::BytesMut::new(),
        pending: crate::producer::worker::backlog::PendingQueue::default(),
        sent: crate::producer::sequences::SettledSequences::default(),
        pending_estimate: 0,
        earliest_deadline: None,
        in_flight: std::collections::VecDeque::new(),
        fail: None,
        compress_scratch: crate::protocol::records::CompressScratch::default(),
        grouper: crate::producer::worker::grouping::Grouper::default(),
        group_scratch: ProduceGroupScratch::default(),
        ack_index: AckIndex::default(),
        ack_slots: Vec::new(),
        spare_acks: Vec::new(),
        ack_requested: std::collections::HashMap::new(),
        ack_seen: std::collections::HashMap::new(),
        ack_tracker: None,
        _live: WorkerLease::register(&shared),
    };
    worker.reconnect_if_idle().await;
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        3,
        "an unusable produce replacement was never dialed"
    );
    assert!(
        worker.conn.produce_version() < 0,
        "the unusable socket should not replace the worker"
    );
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "an unusable produce replacement left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn stopping_a_finished_produce_handshake_lets_the_broker_leave() {
    use crate::net::BrokerConn;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        let _started = flag.fetch_add(1, Ordering::SeqCst);
        let mut buf = [0u8; 8];
        loop {
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        let _left = flag.fetch_sub(1, Ordering::SeqCst);
    });
    let conn = BrokerConn::connect(&addr, "produce-handshake", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let versions = ApiVersionsResponse {
        error_code: 0,
        api_keys: Vec::new(),
        throttle_time_ms: 0,
        supported_features: Vec::new(),
        finalized_features_epoch: None,
        finalized_features: Vec::new(),
        zk_migration_ready: false,
    };
    let mut set = tokio::task::JoinSet::new();
    let _ = set.spawn(async move { (0usize, Ok((conn, versions))) });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    Producer::finish_aborted_coord_handshakes(set).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "stopping a finished produce handshake left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn stopping_a_finished_worker_lets_the_broker_leave() {
    use crate::net::BrokerConn;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        let _started = flag.fetch_add(1, Ordering::SeqCst);
        let mut buf = [0u8; 8];
        loop {
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        let _left = flag.fetch_sub(1, Ordering::SeqCst);
    });
    let conn = BrokerConn::connect(&addr, "worker-hold", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let worker = tokio::spawn(async move {
        let _hold = conn;
        std::future::pending::<()>().await;
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let (data, _data_rx) = crate::producer::worker::queue::channel(1);
    let (ctrl, _ctrl_rx) = tokio::sync::mpsc::channel::<Ctrl>(1);
    let handle = WorkerHandle::new(
        Arc::new(()),
        Arc::new(WorkerAdmission::new()),
        data,
        ctrl,
        Arc::new(worker),
    );
    let mut set = tokio::task::JoinSet::new();
    let _ = set.spawn(async move { handle });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    Producer::finish_aborted_handshakes(set).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "stopping a finished worker left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn waiting_for_a_stopped_worker_lets_the_broker_leave() {
    use crate::net::BrokerConn;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        let _started = flag.fetch_add(1, Ordering::SeqCst);
        let mut buf = [0u8; 8];
        loop {
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        let _left = flag.fetch_sub(1, Ordering::SeqCst);
    });
    let conn = BrokerConn::connect(&addr, "wait-worker", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let task = tokio::spawn(async move {
        let _hold = conn;
        std::future::pending::<()>().await;
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    abort_and_wait(std::iter::once(&task), None).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "waiting for a stopped worker left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn an_aborted_produce_handshake_lets_the_broker_leave() {
    use crate::net::BrokerConn;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        let _started = flag.fetch_add(1, Ordering::SeqCst);
        let mut buf = [0u8; 8];
        loop {
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        let _left = flag.fetch_sub(1, Ordering::SeqCst);
    });
    let conn = BrokerConn::connect(&addr, "abort-handshake", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut inflight = tokio::task::JoinSet::new();
    let _spawned = inflight.spawn(async move {
        let _hold = conn;
        std::future::pending::<crate::Result<(BrokerConn, ApiVersionsResponse)>>().await
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    crate::producer::Producer::finish_aborted_bootstrap_handshakes(inflight).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "an aborted produce handshake left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn an_aborted_coordinator_handshake_lets_the_broker_leave() {
    use crate::net::BrokerConn;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        let _started = flag.fetch_add(1, Ordering::SeqCst);
        let mut buf = [0u8; 8];
        loop {
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        let _left = flag.fetch_sub(1, Ordering::SeqCst);
    });
    let conn = BrokerConn::connect(&addr, "abort-coord", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut inflight = tokio::task::JoinSet::new();
    let _spawned = inflight.spawn(async move {
        let _hold = conn;
        std::future::pending::<(usize, crate::Result<ProducerHandshake>)>().await
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    crate::producer::Producer::finish_aborted_coord_handshakes(inflight).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "an aborted coordinator handshake left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn stopping_a_metadata_refresh_lets_the_broker_leave() {
    use crate::net::BrokerConn;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        let _started = flag.fetch_add(1, Ordering::SeqCst);
        let mut buf = [0u8; 8];
        loop {
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        let _left = flag.fetch_sub(1, Ordering::SeqCst);
    });
    let conn = BrokerConn::connect(&addr, "meta-refresh", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let shared = test_shared(ProducerConfig::default(), conn);
    let (ready_tx, ready_rx) = tokio::sync::watch::channel(false);
    let shared_task = Arc::clone(&shared);
    let task = tokio::spawn(async move {
        let _started = shared_task
            .live_metadata_refreshes
            .fetch_add(1, Ordering::SeqCst);
        let _exit = crate::producer::metadata::LiveRefresh(Arc::clone(&shared_task));
        let mut guard = shared_task.meta.lock().await;
        ready_tx.send(true).unwrap_or(());
        let _unused_result = guard
            .roundtrip(0, 0, |_| Ok(()), Duration::from_secs(5))
            .await;
    });
    shared.metadata_refreshes.lock().push(task.abort_handle());
    while !*ready_rx.borrow() {
        tokio::task::yield_now().await;
    }
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let producer = Producer {
        inner: Arc::new(Inner { shared }),
    };
    producer.finish_metadata_refreshes(None).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "stopping a metadata refresh left the broker blocked in a read"
    );
    drop(producer);
    peer.abort();
}
