use super::super::fetch::{FetchBody, FetchReply, InflightFetches};
use super::super::fetch_session::SessionFetchRequest;
use super::*;
use crate::consumer::fetch_apply::FetchRound;
use crate::protocol::fetch::{fetch_metadata_budget, FetchMetadata};

async fn read_sasl_handshake(mut socket: tokio::net::TcpStream) -> tokio::net::TcpStream {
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
    let versions = crate::protocol::api::ApiVersionsResponse {
        error_code: 0,
        api_keys: vec![
            crate::protocol::api::ApiVersion {
                api_key: crate::protocol::api_keys::FIND_COORDINATOR,
                min_version: 0,
                max_version: 6,
            },
            crate::protocol::api::ApiVersion {
                api_key: crate::protocol::api_keys::SASL_HANDSHAKE,
                min_version: 0,
                max_version: 1,
            },
            crate::protocol::api::ApiVersion {
                api_key: crate::protocol::api_keys::SASL_AUTHENTICATE,
                min_version: 0,
                max_version: 2,
            },
        ],
        throttle_time_ms: 0,
        supported_features: Vec::new(),
        finalized_features_epoch: None,
        finalized_features: Vec::new(),
        zk_migration_ready: false,
    };
    let mut body = bytes::BytesMut::new();
    crate::protocol::api::encode_api_versions_response(&mut body, 4, &versions).unwrap();
    socket
        .write_i32(i32::try_from(4 + body.len()).unwrap())
        .await
        .unwrap();
    socket.write_all(&request[4..8]).await.unwrap();
    socket.write_all(&body).await.unwrap();
    let request = frame(&mut socket).await;
    assert_eq!(i16::from_be_bytes(request[0..2].try_into().unwrap()), 17);
    socket
}
#[tokio::test(flavor = "current_thread")]
async fn a_consumer_bootstrap_race_lets_the_other_broker_leave() {
    use crate::protocol::api::{encode_api_versions_response, ApiVersionsResponse};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn answer(
        mut socket: tokio::net::TcpStream,
        open: Arc<AtomicUsize>,
        accepted: Arc<AtomicUsize>,
    ) {
        let _accepted = accepted.fetch_add(1, Ordering::SeqCst);
        let _started = open.fetch_add(1, Ordering::SeqCst);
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
        let _left = open.fetch_sub(1, Ordering::SeqCst);
    }

    let first = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let first_addr = first.local_addr().unwrap().to_string();
    let second_addr = second.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::new(AtomicUsize::new(0));
    let first_peer = {
        let open = Arc::clone(&open);
        let accepted = Arc::clone(&accepted);
        tokio::spawn(async move {
            let Ok((socket, _)) = first.accept().await else {
                return;
            };
            answer(socket, open, accepted).await;
        })
    };
    let second_peer = {
        let open = Arc::clone(&open);
        let accepted = Arc::clone(&accepted);
        tokio::spawn(async move {
            let Ok((socket, _)) = second.accept().await else {
                return;
            };
            answer(socket, open, accepted).await;
        })
    };
    let cfg = ConsumerConfig::bootstrap([first_addr, second_addr]);
    let opened = Consumer::open_bootstrap(&cfg, Instant::now() + Duration::from_secs(2)).await;
    assert!(opened.is_ok(), "the consumer bootstrap race did not finish");
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        2,
        "a bootstrap was not dialed"
    );
    assert_eq!(
        open.load(Ordering::SeqCst),
        1,
        "a consumer bootstrap race left the unused broker blocked in a read"
    );
    drop(opened);
    first_peer.abort();
    second_peer.abort();
}
#[tokio::test(flavor = "current_thread")]
async fn replacing_a_bootstrap_socket_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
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
    let mut conn =
        crate::net::BrokerConn::connect(&addr, "replace-bootstrap", Duration::from_secs(2))
            .await
            .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    Consumer::retire_consumer_socket(&mut conn).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "replacing a bootstrap socket left the broker blocked in a read"
    );
    peer.abort();
}
#[tokio::test(flavor = "current_thread")]
async fn a_retriable_fetch_error_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;

    let leader_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let leader_addr = leader_listener.local_addr().unwrap().to_string();
    let other = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let other_addr = other.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let leader_peer = tokio::spawn(async move {
        let Ok((mut socket, _)) = leader_listener.accept().await else {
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
    let other_peer = tokio::spawn(async move {
        let Ok((mut socket, _)) = other.accept().await else {
            return;
        };
        let mut buf = [0u8; 8];
        loop {
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
    });
    let leader =
        crate::net::BrokerConn::connect(&leader_addr, "fetch-leader", Duration::from_secs(2))
            .await
            .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let bootstrap =
        crate::net::BrokerConn::connect(&other_addr, "fetch-bootstrap", Duration::from_secs(2))
            .await
            .unwrap();
    let mut consumer = Consumer::test_holding(ConsumerConfig::default(), bootstrap);
    let topic: Arc<str> = Arc::from("t");
    consumer.assigned.push((Arc::clone(&topic), 0, 0));
    let _stored = consumer.conns.insert(7, leader);
    let mut parts = crate::protocol::records::SlotList::with_capacity(1);
    parts.push(crate::protocol::records::BatchList::Empty);
    let mut topics = crate::protocol::records::SlotList::with_capacity(1);
    topics.push(parts);
    let body = FetchBody {
        topics: vec![crate::protocol::fetch::FetchedTopic {
            topic: "t".to_string(),
            topic_id: [0; 16],
            partitions: vec![
                crate::protocol::fetch::FetchedPartition::partition_response(
                    0,
                    crate::error::NOT_LEADER_OR_FOLLOWER,
                ),
            ],
        }],
        batches: topics,
        endpoints: Vec::new(),
        metadata: fetch_metadata_budget(),
        stale: super::PartitionMap::new(),
    };
    let mut out = Vec::new();
    let mut out_bytes = 0usize;
    let mut fenced = Vec::new();
    let mut need_offsets = Vec::new();
    let mut completed = PartitionMap::new();
    let mut budget_reached = false;
    let applied = consumer
        .apply_fetch_body(
            7,
            body,
            &mut FetchRound {
                out: &mut out,
                out_bytes: &mut out_bytes,
                fenced: &mut fenced,
                need_offsets: &mut need_offsets,
                completed: &mut completed,
                budget_reached: &mut budget_reached,
            },
        )
        .await;
    assert!(applied.is_ok(), "a moved leader was treated as fatal");
    assert!(
        !consumer.conns.contains_key(&7),
        "the leader socket was kept after a retriable fetch error"
    );
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "a retriable fetch error left the broker blocked in a read"
    );
    drop(consumer);
    leader_peer.abort();
    other_peer.abort();
}
#[tokio::test(flavor = "current_thread")]
async fn dropping_a_leader_socket_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;

    let leader_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let leader_addr = leader_listener.local_addr().unwrap().to_string();
    let other = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let other_addr = other.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let leader_peer = tokio::spawn(async move {
        let Ok((mut socket, _)) = leader_listener.accept().await else {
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
    let other_peer = tokio::spawn(async move {
        let Ok((mut socket, _)) = other.accept().await else {
            return;
        };
        let mut buf = [0u8; 8];
        loop {
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
    });
    let leader =
        crate::net::BrokerConn::connect(&leader_addr, "leader-drop", Duration::from_secs(2))
            .await
            .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let bootstrap =
        crate::net::BrokerConn::connect(&other_addr, "bootstrap-drop", Duration::from_secs(2))
            .await
            .unwrap();
    let mut consumer = Consumer::test_holding(ConsumerConfig::default(), bootstrap);
    let _stored = consumer.conns.insert(1, leader);
    consumer.drop_node(1).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "dropping a leader socket left the broker blocked in a read"
    );
    drop(consumer);
    leader_peer.abort();
    other_peer.abort();
}
#[tokio::test(flavor = "current_thread")]
async fn dropping_the_bootstrap_socket_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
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
    let conn = crate::net::BrokerConn::connect(&addr, "drop-bootstrap", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
    let _inserted = consumer
        .cluster
        .brokers
        .insert(1, consumer.conn.addr().to_string());
    consumer.drop_broker_conn(1).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "dropping the bootstrap socket left the broker blocked in a read"
    );
    peer.abort();
}
#[tokio::test(flavor = "current_thread")]
async fn ending_a_fetch_quota_watch_keeps_the_leader_socket() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        writer.write_all(&[0x01]).await.unwrap();
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
    });
    let leader =
        crate::net::BrokerConn::connect(&addr.to_string(), "fetch-keep", Duration::from_secs(2))
            .await
            .unwrap();
    let queued = tokio::time::timeout(Duration::from_millis(300), async {
        loop {
            if leader.has_queued_response() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(queued.is_ok(), "the queued byte never became visible");
    let boot_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let boot_addr = boot_listener.local_addr().unwrap();
    let _boot = tokio::spawn(async move {
        let (socket, _) = boot_listener.accept().await.unwrap();
        let _held = socket;
        tokio::time::sleep(Duration::from_secs(2)).await;
    });
    let bootstrap = crate::net::BrokerConn::connect(
        &boot_addr.to_string(),
        "fetch-keep-boot",
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let mut cfg = ConsumerConfig::bootstrap([boot_addr.to_string()]);
    cfg.max_wait_ms = 10;
    cfg.request_timeout = Duration::from_secs(2);
    let mut consumer = Consumer::test_holding(cfg, bootstrap);
    let _ = consumer.conns.insert(1, leader);
    {
        let mut watching = std::pin::pin!(consumer.watch_muted_fetch_sockets(&[1]));
        tokio::select! {
            biased;
            done = &mut watching => panic!("the quota watch finished before the wait ended: {done}"),
            _ = tokio::time::sleep(Duration::from_millis(30)) => {}
        }
    }
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let saw = accepted.await.unwrap();
    assert!(
        saw.is_err(),
        "ending the fetch quota watch shut a live leader socket: {saw:?}"
    );
    assert!(
        consumer.conns.contains_key(&1),
        "ending the fetch quota watch dropped the leader connection"
    );
}
#[tokio::test(flavor = "current_thread")]
async fn muted_bootstrap_already_marked_closed_is_reconnected() {
    use crate::protocol::api::{encode_api_versions_response, ApiVersion, ApiVersionsResponse};
    use crate::protocol::api_keys::{FETCH, METADATA};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let conn = BrokerConn::connect(&addr, "closed-muted", Duration::from_secs(1))
        .await
        .unwrap();
    let (old_peer, _) = listener.accept().await.unwrap();
    let mut cfg = ConsumerConfig::bootstrap([addr.clone()]);
    cfg.max_wait_ms = 10;
    let mut consumer = Consumer::test_holding(cfg, conn);
    let _previous = consumer.cluster.brokers.insert(1, addr);
    let session = BrokerFetchSession {
        metadata: FetchMetadata::new(42, 3),
        awaiting_response: true,
        ..BrokerFetchSession::default()
    };
    let _previous = consumer.fetch_sessions.insert(1, session);
    consumer.conn.close();
    assert!(consumer.conn.is_closed());
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let size = socket.read_i32().await.unwrap();
        assert!((8..=4096).contains(&size));
        let mut request = vec![0; usize::try_from(size).unwrap()];
        let _read = socket.read_exact(&mut request).await.unwrap();
        assert_eq!(i16::from_be_bytes(request[0..2].try_into().unwrap()), 18);
        assert_eq!(i16::from_be_bytes(request[2..4].try_into().unwrap()), 4);
        let versions = ApiVersionsResponse {
            api_keys: vec![
                ApiVersion {
                    api_key: METADATA,
                    min_version: 0,
                    max_version: 7,
                },
                ApiVersion {
                    api_key: FETCH,
                    min_version: 4,
                    max_version: 7,
                },
            ],
            ..ApiVersionsResponse::default()
        };
        let mut body = bytes::BytesMut::new();
        encode_api_versions_response(&mut body, 4, &versions).unwrap();
        socket
            .write_i32(i32::try_from(4 + body.len()).unwrap())
            .await
            .unwrap();
        socket.write_all(&request[4..8]).await.unwrap();
        socket.write_all(&body).await.unwrap();
        socket
    });
    let watched = tokio::time::timeout(
        Duration::from_secs(1),
        consumer.watch_muted_fetch_sockets(&[1]),
    )
    .await
    .expect("watch ignored an already-closed bootstrap");
    assert!(watched);
    assert!(!consumer.conn.is_closed());
    assert_eq!(consumer.metadata_version, 7);
    assert_eq!(consumer.conn.fetch_version(), 7);
    let session = consumer.fetch_sessions.get(&1).unwrap();
    assert_eq!(session.metadata.epoch(), FetchMetadata::INITIAL_EPOCH);
    assert!(!session.awaiting_response);
    let mut replacement_peer = peer.await.unwrap();
    let mut byte = [0u8; 1];
    assert!(
        tokio::time::timeout(Duration::from_millis(20), replacement_peer.read(&mut byte))
            .await
            .is_err(),
        "the quota watcher sent a request after negotiation"
    );
    drop(replacement_peer);
    drop(old_peer);
}
#[tokio::test(flavor = "current_thread")]
async fn queued_byte_does_not_finish_the_fetch_quota_watch() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (_reader, mut writer) = socket.into_split();
        writer.write_all(&[0x01]).await.unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;
    });
    let leader =
        crate::net::BrokerConn::connect(&addr.to_string(), "fetch-quota", Duration::from_secs(2))
            .await
            .unwrap();
    let queued = tokio::time::timeout(Duration::from_millis(300), async {
        loop {
            if leader.has_queued_response() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(queued.is_ok(), "the queued byte never became visible");
    let boot_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let boot_addr = boot_listener.local_addr().unwrap();
    let _boot = tokio::spawn(async move {
        let (socket, _) = boot_listener.accept().await.unwrap();
        let _held = socket;
        tokio::time::sleep(Duration::from_secs(2)).await;
    });
    let bootstrap = crate::net::BrokerConn::connect(
        &boot_addr.to_string(),
        "fetch-boot",
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let mut cfg = ConsumerConfig::bootstrap([boot_addr.to_string()]);
    cfg.max_wait_ms = 10;
    cfg.request_timeout = Duration::from_secs(2);
    let mut consumer = Consumer::test_holding(cfg, bootstrap);
    let _ = consumer.conns.insert(1, leader);
    let started = Instant::now();
    let mut watching = Box::pin(consumer.watch_muted_fetch_sockets(&[1]));
    tokio::select! {
        biased;
        done = &mut watching => panic!(
            "a queued byte finished the fetch quota watch after {:?}: {done}",
            started.elapsed()
        ),
        _ = tokio::time::sleep(Duration::from_millis(300)) => {}
    }
    drop(watching);
    drop(accepted);
}
#[tokio::test(flavor = "current_thread")]
async fn queued_byte_does_not_skip_the_fetch_close_quota() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (wrote_tx, wrote_rx) = tokio::sync::oneshot::channel::<Instant>();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        writer.write_all(&[0x01]).await.unwrap();
        let mut buf = [0u8; 64];
        let n = reader.read(&mut buf).await.unwrap();
        let _unused_result = wrote_tx.send(Instant::now());
        assert!(n > 0, "the fetch close was not written");
        tokio::time::sleep(Duration::from_secs(2)).await;
    });
    let mut conn =
        crate::net::BrokerConn::connect(&addr.to_string(), "fetch-close", Duration::from_secs(2))
            .await
            .unwrap();
    conn.set_fetch_version(11);
    let queued = tokio::time::timeout(Duration::from_millis(300), async {
        loop {
            if conn.has_queued_response() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(queued.is_ok(), "the queued byte never became visible");
    let started = Instant::now();
    let (wakeup_tx, _wakeup_rx) = watch::channel(false);
    let session = BrokerFetchSession::default();
    let mut cfg = ConsumerConfig::bootstrap([addr.to_string()]);
    cfg.max_wait_ms = 10;
    let mut closing = Box::pin(send_fetch_session_close(
        &mut conn,
        &session,
        Some(Instant::now() + Duration::from_millis(400)),
        &wakeup_tx,
        &cfg,
        Instant::now() + Duration::from_secs(2),
    ));
    let wrote = tokio::select! {
        result = &mut closing => panic!("the close finished before the peer read it: {result:?}"),
        wrote = wrote_rx => wrote,
    };
    let wrote = wrote.unwrap();
    assert!(
        wrote.saturating_duration_since(started) >= Duration::from_millis(300),
        "a queued byte skipped the fetch-close quota: {:?}",
        wrote.saturating_duration_since(started)
    );
    drop(closing);
    drop(accepted);
}
#[tokio::test(flavor = "current_thread")]
async fn bootstrap_handshake_timeout_closes_the_socket() {
    use std::sync::atomic::AtomicUsize;
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let open_flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let _started = open_flag.fetch_add(1, Ordering::SeqCst);
        let mut buf = [0u8; 64];
        loop {
            match sock.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        let _left = open_flag.fetch_sub(1, Ordering::SeqCst);
    });
    let mut cfg = ConsumerConfig::bootstrap([addr.clone()]);
    cfg.request_timeout = Duration::from_millis(200);
    cfg.connect_timeout = Duration::from_millis(200);
    cfg.max_wait_ms = 10;
    let result =
        Consumer::open_one_bootstrap(&cfg, &addr, Instant::now() + Duration::from_millis(200))
            .await;
    assert!(
        matches!(result, Err(Error::Timeout)),
        "a silent bootstrap should time out the handshake"
    );
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "bootstrap handshake left the socket blocked in a broker read"
    );
    peer.abort();
}
#[test]
fn cancelling_consumer_startup_retires_the_socket_without_another_poll() {
    use std::io::Read;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut peer = runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cfg = ConsumerConfig::bootstrap([listener.local_addr().unwrap().to_string()]);
        cfg.sasl_plain = Some(("user".to_owned(), "pass".to_owned()));
        let handshake = async {
            let (socket, _) = listener.accept().await.unwrap();
            read_sasl_handshake(socket).await
        };
        tokio::select! {
            _ = Consumer::new(cfg) => panic!("startup finished before the SASL response"),
            peer = tokio::time::timeout(Duration::from_secs(2), handshake) => {
                peer.unwrap().into_std().unwrap()
            }
        }
    });
    // Leave the runtime parked. An aborted idle watcher holding the last
    // socket reference cannot release it by running on a later turn.
    peer.set_nonblocking(false).unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    match peer.read(&mut [0]) {
        Ok(0) => {}
        Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
        other => panic!("expected EOF or reset on startup cancellation, got {other:?}"),
    }
}
#[tokio::test(flavor = "current_thread")]
async fn sasl_handshake_timeout_closes_the_socket() {
    use crate::protocol::api::ApiVersion;
    use crate::protocol::api_keys::{SASL_AUTHENTICATE, SASL_HANDSHAKE};
    use std::sync::atomic::AtomicUsize;
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let open_flag = Arc::clone(&open);
    let saw_sasl = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let peer_saw_sasl = Arc::clone(&saw_sasl);
    let peer = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let _started = open_flag.fetch_add(1, Ordering::SeqCst);
        let mut sock = read_sasl_handshake(sock).await;
        peer_saw_sasl.store(true, Ordering::SeqCst);
        let mut buf = [0; 64];
        while matches!(sock.read(&mut buf).await, Ok(n) if n > 0) {}
        let _left = open_flag.fetch_sub(1, Ordering::SeqCst);
    });
    let keys = [
        ApiVersion {
            api_key: SASL_HANDSHAKE,
            min_version: 0,
            max_version: 1,
        },
        ApiVersion {
            api_key: SASL_AUTHENTICATE,
            min_version: 0,
            max_version: 2,
        },
    ];
    let plain = ("user".to_string(), "pass".to_string());
    let result = Consumer::open_fetch_conn_known(
        &addr,
        "fetch-sasl",
        Duration::from_millis(200),
        None,
        Some(&plain),
        None,
        None,
        None,
        None,
        &keys,
        Instant::now() + Duration::from_millis(200),
    )
    .await;
    assert!(
        matches!(result, Err(Error::Timeout)),
        "a silent peer should time out SASL"
    );
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "sasl handshake left the socket blocked in a broker read"
    );
    peer.await.unwrap();
    assert!(
        saw_sasl.load(Ordering::SeqCst),
        "the peer did not receive SASL_HANDSHAKE"
    );
}
#[tokio::test(flavor = "current_thread")]
async fn fetch_handshake_timeout_closes_the_socket() {
    use std::sync::atomic::AtomicUsize;
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let open_flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let _started = open_flag.fetch_add(1, Ordering::SeqCst);
        let mut buf = [0u8; 64];
        loop {
            match sock.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        let _left = open_flag.fetch_sub(1, Ordering::SeqCst);
    });
    let result = Consumer::open_fetch_conn(
        &addr,
        "fetch-stop",
        Duration::from_millis(200),
        None,
        None,
        None,
        None,
        None,
        None,
        Instant::now() + Duration::from_millis(200),
    )
    .await;
    assert!(
        matches!(result, Err(Error::Timeout)),
        "a silent leader should time out the handshake"
    );
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "fetch handshake left the socket blocked in a broker read"
    );
    peer.abort();
}
#[tokio::test(flavor = "current_thread")]
async fn abandoning_a_finished_fetch_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let mut first = true;
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            if first {
                first = false;
                let flag = Arc::clone(&flag);
                let _started = flag.fetch_add(1, Ordering::SeqCst);
                let _reader = tokio::spawn(async move {
                    let mut buf = [0u8; 8];
                    loop {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => continue,
                        }
                    }
                    let _left = flag.fetch_sub(1, Ordering::SeqCst);
                });
            } else {
                let _held = tokio::spawn(async move {
                    let mut buf = [0u8; 8];
                    loop {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => continue,
                        }
                    }
                });
            }
        }
    });
    let leader = BrokerConn::connect(&addr, "finished-fetch", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let holding = BrokerConn::connect(&addr, "fetch-holder", Duration::from_secs(2))
        .await
        .unwrap();
    let mut set = tokio::task::JoinSet::new();
    let _ = set.spawn(async move {
        (
            FetchReply {
                node: 1,
                version: 4,
                received_at: Instant::now(),
                body: Ok(bytes::Bytes::new()),
                early: false,
            },
            leader,
            SessionFetchRequest {
                metadata: crate::protocol::fetch::FetchMetadata::INITIAL,
                topics: Vec::new(),
                forgotten: Vec::new(),
            },
        )
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let mut consumer = Consumer::test_holding(ConsumerConfig::default(), holding);
    consumer
        .abandon_fetch_flight(InflightFetches {
            set: Some(set),
            pending: HashSet::new(),
        })
        .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "abandoning a finished fetch left the broker blocked in a read"
    );
    peer.abort();
}
#[tokio::test(flavor = "current_thread")]
async fn abandoning_an_inflight_fetch_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let mut first = true;
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            if first {
                first = false;
                let flag = Arc::clone(&flag);
                let _started = flag.fetch_add(1, Ordering::SeqCst);
                let _reader = tokio::spawn(async move {
                    let mut buf = [0u8; 8];
                    loop {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => continue,
                        }
                    }
                    let _left = flag.fetch_sub(1, Ordering::SeqCst);
                });
            } else {
                let _held = tokio::spawn(async move {
                    let mut buf = [0u8; 8];
                    loop {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => continue,
                        }
                    }
                });
            }
        }
    });
    let leader = BrokerConn::connect(&addr, "inflight-fetch", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let holding = BrokerConn::connect(&addr, "fetch-holder", Duration::from_secs(2))
        .await
        .unwrap();
    let mut set = tokio::task::JoinSet::new();
    let _spawned = set.spawn(async move {
        let _hold = leader;
        std::future::pending::<(FetchReply, BrokerConn, SessionFetchRequest)>().await
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let mut consumer = Consumer::test_holding(ConsumerConfig::default(), holding);
    consumer
        .abandon_fetch_flight(InflightFetches {
            set: Some(set),
            pending: HashSet::new(),
        })
        .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "abandoning an in-flight fetch left the broker blocked in a read"
    );
    peer.abort();
}
#[tokio::test(flavor = "current_thread")]
async fn a_wakeup_drops_a_finished_fetch_and_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let mut first = true;
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            if first {
                first = false;
                let flag = Arc::clone(&flag);
                let _started = flag.fetch_add(1, Ordering::SeqCst);
                let _reader = tokio::spawn(async move {
                    let mut buf = [0u8; 8];
                    loop {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => continue,
                        }
                    }
                    let _left = flag.fetch_sub(1, Ordering::SeqCst);
                });
            } else {
                let _held = tokio::spawn(async move {
                    let mut buf = [0u8; 8];
                    loop {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => continue,
                        }
                    }
                });
            }
        }
    });
    let leader = BrokerConn::connect(&addr, "wakeup-fetch", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let holding = BrokerConn::connect(&addr, "wakeup-holder", Duration::from_secs(2))
        .await
        .unwrap();
    let mut set = tokio::task::JoinSet::new();
    let _ = set.spawn(async move {
        (
            FetchReply {
                node: 1,
                version: 4,
                received_at: Instant::now(),
                body: Ok(bytes::Bytes::new()),
                early: false,
            },
            leader,
            SessionFetchRequest {
                metadata: crate::protocol::fetch::FetchMetadata::INITIAL,
                topics: Vec::new(),
                forgotten: Vec::new(),
            },
        )
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let mut consumer = Consumer::test_holding(ConsumerConfig::default(), holding);
    consumer.inflight_fetches = Some(set);
    consumer.finish_cancelled_fetches().await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "a wakeup left a finished fetch broker blocked in a read"
    );
    peer.abort();
}
#[tokio::test(flavor = "current_thread")]
async fn cancelling_an_inflight_fetch_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let mut first = true;
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            if first {
                first = false;
                let flag = Arc::clone(&flag);
                let _started = flag.fetch_add(1, Ordering::SeqCst);
                let _reader = tokio::spawn(async move {
                    let mut buf = [0u8; 8];
                    loop {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => continue,
                        }
                    }
                    let _left = flag.fetch_sub(1, Ordering::SeqCst);
                });
            } else {
                let _held = tokio::spawn(async move {
                    let mut buf = [0u8; 8];
                    loop {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => continue,
                        }
                    }
                });
            }
        }
    });
    let leader = BrokerConn::connect(&addr, "cancel-fetch", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let holding = BrokerConn::connect(&addr, "cancel-holder", Duration::from_secs(2))
        .await
        .unwrap();
    let mut set = tokio::task::JoinSet::new();
    let _spawned = set.spawn(async move {
        let _hold = leader;
        std::future::pending::<(FetchReply, BrokerConn, SessionFetchRequest)>().await
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let mut consumer = Consumer::test_holding(ConsumerConfig::default(), holding);
    consumer.inflight_fetches = Some(set);
    consumer.finish_cancelled_fetches().await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "cancelling an in-flight fetch left the broker blocked in a read"
    );
    peer.abort();
}
#[tokio::test(flavor = "current_thread")]
async fn finishing_an_inflight_fetch_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let mut first = true;
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            if first {
                first = false;
                let flag = Arc::clone(&flag);
                let _started = flag.fetch_add(1, Ordering::SeqCst);
                let _reader = tokio::spawn(async move {
                    let mut buf = [0u8; 8];
                    loop {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => continue,
                        }
                    }
                    let _left = flag.fetch_sub(1, Ordering::SeqCst);
                });
            } else {
                let _held = tokio::spawn(async move {
                    let mut buf = [0u8; 8];
                    loop {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => continue,
                        }
                    }
                });
            }
        }
    });
    let leader = BrokerConn::connect(&addr, "finish-fetch", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let holding = BrokerConn::connect(&addr, "finish-holder", Duration::from_secs(2))
        .await
        .unwrap();
    let mut set = tokio::task::JoinSet::new();
    let _spawned = set.spawn(async move {
        let _hold = leader;
        std::future::pending::<(FetchReply, BrokerConn, SessionFetchRequest)>().await
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let mut consumer = Consumer::test_holding(ConsumerConfig::default(), holding);
    consumer.inflight_fetches = Some(set);
    consumer
        .finish_inflight_fetches(Duration::from_millis(200))
        .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "finishing an in-flight fetch left the broker blocked in a read"
    );
    peer.abort();
}
