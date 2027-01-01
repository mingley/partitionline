use super::super::identity::watch_init_retry;
use super::super::Producer;
use super::*;
use crate::producer::test_support::*;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

// A fresh connection must negotiate before SASL. Answer that handshake,
// then leave the SASL request unanswered until the client closes.
#[tokio::test(flavor = "current_thread")]
async fn replacing_an_idle_metadata_socket_lets_the_broker_leave() {
    use crate::protocol::api::{encode_api_versions_response, ApiVersion, ApiVersionsResponse};
    use crate::protocol::api_keys::METADATA;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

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
                                        api_keys: vec![ApiVersion {
                                            api_key: METADATA,
                                            min_version: 0,
                                            max_version: 0,
                                        }],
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
            } else {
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
                                let mut response = Vec::new();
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
                });
            }
        }
    });
    let cfg = ProducerConfig::bootstrap([addr])
        .connections_max_idle(Duration::from_nanos(1))
        .request_timeout(Duration::from_secs(2));
    let producer = Producer::new(cfg).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
    let _parts = producer
        .partitions_for_timeout("topic", Duration::from_secs(2))
        .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "replacing an idle metadata socket left the previous broker blocked in a read"
    );
    drop(producer.close().await);
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn replacing_a_produce_socket_lets_the_broker_leave() {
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
    let mut conn = BrokerConn::connect(&addr, "produce-replace", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    retire_produce_conn(&mut conn).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "replacing a produce socket left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn queued_byte_does_not_replace_a_linger_socket() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        writer.write_all(&[0x01]).await.unwrap();
        gate_rx.await.unwrap();
        writer.shutdown().await.unwrap();
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
    });
    let mut conn = BrokerConn::connect(&addr.to_string(), "linger-byte", Duration::from_secs(2))
        .await
        .unwrap();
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
    {
        let mut waiting = std::pin::pin!(linger_socket_left(&mut conn, false));
        tokio::select! {
            biased;
            result = &mut waiting => panic!("a queued byte ended the linger watch: {result:?}"),
            _ = tokio::time::sleep(Duration::from_millis(30)) => {}
        }
        gate_tx.send(()).unwrap();
        let noticed = tokio::time::timeout(Duration::from_millis(300), waiting).await;
        assert!(
            noticed.is_ok(),
            "a close after a queued byte was not noticed during linger"
        );
    }
    let saw = accepted.await.unwrap();
    assert!(
        matches!(saw, Ok(Ok(0))),
        "peer stayed in the read after it closed a linger socket that already had a queued byte: {saw:?}"
    );
    drop(conn);
}

#[tokio::test(flavor = "current_thread")]
async fn queued_byte_does_not_drop_an_idle_metadata_socket() {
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
    let mut conn = BrokerConn::connect(&addr.to_string(), "idle-meta", Duration::from_secs(2))
        .await
        .unwrap();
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
    let quiet = idle_socket_quiet(&mut conn).await;
    assert!(quiet, "a queued byte was treated as a lost metadata socket");
    let saw = accepted.await.unwrap();
    assert!(
        saw.is_err(),
        "a queued byte shut the metadata socket down: {saw:?}"
    );
    drop(conn);
}

#[tokio::test(flavor = "current_thread")]
async fn queued_byte_does_not_skip_the_init_producer_id_backoff() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        writer.write_all(&[0x01]).await.unwrap();
        gate_rx.await.unwrap();
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
    });
    let mut conn = BrokerConn::connect(&addr.to_string(), "init-backoff", Duration::from_secs(2))
        .await
        .unwrap();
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
    let mut cfg = ProducerConfig::bootstrap([addr.to_string()]);
    cfg.retry_backoff = Duration::from_millis(800);
    cfg.retry_backoff_max = Duration::from_millis(800);
    cfg.request_timeout = Duration::from_secs(2);
    gate_tx.send(()).unwrap();
    {
        let mut waiting = std::pin::pin!(watch_init_retry(
            &cfg,
            &mut conn,
            0,
            Instant::now() + Duration::from_secs(2),
        ));
        tokio::select! {
            biased;
            left = &mut waiting => panic!("a queued byte ended the InitProducerId backoff: {left}"),
            saw = accepted => {
                let saw = saw.unwrap();
                assert!(
                    saw.is_err(),
                    "a queued byte shut the coordinator socket down before the backoff: {saw:?}"
                );
            }
        }
    }
    drop(conn);
}

#[tokio::test(flavor = "current_thread")]
async fn remembered_sasl_timeout_closes_the_socket() {
    use crate::protocol::api::ApiVersion;
    use crate::protocol::api_keys::{SASL_AUTHENTICATE, SASL_HANDSHAKE};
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
    let result = open_conn_with_known_versions(&addr, &cfg, false, &keys).await;
    assert!(matches!(result, Err(Error::Timeout)));
    assert!(saw_sasl.load(Ordering::SeqCst));
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "produce sasl left the socket open"
    );
    peer.abort();
}
