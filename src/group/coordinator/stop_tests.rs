async fn stall_after_api_versions(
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
    saw_sasl.store(true, std::sync::atomic::Ordering::SeqCst);
    let mut buf = [0; 64];
    while matches!(socket.read(&mut buf).await, Ok(n) if n > 0) {}
}

use super::{
    connect_known_coord, open_coord_with_find_version, open_coord_with_keys,
    rediscover_known_coord, KnownCoord,
};
use crate::protocol::group::COORDINATOR_GROUP;
use crate::ConsumerConfig;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[test]
fn live_discovery_preserves_multi_bootstrap_failure_policy() {
    assert!(super::rediscovery_retryable(
        &crate::Error::protocol("malformed coordinator response"),
        true,
    ));
    assert!(!super::rediscovery_retryable(
        &crate::Error::protocol("malformed coordinator response"),
        false,
    ));
    assert!(!super::rediscovery_retryable(
        &crate::Error::broker(30, "FindCoordinator"),
        true,
    ));
    assert!(super::rediscovery_retryable(&crate::Error::Closed, true));
}

#[tokio::test(flavor = "current_thread")]
async fn remembered_coordinator_dial_uses_versions_from_new_socket() {
    use super::{open_remembered_dial, RememberedDial};
    use crate::protocol::api::{encode_api_versions_response, ApiVersion, ApiVersionsResponse};
    use crate::protocol::api_keys::{FIND_COORDINATOR, HEARTBEAT};
    use bytes::BytesMut;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let length = socket.read_i32().await.unwrap();
        assert!((8..=4096).contains(&length));
        let mut request = vec![0; usize::try_from(length).unwrap()];
        let _read = socket.read_exact(&mut request).await.unwrap();
        assert_eq!(i16::from_be_bytes(request[0..2].try_into().unwrap()), 18);
        assert_eq!(i16::from_be_bytes(request[2..4].try_into().unwrap()), 4);
        let versions = ApiVersionsResponse {
            error_code: 0,
            api_keys: vec![
                ApiVersion {
                    api_key: FIND_COORDINATOR,
                    min_version: 0,
                    max_version: 2,
                },
                ApiVersion {
                    api_key: HEARTBEAT,
                    min_version: 0,
                    max_version: 1,
                },
            ],
            throttle_time_ms: 0,
            supported_features: Vec::new(),
            finalized_features_epoch: None,
            finalized_features: Vec::new(),
            zk_migration_ready: false,
        };
        let mut body = BytesMut::new();
        encode_api_versions_response(&mut body, 4, &versions).unwrap();
        socket
            .write_i32(i32::try_from(4 + body.len()).unwrap())
            .await
            .unwrap();
        socket.write_all(&request[4..8]).await.unwrap();
        socket.write_all(&body).await.unwrap();
    });
    let mut cfg = ConsumerConfig::bootstrap([addr.clone()]);
    cfg.max_wait_ms = 10;
    let known = KnownCoord {
        addr: addr.clone(),
        offset_commit_version: 9,
        offset_fetch_version: 9,
        heartbeat_version: 4,
        sync_group_version: 5,
        join_group_version: 9,
        leave_group_version: 5,
        consumer_group_heartbeat_version: 1,
        share_group_heartbeat_version: 1,
        sasl_handshake_version: -1,
        sasl_authenticate_version: -1,
        find_coordinator_version: 6,
        bootstrap_keys: vec![ApiVersion {
            api_key: FIND_COORDINATOR,
            min_version: 0,
            max_version: 6,
        }],
        address_keys: HashMap::new(),
    };
    let (conn, version, response) = open_remembered_dial(&cfg, &addr, RememberedDial::Known(known))
        .await
        .unwrap();
    assert_eq!(version, 2);
    assert_eq!(conn.find_coordinator_version, 2);
    assert_eq!(conn.heartbeat_version, 1);
    assert_eq!(
        response.api_version(FIND_COORDINATOR).unwrap().max_version,
        2
    );
    peer.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn moved_coordinator_dial_uses_remaining_lookup_deadline() {
    use crate::protocol::api::{encode_api_versions_response, ApiVersion, ApiVersionsResponse};
    use crate::protocol::api_keys::{API_VERSIONS, FIND_COORDINATOR};
    use crate::protocol::group::encode_find_coordinator_response;
    use std::time::Instant;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let destination = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let destination_addr = destination.local_addr().unwrap();
    let saw_destination = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&saw_destination);
    let stalled_peer = tokio::spawn(async move {
        let (mut socket, _) = destination.accept().await.unwrap();
        flag.store(true, Ordering::SeqCst);
        let mut bytes = [0u8; 128];
        while matches!(socket.read(&mut bytes).await, Ok(n) if n > 0) {}
    });
    let bootstrap = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bootstrap_addr = bootstrap.local_addr().unwrap().to_string();
    let bootstrap_peer = tokio::spawn(async move {
        while let Ok((mut socket, _)) = bootstrap.accept().await {
            drop(tokio::spawn(async move {
                loop {
                    let Ok(length) = socket.read_i32().await else {
                        return;
                    };
                    if !(8..=4096).contains(&length) {
                        return;
                    }
                    let mut request = vec![0; usize::try_from(length).unwrap()];
                    if socket.read_exact(&mut request).await.is_err() {
                        return;
                    }
                    let api = i16::from_be_bytes(request[0..2].try_into().unwrap());
                    let version = i16::from_be_bytes(request[2..4].try_into().unwrap());
                    let mut body = bytes::BytesMut::new();
                    if api == API_VERSIONS {
                        assert_eq!(version, 4);
                        encode_api_versions_response(
                            &mut body,
                            4,
                            &ApiVersionsResponse {
                                error_code: 0,
                                api_keys: vec![ApiVersion {
                                    api_key: FIND_COORDINATOR,
                                    min_version: 1,
                                    max_version: 1,
                                }],
                                throttle_time_ms: 0,
                                supported_features: Vec::new(),
                                finalized_features_epoch: None,
                                finalized_features: Vec::new(),
                                zk_migration_ready: false,
                            },
                        )
                        .unwrap();
                    } else if api == FIND_COORDINATOR {
                        assert_eq!(version, 1);
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        encode_find_coordinator_response(
                            &mut body,
                            1,
                            2,
                            "127.0.0.1",
                            i32::from(destination_addr.port()),
                            "g",
                        )
                        .unwrap();
                    } else {
                        panic!("unexpected API {api}");
                    }
                    if socket
                        .write_i32(i32::try_from(4 + body.len()).unwrap())
                        .await
                        .is_err()
                    {
                        return;
                    }
                    if socket.write_all(&request[4..8]).await.is_err() {
                        return;
                    }
                    if socket.write_all(&body).await.is_err() {
                        return;
                    }
                }
            }));
        }
    });
    let mut cfg = ConsumerConfig::bootstrap([bootstrap_addr.clone()]);
    cfg.request_timeout = Duration::from_millis(700);
    cfg.connect_timeout = Duration::from_secs(1);
    let known = KnownCoord {
        addr: bootstrap_addr,
        offset_commit_version: 0,
        offset_fetch_version: 0,
        heartbeat_version: -1,
        sync_group_version: -1,
        join_group_version: 0,
        leave_group_version: -1,
        consumer_group_heartbeat_version: -1,
        share_group_heartbeat_version: -1,
        sasl_handshake_version: -1,
        sasl_authenticate_version: -1,
        find_coordinator_version: 1,
        bootstrap_keys: Vec::new(),
        address_keys: HashMap::new(),
    };
    let mut prior = HashMap::new();
    let started = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        rediscover_known_coord(&cfg, "g", COORDINATOR_GROUP, &known, &mut prior),
    )
    .await
    .expect("rediscovery exceeded the test deadline");
    assert!(matches!(result, Err(crate::Error::Timeout)));
    assert!(
        saw_destination.load(Ordering::SeqCst),
        "the moved coordinator was not contacted"
    );
    assert!(
        started.elapsed() < Duration::from_millis(1050),
        "lookup time was not deducted from the coordinator dial deadline: {:?}",
        started.elapsed()
    );
    tokio::time::timeout(Duration::from_secs(1), stalled_peer)
        .await
        .unwrap()
        .unwrap();
    bootstrap_peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn remembered_keys_sasl_timeout_closes_the_socket() {
    use crate::protocol::api::ApiVersion;
    use crate::protocol::api_keys::{FIND_COORDINATOR, SASL_AUTHENTICATE, SASL_HANDSHAKE};
    use std::sync::atomic::AtomicUsize;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let open_flag = Arc::clone(&open);
    let saw_sasl = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let peer_saw_sasl = Arc::clone(&saw_sasl);
    let peer = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let _started = open_flag.fetch_add(1, Ordering::SeqCst);
        stall_after_api_versions(sock, peer_saw_sasl).await;
        let _left = open_flag.fetch_sub(1, Ordering::SeqCst);
    });
    let mut cfg = ConsumerConfig::bootstrap([addr.clone()]);
    cfg.request_timeout = Duration::from_millis(200);
    cfg.connect_timeout = Duration::from_millis(200);
    cfg.max_wait_ms = 10;
    cfg.sasl_plain = Some(("user".into(), "pass".into()));
    let keys = [
        ApiVersion {
            api_key: FIND_COORDINATOR,
            min_version: 0,
            max_version: 6,
        },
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
    let result = open_coord_with_keys(&cfg, &addr, &keys).await;
    assert!(matches!(result, Err(crate::Error::Timeout)));
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "remembered coordinator sasl left the socket open"
    );
    peer.await.unwrap();
    assert!(
        saw_sasl.load(Ordering::SeqCst),
        "the peer did not receive SASL_HANDSHAKE"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn remembered_sasl_timeout_closes_the_socket() {
    use std::sync::atomic::AtomicUsize;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let open_flag = Arc::clone(&open);
    let saw_sasl = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let peer_saw_sasl = Arc::clone(&saw_sasl);
    let peer = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let _started = open_flag.fetch_add(1, Ordering::SeqCst);
        stall_after_api_versions(sock, peer_saw_sasl).await;
        let _left = open_flag.fetch_sub(1, Ordering::SeqCst);
    });
    let mut cfg = ConsumerConfig::bootstrap([addr.clone()]);
    cfg.request_timeout = Duration::from_millis(200);
    cfg.connect_timeout = Duration::from_millis(200);
    cfg.max_wait_ms = 10;
    cfg.sasl_plain = Some(("user".into(), "pass".into()));
    let known = KnownCoord {
        addr: addr.clone(),
        offset_commit_version: 2,
        offset_fetch_version: 1,
        heartbeat_version: 0,
        sync_group_version: 0,
        join_group_version: 2,
        leave_group_version: 0,
        consumer_group_heartbeat_version: -1,
        share_group_heartbeat_version: -1,
        sasl_handshake_version: 1,
        sasl_authenticate_version: 2,
        find_coordinator_version: 1,
        bootstrap_keys: Vec::new(),
        address_keys: HashMap::new(),
    };
    let result = connect_known_coord(&cfg, &known).await;
    assert!(matches!(result, Err(crate::Error::Timeout)));
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "coordinator sasl left the socket open"
    );
    peer.await.unwrap();
    assert!(
        saw_sasl.load(Ordering::SeqCst),
        "the peer did not receive SASL_HANDSHAKE"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn coordinator_handshake_timeout_closes_the_socket() {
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
    let result = open_coord_with_find_version(&cfg, &addr).await;
    assert!(
        matches!(result, Err(crate::Error::Timeout)),
        "a silent coordinator should time out the handshake"
    );
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "coordinator handshake left the socket blocked in a broker read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn failed_lookup_finishes_the_speculative_coordinator_dial() {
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
    let mut cfg = ConsumerConfig::bootstrap([lookup_addr]);
    cfg.request_timeout = Duration::from_millis(200);
    cfg.connect_timeout = Duration::from_millis(200);
    let known = KnownCoord {
        addr: slow,
        offset_commit_version: 9,
        offset_fetch_version: 9,
        heartbeat_version: 4,
        sync_group_version: 5,
        join_group_version: 9,
        leave_group_version: 5,
        consumer_group_heartbeat_version: 1,
        share_group_heartbeat_version: 1,
        sasl_handshake_version: -1,
        sasl_authenticate_version: -1,
        find_coordinator_version: 1,
        bootstrap_keys: Vec::new(),
        address_keys: HashMap::new(),
    };
    let mut prior = HashMap::new();
    let result = rediscover_known_coord(&cfg, "g", COORDINATOR_GROUP, &known, &mut prior).await;
    assert!(result.is_err(), "the refused lookup should fail");
    assert!(
        dropped.load(Ordering::SeqCst),
        "lookup left the speculative coordinator dial blocked in a broker read"
    );
    peer.abort();
    lookup_peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn failed_member_connect_finishes_the_coordinator_dial() {
    use super::connect_member_and_coordinator;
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
    let mut cfg = ConsumerConfig::bootstrap([addr]);
    cfg.max_wait_ms = 10;
    cfg.request_timeout = Duration::from_millis(200);
    cfg.connect_timeout = Duration::from_millis(200);
    let result = connect_member_and_coordinator(
        &cfg,
        "g",
        &[],
        false,
        std::time::Instant::now() + Duration::from_millis(200),
    )
    .await;
    assert!(result.is_err(), "the stalled member connect should fail");
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "member setup left the coordinator dial blocked in a broker read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn coordinator_discovery_timeout_closes_the_bootstrap_socket() {
    use super::discover_coord_within;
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
    let mut cfg = ConsumerConfig::bootstrap([addr]);
    cfg.max_wait_ms = 10;
    cfg.request_timeout = Duration::from_millis(200);
    cfg.connect_timeout = Duration::from_millis(200);
    cfg.retry_backoff = Duration::ZERO;
    cfg.retry_backoff_max = Duration::ZERO;
    let result = discover_coord_within(
        &cfg,
        "g",
        COORDINATOR_GROUP,
        std::time::Instant::now() + Duration::from_millis(200),
    )
    .await;
    assert!(result.is_err(), "discovery should time out");
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "discovery left the bootstrap socket blocked in a broker read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn replacing_an_idle_coordinator_lets_the_broker_leave() {
    use super::coord_roundtrip_with_bootstrap;
    use crate::net::BrokerConn;
    use crate::protocol::api_keys::HEARTBEAT;
    use std::sync::atomic::{AtomicUsize, Ordering};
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
                let _reader = tokio::spawn(async move {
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
    let mut conn = BrokerConn::connect(&addr, "idle-coord", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(Duration::from_millis(2)).await;
    let cfg = ConsumerConfig::default().connections_max_idle(Duration::from_nanos(1));
    assert!(
        conn.idle_expired(cfg.connections_max_idle),
        "coordinator socket was not idle"
    );
    let mut prior = HashMap::new();
    let _sent = coord_roundtrip_with_bootstrap(
        &mut conn,
        &cfg,
        "group",
        COORDINATOR_GROUP,
        HEARTBEAT,
        |_version, _buf| Ok(()),
        &[],
        &HashMap::new(),
        &mut prior,
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "replacing an idle coordinator left the previous broker blocked in a read"
    );
    drop(conn);
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn replacing_an_idle_offset_coordinator_lets_the_broker_leave() {
    use super::offsets::coord_offsets_v10;
    use crate::net::BrokerConn;
    use crate::protocol::api_keys::OFFSET_FETCH;
    use std::sync::atomic::{AtomicUsize, Ordering};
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
                let _reader = tokio::spawn(async move {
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
    let mut conn = BrokerConn::connect(&addr, "idle-offset", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(Duration::from_millis(2)).await;
    let cfg = ConsumerConfig::default().connections_max_idle(Duration::from_nanos(1));
    let mut prior = HashMap::new();
    let _fetched = coord_offsets_v10(
        &mut conn,
        &cfg,
        "group",
        COORDINATOR_GROUP,
        OFFSET_FETCH,
        |_buf| Ok(()),
        &[],
        &HashMap::new(),
        &mut prior,
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "replacing an idle offset coordinator left the previous broker blocked in a read"
    );
    drop(conn);
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn replacing_an_idle_legacy_offset_coordinator_lets_the_broker_leave() {
    use super::offsets::coord_offsets_legacy;
    use crate::net::BrokerConn;
    use crate::protocol::api_keys::OFFSET_FETCH;
    use std::sync::atomic::{AtomicUsize, Ordering};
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
                let _reader = tokio::spawn(async move {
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
    let mut conn = BrokerConn::connect(&addr, "idle-legacy-offset", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(Duration::from_millis(2)).await;
    let cfg = ConsumerConfig::default().connections_max_idle(Duration::from_nanos(1));
    let mut prior = HashMap::new();
    let _fetched = coord_offsets_legacy(
        &mut conn,
        &cfg,
        "group",
        COORDINATOR_GROUP,
        OFFSET_FETCH,
        8,
        |_version, _buf| Ok(()),
        &[],
        &HashMap::new(),
        &mut prior,
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "replacing an idle legacy offset coordinator left the previous broker blocked in a read"
    );
    drop(conn);
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn a_retriable_coordinator_error_lets_the_broker_leave() {
    use super::coord_roundtrip_with_bootstrap;
    use crate::net::BrokerConn;
    use crate::protocol::api::{encode_api_versions_response, ApiVersion, ApiVersionsResponse};
    use crate::protocol::api_keys::{API_VERSIONS, FIND_COORDINATOR, HEARTBEAT};
    use crate::protocol::group::encode_find_coordinator_response;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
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
                                let mut response = Vec::new();
                                response.extend_from_slice(&6i32.to_be_bytes());
                                response.extend_from_slice(&correlation.to_be_bytes());
                                response.extend_from_slice(&16i16.to_be_bytes());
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
                continue;
            }
            let port = i32::from(addr.port());
            let _reader = tokio::spawn(async move {
                loop {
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
                    let Some(api_bytes) = request.get(0..2) else {
                        return;
                    };
                    let api = i16::from_be_bytes([
                        api_bytes.first().copied().unwrap_or(0),
                        api_bytes.get(1).copied().unwrap_or(0),
                    ]);
                    let Some(corr_bytes) = request.get(4..8) else {
                        return;
                    };
                    let correlation = i32::from_be_bytes([
                        corr_bytes.first().copied().unwrap_or(0),
                        corr_bytes.get(1).copied().unwrap_or(0),
                        corr_bytes.get(2).copied().unwrap_or(0),
                        corr_bytes.get(3).copied().unwrap_or(0),
                    ]);
                    let mut response = Vec::new();
                    if api == API_VERSIONS {
                        let mut body = bytes::BytesMut::new();
                        let encoded = encode_api_versions_response(
                            &mut body,
                            4,
                            &ApiVersionsResponse {
                                error_code: 0,
                                api_keys: vec![ApiVersion {
                                    api_key: FIND_COORDINATOR,
                                    min_version: 1,
                                    max_version: 1,
                                }],
                                throttle_time_ms: 0,
                                supported_features: Vec::new(),
                                finalized_features_epoch: None,
                                finalized_features: Vec::new(),
                                zk_migration_ready: false,
                            },
                        );
                        if encoded.is_err() {
                            return;
                        }
                        let len = i32::try_from(4 + body.len()).unwrap_or(0);
                        response.extend_from_slice(&len.to_be_bytes());
                        response.extend_from_slice(&correlation.to_be_bytes());
                        response.extend_from_slice(&body);
                    } else if api == FIND_COORDINATOR {
                        let mut body = bytes::BytesMut::new();
                        let encoded = encode_find_coordinator_response(
                            &mut body,
                            1,
                            1,
                            "127.0.0.1",
                            port,
                            "group",
                        );
                        if encoded.is_err() {
                            return;
                        }
                        let len = i32::try_from(4 + body.len()).unwrap_or(0);
                        response.extend_from_slice(&len.to_be_bytes());
                        response.extend_from_slice(&correlation.to_be_bytes());
                        response.extend_from_slice(&body);
                    } else {
                        return;
                    }
                    if socket.write_all(&response).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    let mut conn =
        BrokerConn::connect(&addr.to_string(), "retriable-coord", Duration::from_secs(2))
            .await
            .unwrap();
    conn.heartbeat_version = 0;
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut cfg = ConsumerConfig::bootstrap([addr.to_string()]);
    cfg.connections_max_idle = Duration::ZERO;
    cfg.request_timeout = Duration::from_secs(2);
    cfg.connect_timeout = Duration::from_secs(2);
    cfg.max_wait_ms = 10;
    let mut prior = HashMap::new();
    let _sent = coord_roundtrip_with_bootstrap(
        &mut conn,
        &cfg,
        "group",
        COORDINATOR_GROUP,
        HEARTBEAT,
        |_version, _buf| Ok(()),
        &[],
        &HashMap::new(),
        &mut prior,
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "a retriable coordinator error left the previous broker blocked in a read"
    );
    drop(conn);
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn a_failed_coordinator_encode_lets_the_broker_leave() {
    use super::coord_roundtrip_with_bootstrap;
    use crate::net::BrokerConn;
    use crate::protocol::api_keys::HEARTBEAT;
    use std::io::ErrorKind;
    use std::sync::atomic::{AtomicUsize, Ordering};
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
                let _reader = tokio::spawn(async move {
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
    let mut conn = BrokerConn::connect(&addr, "encode-coord", Duration::from_secs(2))
        .await
        .unwrap();
    conn.heartbeat_version = 0;
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut cfg = ConsumerConfig::bootstrap([addr]);
    cfg.connections_max_idle = Duration::ZERO;
    cfg.request_timeout = Duration::from_secs(2);
    cfg.connect_timeout = Duration::from_secs(2);
    cfg.max_wait_ms = 10;
    let mut prior = HashMap::new();
    let _sent = coord_roundtrip_with_bootstrap(
        &mut conn,
        &cfg,
        "group",
        COORDINATOR_GROUP,
        HEARTBEAT,
        |_version, _buf| {
            Err(crate::Error::Io(std::io::Error::new(
                ErrorKind::ConnectionReset,
                "coordinator encode failed",
            )))
        },
        &[],
        &HashMap::new(),
        &mut prior,
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "a failed coordinator encode left the previous broker blocked in a read"
    );
    drop(conn);
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn a_failed_offset_encode_lets_the_broker_leave() {
    use super::offsets::coord_offsets_legacy;
    use crate::net::BrokerConn;
    use crate::protocol::api_keys::OFFSET_FETCH;
    use std::io::ErrorKind;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncReadExt;

    async fn count_first(listener: tokio::net::TcpListener, open: Arc<AtomicUsize>) {
        let mut first = true;
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            if first {
                first = false;
                let flag = Arc::clone(&open);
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
                let _reader = tokio::spawn(async move {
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
    }

    let fail = || {
        Err(crate::Error::Io(std::io::Error::new(
            ErrorKind::ConnectionReset,
            "offset encode failed",
        )))
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let peer = tokio::spawn(count_first(listener, Arc::clone(&open)));
    let mut conn = BrokerConn::connect(&addr, "encode-offset", Duration::from_secs(2))
        .await
        .unwrap();
    conn.offset_fetch_version = 2;
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut cfg = ConsumerConfig::bootstrap([addr]);
    cfg.connections_max_idle = Duration::ZERO;
    cfg.request_timeout = Duration::from_secs(2);
    cfg.connect_timeout = Duration::from_secs(2);
    cfg.max_wait_ms = 10;
    let mut prior = HashMap::new();
    let _fetched = coord_offsets_legacy(
        &mut conn,
        &cfg,
        "group",
        COORDINATOR_GROUP,
        OFFSET_FETCH,
        2,
        |_version, _buf| fail(),
        &[],
        &HashMap::new(),
        &mut prior,
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "a failed offset encode left the previous broker blocked in a read"
    );
    drop(conn);
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn a_failed_v10_offset_encode_lets_the_broker_leave() {
    use super::offsets::coord_offsets_v10;
    use crate::net::BrokerConn;
    use crate::protocol::api_keys::OFFSET_FETCH;
    use std::io::ErrorKind;
    use std::sync::atomic::{AtomicUsize, Ordering};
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
                let _reader = tokio::spawn(async move {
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
    let mut conn = BrokerConn::connect(&addr, "encode-offset-v10", Duration::from_secs(2))
        .await
        .unwrap();
    conn.offset_fetch_version = 10;
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut cfg = ConsumerConfig::bootstrap([addr]);
    cfg.connections_max_idle = Duration::ZERO;
    cfg.request_timeout = Duration::from_secs(2);
    cfg.connect_timeout = Duration::from_secs(2);
    cfg.max_wait_ms = 10;
    let mut prior = HashMap::new();
    let _fetched = coord_offsets_v10(
        &mut conn,
        &cfg,
        "group",
        COORDINATOR_GROUP,
        OFFSET_FETCH,
        |_buf| {
            Err(crate::Error::Io(std::io::Error::new(
                ErrorKind::ConnectionReset,
                "v10 offset encode failed",
            )))
        },
        &[],
        &HashMap::new(),
        &mut prior,
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "a failed v10 offset encode left the previous broker blocked in a read"
    );
    drop(conn);
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn a_retriable_offset_error_lets_the_broker_leave() {
    use super::offsets::coord_offsets_legacy;
    use crate::net::BrokerConn;
    use crate::protocol::api::{encode_api_versions_response, ApiVersion, ApiVersionsResponse};
    use crate::protocol::api_keys::{API_VERSIONS, FIND_COORDINATOR, OFFSET_FETCH};
    use crate::protocol::group::encode_find_coordinator_response;
    use crate::protocol::group::encode_offset_fetch_response;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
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
                                let encoded =
                                    encode_offset_fetch_response(&mut body, 2, "group", &[], 16);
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
                continue;
            }
            let port = i32::from(addr.port());
            let _reader = tokio::spawn(async move {
                loop {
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
                    let Some(api_bytes) = request.get(0..2) else {
                        return;
                    };
                    let api = i16::from_be_bytes([
                        api_bytes.first().copied().unwrap_or(0),
                        api_bytes.get(1).copied().unwrap_or(0),
                    ]);
                    let Some(corr_bytes) = request.get(4..8) else {
                        return;
                    };
                    let correlation = i32::from_be_bytes([
                        corr_bytes.first().copied().unwrap_or(0),
                        corr_bytes.get(1).copied().unwrap_or(0),
                        corr_bytes.get(2).copied().unwrap_or(0),
                        corr_bytes.get(3).copied().unwrap_or(0),
                    ]);
                    let mut response = Vec::new();
                    if api == API_VERSIONS {
                        let mut body = bytes::BytesMut::new();
                        let encoded = encode_api_versions_response(
                            &mut body,
                            4,
                            &ApiVersionsResponse {
                                error_code: 0,
                                api_keys: vec![ApiVersion {
                                    api_key: FIND_COORDINATOR,
                                    min_version: 1,
                                    max_version: 1,
                                }],
                                throttle_time_ms: 0,
                                supported_features: Vec::new(),
                                finalized_features_epoch: None,
                                finalized_features: Vec::new(),
                                zk_migration_ready: false,
                            },
                        );
                        if encoded.is_err() {
                            return;
                        }
                        let len = i32::try_from(4 + body.len()).unwrap_or(0);
                        response.extend_from_slice(&len.to_be_bytes());
                        response.extend_from_slice(&correlation.to_be_bytes());
                        response.extend_from_slice(&body);
                    } else if api == FIND_COORDINATOR {
                        let mut body = bytes::BytesMut::new();
                        let encoded = encode_find_coordinator_response(
                            &mut body,
                            1,
                            1,
                            "127.0.0.1",
                            port,
                            "group",
                        );
                        if encoded.is_err() {
                            return;
                        }
                        let len = i32::try_from(4 + body.len()).unwrap_or(0);
                        response.extend_from_slice(&len.to_be_bytes());
                        response.extend_from_slice(&correlation.to_be_bytes());
                        response.extend_from_slice(&body);
                    } else {
                        return;
                    }
                    if socket.write_all(&response).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    let mut conn = BrokerConn::connect(
        &addr.to_string(),
        "retriable-offset",
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    conn.offset_fetch_version = 2;
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut cfg = ConsumerConfig::bootstrap([addr.to_string()]);
    cfg.connections_max_idle = Duration::ZERO;
    cfg.request_timeout = Duration::from_secs(2);
    cfg.connect_timeout = Duration::from_secs(2);
    cfg.max_wait_ms = 10;
    let mut prior = HashMap::new();
    let _fetched = coord_offsets_legacy(
        &mut conn,
        &cfg,
        "group",
        COORDINATOR_GROUP,
        OFFSET_FETCH,
        2,
        |_version, _buf| Ok(()),
        &[],
        &HashMap::new(),
        &mut prior,
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "a retriable offset error left the previous broker blocked in a read"
    );
    drop(conn);
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn a_retriable_v10_offset_error_lets_the_broker_leave() {
    use super::offsets::coord_offsets_v10;
    use crate::net::BrokerConn;
    use crate::protocol::api::{encode_api_versions_response, ApiVersion, ApiVersionsResponse};
    use crate::protocol::api_keys::{API_VERSIONS, FIND_COORDINATOR, OFFSET_FETCH};
    use crate::protocol::group::{
        encode_find_coordinator_response, encode_offset_fetch_response_data,
        OffsetFetchGroupResponseData, OffsetFetchResponseData, OffsetLimits,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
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
                                let encoded = encode_offset_fetch_response_data(
                                    &OffsetFetchResponseData {
                                        groups: vec![OffsetFetchGroupResponseData {
                                            group_id: "group".to_string(),
                                            error_code: 16,
                                            ..OffsetFetchGroupResponseData::default()
                                        }],
                                        ..OffsetFetchResponseData::default()
                                    },
                                    10,
                                    OffsetLimits::default(),
                                );
                                if let Ok(body) = encoded {
                                    let mut response = Vec::new();
                                    let len = i32::try_from(5 + body.len()).unwrap_or(0);
                                    response.extend_from_slice(&len.to_be_bytes());
                                    response.extend_from_slice(&correlation.to_be_bytes());
                                    response.push(0);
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
                continue;
            }
            let port = i32::from(addr.port());
            let _reader = tokio::spawn(async move {
                loop {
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
                    let Some(api_bytes) = request.get(0..2) else {
                        return;
                    };
                    let api = i16::from_be_bytes([
                        api_bytes.first().copied().unwrap_or(0),
                        api_bytes.get(1).copied().unwrap_or(0),
                    ]);
                    let Some(corr_bytes) = request.get(4..8) else {
                        return;
                    };
                    let correlation = i32::from_be_bytes([
                        corr_bytes.first().copied().unwrap_or(0),
                        corr_bytes.get(1).copied().unwrap_or(0),
                        corr_bytes.get(2).copied().unwrap_or(0),
                        corr_bytes.get(3).copied().unwrap_or(0),
                    ]);
                    let mut response = Vec::new();
                    if api == API_VERSIONS {
                        let mut body = bytes::BytesMut::new();
                        let encoded = encode_api_versions_response(
                            &mut body,
                            4,
                            &ApiVersionsResponse {
                                error_code: 0,
                                api_keys: vec![ApiVersion {
                                    api_key: FIND_COORDINATOR,
                                    min_version: 1,
                                    max_version: 1,
                                }],
                                throttle_time_ms: 0,
                                supported_features: Vec::new(),
                                finalized_features_epoch: None,
                                finalized_features: Vec::new(),
                                zk_migration_ready: false,
                            },
                        );
                        if encoded.is_err() {
                            return;
                        }
                        let len = i32::try_from(4 + body.len()).unwrap_or(0);
                        response.extend_from_slice(&len.to_be_bytes());
                        response.extend_from_slice(&correlation.to_be_bytes());
                        response.extend_from_slice(&body);
                    } else if api == FIND_COORDINATOR {
                        let mut body = bytes::BytesMut::new();
                        let encoded = encode_find_coordinator_response(
                            &mut body,
                            1,
                            1,
                            "127.0.0.1",
                            port,
                            "group",
                        );
                        if encoded.is_err() {
                            return;
                        }
                        let len = i32::try_from(4 + body.len()).unwrap_or(0);
                        response.extend_from_slice(&len.to_be_bytes());
                        response.extend_from_slice(&correlation.to_be_bytes());
                        response.extend_from_slice(&body);
                    } else {
                        return;
                    }
                    if socket.write_all(&response).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    let mut conn = BrokerConn::connect(
        &addr.to_string(),
        "retriable-offset-v10",
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    conn.offset_fetch_version = 10;
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut cfg = ConsumerConfig::bootstrap([addr.to_string()]);
    cfg.connections_max_idle = Duration::ZERO;
    cfg.request_timeout = Duration::from_secs(2);
    cfg.connect_timeout = Duration::from_secs(2);
    cfg.max_wait_ms = 10;
    let mut prior = HashMap::new();
    let _fetched = coord_offsets_v10(
        &mut conn,
        &cfg,
        "group",
        COORDINATOR_GROUP,
        OFFSET_FETCH,
        |_buf| Ok(()),
        &[],
        &HashMap::new(),
        &mut prior,
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "a retriable v10 offset error left the previous broker blocked in a read"
    );
    drop(conn);
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn stopping_a_finished_group_handshake_lets_the_broker_leave() {
    use super::finish_aborted_group_handshakes;
    use crate::net::BrokerConn;
    use crate::protocol::api::ApiVersionsResponse;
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
    let conn = BrokerConn::connect(&addr, "group-handshake", Duration::from_secs(2))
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
    let mut set = tokio::task::JoinSet::<(
        usize,
        Result<(BrokerConn, i16, ApiVersionsResponse), crate::Error>,
    )>::new();
    let _ = set.spawn(async move { (0usize, Ok((conn, 1i16, versions))) });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    finish_aborted_group_handshakes(set).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "stopping a finished group handshake left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn stopping_a_group_heartbeat_lets_the_broker_leave() {
    use crate::group::heartbeat::finish_heartbeat_task;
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
    let conn = BrokerConn::connect(&addr, "group-heartbeat", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let task = Arc::new(tokio::spawn(async move {
        let _hold = conn;
        std::future::pending::<()>().await;
    }));
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    finish_heartbeat_task(task, std::time::Instant::now()).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "stopping a group heartbeat left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn an_aborted_group_handshake_lets_the_broker_leave() {
    use super::{finish_aborted_group_handshakes, CoordHandshake};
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
    let conn = BrokerConn::connect(&addr, "abort-group", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut inflight = tokio::task::JoinSet::new();
    let _spawned = inflight.spawn(async move {
        let _hold = conn;
        std::future::pending::<(usize, crate::Result<CoordHandshake>)>().await
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    finish_aborted_group_handshakes(inflight).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "an aborted group handshake left the broker blocked in a read"
    );
    peer.abort();
}
