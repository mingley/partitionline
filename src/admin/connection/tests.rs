use super::*;

#[tokio::test(flavor = "current_thread")]
async fn retrying_an_admin_node_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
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
        crate::net::BrokerConn::connect(&leader_addr, "admin-retry", Duration::from_secs(2))
            .await
            .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let bootstrap =
        crate::net::BrokerConn::connect(&other_addr, "admin-boot", Duration::from_secs(2))
            .await
            .unwrap();
    let mut admin = Admin::test_holding(bootstrap);
    let _stored = admin.conns.insert(
        2,
        crate::admin::offsets::AdminOffsetConn::test_holding(leader),
    );
    admin.discard_node_conn(2).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "retrying an admin node left the broker blocked in a read"
    );
    drop(admin);
    leader_peer.abort();
    other_peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn an_admin_bootstrap_race_lets_the_other_broker_leave() {
    use crate::protocol::api::{encode_api_versions_response, ApiVersionsResponse};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};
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
    let cfg = AdminConfig::bootstrap([first_addr, second_addr]);
    let stats = Arc::new(crate::metrics::AdminTracker::default());
    let opened = Admin::open_bootstrap(&cfg, &stats, Instant::now() + Duration::from_secs(2)).await;
    assert!(opened.is_ok(), "the admin bootstrap race did not finish");
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        2,
        "a bootstrap was not dialed"
    );
    assert_eq!(
        open.load(Ordering::SeqCst),
        1,
        "an admin bootstrap race left the unused broker blocked in a read"
    );
    drop(opened);
    first_peer.abort();
    second_peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn stopping_a_finished_admin_rpc_lets_the_broker_leave() {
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
    let conn = BrokerConn::connect(&addr, "admin-rpc", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let held = crate::admin::offsets::AdminOffsetConn::test_holding(conn);
    let mut rpcing = tokio::task::JoinSet::new();
    let _ = rpcing.spawn(async move {
        (
            1i32,
            0i16,
            held,
            Ok::<bytes::Bytes, crate::Error>(bytes::Bytes::new()),
        )
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let dialing =
        tokio::task::JoinSet::<(i32, Result<crate::admin::offsets::AdminOffsetConn>)>::new();
    Admin::stop_leader_exchange(dialing, rpcing).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "stopping a finished admin rpc left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn stopping_a_finished_admin_handshake_lets_the_broker_leave() {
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
    let conn = BrokerConn::connect(&addr, "admin-handshake", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let versions = crate::protocol::api::ApiVersionsResponse {
        error_code: 0,
        api_keys: Vec::new(),
        throttle_time_ms: 0,
        supported_features: Vec::new(),
        finalized_features_epoch: None,
        finalized_features: Vec::new(),
        zk_migration_ready: false,
    };
    let mut set = tokio::task::JoinSet::<
        crate::Result<(BrokerConn, crate::protocol::api::ApiVersionsResponse)>,
    >::new();
    let _ = set.spawn(async move { Ok((conn, versions)) });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    Admin::finish_aborted_handshakes(set).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "stopping a finished admin handshake left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn an_aborted_admin_handshake_lets_the_broker_leave() {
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
    let conn = BrokerConn::connect(&addr, "abort-admin", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut set = tokio::task::JoinSet::<
        crate::Result<(BrokerConn, crate::protocol::api::ApiVersionsResponse)>,
    >::new();
    let _spawned = set.spawn(async move {
        let _hold = conn;
        std::future::pending().await
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    Admin::finish_aborted_handshakes(set).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "an aborted admin handshake left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn an_aborted_indexed_admin_handshake_lets_the_broker_leave() {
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
    let conn = BrokerConn::connect(&addr, "abort-indexed-admin", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut set = tokio::task::JoinSet::<(
        usize,
        crate::Result<(BrokerConn, crate::protocol::api::ApiVersionsResponse)>,
    )>::new();
    let _spawned = set.spawn(async move {
        let _hold = conn;
        std::future::pending().await
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    Admin::finish_aborted_indexed_handshakes(set).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "an aborted indexed admin handshake left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn stopping_a_leader_exchange_lets_the_broker_leave() {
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
    let conn = crate::net::BrokerConn::connect(&addr, "stop-exchange", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let held = crate::admin::offsets::AdminOffsetConn::test_holding(conn);
    let mut dialing = tokio::task::JoinSet::new();
    let _spawned = dialing.spawn(async move {
        let _hold = held;
        std::future::pending::<(i32, Result<crate::admin::offsets::AdminOffsetConn>)>().await
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let rpcing = tokio::task::JoinSet::new();
    Admin::stop_leader_exchange(dialing, rpcing).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "stopping a leader exchange left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn admin_close_signals_all_sockets_before_waiting_for_a_busy_one() {
    use tokio::io::AsyncReadExt;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;

    async fn pair() -> (BrokerConn, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let conn = BrokerConn::connect(&addr, "admin-close", Duration::from_secs(2))
            .await
            .unwrap();
        (conn, listener.accept().await.unwrap().0)
    }

    let (bootstrap, mut first) = pair().await;
    let (dedicated, mut second) = pair().await;
    let (offsets, mut third) = pair().await;
    let (held, acquired) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let holder = tokio::spawn(offsets.test_hold_stream(held, wait));
    acquired.await.unwrap();

    let mut admin = Admin::test_holding(bootstrap);
    admin.group_offset_reader = Some(offsets);
    let _previous = admin.conns.insert(
        2,
        crate::admin::offsets::AdminOffsetConn::test_holding(dedicated),
    );
    let closing = tokio::spawn(admin.close());
    let budget = Duration::from_secs(2);
    tokio::time::timeout(budget, async {
        let mut byte = [0u8];
        assert_eq!(first.read(&mut byte).await.unwrap(), 0);
        assert_eq!(second.read(&mut byte).await.unwrap(), 0);
    })
    .await
    .expect("a busy offset socket delayed shutdown of independent broker sockets");
    assert!(!closing.is_finished());
    release.send(()).unwrap();
    holder.await.unwrap();
    tokio::time::timeout(budget, closing)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let read = tokio::time::timeout(budget, third.read(&mut [0u8]))
        .await
        .unwrap();
    assert_eq!(read.unwrap(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn replacing_an_admin_socket_lets_the_broker_leave() {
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
    let mut conn = crate::net::BrokerConn::connect(&addr, "admin-replace", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    Admin::retire_admin_socket(&mut conn).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "replacing an admin socket left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn dropping_the_bootstrap_socket_lets_the_broker_leave() {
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
    let conn = crate::net::BrokerConn::connect(&addr, "admin-drop", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut admin = Admin::test_holding(conn);
    let _inserted = admin
        .cluster
        .brokers
        .insert(1, admin.conn.addr().to_string());
    admin.drop_node_conn(1).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "dropping the admin socket left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn bootstrap_handshake_timeout_closes_the_socket() {
    use std::sync::atomic::{AtomicUsize, Ordering};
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
    let mut cfg = AdminConfig::bootstrap([addr.clone()]);
    cfg.request_timeout = Duration::from_millis(200);
    cfg.connect_timeout = Duration::from_millis(200);
    let stats = Arc::new(crate::metrics::AdminTracker::default());
    let result = Admin::open_one_bootstrap(
        &cfg,
        &addr,
        &stats,
        Instant::now() + Duration::from_millis(200),
    )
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

#[tokio::test(flavor = "current_thread")]
async fn remembered_sasl_timeout_closes_the_socket() {
    use crate::protocol::api::ApiVersion;
    use crate::protocol::api_keys::{SASL_AUTHENTICATE, SASL_HANDSHAKE};
    use std::sync::atomic::{AtomicUsize, Ordering};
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
    let mut cfg = AdminConfig::bootstrap([addr.clone()]);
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
    let stats = Arc::new(crate::metrics::AdminTracker::default());
    let result = dial_known_admin_socket(
        &addr,
        &cfg,
        &stats,
        &keys,
        Instant::now() + Duration::from_millis(200),
    )
    .await;
    assert!(matches!(result, Err(Error::Timeout)));
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "admin sasl left the socket open"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn admin_handshake_timeout_closes_the_socket() {
    use std::sync::atomic::{AtomicUsize, Ordering};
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
    let mut cfg = AdminConfig::bootstrap([addr.clone()]);
    cfg.request_timeout = Duration::from_millis(200);
    cfg.connect_timeout = Duration::from_millis(200);
    let stats = Arc::new(crate::metrics::AdminTracker::default());
    let result = dial_admin_socket(
        &addr,
        &cfg,
        &stats,
        Instant::now() + Duration::from_millis(200),
    )
    .await;
    assert!(
        matches!(result, Err(Error::Timeout)),
        "a silent admin broker should time out the handshake"
    );
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "admin handshake left the socket blocked in a broker read"
    );
    peer.abort();
}
