use super::super::config::ConsumerConfig;
use super::*;
use crate::protocol::api::ApiVersion;
use crate::protocol::api_keys::FETCH;

#[tokio::test(flavor = "current_thread")]
async fn a_wakeup_lets_the_leader_leave() {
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
        crate::net::BrokerConn::connect(&leader_addr, "wakeup-leader", Duration::from_secs(2))
            .await
            .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let bootstrap =
        crate::net::BrokerConn::connect(&other_addr, "wakeup-bootstrap", Duration::from_secs(2))
            .await
            .unwrap();
    let mut consumer = Consumer::test_holding(ConsumerConfig::default(), bootstrap);
    let _stored = consumer.conns.insert(1, leader);
    consumer.discard_leader_sockets().await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "a wakeup left the leader blocked in a read"
    );
    drop(consumer);
    leader_peer.abort();
    other_peer.abort();
}
#[tokio::test(flavor = "current_thread")]
async fn an_idle_leader_socket_is_shut_down_before_the_dial_returns() {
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
        crate::net::BrokerConn::connect(&leader_addr, "idle-leader", Duration::from_secs(2))
            .await
            .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let bootstrap =
        crate::net::BrokerConn::connect(&other_addr, "idle-bootstrap", Duration::from_secs(2))
            .await
            .unwrap();
    let mut consumer = Consumer::test_holding(
        ConsumerConfig::default().connections_max_idle(Duration::from_nanos(1)),
        bootstrap,
    );
    let _stored = consumer.conns.insert(1, leader);
    let mut connected = Vec::new();
    let mut by_leader = HashMap::new();
    let result = consumer
        .connect_parallel_fetch_nodes(
            vec![1],
            &mut connected,
            &mut by_leader,
            Instant::now() + Duration::from_secs(2),
        )
        .await;
    assert!(result.is_err(), "an unknown idle leader was dialed");
    assert!(
        !consumer.conns.contains_key(&1),
        "the idle leader socket was kept"
    );
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "an idle leader socket left the broker blocked in a read"
    );
    drop(consumer);
    leader_peer.abort();
    other_peer.abort();
}
#[tokio::test(flavor = "current_thread")]
async fn muted_bootstrap_failed_redials_follow_reconnect_backoff() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let conn = BrokerConn::connect(&addr, "closed-muted-backoff", Duration::from_secs(1))
        .await
        .unwrap();
    let (old_peer, _) = listener.accept().await.unwrap();
    drop(listener);
    let mut cfg = ConsumerConfig::bootstrap([addr.clone()]);
    cfg.max_wait_ms = 10;
    cfg.connect_timeout = Duration::from_millis(200);
    cfg.reconnect_backoff = Duration::from_millis(100);
    cfg.reconnect_backoff_max = Duration::from_millis(100);
    let mut consumer = Consumer::test_holding(cfg, conn);
    let _previous = consumer.cluster.brokers.insert(1, addr);
    consumer.conn.close();
    assert!(tokio::time::timeout(
        Duration::from_secs(1),
        consumer.watch_muted_fetch_sockets(&[1]),
    )
    .await
    .unwrap());
    assert_eq!(consumer.reconnect_fails.get(&1), Some(&1));
    let started = Instant::now();
    assert!(tokio::time::timeout(
        Duration::from_secs(1),
        consumer.watch_muted_fetch_sockets(&[1]),
    )
    .await
    .unwrap());
    assert!(
        started.elapsed() >= Duration::from_millis(80),
        "a repeated refused connection skipped the configured backoff: {:?}",
        started.elapsed()
    );
    assert_eq!(consumer.reconnect_fails.get(&1), Some(&2));
    drop(old_peer);
}
#[tokio::test(flavor = "current_thread")]
async fn wakeup_stops_a_blocked_leader_dial() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let accepted = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let accepted_flag = Arc::clone(&accepted);
    let dropped_flag = Arc::clone(&dropped);
    let peer = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        accepted_flag.store(true, Ordering::SeqCst);
        let mut buf = [0u8; 1];
        let _read = tokio::io::AsyncReadExt::read(&mut sock, &mut buf).await;
        dropped_flag.store(true, Ordering::SeqCst);
        drop(sock);
    });
    let wakeup = Arc::new(AtomicBool::new(false));
    let (wake_tx, wake_rx) = tokio::sync::watch::channel(false);
    let dial = Consumer::open_leader_dials(
        LeaderDialConfig {
            client_id: "dial-wake".to_string(),
            connect_timeout: Duration::from_secs(30),
            tls: None,
            sasl_plain: None,
            sasl_scram: None,
            sasl_scram_sha512: None,
            sasl_oauthbearer: None,
            sasl_oauthbearer_oidc: None,
        },
        vec![(2, addr)],
        Arc::clone(&wakeup),
        wake_rx,
        Instant::now() + Duration::from_secs(2),
    );
    tokio::pin!(dial);
    while !accepted.load(Ordering::SeqCst) {
        tokio::select! {
            biased;
            _ = &mut dial => panic!("dial returned before the broker accepted"),
            () = tokio::task::yield_now() => {}
        }
    }
    wakeup.store(true, Ordering::SeqCst);
    wake_tx.send(true).unwrap_or(());
    let started = Instant::now();
    let opened = (&mut dial).await;
    assert!(
        opened.is_empty(),
        "a blocked handshake is not a finished dial"
    );
    assert!(
        started.elapsed() < Duration::from_millis(200),
        "wakeup waited for the blocked handshake: {:?}",
        started.elapsed()
    );
    assert!(
        dropped.load(Ordering::SeqCst),
        "wakeup left the leader dial blocked in a broker read"
    );
    peer.abort();
}
#[tokio::test(flavor = "current_thread")]
async fn wakeup_keeps_a_leader_dial_that_already_finished() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn answer_versions(mut socket: tokio::net::TcpStream) -> tokio::net::TcpStream {
        let size = socket.read_i32().await.unwrap();
        let mut request = vec![0u8; usize::try_from(size).unwrap()];
        let _read = socket.read_exact(&mut request).await.unwrap();
        let versions = crate::protocol::api::ApiVersionsResponse {
            error_code: 0,
            api_keys: vec![ApiVersion {
                api_key: FETCH,
                min_version: 0,
                max_version: 4,
            }],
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
        socket
    }

    let listener_a = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener_b = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a = listener_a.local_addr().unwrap().to_string();
    let addr_b = listener_b.local_addr().unwrap().to_string();
    let wakeup = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&wakeup);
    let hold = tokio::spawn(async move {
        let ((sock_a, _), (sock_b, _)) =
            tokio::join!(async { listener_a.accept().await.unwrap() }, async {
                listener_b.accept().await.unwrap()
            },);
        let answered = tokio::join!(answer_versions(sock_a), answer_versions(sock_b));
        flag.store(true, Ordering::SeqCst);
        std::future::pending::<()>().await;
        drop(answered);
    });
    let opened = Consumer::open_leader_dials(
        LeaderDialConfig {
            client_id: "dial-drain".to_string(),
            connect_timeout: Duration::from_secs(2),
            tls: None,
            sasl_plain: None,
            sasl_scram: None,
            sasl_scram_sha512: None,
            sasl_oauthbearer: None,
            sasl_oauthbearer_oidc: None,
        },
        vec![(1, addr_a), (2, addr_b)],
        wakeup,
        tokio::sync::watch::channel(false).1,
        Instant::now() + Duration::from_secs(2),
    )
    .await;
    hold.abort();
    let mut nodes: Vec<i32> = opened.iter().map(|dial| dial.node).collect();
    nodes.sort_unstable();
    assert_eq!(nodes, vec![1, 2]);
}
#[tokio::test(flavor = "current_thread")]
async fn finishing_a_leader_dial_stops_the_task() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let accepted = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&accepted);
    let hold = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        flag.store(true, Ordering::SeqCst);
        std::future::pending::<()>().await;
        drop(sock);
    });
    let task = tokio::spawn(Consumer::open_leader_dials(
        LeaderDialConfig {
            client_id: "dial-finish".to_string(),
            connect_timeout: Duration::from_secs(30),
            tls: None,
            sasl_plain: None,
            sasl_scram: None,
            sasl_scram_sha512: None,
            sasl_oauthbearer: None,
            sasl_oauthbearer_oidc: None,
        },
        vec![(2, addr)],
        Arc::new(AtomicBool::new(false)),
        tokio::sync::watch::channel(false).1,
        Instant::now() + Duration::from_secs(30),
    ));
    let handle = task.abort_handle();
    let flight = LeaderDialFlight { task, ready: None };
    while !accepted.load(Ordering::SeqCst) {
        tokio::task::yield_now().await;
    }
    assert!(
        !handle.is_finished(),
        "the dial should still be waiting on the broker"
    );
    let started = Instant::now();
    let opened = flight.take(Instant::now()).await;
    assert!(
        opened.is_empty(),
        "an aborted handshake has no socket to keep"
    );
    assert!(
        started.elapsed() < Duration::from_millis(200),
        "finish waited for the broker read: {:?}",
        started.elapsed()
    );
    assert!(
        handle.is_finished(),
        "finish returned while the dial task was still alive"
    );
    hold.abort();
}
