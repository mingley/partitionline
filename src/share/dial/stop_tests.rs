use crate::consumer::ConsumerConfig;
use crate::share::connection::discard_share_sockets;
use crate::share::connection::drop_closed_share_conns;
use crate::share::connection::finish_share_peer;
use crate::share::connection::retire_share_conn;
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use super::*;
use crate::protocol::api::ApiVersion;
use crate::protocol::api_keys::FETCH;

#[tokio::test(flavor = "current_thread")]
async fn retiring_a_share_coordinator_lets_the_broker_leave() {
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
    let conn = BrokerConn::connect(&addr, "share-coord-retire", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut held = Some(conn);
    retire_share_conn(&mut held).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "retiring a share coordinator left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn leaving_a_share_group_lets_the_leader_leave() {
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
    let conn = BrokerConn::connect(&addr, "share-leave", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut conns = HashMap::new();
    let _stored = conns.insert(
        1,
        ShareNodeConnection {
            conn,
            fetch_version: 0,
            acknowledge_version: 0,
        },
    );
    discard_share_sockets(&mut conns).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "leaving a share group left the leader blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn finishing_a_share_acknowledgement_lets_the_broker_leave() {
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
    let conn = BrokerConn::connect(&addr, "share-ack-done", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    finish_share_peer(ShareNodeConnection {
        conn,
        fetch_version: 0,
        acknowledge_version: 0,
    })
    .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "finishing a share acknowledgement left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn resetting_a_share_session_lets_the_broker_leave() {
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
        loop {
            let Ok((mut socket, _)) = other.accept().await else {
                return;
            };
            let _task = tokio::spawn(async move {
                let mut buf = [0u8; 8];
                loop {
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => continue,
                    }
                }
            });
        }
    });
    let leader = BrokerConn::connect(&leader_addr, "share-leader", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let consumer_conn = BrokerConn::connect(&other_addr, "share-consumer", Duration::from_secs(2))
        .await
        .unwrap();
    let coord = BrokerConn::connect(&other_addr, "share-coord", Duration::from_secs(2))
        .await
        .unwrap();
    let mut group = ShareGroup::test_holding(
        Consumer::test_holding(ConsumerConfig::default(), consumer_conn),
        coord,
        leader,
    );
    group.reset_node_session(1).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "resetting a share session left the broker blocked in a read"
    );
    drop(group);
    leader_peer.abort();
    other_peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn ending_a_share_retry_watch_keeps_the_leader_socket() {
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
    let conn = BrokerConn::connect(&addr.to_string(), "share-keep", Duration::from_secs(2))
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
    let mut conns = HashMap::new();
    let _ = conns.insert(
        1,
        ShareNodeConnection {
            conn,
            fetch_version: 0,
            acknowledge_version: 0,
        },
    );
    {
        let mut waiting = std::pin::pin!(drop_closed_share_conns(&mut conns));
        tokio::select! {
            biased;
            _ = &mut waiting => panic!("the share retry watch finished before the backoff ended"),
            _ = tokio::time::sleep(Duration::from_millis(30)) => {}
        }
    }
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let saw = accepted.await.unwrap();
    assert!(
        saw.is_err(),
        "ending the share retry watch shut a live leader socket: {saw:?}"
    );
    assert!(
        conns.contains_key(&1),
        "ending the share retry watch dropped the leader connection"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn queued_byte_does_not_hide_a_later_share_close() {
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
    let conn = BrokerConn::connect(&addr.to_string(), "share-byte", Duration::from_secs(2))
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
    let mut conns = HashMap::new();
    let _ = conns.insert(
        1,
        ShareNodeConnection {
            conn,
            fetch_version: 0,
            acknowledge_version: 0,
        },
    );
    {
        let mut waiting = std::pin::pin!(drop_closed_share_conns(&mut conns));
        tokio::select! {
            biased;
            _ = &mut waiting => panic!("a queued byte finished the share retry watch"),
            _ = tokio::time::sleep(Duration::from_millis(30)) => {}
        }
        gate_tx.send(()).unwrap();
        let noticed = tokio::time::timeout(Duration::from_millis(300), waiting).await;
        assert!(
            noticed.is_ok(),
            "a close after a queued byte was not noticed during the share retry"
        );
    }
    let saw = accepted.await.unwrap();
    assert!(
        matches!(saw, Ok(Ok(0))),
        "peer stayed in the read after it closed a share socket that already had a queued byte: {saw:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn wakeup_keeps_a_share_dial_that_already_finished() {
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
    let mut node_keys = HashMap::new();
    let learned = vec![ApiVersion {
        api_key: FETCH,
        min_version: 0,
        max_version: 4,
    }];
    let _ = node_keys.insert(1, learned.clone());
    let _ = node_keys.insert(2, learned);
    let opened = ShareGroup::open_share_dials(
        ShareDialConfig {
            client_id: "share-dial".to_string(),
            connect_timeout: Duration::from_secs(2),
            tls: None,
            sasl_plain: None,
            sasl_scram: None,
            sasl_scram_sha512: None,
            sasl_oauthbearer: None,
            sasl_oauthbearer_oidc: None,
            bootstrap_addr: String::new(),
            known_keys: Vec::new(),
            node_keys,
            addr_keys: HashMap::new(),
            coord_addr: String::new(),
            coord_keys: Vec::new(),
        },
        vec![(1, addr_a), (2, addr_b)],
        Instant::now() + Duration::from_secs(2),
        wakeup,
        tokio::sync::watch::channel(false).1,
    )
    .await;
    hold.abort();
    let mut nodes: Vec<i32> = opened.iter().map(|dial| dial.node).collect();
    nodes.sort_unstable();
    assert_eq!(nodes, vec![1, 2]);
}

#[tokio::test(flavor = "current_thread")]
async fn wakeup_stops_a_blocked_share_dial() {
    use tokio::io::AsyncReadExt;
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
        let _read = sock.read(&mut buf).await;
        dropped_flag.store(true, Ordering::SeqCst);
    });
    let wakeup = Arc::new(AtomicBool::new(false));
    let (wake_tx, wake_rx) = tokio::sync::watch::channel(false);
    let dial = ShareGroup::open_share_dials(
        ShareDialConfig {
            client_id: "share-wake".to_string(),
            connect_timeout: Duration::from_secs(30),
            tls: None,
            sasl_plain: None,
            sasl_scram: None,
            sasl_scram_sha512: None,
            sasl_oauthbearer: None,
            sasl_oauthbearer_oidc: None,
            bootstrap_addr: String::new(),
            known_keys: Vec::new(),
            node_keys: HashMap::new(),
            addr_keys: HashMap::new(),
            coord_addr: String::new(),
            coord_keys: Vec::new(),
        },
        vec![(2, addr)],
        Instant::now() + Duration::from_secs(2),
        Arc::clone(&wakeup),
        wake_rx,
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
        "wakeup left the share dial blocked in a broker read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn finishing_aborted_share_fetches_stops_the_task() {
    use tokio::io::AsyncReadExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&accepted);
    let hold = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        flag.store(true, Ordering::SeqCst);
        std::future::pending::<()>().await;
        drop(sock);
    });
    let mut set = tokio::task::JoinSet::new();
    let handle = set.spawn(async move {
        let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 1];
        let _n = sock.read(&mut buf).await;
    });
    while !accepted.load(Ordering::SeqCst) {
        tokio::task::yield_now().await;
    }
    assert!(
        !handle.is_finished(),
        "the fetch should still be waiting on the broker"
    );
    let started = Instant::now();
    finish_aborted_join_set(set, Instant::now()).await;
    assert!(
        started.elapsed() < Duration::from_millis(200),
        "finish waited for the broker read: {:?}",
        started.elapsed()
    );
    assert!(
        handle.is_finished(),
        "finish returned while the share fetch was still alive"
    );
    hold.abort();
}
