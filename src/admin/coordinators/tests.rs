use super::*;
use std::time::Duration;

#[tokio::test(flavor = "current_thread")]
async fn coordinator_keys_keep_the_first_seen_order() {
    let keys = unique_in_order(&["b", "a", "b", "a", "c"]);
    assert_eq!(keys, vec!["b", "a", "c"]);
}

#[tokio::test(flavor = "current_thread")]
async fn replacing_a_coordinator_address_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncReadExt;

    let leader_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let leader_addr = leader_listener.local_addr().unwrap();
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
    let leader = crate::net::BrokerConn::connect(
        &leader_addr.to_string(),
        "old-coord",
        Duration::from_secs(2),
    )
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
        4,
        crate::admin::offsets::AdminOffsetConn::test_holding(leader),
    );
    let _old = admin.cluster.brokers.insert(4, "127.0.0.1:1".to_string());
    let remembered = admin
        .remember_coordinator(4, "127.0.0.1", i32::from(leader_addr.port()))
        .await
        .unwrap();
    assert!(remembered, "the new coordinator address was rejected");
    assert!(
        !admin.conns.contains_key(&4),
        "the old coordinator socket was kept"
    );
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "replacing a coordinator address left the broker blocked in a read"
    );
    drop(admin);
    leader_peer.abort();
    other_peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn dropping_a_group_coordinator_lets_the_broker_leave() {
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
        crate::net::BrokerConn::connect(&leader_addr, "group-coord", Duration::from_secs(2))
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
        4,
        crate::admin::offsets::AdminOffsetConn::test_holding(leader),
    );
    admin
        .forget_coordinator(COORDINATOR_GROUP, &["group"], &[0], 4)
        .await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "dropping a group coordinator left the broker blocked in a read"
    );
    drop(admin);
    leader_peer.abort();
    other_peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn a_repeated_group_id_stays_in_arrival_order() {
    let grouped = group_named(
        [
            ("orders".to_owned(), 1),
            ("orders".to_owned(), 2),
            ("payments".to_owned(), 3),
        ],
        |item| item.0.as_str(),
    );
    assert_eq!(grouped.len(), 2);
    let orders = grouped
        .get("orders")
        .map(|queue| queue.iter().map(|item| item.1).collect::<Vec<_>>());
    assert_eq!(orders, Some(vec![1, 2]));
    assert_eq!(
        grouped
            .get("payments")
            .and_then(|queue| queue.front())
            .map(|item| item.1),
        Some(3)
    );
}
