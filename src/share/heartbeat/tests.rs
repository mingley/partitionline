use super::super::acquisition::{
    acquisition_at, remember_acquisition, Acquisition, AcquisitionMap,
};
use super::*;
use crate::error::Error;
use crate::protocol::api_keys::SHARE_FETCH;
use crate::share::tests::share_group_for_dial_test;
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;

#[tokio::test(flavor = "current_thread")]
async fn unremembered_share_leader_fallback_uses_one_deadline() {
    use crate::protocol::api::{encode_api_versions_response, ApiVersion, ApiVersionsResponse};
    use crate::protocol::api_keys::API_VERSIONS;
    use std::sync::atomic::Ordering;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let saw_fallback = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&saw_fallback);
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let length = socket.read_i32().await.unwrap();
        assert!((8..=4096).contains(&length));
        let mut request = vec![0; usize::try_from(length).unwrap()];
        let _read = socket.read_exact(&mut request).await.unwrap();
        assert_eq!(
            i16::from_be_bytes(request[0..2].try_into().unwrap()),
            API_VERSIONS
        );
        assert_eq!(i16::from_be_bytes(request[2..4].try_into().unwrap()), 4);
        tokio::time::sleep(Duration::from_millis(500)).await;
        let response = ApiVersionsResponse {
            error_code: crate::error::UNSUPPORTED_VERSION,
            api_keys: vec![ApiVersion {
                api_key: API_VERSIONS,
                min_version: 0,
                max_version: 0,
            }],
            throttle_time_ms: 0,
            supported_features: Vec::new(),
            finalized_features_epoch: None,
            finalized_features: Vec::new(),
            zk_migration_ready: false,
        };
        let mut body = bytes::BytesMut::new();
        encode_api_versions_response(&mut body, 4, &response).unwrap();
        socket
            .write_i32(i32::try_from(4 + body.len()).unwrap())
            .await
            .unwrap();
        socket.write_all(&request[4..8]).await.unwrap();
        socket.write_all(&body).await.unwrap();
        let length = socket.read_i32().await.unwrap();
        assert!((8..=4096).contains(&length));
        let mut fallback = vec![0; usize::try_from(length).unwrap()];
        let _read = socket.read_exact(&mut fallback).await.unwrap();
        assert_eq!(
            i16::from_be_bytes(fallback[0..2].try_into().unwrap()),
            API_VERSIONS
        );
        assert_eq!(i16::from_be_bytes(fallback[2..4].try_into().unwrap()), 0);
        flag.store(true, Ordering::SeqCst);
        let mut bytes = [0u8; 64];
        while matches!(socket.read(&mut bytes).await, Ok(n) if n > 0) {}
    });
    let (mut group, _parked) = share_group_for_dial_test().await;
    group.cfg.connect_timeout = Duration::from_secs(2);
    let leaders = HashMap::from([(2, addr)]);
    let start = Instant::now();
    let deadline = start + Duration::from_millis(700);
    let result = group
        .node_share_version_until(2, SHARE_FETCH, deadline, Some(&leaders))
        .await;
    assert!(
        matches!(result, Err(Error::Timeout)),
        "unexpected result: {result:?}"
    );
    assert!(
        saw_fallback.load(Ordering::SeqCst),
        "the broker did not receive the fallback request"
    );
    assert!(
        start.elapsed() < Duration::from_millis(1050),
        "fallback exceeded the total deadline: {:?}",
        start.elapsed()
    );
    tokio::time::timeout(Duration::from_secs(1), peer)
        .await
        .unwrap()
        .unwrap();
}
#[tokio::test(flavor = "current_thread")]
async fn unremembered_share_leader_stalled_tls_obeys_deadline() {
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let saw_tls = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&saw_tls);
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut bytes = [0u8; 256];
        let first = socket.read(&mut bytes).await.unwrap();
        assert!(first > 0, "client did not start TLS");
        flag.store(true, std::sync::atomic::Ordering::SeqCst);
        while matches!(socket.read(&mut bytes).await, Ok(n) if n > 0) {}
    });
    let (mut group, _parked) = share_group_for_dial_test().await;
    group.cfg.tls = Some(crate::net::TlsConfig::default().server_name("localhost"));
    group.cfg.connect_timeout = Duration::from_secs(1);
    let leaders = HashMap::from([(2, addr)]);
    let start = Instant::now();
    let deadline = start + Duration::from_millis(200);
    let result = group
        .node_share_version_until(2, SHARE_FETCH, deadline, Some(&leaders))
        .await;
    assert!(
        matches!(result, Err(Error::Timeout)),
        "unexpected result: {result:?}"
    );
    assert!(saw_tls.load(std::sync::atomic::Ordering::SeqCst));
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "TLS exceeded the total deadline: {:?}",
        start.elapsed()
    );
    tokio::time::timeout(Duration::from_secs(1), peer)
        .await
        .unwrap()
        .unwrap();
}
#[tokio::test]
async fn remembered_acquisitions_merge_and_split() {
    let topic = crate::consumer::TopicName::from("orders");
    let mut map = AcquisitionMap::new();
    let same = Acquisition {
        node: 4,
        delivery_count: 1,
        expires_at: None,
    };
    remember_acquisition(&mut map, &topic, 0, 1, same);
    remember_acquisition(&mut map, &topic, 0, 3, same);
    remember_acquisition(&mut map, &topic, 0, 2, same);
    let runs = map.get("orders").expect("runs");
    assert_eq!(
        runs.runs
            .iter()
            .map(|run| (run.first, run.last))
            .collect::<Vec<_>>(),
        vec![(1, 2), (3, 3)]
    );
    let later = Acquisition {
        node: 4,
        delivery_count: 2,
        expires_at: None,
    };
    remember_acquisition(&mut map, &topic, 1, 8, later);
    remember_acquisition(&mut map, &topic, 1, 8, later);
    assert_eq!(
        acquisition_at(&map, &topic, 1, 8).map(|found| found.delivery_count),
        Some(2)
    );
    remember_acquisition(&mut map, &topic, 1, 8, same);
    assert_eq!(
        acquisition_at(&map, &topic, 1, 8).map(|found| found.delivery_count),
        Some(1)
    );
    assert_eq!(
        acquisition_at(&map, &topic, 0, 2).map(|found| found.node),
        Some(4)
    );
}
#[test]
fn an_unchanged_share_member_id_keeps_both_buffers() {
    let mut local = String::from("member-1");
    let mut shared = String::from("member-1");
    let local_ptr = local.as_ptr();
    let shared_ptr = shared.as_ptr();
    super::publish_member_id(&mut local, &mut shared, "member-1");
    assert_eq!(local.as_ptr(), local_ptr);
    assert_eq!(shared.as_ptr(), shared_ptr);
    super::publish_member_id(&mut local, &mut shared, "");
    assert_eq!(local, "member-1");
    assert_eq!(shared, "member-1");
    super::publish_member_id(&mut local, &mut shared, "member-2");
    assert_eq!(local, "member-2");
    assert_eq!(shared, "member-2");
}
#[test]
fn fenced_share_member_restarts_at_the_join_epoch() {
    assert!(share_membership_lost(error::FENCED_MEMBER_EPOCH));
    assert!(share_membership_lost(error::UNKNOWN_MEMBER_ID));
    assert!(!share_membership_lost(0));
    assert!(!share_membership_lost(error::FENCED_INSTANCE_ID));
    assert_eq!(
        share_heartbeat_epoch(error::FENCED_MEMBER_EPOCH, 9, 9),
        ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH
    );
    assert_eq!(
        share_heartbeat_epoch(error::UNKNOWN_MEMBER_ID, -1, 4),
        ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH
    );
    assert_eq!(share_heartbeat_epoch(0, 6, 4), 6);
    assert_eq!(share_heartbeat_epoch(0, 0, 4), 4);
    assert_eq!(share_heartbeat_epoch(error::STALE_MEMBER_EPOCH, 2, 5), 2);
    assert_eq!(share_heartbeat_epoch(error::STALE_MEMBER_EPOCH, 0, 5), 0);
    assert_eq!(
        share_heartbeat_epoch(error::STALE_MEMBER_EPOCH, -1, 5),
        ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH
    );
    assert_eq!(
        share_heartbeat_subscription(
            ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH,
            &["t".into()]
        ),
        Some(vec!["t".into()])
    );
    assert_eq!(share_heartbeat_subscription(4, &["t".into()]), None);
}
#[tokio::test(flavor = "current_thread")]
async fn stopping_a_share_heartbeat_lets_the_broker_leave() {
    use crate::net::BrokerConn;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};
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
    let conn = BrokerConn::connect(&addr, "share-heartbeat", Duration::from_secs(2))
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
    finish_share_heartbeat(task, Instant::now()).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "stopping a share heartbeat left the broker blocked in a read"
    );
    peer.abort();
}
