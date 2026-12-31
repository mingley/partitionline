use super::*;
use crate::net::BrokerConn;

#[tokio::test(flavor = "current_thread")]
async fn a_finished_leader_rpc_is_kept_when_the_rest_abort() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hold = tokio::spawn(async move {
        let accepted = listener.accept().await.unwrap();
        std::future::pending::<()>().await;
        drop(accepted);
    });
    let conn = BrokerConn::connect(&addr.to_string(), "admin-reap", Duration::from_secs(1))
        .await
        .unwrap();
    let versions = crate::protocol::api::ApiVersionsResponse {
        api_keys: vec![crate::protocol::api::ApiVersion {
            api_key: crate::protocol::api_keys::LIST_OFFSETS,
            min_version: 0,
            max_version: 10,
        }],
        ..Default::default()
    };
    let opened = AdminOffsetConn::new(conn, &versions);
    let mut rpcing = tokio::task::JoinSet::new();
    let _ = rpcing.spawn(async move { (4, 7i16, opened, Ok(Bytes::from_static(b"ok"))) });
    let _ = rpcing.spawn(async {
        std::future::pending::<(i32, i16, AdminOffsetConn, Result<Bytes>)>().await
    });
    let mut dialing = tokio::task::JoinSet::new();
    let mut held = HashMap::new();
    let mut finished = LeaderExchange::new();
    let mut waiting_rpc = VecDeque::new();
    let mut reconnect_fails = HashMap::new();
    for _ in 0..20 {
        Admin::reap_leader_exchange(
            &mut dialing,
            &mut rpcing,
            &mut held,
            &mut finished,
            &mut waiting_rpc,
            &mut reconnect_fails,
        );
        if finished.contains_key(&4) {
            break;
        }
        tokio::task::yield_now().await;
    }
    rpcing.abort_all();
    hold.abort();
    let kept = finished.get(&4).and_then(|(_, body)| body.as_ref().ok());
    assert_eq!(kept.map(bytes::Bytes::as_ref), Some(&b"ok"[..]));
    assert!(held.contains_key(&4));
    assert!(!finished.contains_key(&9));
}
