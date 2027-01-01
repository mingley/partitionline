use super::rediscover_coord;
use crate::protocol::api::{encode_api_versions_response, ApiVersion, ApiVersionsResponse};
use crate::protocol::api_keys::{API_VERSIONS, FIND_COORDINATOR};
use crate::protocol::group::encode_find_coordinator_response;
use crate::{ConsumerConfig, Error};
use bytes::BytesMut;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn frame(socket: &mut TcpStream, api: i16, version: i16) -> Vec<u8> {
    let size = socket.read_i32().await.unwrap();
    assert!((8..=4096).contains(&size));
    let mut request = vec![0; usize::try_from(size).unwrap()];
    let _read = socket.read_exact(&mut request).await.unwrap();
    assert_eq!(i16::from_be_bytes(request[0..2].try_into().unwrap()), api);
    assert_eq!(
        i16::from_be_bytes(request[2..4].try_into().unwrap()),
        version
    );
    request
}

async fn respond(socket: &mut TcpStream, request: &[u8], body: &[u8]) {
    socket
        .write_i32(i32::try_from(4 + body.len()).unwrap())
        .await
        .unwrap();
    socket.write_all(&request[4..8]).await.unwrap();
    socket.write_all(body).await.unwrap();
}

async fn answer_versions(socket: &mut TcpStream) {
    let request = frame(socket, API_VERSIONS, 4).await;
    let response = ApiVersionsResponse {
        api_keys: vec![ApiVersion {
            api_key: FIND_COORDINATOR,
            min_version: 1,
            max_version: 1,
        }],
        ..ApiVersionsResponse::default()
    };
    let mut body = BytesMut::new();
    encode_api_versions_response(&mut body, 4, &response).unwrap();
    respond(socket, &request, &body).await;
}

fn find_response(addr: SocketAddr, error: i16) -> BytesMut {
    let mut body = BytesMut::new();
    encode_find_coordinator_response(&mut body, 1, 1, "127.0.0.1", i32::from(addr.port()), "g")
        .unwrap();
    // The v1 classic FindCoordinator body starts with throttle i32 and error i16.
    body[4..6].copy_from_slice(&error.to_be_bytes());
    body
}

async fn wait_for_close(mut socket: TcpStream, closed: Arc<AtomicBool>) {
    let mut bytes = [0u8; 256];
    while matches!(socket.read(&mut bytes).await, Ok(n) if n > 0) {}
    closed.store(true, Ordering::SeqCst);
}

#[tokio::test(flavor = "current_thread")]
async fn fatal_lookup_retires_an_already_negotiated_speculative_connection() {
    let bootstrap = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bootstrap_addr = bootstrap.local_addr().unwrap();
    let speculative = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let speculative_addr = speculative.local_addr().unwrap();
    let closed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&closed);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let speculative_peer = tokio::spawn(async move {
        let (mut socket, _) = speculative.accept().await.unwrap();
        answer_versions(&mut socket).await;
        let _sent = ready_tx.send(());
        wait_for_close(socket, flag).await;
    });
    let lookup_peer = tokio::spawn(async move {
        let (mut socket, _) = bootstrap.accept().await.unwrap();
        answer_versions(&mut socket).await;
        let request = frame(&mut socket, FIND_COORDINATOR, 1).await;
        ready_rx.await.unwrap();
        // Allow the client to finish polling the successful speculative dial
        // before the lookup returns its fatal broker error.
        tokio::time::sleep(Duration::from_millis(40)).await;
        let body = find_response(bootstrap_addr, 30);
        respond(&mut socket, &request, &body).await;
    });
    let mut cfg = ConsumerConfig::bootstrap([bootstrap_addr.to_string()]);
    cfg.request_timeout = Duration::from_secs(1);
    let result = rediscover_coord(&cfg, "g", &speculative_addr.to_string()).await;
    assert!(matches!(result, Err(Error::Broker { code: 30, .. })));
    assert!(
        closed.load(Ordering::SeqCst),
        "completed speculative socket remained open when the error returned"
    );
    tokio::time::timeout(Duration::from_secs(1), speculative_peer)
        .await
        .unwrap()
        .unwrap();
    lookup_peer.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn successful_lookup_cancels_a_stalled_speculative_handshake() {
    let bootstrap = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bootstrap_addr = bootstrap.local_addr().unwrap();
    let speculative = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let speculative_addr = speculative.local_addr().unwrap();
    let closed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&closed);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let speculative_peer = tokio::spawn(async move {
        let (mut socket, _) = speculative.accept().await.unwrap();
        let _request = frame(&mut socket, API_VERSIONS, 4).await;
        let _sent = ready_tx.send(());
        // Do not answer ApiVersions; cancellation must release this socket.
        wait_for_close(socket, flag).await;
    });
    let lookup_peer = tokio::spawn(async move {
        let (mut socket, _) = bootstrap.accept().await.unwrap();
        answer_versions(&mut socket).await;
        let request = frame(&mut socket, FIND_COORDINATOR, 1).await;
        ready_rx.await.unwrap();
        let body = find_response(bootstrap_addr, 0);
        respond(&mut socket, &request, &body).await;
        wait_for_close(socket, Arc::new(AtomicBool::new(false))).await;
    });
    let mut cfg = ConsumerConfig::bootstrap([bootstrap_addr.to_string()]);
    cfg.request_timeout = Duration::from_secs(1);
    let conn = rediscover_coord(&cfg, "g", &speculative_addr.to_string())
        .await
        .unwrap();
    assert_eq!(conn.addr(), bootstrap_addr.to_string());
    assert!(
        closed.load(Ordering::SeqCst),
        "stalled speculative socket remained open when lookup returned"
    );
    tokio::time::timeout(Duration::from_secs(1), speculative_peer)
        .await
        .unwrap()
        .unwrap();
    drop(conn);
    tokio::time::timeout(Duration::from_secs(1), lookup_peer)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn lookup_return_after_deadline_cannot_be_reused() {
    let bootstrap = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bootstrap_addr = bootstrap.local_addr().unwrap();
    let speculative = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let speculative_addr = speculative.local_addr().unwrap();
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let speculative_peer = tokio::spawn(async move {
        let (mut socket, _) = speculative.accept().await.unwrap();
        answer_versions(&mut socket).await;
        let _sent = ready_tx.send(());
        wait_for_close(socket, Arc::new(AtomicBool::new(false))).await;
    });
    let lookup_peer = tokio::spawn(async move {
        let (mut socket, _) = bootstrap.accept().await.unwrap();
        answer_versions(&mut socket).await;
        let request = frame(&mut socket, FIND_COORDINATOR, 1).await;
        ready_rx.await.unwrap();
        // Hold the lookup until after the entire operation budget.
        tokio::time::sleep(Duration::from_millis(160)).await;
        let body = find_response(bootstrap_addr, 0);
        let _written = socket
            .write_i32(i32::try_from(4 + body.len()).unwrap())
            .await;
        let _written = socket.write_all(&request[4..8]).await;
        let _written = socket.write_all(&body).await;
    });
    let mut cfg = ConsumerConfig::bootstrap([bootstrap_addr.to_string()]);
    cfg.request_timeout = Duration::from_millis(100);
    let started = Instant::now();
    let result = rediscover_coord(&cfg, "g", &speculative_addr.to_string()).await;
    assert!(matches!(result, Err(Error::Timeout)));
    assert!(started.elapsed() < Duration::from_millis(250));
    tokio::time::timeout(Duration::from_secs(1), speculative_peer)
        .await
        .unwrap()
        .unwrap();
    lookup_peer.abort();
}
