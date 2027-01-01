use super::*;
use crate::error::Error;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;

#[tokio::test(flavor = "current_thread")]
async fn connect_any_finishes_a_losing_connect() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let accepted = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicUsize::new(0));
    let mut addrs = Vec::new();
    let mut peers = Vec::new();
    for _ in 0..2 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        addrs.push(listener.local_addr().unwrap().to_string());
        let flag = Arc::clone(&closed);
        let saw = Arc::clone(&accepted);
        peers.push(tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let _accepted = saw.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 8];
            loop {
                match sock.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
            let _closed = flag.fetch_add(1, Ordering::SeqCst);
        }));
    }
    let conn = BrokerConn::connect_tls_any(&addrs, "race", Duration::from_secs(2), None)
        .await
        .unwrap();
    let saw_accepted = accepted.load(Ordering::SeqCst);
    let saw_closed = closed.load(Ordering::SeqCst);
    assert!(
        (1..=2).contains(&saw_accepted) && saw_accepted.saturating_sub(saw_closed) == 1,
        "the losing connect was still open: accepted={saw_accepted}, closed={saw_closed}"
    );
    drop(conn);
    for peer in peers {
        peer.abort();
    }
}

/// A TLS handshake timeout closes the accepted socket before the call returns.
#[tokio::test(flavor = "current_thread")]
async fn tls_handshake_timeout_closes_the_socket() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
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
    let tls = TlsConfig::default().server_name("localhost");
    let result =
        BrokerConn::connect_tls(&addr, "tls-stop", Duration::from_millis(200), Some(&tls)).await;
    assert!(
        matches!(result, Err(Error::Timeout)),
        "a silent peer should time out the handshake"
    );
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "tls handshake left the accepted socket blocked in a read"
    );
    peer.abort();
}
