use super::*;
use crate::error::Error;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::test(flavor = "current_thread")]
async fn expired_request_sends_no_request() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut conn = BrokerConn::connect(&addr.to_string(), "expired-frame", Duration::from_secs(1))
        .await
        .unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let result = conn
        .roundtrip_deadline(
            1,
            0,
            |buf| {
                buf.extend_from_slice(&[0; 1024]);
                Ok(())
            },
            Deadline::from_timeout(Duration::ZERO),
        )
        .await;
    assert!(matches!(result, Err(Error::Timeout)));
    let mut byte = [0u8; 1];
    assert!(
        tokio::time::timeout(Duration::from_millis(20), peer.read(&mut byte))
            .await
            .is_err(),
        "expired frame must not write any request bytes"
    );
    conn.close();
    conn.release_if_closed().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_request_that_cannot_be_encoded_keeps_the_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut conn = BrokerConn::connect(&addr.to_string(), "bad-encode", Duration::from_secs(1))
        .await
        .unwrap();
    let result = conn
        .roundtrip(
            1,
            0,
            |_| Err(Error::Unsupported("field".into())),
            Duration::from_secs(1),
        )
        .await;
    assert!(matches!(result, Err(Error::Unsupported(_))));
    assert!(!conn.is_closed());
}

#[tokio::test]
async fn repeated_requests_reuse_the_write_buffer() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        for _ in 0..2 {
            let mut prefix = [0u8; 4];
            let _ = socket.read_exact(&mut prefix).await.unwrap();
            let size = usize::try_from(i32::from_be_bytes(prefix)).unwrap();
            let mut body = vec![0u8; size];
            let _ = socket.read_exact(&mut body).await.unwrap();
            let correlation = i32::from_be_bytes(body[4..8].try_into().unwrap());
            let mut response = Vec::new();
            response.extend_from_slice(&4i32.to_be_bytes());
            response.extend_from_slice(&correlation.to_be_bytes());
            socket.write_all(&response).await.unwrap();
        }
    });
    let mut conn = BrokerConn::connect(&addr, "reuse", Duration::from_secs(2))
        .await
        .unwrap();
    let body = vec![0u8; 20_000];
    let first = body.clone();
    let _ = conn
        .roundtrip(
            crate::protocol::api_keys::API_VERSIONS,
            0,
            move |buf| {
                buf.extend_from_slice(&first);
                Ok(())
            },
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    let after_first = conn.write_buf.capacity();
    let second = body.clone();
    let _ = conn
        .roundtrip(
            crate::protocol::api_keys::API_VERSIONS,
            0,
            move |buf| {
                buf.extend_from_slice(&second);
                Ok(())
            },
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert!(after_first >= body.len());
    assert_eq!(conn.write_buf.capacity(), after_first);
    drop(server);
}

#[tokio::test(flavor = "current_thread")]
async fn response_and_write_deadlines_include_waiting_for_stream_lock() {
    for write in [true, false] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            socket
        });
        let mut conn =
            BrokerConn::connect(&addr.to_string(), "lock-deadline", Duration::from_secs(1))
                .await
                .unwrap();
        let link = Arc::clone(&conn.link);
        let held = link.stream.lock().await;
        let result = tokio::time::timeout(Duration::from_secs(1), async {
            if write {
                conn.write_all_timeout(&[1], Duration::from_millis(20))
                    .await
            } else {
                conn.read_response_deadline(
                    0,
                    0,
                    0,
                    Deadline::from_timeout(Duration::from_millis(20)),
                )
                .await
                .map(|_| ())
            }
        })
        .await
        .expect("waiting for the stream lock exceeded the deadline");
        assert!(matches!(result, Err(Error::Timeout)));
        assert!(conn.is_closed());
        drop(held);
        drop(peer.await.unwrap());
    }
}

#[tokio::test(flavor = "current_thread")]
async fn write_timeout_shuts_the_broker_down() {
    use std::io::Read;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel::<()>();
    let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut peer = socket.into_std().unwrap();
        peer.set_nonblocking(false).unwrap();
        let _thread = std::thread::spawn(move || {
            let _unused_result = ready_tx.send(());
            let _unused_result = gate_rx.recv();
            let mut buf = [0u8; 8 * 1024];
            loop {
                match peer.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
            let _unused_result = done_tx.send(());
        });
    });
    let mut conn = BrokerConn::connect(&addr, "write-timeout", Duration::from_secs(2))
        .await
        .unwrap();
    let started = std::time::Instant::now();
    loop {
        match ready_rx.try_recv() {
            Ok(()) => break,
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                if started.elapsed() >= Duration::from_secs(1) {
                    panic!("broker thread did not start");
                }
                tokio::task::yield_now().await;
            }
            Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                panic!("broker thread dropped the start signal");
            }
        }
    }
    let payload = vec![1u8; 8 * 1024 * 1024];
    let result = conn
        .write_all_timeout(&payload, Duration::from_millis(200))
        .await;
    assert!(
        matches!(result, Err(Error::Timeout)),
        "the write finished instead of timing out"
    );
    let _unused_result = gate_tx.send(());
    assert!(
        done_rx.recv_timeout(Duration::from_millis(300)).is_ok(),
        "a write timeout left the broker blocked in a read"
    );
    accepted.abort();
}
