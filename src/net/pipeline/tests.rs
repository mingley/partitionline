use super::*;
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;

#[tokio::test(flavor = "current_thread")]
async fn an_expired_pipeline_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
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
    let mut conn = BrokerConn::connect(&addr, "pipeline", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    conn.record_sasl_session_lifetime_at(1, Instant::now() - Duration::from_secs(60));
    let pipeline = BrokerPipeline::new(conn);
    let result = pipeline
        .request(
            crate::protocol::api_keys::API_VERSIONS,
            0,
            |_buf| Ok(()),
            Duration::from_secs(2),
        )
        .await;
    assert!(result.is_err(), "an expired session still sent the request");
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "an expired pipeline left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn dropping_a_pipeline_stops_a_blocked_write() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hold = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        std::future::pending::<()>().await;
        drop(sock);
    });
    let conn = BrokerConn::connect(&addr.to_string(), "pipeline-drop", Duration::from_secs(2))
        .await
        .unwrap();
    let pipeline = BrokerPipeline::with_max_in_flight(conn, 1);
    let watch = pipeline.test_task().abort_handle();
    let sender = pipeline.clone();
    let request = tokio::spawn(async move {
        let body = vec![0u8; 8 * 1024 * 1024];
        let _result = sender
            .request(
                18,
                0,
                move |buf| {
                    buf.extend_from_slice(&body);
                    Ok(())
                },
                Duration::from_secs(30),
            )
            .await;
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!watch.is_finished(), "the pipeline should still be writing");
    drop(pipeline);
    request.abort();
    let started = std::time::Instant::now();
    let mut turns = 0u32;
    while !watch.is_finished() && turns < 8 {
        turns = turns.saturating_add(1);
        tokio::task::yield_now().await;
    }
    assert!(
        started.elapsed() < Duration::from_millis(200),
        "drop waited for the blocked write: {:?}",
        started.elapsed()
    );
    assert!(
        watch.is_finished(),
        "dropping the pipeline left its connection loop running"
    );
    hold.abort();
}
