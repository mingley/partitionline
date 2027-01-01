use super::super::idle::spawn_idle_watch;
use super::super::link::Link;
use super::super::test_io::ScriptIo;
use super::super::transport::Transport;
use super::*;
use crate::error::Error;
use bytes::BytesMut;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::test(flavor = "current_thread")]
async fn a_run_of_empty_frames_does_not_hold_the_caller() {
    let body = vec![0u8; 1024];
    let link = Link::new(Transport::Script(ScriptIo {
        body,
        pos: 0,
        chunk: usize::MAX,
        pause: Duration::ZERO,
    }));
    let mut queued = BytesMut::new();
    queued.resize(16 * 1024 * 1024, 0);
    let watch = spawn_idle_watch(&link);
    let started = std::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let elapsed = started.elapsed();
    watch.abort();
    assert!(
        elapsed < Duration::from_millis(80),
        "scanning empty frames held the caller for {elapsed:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_ready_frame_stops_for_a_deadline() {
    let body_len = 32 * 1024;
    let mut body = Vec::with_capacity(4 + body_len);
    body.extend_from_slice(&(i32::try_from(body_len).unwrap()).to_be_bytes());
    body.resize(4 + body_len, 1);
    let mut conn = BrokerConn::script_conn(body, 1024, Duration::from_millis(4));
    let started = std::time::Instant::now();
    let result = tokio::time::timeout(Duration::from_millis(40), conn.inbound_ready()).await;
    let elapsed = started.elapsed();
    assert!(
        result.is_err(),
        "a ready frame finished in {elapsed:?} without the deadline"
    );
    assert!(
        elapsed < Duration::from_millis(90),
        "a ready frame held the deadline for {elapsed:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_greedy_ready_frame_stops_for_a_deadline() {
    let body_len = 8 * IO_CHUNK;
    let mut body = Vec::with_capacity(4 + body_len);
    body.extend_from_slice(&i32::try_from(body_len).unwrap().to_be_bytes());
    body.resize(4 + body_len, 1);
    let mut conn = BrokerConn::script_conn(body, usize::MAX, Duration::from_millis(2));
    let started = std::time::Instant::now();
    let result = tokio::time::timeout(Duration::from_millis(40), conn.inbound_ready()).await;
    let elapsed = started.elapsed();
    assert!(
        result.is_err(),
        "a greedy ready frame finished in {elapsed:?} without the deadline"
    );
    assert!(
        elapsed < Duration::from_millis(80),
        "a greedy ready frame held the deadline for {elapsed:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_ready_response_stops_for_a_deadline() {
    let body_len = 8 * IO_CHUNK;
    let mut body = Vec::with_capacity(4 + body_len);
    body.extend_from_slice(&i32::try_from(body_len).unwrap().to_be_bytes());
    body.resize(4 + body_len, 1);
    let mut conn = BrokerConn::script_conn(body, usize::MAX, Duration::from_millis(2));
    let started = std::time::Instant::now();
    let result = conn
        .read_frame(Deadline::from_timeout(Duration::from_millis(40)))
        .await;
    let elapsed = started.elapsed();
    assert!(
        matches!(result, Err(Error::Timeout)),
        "a ready response finished in {elapsed:?} without the deadline"
    );
    assert!(
        elapsed < Duration::from_millis(80),
        "a ready response held the deadline for {elapsed:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_run_of_empty_frames_does_not_hold_inbound_ready() {
    let mut conn = BrokerConn::script_conn(Vec::new(), 1, Duration::ZERO);
    conn.read_buf.resize(16 * 1024 * 1024, 0);
    let started = std::time::Instant::now();
    tokio::select! {
        _ = conn.inbound_ready() => {}
        _ = tokio::time::sleep(Duration::from_millis(30)) => {}
    }
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(80),
        "scanning empty frames held the read for {elapsed:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn inbound_ready_shutdowns_when_the_peer_stops_writing() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        writer.shutdown().await.unwrap();
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
    });
    let mut conn = BrokerConn::connect(&addr, "eof-fin", Duration::from_secs(2))
        .await
        .unwrap();
    let result = conn.inbound_ready().await;
    assert!(result.is_err(), "peer write shutdown should surface");
    let saw = accepted.await.unwrap();
    assert!(
        matches!(saw, Ok(Ok(0))),
        "peer stayed in the read after its write shutdown: {saw:?}"
    );
}

#[tokio::test]
async fn inbound_ready_keeps_a_queued_ack_frame() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let body = vec![9u8; 4096];
    let mut frame = Vec::new();
    let payload_len = 4 + body.len();
    frame.extend_from_slice(&i32::try_from(payload_len).unwrap().to_be_bytes());
    frame.extend_from_slice(&7i32.to_be_bytes());
    frame.extend_from_slice(&body);
    let queued = frame.clone();
    let (wrote, wrote_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        socket.write_all(&queued).await.unwrap();
        let _unused_result = wrote.send(());
        tokio::time::sleep(Duration::from_secs(2)).await;
    });
    let mut conn = BrokerConn::connect(&addr, "ack", Duration::from_secs(2))
        .await
        .unwrap();
    wrote_rx.await.unwrap();
    conn.inbound_ready().await.unwrap();
    assert!(
        conn.read_buf.len() >= frame.len(),
        "queued ack was not taken into the frame buffer: {} of {}",
        conn.read_buf.len(),
        frame.len()
    );
    let got = conn
        .read_response(
            crate::protocol::api_keys::API_VERSIONS,
            0,
            7,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(&got[..], &body[..]);
    drop(server);
}

#[tokio::test(flavor = "current_thread")]
async fn read_timeout_shuts_the_broker_down() {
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
    let mut conn = BrokerConn::connect(&addr, "timeout", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let result = conn
        .roundtrip(
            crate::protocol::api_keys::API_VERSIONS,
            0,
            |_buf| Ok(()),
            Duration::from_millis(200),
        )
        .await;
    assert!(
        matches!(result, Err(Error::Timeout)),
        "the read finished instead of timing out"
    );
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "a read timeout left the broker blocked in a read"
    );
    peer.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn an_illegal_length_does_not_leave_the_peer_blocked() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        writer.write_all(&i32::MAX.to_be_bytes()).await.unwrap();
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
    });
    let mut conn = BrokerConn::connect(&addr, "bad-len", Duration::from_secs(2))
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
    assert!(queued.is_ok(), "the illegal length never became visible");
    let noticed = tokio::time::timeout(Duration::from_millis(200), conn.peer_left()).await;
    assert!(noticed.is_ok(), "an illegal length left the wait parked");
    let saw = accepted.await.unwrap();
    assert!(
        matches!(saw, Ok(Ok(0))),
        "an illegal length left the peer blocked in its read: {saw:?}"
    );
    drop(conn);
}

#[tokio::test(flavor = "current_thread")]
async fn inbound_ready_shuts_an_illegal_length_down() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (go_tx, go_rx) = tokio::sync::oneshot::channel::<()>();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        go_rx.await.unwrap();
        writer.write_all(&i32::MAX.to_be_bytes()).await.unwrap();
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
    });
    let mut conn = BrokerConn::connect(&addr, "ready-bad-len", Duration::from_secs(2))
        .await
        .unwrap();
    let result = {
        let reading = conn.inbound_ready();
        tokio::pin!(reading);
        tokio::time::sleep(Duration::from_millis(30)).await;
        go_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_millis(200), &mut reading).await
    };
    assert!(result.is_ok(), "the illegal length never reached the read");
    let saw = accepted.await.unwrap();
    assert!(
        matches!(saw, Ok(Ok(0))),
        "an illegal length read left the peer blocked: {saw:?}"
    );
    drop(conn);
}

#[tokio::test(flavor = "current_thread")]
async fn queued_byte_does_not_spin_through_a_later_close() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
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
    let mut conn = BrokerConn::connect(&addr.to_string(), "spin-close", Duration::from_secs(2))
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
    gate_tx.send(()).unwrap();
    let noticed = tokio::time::timeout(Duration::from_millis(300), async {
        tokio::select! {
            biased;
            _ = conn.peer_left(), if !conn.is_closed() => {},
            _ = tokio::time::sleep(Duration::from_millis(50)) => {},
        }
    })
    .await;
    assert!(
        noticed.is_ok(),
        "a queued byte spun the wait so the later close was never observed"
    );
    let saw = accepted.await.unwrap();
    assert!(
        matches!(saw, Ok(Ok(0))),
        "peer stayed in the read after it closed a socket that already had a queued byte: {saw:?}"
    );
    drop(conn);
}
