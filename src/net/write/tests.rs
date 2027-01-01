use super::super::test_io::stall_ready_test_io;
use super::super::{BrokerConn, Deadline};
use super::*;
use crate::error::Error;
use bytes::BytesMut;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpListener;

struct PendingIo;

impl AsyncRead for PendingIo {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Pending
    }
}

impl AsyncWrite for PendingIo {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Poll::Pending
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_run_of_empty_frames_does_not_hold_the_write() {
    let mut buffered = BytesMut::new();
    buffered.resize(16 * 1024 * 1024, 0);
    let mut socket = PendingIo;
    let started = std::time::Instant::now();
    tokio::select! {
        _ = write_all_pump(&mut socket, &mut buffered, &[1u8; 64]) => {}
        _ = tokio::time::sleep(Duration::from_millis(30)) => {}
    }
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(80),
        "scanning empty frames held the write for {elapsed:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_ready_write_stops_for_a_deadline() {
    let mut conn = BrokerConn::script_conn(Vec::new(), usize::MAX, Duration::from_millis(2));
    let payload = vec![1u8; 8 * IO_CHUNK];
    let started = std::time::Instant::now();
    let result = conn
        .write_all_deadline(&payload, Deadline::from_timeout(Duration::from_millis(40)))
        .await;
    let elapsed = started.elapsed();
    assert!(
        matches!(result, Err(Error::Timeout)),
        "a ready write finished in {elapsed:?} without the deadline"
    );
    assert!(
        elapsed < Duration::from_millis(80),
        "a ready write held the deadline for {elapsed:?}"
    );
}

struct Script {
    inbound: Vec<u8>,
    pos: usize,
    chunk: usize,
    reads: u32,
}

impl AsyncRead for Script {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        this.reads = this.reads.saturating_add(1);
        if this.pos >= this.inbound.len() {
            return Poll::Ready(Ok(()));
        }
        let end = this.pos.saturating_add(this.chunk).min(this.inbound.len());
        if let Some(slice) = this.inbound.get(this.pos..end) {
            buf.put_slice(slice);
            this.pos = end;
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Script {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let drained = self.reads > 0 && self.pos >= self.inbound.len();
        if !drained {
            return Poll::Pending;
        }
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

struct SlowAccept;

impl AsyncRead for SlowAccept {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Pending
    }
}

impl AsyncWrite for SlowAccept {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let start = std::time::Instant::now();
        while start.elapsed() < Duration::from_millis(3) {}
        Poll::Ready(Ok(1))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn write_deadline_stops_a_ready_partial_write() {
    let payload = vec![1u8; 40];
    let mut read_buf = BytesMut::new();
    let started = std::time::Instant::now();
    let result = Deadline::from_timeout(Duration::from_millis(30))
        .run_io(write_all_pump(&mut SlowAccept, &mut read_buf, &payload))
        .await;
    let elapsed = started.elapsed();
    let deadline = matches!(result, Err(Error::Timeout));
    assert!(
        deadline && elapsed < Duration::from_millis(80),
        "a ready partial write held the deadline: {elapsed:?} deadline {deadline}"
    );
}

/// Writes stay pending. Reads fill every spare byte of the next frame.
struct GreedyStall {
    body: Vec<u8>,
    pos: usize,
}

impl AsyncRead for GreedyStall {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.pos >= this.body.len() || buf.remaining() == 0 {
            return Poll::Pending;
        }
        let n = (this.body.len() - this.pos).min(buf.remaining());
        let end = this.pos + n;
        let Some(chunk) = this.body.get(this.pos..end) else {
            return Poll::Pending;
        };
        buf.put_slice(chunk);
        this.pos = end;
        let units = u32::try_from(n.div_ceil(IO_CHUNK / 8)).unwrap_or(u32::MAX);
        stall_ready_test_io(Duration::from_millis(2).saturating_mul(units));
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for GreedyStall {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Pending
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn write_deadline_stops_a_greedy_stalled_read() {
    let body_len = 8 * IO_CHUNK;
    let mut body = Vec::with_capacity(4 + body_len);
    body.extend_from_slice(&i32::try_from(body_len).unwrap().to_be_bytes());
    body.resize(4 + body_len, 2);
    let mut socket = GreedyStall { body, pos: 0 };
    let mut read_buf = BytesMut::new();
    let started = std::time::Instant::now();
    let result = Deadline::from_timeout(Duration::from_millis(40))
        .run_io(write_all_pump(&mut socket, &mut read_buf, b"request-bytes"))
        .await;
    let elapsed = started.elapsed();
    let deadline = matches!(result, Err(Error::Timeout));
    assert!(
        deadline && elapsed < Duration::from_millis(80),
        "a greedy stalled read held the write deadline: {elapsed:?} deadline {deadline}"
    );
}

struct IllegalAfterFrame {
    sent: bool,
}

impl AsyncRead for IllegalAfterFrame {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.sent {
            return Poll::Pending;
        }
        let dst = buf.initialize_unfilled();
        if dst.len() < 8 {
            return Poll::Pending;
        }
        dst[..4].fill(0);
        dst[4..8].copy_from_slice(&i32::MAX.to_be_bytes());
        buf.advance(8);
        this.sent = true;
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for IllegalAfterFrame {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Pending
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn an_illegal_length_after_a_frame_does_not_wait_out_the_write() {
    let payload = vec![1u8; 32];
    let mut read_buf = BytesMut::new();
    let started = std::time::Instant::now();
    let result = tokio::time::timeout(
        Duration::from_millis(200),
        Deadline::from_timeout(Duration::from_secs(5)).run_io(write_all_pump(
            &mut IllegalAfterFrame { sent: false },
            &mut read_buf,
            &payload,
        )),
    )
    .await;
    let elapsed = started.elapsed();
    assert!(
        matches!(result, Ok(Err(_))),
        "an illegal length after a frame waited out the write: {elapsed:?}"
    );
}

/// The illegal length is already buffered. The peer accepts no more
/// writes and sends nothing else.
struct StuckWrite;

impl AsyncRead for StuckWrite {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Pending
    }
}

impl AsyncWrite for StuckWrite {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Pending
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn an_illegal_length_already_buffered_does_not_wait_out_the_write() {
    let payload = vec![1u8; 32];
    let mut read_buf = BytesMut::new();
    read_buf.extend_from_slice(&0i32.to_be_bytes());
    read_buf.extend_from_slice(&i32::MAX.to_be_bytes());
    let started = std::time::Instant::now();
    let result = tokio::time::timeout(
        Duration::from_millis(200),
        Deadline::from_timeout(Duration::from_secs(5)).run_io(write_all_pump(
            &mut StuckWrite,
            &mut read_buf,
            &payload,
        )),
    )
    .await;
    let elapsed = started.elapsed();
    assert!(
        matches!(result, Ok(Err(_))),
        "an illegal length already buffered waited out the write: {elapsed:?}"
    );
}

#[tokio::test]
async fn stalled_write_keeps_a_large_response_without_copying_through_a_stack_buffer() {
    let body = vec![7u8; 20_000];
    let mut inbound = Vec::new();
    inbound.extend_from_slice(&i32::try_from(body.len()).unwrap().to_be_bytes());
    inbound.extend_from_slice(&body);
    let mut stream = Script {
        inbound: inbound.clone(),
        pos: 0,
        chunk: 100,
        reads: 0,
    };
    let mut read_buf = BytesMut::new();
    write_all_pump(&mut stream, &mut read_buf, b"request")
        .await
        .unwrap();
    assert_eq!(&read_buf[..], &inbound[..]);
    assert!(read_buf.capacity() >= inbound.len());
}

#[tokio::test]
async fn stalled_write_eof_before_any_byte_is_an_error() {
    let mut stream = Script {
        inbound: Vec::new(),
        pos: 0,
        chunk: 8,
        reads: 0,
    };
    let mut read_buf = BytesMut::new();
    let error = write_all_pump(&mut stream, &mut read_buf, b"request")
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    assert!(read_buf.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_write_stops_a_flood_of_empty_frames() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (read_tx, read_rx) = tokio::sync::oneshot::channel::<()>();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        let chunk = vec![0u8; 64 * 1024];
        let _flood = tokio::spawn(async move {
            loop {
                if writer.write_all(&chunk).await.is_err() {
                    break;
                }
            }
        });
        let _started = read_rx.await;
        let mut buf = [0u8; 8 * 1024];
        tokio::time::timeout(Duration::from_millis(300), async {
            loop {
                match reader.read(&mut buf).await {
                    Ok(0) | Err(_) => return Ok::<usize, std::io::Error>(0),
                    Ok(_) => continue,
                }
            }
        })
        .await
    });
    let mut conn = BrokerConn::connect(&addr, "stall-flood", Duration::from_secs(2))
        .await
        .unwrap();
    // Larger than the largest TCP window, so the write stays blocked
    // while the peer sends and does not read.
    let payload = vec![1u8; 8 * 1024 * 1024];
    let started = std::time::Instant::now();
    let result = conn
        .write_all_deadline(&payload, Deadline::from_timeout(Duration::from_millis(200)))
        .await;
    assert!(
        result.is_err(),
        "a flood of empty frames let the stalled write finish"
    );
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "a flood of empty frames kept the stalled write running: {:?}",
        started.elapsed()
    );
    read_tx.send(()).unwrap();
    let saw = accepted.await.unwrap();
    assert!(
        matches!(saw, Ok(Ok(0))),
        "a flood of empty frames left the peer blocked in its read: {saw:?}"
    );
}
