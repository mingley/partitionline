//! Sockets for tests: scripted reads and a stuck TLS shutdown.

use super::frame::IO_CHUNK;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

// These test doubles model a ready IO call that takes wall time inside one
// poll. An async timer would yield and stop testing the caller's poll budget.
pub(super) fn stall_ready_test_io(duration: Duration) {
    let start = Instant::now();
    while start.elapsed() < duration {
        std::hint::spin_loop();
    }
}

/// One ready chunk, then a pause, so a read loop that never yields can be timed.
pub(super) struct ScriptIo {
    pub(super) body: Vec<u8>,
    pub(super) pos: usize,
    pub(super) chunk: usize,
    pub(super) pause: Duration,
}

impl AsyncRead for ScriptIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.pos >= self.body.len() || buf.remaining() == 0 {
            return Poll::Pending;
        }
        let n = self
            .chunk
            .min(self.body.len() - self.pos)
            .min(buf.remaining());
        let end = self.pos + n;
        let Some(chunk) = self.body.get(self.pos..end) else {
            return Poll::Pending;
        };
        buf.put_slice(chunk);
        self.pos = end;
        // A large ready read spends time in proportion to the bytes copied.
        // One pause covers an eighth of a chunk, so a single poll that fills a
        // whole frame outruns a short deadline.
        let units = u32::try_from(n.div_ceil(IO_CHUNK / 8)).unwrap_or(u32::MAX);
        stall_ready_test_io(self.pause.saturating_mul(units));
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for ScriptIo {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if !buf.is_empty() {
            let units = u32::try_from(buf.len().div_ceil(IO_CHUNK / 8)).unwrap_or(u32::MAX);
            stall_ready_test_io(self.pause.saturating_mul(units));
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

pub(super) struct PendingTlsIo {
    pub(super) shutdown_polled: Arc<AtomicBool>,
    pub(super) dropped: Arc<AtomicBool>,
}

impl Drop for PendingTlsIo {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

impl AsyncRead for PendingTlsIo {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for PendingTlsIo {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.shutdown_polled.store(true, Ordering::SeqCst);
        Poll::Pending
    }
}
