//! The socket, plain or TLS.

use super::frame::FrameProgress;
#[cfg(test)]
use super::test_io::{PendingTlsIo, ScriptIo};
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;

pub(super) enum Transport {
    /// Socket already dropped after a terminal TLS shutdown.
    Closed,
    Tcp(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
    /// Test double that returns a fixed body in small ready chunks.
    #[cfg(test)]
    Script(ScriptIo),
    /// Test double for TLS EOF with a shutdown that remains pending.
    #[cfg(test)]
    PendingTls(PendingTlsIo),
}

pub(super) struct ConnIo {
    pub(super) transport: Transport,
    pub(super) frames: FrameProgress,
}

impl ConnIo {
    pub(super) fn new(transport: Transport) -> Self {
        Self {
            transport,
            frames: FrameProgress::default(),
        }
    }
}

/// Call the same poll method on whichever socket is open.
macro_rules! on_socket {
    ($transport:expr, closed => $closed:expr, $socket:ident => $call:expr) => {
        match $transport {
            Transport::Closed => Poll::Ready($closed),
            Transport::Tcp($socket) => $call,
            Transport::Tls($socket) => $call,
            #[cfg(test)]
            Transport::Script($socket) => $call,
            #[cfg(test)]
            Transport::PendingTls($socket) => $call,
        }
    };
}

impl AsyncRead for ConnIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let result =
            on_socket!(&mut self.transport, closed => Ok(()), s => Pin::new(s).poll_read(cx, buf));
        if let (Poll::Ready(Ok(())), Some(bytes)) = (&result, buf.filled().get(before..)) {
            self.frames.observe(bytes);
        }
        result
    }
}

impl AsyncWrite for ConnIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let closed = || io::Error::new(io::ErrorKind::BrokenPipe, "connection closed");
        on_socket!(&mut self.transport, closed => Err(closed()), s => Pin::new(s).poll_write(cx, buf))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        on_socket!(&mut self.transport, closed => Ok(()), s => Pin::new(s).poll_flush(cx))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        on_socket!(&mut self.transport, closed => Ok(()), s => Pin::new(s).poll_shutdown(cx))
    }
}

impl ConnIo {
    /// Attempt graceful shutdown once. A blocked TLS flush must not keep a
    /// dead connection or its stream lock alive past a request deadline.
    pub(super) fn poll_terminal_shutdown(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let polled = Pin::new(&mut *self).poll_shutdown(cx);
        if polled.is_pending() && !matches!(self.transport, Transport::Tcp(_)) {
            self.transport = Transport::Closed;
            return Poll::Ready(Ok(()));
        }
        polled
    }

    /// Drop a TLS socket that was shut down, and report whether none is left.
    /// A TCP socket stays, because the peer may still be writing to it.
    pub(super) fn drop_after_shutdown(&mut self) -> bool {
        if matches!(self.transport, Transport::Tls(_)) {
            self.transport = Transport::Closed;
        }
        matches!(self.transport, Transport::Closed)
    }
}
