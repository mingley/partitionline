//! Closing connections.

use super::deadline::{settle_closed_socket, Deadline};
use super::frame::has_bad_length;
use super::idle::DropSocketOnExit;
use super::transport::Transport;
use super::BrokerConn;
use crate::error::{Error, Result};
use std::future::poll_fn;
use std::sync::atomic::Ordering;
use std::sync::Arc;

impl BrokerConn {
    /// Whether this connection is closed, failed, or desynchronized.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.link.is_closed()
    }

    pub(super) fn check_open(&self) -> Result<()> {
        if self.is_closed() {
            Err(Error::Closed)
        } else {
            Ok(())
        }
    }

    /// Whether a response byte is already buffered for the next read.
    ///
    /// [`Self::inbound_ready`] returns immediately in that case. A heartbeat
    /// that still wants the later close has to wait on [`Self::wait_until_closed`].
    pub(crate) fn has_queued_response(&self) -> bool {
        !self.read_buf.is_empty() || !self.link.prefetch.lock().is_empty()
    }

    #[cfg(test)]
    pub(crate) fn test_hold_stream(
        &self,
        acquired: tokio::sync::oneshot::Sender<()>,
        release: tokio::sync::oneshot::Receiver<()>,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let link = Arc::clone(&self.link);
        async move {
            let _guard = link.stream.lock().await;
            let _notified = acquired.send(());
            let _released = release.await;
        }
    }

    /// Mark this connection as permanently closed/failed.
    pub fn close(&mut self) {
        self.link.close();
        self.in_flight = 0;
    }

    /// Close this connection and wait until the broker can see it.
    pub(super) async fn close_and_release(&mut self) {
        self.close();
        self.release_if_closed().await;
    }

    /// Wait until the idle watch has marked this connection closed.
    pub(crate) async fn wait_until_closed(&self) {
        while !self.is_closed() {
            self.link.arm.notified().await;
        }
    }

    /// Wait until the peer closes, then shut this socket down.
    ///
    /// A buffered response does not finish the wait, because the peer can
    /// still close after sending it.
    pub(crate) async fn peer_left(&mut self) -> Result<()> {
        if !self.has_queued_response() {
            let ready = self.inbound_ready().await;
            if ready.is_err() || self.is_closed() {
                self.close_and_release().await;
                return Err(ready.err().unwrap_or(Error::Closed));
            }
        }
        // Prefetched bytes can start in the middle of a response the owner
        // already began, so the socket's own frame count is checked as well.
        let bad_length =
            self.link.stream.lock().await.frames.rejected || has_bad_length(&self.read_buf).await;
        if bad_length {
            self.close_and_release().await;
            return Err(Error::protocol("invalid frame size"));
        }
        self.wait_until_closed().await;
        self.close_and_release().await;
        Err(Error::Closed)
    }

    /// Drop the socket. If another task holds the stream, this returns false
    /// and the idle watch drops it once that task lets go.
    pub(crate) fn try_retire_physical(&mut self) -> bool {
        self.link.retire.store(true, Ordering::SeqCst);
        self.close();
        let dropped = self.link.try_drop_socket();
        if dropped {
            self.idle_watch.abort();
        }
        dropped
    }

    #[cfg(test)]
    pub(crate) fn physically_retired_for_test(&self) -> bool {
        self.link
            .stream
            .try_lock()
            .is_ok_and(|io| matches!(&io.transport, Transport::Closed))
    }

    /// Drop the socket before opening a replacement, within `deadline`.
    ///
    /// A cancelled or timed-out attempt leaves the connection closed, and the
    /// idle watch still drops the socket.
    pub(crate) async fn retire_physical_deadline(&mut self, deadline: Deadline) -> Result<()> {
        if !self.try_retire_physical() {
            deadline.check_expired()?;
            // The watch can hand its lock to this waiter and then exit. If
            // this is cancelled after that, nobody else drops the socket.
            let exit = DropSocketOnExit(Arc::clone(&self.link));
            exit.0.lease_by(deadline).await?.io.transport = Transport::Closed;
            self.idle_watch.abort();
        }
        deadline.check_expired()
    }

    /// Shut down a connection that is already marked closed.
    ///
    /// [`Self::close`] only sets the flag. This also lets the peer see the
    /// close before the caller continues.
    pub(crate) async fn release_if_closed(&mut self) {
        if self.is_closed() {
            self.shutdown_closed_transport().await;
            settle_closed_socket().await;
        }
    }

    /// Shut down a marked socket. A caller closing several connections can
    /// settle all of them together afterwards.
    pub(crate) async fn shutdown_closed_transport(&mut self) {
        debug_assert!(self.is_closed());
        let mut lease = self.link.lease().await;
        drop(poll_fn(|cx| lease.io.poll_terminal_shutdown(cx)).await);
        if lease.io.drop_after_shutdown() {
            self.idle_watch.abort();
        }
    }
}
