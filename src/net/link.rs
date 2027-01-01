//! The state a connection shares with its idle watch.

use super::deadline::Deadline;
use super::transport::{ConnIo, Transport};
use crate::error::{Error, Result};
use bytes::BytesMut;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, MutexGuard, Notify};
use tokio::time::timeout_at;

pub(super) struct Link {
    pub(super) stream: Mutex<ConnIo>,
    /// Bytes the idle watch read, kept so the owner can finish the frame.
    /// Both sides hold the stream lock while they move these bytes.
    pub(super) prefetch: parking_lot::Mutex<BytesMut>,
    /// Separate from the link so a pipeline handle does not keep the socket open.
    pub(super) closed: Arc<AtomicBool>,
    /// The owner wants the socket dropped, not only shut down.
    pub(super) retire: AtomicBool,
    /// Wakes the idle watch, which is otherwise parked on the socket.
    pub(super) arm: Notify,
}

impl Link {
    pub(super) fn new(transport: Transport) -> Arc<Self> {
        Arc::new(Self {
            stream: Mutex::new(ConnIo::new(transport)),
            prefetch: parking_lot::Mutex::new(BytesMut::new()),
            closed: Arc::new(AtomicBool::new(false)),
            retire: AtomicBool::new(false),
            arm: Notify::new(),
        })
    }

    pub(super) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Mark the connection closed, and wake the idle watch to shut it down.
    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.arm.notify_one();
    }

    pub(super) fn is_retiring(&self) -> bool {
        self.retire.load(Ordering::SeqCst)
    }

    /// Drop the socket now if nobody holds the stream.
    pub(super) fn try_drop_socket(&self) -> bool {
        let Ok(mut io) = self.stream.try_lock() else {
            return false;
        };
        io.transport = Transport::Closed;
        true
    }

    /// Take the stream from the idle watch until the lease is dropped.
    pub(super) async fn lease(&self) -> Lease<'_> {
        let rearm = Rearm(&self.arm);
        Lease {
            io: self.stream.lock().await,
            _rearm: rearm,
        }
    }

    pub(super) async fn lease_by(&self, deadline: Deadline) -> Result<Lease<'_>> {
        timeout_at(deadline.target(), self.lease())
            .await
            .map_err(|_| Error::Timeout)
    }

    /// Wait for the owner to signal the watch, or for the next retry.
    pub(super) async fn wait_for_owner(&self) {
        tokio::select! {
            biased;
            () = self.arm.notified() => {}
            () = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
    }
}

/// Exclusive use of the socket. Dropping it, also by cancellation, releases
/// the stream first and then lets the idle watch register with it again.
pub(super) struct Lease<'a> {
    pub(super) io: MutexGuard<'a, ConnIo>,
    _rearm: Rearm<'a>,
}

struct Rearm<'a>(&'a Notify);

impl Drop for Rearm<'_> {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

/// Closes the connection unless the operation completes, so a cancelled read
/// or write cannot leave half a frame for the next user.
pub(super) struct CloseOnDrop {
    link: Arc<Link>,
    completed: bool,
}

impl CloseOnDrop {
    pub(super) fn new(link: &Arc<Link>) -> Self {
        Self {
            link: Arc::clone(link),
            completed: false,
        }
    }

    pub(super) fn complete(mut self) {
        self.completed = true;
    }
}

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        if !self.completed {
            self.link.close();
        }
    }
}
