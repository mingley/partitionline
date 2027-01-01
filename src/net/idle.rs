//! Watching a connection that nobody is reading.

use super::link::Link;
use super::transport::ConnIo;
use super::MAX_FRAME;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, ReadBuf};

/// Bytes to take from a flood before other tasks get a turn.
const YIELD_AFTER: usize = 8 * 1024;

enum IdleRead {
    /// The owner holds the stream.
    Busy,
    Eof,
    /// The peer sent a bad length, or more than one max frame.
    Rejected,
    Data(usize),
}

/// Read once if the owner is not using the socket.
///
/// `on_data` runs with the stream still locked, so the bytes it stores stay in
/// order with the owner's reads.
fn poll_idle_read(
    link: &Link,
    buf: &mut [u8],
    cx: &mut Context<'_>,
    on_data: impl FnOnce(&ConnIo, &[u8]) -> IdleRead,
) -> Poll<IdleRead> {
    let Ok(mut io) = link.stream.try_lock() else {
        return Poll::Ready(IdleRead::Busy);
    };
    let mut read = ReadBuf::new(buf);
    match Pin::new(&mut *io).poll_read(cx, &mut read) {
        Poll::Pending => Poll::Pending,
        Poll::Ready(Ok(())) if !read.filled().is_empty() => {
            Poll::Ready(on_data(&io, read.filled()))
        }
        Poll::Ready(_) => Poll::Ready(IdleRead::Eof),
    }
}

/// Keep the bytes for the owner's next framed read.
fn store_prefetch(link: &Link, io: &ConnIo, bytes: &[u8]) -> IdleRead {
    let mut queued = link.prefetch.lock();
    queued.extend_from_slice(bytes);
    if io.frames.rejected || usize::try_from(MAX_FRAME).is_ok_and(|max| queued.len() > max) {
        IdleRead::Rejected
    } else {
        IdleRead::Data(bytes.len())
    }
}

/// Discard bytes still arriving after this side has stopped writing.
///
/// Shutdown only closes the write half. A peer blocked in its own write stays
/// there until those bytes are read or the socket is dropped.
async fn discard_peer_write(link: &Link) {
    let mut buf = [0u8; YIELD_AFTER];
    while !link.is_retiring() {
        let seen = tokio::select! {
            biased;
            () = link.arm.notified() => continue,
            seen = poll_fn(|cx| {
                poll_idle_read(link, &mut buf, cx, |_, bytes| IdleRead::Data(bytes.len()))
            }) => seen,
        };
        match seen {
            IdleRead::Busy => link.wait_for_owner().await,
            IdleRead::Data(_) => tokio::task::yield_now().await,
            IdleRead::Eof | IdleRead::Rejected => return,
        }
    }
    drop_socket(link).await;
}

async fn drop_socket(link: &Link) {
    link.stream.lock().await.transport = super::transport::Transport::Closed;
}

/// Drops the socket if that was asked for but the watch ended first.
pub(super) struct DropSocketOnExit(pub(super) Arc<Link>);

impl Drop for DropSocketOnExit {
    fn drop(&mut self) {
        if self.0.is_retiring() {
            let _dropped = self.0.try_drop_socket();
        }
    }
}

/// Run `watch`. Its stream guard is released before the socket is dropped.
pub(super) async fn guard_idle_watch(link: Arc<Link>, watch: impl Future<Output = ()>) {
    let _exit = DropSocketOnExit(link);
    watch.await;
}

/// Notice a broker that stops writing while the owner is not reading.
///
/// The owner leases the stream for each whole read or write, so this only runs
/// while the connection is idle. The socket wakes it, so a close is seen at once.
pub(super) fn spawn_idle_watch(link: &Arc<Link>) -> tokio::task::AbortHandle {
    let watched = Arc::clone(link);
    tokio::spawn(guard_idle_watch(Arc::clone(link), async move {
        watch(&watched).await;
    }))
    .abort_handle()
}

async fn watch(link: &Link) {
    let mut buf = [0u8; 1024];
    let mut since_yield = 0;
    loop {
        if link.is_closed() {
            if finish_close(link).await {
                return;
            }
            // The owner still holds the socket. Leaving now would skip the
            // discard, and the peer would stay blocked in its write.
            link.wait_for_owner().await;
            continue;
        }
        let seen = tokio::select! {
            biased;
            // The owner used the socket, so this watch must register again.
            () = link.arm.notified() => continue,
            seen = poll_fn(|cx| {
                poll_idle_read(link, &mut buf, cx, |io, bytes| store_prefetch(link, io, bytes))
            }) => seen,
        };
        match seen {
            IdleRead::Busy => link.wait_for_owner().await,
            IdleRead::Rejected => link.close(),
            IdleRead::Data(n) => {
                // Let other tasks run during a flood.
                since_yield += n;
                if since_yield >= YIELD_AFTER {
                    since_yield = 0;
                    tokio::task::yield_now().await;
                }
            }
            IdleRead::Eof => {
                link.closed.store(true, std::sync::atomic::Ordering::SeqCst);
                if let Ok(mut io) = link.stream.try_lock() {
                    drop(poll_fn(|cx| io.poll_terminal_shutdown(cx)).await);
                }
                // Wake a waiting owner only after the shutdown, because it
                // drops the connection as soon as it runs.
                link.arm.notify_one();
                return;
            }
        }
    }
}

/// Shut a closed connection down. Returns false while the owner holds the stream.
async fn finish_close(link: &Link) -> bool {
    if link.is_retiring() {
        drop_socket(link).await;
        link.arm.notify_one();
        return true;
    }
    let Ok(mut io) = link.stream.try_lock() else {
        return false;
    };
    drop(poll_fn(|cx| io.poll_terminal_shutdown(cx)).await);
    let dropped = io.drop_after_shutdown();
    drop(io);
    link.arm.notify_one();
    if !dropped {
        // The peer can still be writing. Let that write finish, so the peer
        // gets to see the shutdown.
        discard_peer_write(link).await;
        link.arm.notify_one();
    }
    true
}

#[cfg(test)]
mod tests;
