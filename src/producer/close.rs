//! Flushing and closing.

use super::cleanup::abort_and_wait;
use super::coordinator::requests::timeout_remaining;
use super::shared::nudged;
use super::worker::handle::Ctrl;
use super::Producer;
use crate::error::{Error, Result};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

impl Producer {
    /// Wait until every worker has sent what it held and got its answers.
    async fn flush_workers(&self, deadline: Instant) -> Result<()> {
        let mut flushed = Vec::new();
        for worker in self.inner.shared.workers() {
            let (tx, rx) = oneshot::channel();
            let asked = worker.ctrl.send(Ctrl::Flush(tx));
            tokio::time::timeout(timeout_remaining(deadline)?, asked)
                .await
                .map_err(|_| Error::Timeout)?
                .map_err(|_| Error::Closed)?;
            flushed.push(rx);
        }
        for rx in flushed {
            tokio::time::timeout(timeout_remaining(deadline)?, rx)
                .await
                .map_err(|_| Error::Timeout)?
                .map_err(|_| Error::Closed)??;
        }
        Ok(())
    }

    /// Attempt to drain queued work and report recorded worker errors.
    ///
    /// A retiring worker can leave a retry outside the flush barrier, and some
    /// delivery timeouts are not recorded for `flush`. Use [`Self::send`] for
    /// an individual delivery result. With `acks=0`, completion is a local
    /// write, not a broker acknowledgement. A successful [`Self::try_send`]
    /// only means queued.
    pub async fn flush(&self) -> Result<()> {
        self.flush_until(Instant::now() + self.inner.shared.cfg.request_timeout)
            .await
    }

    /// [`Self::flush`] with a caller-chosen deadline (Java `flush` + timeout).
    pub async fn flush_timeout(&self, timeout: Duration) -> Result<()> {
        self.flush_until(Instant::now() + timeout).await
    }

    async fn flush_until(&self, deadline: Instant) -> Result<()> {
        let shared = &self.inner.shared;
        let retrying = || shared.retries_out.load(Ordering::SeqCst) != 0;
        loop {
            let _rest = timeout_remaining(deadline)?;
            self.flush_workers(deadline).await?;
            if !retrying() {
                // A retry that just ended may have queued its record again.
                self.flush_workers(deadline).await?;
                if !retrying() {
                    return Ok(());
                }
            }
            let _rest = timeout_remaining(deadline)?;
            nudged(&shared.cache_nudge, deadline, Duration::from_millis(5)).await;
        }
    }

    /// Flush, then stop workers. Further sends on **any** clone return [`Error::Closed`].
    ///
    /// Returns the initial flush result after attempting worker shutdown.
    /// Errors already consumed by an earlier flush and errors arising only
    /// during shutdown are not returned. A successful close does not establish
    /// delivery of every record; see [`Self::flush`].
    ///
    /// Prefer an explicit `close` over dropping the last handle: drop alone does
    /// not wait for in-flight produce outcomes (see the guide cancellation table).
    pub async fn close(self) -> Result<()> {
        let timeout = self
            .inner
            .shared
            .cfg
            .delivery_timeout
            .max(self.inner.shared.cfg.request_timeout);
        self.close_timeout(timeout).await
    }

    /// Flush for up to `timeout`, then stop workers (Java `close(Duration)`).
    ///
    /// Returns the initial flush result after attempting worker shutdown.
    /// Errors already consumed by an earlier flush and errors arising only
    /// during shutdown are not returned. A successful close does not establish
    /// delivery of every record; see [`Self::flush`]. A synchronous interceptor
    /// callback can delay shutdown beyond the deadline.
    pub async fn close_timeout(self, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        let flush = self.flush_until(deadline).await;
        self.shutdown_workers(Some(deadline)).await;
        self.inner.shared.interceptors.close();
        // The metadata socket drops with this handle. Yield so the broker
        // observes that close before the result returns.
        drop(self);
        crate::net::settle_closed_socket().await;
        flush
    }

    /// Abort `send_all` metadata refreshes and wait until they leave the runtime.
    ///
    /// Abort only schedules cancellation. On a current-thread runtime a refresh
    /// blocked in a broker read stays alive until this caller yields. Broker
    /// waits stop at `deadline`. A few extra turns let a task already at an
    /// await notice the abort.
    pub(crate) async fn finish_metadata_refreshes(&self, deadline: Option<Instant>) {
        let shared = &self.inner.shared;
        let tasks = std::mem::take(&mut *shared.metadata_refreshes.lock());
        let live = &shared.live_metadata_refreshes;
        if tasks.is_empty() && live.load(Ordering::SeqCst) == 0 {
            return;
        }
        for task in &tasks {
            task.abort();
        }
        wait_until_gone(live, deadline).await;
        // The aborted refresh marks the socket closed when its task is polled.
        // The idle watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    pub(crate) async fn shutdown_workers(&self, deadline: Option<Instant>) {
        let shared = &self.inner.shared;
        // Refuse new enqueue before workers drain so clones observe Closed.
        shared.closed.store(true, Ordering::SeqCst);
        shared.buffer_nudge.notify_waiters();
        shared.cache_nudge.notify_waiters();
        // A send_all refresh keeps the metadata socket. Abort it before the
        // control tasks so shutdown does not return while that read is open.
        self.finish_metadata_refreshes(deadline).await;

        let mut closed = Vec::new();
        for worker in shared.workers() {
            let (tx, rx) = oneshot::channel();
            if before(deadline, worker.ctrl.send(Ctrl::Close(tx)))
                .await
                .is_some()
            {
                closed.push(rx);
            }
        }
        for rx in closed {
            drop(before(deadline, rx).await);
        }

        let control = [&shared.meta_task, &shared.connect_task, &shared.retry_task]
            .map(|task| task.lock().take());
        let control = control.iter().flatten().map(Arc::as_ref);
        abort_and_wait(control, deadline).await;
        // Connect can publish a worker until it has actually stopped. Snapshot
        // after that so a handle inserted during shutdown is aborted too.
        let published = shared.workers();
        shared.nodes.lock().clear();
        shared.fast.write().clear();
        let reconnects = std::mem::take(&mut *shared.reconnect_tasks.lock());
        let workers = published.iter().map(|worker| worker.task.handle.as_ref());
        abort_and_wait(reconnects.iter().map(Arc::as_ref).chain(workers), deadline).await;
        wait_until_gone(&shared.live_workers, deadline).await;
        shared.clear_sticky();
    }
}

/// Run one shutdown step. `None` if the deadline passed first.
async fn before<T>(deadline: Option<Instant>, step: impl Future<Output = T>) -> Option<T> {
    match deadline {
        Some(deadline) => {
            let rest = timeout_remaining(deadline).ok()?;
            tokio::time::timeout(rest, step).await.ok()
        }
        None => Some(step.await),
    }
}

/// Yield until `live` tasks have all ended.
///
/// After the deadline a few more turns let a task that is already at an await
/// notice that it was aborted.
async fn wait_until_gone(live: &AtomicUsize, deadline: Option<Instant>) {
    let mut extra = 0;
    while live.load(Ordering::SeqCst) > 0 && extra < 8 {
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            extra += 1;
        }
        tokio::task::yield_now().await;
    }
}
