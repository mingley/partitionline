//! Flushing and closing.

use super::cleanup::abort_and_wait;
use super::worker::handle::{Ctrl, WorkerHandle};
use super::Producer;
use crate::error::{Error, Result};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

impl Producer {
    async fn flush_workers(&self, deadline: Instant) -> Result<()> {
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        let workers: Vec<WorkerHandle> = self
            .inner
            .shared
            .nodes
            .lock()
            .values()
            .flatten()
            .flatten()
            .cloned()
            .collect();
        if workers.is_empty() {
            return Ok(());
        }
        let mut rxs = Vec::with_capacity(workers.len());
        for w in &workers {
            let rest = deadline.saturating_duration_since(Instant::now());
            if rest.is_zero() {
                return Err(Error::Timeout);
            }
            let (tx, rx) = oneshot::channel();
            match tokio::time::timeout(rest, w.ctrl.send(Ctrl::Flush(tx))).await {
                Ok(Ok(())) => rxs.push(rx),
                Ok(Err(_)) => return Err(Error::Closed),
                Err(_) => return Err(Error::Timeout),
            }
        }
        for rx in rxs {
            let rest = deadline.saturating_duration_since(Instant::now());
            if rest.is_zero() {
                return Err(Error::Timeout);
            }
            match tokio::time::timeout(rest, rx).await {
                Ok(Ok(result)) => result?,
                Ok(Err(_)) => return Err(Error::Closed),
                Err(_) => return Err(Error::Timeout),
            }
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
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            self.flush_workers(deadline).await?;
            if self.inner.shared.retries_out.load(Ordering::SeqCst) == 0 {
                self.flush_workers(deadline).await?;
                if self.inner.shared.retries_out.load(Ordering::SeqCst) == 0 {
                    return Ok(());
                }
            }
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let notified = self.inner.shared.cache_nudge.notified();
            tokio::pin!(notified);
            let rest = deadline.saturating_duration_since(Instant::now());
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(rest.min(Duration::from_millis(5))) => {}
            }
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
        let tasks = std::mem::take(&mut *self.inner.shared.metadata_refreshes.lock());
        let live = &self.inner.shared.live_metadata_refreshes;
        if tasks.is_empty() && live.load(Ordering::SeqCst) == 0 {
            return;
        }
        for task in &tasks {
            task.abort();
        }
        let mut extra = 0u32;
        while live.load(Ordering::SeqCst) > 0 {
            let open = deadline.is_none_or(|deadline| Instant::now() < deadline);
            if !open {
                if extra >= 8 {
                    break;
                }
                extra = extra.saturating_add(1);
            }
            tokio::task::yield_now().await;
        }
        // The aborted refresh marks the socket closed when its task is polled.
        // The idle watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    pub(crate) async fn shutdown_workers(&self, deadline: Option<Instant>) {
        // Refuse new enqueue before workers drain so clones observe Closed.
        self.inner.shared.closed.store(true, Ordering::SeqCst);
        self.inner.shared.buffer_nudge.notify_waiters();
        self.inner.shared.cache_nudge.notify_waiters();
        // A send_all refresh keeps the metadata socket. Abort it before the
        // control tasks so shutdown does not return while that read is open.
        self.finish_metadata_refreshes(deadline).await;

        let workers: Vec<WorkerHandle> = self
            .inner
            .shared
            .nodes
            .lock()
            .values()
            .flatten()
            .flatten()
            .cloned()
            .collect();
        let mut rxs = Vec::with_capacity(workers.len());
        for w in &workers {
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                break;
            }
            let (tx, rx) = oneshot::channel();
            let send = w.ctrl.send(Ctrl::Close(tx));
            let sent = if let Some(deadline) = deadline {
                let rest = deadline.saturating_duration_since(Instant::now());
                if rest.is_zero() {
                    break;
                }
                tokio::time::timeout(rest, send).await.ok()
            } else {
                Some(send.await)
            };
            if sent.is_some() {
                rxs.push(rx);
            }
        }

        for rx in rxs {
            if let Some(deadline) = deadline {
                let rest = deadline.saturating_duration_since(Instant::now());
                if rest.is_zero() {
                    break;
                }
                drop(tokio::time::timeout(rest, rx).await);
            } else {
                drop(rx.await);
            }
        }

        let control_tasks = {
            let mut tasks = Vec::new();
            if let Some(task) = self.inner.shared.meta_task.lock().take() {
                tasks.push(task);
            }
            if let Some(task) = self.inner.shared.connect_task.lock().take() {
                tasks.push(task);
            }
            if let Some(task) = self.inner.shared.retry_task.lock().take() {
                tasks.push(task);
            }
            tasks
        };
        abort_and_wait(control_tasks.iter().map(Arc::as_ref), deadline).await;
        // Connect can publish a worker until it has actually stopped. Snapshot
        // after that so a handle inserted during shutdown is aborted too.
        let published: Vec<WorkerHandle> = self
            .inner
            .shared
            .nodes
            .lock()
            .values()
            .flatten()
            .flatten()
            .cloned()
            .collect();
        self.inner.shared.nodes.lock().clear();
        self.inner.shared.fast.write().clear();
        let reconnect_tasks = std::mem::take(&mut *self.inner.shared.reconnect_tasks.lock());
        abort_and_wait(
            reconnect_tasks
                .iter()
                .map(Arc::as_ref)
                .chain(published.iter().map(|w| w.task.handle.as_ref())),
            deadline,
        )
        .await;
        let mut extra = 0u32;
        while self.inner.shared.live_workers.load(Ordering::SeqCst) > 0 {
            let open = deadline.is_none_or(|deadline| Instant::now() < deadline);
            if !open {
                if extra >= 8 {
                    break;
                }
                extra = extra.saturating_add(1);
            }
            tokio::task::yield_now().await;
        }
        self.inner.shared.clear_sticky();
    }
}
