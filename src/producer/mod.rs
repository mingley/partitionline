mod bootstrap;
mod cleanup;
mod close;
mod complete;
mod config;
mod connection;
mod coordinator;
mod identity;
mod metadata;
mod payload;
mod pending;
mod record;
mod retry;
mod routes;
mod send;
mod sequences;
mod shared;
mod sticky;
mod test_hooks;
#[cfg(test)]
mod test_support;
mod transaction;
mod worker;

use crate::error::{Error, Result};
use coordinator::requests::timeout_remaining;
use metadata::reopen_meta_if_idle;
use shared::Shared;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use worker::handle::WorkerHandle;

pub use config::{PreSendFault, ProducerConfig};
pub use record::{ProduceRecord, RecordMetadata};

/// Produce client: queue records, batch, and wait for offsets.
#[derive(Clone)]
pub struct Producer {
    inner: Arc<Inner>,
}

struct Inner {
    shared: Arc<Shared>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::SeqCst);
        self.shared.buffer_nudge.notify_waiters();
        self.shared.cache_nudge.notify_waiters();

        let workers: Vec<WorkerHandle> = self
            .shared
            .nodes
            .lock()
            .values()
            .flatten()
            .flatten()
            .cloned()
            .collect();
        for w in &workers {
            w.task.abort();
        }
        for task in self.shared.reconnect_tasks.lock().drain(..) {
            task.abort();
        }
        self.shared.nodes.lock().clear();
        self.shared.fast.write().clear();

        if let Some(h) = self.shared.meta_task.lock().take() {
            h.abort();
        }
        if let Some(h) = self.shared.connect_task.lock().take() {
            h.abort();
        }
        if let Some(h) = self.shared.retry_task.lock().take() {
            h.abort();
        }
        for task in self.shared.metadata_refreshes.lock().drain(..) {
            task.abort();
        }

        self.shared.clear_sticky();
        self.shared.interceptors.close();
    }
}

impl Producer {
    /// Produce counters and ack latency since connect (min/mean/max and p50/p99).
    ///
    /// [`crate::ProducerMetrics::topics`] is one row per topic that queued, acked, or
    /// failed at least one record.
    #[must_use]
    pub fn metrics(&self) -> crate::ProducerMetrics {
        crate::ProducerMetrics {
            records_queued: self.inner.shared.m_queued.load(Ordering::Relaxed),
            records_acked: self.inner.shared.m_acked.load(Ordering::Relaxed),
            produce_errors: self.inner.shared.m_errors.load(Ordering::Relaxed),
            bytes_queued: self.inner.shared.m_bytes.load(Ordering::Relaxed),
            bytes_buffered: self.inner.shared.buffered_bytes.load(Ordering::Relaxed),
            ack_latency: self.inner.shared.ack_latency.snapshot(),
            throttle: self.inner.shared.throttle_metrics.snapshot(),
            topics: crate::metrics::snapshot_produce_topics(&self.inner.shared.topics),
        }
    }

    /// [`Self::metrics`], pausing while topic rows are copied.
    ///
    /// Rows stay sorted by topic name.
    #[must_use]
    pub async fn metrics_async(&self) -> crate::ProducerMetrics {
        crate::ProducerMetrics {
            records_queued: self.inner.shared.m_queued.load(Ordering::Relaxed),
            records_acked: self.inner.shared.m_acked.load(Ordering::Relaxed),
            produce_errors: self.inner.shared.m_errors.load(Ordering::Relaxed),
            bytes_queued: self.inner.shared.m_bytes.load(Ordering::Relaxed),
            bytes_buffered: self.inner.shared.buffered_bytes.load(Ordering::Relaxed),
            ack_latency: self.inner.shared.ack_latency.snapshot(),
            throttle: self.inner.shared.throttle_metrics.snapshot(),
            topics: crate::metrics::snapshot_produce_topics(&self.inner.shared.topics),
        }
    }

    /// Java `clientInstanceId` (KIP-714 GetTelemetrySubscriptions).
    ///
    /// Returns [`crate::Uuid`] (Java `Uuid`). The first call sends a zero
    /// UUID; the broker assigns one. Later calls return the cached id
    /// without another round-trip. Waits up to
    /// [`ProducerConfig::request_timeout`]. For a one-shot timeout, use
    /// [`Self::client_instance_id_timeout`].
    pub async fn client_instance_id(&self) -> Result<crate::Uuid> {
        let timeout = self.inner.shared.cfg.request_timeout;
        self.client_instance_id_timeout(timeout).await
    }

    /// [`Self::client_instance_id`] with a one-shot timeout (Java
    /// `clientInstanceId(Duration)`).
    ///
    /// `timeout` is the GetTelemetrySubscriptions RPC deadline. Cached after
    /// the first successful call; later calls ignore `timeout`.
    pub async fn client_instance_id_timeout(&self, timeout: Duration) -> Result<crate::Uuid> {
        if let Some(id) = *self.inner.shared.client_instance_id.lock() {
            return Ok(crate::Uuid::from_bytes(id));
        }
        let deadline = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        let mut meta = self.inner.shared.meta.lock().await;
        reopen_meta_if_idle(&self.inner.shared, &mut meta, deadline).await?;
        let version = self.inner.shared.telemetry_version.load(Ordering::Relaxed);
        if version < 0 {
            return Err(Error::Unsupported(
                "broker does not support GetTelemetrySubscriptions".into(),
            ));
        }
        let id = crate::admin::fetch_client_instance_id(
            &mut meta,
            version,
            timeout_remaining(deadline)?,
            [0; 16],
        )
        .await?;
        drop(meta);
        *self.inner.shared.client_instance_id.lock() = Some(id);
        Ok(crate::Uuid::from_bytes(id))
    }
}
