//! Hooks for integration tests.

use super::config::{PreSendFault, ProducerConfig};
use super::coordinator::{
    discover_group_coordinator, required_find_coordinator, CoordinatorLookup,
};
use super::worker::slots::try_nudge_slot;
use super::Producer;
use crate::error::{Error, Result};
use crate::protocol::group::COORDINATOR_TRANSACTION;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

impl Producer {
    /// Race transaction-coordinator handshakes and return once the losers have stopped.
    ///
    /// `Producer::new` continues with initialization after this race, and those
    /// later awaits hide a handshake that was only aborted.
    #[doc(hidden)]
    pub async fn test_race_transaction_coordinator(cfg: ProducerConfig) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        let lookup = CoordinatorLookup {
            cfg: &cfg,
            key: "txn-race",
            key_type: COORDINATOR_TRANSACTION,
            deadline,
        };
        let _found = lookup.discover().await?;
        Ok(())
    }

    /// Look up one group coordinator and return once that dial has stopped.
    ///
    /// `send_offsets_to_transaction` continues after this lookup. A coordinator
    /// that accepts and then stalls would stay open across those later steps.
    #[doc(hidden)]
    pub async fn test_discover_group_coordinator(&self, group_id: &str) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(self.inner.shared.cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        let version = required_find_coordinator(self.inner.shared.versions.find_coordinator)?;
        let found =
            discover_group_coordinator(&self.inner.shared, group_id, version, deadline).await?;
        drop(found);
        Ok(())
    }

    /// Race bootstrap handshakes and return as soon as the losers have stopped.
    ///
    /// `Producer::new` continues with metadata after this race, and those later
    /// awaits hide a handshake that was only aborted.
    #[doc(hidden)]
    pub async fn test_race_bootstrap(cfg: ProducerConfig) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        let _opened = Self::open_bootstrap(&cfg, deadline).await?;
        Ok(())
    }

    /// Test hook: bounded topic/cohort/text state, pressure admissions, and total
    /// admitted unkeyed conservative packed bytes (including new-cohort overhead).
    #[doc(hidden)]
    pub fn __test_sticky_state(&self) -> Option<(usize, usize, usize, u64, u64)> {
        self.inner
            .shared
            .sticky
            .as_ref()
            .map(|state| state.lock().counts())
    }

    /// Test hook: currently reserved initial-admission slots plus accepted
    /// records, and the hard normalized record capacity. Includes byte-empty
    /// records and slots held by a pre-enqueue future; retries do not reacquire.
    #[doc(hidden)]
    pub fn __test_sticky_records(&self) -> Option<(usize, usize)> {
        self.inner
            .shared
            .sticky_records
            .as_ref()
            .map(|records| (records.used.load(Ordering::Acquire), records.limit))
    }

    /// Test hook: inject a pre-send fault for the next drained batch.
    #[doc(hidden)]
    pub fn inject_pre_send_fault(&self, fault: PreSendFault) {
        *self.inner.shared.pre_send_fault.lock() = Some((fault, Some(1)));
    }

    /// Test hook: inject a pre-send fault for the next `n` drained batches.
    #[doc(hidden)]
    pub fn inject_pre_send_fault_times(&self, fault: PreSendFault, n: u32) {
        *self.inner.shared.pre_send_fault.lock() = Some((fault, Some(n)));
    }

    /// Count of retries currently in flight.
    #[must_use]
    pub fn retries_in_flight(&self) -> usize {
        self.inner.shared.retries_out.load(Ordering::SeqCst)
    }

    /// Test hook: read the current idempotent producer id (KL03-09).
    #[doc(hidden)]
    pub fn __test_producer_id(&self) -> i64 {
        self.inner.shared.producer_id.load(Ordering::SeqCst)
    }

    /// Test hook: read the current idempotent producer epoch (KL03-09).
    #[doc(hidden)]
    pub fn __test_producer_epoch(&self) -> i16 {
        self.inner.shared.producer_epoch.load(Ordering::SeqCst)
    }

    /// Test hook: force the idempotent producer epoch, e.g. to `i16::MAX`
    /// to exercise epoch-exhaustion renewal (KL03-09).
    #[doc(hidden)]
    pub fn __test_set_producer_epoch(&self, epoch: i16) {
        self.inner
            .shared
            .producer_epoch
            .store(epoch, Ordering::SeqCst);
    }

    /// Test hook: continue a partition's sequences at `next`.
    #[doc(hidden)]
    pub fn __test_set_next_sequence(&self, topic: &str, partition: i32, next: i64) {
        let shared = &self.inner.shared;
        let topic: Arc<str> = Arc::from(topic);
        let epoch_gen = shared.generation(&topic, partition);
        shared
            .settled
            .lock()
            .settle(epoch_gen, &topic, partition, next - 1);
        let mut seqs = shared.seqs.lock();
        let _ = seqs.entry(topic).or_default().insert(partition, next);
    }

    /// Test hook: sleeping reconnect timers.
    #[doc(hidden)]
    pub fn test_reconnect_tasks(&self) -> Vec<Arc<tokio::task::JoinHandle<()>>> {
        self.inner.shared.reconnect_tasks.lock().clone()
    }

    /// Test hook: background control tasks started with this producer.
    #[doc(hidden)]
    pub fn test_control_tasks(&self) -> Vec<Arc<tokio::task::JoinHandle<()>>> {
        [
            self.inner.shared.meta_task.lock().clone(),
            self.inner.shared.connect_task.lock().clone(),
            self.inner.shared.retry_task.lock().clone(),
        ]
        .into_iter()
        .flatten()
        .collect()
    }

    /// Test hook: metadata refreshes `send_all` started and has not finished.
    #[doc(hidden)]
    #[must_use]
    pub fn test_live_metadata_refreshes(&self) -> usize {
        self.inner
            .shared
            .live_metadata_refreshes
            .load(Ordering::SeqCst)
    }

    /// Point `node` at `addr` and ask the connect loop to dial slot 0.
    #[doc(hidden)]
    pub fn test_nudge_dial(&self, node: i32, addr: String) {
        let _prev = self.inner.shared.cluster.lock().brokers.insert(node, addr);
        try_nudge_slot(&self.inner.shared.connect_tx, node, 0);
    }

    /// Mark the producer closed and wait until the connect loop leaves.
    ///
    /// Does not abort that loop. A dial still blocked in a broker read has to
    /// stop inside the loop, before this returns.
    #[doc(hidden)]
    pub async fn test_finish_connect_loop(&self) {
        self.inner.shared.closed.store(true, Ordering::SeqCst);
        self.inner.shared.cache_nudge.notify_waiters();
        let task = self.inner.shared.connect_task.lock().clone();
        if let Some(task) = task {
            while !task.is_finished() {
                tokio::task::yield_now().await;
            }
        }
        crate::net::settle_closed_socket().await;
    }

    /// Test hook: inspect worker task handles to verify task termination.
    #[doc(hidden)]
    pub fn test_worker_tasks(&self) -> Vec<Arc<tokio::task::JoinHandle<()>>> {
        self.inner
            .shared
            .nodes
            .lock()
            .values()
            .flatten()
            .flatten()
            .map(|w| Arc::clone(&w.task.handle))
            .collect()
    }
}
