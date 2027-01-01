//! The task that owns one broker connection.

pub(super) mod acks;
pub(super) mod backlog;
pub(super) mod batching;
pub(super) mod encode;
pub(super) mod grouping;
pub(super) mod groups;
pub(super) mod handle;
pub(super) mod in_flight;
pub(super) mod queue;
pub(super) mod request;
pub(super) mod requeue;
pub(super) mod response;
pub(super) mod slots;
pub(super) mod throttle;
pub(super) mod topic_ids;

use super::complete::clone_err;
use super::connection::{linger_socket_left, open_produce_socket, retire_produce_conn};
use super::pending::Pending;
use super::sequences::SettledSequences;
use super::shared::Shared;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::producer::worker::backlog::PendingQueue;
use crate::producer::worker::grouping::Grouper;
use crate::producer::worker::queue::Demand;
use crate::protocol::records::CompressScratch;
use acks::AckIndex;
use batching::HELD_BATCH_POLL;
use bytes::BytesMut;
use handle::{Ctrl, WorkerAdmission};
use in_flight::InFlight;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use throttle::BrokerThrottle;
use tokio::sync::mpsc;

/// Registers owned worker resources before its future can be published.
pub(crate) struct WorkerLease(Arc<Shared>);

impl WorkerLease {
    pub(crate) fn register(shared: &Arc<Shared>) -> Self {
        let _previous = shared.live_workers.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(shared))
    }
}

impl Drop for WorkerLease {
    fn drop(&mut self) {
        let _remaining = self.0.live_workers.fetch_sub(1, Ordering::SeqCst);
    }
}

pub(crate) struct Worker {
    pub(crate) id: Arc<()>,
    pub(crate) admission: Arc<WorkerAdmission>,
    pub(crate) node_id: i32,
    pub(crate) throttle: Arc<BrokerThrottle>,
    pub(crate) conn: BrokerConn,
    pub(crate) data: crate::producer::worker::queue::Receiver<Pending>,
    pub(crate) ctrl: mpsc::Receiver<Ctrl>,
    pub(crate) shared: Arc<Shared>,
    pub(crate) write_buf: BytesMut,
    pub(crate) pending: PendingQueue,
    /// How far this connection has sent each partition's sequences.
    pub(crate) sent: SettledSequences,
    /// Sum of [`estimate`] for `pending`. Steady-state batching reads this
    /// instead of scanning the queue.
    pub(crate) pending_estimate: usize,
    /// Soonest delivery deadline in `pending`.
    pub(crate) earliest_deadline: Option<Instant>,
    pub(crate) in_flight: VecDeque<InFlight>,
    pub(crate) fail: Option<Error>,
    pub(crate) compress_scratch: CompressScratch,
    /// Splits the queue into batches and reuses their lists.
    pub(crate) grouper: Grouper,
    /// Reused topic index for the next Produce body.
    pub(crate) group_scratch: ProduceGroupScratch,
    /// Reused partition index for the next Produce acknowledgement.
    pub(crate) ack_index: AckIndex,
    /// Reused response-slot list for the next Produce acknowledgement.
    pub(crate) ack_slots: Vec<Option<usize>>,
    /// Reused Produce acknowledgement rows.
    pub(crate) spare_acks: Vec<crate::protocol::api::ProduceAck>,
    /// Partitions requested by the in-flight Produce. Inner sets are cleared per acknowledgement.
    pub(crate) ack_requested: HashMap<Arc<str>, HashSet<i32>>,
    /// Partitions already accepted in that acknowledgement.
    pub(crate) ack_seen: HashMap<Arc<str>, HashSet<i32>>,
    /// Topic metrics from the previous acknowledgement on this connection.
    pub(crate) ack_tracker: Option<(Arc<str>, Arc<crate::metrics::ProduceTopicTracker>)>,
    // Keep last: struct fields drop in declaration order after the Drop body.
    // Shutdown must observe all other worker resources released before zero.
    pub(crate) _live: WorkerLease,
}

/// Topic index for one Produce body.
#[derive(Default)]
pub(crate) struct ProduceGroupScratch {
    /// First group index of each topic, in first-seen order.
    pub(crate) topics: Vec<usize>,
    /// Group indexes for each topic, parallel to `topics`.
    pub(crate) parts: Vec<Vec<usize>>,
    /// Topic name to its position in `topics`. Cleared on each mixed batch.
    pub(crate) topic_slots: HashMap<Arc<str>, usize>,
    /// First topic id for each name. Cleared when a multi-topic v13 body is encoded.
    pub(crate) topic_ids: HashMap<Arc<str>, [u8; 16]>,
}

impl Worker {
    pub(crate) fn note_fail(&mut self, err: Error) {
        if self.fail.is_none() {
            self.fail = Some(err);
        }
    }

    pub(crate) fn take_fail(&mut self) -> Result<()> {
        match self.fail.take() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    pub(crate) fn pull_ready(&mut self) {
        if self.data.take_ready(&mut self.pending.received) > 0 {
            self.accept_received();
        }
    }

    /// Queue the records the last receive delivered.
    pub(crate) fn accept_received(&mut self) {
        let queued = self.pending.fresh_len();
        self.pending.accept_received();
        self.pending_estimate = self
            .pending
            .fresh()
            .skip(queued)
            .fold(self.pending_estimate, |total, pending| {
                total.saturating_add(pending.wire_size())
            });
        self.earliest_deadline = self.pending.earliest_deadline();
    }

    pub(crate) async fn run(mut self) {
        let admission = Arc::clone(&self.admission);
        let retired = admission.closed.notified();
        tokio::pin!(retired);
        let _registered = retired.as_mut().enable();
        let mut linger_start: Option<Instant> = None;
        // One timer for linger and delivery deadlines. Resetting it avoids a
        // new sleep registration on every wait.
        let mut linger_timer = std::pin::pin!(tokio::time::sleep(Duration::ZERO));
        loop {
            if !admission.accepting.load(Ordering::Acquire) {
                break;
            }
            if self.shared.closed.load(Ordering::SeqCst)
                && self.pending.is_empty()
                && self.in_flight.is_empty()
            {
                break;
            }
            if self.conn.is_closed() && self.pending.is_empty() && self.in_flight.is_empty() {
                break;
            }
            self.pull_ready();
            self.purge_expired_pending().await;
            self.requeue_displaced_sticky().await;
            if self.pending.is_empty() || linger_start.is_none() {
                linger_start = self.new_linger_start();
            }
            if self.can_fire(linger_start) {
                if let Err(e) = self.fire().await {
                    self.note_fail(e);
                }
                self.purge_expired_pending().await;
                linger_start = self.new_linger_start();
                continue;
            }

            // Otherwise keep accepting records while a response is outstanding.
            let ack_deadline = self.in_flight.front().map(|sent| sent.deadline);
            if self.in_flight.len() >= self.shared.cfg.max_in_flight
                || ack_deadline.is_some_and(|deadline| {
                    self.throttle.remaining().is_some() || deadline <= Instant::now()
                })
            {
                if let Err(e) = self.wait_one().await {
                    self.fail_kept_inflight(clone_err(&e)).await;
                    self.note_fail(e);
                }
                continue;
            }

            let linger = self.shared.cfg.linger;
            let wait_linger =
                linger_start.filter(|_| !linger.is_zero() && !self.pending.is_empty());

            let now = Instant::now();
            // A completed linger must not spin while a broker is muted. The
            // original delivery deadline still wakes us to expire queued work.
            // A zero delay is not a timer: an immediately ready sleep wins the
            // biased select every poll and never yields, so a later record
            // cannot arrive and a deadline cannot move.
            let next_wake = if !self.sticky_complete() {
                Worker::worker_wake_delay(
                    Duration::ZERO,
                    None,
                    self.earliest_pending_deadline(),
                    now,
                )
            } else if let Some(rest) = self.throttle.remaining() {
                let until_quota = now + rest;
                let until = self
                    .earliest_pending_deadline()
                    .map(|deadline| deadline.min(until_quota))
                    .unwrap_or(until_quota);
                Worker::worker_wake_delay(Duration::ZERO, None, Some(until), now)
            } else {
                Worker::worker_wake_delay(
                    linger,
                    wait_linger,
                    self.earliest_pending_deadline(),
                    now,
                )
            };

            // A silent broker must still time out while no record is queued.
            let ack_wait = ack_deadline.map(|deadline| deadline.saturating_duration_since(now));
            let next_wake = match (next_wake, ack_wait) {
                (Some(wake), Some(ack)) => Some(wake.min(ack)),
                (wake, ack) => wake.or(ack),
            };

            // Another connection may settle what a held batch waits for.
            let next_wake = if self.in_flight.is_empty() && self.pending.has_sequenced(|_| true) {
                Some(next_wake.map_or(HELD_BATCH_POLL, |wake| wake.min(HELD_BATCH_POLL)))
            } else {
                next_wake
            };

            let demand = self.batch_demand();
            if self.pending.is_empty() && self.in_flight.is_empty() {
                self.release_burst_buffers();
            }
            let wake_shared = Arc::clone(&self.shared);
            if let Some(delay) = next_wake {
                linger_timer
                    .as_mut()
                    .reset(tokio::time::Instant::now() + delay);
            }
            tokio::select! {
                biased;
                () = retired.as_mut() => break,
                _ = wake_shared.cache_nudge.notified(), if wake_shared.sticky.is_some() => {}
                n = self.data.take_many(&mut self.pending.received, demand) => {
                    self.accept_received();
                    if n == 0 {
                        self.pull_ready();
                        self.drain_inflight().await;
                        break;
                    }
                    self.purge_expired_pending().await;
                    if linger_start.is_none() {
                        linger_start = self.new_linger_start();
                    }
                }
                c = self.ctrl.recv() => {
                    match c {
                        None => {
                            self.pull_ready();
                            self.drain_inflight().await;
                            break;
                        }
                        Some(Ctrl::Reconnect) => {
                            self.reconnect_if_idle().await;
                        }
                        Some(c) => {
                            let close = matches!(&c, Ctrl::Close(_));
                            self.pull_ready();
                            self.drain_inflight().await;
                            match c {
                                Ctrl::Flush(tx) | Ctrl::Close(tx) => {
                                    drop(tx.send(self.take_fail()));
                                }
                                Ctrl::Reconnect => {}
                            }
                            linger_start = None;
                            if close {
                                break;
                            }
                        }
                    }
                }
                _ = linger_timer.as_mut(), if next_wake.is_some() => {
                    self.purge_expired_pending().await;
                }
                ready = linger_socket_left(&mut self.conn, !self.in_flight.is_empty()), if !self.conn.is_closed() => {
                    if self.in_flight.is_empty() {
                        // Linger has not sent yet. A broker that closes cannot
                        // take the next Produce. A queued response is not that
                        // close; replacing the socket would drop a live broker.
                        drop(ready);
                        self.conn.close();
                        let addr = self.conn.addr().to_string();
                        if let Ok(mut conn) = open_produce_socket(&self.shared, &addr).await {
                            if conn.produce_version() >= 0 {
                                self.conn = conn;
                            } else {
                                retire_produce_conn(&mut conn).await;
                            }
                        }
                    } else {
                        let read = match ready {
                            Ok(()) => self.wait_one().await,
                            Err(error) => self.connection_failed(error).await,
                        };
                        if let Err(error) = read {
                            self.fail_kept_inflight(clone_err(&error)).await;
                            self.note_fail(error);
                        }
                    }
                }
            }
        }
    }

    /// Free queue space that only a burst needed.
    fn release_burst_buffers(&mut self) {
        const KEEP: usize = 8 * 1024;
        self.pending.trim(KEEP);
        self.data.trim(KEEP);
    }

    pub(crate) async fn reconnect_if_idle(&mut self) {
        if !self.in_flight.is_empty()
            || self.conn.is_closed()
            || !self.conn.idle_expired(self.shared.cfg.connections_max_idle)
        {
            return;
        }
        let addr = self.conn.addr().to_string();
        if let Ok(mut conn) = open_produce_socket(&self.shared, &addr).await {
            if conn.produce_version() >= 0 {
                retire_produce_conn(&mut self.conn).await;
                self.conn = conn;
            } else {
                retire_produce_conn(&mut conn).await;
            }
        }
    }

    async fn drain_inflight(&mut self) {
        while !self.pending.is_empty() || !self.in_flight.is_empty() {
            self.purge_expired_pending().await;
            // A closed connection hands everything back in `fire`.
            let sendable = self.pending.fresh_len() > 0
                || self.has_sequenced()
                || self.conn.is_closed() && !self.pending.is_empty();
            if sendable {
                while self.in_flight.len() >= self.shared.cfg.max_in_flight {
                    if let Err(e) = self.wait_one().await {
                        self.fail_kept_inflight(clone_err(&e)).await;
                        self.note_fail(e);
                    }
                }
                if let Err(e) = self.fire().await {
                    self.note_fail(e);
                }
            } else if !self.in_flight.is_empty() {
                if let Err(e) = self.wait_one().await {
                    self.fail_kept_inflight(clone_err(&e)).await;
                    self.note_fail(e);
                }
            } else if !self.pending.is_empty() {
                // The batch these wait for is with the retry task or on another
                // connection.
                let arrived = self.data.take_many(&mut self.pending.received, Demand::ANY);
                let arrived = tokio::time::timeout(HELD_BATCH_POLL, arrived).await;
                self.accept_received();
                if arrived == Ok(0) {
                    // Closed, so nothing more arrives here.
                    tokio::time::sleep(HELD_BATCH_POLL).await;
                }
            }
        }
    }
}
