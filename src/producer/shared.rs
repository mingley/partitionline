//! State that the producer and its workers share.

use super::config::{PreSendFault, ProducerConfig};
use super::coordinator::CoordinatorConnection;
use super::pending::Pending;
use super::routes::FastRoutes;
use super::sequences::{sequence_at, SequenceMap, SettledSequences};
use super::sticky::StickyRecordBudget;
use super::transaction::partitions::TxnPartSet;
use super::worker::handle::{WorkerAdmission, WorkerHandle};
use super::worker::throttle::BrokerThrottle;
use crate::cluster::Cluster;
use crate::error::Error;
use crate::net::BrokerConn;
use crate::partitioner::{Partitioner, StickyState};
use crate::protocol::api::MetadataResponse;
use crate::protocol::records::RecordBatch;
use crate::protocol::txn::EndTxnRequest;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI16, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, Mutex, Notify};

/// API versions chosen when the producer connects. They do not change later.
#[derive(Clone, Copy, Default)]
pub(crate) struct ProducerVersions {
    /// The cluster finalized `transaction.version` 2 and offers EndTxn v5.
    pub(crate) transaction_v2: bool,
    pub(crate) add_partitions: i16,
    pub(crate) add_offsets: i16,
    pub(crate) end_txn: i16,
    pub(crate) txn_offset_commit: i16,
    pub(crate) find_coordinator: Option<i16>,
    pub(crate) init_producer_id: i16,
}

/// The receiving ends of the channels that a producer's background tasks read.
pub(crate) struct TaskInputs {
    pub(crate) meta: mpsc::Receiver<Arc<str>>,
    pub(crate) connect: mpsc::Receiver<(i32, usize)>,
    pub(crate) retry: mpsc::UnboundedReceiver<Pending>,
}

pub(crate) struct Shared {
    pub(crate) cfg: ProducerConfig,
    pub(crate) cluster: parking_lot::Mutex<Cluster>,
    pub(crate) meta: Mutex<BrokerConn>,
    /// Transaction coordinator. `None` when `transactional.id` is unset.
    pub(crate) txn: Mutex<Option<CoordinatorConnection>>,
    pub(crate) metadata_version: AtomicI16,
    /// Last metadata image. The next refresh refills it.
    pub(crate) metadata_image: parking_lot::Mutex<MetadataResponse>,
    pub(crate) versions: ProducerVersions,
    // Stored with the metadata socket; -1 means the API is unavailable.
    pub(crate) telemetry_version: AtomicI16,
    pub(crate) client_instance_id: parking_lot::Mutex<Option<[u8; 16]>>,
    pub(crate) partitioner: Arc<dyn Partitioner>,
    /// Present only for the explicit opt-in; mutable history is per producer.
    pub(crate) sticky: Option<parking_lot::Mutex<StickyState>>,
    pub(crate) sticky_records: Option<Arc<StickyRecordBudget>>,
    pub(crate) producer_id: AtomicI64,
    pub(crate) producer_epoch: AtomicI16,
    /// Generation of the shared idempotent identity. Incremented whenever the
    /// broker hands out a new producer identity or epoch, so retained
    /// batches (pending, in-flight, retry queue, any worker or partition)
    /// can detect that their assigned sequence belongs to a superseded
    /// epoch and must be re-assigned (KL03-09).
    pub(crate) epoch_gen: AtomicU64,
    /// How far each partition's sequences have settled under `epoch_gen`.
    pub(crate) settled: parking_lot::Mutex<SettledSequences>,
    /// How often each partition alone restarted its sequences. Each restart
    /// adds one to the producer epoch and to `epoch_gen` for that partition.
    pub(crate) restarts: parking_lot::Mutex<SequenceMap>,
    /// After an abortable transactional produce failure, abort re-inits with
    /// the last producer id and epoch (KIP-360). Set only when
    /// [`client_epoch_bump_capable`] holds; transaction V2 (`EndTxn` v5+)
    /// carries the bumped identity in the `EndTxn` response instead. Never a
    /// local invention: the replacement identity always comes from the
    /// broker (`InitProducerId` response). `INVALID_PRODUCER_ID_MAPPING` on
    /// Produce is fatal (pinned Java `maybeTransitionToErrorState`) and never
    /// sets this flag.
    pub(crate) epoch_bump_required: AtomicBool,
    /// Atomic severity and ticket summarize the mutex-owned error cause.
    /// Pending severities fence before a setter acquires the cause lock.
    pub(crate) txn_error_state: AtomicU64,
    pub(crate) txn_error: parking_lot::Mutex<Option<Error>>,
    pub(crate) seqs: parking_lot::Mutex<SequenceMap>,
    pub(crate) cache_nudge: Notify,
    pub(crate) buffer_nudge: Notify,
    pub(crate) meta_tx: mpsc::Sender<Arc<str>>,
    pub(crate) connect_tx: mpsc::Sender<(i32, usize)>,
    /// Unbounded, because `buffer_memory` already limits the records in it.
    pub(crate) retry_tx: mpsc::UnboundedSender<Pending>,
    pub(crate) retry_admission: WorkerAdmission,
    pub(crate) meta_task: parking_lot::Mutex<Option<Arc<tokio::task::JoinHandle<()>>>>,
    pub(crate) connect_task: parking_lot::Mutex<Option<Arc<tokio::task::JoinHandle<()>>>>,
    pub(crate) retry_task: parking_lot::Mutex<Option<Arc<tokio::task::JoinHandle<()>>>>,
    pub(crate) last_meta_err: parking_lot::Mutex<Option<Error>>,
    /// Set when [`Self::last_meta_err`] holds an error. The produce fast path
    /// loads this before taking the mutex.
    pub(crate) meta_err_set: AtomicBool,
    pub(crate) nodes: parking_lot::Mutex<HashMap<i32, Vec<Option<WorkerHandle>>>>,
    pub(crate) broker_throttles: parking_lot::Mutex<HashMap<i32, Arc<BrokerThrottle>>>,
    pub(crate) throttle_metrics: crate::metrics::ThrottleTracker,
    pub(crate) reconnect_fails: parking_lot::Mutex<HashMap<i32, u32>>,
    /// (Broker, slot) pairs with a connect or reconnect-backoff in flight.
    pub(crate) reconnect_busy: parking_lot::Mutex<HashSet<(i32, usize)>>,
    /// Sleeping reconnect timers. Close aborts them so they do not outlive the producer.
    pub(crate) reconnect_tasks: parking_lot::Mutex<Vec<Arc<tokio::task::JoinHandle<()>>>>,
    /// Workers still owning resources, including unpolled and retired tasks
    /// whose handles are absent from the published node map.
    pub(crate) live_workers: AtomicUsize,
    /// `send_all` metadata refreshes still inside their broker call.
    pub(crate) live_metadata_refreshes: AtomicUsize,
    /// Abort handles for those refreshes. Close cancels a refresh blocked in
    /// a broker read and waits until it leaves the runtime.
    pub(crate) metadata_refreshes: parking_lot::Mutex<Vec<tokio::task::AbortHandle>>,
    pub(crate) retries_out: AtomicUsize,
    pub(crate) in_txn: AtomicBool,
    pub(crate) txn_partitions: parking_lot::Mutex<TxnPartSet>,
    pub(crate) txn_added: parking_lot::Mutex<TxnPartSet>,
    pub(crate) fast: parking_lot::RwLock<FastRoutes>,
    pub(crate) m_queued: AtomicU64,
    pub(crate) m_acked: AtomicU64,
    pub(crate) m_errors: AtomicU64,
    pub(crate) m_bytes: AtomicU64,
    pub(crate) buffered_bytes: AtomicU64,
    /// Set by [`Producer::close`] / [`Producer::close_timeout`] so clones cannot
    /// respawn workers after shutdown (KL-02 durable Closed outcome).
    pub(crate) closed: Arc<AtomicBool>,
    pub(crate) ack_latency: crate::metrics::LatencyTracker,
    pub(crate) interceptors: crate::interceptor::ProducerInterceptors,
    pub(crate) topics:
        parking_lot::Mutex<HashMap<Arc<str>, Arc<crate::metrics::ProduceTopicTracker>>>,
    pub(crate) pre_send_fault: parking_lot::Mutex<Option<(PreSendFault, Option<u32>)>>,
}

/// Buffer space for one record. Dropping it gives the space back, unless the
/// record was queued and [`Self::keep`] was called.
pub(crate) struct BufferReservation<'a> {
    shared: &'a Shared,
    bytes: u64,
}

impl BufferReservation<'_> {
    /// Leave the space reserved until the record settles.
    pub(crate) fn keep(mut self) {
        self.bytes = 0;
    }
}

impl Drop for BufferReservation<'_> {
    fn drop(&mut self) {
        self.shared.release_buffer(self.bytes);
    }
}

/// Wait for `nudge`, for `longest` at most and never past `deadline`.
pub(crate) async fn nudged(nudge: &Notify, deadline: Instant, longest: Duration) {
    let rest = deadline.saturating_duration_since(Instant::now());
    let _woken = tokio::time::timeout(rest.min(longest), nudge.notified()).await;
}

impl Shared {
    pub(crate) fn new(
        cfg: ProducerConfig,
        meta: BrokerConn,
        txn: Option<CoordinatorConnection>,
        versions: ProducerVersions,
        (producer_id, producer_epoch): (i64, i16),
    ) -> (Arc<Self>, TaskInputs) {
        let (meta_tx, meta_rx) = mpsc::channel(8);
        let (connect_tx, connect_rx) = mpsc::channel(16);
        let (retry_tx, retry_rx) = mpsc::unbounded_channel();
        let partitioner = cfg.partitioner.arc();
        let sticky_policy = partitioner.unkeyed_batching_policy();
        let sticky = sticky_policy.map(|policy| {
            let (bytes, records) = (cfg.produce_batch_bytes(), cfg.batch_records);
            parking_lot::Mutex::new(StickyState::new(policy, bytes, records))
        });
        let sticky_records = sticky_policy
            .map(|policy| Arc::new(StickyRecordBudget::new(policy.max_pending_records)));
        let shared = Self {
            cluster: parking_lot::Mutex::default(),
            meta: Mutex::new(meta),
            txn: Mutex::new(txn),
            metadata_version: AtomicI16::new(0),
            metadata_image: parking_lot::Mutex::new(MetadataResponse::blank()),
            versions,
            telemetry_version: AtomicI16::new(-1),
            client_instance_id: parking_lot::Mutex::default(),
            partitioner,
            sticky,
            sticky_records,
            producer_id: AtomicI64::new(producer_id),
            producer_epoch: AtomicI16::new(producer_epoch),
            epoch_gen: AtomicU64::new(0),
            settled: parking_lot::Mutex::default(),
            restarts: parking_lot::Mutex::default(),
            epoch_bump_required: AtomicBool::new(false),
            txn_error_state: AtomicU64::new(0),
            txn_error: parking_lot::Mutex::default(),
            seqs: parking_lot::Mutex::default(),
            cache_nudge: Notify::new(),
            buffer_nudge: Notify::new(),
            meta_tx,
            connect_tx,
            retry_tx,
            retry_admission: WorkerAdmission::new(),
            meta_task: parking_lot::Mutex::default(),
            connect_task: parking_lot::Mutex::default(),
            retry_task: parking_lot::Mutex::default(),
            last_meta_err: parking_lot::Mutex::default(),
            meta_err_set: AtomicBool::new(false),
            nodes: parking_lot::Mutex::default(),
            broker_throttles: parking_lot::Mutex::default(),
            throttle_metrics: crate::metrics::ThrottleTracker::default(),
            reconnect_fails: parking_lot::Mutex::default(),
            reconnect_busy: parking_lot::Mutex::default(),
            reconnect_tasks: parking_lot::Mutex::default(),
            live_workers: AtomicUsize::new(0),
            live_metadata_refreshes: AtomicUsize::new(0),
            metadata_refreshes: parking_lot::Mutex::default(),
            retries_out: AtomicUsize::new(0),
            in_txn: AtomicBool::new(false),
            txn_partitions: parking_lot::Mutex::default(),
            txn_added: parking_lot::Mutex::default(),
            fast: parking_lot::RwLock::default(),
            m_queued: AtomicU64::new(0),
            m_acked: AtomicU64::new(0),
            m_errors: AtomicU64::new(0),
            m_bytes: AtomicU64::new(0),
            buffered_bytes: AtomicU64::new(0),
            closed: Arc::new(AtomicBool::new(false)),
            ack_latency: crate::metrics::LatencyTracker::new(),
            interceptors: cfg.interceptors.clone(),
            topics: parking_lot::Mutex::default(),
            pre_send_fault: parking_lot::Mutex::new(cfg.pre_send_fault),
            cfg,
        };
        let inputs = TaskInputs {
            meta: meta_rx,
            connect: connect_rx,
            retry: retry_rx,
        };
        (Arc::new(shared), inputs)
    }

    /// Hand a record to the retry task. A closed producer gives it back.
    #[expect(
        clippy::result_large_err,
        reason = "Rejected sends return the owned record without allocating."
    )]
    pub(crate) fn try_retry(&self, pending: Pending) -> std::result::Result<(), Pending> {
        let _commit = self.retry_admission.commit.lock();
        if self.closed.load(Ordering::SeqCst) || !self.retry_admission.is_accepting() {
            return Err(pending);
        }
        self.retry_tx.send(pending).map_err(|rejected| rejected.0)
    }

    pub(crate) fn clear_sticky(&self) {
        if let Some(state) = &self.sticky {
            state.lock().clear();
        }
        if let Some(records) = &self.sticky_records {
            records.nudge.notify_waiters();
        }
    }

    pub(crate) fn retire_sticky(&self, pending: &[Pending], failed: bool) {
        let Some(state) = &self.sticky else {
            return;
        };
        // Lock order is always metadata -> policy; neither lock crosses an await.
        let cluster = self.cluster.lock();
        let mut state = state.lock();
        for p in pending {
            if let Some(tag) = p.tag() {
                if failed && p.seq.is_some() {
                    state.cancel(tag);
                }
                state.release(tag, 1, &cluster);
            }
        }
        drop(state);
        drop(cluster);
        self.cache_nudge.notify_waiters();
    }

    pub(crate) fn broker_throttle(&self, node: i32) -> Arc<BrokerThrottle> {
        let mut map = self.broker_throttles.lock();
        // Retain only live workers and unexpired intervals, including those
        // whose last socket disconnected. No history per record or response.
        map.retain(|_, throttle| Arc::strong_count(throttle) > 1 || throttle.remaining().is_some());
        Arc::clone(map.entry(node).or_default())
    }

    pub(crate) fn topic_tracker(
        &self,
        topic: &Arc<str>,
    ) -> Arc<crate::metrics::ProduceTopicTracker> {
        let mut map = self.topics.lock();
        if let Some(tracker) = map.get(topic.as_ref()) {
            return Arc::clone(tracker);
        }
        let tracker = Arc::new(crate::metrics::ProduceTopicTracker::new());
        let _ = map.insert(Arc::clone(topic), Arc::clone(&tracker));
        tracker
    }

    pub(crate) fn note_queued(&self, tracker: &crate::metrics::ProduceTopicTracker, bytes: u64) {
        let _ = self.m_queued.fetch_add(1, Ordering::Relaxed);
        let _ = self.m_bytes.fetch_add(bytes, Ordering::Relaxed);
        tracker.note_queued(1, bytes);
    }

    /// Apply EndTxn v5 ProducerId / ProducerEpoch. Ignores
    /// [`RecordBatch::NO_PRODUCER_ID`] (JSON default / NOT_COORDINATOR).
    /// Clears per-partition sequences when the identity changes (Java
    /// resets sequences on epoch bump).
    pub(crate) fn apply_end_txn_identity(
        &self,
        version: i16,
        producer_id: i64,
        producer_epoch: i16,
    ) {
        if version <= EndTxnRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2
            || producer_id <= RecordBatch::NO_PRODUCER_ID
        {
            return;
        }
        let old_pid = self.producer_id.load(Ordering::SeqCst);
        let old_epoch = self.producer_epoch.load(Ordering::SeqCst);
        if producer_id != old_pid || producer_epoch != old_epoch {
            self.seqs.lock().clear();
            let _ = self.epoch_gen.fetch_add(1, Ordering::SeqCst);
        }
        self.producer_id.store(producer_id, Ordering::SeqCst);
        self.producer_epoch.store(producer_epoch, Ordering::SeqCst);
    }

    /// The current [`Pending::epoch_gen`] of a partition.
    pub(crate) fn generation(&self, topic: &str, partition: i32) -> u64 {
        let restarts = sequence_at(&self.restarts.lock(), topic, partition);
        self.epoch_gen
            .load(Ordering::SeqCst)
            .saturating_add(restarts.unsigned_abs())
    }

    /// True when two topic handles name the same metrics row.
    pub(crate) fn same_tracked_topic(cached: &Arc<str>, topic: &Arc<str>) -> bool {
        Arc::ptr_eq(cached, topic) || cached.as_ref() == topic.as_ref()
    }

    pub(crate) fn topic_tracker_cached(
        &self,
        cache: &mut Option<(Arc<str>, Arc<crate::metrics::ProduceTopicTracker>)>,
        topic: &Arc<str>,
    ) -> Arc<crate::metrics::ProduceTopicTracker> {
        if let Some((cached, tracker)) = cache.as_ref() {
            if Self::same_tracked_topic(cached, topic) {
                return Arc::clone(tracker);
            }
        }
        let tracker = self.topic_tracker(topic);
        *cache = Some((Arc::clone(topic), Arc::clone(&tracker)));
        tracker
    }

    pub(crate) fn note_acked_on(&self, tracker: &crate::metrics::ProduceTopicTracker, n: u64) {
        let _ = self.m_acked.fetch_add(n, Ordering::Relaxed);
        tracker.note_acked(n);
    }

    /// Batch ack-latency accounting for a tracker already resolved.
    /// No-op for empty batches. One sample is recorded per call.
    pub(crate) fn note_ack_latency_on(
        &self,
        tracker: &crate::metrics::ProduceTopicTracker,
        b: crate::metrics::BatchLatency,
    ) {
        if b.n == 0 {
            return;
        }
        self.ack_latency.record_batch(b);
        tracker.note_ack_latency_batch(b);
    }

    pub(crate) fn note_errors(&self, topic: &Arc<str>, n: u64) {
        let _ = self.m_errors.fetch_add(n, Ordering::Relaxed);
        self.topic_tracker(topic).note_errors(n);
    }

    /// Reserve `bytes` of `buffer_memory`, or `None` if they do not fit now.
    pub(crate) fn reserve_buffer(&self, bytes: u64) -> Option<BufferReservation<'_>> {
        let limit = match u64::try_from(self.cfg.buffer_memory).unwrap_or(u64::MAX) {
            0 => u64::MAX,
            limit => limit,
        };
        let before = self.buffered_bytes.fetch_add(bytes, Ordering::Relaxed);
        let fits = match bytes {
            0 => before < limit,
            _ => before.saturating_add(bytes) <= limit,
        };
        if !fits {
            let _ = self.buffered_bytes.fetch_sub(bytes, Ordering::Relaxed);
            return None;
        }
        Some(BufferReservation {
            shared: self,
            bytes,
        })
    }

    /// Whether a record is out of time, or the producer closed.
    pub(crate) fn gave_up(&self, deadline: Instant) -> bool {
        self.closed.load(Ordering::SeqCst) || Instant::now() >= deadline
    }

    /// The connection, among those to its leader, that carries a partition.
    pub(crate) fn slot_of(&self, partition: i32) -> usize {
        usize::try_from(partition).unwrap_or(0) % self.cfg.connections.max(1)
    }

    pub(crate) fn worker_at(&self, node: i32, slot: usize) -> Option<WorkerHandle> {
        self.nodes.lock().get(&node)?.get(slot)?.clone()
    }

    pub(crate) fn workers(&self) -> Vec<WorkerHandle> {
        let nodes = self.nodes.lock();
        nodes.values().flatten().flatten().cloned().collect()
    }

    pub(crate) fn release_buffer(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let _ = self.buffered_bytes.fetch_sub(bytes, Ordering::Relaxed);
        self.buffer_nudge.notify_waiters();
    }
}
