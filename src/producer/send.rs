//! Queueing records.

use super::cleanup::AbortOnDrop;
use super::coordinator::requests::timeout_remaining;
use super::metadata::{
    prepared_topic_error, record_unfresh_topics, refresh_topics_within, remember_unready_topic,
    topic_needs_metadata, LiveRefresh,
};
use super::pending::{Pending, RecordSize};
use super::record::{measure_record, reject_java_producer_record, ProduceRecord, RecordMetadata};
use super::shared::{nudged, BufferReservation};
use super::worker::slots::retire_observed_worker;
use super::Producer;
use crate::error::{Error, Result};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

/// Tells the caller how the delivery of one record ended.
type Delivery = oneshot::Receiver<Result<RecordMetadata>>;

/// The records of one [`Producer::send_all`] call.
struct SendAll {
    /// Records not queued yet, with their place in the input.
    waiting: VecDeque<(usize, ProduceRecord)>,
    /// The delivery of each record, in input order.
    deliveries: Vec<Option<Delivery>>,
    /// Topics that the cluster refused to describe.
    failed: HashMap<Arc<str>, Error>,
}

impl Producer {
    /// Reserve `buffer_memory` for a record, waiting for other records to settle.
    pub(crate) async fn wait_buffer(
        &self,
        bytes: u64,
        deadline: Instant,
    ) -> Result<BufferReservation<'_>> {
        let shared = &self.inner.shared;
        loop {
            if shared.closed.load(Ordering::SeqCst) {
                return Err(Error::Closed);
            }
            if let Some(reservation) = shared.reserve_buffer(bytes) {
                return Ok(reservation);
            }
            let _rest = timeout_remaining(deadline)?;
            nudged(&shared.buffer_nudge, deadline, Duration::from_millis(5)).await;
        }
    }

    /// Queue one record and wait for its delivery result.
    ///
    /// With `acks=1` or `all`, this waits for the Produce response of *this*
    /// record or a terminal error. With `acks=0`, it completes after the local
    /// write and returns an offset of `-1`; no broker acknowledgement is
    /// available. A loop of `send().await` therefore cannot pipeline. For many
    /// records use [`Self::send_all`] (offsets) or [`Self::try_send`] plus
    /// [`Self::flush`] (throughput).
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(skip(self, rec), fields(topic = %rec.topic))
    )]
    /// Return one record's [`RecordMetadata`] or a terminal error.
    ///
    /// **Cancellation:** dropping this future does **not** dequeue or guarantee the
    /// record was never written. Once accepted into `buffer_memory`, delivery may
    /// continue, and its outcome is **ambiguous** to the caller. `flush` and
    /// `close` do not return a per-record result. See `docs/guide.md` (Produce
    /// cancellation).
    pub async fn send(&self, rec: ProduceRecord) -> Result<RecordMetadata> {
        self.ensure_send_open()?;
        let rx = self.enqueue_one(rec).await?;
        rx.await.map_err(|_| Error::Closed)?
    }

    /// Queue records and wait for their delivery results.
    ///
    /// Records that already have metadata are handed to workers while a stale
    /// topic is resolved, so those batches fill during the lookup. Topics that
    /// still need metadata share one request. Empty input returns an empty vec. A
    /// successful result contains every record's metadata. On error, other
    /// accepted records may still be delivered. With `acks=0`, returned offsets
    /// are `-1` because the broker sends no acknowledgement.
    pub async fn send_all(
        &self,
        recs: impl IntoIterator<Item = ProduceRecord>,
    ) -> Result<Vec<RecordMetadata>> {
        self.ensure_send_open()?;
        let waiting: VecDeque<_> = recs.into_iter().enumerate().collect();
        let mut deliveries = Vec::new();
        deliveries.resize_with(waiting.len(), || None);
        let mut batch = SendAll {
            waiting,
            deliveries,
            failed: HashMap::new(),
        };
        let mut nudged = false;
        while let Some((index, rec)) = batch.waiting.pop_front() {
            let unready = topic_needs_metadata(&self.inner.shared, &rec.topic);
            if unready {
                self.prepare_topics(&rec, &mut batch).await?;
            }
            if let Some(error) = prepared_topic_error(&batch.failed, &rec.topic) {
                return Err(error);
            }
            // Start connecting to every known leader before this record waits
            // for its own. Metadata that arrives later can name more leaders.
            if unready || !nudged {
                let waiting = batch.waiting.iter().map(|(_, rec)| rec);
                self.nudge_known_leaders(std::iter::once(&rec).chain(waiting));
            }
            nudged = !unready;
            let delivery = self.enqueue_one(rec).await?;
            if let Some(slot) = batch.deliveries.get_mut(index) {
                *slot = Some(delivery);
            }
        }
        let mut out = Vec::with_capacity(batch.deliveries.len());
        for delivery in batch.deliveries {
            let delivery = delivery.ok_or_else(|| Error::protocol("missing produce result"))?;
            out.push(delivery.await.map_err(|_| Error::Closed)??);
        }
        Ok(out)
    }

    /// Look up every topic in `batch` that needs it with one request, and queue
    /// the records that need nothing meanwhile.
    ///
    /// A single record with nothing else to do is left to look up its own topic.
    async fn prepare_topics(&self, next: &ProduceRecord, batch: &mut SendAll) -> Result<()> {
        let shared = &self.inner.shared;
        let mut topics = Vec::new();
        let mut seen = HashSet::new();
        remember_unready_topic(&mut topics, &mut seen, &next.topic);
        let (unready, ready): (VecDeque<_>, VecDeque<_>) = std::mem::take(&mut batch.waiting)
            .into_iter()
            .partition(|(_, rec)| topic_needs_metadata(shared, &rec.topic));
        for (_, rec) in &unready {
            remember_unready_topic(&mut topics, &mut seen, &rec.topic);
        }
        batch.waiting = unready;
        if ready.is_empty() && topics.len() == 1 {
            return Ok(());
        }
        if shared.cfg.max_block.is_zero() {
            return Err(Error::Timeout);
        }
        let timeout = shared.cfg.request_timeout.min(shared.cfg.max_block);
        let later = ready.iter().chain(&batch.waiting).map(|(_, rec)| rec);
        self.reconnect_cached_leaders(std::iter::once(next).chain(later));
        let requested = if ready.is_empty() {
            refresh_topics_within(shared, &topics, timeout).await?
        } else {
            self.nudge_known_leaders(ready.iter().map(|(_, rec)| rec));
            let refresh = self.spawn_refresh(topics, timeout);
            for (index, rec) in ready {
                let delivery = match self.enqueue_one(rec).await {
                    Ok(delivery) => delivery,
                    Err(error) => {
                        drop(refresh);
                        self.finish_metadata_refreshes(Some(Instant::now())).await;
                        return Err(error);
                    }
                };
                if let Some(slot) = batch.deliveries.get_mut(index) {
                    *slot = Some(delivery);
                }
            }
            refresh.await.map_err(|_| Error::Closed)??
        };
        record_unfresh_topics(shared, &requested, &mut batch.failed);
        Ok(())
    }

    /// Refresh topics in the background. [`Self::close`] stops it.
    fn spawn_refresh(
        &self,
        topics: Vec<Arc<str>>,
        timeout: Duration,
    ) -> AbortOnDrop<Result<Vec<Arc<str>>>> {
        let shared = Arc::clone(&self.inner.shared);
        let task = tokio::spawn(async move {
            let live = LiveRefresh::enter(shared);
            refresh_topics_within(&live.0, &topics, timeout).await
        });
        let mut refreshes = self.inner.shared.metadata_refreshes.lock();
        refreshes.retain(|handle| !handle.is_finished());
        refreshes.push(task.abort_handle());
        AbortOnDrop::new(task)
    }

    fn ensure_send_open(&self) -> Result<()> {
        if self.inner.shared.closed.load(Ordering::SeqCst) {
            return Err(Error::Closed);
        }
        // A fenced producer fails sends immediately instead of emitting
        // records the broker must reject. Abort-required does *not* block
        // sends: the failed send already reported its error, and later sends
        // in the still-open broker transaction stay legal (they cannot commit
        // until the abort-required state clears via `abort_transaction`).
        // This differs from Java `maybeAddPartition`, which also blocks sends
        // while abort-required; the pinned buffer-ownership contract requires
        // a one-time `AddPartitionsToTxn` failure to not poison later sends.
        if self.inner.shared.cfg.transactional_id.is_some() {
            self.inner.shared.fail_on_txn_fatal()?;
        }
        Ok(())
    }

    /// Queue one record, waiting for its leader and for buffer space.
    pub(crate) async fn enqueue_one(&self, rec: ProduceRecord) -> Result<Delivery> {
        let shared = &self.inner.shared;
        let (tx, rx) = oneshot::channel();
        let mut rec = shared.interceptors.on_send(rec);
        let deadline = Instant::now() + shared.cfg.max_block;
        let fast = self.fast_route(&rec, true);
        reject_java_producer_record(&rec, fast.is_some())?;
        let size = measure_record(&shared.cfg, &rec)?;
        if shared.sticky.is_some() {
            self.enqueue_sticky(rec, Some(tx), size, deadline).await?;
            return Ok(rx);
        }
        let mut route = match fast {
            Some(route) => route,
            None => {
                self.ensure_ready(&mut rec, deadline).await?;
                self.slow_route(&rec).ok_or(Error::Closed)?
            }
        };
        rec.partition = Some(route.partition);
        let space = self.wait_buffer(size.payload, deadline).await?;
        if shared.closed.load(Ordering::SeqCst) {
            return Err(Error::Closed);
        }
        crate::producer::payload::own_large(&mut rec);
        let mut pending = self.new_pending(rec, size, Some(tx), Instant::now());
        loop {
            let send = route.worker.send(pending);
            match tokio::time::timeout(timeout_remaining(deadline)?, send).await {
                Ok(Ok(())) => break,
                Ok(Err(mpsc::error::SendError(returned))) => pending = returned,
                Err(_) => return Err(Error::Timeout),
            }
            // That worker stopped. Wait for the one that replaces it.
            if shared.closed.load(Ordering::SeqCst) {
                return Err(Error::Closed);
            }
            retire_observed_worker(shared, &route.worker.id);
            self.ensure_ready(&mut pending.rec, deadline).await?;
            route = self.slow_route(&pending.rec).ok_or(Error::Closed)?;
        }
        space.keep();
        shared.note_queued(&route.tracker, size.payload);
        Ok(rx)
    }

    pub(crate) fn new_pending(
        &self,
        rec: ProduceRecord,
        size: RecordSize,
        tx: Option<oneshot::Sender<Result<RecordMetadata>>>,
        now: Instant,
    ) -> Pending {
        let shared = &self.inner.shared;
        Pending::new(
            rec,
            size,
            tx,
            shared.epoch_gen.load(Ordering::SeqCst),
            now,
            shared.cfg.delivery_timeout,
        )
    }

    /// Enqueue without a per-record future.
    ///
    /// [`Self::flush`] can return before some retries finish or miss delivery
    /// timeouts. Use [`Self::send`] for an individual delivery result.
    ///
    /// Returns [`Error::QueueFull`] until metadata and a connection to the
    /// partition leader are ready, or when [`ProducerConfig::buffer_memory`](crate::producer::ProducerConfig::buffer_memory)
    /// is full. Call again; [`Self::send`] waits up to
    /// [`ProducerConfig::max_block`](crate::producer::ProducerConfig::max_block).
    /// A record whose Java `estimateSizeInBytesUpperBound` is larger than
    /// [`ProducerConfig::max_request_size`](crate::producer::ProducerConfig::max_request_size) or [`ProducerConfig::buffer_memory`](crate::producer::ProducerConfig::buffer_memory)
    /// returns [`Error::RecordTooLarge`] without waiting (Java
    /// `RecordTooLargeException` / `ensureValidRecordSize`).
    /// Records are never queued without a partition, so each partition is
    /// pinned to one TCP connection on its current leader.
    pub fn try_send(&self, rec: ProduceRecord) -> Result<()> {
        self.ensure_send_open()?;
        let shared = &self.inner.shared;
        let mut rec = shared.interceptors.on_send(rec);
        if shared.sticky.is_some() {
            return self.try_send_sticky(rec);
        }
        let fast = self.fast_route(&rec, false);
        reject_java_producer_record(&rec, fast.is_some())?;
        let size = measure_record(&shared.cfg, &rec)?;
        let route = match fast {
            Some(route) => route,
            None => {
                let _ = self.apply_cached_partition(&mut rec);
                let Some(route) = self.slow_route(&rec) else {
                    self.nudge_topic(&rec);
                    return Err(Error::QueueFull);
                };
                route
            }
        };
        rec.partition = Some(route.partition);
        let space = shared
            .reserve_buffer(size.payload)
            .ok_or(Error::QueueFull)?;
        crate::producer::payload::own_large(&mut rec);
        let pending = self.new_pending(rec, size, None, Instant::now());
        match route.worker.try_send(pending) {
            Ok(()) => {
                space.keep();
                shared.note_queued(&route.tracker, size.payload);
                Ok(())
            }
            Err(mpsc::error::TrySendError::Full(_)) => Err(Error::QueueFull),
            Err(mpsc::error::TrySendError::Closed(_)) => {
                if shared.closed.load(Ordering::SeqCst) {
                    return Err(Error::Closed);
                }
                retire_observed_worker(shared, &route.worker.id);
                Err(Error::QueueFull)
            }
        }
    }
}
