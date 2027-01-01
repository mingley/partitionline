//! Queueing records.

use super::cleanup::AbortOnDrop;
use super::metadata::{
    prepared_topic_error, record_unfresh_topics, refresh_topics_within, remember_unready_topic,
    topic_needs_metadata,
};
use super::pending::{Pending, RecordSize, StickyMember};
use super::record::{measure_record, reject_java_producer_record, ProduceRecord, RecordMetadata};
use super::shared::{BufferReservation, Shared};
use super::sticky::StickyRecordBudget;
use super::worker::slots::retire_observed_worker;
use super::Producer;
use crate::error::{Error, Result};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

impl Producer {
    pub(crate) async fn wait_buffer(&self, bytes: u64, deadline: Instant) -> Result<()> {
        loop {
            if self.inner.shared.closed.load(Ordering::SeqCst) {
                return Err(Error::Closed);
            }
            if self.inner.shared.try_reserve_buffer(bytes) {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let rest = deadline.saturating_duration_since(Instant::now());
            let notified = self.inner.shared.buffer_nudge.notified();
            tokio::pin!(notified);
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(rest.min(Duration::from_millis(5))) => {}
            }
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

    /// Queue each send with the place it had in the input.
    ///
    /// Order stays the same.
    fn queue_pending_sends(
        recs: impl IntoIterator<Item = ProduceRecord>,
    ) -> VecDeque<(usize, ProduceRecord)> {
        let iter = recs.into_iter();
        let (lower, upper) = iter.size_hint();
        let mut pending = VecDeque::with_capacity(upper.unwrap_or(lower));
        for (index, rec) in iter.enumerate() {
            pending.push_back((index, rec));
        }
        pending
    }

    /// Split later sends into ones that still need metadata and ones that do not.
    ///
    /// A topic that needs metadata is recorded once. Each side keeps its order.
    fn split_unready_sends(
        pending: &mut VecDeque<(usize, ProduceRecord)>,
        topics: &mut Vec<Arc<str>>,
        seen: &mut HashSet<Arc<str>>,
        mut needs_metadata: impl FnMut(&ProduceRecord) -> bool,
    ) -> Vec<(usize, ProduceRecord)> {
        let mut ready = Vec::new();
        let mut rest = VecDeque::with_capacity(pending.len());
        while let Some(later) = pending.pop_front() {
            if needs_metadata(&later.1) {
                remember_unready_topic(topics, seen, &later.1.topic);
                rest.push_back(later);
            } else {
                ready.push(later);
            }
        }
        *pending = rest;
        ready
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
        let mut pending = Self::queue_pending_sends(recs);
        if pending.is_empty() {
            return Ok(Vec::new());
        }
        let mut slots = Vec::new();
        slots.resize_with(pending.len(), || None);
        let mut failed: HashMap<Arc<str>, Error> = HashMap::new();
        while let Some((index, rec)) = pending.pop_front() {
            if let Some(error) = prepared_topic_error(&failed, &rec.topic) {
                return Err(error);
            }
            if topic_needs_metadata(&self.inner.shared, &rec.topic) {
                let mut topics = Vec::new();
                let mut seen_topics = HashSet::new();
                remember_unready_topic(&mut topics, &mut seen_topics, &rec.topic);
                let ready = Self::split_unready_sends(
                    &mut pending,
                    &mut topics,
                    &mut seen_topics,
                    |record| topic_needs_metadata(&self.inner.shared, &record.topic),
                );
                let refresh_now = !ready.is_empty() || topics.len() > 1;
                if refresh_now {
                    let budget = self.inner.shared.cfg.max_block;
                    if budget.is_zero() {
                        return Err(Error::Timeout);
                    }
                    let timeout = self.inner.shared.cfg.request_timeout.min(budget);
                    self.reconnect_cached_leaders(
                        std::iter::once(&rec)
                            .chain(ready.iter().map(|(_, rec)| rec))
                            .chain(pending.iter().map(|(_, rec)| rec)),
                    )
                    .await;
                    let requested = if ready.is_empty() {
                        refresh_topics_within(&self.inner.shared, &topics, timeout).await?
                    } else {
                        self.nudge_known_leaders(ready.iter().map(|(_, rec)| rec))
                            .await;
                        let shared = Arc::clone(&self.inner.shared);
                        let refresh_topics = topics.clone();
                        let task = tokio::spawn(async move {
                            struct ExitRefresh(Arc<Shared>);
                            impl ExitRefresh {
                                fn enter(shared: Arc<Shared>) -> Self {
                                    let _started = shared
                                        .live_metadata_refreshes
                                        .fetch_add(1, Ordering::SeqCst);
                                    Self(shared)
                                }
                            }
                            impl Drop for ExitRefresh {
                                fn drop(&mut self) {
                                    let _left = self
                                        .0
                                        .live_metadata_refreshes
                                        .fetch_sub(1, Ordering::SeqCst);
                                }
                            }
                            let _exit = ExitRefresh::enter(Arc::clone(&shared));
                            refresh_topics_within(&shared, &refresh_topics, timeout).await
                        });
                        {
                            let mut refreshes = self.inner.shared.metadata_refreshes.lock();
                            refreshes.retain(|handle| !handle.is_finished());
                            refreshes.push(task.abort_handle());
                        }
                        let refresh = AbortOnDrop::new(task);
                        for (ready_index, ready_rec) in ready {
                            let rx = match self.enqueue_one(ready_rec).await {
                                Ok(rx) => rx,
                                Err(error) => {
                                    drop(refresh);
                                    self.finish_metadata_refreshes(Some(Instant::now())).await;
                                    return Err(error);
                                }
                            };
                            if let Some(slot) = slots.get_mut(ready_index) {
                                *slot = Some(rx);
                            }
                        }
                        match refresh.await {
                            Ok(Ok(requested)) => requested,
                            Ok(Err(error)) => return Err(error),
                            Err(_) => return Err(Error::Closed),
                        }
                    };
                    record_unfresh_topics(&self.inner.shared, &requested, &mut failed).await;
                    if let Some(error) = prepared_topic_error(&failed, &rec.topic) {
                        return Err(error);
                    }
                }
            }
            // Start every known leader handshake before this record waits
            // for its own worker, so a later leader is already dialing.
            self.nudge_known_leaders(
                std::iter::once(&rec).chain(pending.iter().map(|(_, rec)| rec)),
            )
            .await;
            let rx = self.enqueue_one(rec).await?;
            if let Some(slot) = slots.get_mut(index) {
                *slot = Some(rx);
            }
        }
        let mut out = Vec::with_capacity(slots.len());
        for slot in slots {
            let Some(rx) = slot else {
                return Err(Error::protocol("missing produce result"));
            };
            out.push(rx.await.map_err(|_| Error::Closed)??);
        }
        Ok(out)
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

    pub(crate) async fn enqueue_one(
        &self,
        rec: ProduceRecord,
    ) -> Result<oneshot::Receiver<Result<RecordMetadata>>> {
        let (tx, rx) = oneshot::channel();
        let mut rec = self.inner.shared.interceptors.on_send(rec);
        let block_deadline = Instant::now() + self.inner.shared.cfg.max_block;
        let fast = self.fresh_fast_route(&rec);
        reject_java_producer_record(&rec, fast.is_some())?;
        let size = measure_record(&self.inner.shared.cfg, &rec)?;
        let bytes = size.payload;
        if self.inner.shared.sticky.is_some() {
            self.enqueue_sticky(rec, Some(tx), size, block_deadline)
                .await?;
            return Ok(rx);
        }
        let (w, tracker) = if let Some((partition, handle, tracker)) = fast {
            rec.partition = Some(partition);
            (handle, Some(tracker))
        } else {
            self.ensure_ready(&mut rec, block_deadline).await?;
            let handle = self.worker_for(&rec).ok_or(Error::Closed)?;
            self.remember_fast(&rec);
            (Arc::new(handle), None)
        };
        self.wait_buffer(bytes, block_deadline).await?;
        let mut reservation = BufferReservation {
            shared: &self.inner.shared,
            bytes,
            active: true,
        };
        if self.inner.shared.closed.load(Ordering::SeqCst) {
            return Err(Error::Closed);
        }
        crate::producer::payload::own_large(&mut rec);
        let topic = tracker.is_none().then(|| Arc::clone(&rec.topic));
        let mut pending = self.new_pending(rec, size, Some(tx), Instant::now());
        let mut worker = w;
        loop {
            let rest_block = block_deadline.saturating_duration_since(Instant::now());
            if rest_block.is_zero() {
                return Err(Error::Timeout);
            }
            match tokio::time::timeout(rest_block, worker.send(pending)).await {
                Ok(Ok(())) => {
                    reservation.active = false;
                    break;
                }
                Ok(Err(mpsc::error::SendError(returned))) => {
                    pending = returned;
                    if self.inner.shared.closed.load(Ordering::SeqCst) {
                        return Err(Error::Closed);
                    }
                    retire_observed_worker(&self.inner.shared, &worker.id);
                    self.ensure_ready(&mut pending.rec, block_deadline).await?;
                    worker = Arc::new(self.worker_for(&pending.rec).ok_or(Error::Closed)?);
                    self.remember_fast(&pending.rec);
                }
                Err(_) => return Err(Error::Timeout),
            }
        }
        if let Some(tracker) = tracker {
            self.inner.shared.note_queued_totals(1, bytes);
            tracker.note_queued(1, bytes);
        } else if let Some(topic) = topic {
            self.inner.shared.note_queued_n(&topic, 1, bytes);
        }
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
        if self.inner.shared.closed.load(Ordering::SeqCst) {
            return Err(Error::Closed);
        }
        // Same fencing rule as [`Self::send_all`]: fatal blocks, abortable
        // does not (see the comment there).
        if self.inner.shared.cfg.transactional_id.is_some() {
            self.inner.shared.fail_on_txn_fatal()?;
        }
        let mut rec = self.inner.shared.interceptors.on_send(rec);
        let sticky = self.inner.shared.sticky.is_some();
        let fast = if sticky { None } else { self.fast_route(&rec) };
        reject_java_producer_record(&rec, fast.is_some())?;
        let size = measure_record(&self.inner.shared.cfg, &rec)?;
        let bytes = size.payload;
        if sticky {
            let record_permit = self
                .inner
                .shared
                .sticky_records
                .as_ref()
                .and_then(StickyRecordBudget::acquire)
                .ok_or(Error::QueueFull)?;
            if !self.inner.shared.try_reserve_buffer(bytes) {
                return Err(Error::QueueFull);
            }
            let mut reservation = BufferReservation {
                shared: &self.inner.shared,
                bytes,
                active: true,
            };
            crate::producer::payload::own_large(&mut rec);
            let unkeyed = rec.partition.is_none() && rec.key.is_none();
            let now = Instant::now();
            let topic = Arc::clone(&rec.topic);
            let mut current = self.new_pending(rec, size, None, now);
            current.sticky = Some(Box::new(StickyMember {
                _record: Some(record_permit),
                tag: None,
            }));
            let mut pending = Some(current);
            match self.sticky_enqueue(&mut pending, unkeyed, None) {
                Ok(()) => {
                    reservation.active = false;
                    self.inner.shared.note_queued_n(&topic, 1, bytes);
                    return Ok(());
                }
                Err(err) => {
                    if matches!(err, Error::QueueFull) {
                        if let Some(current) = &pending {
                            self.nudge_topic(&current.rec);
                        }
                    }
                    return Err(err);
                }
            }
        }
        let (w, tracker) = if let Some((p, w, tracker)) = fast {
            rec.partition = Some(p);
            (w, Some(tracker))
        } else {
            let _ = self.apply_cached_partition(&mut rec);
            let Some(w) = self.worker_for(&rec) else {
                self.nudge_topic(&rec);
                return Err(Error::QueueFull);
            };
            self.remember_fast(&rec);
            (Arc::new(w), None)
        };
        let topic = tracker.is_none().then(|| Arc::clone(&rec.topic));
        if !self.inner.shared.try_reserve_buffer(bytes) {
            return Err(Error::QueueFull);
        }
        let mut reservation = BufferReservation {
            shared: &self.inner.shared,
            bytes,
            active: true,
        };
        crate::producer::payload::own_large(&mut rec);
        let pending = self.new_pending(rec, size, None, Instant::now());
        if let Err(e) = w.try_send(pending) {
            return Err(match e {
                mpsc::error::TrySendError::Full(_) => Error::QueueFull,
                mpsc::error::TrySendError::Closed(_) => {
                    if self.inner.shared.closed.load(Ordering::SeqCst) {
                        Error::Closed
                    } else {
                        retire_observed_worker(&self.inner.shared, &w.id);
                        Error::QueueFull
                    }
                }
            });
        }
        reservation.active = false;
        if let Some(tracker) = tracker {
            self.inner.shared.note_queued_totals(1, bytes);
            tracker.note_queued(1, bytes);
        } else if let Some(topic) = topic {
            self.inner.shared.note_queued_n(&topic, 1, bytes);
        }
        Ok(())
    }
}
