//! Applying a Produce response.

use super::super::complete::{ack_latency_ns, fold_queued_latency};
use super::super::identity::renew_nontransactional_identity;
use super::super::metadata::{drop_fast_topic, invalidate_cached_topic};
use super::super::pending::{sum_pending_bytes, Pending};
use super::super::record::{now_ms, record_metadata};
use super::super::worker::Worker;
use super::acks::{
    ack_partition_is_new, clear_ack_parts, fill_ack_topics, first_matching_ack,
    place_produce_ack_slots, sole_partition_acks, solicited_v13_acks,
};
use super::in_flight::{InFlight, InFlightGuard};
use super::slots::try_nudge_slot;
use super::topic_ids::fill_ids_by_uuid;
use crate::error::{self, Error, Result};
use crate::metrics::BatchLatency;
use crate::protocol::api::{decode_produce_acks_into, ProduceAck};
use crate::protocol::api_keys::PRODUCE;
use crate::protocol::txn::{
    classify_produce_error, client_epoch_bump_capable, TxnErrorDisposition,
};
use bytes::Bytes;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

impl Worker {
    /// Settle the oldest request.
    ///
    /// An error means the connection's responses can no longer be trusted. A
    /// rejected partition is kept for the next flush instead.
    pub(crate) async fn wait_one(&mut self) -> Result<()> {
        let Some(sent) = self.in_flight.pop_front() else {
            return Ok(());
        };
        let timeout = sent.deadline.saturating_duration_since(Instant::now());
        let (version, correlation) = (sent.version, sent.correlation);
        let mut guard = InFlightGuard {
            shared: Arc::clone(&self.shared),
            inf: Some(sent),
        };
        let response = self
            .conn
            .read_response(PRODUCE, version, correlation, timeout)
            .await;
        let Some(sent) = guard.inf.take() else {
            return Ok(());
        };
        let body = match response {
            Ok(body) => body,
            Err(error) => {
                self.in_flight.push_front(sent);
                return self.connection_failed(error);
            }
        };
        let mut acks = std::mem::take(&mut self.spare_acks);
        if let Err(error) = self.match_response(&sent, body, &mut acks) {
            self.spare_acks = acks;
            self.fail_request(sent.groups, &error);
            return Err(error);
        }

        let mut first_error = None;
        let mut slots = std::mem::take(&mut self.ack_slots);
        let (one, mut shell) = sent.groups.into_parts();
        let groups = one.into_iter().chain(shell.drain(..));
        for (slot, (topic, partition, batch)) in slots.drain(..).zip(groups) {
            let error = match slot.and_then(|slot| acks.get(slot)) {
                None => {
                    let error = Error::protocol("missing produce response");
                    self.fail_batch(batch, &error);
                    Some(error)
                }
                Some(ack) if ack.error_code != 0 => {
                    self.settle_rejected(&topic, partition, ack, batch).await
                }
                Some(ack) => {
                    self.settle_stored(&topic, partition, ack, batch);
                    None
                }
            };
            first_error = first_error.or(error);
        }
        self.ack_slots = slots;
        self.spare_acks = acks;
        self.stash_group_shell(shell);
        // The broker rejected these partitions in a valid response. Requests
        // behind it still get their own answers.
        if let Some(error) = first_error {
            self.note_fail(error);
        }
        Ok(())
    }

    /// Decode a response and check that it answers `sent`.
    ///
    /// Fills `acks`, and points `ack_slots` from each group to its ack.
    fn match_response(
        &mut self,
        sent: &InFlight,
        mut body: Bytes,
        acks: &mut Vec<ProduceAck>,
    ) -> Result<()> {
        let (endpoints, throttle_ms) = decode_produce_acks_into(&mut body, sent.version, acks)?;
        let ids = &*sent.topic_ids;
        if sent.version >= 13 {
            if ids.len() > 1 {
                fill_ids_by_uuid(ids, &mut self.ack_index.by_uuid);
            }
            self.check_v13_acks(sent, acks)?;
        }
        // Before version 6 the broker has already waited itself.
        if sent.version >= 6 {
            self.shared.throttle_metrics.observe(throttle_ms);
            self.throttle.observe(throttle_ms);
        }
        for endpoints in endpoints.chunks(8 * 1024) {
            self.shared.cluster.lock().apply_node_endpoints(endpoints);
        }

        self.ack_slots.clear();
        let by_uuid = &self.ack_index.by_uuid;
        if let [(topic, partition, _)] = &*sent.groups {
            let slot = first_matching_ack(sent.version, acks, topic, *partition, ids, by_uuid)?;
            self.ack_slots.push(slot);
            return Ok(());
        }
        self.ack_index.fill(&sent.groups);
        self.ack_slots.resize(sent.groups.len(), None);
        place_produce_ack_slots(
            &self.ack_index,
            acks,
            &mut self.ack_slots,
            sent.version,
            ids,
            (sent.version >= 13 && ids.len() > 1).then_some(&self.ack_index.by_uuid),
        )
    }

    /// Check that a v13 response only names partitions that were sent, once each.
    fn check_v13_acks(&mut self, sent: &InFlight, acks: &[ProduceAck]) -> Result<()> {
        let unsolicited =
            || Error::protocol("Produce v13 unsolicited or duplicate partition response");
        let (requested, seen) = (&mut self.ack_requested, &mut self.ack_seen);
        let [(name, id)] = &*sent.topic_ids else {
            let by_uuid = &self.ack_index.by_uuid;
            return solicited_v13_acks(&sent.groups, acks, by_uuid, requested, seen);
        };
        if let [(topic, partition, _)] = &*sent.groups {
            if topic == name {
                return sole_partition_acks(*partition, id, acks);
            }
            return if acks.is_empty() {
                Ok(())
            } else {
                Err(unsolicited())
            };
        }
        fill_ack_topics(&sent.groups, Some(name), requested);
        clear_ack_parts(seen);
        for ack in acks {
            if *id == [0; 16] || ack.topic_id != *id {
                return Err(Error::protocol(
                    "Produce v13 response UUID is absent from sent snapshot",
                ));
            }
            let known = requested
                .get(name.as_ref())
                .is_some_and(|partitions| partitions.contains(&ack.partition));
            if !known || !ack_partition_is_new(seen, name, ack.partition) {
                return Err(unsolicited());
            }
        }
        Ok(())
    }

    /// Retry or fail a batch that the broker did not store.
    ///
    /// Returns the error when the batch failed for good. The order of these
    /// checks matters: a transient sequence error must not restart the
    /// partition's numbering.
    async fn settle_rejected(
        &mut self,
        topic: &Arc<str>,
        partition: i32,
        ack: &ProduceAck,
        mut batch: Vec<Pending>,
    ) -> Option<Error> {
        let code = ack.error_code;
        let error = Error::broker(code, format!("{topic}-{partition}"));
        // The public error does not count an unknown topic id as retriable, but
        // refreshing the metadata here fixes it.
        if error.is_retriable() || code == error::UNKNOWN_TOPIC_ID {
            if code != error::UNKNOWN_TOPIC_ID && self.follow_leader(topic, partition, ack) {
                self.requeue_same_leader(batch);
            } else {
                // The first requeued record refreshes the metadata.
                invalidate_cached_topic(&self.shared, topic);
                self.requeue_batch(batch);
            }
            return None;
        }
        if self
            .shared
            .sequence_rejection_is_transient(code, topic, partition, &batch)
        {
            self.requeue_same_leader(batch);
            return None;
        }
        if self.shared.cfg.transactional_id.is_some() {
            self.note_txn_rejection(code, &error);
            self.fail_batch(batch, &error);
            return Some(error);
        }

        // An earlier batch failed for good and left a gap, so everything
        // behind it was rejected as well.
        let after_gap = code == error::OUT_OF_ORDER_SEQUENCE_NUMBER
            && batch
                .first()
                .and_then(|record| record.seq)
                .is_some_and(|seq| seq > 0);
        let forgotten = code == error::UNKNOWN_PRODUCER_ID
            && self.shared.producer_id.load(Ordering::SeqCst) >= 0;
        // Only this partition restarts. A batch elsewhere whose answer was lost
        // keeps the epoch and sequence that let the broker recognize its retry.
        if (after_gap || forgotten) && self.shared.restart_partition(topic, partition) {
            self.renumber_waiting(topic, partition, &mut batch);
            self.requeue_same_leader(batch);
            return None;
        }
        if forgotten {
            // No epoch is left, so the last resort is a new producer id.
            return match renew_nontransactional_identity(&self.shared).await {
                Ok(()) => {
                    self.requeue_same_leader(batch);
                    None
                }
                Err(error) => {
                    self.fail_batch(batch, &error);
                    Some(error)
                }
            };
        }
        self.fail_batch(batch, &error);
        Some(error)
    }

    /// Switch to the new leader when the broker named one.
    fn follow_leader(&self, topic: &str, partition: i32, ack: &ProduceAck) -> bool {
        let (leader, epoch) = (ack.current_leader_id, ack.current_leader_epoch);
        let applied = leader >= 0
            && self
                .shared
                .cluster
                .lock()
                .apply_current_leader(topic, partition, leader, epoch);
        if applied {
            drop_fast_topic(&self.shared, topic);
            let connections = self.shared.cfg.connections.max(1);
            let slot = usize::try_from(partition).unwrap_or(0) % connections;
            try_nudge_slot(&self.shared.connect_tx, leader, slot);
        }
        applied
    }

    /// Record what a failed batch means for the open transaction, as Java's
    /// `maybeTransitionToErrorState` does.
    fn note_txn_rejection(&self, code: i16, error: &Error) {
        let shared = &self.shared;
        match classify_produce_error(code) {
            TxnErrorDisposition::Fatal => shared.set_txn_fatal(error.clone()),
            TxnErrorDisposition::Abortable | TxnErrorDisposition::Retriable => {
                shared.set_txn_abortable(error.clone());
                // Newer coordinators bump the epoch themselves in EndTxn.
                if client_epoch_bump_capable(
                    shared.versions.init_producer_id,
                    shared.versions.end_txn,
                ) {
                    shared.epoch_bump_required.store(true, Ordering::SeqCst);
                }
            }
        }
    }

    /// Complete a batch that the broker stored.
    fn settle_stored(
        &mut self,
        topic: &Arc<str>,
        partition: i32,
        ack: &ProduceAck,
        mut batch: Vec<Pending>,
    ) {
        let shared = &self.shared;
        if let Some(last) = batch.last() {
            shared.settle_sequence(last);
        }
        shared.retire_sticky(&batch, false);
        shared.release_buffer(sum_pending_bytes(&batch));
        let tracker = shared.topic_tracker_cached(&mut self.ack_tracker, topic);
        shared.note_acked_on(&tracker, u64::try_from(batch.len()).unwrap_or(u64::MAX));
        // One clock read per batch. The latencies are summed up before they
        // reach the shared counters.
        let acked_at = Instant::now();
        let sample_ns = batch
            .first()
            .map_or(0, |record| ack_latency_ns(acked_at, record.queued_at));
        let (n, sum_nanos, min_nanos, max_nanos) = fold_queued_latency(&batch, acked_at);
        let mut stamped = None;
        for (index, pending) in batch.drain(..).enumerate() {
            // Skip the metadata when nobody reads it.
            if pending.tx.is_none() && shared.interceptors.is_empty() {
                continue;
            }
            let metadata = record_metadata(
                topic,
                partition,
                ack.base_offset,
                i32::try_from(index).unwrap_or(i32::MAX),
                &pending.rec,
                ack.log_append_time_ms,
                *stamped.get_or_insert_with(now_ms),
            );
            shared.interceptors.on_ack(&metadata);
            if let Some(tx) = pending.tx {
                drop(tx.send(Ok(metadata)));
            }
        }
        shared.note_ack_latency_on(
            &tracker,
            BatchLatency {
                n,
                sum_nanos,
                min_nanos,
                max_nanos,
                sample_ns,
            },
        );
        self.park_batch(batch);
    }
}
