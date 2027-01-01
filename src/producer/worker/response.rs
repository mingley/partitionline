//! Applying a Produce response.

use super::super::complete::{ack_latency_ns, clone_err, fold_queued_latency};
use super::super::identity::renew_nontransactional_identity;
use super::super::metadata::{drop_fast_topic, invalidate_cached_topic};
use super::super::pending::sum_pending_bytes;
use super::super::record::{now_ms, record_metadata};
use super::super::worker::Worker;
use super::acks::{
    ack_partition_is_new, clear_ack_parts, fill_ack_topics, first_matching_ack,
    place_produce_ack_slots, sole_partition_acks, solicited_v13_acks,
};
use super::groups::OpenedProduceGroups;
use super::in_flight::InFlightGuard;
use super::slots::try_nudge_slot;
use super::topic_ids::fill_ids_by_uuid;
use crate::error;
use crate::error::{Error, Result};
use crate::protocol::api::decode_produce_acks_into;
use crate::protocol::api_keys::PRODUCE;
use crate::protocol::txn::{
    classify_produce_error, client_epoch_bump_capable, TxnErrorDisposition,
};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

impl Worker {
    /// Settle the oldest request.
    ///
    /// An error means the connection's responses can no longer be trusted. A
    /// rejected partition is kept for the next flush instead.
    pub(crate) async fn wait_one(&mut self) -> Result<()> {
        let Some(inf) = self.in_flight.pop_front() else {
            return Ok(());
        };
        let mut guard = InFlightGuard {
            shared: Arc::clone(&self.shared),
            inf: Some(inf),
        };
        let (correlation, version, deadline) = match guard.inf.as_ref() {
            Some(inf) => (inf.correlation, inf.version, inf.deadline),
            None => return Ok(()),
        };
        let timeout = deadline.saturating_duration_since(Instant::now());
        let body = match self
            .conn
            .read_response(PRODUCE, version, correlation, timeout)
            .await
        {
            Ok(b) => b,
            Err(e) => {
                if let Some(inf) = guard.inf.take() {
                    self.in_flight.push_front(inf);
                }
                return self.connection_failed(e).await;
            }
        };
        let mut body = body;
        if version >= 13 {
            if let Some(inf) = guard.inf.as_ref() {
                if inf.topic_ids.len() > 1 {
                    fill_ids_by_uuid(inf.topic_ids.as_slice(), &mut self.ack_index.by_uuid);
                }
            }
        }
        let by_uuid = &self.ack_index.by_uuid;
        let requested = &mut self.ack_requested;
        let seen = &mut self.ack_seen;
        let mut acks = std::mem::take(&mut self.spare_acks);
        let decoded = async {
            let (endpoints, throttle) = decode_produce_acks_into(&mut body, version, &mut acks)?;
            if version >= 13 {
                let inf = guard
                    .inf
                    .as_ref()
                    .ok_or_else(|| Error::protocol("missing Produce request identity snapshot"))?;
                if let Some((name, sent)) =
                    inf.topic_ids.first().filter(|_| inf.topic_ids.len() == 1)
                {
                    if let [(topic, partition, _)] = inf.groups.as_slice() {
                        if Arc::ptr_eq(topic, name) || topic.as_ref() == name.as_ref() {
                            sole_partition_acks(*partition, sent, &acks)?;
                        } else if !acks.is_empty() {
                            Err(Error::protocol(
                                "Produce v13 unsolicited or duplicate partition response",
                            ))?;
                        }
                    } else {
                        fill_ack_topics(&inf.groups, Some(name), requested);
                        clear_ack_parts(seen);
                        for ack in &acks {
                            if *sent == [0; 16] || ack.topic_id == [0; 16] || ack.topic_id != *sent
                            {
                                Err(Error::protocol(
                                    "Produce v13 response UUID is absent from sent snapshot",
                                ))?;
                            }
                            let known = requested
                                .get(name.as_ref())
                                .is_some_and(|parts| parts.contains(&ack.partition));
                            if !known || !ack_partition_is_new(seen, name, ack.partition) {
                                Err(Error::protocol(
                                    "Produce v13 unsolicited or duplicate partition response",
                                ))?;
                            }
                        }
                    }
                } else {
                    solicited_v13_acks(&inf.groups, &acks, by_uuid, requested, seen)?;
                }
            }
            Ok((endpoints, throttle))
        }
        .await;
        let (endpoints, throttle_ms) = match decoded {
            Ok(r) => r,
            Err(e) => {
                self.spare_acks = acks;
                if let Some(inf) = guard.inf.take() {
                    self.fail_kept_groups(inf.groups, clone_err(&e)).await;
                }
                return Err(e);
            }
        };
        let responses = acks;
        // Apache ProduceResponse.shouldClientThrottle: older versions already
        // wait at the server. Publish the quota before any delivery completes.
        if version >= 6 {
            self.shared.throttle_metrics.observe(throttle_ms);
            self.throttle.observe(throttle_ms);
        }
        let Some(inf) = guard.inf.take() else {
            return Ok(());
        };
        if !endpoints.is_empty() {
            let mut start = 0usize;
            while start < endpoints.len() {
                let end = start.saturating_add(8 * 1024).min(endpoints.len());
                if let Some(slice) = endpoints.get(start..end) {
                    self.shared.cluster.lock().apply_node_endpoints(slice);
                }
                start = end;
            }
        }
        let mut slots = std::mem::take(&mut self.ack_slots);
        slots.clear();
        if inf.groups.len() == 1 {
            let found = if let Some((topic, part, _)) = inf.groups.first() {
                match first_matching_ack(
                    version,
                    &responses,
                    topic,
                    *part,
                    inf.topic_ids.as_slice(),
                    &self.ack_index.by_uuid,
                ) {
                    Ok(found) => found,
                    Err(error) => {
                        self.ack_slots = slots;
                        self.spare_acks = responses;
                        self.fail_kept_groups(inf.groups, clone_err(&error)).await;
                        return Err(error);
                    }
                }
            } else {
                None
            };
            slots.push(found);
        } else {
            self.ack_index.fill(&inf.groups).await;
            slots.resize_with(inf.groups.len(), || None);
            let ack_ids =
                (version >= 13 && inf.topic_ids.len() > 1).then_some(&self.ack_index.by_uuid);
            if let Err(error) = place_produce_ack_slots(
                &self.ack_index,
                &responses,
                &mut slots,
                version,
                inf.topic_ids.as_slice(),
                ack_ids,
            ) {
                self.ack_slots = slots;
                self.spare_acks = responses;
                self.fail_kept_groups(inf.groups, clone_err(&error)).await;
                return Err(error);
            }
        }
        let mut first_err: Option<Error> = None;
        let OpenedProduceGroups { one, mut shell } = inf.groups.into_one_many();
        {
            let mut grouped = one.into_iter().chain(shell.drain(..));
            for (found_at, (topic, part, pendings)) in slots.drain(..).zip(&mut grouped) {
                let found = found_at.and_then(|at| responses.get(at));
                match found {
                    None => {
                        let e = Error::protocol("missing produce response");
                        self.fail_kept_batch(pendings, clone_err(&e)).await;
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                    Some(r) if r.error_code != 0 => {
                        let e = Error::broker(r.error_code, format!("{topic}-{part}"));
                        // UNKNOWN_TOPIC_ID refresh is producer-private; it does
                        // not change the public Error retry category contract.
                        if e.is_retriable() || r.error_code == error::UNKNOWN_TOPIC_ID {
                            let applied = r.error_code != error::UNKNOWN_TOPIC_ID
                                && r.current_leader_id >= 0
                                && self.shared.cluster.lock().apply_current_leader(
                                    topic.as_ref(),
                                    part,
                                    r.current_leader_id,
                                    r.current_leader_epoch,
                                );
                            let mut pendings = pendings;
                            if applied {
                                drop_fast_topic(&self.shared, topic.as_ref());
                                let n_conn = self.shared.cfg.connections.max(1);
                                let slot = usize::try_from(part).unwrap_or(0) % n_conn;
                                try_nudge_slot(&self.shared.connect_tx, r.current_leader_id, slot);
                                for p in &mut pendings {
                                    p.skip_meta_refresh = true;
                                }
                            } else {
                                invalidate_cached_topic(&self.shared, topic.as_ref());
                                // No meta_tx nudge: the requeued batch's
                                // first pending owns the refresh (KL09-28),
                                // so a nudge here would be a duplicate RPC
                                // per faulted batch.
                            }
                            self.requeue_pendings(pendings).await;
                        } else if self.shared.sequence_rejection_is_transient(
                            r.error_code,
                            topic.as_ref(),
                            part,
                            &pendings,
                        ) {
                            let mut pendings = pendings;
                            for p in &mut pendings {
                                p.skip_meta_refresh = true;
                            }
                            self.requeue_pendings(pendings).await;
                        } else if r.error_code == error::OUT_OF_ORDER_SEQUENCE_NUMBER
                            && self.shared.cfg.transactional_id.is_none()
                            && pendings
                                .first()
                                .and_then(|p| p.seq)
                                .is_some_and(|seq| seq > 0)
                            && self.shared.restart_partition(&topic, part)
                        {
                            // An earlier batch failed for good and left a gap.
                            // Everything behind it was rejected as well.
                            let mut pendings = pendings;
                            self.renumber_waiting(&topic, part, &mut pendings);
                            for p in &mut pendings {
                                p.skip_meta_refresh = true;
                            }
                            self.requeue_pendings(pendings).await;
                        } else if r.error_code == error::UNKNOWN_PRODUCER_ID
                            && self.shared.cfg.transactional_id.is_none()
                            && self.shared.producer_id.load(Ordering::SeqCst) >= 0
                        {
                            // Only this partition restarts. A batch elsewhere whose
                            // answer was lost keeps the epoch and sequence that let
                            // the broker recognize its retry. A new producer
                            // identity is the last resort, once no epoch is left.
                            let mut pendings = pendings;
                            let recovered = if self.shared.restart_partition(&topic, part) {
                                self.renumber_waiting(&topic, part, &mut pendings);
                                Ok(())
                            } else {
                                renew_nontransactional_identity(&self.shared).await
                            };
                            match recovered {
                                Ok(()) => {
                                    for p in &mut pendings {
                                        p.skip_meta_refresh = true;
                                    }
                                    self.requeue_pendings(pendings).await;
                                }
                                Err(renew_err) => {
                                    self.fail_kept_batch(pendings, clone_err(&renew_err)).await;
                                    if first_err.is_none() {
                                        first_err = Some(renew_err);
                                    }
                                }
                            }
                        } else if self.shared.cfg.transactional_id.is_some() {
                            // Java `maybeTransitionToErrorState` (KL03-10):
                            // fencing/authorization/identity errors fence the
                            // producer (fatal); every other failed batch makes
                            // the open transaction abort-required. Retriable
                            // codes were requeued above. The epoch-bump flag is
                            // Java `clientSideEpochBumpRequired`: only when the
                            // client bump path exists (classic coordinators);
                            // transaction V2 bumps server-side in `EndTxn`.
                            match classify_produce_error(r.error_code) {
                                TxnErrorDisposition::Fatal => {
                                    self.shared.set_txn_fatal(clone_err(&e));
                                }
                                TxnErrorDisposition::Abortable | TxnErrorDisposition::Retriable => {
                                    self.shared.set_txn_abortable(clone_err(&e));
                                    if client_epoch_bump_capable(
                                        self.shared.init_producer_id_version,
                                        self.shared.end_txn_version,
                                    ) {
                                        self.shared
                                            .epoch_bump_required
                                            .store(true, Ordering::SeqCst);
                                    }
                                }
                            }
                            self.fail_kept_batch(pendings, clone_err(&e)).await;
                            if first_err.is_none() {
                                first_err = Some(e);
                            }
                        } else {
                            self.fail_kept_batch(pendings, clone_err(&e)).await;
                            if first_err.is_none() {
                                first_err = Some(e);
                            }
                        }
                    }
                    Some(r) => {
                        let mut pendings = pendings;
                        let n = u64::try_from(pendings.len()).unwrap_or(u64::MAX);
                        if let Some(last) = pendings.last() {
                            self.shared.settle_sequence(last);
                        }
                        self.shared.retire_sticky(&pendings, false);
                        self.shared.release_buffer(sum_pending_bytes(&pendings));
                        let tracker = self
                            .shared
                            .topic_tracker_cached(&mut self.ack_tracker, &topic);
                        self.shared.note_acked_on(&tracker, n);
                        // KL09-18: one clock read per batch; per-record
                        // latencies fold locally (no atomics, no lookups).
                        let ack = Instant::now();
                        let sample_ns = pendings
                            .first()
                            .map(|p| ack_latency_ns(ack, p.queued_at))
                            .unwrap_or(0);
                        let (lat_n, lat_sum, lat_min, lat_max) =
                            fold_queued_latency(&pendings, ack);
                        let mut stamped = None;
                        for (index, p) in pendings.drain(..).enumerate() {
                            // KL09-16: build ack metadata only when a
                            // caller oneshot or an interceptor consumes it.
                            if p.tx.is_some() || !self.shared.interceptors.is_empty() {
                                let batch_index = i32::try_from(index).unwrap_or(i32::MAX);
                                let now = *stamped.get_or_insert_with(now_ms);
                                let md = record_metadata(
                                    &topic,
                                    part,
                                    r.base_offset,
                                    batch_index,
                                    &p.rec,
                                    r.log_append_time_ms,
                                    now,
                                );
                                self.shared.interceptors.on_ack(&md);
                                if let Some(tx) = p.tx {
                                    drop(tx.send(Ok(md)));
                                }
                            }
                        }
                        self.shared.note_ack_latency_on(
                            &tracker,
                            crate::metrics::BatchLatency {
                                n: lat_n,
                                sum_nanos: lat_sum,
                                min_nanos: lat_min,
                                max_nanos: lat_max,
                                sample_ns,
                            },
                        );
                        self.park_batch(pendings);
                    }
                }
            }
        }
        self.ack_slots = slots;
        self.spare_acks = responses;
        self.stash_group_shell(shell);
        // The broker rejected these partitions in a valid response. Requests
        // behind it still get their own answers.
        if let Some(error) = first_err {
            self.note_fail(error);
        }
        Ok(())
    }
}
