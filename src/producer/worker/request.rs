//! Sending one Produce request.

use super::super::complete::{clone_err, complete_acks0};
use super::super::config::PreSendFault;
use super::super::connection::{lost_connection, open_produce_socket, retire_produce_conn};
use super::super::record::{now_ms, RecordMetadata};
use super::super::sequences::{assign_sequences, rollback_sequences};
use super::super::worker::Worker;
use super::encode::encode_produce_body_async;
use super::in_flight::{InFlight, ProduceTopicIds};
use super::slots::retire_worker_nudge;
use super::topic_ids::collect_produce_topic_ids;
use crate::error::{Error, Result};
use crate::protocol::api_keys::PRODUCE;
use crate::protocol::header::encode_request_header_fields;
use bytes::BufMut;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

impl Worker {
    pub(crate) async fn fire(&mut self) -> Result<()> {
        // Flush/close call fire directly, so they must also respect the quota.
        // Existing responses remain readable while new sends are muted. Sleep
        // is cancellation-safe: shutdown aborts workers at its original budget.
        loop {
            self.purge_expired_pending().await;
            if self.pending.is_empty() {
                return Ok(());
            }
            let Some(rest) = self.throttle.remaining() else {
                break;
            };
            if !self.in_flight.is_empty() {
                if let Err(e) = self.wait_one().await {
                    self.fail_kept_inflight(clone_err(&e)).await;
                    return Err(e);
                }
                continue;
            }
            let rest = self.earliest_pending_deadline().map_or(rest, |dl| {
                rest.min(dl.saturating_duration_since(Instant::now()))
            });
            // Flush waits out the quota here, off the worker select. A broker
            // that leaves during that wait must be replaced before the quota ends.
            tokio::select! {
                biased;
                // A queued response must not complete this arm. Polling it
                // again would spin and never yield, so a later close could
                // not replace the socket before the quota ends.
                _ = self.conn.peer_left(), if !self.conn.is_closed() => {
                    self.conn.close();
                    let addr = self.conn.addr().to_string();
                    if let Ok(mut conn) = open_produce_socket(&self.shared, &addr).await {
                        if conn.produce_version() >= 0 {
                            self.conn = conn;
                        } else {
                            retire_produce_conn(&mut conn).await;
                        }
                    }
                }
                _ = tokio::time::sleep(rest) => {}
            }
        }
        self.purge_expired_pending().await;
        if self.pending.is_empty() {
            return Ok(());
        }
        if self.conn.is_closed() {
            let _retired = retire_worker_nudge(&self.shared, self.node_id, &self.id);
            let pending = self.take_all_pending();
            self.requeue_pendings(pending).await;
            while let Some(remaining) = self.in_flight.pop_front() {
                self.requeue(remaining.groups).await;
            }
            return Ok(());
        }
        if self.in_flight.is_empty() && self.conn.idle_expired(self.shared.cfg.connections_max_idle)
        {
            let addr = self.conn.addr().to_string();
            match open_produce_socket(&self.shared, &addr).await {
                Ok(c) if c.produce_version() >= 0 => {
                    retire_produce_conn(&mut self.conn).await;
                    self.conn = c;
                }
                Ok(mut c) => {
                    retire_produce_conn(&mut c).await;
                    let e = Error::Unsupported(format!(
                        "broker at {addr} does not support usable Produce v3-13"
                    ));
                    let pending = self.take_all_pending();
                    self.fail_kept_batch(pending, clone_err(&e)).await;
                    self.note_fail(e.clone());
                    return Err(e);
                }
                Err(e) => {
                    let pending = self.take_all_pending();
                    if e.is_retriable() {
                        let _retired = retire_worker_nudge(&self.shared, self.node_id, &self.id);
                        self.requeue_pendings(pending).await;
                        return Ok(());
                    }
                    self.fail_kept_batch(pending, clone_err(&e)).await;
                    self.note_fail(e.clone());
                    return Err(e);
                }
            }
        }
        let mut groups = if self.shared.sticky.is_some() {
            let batch = self.take_sticky_batch().await;
            self.grouper.group(batch)
        } else if self.has_sequenced() {
            let max_bytes = self.shared.cfg.produce_batch_bytes();
            let (shared, sent) = (&self.shared, &self.sent);
            let groups = self
                .pending
                .take_sequenced(max_bytes, |first| shared.may_send(sent, first));
            self.earliest_deadline = self.pending.earliest_deadline();
            groups
        } else {
            self.take_batch(self.shared.cfg.batch_records)
        };
        let unrouted = groups
            .iter()
            .find(|(_, partition, _)| *partition == RecordMetadata::UNKNOWN_PARTITION);
        if let Some((topic, _, _)) = unrouted {
            let e = Error::protocol(format!("produce without partition topic={topic}"));
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }
        let Some(batch_deadline) = groups
            .iter()
            .flat_map(|(_, _, records)| records)
            .map(|p| p.deadline)
            .min()
        else {
            return Ok(());
        };
        let now = now_ms();
        let version = self.conn.produce_version();
        let topic_ids = if version >= 13 {
            let identities = {
                let shared_topic = groups.first().and_then(|(topic, _, _)| {
                    let shared = groups.iter().all(|(name, _, _)| Arc::ptr_eq(name, topic));
                    shared.then(|| Arc::clone(topic))
                });
                if let Some(topic) = shared_topic {
                    let admitted_id = groups
                        .first()
                        .and_then(|(_, _, pendings)| pendings.first())
                        .and_then(|pending| pending.tag())
                        .and_then(|tag| tag.identity);
                    let id = admitted_id.or_else(|| {
                        self.shared
                            .cluster
                            .lock()
                            .topic_ids
                            .get(topic.as_ref())
                            .copied()
                            .filter(|id| *id != [0; 16])
                    });
                    match id {
                        Some(id) => Ok(ProduceTopicIds::One((topic, id))),
                        None => Err(Error::Unsupported(format!(
                            "Produce v13 missing nonzero Metadata topic ID for {topic}"
                        ))),
                    }
                } else {
                    let cluster = self.shared.cluster.lock();
                    let resolved = groups.iter().map(|(topic, _, pendings)| {
                        let admitted_id = pendings
                            .first()
                            .and_then(|pending| pending.tag())
                            .and_then(|tag| tag.identity);
                        let id = admitted_id.or_else(|| {
                            cluster
                                .topic_ids
                                .get(topic.as_ref())
                                .copied()
                                .filter(|id| *id != [0; 16])
                        });
                        (topic, id)
                    });
                    collect_produce_topic_ids(resolved)
                        .map(ProduceTopicIds::from_vec)
                        .map_err(|topic| {
                            Error::Unsupported(format!(
                                "Produce v13 missing nonzero Metadata topic ID for {topic}"
                            ))
                        })
                }
            };
            match identities {
                Ok(ids) => ids,
                // A retry elsewhere dropped the metadata, or a starting broker
                // has not reported the topic yet.
                Err(_) if self.lacks_metadata(&groups) => {
                    self.requeue(groups).await;
                    return Ok(());
                }
                Err(error) => {
                    self.fail_kept_groups(groups, clone_err(&error)).await;
                    self.note_fail(error.clone());
                    return Err(error);
                }
            }
        } else {
            ProduceTopicIds::Empty
        };
        let producer_id = self.shared.producer_id.load(Ordering::SeqCst);
        let producer_epoch = self.shared.producer_epoch.load(Ordering::SeqCst);
        let epoch_gen = self.shared.epoch_gen.load(Ordering::SeqCst);
        assign_sequences(&mut groups, &self.shared);
        if self.shared.sticky.is_none() && !self.hold_early_batches(&mut groups) {
            return Ok(());
        }

        let fault = {
            let mut g = self.shared.pre_send_fault.lock();
            match *g {
                None => None,
                Some((f, None)) => {
                    *g = None;
                    Some(f)
                }
                Some((f, Some(1))) => {
                    *g = None;
                    Some(f)
                }
                Some((f, Some(count))) => {
                    *g = Some((f, Some(count - 1)));
                    Some(f)
                }
            }
        };
        if fault == Some(PreSendFault::TxnPartition) {
            let e = Error::broker(
                crate::error::OPERATION_NOT_ATTEMPTED,
                "injected transaction partition failure",
            );
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }
        if let Err(e) = self.add_txn_partitions(&groups).await {
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }
        let transactional_id = if self.shared.in_txn.load(Ordering::SeqCst) {
            self.shared.cfg.transactional_id.as_deref()
        } else {
            None
        };

        let version = self.conn.produce_version();
        let acks = self.shared.cfg.acks;
        let timeout_ms =
            i32::try_from(self.shared.cfg.request_timeout.as_millis()).unwrap_or(i32::MAX);
        let compression = self.shared.cfg.compression;
        #[cfg(feature = "zstd")]
        self.compress_scratch
            .set_zstd_level(self.shared.cfg.zstd_level);
        #[cfg(feature = "zstd")]
        self.compress_scratch
            .set_zstd_max_batch_bytes(self.shared.cfg.max_request_size);
        self.write_buf.clear();
        self.write_buf.put_i32(0);
        let correlation = self.conn.next_correlation();

        if fault == Some(PreSendFault::Encode) {
            let e = Error::protocol("injected produce encode failure");
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }
        if let Err(e) = encode_request_header_fields(
            &mut self.write_buf,
            PRODUCE,
            version,
            correlation,
            Some(self.conn.client_id()),
        ) {
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }
        if let Err(e) = encode_produce_body_async(
            &mut self.write_buf,
            version,
            acks,
            timeout_ms,
            &mut groups,
            topic_ids.as_slice(),
            compression,
            now,
            producer_id,
            producer_epoch,
            epoch_gen,
            transactional_id,
            &mut self.compress_scratch,
            &mut self.group_scratch,
        )
        .await
        {
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }
        let size =
            match crate::protocol::buf::i32_from_usize(self.write_buf.len().saturating_sub(4)) {
                Ok(s) => s,
                Err(e) => {
                    rollback_sequences(&groups, producer_id, &self.shared.seqs);
                    self.fail_kept_groups(groups, clone_err(&e)).await;
                    self.note_fail(e.clone());
                    return Err(e);
                }
            };
        if let Err(e) = crate::protocol::buf::patch_i32(&mut self.write_buf, 0, size) {
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }

        if fault == Some(PreSendFault::Write) {
            let e = Error::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "injected socket write failure",
            ));
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }
        if fault == Some(PreSendFault::WriteRetriable) {
            let _retired = retire_worker_nudge(&self.shared, self.node_id, &self.id);
            self.requeue(groups).await;
            return Ok(());
        }
        let now_inst = Instant::now();
        if now_inst >= batch_deadline {
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, Error::Timeout).await;
            return Ok(());
        }
        let write_timeout = self
            .shared
            .cfg
            .request_timeout
            .min(batch_deadline.saturating_duration_since(now_inst));
        if let Err(e) = self
            .conn
            .write_all_timeout(&self.write_buf, write_timeout)
            .await
        {
            if lost_connection(&e) {
                let _retired = retire_worker_nudge(&self.shared, self.node_id, &self.id);
                self.requeue(groups).await;
                while let Some(remaining) = self.in_flight.pop_front() {
                    self.requeue(remaining.groups).await;
                }
                let pending = self.take_all_pending();
                self.requeue_pendings(pending).await;
                return Ok(());
            }
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }

        if acks == 0 {
            complete_acks0(&self.shared, groups, &mut self.ack_tracker);
            return Ok(());
        }
        self.in_flight.push_back(InFlight {
            correlation,
            version,
            topic_ids,
            groups,
            deadline: batch_deadline.min(Instant::now() + self.shared.cfg.request_timeout),
        });
        Ok(())
    }

    /// Settle every queued record after the socket stopped being readable.
    ///
    /// A retriable failure moves the records to a new worker in send order.
    /// Any other failure ends the requests already on the wire.
    pub(crate) async fn connection_failed(&mut self, error: Error) -> Result<()> {
        if !lost_connection(&error) {
            self.fail_kept_inflight(clone_err(&error)).await;
            return Err(error);
        }
        let _retired = retire_worker_nudge(&self.shared, self.node_id, &self.id);
        while let Some(sent) = self.in_flight.pop_front() {
            self.requeue(sent.groups).await;
        }
        let pending = self.take_all_pending();
        self.requeue_pendings(pending).await;
        Ok(())
    }
}
