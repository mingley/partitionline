//! Sending one Produce request.

use super::super::complete::complete_acks0;
use super::super::config::PreSendFault;
use super::super::connection::{lost_connection, open_produce_socket, retire_produce_conn};
use super::super::pending::Pending;
use super::super::record::{now_ms, RecordMetadata};
use super::super::sequences::{assign_sequences, rollback_sequences};
use super::super::shared::Shared;
use super::super::worker::Worker;
use super::encode::ProduceEncoding;
use super::grouping::ProduceGroups;
use super::slots::retire_worker_nudge;
use super::topic_ids::collect_produce_topic_ids;
use super::{in_flight::InFlight, topic_ids::ProduceTopicIds};
use crate::error::{Error, Result};
use crate::protocol::api_keys::PRODUCE;
use crate::protocol::buf;
use crate::protocol::header::encode_request_header_fields;
use bytes::BufMut;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

/// The producer id and epoch that one request is sent with.
struct Identity {
    producer_id: i64,
    epoch: i16,
    epoch_gen: u64,
}

impl Worker {
    /// Send the next request from the queue.
    pub(crate) async fn fire(&mut self) -> Result<()> {
        self.wait_out_throttle().await?;
        self.purge_expired_pending();
        if self.pending.is_empty() {
            return Ok(());
        }
        if self.conn.is_closed() {
            self.hand_over(None);
            return Ok(());
        }
        if !self.replace_idle_connection().await? {
            return Ok(());
        }
        let mut groups = self.next_request().await;
        let unrouted = groups
            .iter()
            .find(|(_, partition, _)| *partition == RecordMetadata::UNKNOWN_PARTITION);
        if let Some((topic, _, _)) = unrouted {
            let error = Error::protocol(format!("produce without partition topic={topic}"));
            return self.reject_request(groups, error);
        }
        let records = groups.iter().flat_map(|(_, _, records)| records);
        let Some(batch_deadline) = records.map(|record| record.deadline).min() else {
            return Ok(());
        };
        let now = now_ms();
        let topic_ids = match self.request_topic_ids(&groups) {
            Ok(ids) => ids,
            // A retry elsewhere dropped the metadata, or a starting broker
            // has not reported the topic yet.
            Err(_) if self.lacks_metadata(&groups) => {
                self.requeue_request(groups);
                return Ok(());
            }
            Err(error) => return self.reject_request(groups, error),
        };
        let identity = Identity {
            producer_id: self.shared.producer_id.load(Ordering::SeqCst),
            epoch: self.shared.producer_epoch.load(Ordering::SeqCst),
            epoch_gen: self.shared.epoch_gen.load(Ordering::SeqCst),
        };
        assign_sequences(&mut groups, &self.shared);
        if self.shared.sticky.is_none() && !self.hold_early_batches(&mut groups) {
            return Ok(());
        }

        let fault = self.shared.take_pre_send_fault();
        let encoded = self
            .encode_request(&mut groups, &topic_ids, &identity, now, fault)
            .await;
        let correlation = match encoded {
            Ok(correlation) => correlation,
            Err(error) => {
                rollback_sequences(&groups, identity.producer_id, &self.shared.seqs);
                return self.reject_request(groups, error);
            }
        };
        if fault == Some(PreSendFault::WriteRetriable) {
            let _retired = retire_worker_nudge(&self.shared, self.node_id, &self.id);
            self.requeue_request(groups);
            return Ok(());
        }

        let time_left = batch_deadline.saturating_duration_since(Instant::now());
        if time_left.is_zero() {
            rollback_sequences(&groups, identity.producer_id, &self.shared.seqs);
            self.fail_request(groups, &Error::Timeout);
            return Ok(());
        }
        let write_timeout = self.shared.cfg.request_timeout.min(time_left);
        let written = self.conn.write_all_timeout(&self.write_buf, write_timeout);
        if let Err(error) = written.await {
            if lost_connection(&error) {
                self.hand_over(Some(groups));
                return Ok(());
            }
            rollback_sequences(&groups, identity.producer_id, &self.shared.seqs);
            return self.reject_request(groups, error);
        }

        if self.shared.cfg.acks == 0 {
            complete_acks0(&self.shared, groups, &mut self.ack_tracker);
            return Ok(());
        }
        self.in_flight.push_back(InFlight {
            correlation,
            version: self.conn.produce_version(),
            topic_ids,
            groups,
            deadline: batch_deadline.min(Instant::now() + self.shared.cfg.request_timeout),
        });
        Ok(())
    }

    /// Wait until the broker's quota allows a request.
    ///
    /// Responses are still read meanwhile. Flush and close call
    /// [`fire`](Self::fire) directly, so the quota applies to them as well.
    async fn wait_out_throttle(&mut self) -> Result<()> {
        loop {
            self.purge_expired_pending();
            if self.pending.is_empty() {
                return Ok(());
            }
            let Some(rest) = self.throttle.remaining() else {
                return Ok(());
            };
            if !self.in_flight.is_empty() {
                if let Err(error) = self.wait_one().await {
                    self.fail_in_flight(&error);
                    return Err(error);
                }
                continue;
            }
            let rest = self.earliest_pending_deadline().map_or(rest, |due| {
                rest.min(due.saturating_duration_since(Instant::now()))
            });
            tokio::select! {
                biased;
                // A queued response must not complete this arm. Polling it
                // again would spin and never yield, so a later close could
                // not replace the socket before the quota ends.
                _ = self.conn.peer_left(), if !self.conn.is_closed() => {
                    self.replace_left_connection().await;
                }
                _ = tokio::time::sleep(rest) => {}
            }
        }
    }

    /// Reconnect after the broker closed a connection with nothing in flight.
    pub(crate) async fn replace_left_connection(&mut self) {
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

    /// Reconnect when the connection was idle for too long.
    ///
    /// Returns false when that failed and the records went back to the queue.
    async fn replace_idle_connection(&mut self) -> Result<bool> {
        if !self.in_flight.is_empty()
            || !self.conn.idle_expired(self.shared.cfg.connections_max_idle)
        {
            return Ok(true);
        }
        let addr = self.conn.addr().to_string();
        let error = match open_produce_socket(&self.shared, &addr).await {
            Ok(conn) if conn.produce_version() >= 0 => {
                retire_produce_conn(&mut self.conn).await;
                self.conn = conn;
                return Ok(true);
            }
            Ok(mut conn) => {
                retire_produce_conn(&mut conn).await;
                Error::Unsupported(format!(
                    "broker at {addr} does not support usable Produce v3-13"
                ))
            }
            Err(error) if error.is_retriable() => {
                self.hand_over(None);
                return Ok(false);
            }
            Err(error) => error,
        };
        let pending = self.take_all_pending();
        self.fail_batch(pending, &error);
        self.note_fail(error.clone());
        Err(error)
    }

    /// Take the records of the next request.
    async fn next_request(&mut self) -> ProduceGroups {
        if self.shared.sticky.is_some() {
            let batch = self.take_sticky_batch().await;
            return self.grouper.group(batch);
        }
        if !self.has_sequenced() {
            return self.take_batch(self.shared.cfg.batch_records);
        }
        let max_bytes = self.shared.cfg.produce_batch_bytes();
        let (shared, sent) = (&self.shared, &self.sent);
        let groups = self
            .pending
            .take_sequenced(max_bytes, |first| shared.may_send(sent, first));
        self.earliest_deadline = self.pending.earliest_deadline();
        groups
    }

    /// The topic ids that Produce v13 and later send instead of names.
    fn request_topic_ids(&self, groups: &ProduceGroups) -> Result<ProduceTopicIds> {
        if self.conn.produce_version() < 13 {
            return Ok(ProduceTopicIds::Empty);
        }
        let missing = |topic: &str| {
            Error::Unsupported(format!(
                "Produce v13 missing nonzero Metadata topic ID for {topic}"
            ))
        };
        let Some((topic, _, records)) = groups.first() else {
            return Ok(ProduceTopicIds::Empty);
        };
        if groups.iter().all(|(name, _, _)| Arc::ptr_eq(name, topic)) {
            let id = self
                .shared
                .topic_id(topic, records)
                .ok_or_else(|| missing(topic))?;
            return Ok(ProduceTopicIds::One((Arc::clone(topic), id)));
        }
        let ids = groups
            .iter()
            .map(|(topic, _, records)| (topic, self.shared.topic_id(topic, records)));
        collect_produce_topic_ids(ids).map_err(|topic| missing(&topic))
    }

    /// Write the whole request into `write_buf` and return its correlation id.
    async fn encode_request(
        &mut self,
        groups: &mut ProduceGroups,
        topic_ids: &ProduceTopicIds,
        identity: &Identity,
        now: i64,
        fault: Option<PreSendFault>,
    ) -> Result<i32> {
        if fault == Some(PreSendFault::TxnPartition) {
            return Err(Error::broker(
                crate::error::OPERATION_NOT_ATTEMPTED,
                "injected transaction partition failure",
            ));
        }
        self.add_txn_partitions(groups).await?;
        let cfg = &self.shared.cfg;
        let transactional_id = cfg
            .transactional_id
            .as_deref()
            .filter(|_| self.shared.in_txn.load(Ordering::SeqCst));
        #[cfg(feature = "zstd")]
        {
            self.compress_scratch.set_zstd_level(cfg.zstd_level);
            self.compress_scratch
                .set_zstd_max_batch_bytes(cfg.max_request_size);
        }
        let version = self.conn.produce_version();
        let correlation = self.conn.next_correlation();
        self.write_buf.clear();
        self.write_buf.put_i32(0);
        if fault == Some(PreSendFault::Encode) {
            return Err(Error::protocol("injected produce encode failure"));
        }
        encode_request_header_fields(
            &mut self.write_buf,
            PRODUCE,
            version,
            correlation,
            Some(self.conn.client_id()),
        )?;
        let encoding = ProduceEncoding {
            version,
            acks: cfg.acks,
            timeout_ms: i32::try_from(cfg.request_timeout.as_millis()).unwrap_or(i32::MAX),
            compression: cfg.compression,
            now,
            producer_id: identity.producer_id,
            producer_epoch: identity.epoch,
            epoch_gen: identity.epoch_gen,
            transactional_id,
        };
        encoding
            .encode(
                &mut self.write_buf,
                groups,
                topic_ids,
                &mut self.compress_scratch,
                &mut self.group_scratch,
            )
            .await?;
        let size = buf::i32_from_usize(self.write_buf.len().saturating_sub(4))?;
        buf::patch_i32(&mut self.write_buf, 0, size)?;
        if fault == Some(PreSendFault::Write) {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "injected socket write failure",
            )));
        }
        Ok(correlation)
    }

    /// Fail a request that could not be sent.
    fn reject_request(&mut self, groups: ProduceGroups, error: Error) -> Result<()> {
        self.fail_request(groups, &error);
        self.note_fail(error.clone());
        Err(error)
    }

    /// Retire this worker and give all its records to the next one.
    fn hand_over(&mut self, unsent: Option<ProduceGroups>) {
        let _retired = retire_worker_nudge(&self.shared, self.node_id, &self.id);
        self.requeue_all(unsent);
    }

    /// Settle every queued record after the socket stopped being readable.
    ///
    /// A retriable failure moves the records to a new worker in send order.
    /// Any other failure ends the requests already on the wire.
    pub(crate) fn connection_failed(&mut self, error: Error) -> Result<()> {
        if !lost_connection(&error) {
            self.fail_in_flight(&error);
            return Err(error);
        }
        self.hand_over(None);
        Ok(())
    }
}

impl Shared {
    /// The id these records were routed with, or else the one in the metadata.
    fn topic_id(&self, topic: &str, records: &[Pending]) -> Option<[u8; 16]> {
        let routed = records.first().and_then(Pending::tag);
        routed.and_then(|tag| tag.identity).or_else(|| {
            let cluster = self.cluster.lock();
            let id = cluster.topic_ids.get(topic).copied();
            id.filter(|id| *id != [0; 16])
        })
    }

    /// The fault a test injected for the next request.
    fn take_pre_send_fault(&self) -> Option<PreSendFault> {
        let mut injected = self.pre_send_fault.lock();
        let (fault, count) = (*injected)?;
        *injected = match count {
            Some(count) if count > 1 => Some((fault, Some(count - 1))),
            _ => None,
        };
        Some(fault)
    }
}
