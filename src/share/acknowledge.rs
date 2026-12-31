//! Acknowledging records.

use super::ack_batches::{
    acknowledgement_batches_with, clear_indexed_ack_batches, drop_empty_ack_partitions,
    group_acks_from_acquisitions, index_ack_partition_slots, index_sent_ack_batches,
    single_leader_node, AckPartition,
};
use super::acquisition::{
    count_covered_acquisitions, drop_covered_acquisitions, reject_stale_share_acks,
    renew_covered_acquisitions,
};
use super::connection::ShareNodeConnection;
use super::leader_plan::{
    remember_share_leader_patch, share_leader_moved, share_leader_patch, share_node_addresses,
};
use super::record::ShareRecord;
use super::topics::{index_share_topic_ids, share_topic_from_index};
use super::types::AcknowledgeType;
use super::versions::{share_ack_ownership_lost, share_ack_retriable, share_session_reset};
use super::{reject_java_acknowledge_before_poll, ShareGroup};
use crate::error;
use crate::error::{Error, Result};
use crate::protocol::api_keys::SHARE_ACKNOWLEDGE;
use crate::protocol::share::{
    decode_share_acknowledge_topics_response_with_lock_timeout, encode_one_share_acknowledge,
    encode_share_acknowledge_topics, AcknowledgementBatch, ShareAckTopic, ACK_RENEW,
};
use bytes::{Bytes, BytesMut};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct PreparedShareAck {
    node: i32,
    version: i16,
    topics: Vec<ShareAckTopic>,
    sent: Option<Result<Bytes>>,
}

struct ShareAckFlight {
    index: usize,
    peer: ShareNodeConnection,
    sent: Result<Bytes>,
}

impl ShareGroup {
    /// Acknowledge records as successfully processed (`ACCEPT`).
    ///
    /// Java `ShareConsumer.acknowledge(ConsumerRecord, AcknowledgeType.ACCEPT)`.
    /// Called before [`Self::poll`] is Java `IllegalStateException`
    /// (`Acknowledge called before poll.`).
    pub async fn accept(&mut self, recs: &[ShareRecord]) -> Result<()> {
        self.acknowledge(recs, AcknowledgeType::Accept).await
    }

    /// Return records to the share (`RELEASE`).
    ///
    /// Java `ShareConsumer.acknowledge(ConsumerRecord, AcknowledgeType.RELEASE)`.
    /// Called before [`Self::poll`] is the same Java `IllegalStateException`
    /// as [`Self::acknowledge`].
    pub async fn release(&mut self, recs: &[ShareRecord]) -> Result<()> {
        self.acknowledge(recs, AcknowledgeType::Release).await
    }

    /// Reject records (`REJECT`, KIP-932).
    ///
    /// Java `ShareConsumer.acknowledge(ConsumerRecord, AcknowledgeType.REJECT)`.
    /// Called before [`Self::poll`] is the same Java `IllegalStateException`
    /// as [`Self::acknowledge`].
    pub async fn reject(&mut self, recs: &[ShareRecord]) -> Result<()> {
        self.acknowledge(recs, AcknowledgeType::Reject).await
    }

    /// Java `ShareConsumer.acknowledge(ConsumerRecord, AcknowledgeType)`.
    ///
    /// Called before [`Self::poll`] is Java `IllegalStateException`
    /// (`Acknowledge called before poll.`).
    pub async fn acknowledge(&mut self, recs: &[ShareRecord], ack: AcknowledgeType) -> Result<()> {
        self.send_acknowledgements(recs, ack.id()).await
    }

    /// Extend the locks of acquired records without accepting/releasing them.
    /// Older peers return Unsupported before an acknowledgement is emitted.
    pub async fn renew(&mut self, recs: &[ShareRecord]) -> Result<()> {
        self.acknowledge(recs, AcknowledgeType::Renew).await
    }

    fn reclaim_ack_types(&mut self, topics: Vec<crate::protocol::share::ShareAckTopic>) {
        for topic in topics {
            for (_, batches) in topic.partitions {
                for batch in batches {
                    if batch.types.capacity() > 0 {
                        self.spare_ack_types.push(batch.types);
                    }
                }
            }
        }
    }

    async fn send_acknowledgements(&mut self, recs: &[ShareRecord], ack: i8) -> Result<()> {
        if self.consumer.take_wakeup() {
            return Err(Error::Wakeup);
        }
        self.adopt_share_member_id();
        if recs.is_empty() {
            return Ok(());
        }
        if self.share_epochs.is_empty() {
            return Err(reject_java_acknowledge_before_poll());
        }
        self.refresh_share_topic_ids();
        self.prune_expired_acquisitions().await;
        reject_stale_share_acks(&self.acquisitions, recs)?;
        let mut partitions = std::mem::take(&mut self.ack_partitions);
        acknowledgement_batches_with(
            recs,
            ack,
            &mut self.ack_offsets,
            &mut self.ack_pairs,
            &mut self.ack_topic,
            &mut self.spare_ack_types,
            &mut partitions,
            &mut self.spare_ack_batches,
        );
        let deadline = Instant::now() + self.cfg.request_timeout;
        let mut attempt = 0u32;
        let result = loop {
            match self
                .acknowledge_leaders(&mut partitions, ack, deadline)
                .await
            {
                Ok(()) => break Ok(()),
                Err(error) if share_ack_retriable(&error) && !partitions.is_empty() => {
                    if Instant::now() >= deadline {
                        break Err(Error::Timeout);
                    }
                    if let Err(error) = self.sleep_share_retry(attempt, deadline).await {
                        break Err(error);
                    }
                    attempt = attempt.saturating_add(1);
                    if Instant::now() >= deadline {
                        break Err(Error::Timeout);
                    }
                }
                Err(error) => break Err(error),
            }
        };
        self.park_ack_partitions(partitions);
        result
    }

    fn park_ack_partitions(&mut self, mut partitions: Vec<AckPartition>) {
        partitions.clear();
        if partitions.capacity() >= self.ack_partitions.capacity() {
            self.ack_partitions = partitions;
        }
    }

    fn park_ack_batches(&mut self, mut batches: Vec<AcknowledgementBatch>) {
        batches.clear();
        if batches.capacity() > 0 {
            self.spare_ack_batches.push(batches);
        }
    }

    async fn acknowledge_single_leader(
        &mut self,
        node: i32,
        partitions: &mut Vec<AckPartition>,
        ack: i8,
        deadline: Instant,
    ) -> Result<()> {
        if deadline.saturating_duration_since(Instant::now()).is_zero() {
            return Err(Error::Timeout);
        }
        let Some((topic_name, partition, _)) = partitions.first() else {
            return Ok(());
        };
        let topic_name = Arc::clone(topic_name);
        let partition = *partition;
        let version = self
            .node_share_version_until(node, SHARE_ACKNOWLEDGE, deadline, None)
            .await?;
        if ack == ACK_RENEW && version < 2 {
            return Err(Error::Unsupported(format!(
                "share broker {node} does not support Renew"
            )));
        }
        let epoch = self.session_epoch(node);
        if epoch <= 0 {
            return Err(Error::broker(
                error::SHARE_SESSION_NOT_FOUND,
                "ShareAcknowledge requires a poll on the current leader",
            ));
        }
        let topic_id = self
            .topic_ids
            .get(topic_name.as_ref())
            .copied()
            .filter(|id| *id != [0; 16])
            .ok_or_else(|| Error::protocol(format!("missing share topic id for {topic_name}")))?;
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let batches = partitions
            .first()
            .map(|part| part.2.as_slice())
            .unwrap_or(&[]);
        let mut encoded = BytesMut::new();
        encode_one_share_acknowledge(
            &mut encoded,
            version,
            &self.group_id,
            &self.member_id,
            epoch,
            &topic_id,
            partition,
            batches,
        )?;
        let payload = encoded.freeze();
        let Some(mut peer) = self.share_conns.remove(&node) else {
            self.reset_node_session(node).await;
            return Err(Error::protocol("missing share connection"));
        };
        let sent = peer
            .conn
            .roundtrip(
                SHARE_ACKNOWLEDGE,
                version,
                |buf| {
                    buf.extend_from_slice(&payload);
                    Ok(())
                },
                timeout,
            )
            .await;
        let _ = self.share_conns.insert(node, peer);
        let mut body = match sent {
            Ok(body) => body,
            Err(error) => {
                self.reset_node_session(node).await;
                return Err(error);
            }
        };
        let (code, responses, endpoints, _, _, lock_timeout) =
            match decode_share_acknowledge_topics_response_with_lock_timeout(&mut body, version) {
                Ok(reply) => reply,
                Err(error) => {
                    self.reset_node_session(node).await;
                    return Err(error);
                }
            };
        self.consumer.apply_node_endpoints(&endpoints).await;
        if !body.is_empty() {
            self.reset_node_session(node).await;
            return Err(Error::protocol("trailing ShareAcknowledge response bytes"));
        }
        if code != 0 {
            let error = Error::broker(code, "ShareAcknowledge");
            if share_session_reset(&error) {
                self.reset_node_session(node).await;
            } else {
                self.advance_node_epoch(node);
            }
            return Err(error);
        }
        let response = responses.first();
        let part = response.and_then(|topic| topic.partitions.first());
        if response.is_none_or(|topic| topic.topic_id != topic_id)
            || part.is_none_or(|part| part.partition != partition)
            || responses.len() != 1
            || response.is_some_and(|topic| topic.partitions.len() != 1)
        {
            return Err(Error::protocol(
                "unrequested or duplicate ShareAcknowledge partition response",
            ));
        }
        let Some(part) = part else {
            return Err(Error::protocol(
                "ShareAcknowledge omitted a requested partition outcome",
            ));
        };
        self.advance_node_epoch(node);
        if version >= 2 && lock_timeout > 0 {
            self.acquisition_lock_timeout_ms = Some(lock_timeout);
        }
        let topic_names = index_share_topic_ids(&self.topic_ids);
        let name = share_topic_from_index(&topic_names, topic_id)?;
        if part.error_code != 0 && !name.is_empty() && share_leader_moved(part.error_code) {
            let patched = self.consumer.apply_share_leader(
                &name,
                part.partition,
                part.current_leader_id,
                part.current_leader_epoch,
            );
            if let Some(patch) = share_leader_patch(
                patched,
                &name,
                part.partition,
                part.error_code,
                part.current_leader_id,
                part.current_leader_epoch,
            ) {
                remember_share_leader_patch(
                    &mut self.leader_patches,
                    &mut self.leader_patch_slots,
                    patch,
                );
            }
        }
        let sent_batches = partitions
            .first()
            .map(|item| item.2.as_slice())
            .unwrap_or(&[]);
        if part.error_code == 0 {
            let count = if let Some(parts) = self.acquisitions.get(name.as_ref()) {
                count_covered_acquisitions(parts, part.partition, sent_batches)
            } else {
                0
            };
            if ack == ACK_RENEW {
                if lock_timeout <= 0 {
                    return Err(Error::protocol(
                        "non-positive Renew acquisition lock timeout",
                    ));
                }
                let expiry = Instant::now().checked_add(Duration::from_millis(
                    u64::try_from(lock_timeout).unwrap_or(0),
                ));
                if let Some(parts) = self.acquisitions.get_mut(name.as_ref()) {
                    renew_covered_acquisitions(parts, part.partition, sent_batches, expiry);
                }
            } else {
                let empty = if let Some(parts) = self.acquisitions.get_mut(name.as_ref()) {
                    drop_covered_acquisitions(parts, part.partition, sent_batches);
                    parts.is_empty()
                } else {
                    false
                };
                if empty {
                    let _ = self.acquisitions.remove(name.as_ref());
                }
                self.records_acknowledged = self
                    .records_acknowledged
                    .saturating_add(u64::try_from(count).unwrap_or(u64::MAX));
            }
            let mut batches = partitions
                .first_mut()
                .map(|item| std::mem::take(&mut item.2))
                .unwrap_or_default();
            for batch in batches.drain(..) {
                if batch.types.capacity() > 0 {
                    self.spare_ack_types.push(batch.types);
                }
            }
            self.park_ack_batches(batches);
            partitions.clear();
            Ok(())
        } else {
            if part.error_code == error::INVALID_RECORD_STATE
                || share_ack_ownership_lost(part.error_code)
            {
                let empty = if let Some(parts) = self.acquisitions.get_mut(name.as_ref()) {
                    drop_covered_acquisitions(parts, part.partition, sent_batches);
                    parts.is_empty()
                } else {
                    false
                };
                if empty {
                    let _ = self.acquisitions.remove(name.as_ref());
                }
            }
            let error = Error::broker(
                part.error_code,
                format!("ShareAcknowledge {name}-{}", part.partition),
            );
            if part.error_code == error::SHARE_SESSION_NOT_FOUND
                || part.error_code == error::INVALID_SHARE_SESSION_EPOCH
            {
                self.reset_node_session(node).await;
            }
            Err(error)
        }
    }

    async fn acknowledge_leaders(
        &mut self,
        partitions: &mut Vec<AckPartition>,
        ack: i8,
        deadline: Instant,
    ) -> Result<()> {
        if let Some(node) = single_leader_node(&self.acquisitions, partitions) {
            return self
                .acknowledge_single_leader(node, partitions, ack, deadline)
                .await;
        }
        let nodes = {
            let grouped = group_acks_from_acquisitions(&self.acquisitions, partitions)?;
            // A split across brokers replaces the retry list with the batches
            // that are sent. One broker already matches that list, so those
            // batches move into the request without a second copy.
            let one_leader = grouped.len() == 1;
            let nodes: Vec<_> = grouped.into_iter().collect();
            if !one_leader {
                *partitions = nodes
                    .iter()
                    .flat_map(|(_, parts)| parts.iter().cloned())
                    .collect();
            }
            nodes
        };
        if nodes.len() > 1 {
            return self
                .acknowledge_leaders_together(nodes, partitions, ack, deadline)
                .await;
        }
        let mut first_error = None;
        for (node, node_tps) in nodes {
            if deadline.saturating_duration_since(Instant::now()).is_zero() {
                // Brokers already acknowledged stay acknowledged. The ones not
                // sent remain in `partitions` for the caller.
                return Err(Error::Timeout);
            }
            let version = self
                .node_share_version_until(node, SHARE_ACKNOWLEDGE, deadline, None)
                .await?;
            if ack == ACK_RENEW && version < 2 {
                return Err(Error::Unsupported(format!(
                    "share broker {node} does not support Renew"
                )));
            }
            let epoch = self.session_epoch(node);
            if epoch <= 0 {
                return Err(Error::broker(
                    error::SHARE_SESSION_NOT_FOUND,
                    "ShareAcknowledge requires a poll on the current leader",
                ));
            }
            let topics = self.share_ack_topics(node_tps)?;
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return Err(Error::Timeout);
            }
            let Some(mut peer) = self.share_conns.remove(&node) else {
                self.reset_node_session(node).await;
                return Err(Error::protocol("missing share connection"));
            };
            let mut encoded = BytesMut::new();
            if let Err(error) = encode_share_acknowledge_topics(
                &mut encoded,
                version,
                &self.group_id,
                &self.member_id,
                epoch,
                &topics,
            ) {
                let _ = self.share_conns.insert(node, peer);
                return Err(error);
            }
            let payload = encoded.freeze();
            let sent = peer
                .conn
                .roundtrip(
                    SHARE_ACKNOWLEDGE,
                    version,
                    |buf| {
                        buf.extend_from_slice(&payload);
                        Ok(())
                    },
                    timeout,
                )
                .await;
            let _ = self.share_conns.insert(node, peer);
            self.apply_share_ack_reply(
                node,
                version,
                ack,
                topics,
                partitions,
                &mut first_error,
                sent,
                false,
            )
            .await?;
        }
        first_error.map_or(Ok(()), Err)
    }

    fn share_ack_topics(&self, node_tps: Vec<AckPartition>) -> Result<Vec<ShareAckTopic>> {
        let mut resolved = Vec::with_capacity(node_tps.len());
        for (topic, part, batches) in node_tps {
            let topic_id = self
                .topic_ids
                .get(topic.as_ref())
                .copied()
                .filter(|id| *id != [0; 16])
                .ok_or_else(|| Error::protocol(format!("missing share topic id for {topic}")))?;
            resolved.push((topic_id, part, batches));
        }
        Ok(group_share_ack_topics(resolved))
    }

    /// Acknowledge every leader within one remaining budget.
    ///
    /// The requests leave together. Replies are applied in leader order, and
    /// a failure on one leader still records an acknowledgement another
    /// leader already accepted.
    async fn acknowledge_leaders_together(
        &mut self,
        nodes: Vec<(i32, Vec<AckPartition>)>,
        partitions: &mut Vec<AckPartition>,
        ack: i8,
        deadline: Instant,
    ) -> Result<()> {
        let ids: Vec<i32> = nodes.iter().map(|(node, _)| *node).collect();
        let leaders = share_node_addresses(&ids, &self.assigned, |topic, part| {
            self.consumer.leader_of(topic, part).ok()
        });
        self.warm_share_leaders(&ids, deadline).await;
        let mut flights = tokio::task::JoinSet::new();
        let mut ready = Vec::new();
        let mut rpc_timeout = None;
        for (node, node_tps) in nodes {
            if deadline.saturating_duration_since(Instant::now()).is_zero() {
                return self
                    .finish_share_ack_flights(
                        &mut flights,
                        &mut ready,
                        partitions,
                        ack,
                        Some(Error::Timeout),
                    )
                    .await;
            }
            let version = match self
                .node_share_version_until(node, SHARE_ACKNOWLEDGE, deadline, Some(&leaders))
                .await
            {
                Ok(version) => version,
                Err(error) => {
                    return self
                        .finish_share_ack_flights(
                            &mut flights,
                            &mut ready,
                            partitions,
                            ack,
                            Some(error),
                        )
                        .await;
                }
            };
            if ack == ACK_RENEW && version < 2 {
                return self
                    .finish_share_ack_flights(
                        &mut flights,
                        &mut ready,
                        partitions,
                        ack,
                        Some(Error::Unsupported(format!(
                            "share broker {node} does not support Renew"
                        ))),
                    )
                    .await;
            }
            let epoch = self.session_epoch(node);
            if epoch <= 0 {
                return self
                    .finish_share_ack_flights(
                        &mut flights,
                        &mut ready,
                        partitions,
                        ack,
                        Some(Error::broker(
                            error::SHARE_SESSION_NOT_FOUND,
                            "ShareAcknowledge requires a poll on the current leader",
                        )),
                    )
                    .await;
            }
            let topics = match self.share_ack_topics(node_tps) {
                Ok(topics) => topics,
                Err(error) => {
                    return self
                        .finish_share_ack_flights(
                            &mut flights,
                            &mut ready,
                            partitions,
                            ack,
                            Some(error),
                        )
                        .await;
                }
            };
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return self
                    .finish_share_ack_flights(
                        &mut flights,
                        &mut ready,
                        partitions,
                        ack,
                        Some(Error::Timeout),
                    )
                    .await;
            }
            let Some(peer) = self.share_conns.remove(&node) else {
                self.reset_node_session(node).await;
                return self
                    .finish_share_ack_flights(
                        &mut flights,
                        &mut ready,
                        partitions,
                        ack,
                        Some(Error::protocol("missing share connection")),
                    )
                    .await;
            };
            let mut body = BytesMut::new();
            if let Err(error) = encode_share_acknowledge_topics(
                &mut body,
                version,
                &self.group_id,
                &self.member_id,
                epoch,
                &topics,
            ) {
                let _ = self.share_conns.insert(node, peer);
                return self
                    .finish_share_ack_flights(
                        &mut flights,
                        &mut ready,
                        partitions,
                        ack,
                        Some(error),
                    )
                    .await;
            }
            let payload = body.freeze();
            let timeout = *rpc_timeout.get_or_insert(timeout);
            let index = ready.len();
            ready.push(PreparedShareAck {
                node,
                version,
                topics,
                sent: None,
            });
            let _ = flights.spawn(async move {
                let mut peer = peer;
                let sent = peer
                    .conn
                    .roundtrip(
                        SHARE_ACKNOWLEDGE,
                        version,
                        |buf| {
                            buf.extend_from_slice(&payload);
                            Ok(())
                        },
                        timeout,
                    )
                    .await;
                ShareAckFlight { index, peer, sent }
            });
        }
        self.finish_share_ack_flights(&mut flights, &mut ready, partitions, ack, None)
            .await
    }

    async fn finish_share_ack_flights(
        &mut self,
        flights: &mut tokio::task::JoinSet<ShareAckFlight>,
        ready: &mut Vec<PreparedShareAck>,
        partitions: &mut Vec<AckPartition>,
        ack: i8,
        prep_error: Option<Error>,
    ) -> Result<()> {
        let mut join_error = None;
        while let Some(joined) = flights.join_next().await {
            match joined {
                Ok(flight) => {
                    let node = ready.get(flight.index).map(|slot| slot.node);
                    if let Some(node) = node {
                        let _ = self.share_conns.insert(node, flight.peer);
                    }
                    if let Some(slot) = ready.get_mut(flight.index) {
                        slot.sent = Some(flight.sent);
                    }
                }
                Err(_) => {
                    join_error = Some(Error::protocol("share acknowledge task"));
                }
            }
        }
        let mut first_error = None;
        let mut hard = None;
        for slot in ready.drain(..) {
            let Some(sent) = slot.sent else {
                continue;
            };
            if let Err(error) = self
                .apply_share_ack_reply(
                    slot.node,
                    slot.version,
                    ack,
                    slot.topics,
                    partitions,
                    &mut first_error,
                    sent,
                    false,
                )
                .await
            {
                if hard.is_none() {
                    hard = Some(error);
                }
            }
        }
        if let Some(error) = hard {
            return Err(error);
        }
        if let Some(error) = prep_error {
            return Err(error);
        }
        if let Some(error) = join_error {
            return Err(error);
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Apply one ShareAcknowledge reply.
    ///
    /// Transport and top-level failures return immediately. Partition errors
    /// stay in `first_error` so a later partition can still record its outcome.
    #[expect(
        clippy::too_many_arguments,
        reason = "ShareAcknowledge apply keeps the leader, versions, batches, and reply together"
    )]
    async fn apply_share_ack_reply(
        &mut self,
        node: i32,
        version: i16,
        ack: i8,
        topics: Vec<ShareAckTopic>,
        partitions: &mut Vec<AckPartition>,
        first_error: &mut Option<Error>,
        sent: Result<Bytes>,
        encode_failed: bool,
    ) -> Result<()> {
        if encode_failed {
            return match sent {
                Err(error) => Err(error),
                Ok(_) => Err(Error::protocol("share acknowledge encode")),
            };
        }
        let mut body = match sent {
            Ok(body) => body,
            Err(error) => {
                self.reset_node_session(node).await;
                return Err(error);
            }
        };
        let (code, responses, endpoints, _, _, lock_timeout) =
            match decode_share_acknowledge_topics_response_with_lock_timeout(&mut body, version) {
                Ok(reply) => reply,
                Err(error) => {
                    self.reset_node_session(node).await;
                    return Err(error);
                }
            };
        self.consumer.apply_node_endpoints(&endpoints).await;
        if !body.is_empty() {
            self.reset_node_session(node).await;
            return Err(Error::protocol("trailing ShareAcknowledge response bytes"));
        }
        if code != 0 {
            let error = Error::broker(code, "ShareAcknowledge");
            if share_session_reset(&error) {
                self.reset_node_session(node).await;
            } else {
                self.advance_node_epoch(node);
            }
            return Err(error);
        }
        let expected = share_ack_expected(&topics);
        let mut seen = HashSet::new();
        for topic in &responses {
            for part in &topic.partitions {
                if !expected.contains(&(topic.topic_id, part.partition))
                    || !seen.insert((topic.topic_id, part.partition))
                {
                    return Err(Error::protocol(
                        "unrequested or duplicate ShareAcknowledge partition response",
                    ));
                }
            }
        }
        // Every accepted response partition was inserted only when it was
        // requested, so the sets match exactly when their lengths match.
        if seen.len() != expected.len() {
            return Err(Error::protocol(
                "ShareAcknowledge omitted a requested partition outcome",
            ));
        }
        let sent_batches = index_sent_ack_batches(&topics);
        let slots = index_ack_partition_slots(partitions);
        let mut cleared = false;
        self.advance_node_epoch(node);
        if version >= 2 && lock_timeout > 0 {
            self.acquisition_lock_timeout_ms = Some(lock_timeout);
        }
        let topic_names = index_share_topic_ids(&self.topic_ids);
        for topic in responses {
            let name = match share_topic_from_index(&topic_names, topic.topic_id) {
                Ok(name) => name,
                Err(error) => {
                    drop_empty_ack_partitions(partitions, cleared);
                    return Err(error);
                }
            };
            for part in topic.partitions {
                if part.error_code != 0 && !name.is_empty() && share_leader_moved(part.error_code) {
                    let patched = self.consumer.apply_share_leader(
                        &name,
                        part.partition,
                        part.current_leader_id,
                        part.current_leader_epoch,
                    );
                    if let Some(patch) = share_leader_patch(
                        patched,
                        &name,
                        part.partition,
                        part.error_code,
                        part.current_leader_id,
                        part.current_leader_epoch,
                    ) {
                        remember_share_leader_patch(
                            &mut self.leader_patches,
                            &mut self.leader_patch_slots,
                            patch,
                        );
                    }
                }
                let sent = sent_batches
                    .get(&(topic.topic_id, part.partition))
                    .copied()
                    .unwrap_or(&[]);
                if part.error_code == 0 {
                    let count = if let Some(parts) = self.acquisitions.get(name.as_ref()) {
                        count_covered_acquisitions(parts, part.partition, sent)
                    } else {
                        0
                    };
                    if ack == ACK_RENEW {
                        if lock_timeout <= 0 {
                            drop_empty_ack_partitions(partitions, cleared);
                            return Err(Error::protocol(
                                "non-positive Renew acquisition lock timeout",
                            ));
                        }
                        let expiry = Instant::now().checked_add(Duration::from_millis(
                            u64::try_from(lock_timeout).unwrap_or(0),
                        ));
                        if let Some(parts) = self.acquisitions.get_mut(name.as_ref()) {
                            renew_covered_acquisitions(parts, part.partition, sent, expiry);
                        }
                    } else {
                        let empty = if let Some(parts) = self.acquisitions.get_mut(name.as_ref()) {
                            drop_covered_acquisitions(parts, part.partition, sent);
                            parts.is_empty()
                        } else {
                            false
                        };
                        if empty {
                            let _ = self.acquisitions.remove(name.as_ref());
                        }
                        self.records_acknowledged = self
                            .records_acknowledged
                            .saturating_add(u64::try_from(count).unwrap_or(u64::MAX));
                    }
                    if clear_indexed_ack_batches(
                        partitions,
                        &slots,
                        name.as_ref(),
                        part.partition,
                        sent,
                    ) {
                        cleared = true;
                    }
                } else {
                    if part.error_code == error::INVALID_RECORD_STATE
                        || share_ack_ownership_lost(part.error_code)
                    {
                        let empty = if let Some(parts) = self.acquisitions.get_mut(name.as_ref()) {
                            drop_covered_acquisitions(parts, part.partition, sent);
                            parts.is_empty()
                        } else {
                            false
                        };
                        if empty {
                            let _ = self.acquisitions.remove(name.as_ref());
                        }
                    }
                    let error = Error::broker(
                        part.error_code,
                        format!("ShareAcknowledge {name}-{}", part.partition),
                    );
                    // A terminal outcome must remain visible even when another
                    // partition asks for a metadata retry.
                    if first_error.as_ref().is_none_or(share_ack_retriable) {
                        *first_error = Some(error);
                    }
                    if part.error_code == error::SHARE_SESSION_NOT_FOUND
                        || part.error_code == error::INVALID_SHARE_SESSION_EPOCH
                    {
                        self.reset_node_session(node).await;
                    }
                }
            }
        }
        drop(sent_batches);
        drop_empty_ack_partitions(partitions, cleared);
        self.reclaim_ack_types(topics);
        Ok(())
    }
}

pub(super) fn group_share_ack_topics(
    resolved: Vec<([u8; 16], i32, Vec<AcknowledgementBatch>)>,
) -> Vec<ShareAckTopic> {
    let mut topics: Vec<ShareAckTopic> = Vec::new();
    let mut index: HashMap<[u8; 16], usize> = HashMap::new();
    for (topic_id, part, batches) in resolved {
        if let Some(&slot) = index.get(&topic_id) {
            if let Some(topic) = topics.get_mut(slot) {
                topic.partitions.push((part, batches));
            }
        } else {
            let slot = topics.len();
            let _previous = index.insert(topic_id, slot);
            topics.push(ShareAckTopic {
                topic_id,
                partitions: vec![(part, batches)],
            });
        }
    }
    topics
}

pub(super) fn share_ack_expected(topics: &[ShareAckTopic]) -> HashSet<([u8; 16], i32)> {
    let mut expected =
        HashSet::with_capacity(topics.iter().map(|topic| topic.partitions.len()).sum());
    for topic in topics {
        for (partition, _) in &topic.partitions {
            let _ = expected.insert((topic.topic_id, *partition));
        }
    }
    expected
}

pub(super) fn share_partition_set(requested: &[i32]) -> HashSet<i32> {
    let mut allowed = HashSet::with_capacity(requested.len());
    for partition in requested {
        let _ = allowed.insert(*partition);
    }
    allowed
}
