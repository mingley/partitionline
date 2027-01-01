//! Committing consumer offsets in a transaction.

use super::super::coordinator::requests::{
    group_coord_roundtrip, timeout_remaining, txn_roundtrip,
};
use super::super::metadata::{
    partition_count_from_image, partitions_for_timeout, refresh_topics_within, requested_topic_set,
};
use super::super::shared::Shared;
use super::super::transaction::{reject_java_group_metadata, reject_java_no_transaction_manager};
use super::super::Producer;
use crate::error::{Error, Result};
use crate::protocol::api_keys::{ADD_OFFSETS_TO_TXN, TXN_OFFSET_COMMIT};
use crate::protocol::txn::{
    classify_add_offsets_error, classify_txn_offset_commit_error,
    decode_add_offsets_to_txn_response, decode_txn_offset_commit_response,
    encode_add_offsets_to_txn_request, encode_txn_offset_commit_borrowed,
    BorrowedTxnOffsetPartition, BorrowedTxnOffsetTopic, TxnOffsetCommitMember,
    TxnOffsetCommitRequest,
};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

impl Producer {
    /// Send these offsets to the transaction coordinator (`AddOffsetsToTxn`
    /// then `TxnOffsetCommit`).
    ///
    /// Each item is a [`crate::TopicPartition`] (or anything that converts
    /// to one) and the next fetch offset. For epoch plus a metadata string,
    /// use [`Self::send_offsets_with_metadata`].
    pub async fn send_offsets_to_transaction(
        &self,
        group_id: &str,
        offsets: impl IntoIterator<Item = (impl Into<crate::TopicPartition>, i64)>,
    ) -> Result<()> {
        let items: Vec<(crate::TopicPartition, crate::OffsetAndMetadata)> = offsets
            .into_iter()
            .map(|(tp, o)| (tp.into(), crate::OffsetAndMetadata::new(o)))
            .collect();
        self.send_offsets_with_metadata(group_id, items).await
    }

    /// [`Self::send_offsets_to_transaction`] with leader epoch and metadata.
    pub async fn send_offsets_with_metadata(
        &self,
        group_id: &str,
        offsets: impl IntoIterator<
            Item = (
                impl Into<crate::TopicPartition>,
                impl Into<crate::OffsetAndMetadata>,
            ),
        >,
    ) -> Result<()> {
        let offsets: Vec<(crate::TopicPartition, crate::OffsetAndMetadata)> = offsets
            .into_iter()
            .map(|(tp, md)| (tp.into(), md.into()))
            .collect();
        self.send_offsets_inner(group_id, &TxnOffsetCommitMember::unknown(), offsets)
            .await
    }

    /// [`Self::send_offsets_with_metadata`] using a group's identity.
    ///
    /// Java `sendOffsetsToTransaction` calls `throwIfInvalidGroupMetadata`
    /// (`generationId` greater than 0 with unknown `member.id`).
    /// TxnOffsetCommit v3+ sends `generation.id`, `member.id`, and
    /// `group.instance.id` from [`crate::ConsumerGroupMetadata`].
    /// Brokers below request v3 return [`crate::Error::Unsupported`] when that
    /// identity is set (Java `TxnOffsetCommitRequest.Builder.groupMetadataSet`).
    pub async fn send_offsets_for_group(
        &self,
        group: &crate::ConsumerGroupMetadata,
        offsets: impl IntoIterator<
            Item = (
                impl Into<crate::TopicPartition>,
                impl Into<crate::OffsetAndMetadata>,
            ),
        >,
    ) -> Result<()> {
        reject_java_group_metadata(group)?;
        let offsets: Vec<(crate::TopicPartition, crate::OffsetAndMetadata)> = offsets
            .into_iter()
            .map(|(tp, md)| (tp.into(), md.into()))
            .collect();
        let member = TxnOffsetCommitMember {
            generation_id: group.generation_id,
            member_id: group.member_id.clone(),
            group_instance_id: group.group_instance_id.clone(),
        };
        self.send_offsets_inner(&group.group_id, &member, offsets)
            .await
    }

    async fn send_offsets_inner(
        &self,
        group_id: &str,
        member: &TxnOffsetCommitMember,
        offsets: Vec<(crate::TopicPartition, crate::OffsetAndMetadata)>,
    ) -> Result<()> {
        let shared = &self.inner.shared;
        let Some(transactional_id) = shared.cfg.transactional_id.as_deref() else {
            return Err(reject_java_no_transaction_manager());
        };
        // Java `sendOffsetsToTransaction`: fail while fenced or
        // abort-required, then require an open transaction, so consumed
        // offsets can only join the single outcome of the current broker
        // transaction and never leak into another one.
        shared.fail_on_txn_error()?;
        if !shared.in_txn.load(Ordering::SeqCst) {
            return Err(Error::protocol("no transaction in progress"));
        }
        let commit = OffsetCommit {
            shared,
            transactional_id,
            producer_id: shared.producer_id.load(Ordering::SeqCst),
            producer_epoch: shared.producer_epoch.load(Ordering::SeqCst),
            group_id,
            deadline: Instant::now()
                .checked_add(shared.cfg.request_timeout)
                .ok_or(Error::Timeout)?,
        };
        // TxnOffsetCommit v5 is transaction V2 (KIP-890 Part 2): the group
        // coordinator also performs AddOffsetsToTxn (Java
        // `isTransactionV2Enabled`).
        if shared.versions.txn_offset_commit
            <= TxnOffsetCommitRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2
        {
            // The two use different connections, so they can run together.
            let (added, known) =
                tokio::join!(commit.add_group(), commit.require_known_topics(&offsets));
            added?;
            known?;
        } else {
            commit.require_known_topics(&offsets).await?;
        }
        commit.commit(member, &offsets).await
    }
}

/// Consumed offsets on their way into the open transaction.
struct OffsetCommit<'a> {
    shared: &'a Shared,
    transactional_id: &'a str,
    producer_id: i64,
    producer_epoch: i16,
    group_id: &'a str,
    deadline: Instant,
}

impl OffsetCommit<'_> {
    /// Fail if one of the topics does not exist.
    async fn require_known_topics(
        &self,
        offsets: &[(crate::TopicPartition, crate::OffsetAndMetadata)],
    ) -> Result<()> {
        let topics: Vec<Arc<str>> = unique_offset_topics(offsets)
            .into_iter()
            .map(Arc::from)
            .collect();
        // One metadata request covers several topics.
        let requested = if topics.len() > 1 {
            let remaining = timeout_remaining(self.deadline)?;
            refresh_topics_within(self.shared, &topics, remaining).await?
        } else {
            Vec::new()
        };
        let requested = requested_topic_set(&requested);
        for topic in &topics {
            let partitions = if requested.contains(topic.as_ref()) {
                partition_count_from_image(self.shared, topic)?
            } else {
                let remaining = timeout_remaining(self.deadline)?;
                partitions_for_timeout(self.shared, topic, remaining).await?
            };
            if partitions <= 0 {
                return Err(Error::UnknownTopic(topic.to_string()));
            }
        }
        Ok(())
    }

    /// Tell the transaction coordinator that this group's offsets take part.
    async fn add_group(&self) -> Result<()> {
        let shared = self.shared;
        let version = shared.versions.add_offsets;
        let mut attempt = 0u32;
        loop {
            let body = txn_roundtrip(
                shared,
                ADD_OFFSETS_TO_TXN,
                version,
                |buf| {
                    encode_add_offsets_to_txn_request(
                        buf,
                        version,
                        self.transactional_id,
                        self.producer_id,
                        self.producer_epoch,
                        self.group_id,
                    )
                },
                timeout_remaining(self.deadline)?,
                |mut body| Ok(decode_add_offsets_to_txn_response(&mut body, version)?.0),
            )
            .await?;
            let (code, ..) = decode_add_offsets_to_txn_response(&mut body.as_ref(), version)?;
            if code == 0 {
                return Ok(());
            }
            let fate = classify_add_offsets_error(code, shared.txn_can_handle_abortable());
            shared
                .retry_txn_error(code, "AddOffsetsToTxn", fate, &mut attempt, self.deadline)
                .await?;
        }
    }

    /// Hand the offsets to the group coordinator.
    async fn commit(
        &self,
        member: &TxnOffsetCommitMember,
        offsets: &[(crate::TopicPartition, crate::OffsetAndMetadata)],
    ) -> Result<()> {
        let version = self.shared.versions.txn_offset_commit;
        let topics = group_txn_offsets(offsets, &self.shared.cluster);
        let mut attempt = 0u32;
        loop {
            let body = group_coord_roundtrip(
                self.shared,
                self.group_id,
                TXN_OFFSET_COMMIT,
                version,
                |buf| {
                    encode_txn_offset_commit_borrowed(
                        buf,
                        version,
                        self.transactional_id,
                        self.group_id,
                        self.producer_id,
                        self.producer_epoch,
                        member,
                        &topics,
                    )
                },
                timeout_remaining(self.deadline)?,
                |mut body| decode_txn_offset_commit_response(&mut body, version),
            )
            .await?;
            let code = decode_txn_offset_commit_response(&mut body.as_ref(), version)?;
            if code == 0 {
                return Ok(());
            }
            let fate = classify_txn_offset_commit_error(code);
            self.shared
                .retry_txn_error(code, "TxnOffsetCommit", fate, &mut attempt, self.deadline)
                .await?;
        }
    }
}

pub(crate) fn unique_offset_topics(
    offsets: &[(crate::TopicPartition, crate::OffsetAndMetadata)],
) -> Vec<&str> {
    let mut seen: HashSet<&str> = HashSet::new();
    let mut topics = Vec::new();
    for (tp, _) in offsets {
        if seen.insert(tp.topic.as_str()) {
            topics.push(tp.topic.as_str());
        }
    }
    topics
}

pub(crate) fn group_txn_offsets<'a>(
    offsets: &'a [(crate::TopicPartition, crate::OffsetAndMetadata)],
    cluster: &parking_lot::Mutex<crate::cluster::Cluster>,
) -> Vec<BorrowedTxnOffsetTopic<'a>> {
    let mut topics: Vec<BorrowedTxnOffsetTopic<'a>> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    let mut epochs = crate::cluster::EpochList::new();
    let cluster = cluster.lock();
    for (tp, md) in offsets {
        let partition = BorrowedTxnOffsetPartition {
            partition: tp.partition,
            offset: md.offset,
            leader_epoch: md
                .leader_epoch
                .unwrap_or_else(|| epochs.epoch(&cluster, &tp.topic, tp.partition)),
            metadata: md.metadata.as_str(),
        };
        let slot = *slots.entry(tp.topic.as_str()).or_insert(topics.len());
        match topics.get_mut(slot) {
            Some(group) => group.partitions.push(partition),
            None => topics.push(BorrowedTxnOffsetTopic {
                topic: tp.topic.as_str(),
                partitions: vec![partition],
            }),
        }
    }
    topics
}
