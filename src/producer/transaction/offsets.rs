//! Committing consumer offsets in a transaction.

use super::super::complete::clone_err;
use super::super::coordinator::requests::{
    group_coord_roundtrip, timeout_remaining, txn_retry_sleep, txn_roundtrip,
};
use super::super::metadata::{
    fresh_partition_count, partition_count_from_image, partitions_for_timeout,
    refresh_topics_within, requested_topic_set,
};
use super::super::transaction::{reject_java_group_metadata, reject_java_no_transaction_manager};
use super::super::Producer;
use crate::error::{Error, Result};
use crate::protocol::api_keys::{ADD_OFFSETS_TO_TXN, TXN_OFFSET_COMMIT};
use crate::protocol::txn::{
    classify_add_offsets_error, classify_txn_offset_commit_error,
    decode_add_offsets_to_txn_response, decode_txn_offset_commit_response,
    encode_add_offsets_to_txn_request, encode_txn_offset_commit_borrowed,
    BorrowedTxnOffsetPartition, BorrowedTxnOffsetTopic, TxnErrorDisposition, TxnOffsetCommitMember,
    TxnOffsetCommitRequest,
};
use bytes::BytesMut;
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
        let Some(tid) = self.inner.shared.cfg.transactional_id.clone() else {
            return Err(reject_java_no_transaction_manager());
        };
        // Java `sendOffsetsToTransaction`: fail while fenced or
        // abort-required, then require an open transaction, so consumed
        // offsets can only join the single outcome of the current broker
        // transaction and never leak into another one.
        self.inner.shared.fail_on_txn_error()?;
        if !self.inner.shared.in_txn.load(Ordering::SeqCst) {
            return Err(Error::protocol("no transaction in progress"));
        }
        let timeout = self.inner.shared.cfg.request_timeout;
        let deadline = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        let pid = self.inner.shared.producer_id.load(Ordering::SeqCst);
        let epoch = self.inner.shared.producer_epoch.load(Ordering::SeqCst);
        let version = self.inner.shared.txn_offset_version;
        // TxnOffsetCommit v5 is transaction V2 (KIP-890 Part 2): the
        // group coordinator also performs AddOffsetsToTxn. Skip that
        // RPC when the broker advertised v5 (Java `isTransactionV2Enabled`).
        let load_topics = async {
            let topics = unique_offset_topics(&offsets);
            if topics.len() > 1 {
                let names: Vec<Arc<str>> = topics.iter().copied().map(Arc::<str>::from).collect();
                let requested =
                    refresh_topics_within(&self.inner.shared, &names, timeout_remaining(deadline)?)
                        .await?;
                let known = requested_topic_set(&requested);
                for topic in topics {
                    let n = if known.contains(topic) {
                        partition_count_from_image(&self.inner.shared, topic)?
                    } else if let Some(n) = fresh_partition_count(&self.inner.shared, topic) {
                        n
                    } else {
                        let name = Arc::<str>::from(topic);
                        partitions_for_timeout(
                            &self.inner.shared,
                            &name,
                            timeout_remaining(deadline)?,
                        )
                        .await?
                    };
                    if n <= 0 {
                        return Err(Error::UnknownTopic(topic.to_owned()));
                    }
                }
            } else {
                for topic in topics {
                    let name = Arc::<str>::from(topic);
                    if partitions_for_timeout(
                        &self.inner.shared,
                        &name,
                        timeout_remaining(deadline)?,
                    )
                    .await?
                        <= 0
                    {
                        return Err(Error::UnknownTopic(topic.to_owned()));
                    }
                }
            }
            Ok(())
        };
        if version <= TxnOffsetCommitRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2 {
            // AddOffsetsToTxn uses the transaction coordinator. Topic metadata
            // uses the metadata socket, so both fit in this deadline.
            let added = async {
                let add_offsets_version = self.inner.shared.add_offsets_version;
                let mut attempt = 0u32;
                loop {
                    let body = txn_roundtrip(
                        &self.inner.shared,
                        ADD_OFFSETS_TO_TXN,
                        add_offsets_version,
                        |buf| {
                            encode_add_offsets_to_txn_request(
                                buf,
                                add_offsets_version,
                                &tid,
                                pid,
                                epoch,
                                group_id,
                            )
                        },
                        timeout_remaining(deadline)?,
                        |body| {
                            Box::pin(async move {
                                Ok(decode_add_offsets_to_txn_response(
                                    &mut { body },
                                    add_offsets_version,
                                )?
                                .0)
                            })
                        },
                    )
                    .await?;
                    let (err, ..) =
                        decode_add_offsets_to_txn_response(&mut body.clone(), add_offsets_version)?;
                    if err == 0 {
                        break;
                    }
                    // Java `AddOffsetsToTxnHandler`: retry retriable codes (the
                    // RPC is idempotent), otherwise fence or require an abort.
                    // An exhausted retry budget degrades to abortable: aborting
                    // and retrying the whole transaction is always safe.
                    let can_handle = self.inner.shared.txn_can_handle_abortable();
                    if classify_add_offsets_error(err, can_handle) == TxnErrorDisposition::Retriable
                        && Instant::now() < deadline
                    {
                        attempt += 1;
                        txn_retry_sleep(&self.inner.shared, attempt, deadline).await;
                        if Instant::now() < deadline {
                            continue;
                        }
                    }
                    let e = Error::broker(err, "AddOffsetsToTxn");
                    self.inner.shared.apply_txn_disposition(
                        classify_add_offsets_error(err, can_handle),
                        clone_err(&e),
                    );
                    return Err(e);
                }
                Ok(())
            };
            let (added, loaded) = tokio::join!(added, load_topics);
            added?;
            loaded?;
        } else {
            load_topics.await?;
        }
        let grouped = group_txn_offsets(&offsets, &self.inner.shared.cluster);
        let mut attempt = 0u32;
        loop {
            let mut payload = BytesMut::new();
            encode_txn_offset_commit_borrowed(
                &mut payload,
                version,
                &tid,
                group_id,
                pid,
                epoch,
                member,
                &grouped,
            )?;
            let body = group_coord_roundtrip(
                &self.inner.shared,
                group_id,
                TXN_OFFSET_COMMIT,
                version,
                |buf| {
                    buf.extend_from_slice(&payload);
                    Ok(())
                },
                timeout_remaining(deadline)?,
                |body| {
                    Box::pin(
                        async move { decode_txn_offset_commit_response(&mut { body }, version) },
                    )
                },
            )
            .await?;
            let err = decode_txn_offset_commit_response(&mut body.clone(), version)?;
            if err == 0 {
                break;
            }
            // Java `TxnOffsetCommitHandler`: retry retriable codes, otherwise
            // fence or require an abort (see the `AddOffsetsToTxn` loop above
            // for the exhausted-budget rule).
            if classify_txn_offset_commit_error(err) == TxnErrorDisposition::Retriable
                && Instant::now() < deadline
            {
                attempt += 1;
                txn_retry_sleep(&self.inner.shared, attempt, deadline).await;
                if Instant::now() < deadline {
                    continue;
                }
            }
            let e = Error::broker(err, "TxnOffsetCommit");
            self.inner
                .shared
                .apply_txn_disposition(classify_txn_offset_commit_error(err), clone_err(&e));
            return Err(e);
        }
        Ok(())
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
    let mut next = 0usize;
    while next < offsets.len() {
        let end = next.saturating_add(8 * 1024).min(offsets.len());
        {
            let guard = cluster.lock();
            let Some(chunk) = offsets.get(next..end) else {
                break;
            };
            for (tp, md) in chunk {
                let leader_epoch = md
                    .leader_epoch
                    .unwrap_or_else(|| epochs.epoch(&guard, &tp.topic, tp.partition));
                let partition = BorrowedTxnOffsetPartition {
                    partition: tp.partition,
                    offset: md.offset,
                    leader_epoch,
                    metadata: md.metadata.as_str(),
                };
                if let Some(&slot) = slots.get(tp.topic.as_str()) {
                    if let Some(group) = topics.get_mut(slot) {
                        group.partitions.push(partition);
                        continue;
                    }
                }
                let slot = topics.len();
                let _ = slots.insert(tp.topic.as_str(), slot);
                topics.push(BorrowedTxnOffsetTopic {
                    topic: tp.topic.as_str(),
                    partitions: vec![partition],
                });
            }
        }
        next = end;
    }
    topics
}
