//! Partitions added to the open transaction.

use super::super::complete::clone_err;
use super::super::coordinator::requests::{timeout_remaining, txn_retry_sleep, txn_roundtrip};
use super::super::pending::Pending;
use super::super::worker::Worker;
use crate::error::{Error, Result};
use crate::protocol::api::ProduceRequest;
use crate::protocol::api_keys::ADD_PARTITIONS_TO_TXN;
use crate::protocol::txn::{
    classify_add_partitions_error, decode_add_partitions_to_txn_response,
    encode_add_partitions_to_txn_borrowed, BorrowedTxnTopic, TxnErrorDisposition,
};
use bytes::BytesMut;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

impl Worker {
    pub(crate) async fn add_txn_partitions(
        &self,
        groups: &[(Arc<str>, i32, Vec<Pending>)],
    ) -> Result<()> {
        let Some(tid) = self.shared.cfg.transactional_id.clone() else {
            return Ok(());
        };
        if !self.shared.in_txn.load(Ordering::SeqCst) {
            return Err(Error::protocol("produce outside a transaction"));
        }
        remember_grouped_txn_parts(&self.shared.txn_partitions, groups);
        // Produce v12 is transaction V2 (KIP-890 Part 2): Produce also
        // performs AddPartitionsToTxn. Skip that RPC only for this leader.
        // Do not record the skip in the shared set: a later v3–v11 leader
        // must still send AddPartitionsToTxn after leader movement.
        if ProduceRequest::is_transaction_v2_requested(self.conn.produce_version()) {
            return Ok(());
        }
        let timeout = self.shared.cfg.request_timeout;
        let pid = self.shared.producer_id.load(Ordering::SeqCst);
        let epoch = self.shared.producer_epoch.load(Ordering::SeqCst);
        let version = self.shared.add_partitions_version;
        let added =
            unsent_txn_partitions(&self.shared.txn_partitions, &self.shared.txn_added).await;
        if added.is_empty() {
            return Ok(());
        }
        let topics = group_txn_partitions(&added);
        let deadline = Instant::now() + timeout;
        let mut attempt = 0u32;
        loop {
            // A transport error sets no sticky state: adding partitions is
            // idempotent, so the failed send is simply retried by the caller
            // (or the transaction is aborted).
            let remaining = match timeout_remaining(deadline) {
                Ok(remaining) => remaining,
                Err(error) => {
                    forget_added_txn_parts(&self.shared.txn_partitions, &added);
                    return Err(error);
                }
            };
            let mut payload = BytesMut::new();
            encode_add_partitions_to_txn_borrowed(
                &mut payload,
                version,
                &tid,
                pid,
                epoch,
                &topics,
            )?;
            let body = match txn_roundtrip(
                &self.shared,
                ADD_PARTITIONS_TO_TXN,
                version,
                |buf| {
                    buf.extend_from_slice(&payload);
                    Ok(())
                },
                remaining,
                |body| {
                    Box::pin(async move {
                        decode_add_partitions_to_txn_response(&mut { body }, version)
                    })
                },
            )
            .await
            {
                Ok(b) => b,
                Err(e) => {
                    forget_added_txn_parts(&self.shared.txn_partitions, &added);
                    return Err(e);
                }
            };
            let err = match decode_add_partitions_to_txn_response(&mut body.clone(), version) {
                Ok(e) => e,
                Err(e) => {
                    forget_added_txn_parts(&self.shared.txn_partitions, &added);
                    return Err(e);
                }
            };
            if err == 0 {
                break;
            }
            // Java `AddPartitionsToTxnHandler`: retry `CONCURRENT_TRANSACTIONS`
            // and other retriable codes, otherwise fence or require an abort
            // (see the `AddOffsetsToTxn` loop for the exhausted-budget rule).
            let can_handle = self.shared.txn_can_handle_abortable();
            if classify_add_partitions_error(err, can_handle) == TxnErrorDisposition::Retriable
                && Instant::now() < deadline
            {
                attempt += 1;
                txn_retry_sleep(&self.shared, attempt, deadline).await;
                if Instant::now() < deadline {
                    continue;
                }
            }
            forget_added_txn_parts(&self.shared.txn_partitions, &added);
            let e = Error::broker(err, "AddPartitionsToTxn");
            self.shared.apply_txn_disposition(
                classify_add_partitions_error(err, can_handle),
                clone_err(&e),
            );
            return Err(e);
        }
        remember_added_txn_parts(&self.shared.txn_added, &added);
        Ok(())
    }
}

pub(crate) type TxnPartSet = HashMap<Arc<str>, HashSet<i32>>;

pub(crate) fn remember_txn_part(map: &mut TxnPartSet, topic: &Arc<str>, partition: i32) {
    if let Some(parts) = map.get_mut(topic.as_ref()) {
        let _ = parts.insert(partition);
        return;
    }
    let mut parts = HashSet::new();
    let _ = parts.insert(partition);
    let _ = map.insert(Arc::clone(topic), parts);
}

/// Record partitions that AddPartitionsToTxn accepted.
///
/// A partition is still stored. Record every produced partition before
/// AddPartitionsToTxn.
///
/// A partition is still stored.
fn remember_grouped_txn_parts(
    set: &parking_lot::Mutex<TxnPartSet>,
    groups: &[(Arc<str>, i32, Vec<Pending>)],
) {
    let mut start = 0usize;
    while start < groups.len() {
        let end = start.saturating_add(8 * 1024).min(groups.len());
        if let Some(slice) = groups.get(start..end) {
            let mut guard = set.lock();
            for (topic, part, _) in slice {
                remember_txn_part(&mut guard, topic, *part);
            }
        }
        start = end;
    }
}

fn remember_added_txn_parts(sent: &parking_lot::Mutex<TxnPartSet>, added: &[(Arc<str>, i32)]) {
    let mut start = 0usize;
    while start < added.len() {
        let end = start.saturating_add(1024).min(added.len());
        if let Some(slice) = added.get(start..end) {
            let mut guard = sent.lock();
            for (topic, part) in slice {
                remember_txn_part(&mut guard, topic, *part);
            }
        }
        start = end;
    }
}

/// Partitions in `wanted` that are not yet in `sent`.
///
/// A partition is still collected.
async fn unsent_txn_partitions(
    wanted: &parking_lot::Mutex<TxnPartSet>,
    sent: &parking_lot::Mutex<TxnPartSet>,
) -> Vec<(Arc<str>, i32)> {
    let mut pending = {
        let mut guard = wanted.lock();
        std::mem::take(&mut *guard)
    };
    let mut added = Vec::new();
    let mut restored: TxnPartSet = HashMap::new();
    while let Some(topic) = pending.keys().next().cloned() {
        let Some(parts) = pending.remove(&topic) else {
            continue;
        };
        let mut batch = Vec::new();
        for part in &parts {
            batch.push(*part);
            if batch.len() == 1024 {
                push_unsent_txn_partitions(&mut added, &topic, &batch, sent);
                batch.clear();
                tokio::task::yield_now().await;
            }
        }
        if !batch.is_empty() {
            push_unsent_txn_partitions(&mut added, &topic, &batch, sent);
        }
        let _ = restored.insert(topic, parts);
    }
    {
        let mut guard = wanted.lock();
        for (topic, parts) in restored {
            if let Some(existing) = guard.get_mut(topic.as_ref()) {
                existing.extend(parts);
            } else {
                let _ = guard.insert(topic, parts);
            }
        }
    }
    added
}

fn push_unsent_txn_partitions(
    added: &mut Vec<(Arc<str>, i32)>,
    topic: &Arc<str>,
    batch: &[i32],
    sent: &parking_lot::Mutex<TxnPartSet>,
) {
    let sent = sent.lock();
    for part in batch {
        if !txn_part_present(&sent, topic, *part) {
            added.push((Arc::clone(topic), *part));
        }
    }
}

pub(crate) fn txn_part_present(map: &TxnPartSet, topic: &Arc<str>, partition: i32) -> bool {
    map.get(topic.as_ref())
        .is_some_and(|parts| parts.contains(&partition))
}

/// Drop partitions that AddPartitionsToTxn did not accept.
///
/// A partition is still removed.
fn forget_added_txn_parts(set: &parking_lot::Mutex<TxnPartSet>, added: &[(Arc<str>, i32)]) {
    let mut start = 0usize;
    while start < added.len() {
        let end = start.saturating_add(8 * 1024).min(added.len());
        if let Some(slice) = added.get(start..end) {
            let mut guard = set.lock();
            for (topic, part) in slice {
                forget_txn_part(&mut guard, topic, *part);
            }
        }
        start = end;
    }
}

pub(crate) fn forget_txn_part(map: &mut TxnPartSet, topic: &Arc<str>, partition: i32) {
    let empty = if let Some(parts) = map.get_mut(topic.as_ref()) {
        let _ = parts.remove(&partition);
        parts.is_empty()
    } else {
        return;
    };
    if empty {
        let _ = map.remove(topic.as_ref());
    }
}

pub(crate) fn group_txn_partitions(parts: &[(Arc<str>, i32)]) -> Vec<BorrowedTxnTopic<'_>> {
    let mut topics: Vec<BorrowedTxnTopic<'_>> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    for (topic, part) in parts {
        let placed = if let Some(&slot) = slots.get(topic.as_ref()) {
            if let Some(group) = topics.get_mut(slot) {
                group.partitions.push(*part);
                true
            } else {
                false
            }
        } else {
            false
        };
        if !placed {
            let slot = topics.len();
            let _ = slots.insert(topic.as_ref(), slot);
            topics.push(BorrowedTxnTopic {
                topic: topic.as_ref(),
                partitions: vec![*part],
            });
        }
    }
    topics
}
