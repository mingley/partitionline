//! Partitions added to the open transaction.

use super::super::coordinator::requests::{timeout_remaining, txn_roundtrip};
use super::super::pending::Pending;
use super::super::shared::Shared;
use super::super::worker::Worker;
use crate::error::{Error, Result};
use crate::protocol::api::ProduceRequest;
use crate::protocol::api_keys::ADD_PARTITIONS_TO_TXN;
use crate::protocol::txn::{
    classify_add_partitions_error, decode_add_partitions_to_txn_response,
    encode_add_partitions_to_txn_borrowed, BorrowedTxnTopic,
};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

impl Worker {
    /// Add the partitions in `groups` to the open transaction, if it does not
    /// have them yet.
    pub(crate) async fn add_txn_partitions(
        &self,
        groups: &[(Arc<str>, i32, Vec<Pending>)],
    ) -> Result<()> {
        let shared = &self.shared;
        let Some(transactional_id) = shared.cfg.transactional_id.as_deref() else {
            return Ok(());
        };
        if !shared.in_txn.load(Ordering::SeqCst) {
            return Err(Error::protocol("produce outside a transaction"));
        }
        {
            let mut wanted = shared.txn_partitions.lock();
            for (topic, partition, _) in groups {
                remember_txn_part(&mut wanted, topic, *partition);
            }
        }
        // Produce v12 is transaction V2 (KIP-890 Part 2): Produce also
        // performs AddPartitionsToTxn. Skip that RPC only for this leader.
        // Do not record the skip in the shared set: a later v3–v11 leader
        // must still send AddPartitionsToTxn after leader movement.
        if ProduceRequest::is_transaction_v2_requested(self.conn.produce_version()) {
            return Ok(());
        }
        let unsent = unsent_txn_partitions(shared);
        if unsent.is_empty() {
            return Ok(());
        }
        // Adding a partition is idempotent. After a transport error the caller
        // sends again or aborts, so the error sets no transaction state.
        let added = request_txn_partitions(shared, transactional_id, &unsent).await;
        let mut parts = match added {
            Ok(()) => shared.txn_added.lock(),
            Err(_) => shared.txn_partitions.lock(),
        };
        for (topic, partition) in &unsent {
            match added {
                Ok(()) => remember_txn_part(&mut parts, topic, *partition),
                Err(_) => forget_txn_part(&mut parts, topic, *partition),
            }
        }
        drop(parts);
        added
    }
}

/// Partitions of the transaction that the coordinator has not been told about.
fn unsent_txn_partitions(shared: &Shared) -> Vec<(Arc<str>, i32)> {
    let wanted = shared.txn_partitions.lock();
    let sent = shared.txn_added.lock();
    wanted
        .iter()
        .flat_map(|(topic, parts)| parts.iter().map(move |part| (topic, *part)))
        .filter(|(topic, part)| !txn_part_present(&sent, topic, *part))
        .map(|(topic, part)| (Arc::clone(topic), part))
        .collect()
}

/// Send AddPartitionsToTxn until the coordinator accepts it.
async fn request_txn_partitions(
    shared: &Shared,
    transactional_id: &str,
    partitions: &[(Arc<str>, i32)],
) -> Result<()> {
    let topics = group_txn_partitions(partitions);
    let version = shared.versions.add_partitions;
    let id = shared.producer_id.load(Ordering::SeqCst);
    let epoch = shared.producer_epoch.load(Ordering::SeqCst);
    let deadline = Instant::now() + shared.cfg.request_timeout;
    let mut attempt = 0u32;
    loop {
        let body = txn_roundtrip(
            shared,
            ADD_PARTITIONS_TO_TXN,
            version,
            |buf| {
                encode_add_partitions_to_txn_borrowed(
                    buf,
                    version,
                    transactional_id,
                    id,
                    epoch,
                    &topics,
                )
            },
            timeout_remaining(deadline)?,
            |mut body| decode_add_partitions_to_txn_response(&mut body, version),
        )
        .await?;
        let code = decode_add_partitions_to_txn_response(&mut body.as_ref(), version)?;
        if code == 0 {
            return Ok(());
        }
        let fate = classify_add_partitions_error(code, shared.txn_can_handle_abortable());
        shared
            .retry_txn_error(code, "AddPartitionsToTxn", fate, &mut attempt, deadline)
            .await?;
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

pub(crate) fn txn_part_present(map: &TxnPartSet, topic: &Arc<str>, partition: i32) -> bool {
    map.get(topic.as_ref())
        .is_some_and(|parts| parts.contains(&partition))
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
    for (topic, partition) in parts {
        let slot = *slots.entry(topic).or_insert(topics.len());
        match topics.get_mut(slot) {
            Some(group) => group.partitions.push(*partition),
            None => topics.push(BorrowedTxnTopic {
                topic,
                partitions: vec![*partition],
            }),
        }
    }
    topics
}
