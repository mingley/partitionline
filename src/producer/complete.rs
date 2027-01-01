//! Completing records with a result or an error.

use super::pending::{detach_pending_chunks, sum_pending_bytes, Pending};
use super::record::{now_ms, record_metadata, RecordMetadata};
use super::shared::Shared;
use crate::error::Error;
use crate::protocol::records::RecordBatch;
use std::sync::Arc;
use std::time::Instant;

/// Per-record queue-to-ack latency against one batch ack timestamp
/// (no clock read; definition preserved: ack time minus queued_at).
pub(crate) fn ack_latency_ns(ack: Instant, queued_at: Instant) -> u64 {
    u64::try_from(ack.saturating_duration_since(queued_at).as_nanos()).unwrap_or(u64::MAX)
}

pub(crate) fn complete_acks0(
    shared: &Shared,
    groups: impl IntoIterator<Item = (Arc<str>, i32, Vec<Pending>)>,
    ack_tracker: &mut Option<(Arc<str>, Arc<crate::metrics::ProduceTopicTracker>)>,
) {
    for (topic, part, mut pendings) in groups {
        shared.retire_sticky(&pendings, false);
        shared.release_buffer(sum_pending_bytes(&pendings));
        let n = u64::try_from(pendings.len()).unwrap_or(u64::MAX);
        let tracker = shared.topic_tracker_cached(ack_tracker, &topic);
        shared.note_acked_on(&tracker, n);
        // KL09-18: one clock read per batch; per-record latencies
        // fold locally (no atomics, no lookups).
        let ack = Instant::now();
        let sample_ns = pendings
            .first()
            .map(|p| ack_latency_ns(ack, p.queued_at))
            .unwrap_or(0);
        let (lat_n, lat_sum, lat_min, lat_max) = fold_queued_latency(&pendings, ack);
        let mut stamped = None;
        for p in pendings.drain(..) {
            // KL09-16: build ack metadata only when a caller oneshot or an
            // interceptor consumes it.
            if p.tx.is_none() && shared.interceptors.is_empty() {
                continue;
            }
            let now = *stamped.get_or_insert_with(now_ms);
            let md = record_metadata(
                &topic,
                part,
                RecordMetadata::INVALID_OFFSET,
                0,
                &p.rec,
                RecordBatch::NO_TIMESTAMP,
                now,
            );
            shared.interceptors.on_ack(&md);
            if let Some(tx) = p.tx {
                drop(tx.send(Ok(md)));
            }
        }
        shared.note_ack_latency_on(
            &tracker,
            crate::metrics::BatchLatency {
                n: lat_n,
                sum_nanos: lat_sum,
                min_nanos: lat_min,
                max_nanos: lat_max,
                sample_ns,
            },
        );
    }
}

/// Fold per-record ack latency without touching atomics.
pub(crate) fn fold_queued_latency(pendings: &[Pending], ack: Instant) -> (u64, u64, u64, u64) {
    let mut lat_n = 0u64;
    let mut lat_sum = 0u64;
    let mut lat_min = u64::MAX;
    let mut lat_max = 0u64;
    for pending in pendings {
        let ns = ack_latency_ns(ack, pending.queued_at);
        lat_n += 1;
        lat_sum = lat_sum.saturating_add(ns);
        lat_min = lat_min.min(ns);
        lat_max = lat_max.max(ns);
    }
    (lat_n, lat_sum, lat_min, lat_max)
}

pub(crate) fn fail_groups(
    shared: &Shared,
    groups: impl IntoIterator<Item = (Arc<str>, i32, Vec<Pending>)>,
    err: Error,
) {
    for (_, _, pendings) in groups {
        fail_pendings(shared, pendings, clone_err(&err));
    }
}

pub(crate) fn fail_pendings(shared: &Shared, pendings: Vec<Pending>, err: Error) {
    let _empty = fail_kept_pendings_sync(shared, pendings, err);
}

pub(crate) fn fail_one_pending(shared: &Shared, pending: Pending, err: &Error, one_topic: bool) {
    if !one_topic {
        shared.note_errors(&pending.rec.topic, 1);
    }
    shared.settle_sequence(&pending);
    shared.interceptors.on_error(err);
    if let Some(tx) = pending.tx {
        drop(tx.send(Err(clone_err(err))));
    }
}

pub(crate) fn one_failure_topic(pendings: &[Pending]) -> bool {
    pendings.first().is_some_and(|first| {
        pendings
            .iter()
            .all(|pending| Arc::ptr_eq(&pending.rec.topic, &first.rec.topic))
    })
}

/// Fail every record and return the emptied batch so its allocation can be reused.
///
/// Drop paths use this synchronous form. The worker uses
/// [`fail_kept_pendings`], which pauses while a long batch is still being released.
fn fail_kept_pendings_sync(
    shared: &Shared,
    mut pendings: Vec<Pending>,
    err: Error,
) -> Vec<Pending> {
    shared.retire_sticky(&pendings, true);
    shared.release_buffer(sum_pending_bytes(&pendings));
    let one_topic = one_failure_topic(&pendings);
    if one_topic {
        if let Some(first) = pendings.first() {
            let n = u64::try_from(pendings.len()).unwrap_or(u64::MAX);
            shared.note_errors(&first.rec.topic, n);
        }
    }
    for pending in pendings.drain(..) {
        fail_one_pending(shared, pending, &err, one_topic);
    }
    pendings
}

/// [`fail_kept_pendings_sync`], pausing while record sizes and callbacks are still running.
pub(crate) async fn fail_kept_pendings(
    shared: &Shared,
    mut pendings: Vec<Pending>,
    err: Error,
) -> Vec<Pending> {
    shared.retire_sticky(&pendings, true);
    let bytes = sum_pending_bytes(&pendings);
    shared.release_buffer(bytes);
    let one_topic = one_failure_topic(&pendings);
    if one_topic {
        if let Some(first) = pendings.first() {
            let n = u64::try_from(pendings.len()).unwrap_or(u64::MAX);
            shared.note_errors(&first.rec.topic, n);
        }
    }
    let chunks = detach_pending_chunks(&mut pendings);
    for mut chunk in chunks {
        for pending in chunk.drain(..) {
            fail_one_pending(shared, pending, &err, one_topic);
        }
        tokio::task::yield_now().await;
    }
    pendings
}

pub(crate) fn clone_err(err: &Error) -> Error {
    err.clone()
}
