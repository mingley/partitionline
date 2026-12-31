//! Fetched records waiting for a later poll.

use super::fetch_totals::{
    record_bytes, record_header_bytes, record_payload_bytes, zero_fetch_totals, FetchTotals,
};
use super::partition_map::PartitionMap;
use super::record::{FetchedRecord, TopicName};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

/// A contiguous arrival run. Separate runs of the same partition can straddle
/// other partitions, so queue grouping alone cannot preserve delivery order.
pub(super) struct PendingRun {
    topic: TopicName,
    partition: i32,
    count: usize,
}

pub(super) struct PendingRecords {
    pub(super) partitions: PartitionMap<VecDeque<FetchedRecord>>,
    pub(super) order: VecDeque<PendingRun>,
}

impl PendingRecords {
    pub(super) fn new() -> Self {
        Self {
            partitions: PartitionMap::new(),
            order: VecDeque::new(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    pub(super) fn clear(&mut self) {
        self.partitions.clear();
        self.order.clear();
    }

    pub(super) fn prepend(&mut self, records: Vec<FetchedRecord>) {
        if records.is_empty() {
            return;
        }
        let runs = self.reserve_record_runs(&records);
        self.order.reserve(runs);
        let mut staged: VecDeque<PendingRun> = VecDeque::new();
        staged.reserve(runs);
        for rec in records.into_iter().rev() {
            if let Some(run) = staged
                .front_mut()
                .filter(|run| run.topic == rec.topic && run.partition == rec.partition)
            {
                run.count += 1;
            } else {
                staged.push_front(PendingRun {
                    topic: rec.topic.clone(),
                    partition: rec.partition,
                    count: 1,
                });
            }
            if let Some(queue) = self.partitions.get_mut(&rec.topic, rec.partition) {
                queue.push_front(rec);
            } else {
                let topic = rec.topic.clone();
                let _previous =
                    self.partitions
                        .insert_owned(topic, rec.partition, VecDeque::from([rec]));
            }
        }
        self.prepend_staged(staged);
    }

    /// Put staged runs back in front of the fetch order.
    ///
    /// Runs stay in the order the records were returned.
    fn prepend_staged(&mut self, mut staged: VecDeque<PendingRun>) {
        while let Some(run) = staged.pop_back() {
            self.order.push_front(run);
        }
    }

    #[cfg(test)]
    pub(super) fn extend(&mut self, records: Vec<FetchedRecord>) {
        let _emptied = self.extend_reusing(records);
    }

    #[cfg(test)]
    fn prepend_now(&mut self, records: Vec<FetchedRecord>) {
        self.prepend(records);
    }

    #[cfg(test)]
    fn drain_now(
        &mut self,
        paused: &PartitionMap<()>,
        cap: usize,
        buffered_bytes: &mut usize,
    ) -> Vec<FetchedRecord> {
        block_on_pending(self.drain(paused, cap, buffered_bytes, &mut FetchTotals::new()))
    }

    /// All records belong to the sole assigned partition. An empty queue can
    /// take their vector allocation directly and give its spare buffer back.
    pub(super) fn adopt_single_partition(&mut self, records: &mut Vec<FetchedRecord>) -> bool {
        let Some(first) = records.first() else {
            return false;
        };
        let queue = self
            .partitions
            .topics
            .entry(first.topic.clone())
            .or_default()
            .entry(first.partition)
            .or_default();
        if !queue.is_empty() {
            return false;
        }
        self.order.push_back(PendingRun {
            topic: first.topic.clone(),
            partition: first.partition,
            count: records.len(),
        });
        let previous = std::mem::replace(queue, std::mem::take(records).into());
        *records = previous.into();
        true
    }

    /// Move `records` into the queues and return the emptied buffer.
    pub(super) fn extend_reusing(&mut self, mut records: Vec<FetchedRecord>) -> Vec<FetchedRecord> {
        let runs = self.reserve_record_runs(&records);
        let continued = records.first().is_some_and(|first| {
            self.order
                .back()
                .is_some_and(|run| run.topic == first.topic && run.partition == first.partition)
        });
        let added = if continued {
            runs.saturating_sub(1)
        } else {
            runs
        };
        self.order.reserve(added);
        let mut incoming = records.drain(..);
        while let Some(first) = incoming.next() {
            // A Fetch response commonly contains many records from the same
            // partition. Resolve its queue once per run.
            let extra = if runs == 1 {
                incoming.len()
            } else {
                incoming
                    .as_slice()
                    .iter()
                    .take_while(|rec| rec.partition == first.partition && rec.topic == first.topic)
                    .count()
            };
            let count = 1 + extra;
            if let Some(run) = self
                .order
                .back_mut()
                .filter(|run| run.partition == first.partition && run.topic == first.topic)
            {
                run.count += count;
            } else {
                self.order.push_back(PendingRun {
                    topic: first.topic.clone(),
                    partition: first.partition,
                    count,
                });
            }
            let queue = self
                .partitions
                .topics
                .entry(first.topic.clone())
                .or_default()
                .entry(first.partition)
                .or_default();
            queue.push_back(first);
            queue.extend(incoming.by_ref().take(extra));
        }
        drop(incoming);
        records
    }

    /// Size each partition queue for the next contiguous run before records move.
    ///
    /// Returns the number of runs. The caller sizes the delivery-order list from
    /// that count.
    fn reserve_record_runs(&mut self, records: &[FetchedRecord]) -> usize {
        let mut runs = 0usize;
        let mut index = 0usize;
        while index < records.len() {
            let Some(first) = records.get(index) else {
                break;
            };
            let partition = first.partition;
            let topic = first.topic.clone();
            let mut end = index.saturating_add(1);
            while records
                .get(end)
                .is_some_and(|record| record.partition == partition && record.topic == topic)
            {
                end = end.saturating_add(1);
            }
            let count = end.saturating_sub(index);
            runs = runs.saturating_add(1);
            if let Some(queue) = self.partitions.get_mut(&topic, partition) {
                queue.reserve(count);
            } else {
                let _previous =
                    self.partitions
                        .insert_owned(topic, partition, VecDeque::with_capacity(count));
            }
            index = end;
        }
        runs
    }

    pub(super) fn drop_for(&mut self, topic: &str, partition: i32) -> usize {
        self.drop_many(&[(topic, partition)])
    }

    fn drop_queues(&mut self, parts: &[(&str, i32)]) -> usize {
        if parts.is_empty() {
            return 0;
        }
        let drop_set: HashSet<(&str, i32)> = parts.iter().copied().collect();
        let mut removed_bytes = 0usize;
        for &(topic, partition) in &drop_set {
            if let Some(queue) = self.partitions.remove(topic, partition) {
                removed_bytes = queue
                    .iter()
                    .map(record_bytes)
                    .fold(removed_bytes, usize::saturating_add);
            }
        }
        removed_bytes
    }

    fn drop_many(&mut self, parts: &[(&str, i32)]) -> usize {
        let removed = self.drop_queues(parts);
        if parts.is_empty() {
            return removed;
        }
        let drop_set: HashSet<(&str, i32)> = parts.iter().copied().collect();
        self.order
            .retain(|run| !drop_set.contains(&(run.topic.as_str(), run.partition)));
        removed
    }

    pub(super) fn drop_partitions(&mut self, parts: &[(&str, i32)], bytes: &mut usize) {
        if parts.is_empty() {
            return;
        }
        let dropped: HashSet<_> = parts.iter().copied().collect();
        self.prune_runs(bytes, |run| {
            !dropped.contains(&(run.topic.as_str(), run.partition))
        });
        for (topic, partition) in dropped {
            self.discard_remaining_queue(topic, partition, bytes);
        }
    }

    pub(super) fn retain_assigned(&mut self, assigned: &PartitionMap<()>, bytes: &mut usize) {
        self.prune_runs(bytes, |run| assigned.contains(&run.topic, run.partition));
        let unassigned = self.partitions.unassigned_keys(assigned);
        for (topic, partition) in unassigned {
            self.discard_remaining_queue(&topic, partition, bytes);
        }
    }

    // Reservations can leave empty queues without a delivery run. Keep any
    // remaining records and their charge in the map until each one is removed.
    fn discard_remaining_queue(&mut self, topic: &str, partition: i32, bytes: &mut usize) {
        if let Some(queue) = self.partitions.get_mut(topic, partition) {
            while let Some(record) = queue.pop_front() {
                *bytes = bytes.saturating_sub(record_bytes(&record));
            }
        }
        let _empty = self.partitions.remove(topic, partition);
    }

    fn prune_runs(&mut self, bytes: &mut usize, keep: impl Fn(&PendingRun) -> bool) {
        // An unchanged assignment needs no queue rewrites. Until the first
        // removal, cancellation can simply leave the original order in place.
        let mut prefix = 0usize;
        for run in &self.order {
            if !keep(run) {
                break;
            }
            prefix += 1;
        }
        let remaining = self.order.len() - prefix;
        if remaining == 0 {
            return;
        }
        struct Scan<'a> {
            order: &'a mut VecDeque<PendingRun>,
            kept: usize,
        }
        impl Drop for Scan<'_> {
            fn drop(&mut self) {
                self.order.rotate_right(self.kept);
            }
        }
        self.order.rotate_left(prefix);
        let mut scan = Scan {
            order: &mut self.order,
            kept: prefix,
        };
        for _ in 0..remaining {
            let Some(run) = scan.order.front_mut() else {
                break;
            };
            if keep(run) {
                if let Some(kept) = scan.order.pop_front() {
                    scan.order.push_back(kept);
                    scan.kept += 1;
                }
            } else {
                if let Some(queue) = self.partitions.get_mut(&run.topic, run.partition) {
                    while run.count > 0 {
                        let Some(record) = queue.pop_front() else {
                            break;
                        };
                        *bytes = bytes.saturating_sub(record_bytes(&record));
                        run.count -= 1;
                    }
                }
                let _removed = scan.order.pop_front();
            }
        }
    }

    pub(super) async fn drain(
        &mut self,
        paused: &PartitionMap<()>,
        cap: usize,
        buffered_bytes: &mut usize,
        totals: &mut FetchTotals,
    ) -> Vec<FetchedRecord> {
        zero_fetch_totals(totals);
        let total = self.count_runnable(paused, cap);
        // Only admitted, runnable records contribute to this allocation. Growing
        // the vector while polling can copy a large, already-delivered prefix.
        let mut out = Vec::with_capacity(total);
        let mut index = 0;
        while out.len() < cap {
            let Some(run) = self.order.get_mut(index) else {
                break;
            };
            if paused.contains(&run.topic, run.partition) {
                index += 1;
                continue;
            }
            let Some(queue) = self.partitions.get_mut(&run.topic, run.partition) else {
                break;
            };
            let count = run.count.min(cap - out.len()).min(queue.len());
            let mut payload_bytes = 0u64;
            for record in queue.drain(..count) {
                let payload = record_payload_bytes(&record);
                payload_bytes =
                    payload_bytes.saturating_add(u64::try_from(payload).unwrap_or(u64::MAX));
                *buffered_bytes = buffered_bytes
                    .saturating_sub(payload.saturating_add(record_header_bytes(&record)));
                out.push(record);
            }
            run.count -= count;
            if count > 0 {
                let n = u64::try_from(count).unwrap_or(u64::MAX);
                if let Some(total) = totals.get_mut(run.topic.as_str()) {
                    total.0 = total.0.saturating_add(n);
                    total.1 = total.1.saturating_add(payload_bytes);
                } else {
                    let _ = totals.insert(Arc::from(run.topic.as_str()), (n, payload_bytes));
                }
            }
            if run.count == 0 {
                let _removed = self.order.remove(index);
            } else {
                break;
            }
        }
        out
    }

    /// Count up to one poll of runnable records.
    fn count_runnable(&self, paused: &PartitionMap<()>, cap: usize) -> usize {
        if cap == 0 {
            return 0;
        }
        let mut sum = 0usize;
        for run in &self.order {
            if !paused.contains(run.topic.as_str(), run.partition) {
                sum = sum.saturating_add(run.count);
                if sum >= cap {
                    return cap;
                }
            }
        }
        sum
    }
}

#[cfg(test)]
fn block_on_pending<T>(future: impl std::future::Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|error| panic!("{error}"));
    runtime.block_on(future)
}

/// Drop fetched records at or after each partition cursor.
///
/// A repeated partition keeps the earlier cursor. Records for partitions
/// that are not listed stay. Kept records stay in their original order.
pub(super) fn drop_records_at_cursors(
    records: &mut Vec<FetchedRecord>,
    cuts: &[(&str, i32, i64)],
) -> usize {
    if cuts.is_empty() || records.is_empty() {
        return 0;
    }
    let mut cursors: HashMap<(&str, i32), i64> = HashMap::with_capacity(cuts.len());
    for &(topic, partition, cursor) in cuts {
        if let Some(existing) = cursors.get_mut(&(topic, partition)) {
            if cursor < *existing {
                *existing = cursor;
            }
        } else {
            let _ = cursors.insert((topic, partition), cursor);
        }
    }
    let mut removed = 0usize;
    let mut write = 0usize;
    let mut index = 0usize;
    while index < records.len() {
        let end = index.saturating_add(8 * 1024).min(records.len());
        while index < end {
            let keep = match records.get(index) {
                Some(record) => match cursors.get(&(record.topic.as_str(), record.partition)) {
                    Some(cursor) => record.offset < *cursor,
                    None => true,
                },
                None => false,
            };
            if keep {
                if write != index {
                    records.swap(write, index);
                }
                write = write.saturating_add(1);
            } else if let Some(record) = records.get(index) {
                removed = removed.saturating_add(record_bytes(record));
            }
            index = index.saturating_add(1);
        }
    }
    records.truncate(write);
    removed
}

#[cfg(test)]
mod tests;
