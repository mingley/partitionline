//! Checking a Fetch reply and moving the cursors.

use super::fetch::{
    checked_poll_tail, fetch_response_is_leader, DecodedFetchReply, FetchBody, FetchReply,
    FetchRetry,
};
use super::fetch_session::{
    fetch_hash_map_insert, fetch_hash_set_insert, note_repeated_fetch_topics,
    partitions_strictly_increase, SessionValidationError,
};
use super::fetch_totals::{batch_records_bytes, record_bytes, single_record_bytes};
use super::partition_map::PartitionMap;
use super::record::{ConsumerRecords, FetchedRecord, RecordBytes, TopicName};
use super::{Consumer, HeldReplay};
use crate::error::{self, Error, Result};
use crate::protocol::fetch::{
    decode_fetch_response_raw_with_budget, FetchMetadata, FetchedPartition, FetchedTopic,
};
use crate::protocol::records::{
    split_record_batches_cooperative_with_budget, BatchList, DecodeMetadataBudget, EncodedBatch,
    Record, RecordBatch, SlotList, TimestampType,
};
use bytes::Bytes;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::Arc;

/// Partition-local cursor over aborted starts. ABORT markers retire active
/// intervals, including those whose data and marker arrive in separate replies.
#[derive(Default)]
pub(super) struct AbortedIntervals {
    pub(super) pending: BinaryHeap<std::cmp::Reverse<(i64, i64)>>,
    /// `(first offset, producer id)` already waiting in `pending`.
    pending_keys: HashSet<(i64, i64)>,
    active: HashMap<i64, i64>,
    pub(super) completed: HashSet<(i64, i64)>,
}

impl AbortedIntervals {
    pub(super) fn extend(&mut self, intervals: &[(i64, i64)]) {
        for &(pid, first) in intervals {
            if self.completed.contains(&(pid, first)) || self.active.get(&pid) == Some(&first) {
                continue;
            }
            if self.pending_keys.insert((first, pid)) {
                self.pending.push(std::cmp::Reverse((first, pid)));
            }
        }
    }

    pub(super) fn advance(&mut self, last: i64) {
        while let Some(&std::cmp::Reverse((first, pid))) = self.pending.peek() {
            if first > last {
                break;
            }
            let _pending = self.pending.pop();
            let _removed = self.pending_keys.remove(&(first, pid));
            let _previous = self.active.insert(pid, first);
        }
    }

    pub(super) fn abort(&mut self, pid: i64) {
        if let Some(first) = self.active.remove(&pid) {
            let _previous = self.completed.insert((pid, first));
        }
    }
}

/// What a poll collects while replies are applied.
pub(super) struct FetchRound<'a> {
    pub(super) out: &'a mut Vec<FetchedRecord>,
    pub(super) out_bytes: &'a mut usize,
    /// Partitions whose leader epoch the broker rejected.
    pub(super) fenced: &'a mut Vec<(Arc<str>, i32)>,
    /// Partitions that need a ListOffsets lookup before they can be read.
    pub(super) need_offsets: &'a mut Vec<(Arc<str>, i32, i64)>,
    pub(super) completed: &'a mut PartitionMap<()>,
    /// Set once `buffer_memory` is full. The rest stays framed or is fetched again.
    pub(super) budget_reached: &'a mut bool,
}

/// One topic of a reply while its partitions are applied.
struct TopicReply {
    node: i32,
    name: Arc<str>,
    record_topic: TopicName,
    /// Partitions already applied, kept only when one could repeat.
    seen: Option<HashSet<i32>>,
    /// Cached leaders, read on first use.
    leaders: Option<Vec<i32>>,
    leaders_live: bool,
    node_known: bool,
    /// Poll window for a reply that holds one partition and nothing else.
    window: Option<usize>,
    /// Partitions whose buffered records no longer follow the cursor.
    dropped: Vec<i32>,
    records: u64,
    bytes: u64,
}

/// Offsets that decide which records of a partition are delivered.
struct Visibility {
    /// The cursor when the reply is applied.
    position: i64,
    log_start: i64,
    high_watermark: i64,
    /// Set for a read-committed consumer when the broker reports it.
    stable_offset: Option<i64>,
}

impl Visibility {
    /// First offset that must not be delivered yet.
    fn end(&self) -> i64 {
        self.stable_offset.map_or(self.high_watermark, |stable| {
            cap_fetch_cursor(stable, self.high_watermark)
        })
    }

    fn past_stable(&self, offset: i64) -> bool {
        self.stable_offset.is_some_and(|stable| offset >= stable)
    }
}

/// Where the partition's cursor moves once its batches are applied.
struct NextOffset {
    offset: Option<i64>,
    epoch: i32,
}

impl NextOffset {
    fn raise(&mut self, offset: i64, epoch: i32) {
        self.offset = Some(self.offset.map_or(offset, |current| current.max(offset)));
        self.epoch = epoch;
    }
}

/// Records and key/value bytes one batch added to the output.
#[derive(Default)]
struct BatchTotals {
    records: u64,
    bytes: u64,
}

impl BatchTotals {
    fn add(&mut self, key_len: usize, value_len: usize) {
        self.records = self.records.saturating_add(1);
        let bytes = u64::try_from(key_len.saturating_add(value_len)).unwrap_or(u64::MAX);
        self.bytes = self.bytes.saturating_add(bytes);
    }
}

/// An uncompressed batch copied without the full decoder.
struct PlainBatch {
    totals: BatchTotals,
    /// Offset after the last delivered record.
    delivered_end: Option<i64>,
    /// Offset after the whole batch.
    end: i64,
    epoch: i32,
}

impl Consumer {
    pub(super) async fn decode_fetch_reply(&mut self, reply: FetchReply) -> DecodedFetchReply {
        let mut recovery = None;
        let session = self.fetch_sessions.get_mut(&reply.node);
        let mut session = session;
        let mut retained_topics = Vec::new();
        let body = async {
            let mut bytes = reply.body?;
            let full = session.as_ref().is_some_and(|s| s.metadata.is_full());
            if let Some(session) = session.as_mut() {
                if let Err(error) = session.response(&bytes, reply.version) {
                    if let Error::Broker { code, .. } = &error {
                        recovery = match *code {
                            error::FETCH_SESSION_ID_NOT_FOUND
                            | error::INVALID_FETCH_SESSION_EPOCH => Some(FetchRetry::Session),
                            error::FETCH_SESSION_TOPIC_ID_ERROR => Some(FetchRetry::Backoff),
                            _ => None,
                        };
                    }
                    return Err(error);
                }
            }
            let scratch = std::mem::take(&mut self.spare_fetch_topics);
            let mut metadata = DecodeMetadataBudget::with_limit(self.cfg.fetch_metadata_max_bytes);
            let (topics, retained, raw, endpoints, _, _, throttle) =
                decode_fetch_response_raw_with_budget(
                    &mut bytes,
                    reply.version,
                    scratch,
                    &mut metadata,
                )?;
            retained_topics = retained;
            let mut batches = SlotList::try_with_budget(raw.len(), &mut metadata)?;
            for partitions in raw {
                let mut split = SlotList::try_with_budget(partitions.len(), &mut metadata)?;
                for bytes in partitions {
                    let batch =
                        split_record_batches_cooperative_with_budget(bytes, &mut metadata).await?;
                    split.try_push_with_budget(batch, &mut metadata)?;
                }
                batches.try_push_with_budget(split, &mut metadata)?;
            }
            if reply.version >= 7 {
                if let Some(session) = session.as_mut() {
                    // Apache treats an empty throttled full response as a
                    // declined session. The quota scheduler owns the next wait.
                    if full && throttle > 0 && topics.is_empty() {
                        session.metadata = FetchMetadata::INITIAL;
                    } else if let Err(error) =
                        session.validate_partitions(&topics, reply.version, full, &mut metadata)
                    {
                        let error = match error {
                            SessionValidationError::Budget(error) => {
                                return Err(Error::protocol(format!(
                                    "fetch session metadata: {error}"
                                )));
                            }
                            SessionValidationError::Invalid(error) => error,
                        };
                        if full {
                            session.metadata = FetchMetadata::INITIAL;
                        }
                        recovery = Some(FetchRetry::Session);
                        if topics.capacity() > retained_topics.capacity() {
                            retained_topics = topics;
                        }
                        return Err(error);
                    }
                }
            }
            Ok(FetchBody {
                topics,
                batches,
                endpoints,
                metadata,
                stale: PartitionMap::new(),
            })
        }
        .await;
        if body.is_err() {
            if let Some(session) = session {
                session.reset();
            }
        }
        self.park_fetch_topics(retained_topics);
        DecodedFetchReply {
            node: reply.node,
            body,
            recovery,
            early: reply.early,
        }
    }

    /// Deliver the records of one reply and move the cursors past them.
    ///
    /// Later batches stay framed once `buffer_memory` is full.
    pub(super) async fn apply_fetch_body(
        &mut self,
        node: i32,
        body: FetchBody,
        round: &mut FetchRound<'_>,
    ) -> Result<FetchRetry> {
        let FetchBody {
            topics: fetched,
            batches,
            endpoints,
            mut metadata,
            stale,
        } = body;
        let mut declared = 0usize;
        let mut saw_batch = false;
        for batch in batches.iter().flatten().flatten() {
            saw_batch = true;
            declared = declared.saturating_add(batch.reserve_hint());
        }
        metadata.charge::<FetchedRecord>(round.out.capacity())?;
        reserve_fetch_records(
            round.out,
            declared,
            saw_batch,
            self.last_fetch_records,
            &mut metadata,
        )?;
        self.cluster.apply_node_endpoints(&endpoints);
        self.ensure_cursor_index();

        let sole_partition = match fetched.as_slice() {
            [] => true,
            [topic] => topic.partitions.len() <= 1,
            _ => false,
        };
        let window = self
            .cfg
            .max_poll_records
            .map(|cap| cap.saturating_mul(2).max(1024))
            .filter(|window| {
                node >= 0
                    && sole_partition
                    && declared > *window
                    && self.assigned.len() == 1
                    && round.out.is_empty()
                    && self.pending.is_empty()
                    && self.retained.is_empty()
            });
        // A partition listed twice must not rewind the cursor or deliver
        // twice. A topic that appears once, with partition indexes in
        // increasing order, cannot repeat and needs no set.
        let repeated = self.repeated_topics(&fetched, &mut metadata)?;
        let mut seen_partitions: HashMap<Arc<str>, HashSet<i32>> = HashMap::new();
        let mut retry = FetchRetry::None;
        for (topic, topic_batches) in fetched.iter().zip(batches) {
            let Some(name) = self.fetch_topic_arc(&topic.topic, topic.topic_id)? else {
                continue;
            };
            let unique = sole_partition
                || (partitions_strictly_increase(&topic.partitions)
                    && repeated
                        .as_ref()
                        .is_some_and(|names| !names.contains(name.as_ref())));
            let seen = (!unique).then(|| seen_partitions.remove(name.as_ref()).unwrap_or_default());
            let mut reply = TopicReply {
                node,
                record_topic: TopicName::shared(&name),
                name,
                seen,
                leaders: None,
                leaders_live: true,
                node_known: self.broker_known(node),
                window,
                dropped: Vec::new(),
                records: 0,
                bytes: 0,
            };
            // Another reply can fill the buffer first. This one stays framed.
            let full = *round.budget_reached;
            let applied = self
                .apply_fetch_topic(
                    topic,
                    topic_batches,
                    &stale,
                    &mut reply,
                    round,
                    &mut metadata,
                )
                .await;
            self.drop_pending_partitions(&reply.name, &mut reply.dropped);
            retry = retry.merge(applied?);
            self.add_fetch_totals(&reply.name, reply.records, reply.bytes);
            if let Some(parts) = reply.seen.filter(|parts| !parts.is_empty()) {
                let _ =
                    fetch_hash_map_insert(&mut seen_partitions, reply.name, parts, &mut metadata)?;
            }
            if *round.budget_reached && !full {
                break;
            }
        }
        self.park_fetch_topics(fetched);
        Ok(retry)
    }

    /// Topics listed more than once, or `None` when a topic could not be resolved.
    fn repeated_topics(
        &self,
        fetched: &[FetchedTopic],
        metadata: &mut DecodeMetadataBudget,
    ) -> Result<Option<HashSet<Arc<str>>>> {
        let mut repeated = HashSet::new();
        if fetched.len() <= 1 {
            return Ok(Some(repeated));
        }
        if fetched.len() > 16 {
            let trusted = note_repeated_fetch_topics(
                fetched,
                |name, id| self.fetch_topic_arc(name, id),
                &mut repeated,
                metadata,
            )?;
            return Ok(trusted.then_some(repeated));
        }
        // A short list is compared in place, without a hash table.
        let mut names: [Option<Arc<str>>; 16] = std::array::from_fn(|_| None);
        for (index, topic) in fetched.iter().enumerate() {
            let Ok(name) = self.fetch_topic_arc(&topic.topic, topic.topic_id) else {
                return Ok(None);
            };
            let Some(name) = name else {
                continue;
            };
            if names.iter().flatten().any(|earlier| *earlier == name) {
                let _ = fetch_hash_set_insert(&mut repeated, Arc::clone(&name), metadata)?;
            }
            if let Some(slot) = names.get_mut(index) {
                *slot = Some(name);
            }
        }
        Ok(Some(repeated))
    }

    async fn apply_fetch_topic(
        &mut self,
        topic: &FetchedTopic,
        batches: SlotList<BatchList>,
        stale: &PartitionMap<()>,
        reply: &mut TopicReply,
        round: &mut FetchRound<'_>,
        metadata: &mut DecodeMetadataBudget,
    ) -> Result<FetchRetry> {
        let full = *round.budget_reached;
        let mut retry = FetchRetry::None;
        for (part, batches) in topic.partitions.iter().zip(batches) {
            let Some(position) = self.cursor_at(&reply.name, part.partition) else {
                continue;
            };
            if stale.contains(&reply.name, part.partition) {
                continue;
            }
            if let Some(seen) = reply.seen.as_mut() {
                if !fetch_hash_set_insert(seen, part.partition, metadata)? {
                    continue;
                }
            }
            if full {
                if part.error_code == 0 {
                    self.retain_held(&reply.name, part, batches, HeldReplay::Whole);
                }
                continue;
            }
            if let Some(next) = self.recover_partition(part, position, reply, round).await? {
                retry = retry.merge(next);
                continue;
            }
            self.apply_fetch_partition(part, batches, position, reply, round, metadata)
                .await?;
            if *round.budget_reached {
                break;
            }
        }
        Ok(retry)
    }

    /// Handle a partition that cannot be read at `position`.
    ///
    /// Returns `None` when its records can be applied.
    async fn recover_partition(
        &mut self,
        part: &FetchedPartition,
        position: i64,
        reply: &mut TopicReply,
        round: &mut FetchRound<'_>,
    ) -> Result<Option<FetchRetry>> {
        let partition = part.partition;
        if self.cfg.rack.is_some() {
            if let Some(replica) = part
                .preferred_read_replica()
                .filter(|replica| *replica != reply.node)
            {
                let _prev = self
                    .preferred
                    .insert_shared(&reply.name, partition, replica);
                return Ok(Some(FetchRetry::Redirect));
            }
        }
        match part.error_code {
            0 => {}
            error::OFFSET_OUT_OF_RANGE => {
                return self.redirect_or_reset(part, reply, round).map(Some);
            }
            error::FENCED_LEADER_EPOCH | error::UNKNOWN_LEADER_EPOCH => {
                round.fenced.push((Arc::clone(&reply.name), partition));
                return Ok(Some(FetchRetry::None));
            }
            code => {
                let failed = Error::broker(code, format!("{}-{partition}", reply.name));
                if !failed.is_retriable() {
                    return Err(failed);
                }
                return Ok(Some(self.leave_fetch_leader(part, reply).await));
            }
        }
        if part.is_diverging_epoch() && part.diverging_end_offset >= 0 {
            self.advance_indexed(&reply.name, partition, part.diverging_end_offset);
            self.set_last_fetched_epoch(&reply.name, partition, part.diverging_epoch);
            reply.dropped.push(partition);
            return Ok(Some(FetchRetry::Redirect));
        }
        if position_past_high_watermark(position, part.high_watermark)
            || position_before_log_start(position, part.log_start_offset)
        {
            return self.redirect_or_reset(part, reply, round).map(Some);
        }
        Ok(None)
    }

    /// Drop the socket of a broker that no longer serves this partition.
    async fn leave_fetch_leader(
        &mut self,
        part: &FetchedPartition,
        reply: &mut TopicReply,
    ) -> FetchRetry {
        // The follower chosen for the previous leader epoch must not keep
        // serving this partition after the leader moves.
        let _ = self.preferred.remove(&reply.name, part.partition);
        let moved = part.current_leader_id >= 0
            && self.cluster.apply_current_leader(
                &reply.name,
                part.partition,
                part.current_leader_id,
                part.current_leader_epoch,
            );
        if moved {
            self.drop_node(reply.node).await;
            return FetchRetry::Redirect;
        }
        self.note_fetch_redial(reply.node);
        self.cluster.invalidate_topic(&reply.name);
        reply.leaders_live = false;
        self.drop_node(reply.node).await;
        FetchRetry::Backoff
    }

    /// Ask the leader when a follower answered. Reset the offset when the leader did.
    fn redirect_or_reset(
        &mut self,
        part: &FetchedPartition,
        reply: &mut TopicReply,
        round: &mut FetchRound<'_>,
    ) -> Result<FetchRetry> {
        let leaders = reply
            .leaders
            .get_or_insert_with(|| self.cluster.leader_ids(&reply.name).to_vec());
        let is_leader = fetch_response_is_leader(
            leaders,
            reply.leaders_live,
            reply.node_known,
            part.partition,
            reply.node,
        );
        if self.preferred.remove(&reply.name, part.partition).is_some() || !is_leader {
            return Ok(FetchRetry::Redirect);
        }
        self.reset_fetched_offset(part, reply, round)?;
        Ok(FetchRetry::None)
    }

    fn reset_fetched_offset(
        &mut self,
        part: &FetchedPartition,
        reply: &mut TopicReply,
        round: &mut FetchRound<'_>,
    ) -> Result<()> {
        let (name, partition) = (&reply.name, part.partition);
        let (log_start, high_watermark) = (part.log_start_offset, part.high_watermark);
        if log_boundary_conflict(log_start, high_watermark) {
            return Err(Error::protocol(format!(
                "Fetch {name}-{partition} log start {log_start} is past high watermark {high_watermark}"
            )));
        }
        let (offset, timestamp) = match self.cfg.auto_offset_reset {
            crate::AutoOffsetReset::None => {
                return Err(Error::broker(
                    error::OFFSET_OUT_OF_RANGE,
                    format!("{name}-{partition}"),
                ));
            }
            crate::AutoOffsetReset::Earliest => (log_start, crate::EARLIEST_TIMESTAMP),
            crate::AutoOffsetReset::Latest => (high_watermark, crate::LATEST_TIMESTAMP),
        };
        if offset < 0 {
            round
                .need_offsets
                .push((Arc::clone(name), partition, timestamp));
            return Ok(());
        }
        self.advance_indexed(name, partition, offset);
        self.set_last_fetched_epoch(
            name,
            partition,
            crate::RecordBatch::NO_PARTITION_LEADER_EPOCH,
        );
        reply.dropped.push(partition);
        let _ = round.completed.insert_shared(name, partition, ());
        Ok(())
    }

    /// Deliver a readable partition's records and move its cursor.
    async fn apply_fetch_partition(
        &mut self,
        part: &FetchedPartition,
        mut batches: BatchList,
        position: i64,
        reply: &mut TopicReply,
        round: &mut FetchRound<'_>,
        metadata: &mut DecodeMetadataBudget,
    ) -> Result<()> {
        let (name, partition) = (&reply.name, part.partition);
        let read_committed = self.cfg.isolation_level == crate::IsolationLevel::ReadCommitted;
        let visible = Visibility {
            position,
            log_start: part.log_start_offset,
            high_watermark: part.high_watermark,
            stable_offset: Some(part.last_stable_offset)
                .filter(|offset| read_committed && *offset >= 0),
        };
        let mut aborted = if read_committed {
            if !self.aborted.contains(name, partition) {
                let _previous =
                    self.aborted
                        .insert_shared(name, partition, AbortedIntervals::default());
            }
            self.aborted.get_mut(name, partition)
        } else {
            None
        };
        if let Some(state) = aborted.as_deref_mut() {
            state.extend(&part.aborted_transactions);
        }
        let has_aborts = aborted
            .as_ref()
            .is_some_and(|state| !state.active.is_empty() || !state.pending.is_empty());
        // Inspect every batch only when the abort table needs us to
        // distinguish transactional from ordinary producer records.
        let has_txn_headers = has_aborts
            && (aborted
                .as_ref()
                .is_some_and(|state| !state.active.is_empty())
                || batches
                    .iter()
                    .any(|batch| batch.is_transactional() || batch.is_control_batch()));
        let plain_committed =
            visible.stable_offset.is_some() && !has_aborts && visible.high_watermark >= 0;

        let mut deferred = None;
        if let Some(window) = reply
            .window
            .filter(|_| !has_aborts && (!read_committed || plain_committed))
        {
            deferred = checked_poll_tail(
                &mut batches,
                window,
                position,
                visible.end(),
                self.cfg.buffer_memory,
                part,
                metadata,
            )
            .await;
        }

        let budget = self.cfg.buffer_memory;
        let buffered = self.buffered_bytes;
        let mut next = NextOffset {
            offset: None,
            epoch: crate::RecordBatch::NO_PARTITION_LEADER_EPOCH,
        };
        let mut batches = batches.into_iter();
        while let Some(encoded) = batches.next() {
            let is_control = encoded.is_control_batch();
            // The first batch is always delivered, so a poll makes progress.
            let limited =
                budget > 0 && !is_control && !(round.out.is_empty() && self.pending.is_empty());
            let over_budget = |held: usize, extra: usize| {
                limited && buffered.saturating_add(held).saturating_add(extra) > budget
            };
            if over_budget(*round.out_bytes, 0) {
                let rest = std::iter::once(encoded).chain(batches);
                self.retain_held(name, part, rest, HeldReplay::Whole);
                *round.budget_reached = true;
                break;
            }
            let header_end = encoded.header_exclusive_end();
            // An uncompressed frame bounds its decoded key and value bytes.
            // Near the limit, use exact accounting in the full decoder.
            let plain = !is_control
                && !encoded.is_transactional()
                && (!read_committed
                    || (plain_committed
                        && encoded.wholly_before(header_end, visible.end())
                        && !over_budget(*round.out_bytes, encoded.framed_len())));
            let mark = round.out.len();
            if plain {
                let copied = copy_plain_batch(
                    &encoded,
                    partition,
                    &reply.record_topic,
                    &visible,
                    round.out,
                    metadata,
                )
                .await;
                if !matches!(copied, Ok(Some(_))) {
                    round.out.truncate(mark);
                }
                if let Some(copied) = copied? {
                    let bytes = usize::try_from(copied.totals.bytes).unwrap_or(usize::MAX);
                    // A paused partition can still own pending records
                    // when we revisit a held batch for another partition.
                    if over_budget(*round.out_bytes, bytes) {
                        round.out.truncate(mark);
                        let rest = std::iter::once(encoded).chain(batches);
                        let replay = HeldReplay::Waiting {
                            cursor: position,
                            bytes,
                        };
                        self.retain_held(name, part, rest, replay);
                        *round.budget_reached = true;
                        break;
                    }
                    *round.out_bytes = round.out_bytes.saturating_add(bytes);
                    reply.records = reply.records.saturating_add(copied.totals.records);
                    reply.bytes = reply.bytes.saturating_add(copied.totals.bytes);
                    if let Some(end) = copied.delivered_end {
                        next.raise(end, copied.epoch);
                    }
                    if copied.end >= position {
                        next.raise(copied.end, copied.epoch);
                    }
                    continue;
                }
            }

            let batch = encoded
                .decode_shared_cooperative_with_budget(metadata)
                .await?;
            if limited {
                let bytes = batch_records_bytes(&batch.records);
                if over_budget(*round.out_bytes, bytes) {
                    let rest = std::iter::once(encoded).chain(batches);
                    let replay = HeldReplay::Waiting {
                        cursor: position,
                        bytes,
                    };
                    self.retain_held(name, part, rest, replay);
                    *round.budget_reached = true;
                    break;
                }
            }
            if visible.past_stable(batch.base_offset) {
                break;
            }
            let epoch = batch.partition_leader_epoch;
            let batch_end =
                fetch_end_after(header_end, batch.records.last().map(|record| record.offset))?;
            let mut abort_from = None;
            if let Some(state) = aborted.as_deref_mut() {
                state.advance(batch.last_offset());
                if is_abort_marker(&batch) {
                    state.abort(batch.producer_id);
                }
                // No transaction state changes within one decoded data batch.
                if !has_txn_headers || batch.is_transactional() {
                    abort_from = state.active.get(&batch.producer_id).copied();
                }
            }
            let skipped = is_control
                || (has_txn_headers && abort_from.is_some_and(|first| batch.base_offset >= first));
            if !skipped {
                let (totals, reached_stable) = push_records(
                    batch,
                    partition,
                    &reply.record_topic,
                    &visible,
                    abort_from,
                    round,
                    &mut next,
                    metadata,
                )?;
                reply.records = reply.records.saturating_add(totals.records);
                reply.bytes = reply.bytes.saturating_add(totals.bytes);
                if reached_stable {
                    break;
                }
            }
            if batch_end >= position {
                next.raise(batch_end, epoch);
            }
        }

        if let Some((held, bytes)) = deferred {
            self.retained_bytes = self.retained_bytes.saturating_add(bytes);
            let _previous = self.retained.insert_shared(name, partition, held);
        }
        if let Some(offset) = next.offset {
            // A compacted batch can end beyond the stable offset even
            // when every remaining record is visible. Keep an explicit
            // seek past that boundary in place until the log catches up.
            let offset = cap_fetch_cursor(offset, visible.end()).max(position);
            self.advance_indexed(name, partition, offset);
            self.set_last_fetched_epoch(name, partition, next.epoch);
        }
        if next.offset.is_some() || !*round.budget_reached {
            let _ = round.completed.insert_shared(name, partition, ());
        }
        Ok(())
    }

    fn park_fetch_topics(&mut self, topics: Vec<FetchedTopic>) {
        if topics.capacity() > self.spare_fetch_topics.capacity() {
            self.spare_fetch_topics = topics;
        }
    }
}

/// Copy an uncompressed batch of short-key records straight from its frame.
///
/// Returns `None` when the batch needs the full decoder. Records pushed before
/// that, or before an error, are left for the caller to truncate.
async fn copy_plain_batch(
    encoded: &EncodedBatch,
    partition: i32,
    topic: &TopicName,
    visible: &Visibility,
    out: &mut Vec<FetchedRecord>,
    metadata: &mut DecodeMetadataBudget,
) -> Result<Option<PlainBatch>> {
    let visible_end = visible.end();
    let mut totals = BatchTotals::default();
    let mut hidden = false;
    // Last record in the batch, including ones below the position. A
    // compacted gap can make that offset plus one larger than `base + count`.
    let mut last_offset = None;
    let mut delivered_end: Option<i64> = None;
    let mut failed = None;
    let visited = encoded
        .try_visit_short_keys_cooperative(|rec, batch| {
            last_offset = Some(rec.offset);
            // A record delta can exceed lastOffsetDelta. A read-committed
            // consumer replays that batch with the full visibility checks.
            if !record_is_visible(rec.offset, visible_end) {
                hidden = true;
                return;
            }
            if rec.offset < visible.position
                || !record_is_retained(rec.offset, visible.log_start)
                || failed.is_some()
            {
                return;
            }
            let Some(end) = exclusive_fetch_offset(rec.offset) else {
                failed = Some(Error::protocol("fetch cursor overflow"));
                return;
            };
            if let Err(error) = grow_fetch_records(out, metadata) {
                failed = Some(error);
                return;
            }
            let key_len = rec.key.as_ref().map_or(0, |(_, len)| usize::from(*len));
            let value_len = rec.value.as_ref().map_or(0, Bytes::len);
            totals.add(key_len, value_len);
            delivered_end = Some(delivered_end.map_or(end, |current| current.max(end)));
            out.push(FetchedRecord {
                topic: topic.clone(),
                partition,
                offset: rec.offset,
                timestamp: if batch.timestamp_type == TimestampType::LogAppendTime {
                    batch.max_timestamp
                } else {
                    rec.timestamp
                },
                timestamp_type: batch.timestamp_type,
                key: rec.key.map(|(bytes, len)| RecordBytes::Short(bytes, len)),
                value: rec.value,
                headers: Vec::new(),
                leader_epoch: (batch.partition_leader_epoch >= 0)
                    .then_some(batch.partition_leader_epoch),
            });
        })
        .await?;
    if let Some(error) = failed {
        return Err(error);
    }
    let Some(batch) = visited.filter(|_| !hidden || visible.stable_offset.is_none()) else {
        return Ok(None);
    };
    Ok(Some(PlainBatch {
        totals,
        delivered_end,
        end: fetch_end_after(encoded.header_exclusive_end(), last_offset)?,
        epoch: batch.partition_leader_epoch,
    }))
}

/// Deliver the visible records of a decoded batch.
///
/// Returns true when the batch crosses the last stable offset.
#[expect(
    clippy::too_many_arguments,
    reason = "the batch, its partition and the poll it is delivered to"
)]
fn push_records(
    batch: RecordBatch,
    partition: i32,
    topic: &TopicName,
    visible: &Visibility,
    abort_from: Option<i64>,
    round: &mut FetchRound<'_>,
    next: &mut NextOffset,
    metadata: &mut DecodeMetadataBudget,
) -> Result<(BatchTotals, bool)> {
    let mut totals = BatchTotals::default();
    let mut reached_stable = false;
    let timestamp_type = batch.timestamp_type();
    let append_time =
        (timestamp_type == TimestampType::LogAppendTime).then_some(batch.max_timestamp());
    let epoch = batch.partition_leader_epoch;
    let record_capacity = batch.records.capacity();
    for rec in batch.records {
        if visible.past_stable(rec.offset) {
            reached_stable = true;
            break;
        }
        if !record_is_visible(rec.offset, visible.high_watermark) {
            break;
        }
        if rec.offset < visible.position {
            continue;
        }
        let end = exclusive_fetch_offset(rec.offset)
            .ok_or_else(|| Error::protocol("fetch cursor overflow"))?;
        next.raise(cap_fetch_cursor(end, visible.high_watermark), epoch);
        if !record_is_retained(rec.offset, visible.log_start)
            || abort_from.is_some_and(|first| rec.offset >= first)
        {
            continue;
        }
        *round.out_bytes = round.out_bytes.saturating_add(single_record_bytes(&rec));
        totals.add(
            rec.key.as_ref().map_or(0, Bytes::len),
            rec.value.as_ref().map_or(0, Bytes::len),
        );
        grow_fetch_records(round.out, metadata)?;
        round.out.push(FetchedRecord {
            topic: topic.clone(),
            partition,
            offset: rec.offset,
            timestamp: append_time.unwrap_or(rec.timestamp),
            timestamp_type,
            key: rec.key.map(RecordBytes::from),
            value: rec.value,
            headers: rec.headers,
            leader_epoch: (epoch >= 0).then_some(epoch),
        });
    }
    // The record vector has been consumed and freed. Header vectors
    // moved into returned records stay charged to the response.
    metadata.release::<Record>(record_capacity)?;
    Ok((totals, reached_stable))
}

fn is_abort_marker(batch: &crate::protocol::records::RecordBatch) -> bool {
    if !batch.is_control_batch() {
        return false;
    }
    batch
        .records
        .first()
        .and_then(|r| r.key.as_ref())
        .is_some_and(|k| {
            crate::protocol::records::ControlRecordType::parse(k)
                .is_ok_and(|t| t == crate::protocol::records::ControlRecordType::Abort)
        })
}

/// A successful Fetch whose position is past the high watermark was truncated
/// without an out-of-range error. The high watermark itself is still readable.
pub(super) fn position_past_high_watermark(position: i64, high_watermark: i64) -> bool {
    high_watermark >= 0 && position > high_watermark
}

/// The requested offset was deleted when it is below a known log start.
pub(super) fn position_before_log_start(position: i64, log_start: i64) -> bool {
    log_start >= 0 && position < log_start
}

/// A log start past the high watermark cannot be used to reset a fetch.
fn log_boundary_conflict(log_start: i64, high_watermark: i64) -> bool {
    log_start >= 0 && high_watermark >= 0 && log_start > high_watermark
}

/// A record is visible when it is strictly below a known high watermark.
fn record_is_visible(offset: i64, high_watermark: i64) -> bool {
    high_watermark < 0 || offset < high_watermark
}

/// A record remains in the log when it is at or after a known log start.
fn record_is_retained(offset: i64, log_start: i64) -> bool {
    log_start < 0 || offset >= log_start
}

/// Offset after `offset`. [`i64::MAX`] has no exclusive end.
pub(super) fn exclusive_fetch_offset(offset: i64) -> Option<i64> {
    offset.checked_add(1)
}

/// Fetch cursor after a batch.
///
/// The end is the later of the last record's exclusive offset and the
/// header's exclusive end (`baseOffset + lastOffsetDelta + 1`). Compaction
/// keeps that header end after it deletes the tail, so a cursor that stopped
/// on the last remaining record would fetch the same batch again. A header
/// end that does not fit must not fail the fetch when the last record still
/// has an end.
fn fetch_end_after(header_end: Option<i64>, last_record: Option<i64>) -> Result<i64> {
    let from_record = match last_record {
        Some(offset) => Some(
            exclusive_fetch_offset(offset)
                .ok_or_else(|| Error::protocol("fetch cursor overflow"))?,
        ),
        None => None,
    };
    match (from_record, header_end) {
        (Some(record_end), Some(header_end)) => Ok(record_end.max(header_end)),
        (Some(record_end), None) => Ok(record_end),
        (None, Some(header_end)) => Ok(header_end),
        (None, None) => Err(Error::protocol("fetch cursor overflow")),
    }
}

/// Fetch cursor after a decoded batch that has no header `lastOffsetDelta`.
///
/// The count end stands in for that header. The live fetch path reads the
/// header end from the framed batch instead.
#[cfg(test)]
fn batch_fetch_end(batch: &crate::RecordBatch) -> Result<i64> {
    let count_end = i64::try_from(batch.records.len())
        .ok()
        .and_then(|count| batch.base_offset.checked_add(count));
    fetch_end_after(count_end, batch.records.last().map(|record| record.offset))
}

/// Reserve a bounded initial hint; declared counts are controlled by the peer.
pub(super) fn reserve_fetch_records(
    out: &mut Vec<FetchedRecord>,
    declared: usize,
    saw_batch: bool,
    previous: usize,
    metadata: &mut DecodeMetadataBudget,
) -> Result<()> {
    let hint = if declared > 0 {
        declared
    } else if saw_batch {
        previous
    } else {
        0
    };
    let additional = hint.min(previous.max(1024));
    let target = out
        .len()
        .saturating_add(additional)
        .min(metadata.remaining_slots::<FetchedRecord>());
    metadata.reserve(out, target)
}

fn grow_fetch_records(
    out: &mut Vec<FetchedRecord>,
    metadata: &mut DecodeMetadataBudget,
) -> Result<()> {
    if out.len() == out.capacity() {
        let maximum = metadata.remaining_slots::<FetchedRecord>();
        let target = out.capacity().saturating_mul(2).max(4).min(maximum);
        if target <= out.capacity() {
            return Err(Error::protocol(
                "fetch response metadata exceeds maximum allowable size",
            ));
        }
        metadata.reserve(out, target)?;
    }
    Ok(())
}

pub(super) fn note_fetch_records(previous: &mut usize, count: usize) {
    *previous = count;
}

/// Do not advance a fetch cursor to or past a known high watermark.
pub(super) fn cap_fetch_cursor(next: i64, high_watermark: i64) -> i64 {
    if high_watermark >= 0 {
        next.min(high_watermark)
    } else {
        next
    }
}

/// First copy of a fetch partition wins. A later copy is ignored.
///
/// The topic name is stored once. Later partitions of that topic only record
/// the partition index.
#[cfg(test)]
pub(super) fn take_fetch_partition(
    seen: &mut HashMap<Arc<str>, HashSet<i32>>,
    topic: &Arc<str>,
    partition: i32,
) -> bool {
    if let Some(parts) = seen.get_mut(topic.as_ref()) {
        return parts.insert(partition);
    }
    let mut parts = HashSet::new();
    let inserted = parts.insert(partition);
    let _ = seen.insert(Arc::clone(topic), parts);
    inserted
}

/// A negative offset is the reset marker, not a consumable position.
pub(super) fn defined_position(offset: i64) -> Option<i64> {
    if offset < 0 {
        None
    } else {
        Some(offset)
    }
}

/// Bytes of records being put back into the fetch buffer.
///
/// Each record contributes its key, value, and header bytes.
pub(super) fn sum_fetched_bytes(records: &[FetchedRecord]) -> usize {
    let mut sum = 0usize;
    for record in records {
        sum = sum.saturating_add(record_bytes(record));
    }
    sum
}

/// Return `records` to the caller, running consume interceptors when any are installed.
///
/// An empty interceptor list does not copy the records. A list runs each
/// interceptor in order. The records stay in the order the last interceptor returned.
pub(crate) fn deliver_records(
    interceptors: &crate::interceptor::ConsumerInterceptors,
    records: ConsumerRecords,
) -> ConsumerRecords {
    if interceptors.is_empty() {
        records
    } else {
        ConsumerRecords::from(interceptors.on_consume(records.records))
    }
}

#[cfg(test)]
mod tests;
