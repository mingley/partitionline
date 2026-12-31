//! Fetch sessions (KIP-227): what each broker already knows.

use crate::error;
use crate::error::{Error, Result};
use crate::protocol::fetch::{
    FetchForgottenTopic, FetchMetadata, FetchPartition, FetchRequestTopic, FetchedTopic,
};
use crate::protocol::records::DecodeMetadataBudget;
use bytes::Bytes;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

/// Topic, topic id, and partition that left a fetch session.
type ForgottenPartition = (Arc<str>, [u8; 16], i32);

pub(super) struct SessionPartition {
    pub(super) id: [u8; 16],
    pub(super) data: FetchPartition,
    /// Prepare generation that last listed this partition.
    pub(super) stamp: u64,
}

type SessionParts = HashMap<i32, SessionPartition>;

type ChangedFetch = HashMap<Arc<str>, ([u8; 16], Vec<FetchPartition>)>;

type SessionIdNames = HashMap<[u8; 16], Arc<str>>;

/// A broker's cached request map is bounded by this consumer's active assignment.
/// Preparing marks the map uncertain until a response arrives, so cancellation
/// cannot reuse an epoch whose request may already have reached the broker.
pub(super) struct BrokerFetchSession {
    pub(super) version: Option<i16>,
    pub(super) metadata: FetchMetadata,
    /// One topic name is shared by every partition of that topic.
    pub(super) partitions: HashMap<Arc<str>, SessionParts>,
    pub(super) awaiting_response: bool,
    /// Bumps on each prepare. A stored partition from an older generation was
    /// not in this request.
    pub(super) stamp: u64,
    /// Reused incremental-request scratch. Drained into the request.
    pub(super) changed: ChangedFetch,
    /// Partition lists from the previous incremental fetch. The next poll
    /// clears and refills one instead of allocating it again.
    pub(super) spare_changed_parts: Vec<Vec<FetchPartition>>,
    /// Topic list from the previous fetch request. The next poll refills it.
    pub(super) spare_request_topics: Vec<SessionFetchTopic>,
    /// Topic id to the stored topic name. Rebuilt when a partition is added,
    /// removed, or given a new id.
    pub(super) id_names: SessionIdNames,
    pub(super) id_names_dirty: bool,
}

impl Default for BrokerFetchSession {
    fn default() -> Self {
        Self {
            version: None,
            metadata: FetchMetadata::INITIAL,
            partitions: HashMap::new(),
            awaiting_response: false,
            stamp: 0,
            changed: HashMap::new(),
            spare_changed_parts: Vec::new(),
            spare_request_topics: Vec::new(),
            id_names: HashMap::new(),
            id_names_dirty: false,
        }
    }
}

pub(super) struct SessionFetchTopic {
    pub(super) topic: Arc<str>,
    pub(super) topic_id: [u8; 16],
    pub(super) partitions: Vec<FetchPartition>,
}

pub(super) struct SessionForgottenTopic {
    pub(super) topic: Arc<str>,
    pub(super) topic_id: [u8; 16],
    pub(super) partitions: Vec<i32>,
}

impl FetchRequestTopic for SessionFetchTopic {
    fn request_topic_name(&self) -> &str {
        &self.topic
    }

    fn request_topic_id(&self) -> &[u8; 16] {
        &self.topic_id
    }

    fn request_partitions(&self) -> &[FetchPartition] {
        &self.partitions
    }
}

impl FetchForgottenTopic for SessionForgottenTopic {
    fn forgotten_name(&self) -> &str {
        &self.topic
    }

    fn forgotten_id(&self) -> &[u8; 16] {
        &self.topic_id
    }

    fn forgotten_partitions(&self) -> &[i32] {
        &self.partitions
    }
}

pub(super) struct SessionFetchRequest {
    pub(super) metadata: FetchMetadata,
    pub(super) topics: Vec<SessionFetchTopic>,
    pub(super) forgotten: Vec<SessionForgottenTopic>,
}

/// Record forgotten session partitions.
///
/// Each partition is still stored under its topic and id.
fn record_session_forgotten(
    forgotten: &mut HashMap<Arc<str>, HashMap<[u8; 16], Vec<i32>>>,
    items: impl IntoIterator<Item = ForgottenPartition>,
) {
    for (topic, id, partition) in items {
        remember_forgotten(forgotten, topic, id, partition);
    }
}

fn remember_forgotten(
    forgotten: &mut HashMap<Arc<str>, HashMap<[u8; 16], Vec<i32>>>,
    topic: Arc<str>,
    id: [u8; 16],
    partition: i32,
) {
    if let Some(ids) = forgotten.get_mut(topic.as_ref()) {
        if let Some(parts) = ids.get_mut(&id) {
            parts.push(partition);
        } else {
            let _ = ids.insert(id, vec![partition]);
        }
        return;
    }
    let mut ids = HashMap::new();
    let _ = ids.insert(id, vec![partition]);
    let _ = forgotten.insert(topic, ids);
}

/// Fetch plan carried into session preparation without copying the topic name.
pub(super) struct PlannedFetch<'a> {
    pub(super) topic: &'a Arc<str>,
    pub(super) topic_id: [u8; 16],
    pub(super) partitions: &'a [FetchPartition],
}

/// One topic stays in an array. A multi-topic fetch owns a vector.
pub(super) enum PlannedList<'a> {
    One([PlannedFetch<'a>; 1]),
    Many(Vec<PlannedFetch<'a>>),
}

impl<'a> PlannedList<'a> {
    pub(super) fn as_slice(&self) -> &[PlannedFetch<'a>] {
        match self {
            Self::One(topic) => topic,
            Self::Many(topics) => topics,
        }
    }
}

pub(super) fn planned_fetch<'a, K>(
    topic: &'a Arc<str>,
    partitions: &'a [FetchPartition],
    overrides: &HashMap<Arc<str>, [u8; 16]>,
    known_ids: &HashMap<K, [u8; 16]>,
) -> PlannedFetch<'a>
where
    K: std::borrow::Borrow<str> + std::hash::Hash + Eq,
{
    PlannedFetch {
        topic_id: overrides
            .get(topic.as_ref())
            .or_else(|| known_ids.get(topic.as_ref()))
            .copied()
            .filter(|id| *id != [0; 16])
            .unwrap_or([0; 16]),
        topic,
        partitions,
    }
}

/// Copy planned fetch partitions.
///
/// Order stays the same. Each partition is still copied.
fn copy_planned_fetch_topics(topics: &[PlannedFetch<'_>]) -> Vec<SessionFetchTopic> {
    let mut out = Vec::with_capacity(topics.len());
    for topic in topics {
        let mut partitions = Vec::with_capacity(topic.partitions.len());
        for partition in topic.partitions {
            partitions.push(partition.clone());
        }
        out.push(SessionFetchTopic {
            topic: Arc::clone(topic.topic),
            topic_id: topic.topic_id,
            partitions,
        });
    }
    out
}

#[derive(Debug)]
pub(super) enum SessionValidationError {
    Invalid(Error),
    Budget(Error),
}

impl fmt::Display for SessionValidationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(error) | Self::Budget(error) => error.fmt(formatter),
        }
    }
}

impl BrokerFetchSession {
    pub(super) fn reset(&mut self) {
        self.metadata = self.metadata.next_close_existing_attempt_new();
        self.awaiting_response = false;
    }

    /// Membership is the session map. The response set only catches duplicates.
    ///
    /// A partition is still checked.
    pub(super) fn validate_partitions(
        &self,
        topics: &[FetchedTopic],
        version: i16,
        full: bool,
        metadata: &mut DecodeMetadataBudget,
    ) -> std::result::Result<(), SessionValidationError> {
        // A full response is complete when those unique members cover every
        // stored partition, so the stored set does not need its own copy.
        let unique = session_response_is_unique(topics, version, &self.id_names, metadata)
            .map_err(SessionValidationError::Budget)?;
        let mut seen = HashSet::new();
        let mut count = 0usize;
        for topic in topics {
            let name = if version >= 13 {
                self.id_names
                    .get(&topic.topic_id)
                    .map(Arc::as_ref)
                    .ok_or_else(|| {
                        SessionValidationError::Invalid(Error::protocol(
                            "Fetch session response has an unexpected topic ID",
                        ))
                    })?
            } else {
                topic.topic.as_str()
            };
            let stored = self.partitions.get(name);
            for partition in &topic.partitions {
                let known = stored.is_some_and(|parts| parts.contains_key(&partition.partition));
                if !known
                    || (!unique
                        && !fetch_hash_set_insert(&mut seen, (name, partition.partition), metadata)
                            .map_err(SessionValidationError::Budget)?)
                {
                    return Err(SessionValidationError::Invalid(Error::protocol(
                        "Fetch session response has an extra or duplicate partition",
                    )));
                }
                if unique {
                    count = count.saturating_add(1);
                }
            }
        }
        if full {
            let mut expected = 0usize;
            for parts in self.partitions.values() {
                expected = expected.saturating_add(parts.len());
            }
            let response = if unique { count } else { seen.len() };
            if response != expected {
                return Err(SessionValidationError::Invalid(Error::protocol(
                    "Fetch full session response is missing partitions",
                )));
            }
        }
        let capacity = seen.capacity();
        drop(seen);
        let released =
            fetch_hash_bytes::<(&str, i32)>(capacity).map_err(SessionValidationError::Budget)?;
        metadata
            .release::<u8>(released)
            .map_err(SessionValidationError::Budget)?;
        Ok(())
    }

    pub(super) async fn prepare(
        &mut self,
        topics: &[PlannedFetch<'_>],
        version: i16,
    ) -> SessionFetchRequest {
        if version < 7 {
            *self = Self::default();
            return SessionFetchRequest {
                metadata: FetchMetadata::LEGACY,
                topics: copy_planned_fetch_topics(topics),
                forgotten: Vec::new(),
            };
        }
        if self.awaiting_response || self.version != Some(version) {
            self.reset();
        }
        self.version = Some(version);
        self.recycle_changed();
        self.stamp = self.stamp.wrapping_add(1);
        if self.stamp == 0 {
            self.clear_session_stamps();
            self.stamp = 1;
        }
        let stamp = self.stamp;
        let full = self.metadata.is_full();
        let mut replaced: Vec<ForgottenPartition> = Vec::new();
        for topic in topics {
            if !self.partitions.contains_key(topic.topic.as_ref()) {
                let _ = self
                    .partitions
                    .insert(Arc::clone(topic.topic), SessionParts::new());
            }
            let mut changed_parts = self.take_changed_parts();
            let mut replaced_here: Vec<([u8; 16], i32)> = Vec::new();
            if let Some(slot) = self.partitions.get_mut(topic.topic.as_ref()) {
                for partition in topic.partitions {
                    if let Some(stored) = slot.get_mut(&partition.partition) {
                        let from_before = stored.stamp != stamp;
                        if from_before && stored.id == topic.topic_id && stored.data == *partition {
                            stored.stamp = stamp;
                            continue;
                        }
                        if stored.id != topic.topic_id {
                            self.id_names_dirty = true;
                        }
                        if !full {
                            if from_before && stored.id != topic.topic_id {
                                replaced_here.push((stored.id, partition.partition));
                            }
                            changed_parts.push(partition.clone());
                        }
                        stored.id = topic.topic_id;
                        stored.data = partition.clone();
                        stored.stamp = stamp;
                    } else {
                        self.id_names_dirty = true;
                        if !full {
                            changed_parts.push(partition.clone());
                        }
                        let _ = slot.insert(
                            partition.partition,
                            SessionPartition {
                                id: topic.topic_id,
                                data: partition.clone(),
                                stamp,
                            },
                        );
                    }
                }
            }
            if self.changed.contains_key(topic.topic.as_ref()) {
                if let Some(entry) = self.changed.get_mut(topic.topic.as_ref()) {
                    entry.0 = topic.topic_id;
                    entry.1.append(&mut changed_parts);
                }
                self.park_changed_parts(changed_parts);
            } else if !changed_parts.is_empty() {
                let _ = self
                    .changed
                    .insert(Arc::clone(topic.topic), (topic.topic_id, changed_parts));
            } else {
                self.park_changed_parts(changed_parts);
            }
            if !replaced_here.is_empty() {
                if let Some((name, _)) = self.partitions.get_key_value(topic.topic.as_ref()) {
                    for (id, partition) in replaced_here {
                        replaced.push((Arc::clone(name), id, partition));
                    }
                }
            }
        }
        let (dropped, membership_changed) = self.drop_unprepared_partitions(stamp, full);
        if membership_changed {
            self.id_names_dirty = true;
        }
        self.refresh_id_names();
        let mut forgotten: HashMap<Arc<str>, HashMap<[u8; 16], Vec<i32>>> = HashMap::new();
        if !full {
            record_session_forgotten(&mut forgotten, replaced.into_iter().chain(dropped));
        }
        let mut built = self.take_request_topics();
        if full {
            built.extend(copy_planned_fetch_topics(topics));
        } else {
            built.extend(self.changed.drain().map(|(topic, (topic_id, partitions))| {
                SessionFetchTopic {
                    topic,
                    topic_id,
                    partitions,
                }
            }));
        }
        let topics = built;
        self.awaiting_response = true;
        let mut forgotten: Vec<_> = forgotten
            .into_iter()
            .flat_map(|(topic, ids)| {
                ids.into_iter().map(move |(topic_id, mut partitions)| {
                    partitions.sort_unstable();
                    SessionForgottenTopic {
                        topic: Arc::clone(&topic),
                        topic_id,
                        partitions,
                    }
                })
            })
            .collect();
        forgotten.sort_by(|a, b| (&a.topic, a.topic_id).cmp(&(&b.topic, b.topic_id)));
        SessionFetchRequest {
            metadata: self.metadata,
            topics,
            forgotten,
        }
    }

    fn recycle_changed(&mut self) {
        let mut drained = std::mem::take(&mut self.changed);
        for (_, (_, parts)) in drained.drain() {
            self.park_changed_parts(parts);
        }
        self.changed = drained;
    }

    fn take_changed_parts(&mut self) -> Vec<FetchPartition> {
        let mut parts = self.spare_changed_parts.pop().unwrap_or_default();
        parts.clear();
        parts
    }

    fn park_changed_parts(&mut self, mut parts: Vec<FetchPartition>) {
        parts.clear();
        if parts.capacity() == 0 {
            return;
        }
        self.spare_changed_parts.push(parts);
    }

    fn take_request_topics(&mut self) -> Vec<SessionFetchTopic> {
        let mut topics = std::mem::take(&mut self.spare_request_topics);
        topics.clear();
        topics
    }

    fn park_request_topics(&mut self, mut topics: Vec<SessionFetchTopic>) {
        topics.clear();
        if topics.capacity() == 0 {
            return;
        }
        if topics.capacity() > self.spare_request_topics.capacity() {
            self.spare_request_topics = topics;
        }
    }

    pub(super) fn reclaim_request_partitions(&mut self, mut request: SessionFetchRequest) {
        for topic in request.topics.drain(..) {
            self.park_changed_parts(topic.partitions);
        }
        self.park_request_topics(request.topics);
    }

    /// Drop stored partitions that this prepare did not list.
    ///
    /// A partition listed in this request stays. An empty topic is removed.
    fn drop_unprepared_partitions(
        &mut self,
        stamp: u64,
        full: bool,
    ) -> (Vec<ForgottenPartition>, bool) {
        let taken = std::mem::take(&mut self.partitions);
        let mut dropped = Vec::new();
        let mut membership_changed = false;
        for (topic, parts) in taken {
            let mut next = SessionParts::new();
            for (partition, stored) in parts {
                if stored.stamp == stamp {
                    let _kept = next.insert(partition, stored);
                } else {
                    membership_changed = true;
                    if !full {
                        dropped.push((Arc::clone(&topic), stored.id, partition));
                    }
                }
            }
            if !next.is_empty() {
                let _stored = self.partitions.insert(topic, next);
            }
        }
        (dropped, membership_changed)
    }

    /// Zero every stored prepare generation.
    ///
    /// This runs when the prepare generation wraps. Each stored partition is
    /// still kept.
    fn clear_session_stamps(&mut self) {
        for parts in self.partitions.values_mut() {
            for stored in parts.values_mut() {
                stored.stamp = 0;
            }
        }
    }

    /// Rebuild the topic-id index.
    ///
    /// The last stored name for an id wins. A clean index is left unchanged.
    fn refresh_id_names(&mut self) {
        if !self.id_names_dirty {
            return;
        }
        self.id_names.clear();
        for (name, parts) in &self.partitions {
            for stored in parts.values() {
                let _stored = self.id_names.insert(stored.id, Arc::clone(name));
            }
        }
        self.id_names_dirty = false;
    }

    pub(super) fn response(&mut self, body: &Bytes, version: i16) -> Result<()> {
        if version < 7 {
            return Ok(());
        }
        let mut header = body.as_ref();
        let result = (|| {
            let _throttle = crate::protocol::buf::get_i32(&mut header)?;
            let code = crate::protocol::buf::get_i16(&mut header)?;
            let id = crate::protocol::buf::get_i32(&mut header)?;
            if code != 0 {
                if code == error::FETCH_SESSION_ID_NOT_FOUND {
                    self.metadata = FetchMetadata::INITIAL;
                }
                return Err(Error::broker(code, "Fetch session"));
            }
            if id < 0 || (!self.metadata.is_full() && id != 0 && id != self.metadata.session_id()) {
                return Err(Error::protocol(
                    "Fetch response has an invalid session identity",
                ));
            }
            self.metadata = if id == FetchMetadata::INVALID_SESSION_ID {
                FetchMetadata::INITIAL
            } else if self.metadata.is_full() {
                FetchMetadata::new_incremental(id)
            } else {
                self.metadata.next_incremental()
            };
            self.awaiting_response = false;
            Ok(())
        })();
        if result.is_err() {
            self.reset();
        }
        result
    }
}

fn session_response_is_unique(
    topics: &[FetchedTopic],
    version: i16,
    ids: &SessionIdNames,
    metadata: &mut DecodeMetadataBudget,
) -> Result<bool> {
    if topics.len() <= 1 {
        return Ok(topics
            .first()
            .is_none_or(|topic| partitions_strictly_increase(&topic.partitions)));
    }
    if topics.len() <= 16 {
        for (index, topic) in topics.iter().enumerate() {
            if !partitions_strictly_increase(&topic.partitions) {
                return Ok(false);
            }
            let Some(name) = session_topic_name(topic, version, ids) else {
                return Ok(false);
            };
            for earlier in topics.iter().take(index) {
                if session_topic_name(earlier, version, ids) == Some(name) {
                    return Ok(false);
                }
            }
        }
        return Ok(true);
    }
    let mut names = HashSet::new();
    let mut unique = true;
    for topic in topics {
        let Some(name) = session_topic_name(topic, version, ids) else {
            unique = false;
            break;
        };
        if !fetch_hash_set_insert(&mut names, name, metadata)?
            || !partitions_strictly_increase(&topic.partitions)
        {
            unique = false;
            break;
        }
    }
    let capacity = names.capacity();
    drop(names);
    metadata.release::<u8>(fetch_hash_bytes::<&str>(capacity)?)?;
    Ok(unique)
}

fn session_topic_name<'a>(
    topic: &'a FetchedTopic,
    version: i16,
    ids: &'a SessionIdNames,
) -> Option<&'a str> {
    if version >= 13 {
        ids.get(&topic.topic_id).map(Arc::as_ref)
    } else {
        Some(topic.topic.as_str())
    }
}

/// Names that appear more than once in one fetch response.
///
/// A topic name is still stored.
// Hash tables expose element capacity rather than allocated bytes. Charge four
// buckets per capacity slot, with 16 control/alignment bytes per bucket. This
// conservatively covers the current table load factor and control array.
fn fetch_hash_bytes<T>(capacity: usize) -> Result<usize> {
    capacity
        .checked_mul(4)
        .and_then(|slots| slots.checked_mul(std::mem::size_of::<T>().saturating_add(16)))
        .ok_or_else(|| Error::protocol("fetch duplicate table size overflow"))
}

fn fetch_hash_reservation<T>(capacity: usize) -> Result<usize> {
    let maximum = capacity
        .checked_add(1)
        .and_then(|n| n.checked_mul(2))
        .ok_or_else(|| Error::protocol("fetch duplicate table size overflow"))?
        .max(7);
    fetch_hash_bytes::<T>(maximum)
}

pub(super) fn fetch_hash_set_insert<T: std::hash::Hash + Eq>(
    set: &mut HashSet<T>,
    item: T,
    metadata: &mut DecodeMetadataBudget,
) -> Result<bool> {
    if set.contains(&item) {
        return Ok(false);
    }
    if set.len() == set.capacity() {
        let old = fetch_hash_bytes::<T>(set.capacity())?;
        let provisional = fetch_hash_reservation::<T>(set.capacity())?;
        metadata.charge::<u8>(provisional)?;
        set.try_reserve(1)
            .map_err(|_| Error::protocol("fetch duplicate set reserve"))?;
        let actual = fetch_hash_bytes::<T>(set.capacity())?;
        if actual > provisional {
            return Err(Error::protocol("fetch duplicate set capacity"));
        }
        metadata.release::<u8>(old.saturating_add(provisional - actual))?;
    }
    Ok(set.insert(item))
}

pub(super) fn fetch_hash_map_insert<K: std::hash::Hash + Eq, V>(
    map: &mut HashMap<K, V>,
    key: K,
    value: V,
    metadata: &mut DecodeMetadataBudget,
) -> Result<Option<V>> {
    if !map.contains_key(&key) && map.len() == map.capacity() {
        let old = fetch_hash_bytes::<(K, V)>(map.capacity())?;
        let provisional = fetch_hash_reservation::<(K, V)>(map.capacity())?;
        metadata.charge::<u8>(provisional)?;
        map.try_reserve(1)
            .map_err(|_| Error::protocol("fetch duplicate map reserve"))?;
        let actual = fetch_hash_bytes::<(K, V)>(map.capacity())?;
        if actual > provisional {
            return Err(Error::protocol("fetch duplicate map capacity"));
        }
        metadata.release::<u8>(old.saturating_add(provisional - actual))?;
    }
    Ok(map.insert(key, value))
}

pub(super) fn note_repeated_fetch_topics<F>(
    fetched: &[FetchedTopic],
    mut resolve: F,
    repeated: &mut HashSet<Arc<str>>,
    metadata: &mut DecodeMetadataBudget,
) -> Result<bool>
where
    F: FnMut(&str, [u8; 16]) -> Result<Option<Arc<str>>>,
{
    let mut once = HashSet::new();
    let mut trust = true;
    for topic in fetched {
        match resolve(topic.topic.as_str(), topic.topic_id) {
            Ok(Some(name)) => {
                if !fetch_hash_set_insert(&mut once, Arc::clone(&name), metadata)? {
                    let _ = fetch_hash_set_insert(repeated, name, metadata)?;
                }
            }
            Ok(None) => {}
            Err(_) => {
                trust = false;
                break;
            }
        }
    }
    let capacity = once.capacity();
    drop(once);
    metadata.release::<u8>(fetch_hash_bytes::<Arc<str>>(capacity)?)?;
    Ok(trust)
}

pub(super) fn partitions_strictly_increase(
    parts: &[crate::protocol::fetch::FetchedPartition],
) -> bool {
    let mut previous = None;
    for part in parts {
        if previous.is_some_and(|earlier| part.partition <= earlier) {
            return false;
        }
        previous = Some(part.partition);
    }
    true
}

#[cfg(test)]
mod tests;
