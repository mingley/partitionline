//! Topic names, ids and subscriptions.

use super::acquisition::AcquisitionMap;
use crate::error::{Error, Result};
use crate::protocol::share::ShareGroupHeartbeatRequest;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

pub(super) fn fill_unique_topic_names(names: &mut Vec<String>, assigned: &[(Arc<str>, i32)]) {
    let mut seen: HashSet<String> = HashSet::new();
    let mut used = 0usize;
    for (topic, _) in assigned {
        let topic = topic.as_ref();
        if !seen.contains(topic) {
            let _ = seen.insert(topic.to_string());
            if let Some(slot) = names.get_mut(used) {
                if slot != topic {
                    slot.clear();
                    slot.push_str(topic);
                }
            } else {
                names.push(topic.to_string());
            }
            used = used.saturating_add(1);
        }
    }
    names.truncate(used);
}

#[cfg(test)]
fn reuse_share_subscription(req: &mut ShareGroupHeartbeatRequest, topics: &[String]) {
    let same = req
        .subscribed_topic_names
        .as_ref()
        .is_some_and(|names| names.as_slice() == topics);
    if !same {
        req.subscribed_topic_names = Some(topics.to_vec());
    }
}

/// Copy the share subscription when it changed.
///
/// An unchanged list keeps its buffer. Each changed name is still copied.
pub(super) fn reuse_share_subscription_locked(
    req: &mut ShareGroupHeartbeatRequest,
    topics: &parking_lot::Mutex<Vec<String>>,
) {
    crate::group::reuse_topic_names_locked(&mut req.subscribed_topic_names, topics);
}

#[cfg(test)]
fn share_topic_name<'a>(
    names: impl IntoIterator<Item = (&'a str, &'a [u8; 16])>,
    id: [u8; 16],
) -> Result<&'a str> {
    share_named(names, id, |name| name.is_empty())
}

/// The subscribed name for one topic id.
///
/// An id that matches nothing is not guessed from the first subscription.
/// An id that matches two names is ambiguous and must not label records.
#[cfg(test)]
pub(super) fn share_topic_by_id(
    topic_ids: &HashMap<Arc<str>, [u8; 16]>,
    id: [u8; 16],
) -> Result<&Arc<str>> {
    share_named(topic_ids.iter(), id, |name| name.is_empty())
}

/// Index topic ids once so each later name lookup is one map read.
///
/// A topic id stored for two names stays a duplicate. An empty name stays
/// unusable. Names that are already stored keep their allocation.
pub(super) fn index_share_topic_ids(
    ids: &HashMap<Arc<str>, [u8; 16]>,
) -> HashMap<[u8; 16], Option<Arc<str>>> {
    let mut by_id = HashMap::with_capacity(ids.len().min(4096));
    for (name, id) in ids {
        if by_id.len() == by_id.capacity() {
            by_id.reserve(ids.len().saturating_sub(by_id.len()).min(4096));
        }
        match by_id.entry(*id) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                let _stored = slot.insert(Some(Arc::clone(name)));
            }
            std::collections::hash_map::Entry::Occupied(mut slot) => {
                let _stored = slot.insert(None);
            }
        }
    }
    by_id
}

pub(super) fn share_topic_from_index(
    index: &HashMap<[u8; 16], Option<Arc<str>>>,
    id: [u8; 16],
) -> Result<Arc<str>> {
    match index.get(&id) {
        Some(Some(name)) if !name.is_empty() => Ok(Arc::clone(name)),
        Some(None) => Err(Error::protocol("share topic id is assigned to two names")),
        _ => Err(Error::protocol("share topic id has no subscribed name")),
    }
}

pub(super) fn share_topic_name_from_index(
    index: &HashMap<[u8; 16], Option<Arc<str>>>,
    id: [u8; 16],
) -> Result<crate::consumer::TopicName> {
    Ok(crate::consumer::TopicName::shared(&share_topic_from_index(
        index, id,
    )?))
}

/// Topic stored for a fetched share record.
///
/// A short name is copied inline. A long name clones the assignment's allocation.
#[cfg(test)]
fn topic_name_for_fetch(
    topic_ids: &HashMap<Arc<str>, [u8; 16]>,
    id: [u8; 16],
) -> Result<crate::consumer::TopicName> {
    Ok(crate::consumer::TopicName::shared(share_topic_by_id(
        topic_ids, id,
    )?))
}

#[cfg(test)]
fn share_named<'a, N>(
    names: impl IntoIterator<Item = (N, &'a [u8; 16])>,
    id: [u8; 16],
    empty: impl Fn(&N) -> bool,
) -> Result<N> {
    let mut found = None;
    for (name, stored) in names {
        if *stored != id {
            continue;
        }
        if found.is_some() {
            return Err(Error::protocol("share topic id is assigned to two names"));
        }
        found = Some(name);
    }
    match found {
        Some(name) if !empty(&name) => Ok(name),
        _ => Err(Error::protocol("share topic id has no subscribed name")),
    }
}

/// True when a refresh would leave every stored id unchanged.
///
/// A steady poll then skips cloning the topic-name list.
/// True when stored topic ids still match metadata.
///
/// The first stale id stops the walk.
pub(super) fn share_topic_ids_current<T, M>(
    stored_map: &HashMap<Arc<str>, [u8; 16]>,
    assigned: &[(T, i32)],
    metadata: &HashMap<M, [u8; 16]>,
) -> bool
where
    T: AsRef<str>,
    M: std::borrow::Borrow<str> + std::hash::Hash + Eq,
{
    for (name, stored) in stored_map {
        let next = metadata.get(name.as_ref()).copied();
        if let Some(id) = refreshed_share_topic_id(Some(*stored), next) {
            if id != *stored {
                return false;
            }
        }
    }
    for (topic, _) in assigned {
        let topic = topic.as_ref();
        if !stored_map.contains_key(topic)
            && refreshed_share_topic_id(None, metadata.get(topic).copied()).is_some()
        {
            return false;
        }
    }
    true
}

/// Metadata id when it is present, otherwise the id stored at assignment.
fn refreshed_share_topic_id(
    stored: Option<[u8; 16]>,
    metadata: Option<[u8; 16]>,
) -> Option<[u8; 16]> {
    match metadata.filter(|id| *id != [0; 16]) {
        Some(id) => Some(id),
        None => stored.filter(|id| *id != [0; 16]),
    }
}

/// A new non-zero metadata id replaces the id captured with the assignment.
fn share_topic_recreated(stored: [u8; 16], metadata: Option<[u8; 16]>) -> bool {
    metadata.is_some_and(|id| id != [0; 16] && id != stored)
}

/// Replace stored share topic ids from the latest metadata.
///
/// A zero metadata id does not clear a stored id. A changed id drops that
/// topic's acquisitions and is returned so buffered records can be dropped.
pub(super) fn rewrite_share_topic_ids<M>(
    topic_ids: &mut HashMap<Arc<str>, [u8; 16]>,
    assigned: &[(Arc<str>, i32)],
    metadata: &HashMap<M, [u8; 16]>,
    acquisitions: &mut AcquisitionMap,
) -> Vec<Arc<str>>
where
    M: std::borrow::Borrow<str> + std::hash::Hash + Eq,
{
    let mut names = Vec::with_capacity(topic_ids.len());
    for name in topic_ids.keys() {
        names.push(Arc::clone(name));
    }
    let mut known = HashSet::with_capacity(names.len());
    for name in &names {
        let _inserted = known.insert(name.as_ref());
    }
    let mut extra = Vec::new();
    let mut added = HashSet::new();
    for (topic, _) in assigned {
        if !known.contains(topic.as_ref()) && added.insert(topic.as_ref()) {
            extra.push(Arc::clone(topic));
        }
    }
    drop(known);
    names.extend(extra);
    let mut recreated = Vec::new();
    for topic in names {
        let stored = topic_ids.get(topic.as_ref()).copied();
        let next = metadata.get(topic.as_ref()).copied();
        let Some(id) = refreshed_share_topic_id(stored, next) else {
            continue;
        };
        if stored.is_some_and(|stored| share_topic_recreated(stored, next)) {
            let _removed = acquisitions.remove(topic.as_ref());
            recreated.push(Arc::clone(&topic));
        }
        let _previous = topic_ids.insert(topic, id);
    }
    recreated
}

#[cfg(test)]
mod tests;
