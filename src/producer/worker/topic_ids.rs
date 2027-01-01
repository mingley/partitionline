//! Topic ids in Produce requests.

use crate::protocol::records::SlotList;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

type ProduceTopicId = (Arc<str>, [u8; 16]);

/// The topic ids of one request. One topic needs no allocation.
pub(crate) type ProduceTopicIds = SlotList<ProduceTopicId>;

/// First id for each topic name. A repeated name keeps that first id. A
/// later topic that reuses an id already kept is an ambiguous UUID. `None`
/// is a missing id and stops the walk. A provided all-zero id is kept: only
/// the metadata lookup treats zero as absent.
pub(crate) fn collect_produce_topic_ids<'a, I>(topics: I) -> Result<ProduceTopicIds, String>
where
    I: IntoIterator<Item = (&'a Arc<str>, Option<[u8; 16]>)>,
{
    let mut identities = ProduceTopicIds::Empty;
    let mut seen_names: HashSet<&str> = HashSet::new();
    let mut seen_ids: HashSet<[u8; 16]> = HashSet::new();
    for (topic, id) in topics {
        if !seen_names.insert(topic.as_ref()) {
            continue;
        }
        let Some(id) = id else {
            return Err(topic.to_string());
        };
        if !seen_ids.insert(id) {
            return Err(format!("{topic} (ambiguous UUID)"));
        }
        identities.push((Arc::clone(topic), id));
    }
    Ok(identities)
}

/// First topic id for each name. A later copy of the same name is ignored,
/// including when the first id is all zeros.
pub(crate) fn fill_topic_ids(
    ids: &[(Arc<str>, [u8; 16])],
    index: &mut HashMap<Arc<str>, [u8; 16]>,
) {
    index.clear();
    for (name, id) in ids {
        if !index.contains_key(name.as_ref()) {
            let _ = index.insert(Arc::clone(name), *id);
        }
    }
}

pub(crate) fn topic_id_for<'a>(
    ids: &'a [(Arc<str>, [u8; 16])],
    index: Option<&'a HashMap<Arc<str>, [u8; 16]>>,
    topic: &Arc<str>,
) -> Option<&'a [u8; 16]> {
    let id = if ids.len() == 1 {
        ids.first().map(|(_, id)| id)
    } else {
        index?.get(topic.as_ref())
    };
    id.filter(|id| **id != [0; 16])
}

/// First name for each non-zero topic id.
pub(crate) fn fill_ids_by_uuid(
    ids: &[(Arc<str>, [u8; 16])],
    index: &mut HashMap<[u8; 16], Arc<str>>,
) {
    index.clear();
    for (name, id) in ids {
        if *id != [0; 16] && !index.contains_key(id) {
            let _ = index.insert(*id, Arc::clone(name));
        }
    }
}

pub(crate) fn name_for_topic_id<'a>(
    ids: &'a [(Arc<str>, [u8; 16])],
    index: Option<&'a HashMap<[u8; 16], Arc<str>>>,
    id: [u8; 16],
) -> Option<&'a str> {
    if id == [0; 16] {
        return None;
    }
    if ids.len() == 1 {
        return ids
            .first()
            .and_then(|(name, sent)| (*sent == id).then_some(name.as_ref()));
    }
    index?.get(&id).map(|name| name.as_ref())
}

#[cfg(test)]
mod tests;
