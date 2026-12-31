//! Range, sticky and cooperative-sticky partition assignment.

use crate::group::sticky;
use std::collections::{BTreeSet, HashMap, HashSet};

/// Split `partitions` across sorted `members` (Java range assignor).
pub fn assign_range(members: &[String], partitions: &[i32]) -> HashMap<String, Vec<i32>> {
    let members: Vec<&str> = members.iter().map(String::as_str).collect();
    assign_range_names(&members, partitions)
}

fn assign_range_names(members: &[&str], partitions: &[i32]) -> HashMap<String, Vec<i32>> {
    let mut order = members.to_vec();
    order.sort_unstable();
    order.dedup();
    let mut partitions: Vec<i32> = partitions.iter().copied().filter(|p| *p >= 0).collect();
    partitions.sort_unstable();
    partitions.dedup();
    let mut out: HashMap<String, Vec<i32>> = HashMap::new();
    for member in &order {
        let _ = out.insert((*member).to_owned(), Vec::new());
    }
    let n = order.len();
    if n == 0 {
        return out;
    }
    let np = partitions.len();
    let base = np / n;
    let extra = np % n;
    let mut idx = 0usize;
    for (i, member) in order.iter().enumerate() {
        let take = base + usize::from(i < extra);
        for _ in 0..take {
            if let Some(p) = partitions.get(idx) {
                if let Some(slot) = out.get_mut(*member) {
                    slot.push(*p);
                }
            }
            idx = idx.saturating_add(1);
        }
    }
    out
}

/// Keep previous assignments when still valid; fill the rest (sticky).
pub fn assign_sticky(
    members: &[String],
    partitions: &[i32],
    prev: &HashMap<String, Vec<i32>>,
) -> HashMap<String, Vec<i32>> {
    let members: Vec<&str> = members.iter().map(String::as_str).collect();
    assign_sticky_from(
        &members,
        partitions,
        prev.iter()
            .map(|(member, parts)| (member.as_str(), parts.as_slice())),
    )
}

fn assign_sticky_from<'a>(
    members: &[&str],
    partitions: &[i32],
    prev: impl IntoIterator<Item = (&'a str, &'a [i32])>,
) -> HashMap<String, Vec<i32>> {
    let member_set: std::collections::HashSet<&str> = members.iter().copied().collect();
    let part_set: std::collections::HashSet<i32> =
        partitions.iter().copied().filter(|p| *p >= 0).collect();
    let mut out: HashMap<String, Vec<i32>> = HashMap::new();
    for m in members {
        let _ = out.insert((*m).to_owned(), Vec::new());
    }
    let mut used = std::collections::HashSet::new();
    for (m, parts) in prev {
        if !member_set.contains(m) {
            continue;
        }
        for p in parts {
            if part_set.contains(p) && used.insert(*p) {
                if let Some(slot) = out.get_mut(m) {
                    slot.push(*p);
                }
            }
        }
    }
    let mut remaining: Vec<i32> = part_set
        .iter()
        .copied()
        .filter(|p| !used.contains(p))
        .collect();
    remaining.sort();
    let mut load: BTreeSet<(usize, &str)> = members
        .iter()
        .copied()
        .map(|member| (out.get(member).map(Vec::len).unwrap_or(0), member))
        .collect();
    for partition in remaining {
        let Some(&(count, member)) = load.iter().next() else {
            break;
        };
        let _ = load.remove(&(count, member));
        if let Some(slot) = out.get_mut(member) {
            slot.push(partition);
        }
        let _ = load.insert((count.saturating_add(1), member));
    }
    rebalance_counts(&mut out);
    out
}

fn rebalance_counts<T: Clone>(out: &mut HashMap<String, Vec<T>>) {
    let mut load: BTreeSet<(usize, String)> = out
        .iter()
        .map(|(member, parts)| (parts.len(), member.clone()))
        .collect();
    while let Some((max_n, max_id)) = load
        .iter()
        .next_back()
        .map(|(count, member)| (*count, member.clone()))
    {
        let Some((min_n, min_id)) = load
            .iter()
            .next()
            .map(|(count, member)| (*count, member.clone()))
        else {
            break;
        };
        if max_id == min_id || max_n <= min_n.saturating_add(1) {
            break;
        }
        let Some(moved) = out.get_mut(&max_id).and_then(Vec::pop) else {
            break;
        };
        if let Some(slot) = out.get_mut(&min_id) {
            slot.push(moved);
        }
        let _ = load.remove(&(max_n, max_id.clone()));
        let _ = load.remove(&(min_n, min_id.clone()));
        let _ = load.insert((max_n.saturating_sub(1), max_id));
        let _ = load.insert((min_n.saturating_add(1), min_id));
    }
}

/// Sticky assignment that does not give a partition to a new owner until the
/// current owner has revoked it (KIP-429 cooperative-sticky).
pub fn assign_cooperative_sticky(
    members: &[String],
    partitions: &[i32],
    prev: &HashMap<String, Vec<i32>>,
) -> HashMap<String, Vec<i32>> {
    cooperative_filter(assign_sticky(members, partitions, prev), prev)
}

pub(super) fn cooperative_filter<T: Eq + std::hash::Hash>(
    computed: HashMap<String, Vec<T>>,
    prev: &HashMap<String, Vec<T>>,
) -> HashMap<String, Vec<T>> {
    let mut owner: HashMap<&T, Option<&str>> = HashMap::new();
    for (member, partitions) in prev {
        for partition in partitions {
            let claimant = owner.entry(partition).or_insert(Some(member.as_str()));
            if *claimant != Some(member.as_str()) {
                *claimant = None;
            }
        }
    }
    let mut out: HashMap<String, Vec<T>> = HashMap::new();
    for (member, owned) in computed {
        let mut kept = Vec::with_capacity(owned.len());
        for partition in owned {
            let revoked = owner
                .get(&partition)
                .is_some_and(|current| *current != Some(member.as_str()));
            if !revoked {
                kept.push(partition);
            }
        }
        let _ = out.insert(member, kept);
    }
    out
}

/// Range-assign each topic independently across every member, then concatenate.
pub fn assign_range_topics(
    members: &[String],
    topics: &[(String, Vec<i32>)],
) -> HashMap<String, Vec<(String, i32)>> {
    let mut out: HashMap<String, Vec<(String, i32)>> = HashMap::new();
    for member in members {
        let _ = out.insert(member.clone(), Vec::new());
    }
    for (topic, parts) in topics {
        for (member, ps) in assign_range(members, parts) {
            if let Some(slot) = out.get_mut(&member) {
                for p in ps {
                    slot.push((topic.clone(), p));
                }
            }
        }
    }
    out
}

/// Sticky-assign each topic independently across every member, then concatenate.
/// For a classic group's cross-topic balance, use [`assign_sticky_subscribed`].
pub fn assign_sticky_topics(
    members: &[String],
    topics: &[(String, Vec<i32>)],
    prev: &HashMap<String, Vec<(String, i32)>>,
) -> HashMap<String, Vec<(String, i32)>> {
    let mut out: HashMap<String, Vec<(String, i32)>> = HashMap::new();
    for member in members {
        let _ = out.insert(member.clone(), Vec::new());
    }
    let names: Vec<&str> = members.iter().map(String::as_str).collect();
    let previous = previous_partitions_by_topic(prev);
    for (topic, parts) in topics {
        let prev_for_topic = sticky_previous(previous.get(topic.as_str()));
        for (member, ps) in assign_sticky_from(&names, parts, prev_for_topic) {
            if let Some(slot) = out.get_mut(&member) {
                for p in ps {
                    slot.push((topic.clone(), p));
                }
            }
        }
    }
    out
}

/// Range-assign each topic among the members subscribed to it (Java RangeAssignor).
pub fn assign_range_subscribed(
    member_subs: &[(String, Vec<String>)],
    topics: &[(String, Vec<i32>)],
) -> HashMap<String, Vec<(String, i32)>> {
    let mut out: HashMap<String, Vec<(String, i32)>> = HashMap::new();
    for (m, _) in member_subs {
        let _ = out.insert(m.clone(), Vec::new());
    }
    let members_by_topic = members_by_topic(member_subs);
    for (topic, parts) in topics {
        let members = members_by_topic
            .get(topic.as_str())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        for (member, ps) in assign_range_names(members, parts) {
            if let Some(slot) = out.get_mut(&member) {
                for p in ps {
                    slot.push((topic.clone(), p));
                }
            }
        }
    }
    out
}

/// `(member_id, owned topic-partitions, generation_id)` for
/// [`resolve_sticky_owned_partitions`].
pub(super) type StickyOwnedClaim = (String, Vec<(String, i32)>, i32);

#[derive(Clone, Copy)]
struct StickyOwner<'a> {
    member: &'a str,
    generation: i32,
}

/// Owned partitions for one member, in the order they were claimed.
///
/// A revoked partition is cleared in place so later claims stay after the
/// partitions that were kept.
struct OwnedParts {
    items: Vec<Option<(String, i32)>>,
    index: HashMap<String, HashMap<i32, usize>>,
}

impl OwnedParts {
    pub(super) fn new() -> Self {
        Self {
            items: Vec::new(),
            index: HashMap::new(),
        }
    }

    pub(super) fn push(&mut self, topic: &str, partition: i32) {
        let slot = self.items.len();
        if let Some(parts) = self.index.get_mut(topic) {
            let _ = parts.insert(partition, slot);
        } else {
            let mut parts = HashMap::new();
            let _ = parts.insert(partition, slot);
            let _ = self.index.insert(topic.to_owned(), parts);
        }
        self.items.push(Some((topic.to_owned(), partition)));
    }

    pub(super) fn revoke(&mut self, topic: &str, partition: i32) {
        let Some(slot) = self
            .index
            .get_mut(topic)
            .and_then(|parts| parts.remove(&partition))
        else {
            return;
        };
        if self.index.get(topic).is_some_and(|parts| parts.is_empty()) {
            let _ = self.index.remove(topic);
        }
        if let Some(item) = self.items.get_mut(slot) {
            *item = None;
        }
    }

    fn into_vec(self) -> Vec<(String, i32)> {
        self.items.into_iter().flatten().collect()
    }
}

fn remember_sticky_owner<'a>(
    owner: &mut HashMap<&'a str, HashMap<i32, StickyOwner<'a>>>,
    topic: &'a str,
    partition: i32,
    claim: StickyOwner<'a>,
) {
    if let Some(parts) = owner.get_mut(topic) {
        let _ = parts.insert(partition, claim);
        return;
    }
    let mut parts = HashMap::new();
    let _ = parts.insert(partition, claim);
    let _ = owner.insert(topic, parts);
}

/// Resolve overlapping owned partitions the way Java
/// `AbstractStickyAssignor.allSubscriptionsEqual` does.
///
/// Each claim is `(member_id, owned topic-partitions, generation_id)`.
/// The higher [`ConsumerProtocolSubscription::generation_id`](crate::protocol::group::ConsumerProtocolSubscription::generation_id) keeps the
/// partition. The same generation revokes it from both members
/// (KAFKA-13081). [`ConsumerProtocolSubscription::DEFAULT_GENERATION`](crate::protocol::group::ConsumerProtocolSubscription::DEFAULT_GENERATION) is
/// unknown.
pub fn resolve_sticky_owned_partitions(
    claims: &[StickyOwnedClaim],
) -> HashMap<String, Vec<(String, i32)>> {
    let mut out: HashMap<String, OwnedParts> = HashMap::new();
    for (member, _, _) in claims {
        if !out.contains_key(member.as_str()) {
            let _ = out.insert(member.clone(), OwnedParts::new());
        }
    }
    let mut owner: HashMap<&str, HashMap<i32, StickyOwner<'_>>> = HashMap::new();
    for (member, owned, generation) in claims {
        for (topic, partition) in owned {
            let current = owner
                .get(topic.as_str())
                .and_then(|parts| parts.get(partition))
                .copied();
            let claim = StickyOwner {
                member: member.as_str(),
                generation: *generation,
            };
            match current {
                None => {
                    if let Some(slot) = out.get_mut(member.as_str()) {
                        slot.push(topic, *partition);
                    }
                    remember_sticky_owner(&mut owner, topic.as_str(), *partition, claim);
                }
                Some(StickyOwner {
                    member: other,
                    generation: other_generation,
                }) => match generation.cmp(&other_generation) {
                    std::cmp::Ordering::Equal => {
                        // A member repeating its own claim keeps the partition.
                        // The same generation from a different member revokes
                        // it from both (KAFKA-13081).
                        if other != member.as_str() {
                            if let Some(other_slot) = out.get_mut(other) {
                                other_slot.revoke(topic, *partition);
                            }
                            remember_sticky_owner(&mut owner, topic.as_str(), *partition, claim);
                        }
                    }
                    std::cmp::Ordering::Greater => {
                        if let Some(other_slot) = out.get_mut(other) {
                            other_slot.revoke(topic, *partition);
                        }
                        if let Some(slot) = out.get_mut(member.as_str()) {
                            slot.push(topic, *partition);
                        }
                        remember_sticky_owner(&mut owner, topic.as_str(), *partition, claim);
                    }
                    std::cmp::Ordering::Less => {}
                },
            }
        }
    }
    out.into_iter()
        .map(|(member, parts)| (member, parts.into_vec()))
        .collect()
}

/// Sticky-assign eligible partitions using each member's total across all topics.
pub fn assign_sticky_subscribed(
    member_subs: &[(String, Vec<String>)],
    topics: &[(String, Vec<i32>)],
    prev: &HashMap<String, Vec<(String, i32)>>,
) -> HashMap<String, Vec<(String, i32)>> {
    if topics.len() > 1 {
        return sticky::assign(member_subs, topics, prev).assignment;
    }
    let mut out: HashMap<String, Vec<(String, i32)>> = HashMap::new();
    for (m, _) in member_subs {
        let _ = out.insert(m.clone(), Vec::new());
    }
    let members_by_topic = members_by_topic(member_subs);
    let previous = previous_partitions_by_topic(prev);
    for (topic, parts) in topics {
        let members = members_by_topic
            .get(topic.as_str())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let prev_for_topic = sticky_previous(previous.get(topic.as_str()));
        for (member, ps) in assign_sticky_from(members, parts, prev_for_topic) {
            if let Some(slot) = out.get_mut(&member) {
                for p in ps {
                    slot.push((topic.clone(), p));
                }
            }
        }
    }
    out
}

/// Cooperative-sticky across several topics (KIP-429).
pub fn assign_cooperative_sticky_subscribed(
    member_subs: &[(String, Vec<String>)],
    topics: &[(String, Vec<i32>)],
    prev: &HashMap<String, Vec<(String, i32)>>,
) -> HashMap<String, Vec<(String, i32)>> {
    sticky::assign(member_subs, topics, prev).cooperative(prev)
}

fn members_by_topic(member_subs: &[(String, Vec<String>)]) -> HashMap<&str, Vec<&str>> {
    let mut out: HashMap<&str, Vec<&str>> = HashMap::new();
    for (id, subs) in member_subs {
        let mut seen = HashSet::new();
        for topic in subs {
            if !seen.insert(topic.as_str()) {
                continue;
            }
            if let Some(members) = out.get_mut(topic.as_str()) {
                members.push(id.as_str());
            } else {
                let _ = out.insert(topic.as_str(), vec![id.as_str()]);
            }
        }
    }
    out
}

fn previous_partitions_by_topic(
    prev: &HashMap<String, Vec<(String, i32)>>,
) -> HashMap<&str, HashMap<&str, Vec<i32>>> {
    let mut out: HashMap<&str, HashMap<&str, Vec<i32>>> = HashMap::new();
    for (member, owned) in prev {
        for (topic, partition) in owned {
            if let Some(owners) = out.get_mut(topic.as_str()) {
                owners.entry(member.as_str()).or_default().push(*partition);
            } else {
                let mut owners = HashMap::new();
                let _ = owners.insert(member.as_str(), vec![*partition]);
                let _ = out.insert(topic.as_str(), owners);
            }
        }
    }
    out
}

fn sticky_previous<'a>(
    owners: Option<&'a HashMap<&'a str, Vec<i32>>>,
) -> impl Iterator<Item = (&'a str, &'a [i32])> {
    owners.into_iter().flat_map(|owners| {
        owners
            .iter()
            .map(|(member, parts)| (*member, parts.as_slice()))
    })
}

#[cfg(test)]
mod tests;
