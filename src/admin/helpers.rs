//! Small helpers shared by the admin modules.

use std::collections::{HashMap, HashSet};
use std::fmt;

pub(super) fn write_java_nullable_str(f: &mut fmt::Formatter<'_>, s: Option<&str>) -> fmt::Result {
    match s {
        Some(s) => f.write_str(s),
        None => f.write_str("null"),
    }
}

/// Java `List.toString` id list: `[1, 2]` (comma-space).
pub(super) fn write_java_int_list(f: &mut fmt::Formatter<'_>, ids: &[i32]) -> fmt::Result {
    f.write_str("[")?;
    for (i, id) in ids.iter().enumerate() {
        if i > 0 {
            f.write_str(", ")?;
        }
        write!(f, "{id}")?;
    }
    f.write_str("]")
}

/// Keep the first copy of each topic name.
///
/// Later copies of the same name are dropped. Order follows the first copy.
pub(super) fn unique_names<'a, I>(names: I) -> Vec<&'a str>
where
    I: IntoIterator<Item = &'a str>,
{
    let mut seen: HashSet<&str> = HashSet::new();
    let mut topics = Vec::new();
    for name in names {
        if seen.insert(name) {
            topics.push(name);
        }
    }
    topics
}

/// Collect rows into one group per name. Groups and rows keep first-seen order.
pub(super) fn group_by_name<'a, T>(
    rows: impl IntoIterator<Item = (&'a str, T)>,
) -> Vec<(&'a str, Vec<T>)> {
    let mut groups: Vec<(&str, Vec<T>)> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    for (name, row) in rows {
        let slot = *slots.entry(name).or_insert_with(|| {
            groups.push((name, Vec::new()));
            groups.len() - 1
        });
        if let Some((_, group)) = groups.get_mut(slot) {
            group.push(row);
        }
    }
    groups
}

pub(super) fn unique_in_order<'a>(keys: &[&'a str]) -> Vec<&'a str> {
    let mut uniq = Vec::new();
    let mut seen = HashSet::new();
    for key in keys {
        if seen.insert(*key) {
            uniq.push(*key);
        }
    }
    uniq
}

/// Copy each id into an owned string.
///
/// Each id is still copied.
pub(super) fn collect_strings<T: Into<String>>(items: impl IntoIterator<Item = T>) -> Vec<String> {
    let mut out = Vec::new();
    for item in items {
        out.push(item.into());
    }
    out
}

fn result_slot_chunk() -> usize {
    1024
}

/// Open one empty result slot per item.
///
/// Every slot starts empty.
pub(super) fn open_result_slots<T>(count: usize) -> Vec<Option<T>> {
    let mut out = Vec::with_capacity(count);
    let chunk = result_slot_chunk();
    while out.len() < count {
        let extra = count.saturating_sub(out.len()).min(chunk);
        out.extend(std::iter::repeat_with(|| None).take(extra));
    }
    out
}

/// Number each input once, in order.
///
/// Index 0 stays first.
pub(super) fn pending_indexes(count: usize) -> Vec<usize> {
    let mut pending = Vec::with_capacity(count);
    let mut next = 0usize;
    let chunk = result_slot_chunk();
    while next < count {
        let end = next.saturating_add(chunk).min(count);
        pending.extend(next..end);
        next = end;
    }
    pending
}

pub(super) fn topic_record_chunk() -> usize {
    1024
}

/// Copy topic names and offsets into owned topic partitions.
///
/// Each topic name is still copied.
pub(super) fn collect_topic_pairs<Tp, Off>(
    records: impl IntoIterator<Item = (Tp, Off)>,
) -> Vec<(crate::TopicPartition, i64)>
where
    Tp: Into<crate::TopicPartition>,
    Off: Into<i64>,
{
    let mut out = Vec::new();
    for (topic, offset) in records {
        out.push((topic.into(), offset.into()));
    }
    out
}

/// Copy topic names into owned topic partitions.
///
/// Each topic name is still copied.
pub(super) fn collect_topic_partitions<Tp>(
    partitions: impl IntoIterator<Item = Tp>,
) -> Vec<crate::TopicPartition>
where
    Tp: Into<crate::TopicPartition>,
{
    let mut out = Vec::new();
    for topic in partitions {
        out.push(topic.into());
    }
    out
}

pub(super) fn first_seen_i32(values: &[i32]) -> Vec<i32> {
    let mut ids = Vec::new();
    let mut seen = HashSet::new();
    for id in values {
        if seen.insert(*id) {
            ids.push(*id);
        }
    }
    ids
}

#[cfg(test)]
mod tests;
