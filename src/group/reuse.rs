//! Refill shared buffers in place, so a steady group does not allocate.

use crate::protocol::cgheartbeat::TopicPartitions;

pub(crate) fn copy_member_id(dest: &mut String, source: &str) {
    if dest.as_str() != source {
        dest.clear();
        dest.push_str(source);
    }
}

#[cfg(test)]
fn reuse_topic_names(dest: &mut Option<Vec<String>>, topics: &[String]) {
    let same = dest
        .as_ref()
        .is_some_and(|names| names.as_slice() == topics);
    if !same {
        *dest = Some(topics.to_vec());
    }
}

fn reused_name_chunk() -> usize {
    1024
}

/// Copy subscribed topic names into the heartbeat when they changed.
///
/// An unchanged list keeps its buffer. Each changed name is still copied.
pub(crate) fn reuse_topic_names_locked(
    dest: &mut Option<Vec<String>>,
    topics: &parking_lot::Mutex<Vec<String>>,
) {
    let snapshot = {
        let mut guard = topics.lock();
        std::mem::take(&mut *guard)
    };
    reuse_topic_names_from(dest, &snapshot);
    let mut guard = topics.lock();
    if guard.is_empty() {
        *guard = snapshot;
    }
}

pub(crate) fn reuse_topic_names_from(dest: &mut Option<Vec<String>>, topics: &[String]) {
    let unchanged = match dest.as_ref() {
        Some(names) => names_match(names, topics),
        None => false,
    };
    if !unchanged {
        *dest = Some(copy_reused_names(topics));
    }
}

fn names_match(left: &[String], right: &[String]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0usize;
    while index < left.len() {
        let end = index.saturating_add(reused_name_chunk()).min(left.len());
        if left.get(index..end) != right.get(index..end) {
            return false;
        }
        index = end;
    }
    true
}

fn copy_reused_names(topics: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for name in topics {
        out.push(name.clone());
    }
    out
}

#[cfg(test)]
fn reuse_topic_partitions(
    dest: &mut Option<Vec<TopicPartitions>>,
    next: &Option<Vec<TopicPartitions>>,
) {
    if dest.as_ref() != next.as_ref() {
        *dest = next.clone();
    }
}

fn reused_partition_chunk() -> usize {
    1024
}

/// Copy the heartbeat assignment when it changed.
///
/// An unchanged assignment keeps its buffer. Each changed topic is still
/// copied.
pub(super) fn reuse_topic_partitions_locked(
    dest: &mut Option<Vec<TopicPartitions>>,
    next: &parking_lot::Mutex<Option<Vec<TopicPartitions>>>,
) {
    let snapshot = {
        let mut guard = next.lock();
        std::mem::take(&mut *guard)
    };
    let unchanged = match (dest.as_ref(), snapshot.as_ref()) {
        (Some(current), Some(next)) => topic_partitions_match(current, next),
        (None, None) => true,
        _ => false,
    };
    if !unchanged {
        *dest = copy_topic_partitions(&snapshot);
    }
    let mut guard = next.lock();
    if guard.is_none() {
        *guard = snapshot;
    }
}

/// Drop the pending acknowledgement once the broker has received it.
///
/// A poll can apply a newer assignment while the heartbeat is in flight. That
/// one has not been sent yet, so it stays for the next heartbeat.
pub(super) fn clear_sent_ack(
    pending: &parking_lot::Mutex<Option<Vec<TopicPartitions>>>,
    sent: &Option<Vec<TopicPartitions>>,
) {
    let mut pending = pending.lock();
    let received = match (pending.as_ref(), sent.as_ref()) {
        (Some(pending), Some(sent)) => topic_partitions_match(pending, sent),
        _ => false,
    };
    if received {
        *pending = None;
    }
}

fn topic_partitions_match(left: &[TopicPartitions], right: &[TopicPartitions]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0usize;
    while index < left.len() {
        let end = index
            .saturating_add(reused_partition_chunk())
            .min(left.len());
        if left.get(index..end) != right.get(index..end) {
            return false;
        }
        index = end;
    }
    true
}

fn copy_topic_partitions(next: &Option<Vec<TopicPartitions>>) -> Option<Vec<TopicPartitions>> {
    let Some(next) = next else {
        return None;
    };
    let mut out = Vec::new();
    for item in next {
        out.push(item.clone());
    }
    Some(out)
}

#[cfg(test)]
mod unchanged_tests;
