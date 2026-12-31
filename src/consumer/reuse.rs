//! Buffers kept between polls.

use super::fetch::{DecodedFetchReply, FetchReply};
use super::record::FetchedRecord;
use super::short_set::ShortSet;
use super::Consumer;

impl Consumer {
    pub(super) async fn take_ready(&mut self) -> Option<Vec<FetchedRecord>> {
        if self.pending.is_empty() {
            return None;
        }
        let drained = self.drain_pending().await;
        if drained.is_empty() {
            None
        } else {
            Some(drained)
        }
    }

    pub(super) fn take_replies(&mut self, hint: usize) -> Vec<FetchReply> {
        take_spare(&mut self.spare_replies, hint)
    }

    pub(super) fn park_replies(&mut self, replies: Vec<FetchReply>) {
        park_spare(&mut self.spare_replies, replies);
    }

    pub(super) fn take_decoded(&mut self, hint: usize) -> Vec<DecodedFetchReply> {
        take_spare(&mut self.spare_decoded, hint)
    }

    pub(super) fn park_decoded(&mut self, replies: Vec<DecodedFetchReply>) {
        park_spare(&mut self.spare_decoded, replies);
    }

    pub(super) fn take_leaders(&mut self, hint: usize) -> Vec<i32> {
        take_spare(&mut self.spare_leaders, hint)
    }

    pub(super) fn park_leaders(&mut self, nodes: Vec<i32>) {
        park_spare(&mut self.spare_leaders, nodes);
    }

    pub(super) fn take_connected(&mut self, hint: usize) -> Vec<i32> {
        take_spare(&mut self.spare_connected, hint)
    }

    pub(super) fn park_connected(&mut self, nodes: Vec<i32>) {
        park_spare(&mut self.spare_connected, nodes);
    }
}

pub(super) fn take_spare<T>(spare: &mut Vec<T>, hint: usize) -> Vec<T> {
    let mut out = std::mem::take(spare);
    out.clear();
    if out.capacity() < hint {
        out.reserve(hint);
    }
    out
}

pub(super) fn park_spare<T>(spare: &mut Vec<T>, mut values: Vec<T>) {
    values.clear();
    if values.capacity() > spare.capacity() {
        *spare = values;
    }
}

pub(super) fn keep_buf<T>(slot: &mut Vec<T>, values: Vec<T>) {
    if values.capacity() >= slot.capacity() {
        *slot = values;
    }
}

/// Store the first copy of each topic name, reusing existing string buffers.
///
/// A later copy of the same name is dropped. A buffer that already holds the
/// name is left as it is.
pub(super) fn fill_reused_topics<'a>(
    topics: &mut Vec<String>,
    names: impl IntoIterator<Item = &'a str>,
) {
    let mut used = 0usize;
    let mut seen = ShortSet::new();
    for topic in names {
        if seen.insert(topic) {
            if let Some(slot) = topics.get_mut(used) {
                if slot != topic {
                    slot.clear();
                    slot.push_str(topic);
                }
            } else {
                topics.push(topic.to_owned());
            }
            used = used.saturating_add(1);
        }
    }
    topics.truncate(used);
}

impl Consumer {
    pub(super) fn restore_metadata_topics(&mut self, topics: Vec<String>) {
        keep_buf(&mut self.metadata_topics, topics);
    }

    pub(super) fn restore_epoch_topics(&mut self, topics: Vec<String>) {
        keep_buf(&mut self.epoch_topics, topics);
    }
}
