//! Topic name lists and patterns.

use crate::error::{Error, Result};
use crate::protocol::group::Topic;
use std::collections::HashSet;

pub(crate) fn collect_topics(
    topics: impl IntoIterator<Item = impl Into<String>>,
) -> Result<Vec<String>> {
    let mut raw = Vec::new();
    for topic in topics {
        let topic = topic.into();
        Topic::validate(&topic)?;
        raw.push(topic);
    }
    let mut seen: HashSet<&str> = HashSet::new();
    let mut keep = Vec::with_capacity(raw.len());
    for topic in &raw {
        keep.push(seen.insert(topic.as_str()));
    }
    let mut out = Vec::new();
    for (topic, kept) in raw.into_iter().zip(keep) {
        if kept {
            out.push(topic);
        }
    }
    if out.is_empty() {
        return Err(Error::protocol("no topics"));
    }
    Ok(out)
}

/// Copy subscribed topic names.
///
/// Each topic name is still copied.
pub(crate) fn clone_names(names: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        out.push(name.clone());
    }
    out
}

/// Keep topic names that match a subscription, then sort them.
///
/// Each kept name is still stored. Empty names and internal topics are
/// still skipped.
pub(crate) fn filter_matching_topics<I, T, F>(topics: I, pred: F) -> Vec<String>
where
    I: IntoIterator<Item = T> + Send,
    I::IntoIter: Send,
    T: AsRef<str> + Send,
    F: Fn(&str) -> bool + Send,
{
    let mut names = HashSet::new();
    for topic in topics {
        let topic = topic.as_ref();
        if !(topic.is_empty() || topic.starts_with("__") || Topic::validate(topic).is_err())
            && pred(topic)
        {
            let _ = names.insert(topic.to_string());
        }
    }
    let mut names: Vec<String> = names.into_iter().collect();
    names.sort_unstable();
    names
}

#[cfg(test)]
pub(super) fn remember_unique_topic(topics: &mut Vec<String>, topic: &str) {
    if topics.iter().any(|name| name == topic) {
        return;
    }
    topics.push(topic.to_owned());
}

pub(super) fn remember_existing_topics<'a>(seen: &'a mut HashSet<String>, topics: &'a [String]) {
    for name in topics {
        let _ = seen.insert(name.clone());
    }
}

pub(super) fn extend_unique_topics<'a>(
    topics: &'a mut Vec<String>,
    seen: &'a mut HashSet<String>,
    incoming: &'a [String],
) {
    for name in incoming {
        if !seen.contains(name.as_str()) {
            let owned = name.clone();
            let _ = seen.insert(owned.clone());
            topics.push(owned);
        }
    }
}

#[cfg(test)]
mod tests;
