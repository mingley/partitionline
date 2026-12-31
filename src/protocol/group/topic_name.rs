//! Topic name rules.

use crate::error::{Error, Result};

/// Java `org.apache.kafka.common.internals.Topic`.
pub struct Topic;

impl Topic {
    /// Java `Topic.MAX_NAME_LENGTH` (UTF-16 units).
    pub const MAX_NAME_LENGTH: usize = 249;

    /// Java `Topic.GROUP_METADATA_TOPIC_NAME`.
    pub const GROUP_METADATA_TOPIC_NAME: &str = "__consumer_offsets";
    /// Java `Topic.TRANSACTION_STATE_TOPIC_NAME`.
    pub const TRANSACTION_STATE_TOPIC_NAME: &str = "__transaction_state";
    /// Java `Topic.SHARE_GROUP_STATE_TOPIC_NAME`.
    pub const SHARE_GROUP_STATE_TOPIC_NAME: &str = "__share_group_state";
    /// Java `Topic.CLUSTER_METADATA_TOPIC_NAME`.
    ///
    /// Not in Java `INTERNAL_TOPICS` ([`Self::is_internal`] is false).
    pub const CLUSTER_METADATA_TOPIC_NAME: &str = "__cluster_metadata";
    /// Java `Topic.LEGAL_CHARS` (documentation regex; validate uses the charset).
    pub const LEGAL_CHARS: &str = "[a-zA-Z0-9._-]";

    /// Java `Topic.validate` (`Topic name is invalid: ...`).
    ///
    /// Empty, `.`, `..`, UTF-16 length above [`Self::MAX_NAME_LENGTH`], or
    /// characters other than ASCII alphanumerics / `.` / `_` / `-`.
    pub fn validate(name: &str) -> Result<()> {
        match detect_invalid_topic_name(name) {
            Some(reason) => Err(Error::protocol(format!("Topic name is invalid: {reason}"))),
            None => Ok(()),
        }
    }

    /// Java `Topic.isValid`.
    #[must_use]
    pub fn is_valid(name: &str) -> bool {
        detect_invalid_topic_name(name).is_none()
    }

    /// Java `Topic.isInternal`.
    ///
    /// Only [`Self::GROUP_METADATA_TOPIC_NAME`],
    /// [`Self::TRANSACTION_STATE_TOPIC_NAME`], and
    /// [`Self::SHARE_GROUP_STATE_TOPIC_NAME`]. [`Self::CLUSTER_METADATA_TOPIC_NAME`]
    /// is not internal. Subscription matching still skips every `__` prefix
    /// (not this set).
    #[must_use]
    pub fn is_internal(topic: &str) -> bool {
        matches!(
            topic,
            Self::GROUP_METADATA_TOPIC_NAME
                | Self::TRANSACTION_STATE_TOPIC_NAME
                | Self::SHARE_GROUP_STATE_TOPIC_NAME
        )
    }

    /// Java `Topic.hasCollisionChars` (`.` or `_`).
    #[must_use]
    pub fn has_collision_chars(topic: &str) -> bool {
        topic.contains('_') || topic.contains('.')
    }

    /// Java `Topic.unifyCollisionChars` (`.` → `_`).
    #[must_use]
    pub fn unify_collision_chars(topic: &str) -> String {
        topic.replace('.', "_")
    }

    /// Java `Topic.hasCollision`.
    #[must_use]
    pub fn has_collision(topic_a: &str, topic_b: &str) -> bool {
        Self::unify_collision_chars(topic_a) == Self::unify_collision_chars(topic_b)
    }
}

/// Java `Topic.detectInvalidTopic` (UTF-16 length, same charset).
pub(super) fn detect_invalid_topic_name(name: &str) -> Option<String> {
    if name.is_empty() {
        return Some("the empty string is not allowed".into());
    }
    if name == "." {
        return Some("'.' is not allowed".into());
    }
    if name == ".." {
        return Some("'..' is not allowed".into());
    }
    if name.encode_utf16().count() > Topic::MAX_NAME_LENGTH {
        return Some(format!(
            "the length of '{name}' is longer than the max allowed length {}",
            Topic::MAX_NAME_LENGTH
        ));
    }
    if !topic_name_contains_valid_pattern(name) {
        return Some(format!(
            "'{name}' contains one or more characters other than ASCII alphanumerics, '.', '_' and '-'"
        ));
    }
    None
}

/// Java `Topic.containsValidPattern`.
fn topic_name_contains_valid_pattern(name: &str) -> bool {
    name.chars()
        .all(|c| matches!(c, 'a'..='z' | 'A'..='Z' | '0'..='9' | '.' | '_' | '-'))
}
