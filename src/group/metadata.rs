//! What a group member reports about itself.

use crate::protocol::group::JoinGroupRequest;
use std::fmt;

/// This member's identity in a consumer group (Java `ConsumerGroupMetadata`).
///
/// [`std::fmt::Display`] is Java `ConsumerGroupMetadata.toString` (`GroupMetadata(...)`).
/// Missing [`Self::group_instance_id`] prints as Java `Optional.orElse("")`.
/// [`Self::new`] uses [`Self::UNKNOWN_GENERATION_ID`] /
/// [`Self::UNKNOWN_MEMBER_ID`] (Java `JoinGroupRequest`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerGroupMetadata {
    /// Kafka `group.id`.
    pub group_id: String,
    /// Classic generation, or KIP-848 member epoch.
    pub generation_id: i32,
    /// Member id (coordinator-assigned on ConsumerGroupHeartbeat v0;
    /// client-generated on v1, KIP-1082).
    pub member_id: String,
    /// Kafka `group.instance.id`, if static membership is set.
    pub group_instance_id: Option<String>,
}

impl ConsumerGroupMetadata {
    /// Java `JoinGroupRequest.UNKNOWN_GENERATION_ID`. Same sentinel as
    /// [`crate::protocol::group::JoinGroupRequest::UNKNOWN_GENERATION_ID`].
    pub const UNKNOWN_GENERATION_ID: i32 = JoinGroupRequest::UNKNOWN_GENERATION_ID;
    /// Java `JoinGroupRequest.UNKNOWN_MEMBER_ID`. Same sentinel as
    /// [`crate::protocol::group::JoinGroupRequest::UNKNOWN_MEMBER_ID`].
    pub const UNKNOWN_MEMBER_ID: &'static str = JoinGroupRequest::UNKNOWN_MEMBER_ID;

    /// Java `ConsumerGroupMetadata(String)` (`generationId`
    /// [`Self::UNKNOWN_GENERATION_ID`], `memberId`
    /// [`Self::UNKNOWN_MEMBER_ID`], empty `groupInstanceId`).
    #[must_use]
    pub fn new(group_id: impl Into<String>) -> Self {
        Self {
            group_id: group_id.into(),
            generation_id: Self::UNKNOWN_GENERATION_ID,
            member_id: Self::UNKNOWN_MEMBER_ID.into(),
            group_instance_id: None,
        }
    }

    /// Java `ConsumerGroupMetadata.groupId`.
    #[must_use]
    pub fn group_id(&self) -> &str {
        self.group_id.as_str()
    }

    /// Java `ConsumerGroupMetadata.generationId`.
    #[must_use]
    pub fn generation_id(&self) -> i32 {
        self.generation_id
    }

    /// Java `ConsumerGroupMetadata.memberId`.
    #[must_use]
    pub fn member_id(&self) -> &str {
        self.member_id.as_str()
    }

    /// Java `ConsumerGroupMetadata.groupInstanceId`.
    #[must_use]
    pub fn group_instance_id(&self) -> Option<&str> {
        self.group_instance_id.as_deref()
    }
}

impl fmt::Display for ConsumerGroupMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "GroupMetadata(groupId = {}, generationId = {}, memberId = {}, groupInstanceId = {})",
            self.group_id,
            self.generation_id,
            self.member_id,
            self.group_instance_id.as_deref().unwrap_or("")
        )
    }
}

/// Java `org.apache.kafka.clients.consumer.GroupProtocol` (`group.protocol`).
///
/// [`std::fmt::Display`] is Java `GroupProtocol.toString` (`CLASSIC`). [`Self::of`] is
/// Java `GroupProtocol.of` (unknown is `None`; Java throws).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GroupProtocol {
    /// Java `CLASSIC` (JoinGroup / SyncGroup).
    Classic,
    /// Java `CONSUMER` (KIP-848 ConsumerGroupHeartbeat).
    Consumer,
}

impl GroupProtocol {
    /// Java `GroupProtocol.name` (`CLASSIC` / `CONSUMER`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Classic => "CLASSIC",
            Self::Consumer => "CONSUMER",
        }
    }

    /// Java `GroupProtocol.of` (case-insensitive; unknown is `None`).
    #[must_use]
    pub fn of(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("classic") {
            Some(Self::Classic)
        } else if name.eq_ignore_ascii_case("consumer") {
            Some(Self::Consumer)
        } else {
            None
        }
    }
}

impl fmt::Display for GroupProtocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests;
