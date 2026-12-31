//! Consumer-group join / sync / heartbeat / commit.

mod accessors;
mod assignment_index;
mod assignors;
mod commit;
mod committed;
mod coordinator;
mod delivered_topic_ids;
mod heartbeat;
mod join;
mod kip848;
mod leave;
mod metadata;
mod offset_topics;
mod offsets;
mod poll;
mod rejoin;
mod reuse;
mod sticky;
mod subscribe;
#[cfg(test)]
mod tests;
mod topics;
mod versions;
pub use crate::protocol::group::CoordinatorType;

use crate::consumer::{Consumer, ConsumerConfig, OffsetAndMetadata, TopicPartition};
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::cgheartbeat::TopicPartitions;
use crate::protocol::group::{
    JoinGroupRequest, OffsetCommitRequestData, OffsetFetchRequestData, OffsetFetchTopic,
    OffsetTopic,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI16, AtomicI32, AtomicU64};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::watch;

pub use assignors::{
    assign_cooperative_sticky, assign_cooperative_sticky_subscribed, assign_range,
    assign_range_subscribed, assign_range_topics, assign_sticky, assign_sticky_subscribed,
    assign_sticky_topics, resolve_sticky_owned_partitions,
};
pub(crate) use commit::commit_position_epoch;
pub(crate) use committed::{
    check_fetched_offsets, committed_offset_map, committed_offset_pairs, index_fetched_offsets,
    offset_and_metadata_from,
};
pub use coordinator::test_race_coordinator;
pub(crate) use coordinator::{
    connect_known_coord, connect_member_and_coordinator, coord_roundtrip_with_bootstrap,
    coordinator_lost, discover_coord_with_versions, negotiated_coord_version, KnownCoord,
};
pub(crate) use heartbeat::prepare_heartbeat_coordinator;
pub use metadata::{ConsumerGroupMetadata, GroupProtocol};
pub(crate) use offset_topics::{group_offset_fetch_topics, group_offset_topics};
pub(crate) use reuse::{copy_member_id, reuse_topic_names_from, reuse_topic_names_locked};
pub(crate) use topics::{clone_names, collect_topics, filter_matching_topics};

pub(crate) type TopicMatch = Arc<dyn Fn(&str) -> bool + Send + Sync>;

const MAX_COORDINATOR_STARTUP_ATTEMPTS: u32 = 8;

type AsyncOffsetCommitCallback =
    Box<dyn FnOnce(Result<Vec<(TopicPartition, OffsetAndMetadata)>>) + Send>;
type PendingAsyncCommit = (
    Vec<(TopicPartition, OffsetAndMetadata)>,
    Option<AsyncOffsetCommitCallback>,
    DeliveredTopicIds,
);

type DeliveredTopicIds = HashMap<Arc<str>, HashMap<i32, [u8; 16]>>;

/// Java default JoinGroup `Reason` for [`ConsumerGroup::enforce_rebalance`] (KIP-800).
pub const DEFAULT_ENFORCE_REBALANCE_REASON: &str = "rebalance enforced by user";

/// Java LeaveGroup `Reason` on [`ConsumerGroup::leave`] / [`ConsumerGroup::close`] (KIP-800).
pub const LEAVE_GROUP_REASON_CLOSED: &str = "the consumer is being closed";

/// Java LeaveGroup `Reason` on [`ConsumerGroup::unsubscribe`] (KIP-800).
pub const LEAVE_GROUP_REASON_UNSUBSCRIBED: &str = "the consumer unsubscribed from all topics";

/// Java LeaveGroup `Reason` when `max.poll.interval.ms` expires (KIP-800).
pub const LEAVE_GROUP_REASON_POLL_TIMEOUT: &str = "consumer poll timeout has expired.";

/// JoinGroup / LeaveGroup Reason is a STRING truncated to 255 characters (KIP-800).
pub(crate) fn truncate_group_reason(reason: &str) -> String {
    JoinGroupRequest::maybe_truncate_reason(reason)
}

/// Classic or KIP-848 consumer group member.
pub struct ConsumerGroup {
    consumer: Consumer,
    coord: BrokerConn,
    cfg: ConsumerConfig,
    group_id: String,
    member_id: String,
    generation_id: i32,
    topics: Vec<String>,
    /// Java `subscribe(Pattern)`: re-list cluster topics on poll.
    topic_match: Option<TopicMatch>,
    last_match_refresh: Instant,
    protocol: String,
    /// Assignors advertised on JoinGroup (Java `partition.assignment.strategy`).
    assignors: Vec<String>,
    /// KIP-848 `group.remote.assignor`, sent on each epoch-zero join.
    server_assignor: Option<String>,
    kip848: bool,
    prev_assignment: HashMap<String, Vec<(String, i32)>>,
    hb_err: Arc<AtomicI16>,
    hb_generation: Arc<AtomicI32>,
    /// Assignment from a later ConsumerGroupHeartbeat; applied on `poll` / `commit`.
    hb_assignment: Arc<parking_lot::Mutex<Option<Vec<TopicPartitions>>>>,
    /// Last applied assignment, sent once on the next heartbeat (KIP-848 ack).
    hb_ack: Arc<parking_lot::Mutex<Option<Vec<TopicPartitions>>>>,
    /// Member id shared with the KIP-848 heartbeat task, which adopts
    /// broker-rotated ids into it; the classic loop keeps its spawn-time
    /// clone. The poll path copies this into `member_id` before committing
    /// or leaving (KL03-15).
    hb_member_id: Arc<parking_lot::Mutex<String>>,
    /// Topics the KIP-848 heartbeat task sends when it rejoins at epoch 0.
    hb_topics: Arc<parking_lot::Mutex<Vec<String>>>,
    hb_interval_ms: Arc<AtomicI32>,
    hb_deadline: Arc<parking_lot::Mutex<Option<Instant>>>,
    hb_stop: watch::Sender<bool>,
    /// Background heartbeat task. [`Self::leave`] waits for it to stop.
    hb_task: Option<Arc<tokio::task::JoinHandle<()>>>,
    last_auto_commit: Instant,
    last_delivered_positions: Option<Vec<(Arc<str>, i32, i64)>>,
    last_delivered_topic_ids: DeliveredTopicIds,
    /// Previous v10 OffsetCommit body, refilled on the next commit.
    commit_v10: OffsetCommitRequestData,
    /// Previous v10 OffsetFetch body, refilled on the next fetch.
    fetch_v10: OffsetFetchRequestData,
    /// Previous classic OffsetCommit topics, refilled on the next commit.
    classic_commit_topics: Vec<OffsetTopic>,
    /// Previous classic OffsetFetch topics, refilled on the next fetch.
    classic_fetch_topics: Vec<OffsetFetchTopic>,
    /// Topic ids from the previous v10 OffsetFetch, reused for the response names.
    fetch_names: HashMap<[u8; 16], String>,
    last_poll: Arc<parking_lot::Mutex<Option<Instant>>>,
    /// Heartbeat thread left the group after `max.poll.interval.ms`.
    left_max_poll: Arc<AtomicBool>,
    m_rebalances: AtomicU64,
    m_commits_ok: AtomicU64,
    m_commits_failed: AtomicU64,
    /// Next [`poll`](Self::poll) must rejoin (Java `enforceRebalance`).
    rebalance_needed: bool,
    /// JoinGroup v8+ Reason for the next rejoin (KIP-800).
    rebalance_reason: Option<String>,
    /// Java `commitAsync`: OffsetCommit sent on the next poll / leave.
    // Callbacks need only Send. The mutex makes shared group borrows Sync;
    // every queue mutation uses get_mut under &mut self and takes no lock.
    pending_async_commits: parking_lot::Mutex<Vec<PendingAsyncCommit>>,
    /// Coordinators this member already contacted. A later commit reuses them.
    prior_coords: HashMap<String, KnownCoord>,
}

impl Drop for ConsumerGroup {
    fn drop(&mut self) {
        // Leave waits for this task. Dropping the group without leave only
        // drops the handle, which would detach a heartbeat stuck in a broker
        // read. Abort it so the next poll of the runtime stops that call.
        if let Some(task) = self.hb_task.take() {
            task.abort();
        }
    }
}

/// Java `ClassicKafkaConsumer` / `AsyncKafkaConsumer` constructor when
/// `group.id` is an empty string.
fn reject_java_empty_group_id(group_id: &str) -> Result<()> {
    if group_id.is_empty() {
        return Err(Error::protocol(
            "The configured group.id should not be an empty string or whitespace.",
        ));
    }
    Ok(())
}

/// Java `ClassicKafkaConsumer.throwIfNoAssignorsConfigured`.
fn reject_java_no_assignors() -> Error {
    Error::protocol(
        "Must configure at least one partition assigner class name to partition.assignment.strategy configuration property",
    )
}
