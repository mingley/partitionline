//! Share groups (KIP-932): queue-style consumption with per-record ack.

mod ack_batches;
mod acknowledge;
mod acquired;
mod acquisition;
mod assignment;
mod close;
mod connection;
mod delivery;
mod dial;
mod fetch;
mod fetch_apply;
mod heartbeat;
mod leader_plan;
mod membership;
mod offset_tracker;
mod record;
mod subscribe;
#[cfg(test)]
mod tests;
mod topics;
mod types;
mod versions;
pub use crate::protocol::share::{
    ACK_ACCEPT as SHARE_ACK_ACCEPT, ACK_REJECT as SHARE_ACK_REJECT,
    ACK_RELEASE as SHARE_ACK_RELEASE, ACK_RENEW as SHARE_ACK_RENEW,
};

use crate::consumer::{Consumer, ConsumerConfig};
use crate::error::{Error, Result};
use crate::group::TopicMatch;
use crate::net::BrokerConn;
use crate::protocol::share::{
    AcknowledgementBatch, ShareFetchTopic, ShareFetchedTopic, ShareTopicPartitions,
};
use ack_batches::AckPartition;
use acquisition::{acquisition_count, AcquisitionMap};
use connection::ShareNodeConnection;
use fetch::{InflightShareMeta, PreparedShareFetch, ReadyShareFetch, ShareFetchTask};
use leader_plan::ShareLeaderPatch;
use offset_tracker::ShareOffsetTracker;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicI16, AtomicI32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{watch, Notify};

pub use record::{ShareRecord, ShareRecords};
pub use types::{AcknowledgeType, ShareRequestMetadata};

/// Kafka v2 share acquisition behavior (KIP-1206).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[repr(i8)]
pub enum ShareAcquireMode {
    /// Permit complete batch boundaries to exceed the requested record limit.
    #[default]
    BatchOptimized = 0,
    /// Acquire at most the requested number of records. Requires ShareFetch v2.
    RecordLimit = 1,
}

/// Leader node to the topics and partitions it serves.
///
/// A topic name is the assignment's allocation. Later polls refill the
/// partition list and leave that name in place.
type ShareLeaderPlan = HashMap<i32, HashMap<Arc<str>, Vec<i32>>>;

/// KIP-932 share group member (`ShareGroupHeartbeat` v0–v1 / ShareFetch v0–v2 / ShareAcknowledge v0–v2).
pub struct ShareGroup {
    consumer: Consumer,
    coord: BrokerConn,
    cfg: ConsumerConfig,
    group_id: String,
    member_id: String,
    member_epoch: i32,
    topics: Vec<String>,
    /// Java `subscribe(Pattern)`: re-list cluster topics on poll.
    topic_match: Option<TopicMatch>,
    last_match_refresh: Instant,
    /// Assigned partitions. Every partition of a topic shares that topic's name.
    assigned: Vec<(Arc<str>, i32)>,
    /// Topic whose leader list is loaded. Cleared at the start of each poll so
    /// a metadata refresh is visible. The name is the assignment's allocation.
    leader_topic: Option<Arc<str>>,
    /// Leader ids for `leader_topic`. Kept so the next poll does not allocate
    /// the list again.
    leader_ids: Vec<i32>,
    /// Topic names checked for metadata freshness. Cleared in place so a
    /// steady subscription does not allocate the name again.
    metadata_names: Vec<String>,
    /// Stale topic names from the last metadata refresh. The strings stay
    /// so the next poll does not allocate them again.
    stale_metadata_names: Vec<String>,
    /// Leader to topic to partitions. Partition lists are cleared and refilled
    /// each poll; topic names stay when the assignment is unchanged.
    leader_plan: ShareLeaderPlan,
    /// Leader node ids for the current plan. Reused so a poll does not allocate
    /// the id list again.
    leader_nodes: Vec<i32>,
    /// ShareFetch topic lists returned from a previous poll.
    spare_fetch_topics: Vec<Vec<ShareFetchTopic>>,
    /// ShareFetch partition indexes returned from a previous poll.
    spare_fetch_ids: Vec<BTreeMap<[u8; 16], Vec<i32>>>,
    /// Offsets for a one-partition acknowledgement. Reused across calls.
    ack_offsets: Vec<i64>,
    /// Short topic name shared by successive acknowledgements of that name.
    ack_topic: Option<Arc<str>>,
    /// Acknowledge-type lists from the previous call. A one-type range refills one.
    spare_ack_types: Vec<Vec<i8>>,
    /// Acknowledgement partitions from the previous call. Cleared and refilled.
    ack_partitions: Vec<AckPartition>,
    /// Acknowledgement-batch lists from the previous call.
    spare_ack_batches: Vec<Vec<AcknowledgementBatch>>,
    /// Partition and offset pairs for a one-topic acknowledgement. Reused
    /// across calls.
    ack_pairs: Vec<(i32, i64)>,
    /// Last ShareFetch offset seen for each partition in the current response.
    /// In-order records do not need a per-offset set.
    fetch_cursors: HashMap<([u8; 16], i32), ShareOffsetTracker>,
    /// Record list from the previous ShareFetch. Cleared and refilled so a
    /// steady poll does not allocate the list again.
    spare_incoming: Vec<ShareRecord>,
    /// Prepared ShareFetch jobs from the previous poll. The jobs are drained;
    /// the list itself is refilled.
    spare_prepared: Vec<PreparedShareFetch>,
    /// Finished ShareFetch replies from the previous poll. Drained after they
    /// are applied, then refilled.
    spare_ready: Vec<ReadyShareFetch>,
    /// ShareFetch response shells from the previous poll. Topic, partition,
    /// record-batch, and acquired-range buffers are refilled in place.
    spare_fetched: Vec<ShareFetchedTopic>,
    /// Subscribed topic id by name. A long name is the allocation fetched records share.
    topic_ids: HashMap<Arc<str>, [u8; 16]>,
    /// Share session epoch per share-partition leader (KIP-932).
    share_epochs: HashMap<i32, i32>,
    share_conns: HashMap<i32, ShareNodeConnection>,
    share_addresses: HashMap<i32, String>,
    /// ApiVersions learned on each share leader. An idle replacement reuses them.
    share_api_keys: HashMap<i32, Vec<crate::protocol::api::ApiVersion>>,
    /// Coordinators this member already contacted.
    prior_coords: HashMap<String, crate::group::KnownCoord>,
    /// Address and ApiVersions of the group coordinator socket.
    coord_addr: String,
    coord_keys: Vec<crate::protocol::api::ApiVersion>,
    /// CurrentLeader values from the latest share response. A metadata refresh
    /// drops cached leaders, and these patches are put back afterward.
    leader_patches: Vec<ShareLeaderPatch>,
    /// Slot of each saved leader patch. A later response for the same
    /// partition replaces that slot instead of scanning the list.
    leader_patch_slots: HashMap<String, HashMap<i32, usize>>,
    /// Share leaders whose socket was dropped after a retriable fetch error.
    ///
    /// Dialed again while metadata reloads. Broker addresses in
    /// `share_addresses` survive topic invalidation.
    share_redial_nodes: Vec<i32>,
    share_redial_seen: HashSet<i32>,
    acquisitions: AcquisitionMap,
    pending_delivery: Vec<ShareRecord>,
    acquire_mode: ShareAcquireMode,
    acquisition_lock_timeout_ms: Option<i32>,
    hb_err: Arc<AtomicI16>,
    hb_epoch: Arc<AtomicI32>,
    /// Member id shared with the heartbeat task so a broker-rotated id is used
    /// on the next heartbeat, fetch, and acknowledge.
    hb_member_id: Arc<Mutex<String>>,
    /// Topics sent when the background heartbeat rejoins at epoch 0.
    hb_topics: Arc<Mutex<Vec<String>>>,
    /// Pending assignment from the background heartbeat task.
    hb_assignment: Arc<Mutex<Option<Vec<ShareTopicPartitions>>>>,
    hb_interval_ms: Arc<AtomicI32>,
    hb_deadline: Arc<Mutex<Option<Instant>>>,
    hb_wake: Arc<Notify>,
    hb_stop: watch::Sender<bool>,
    /// Background heartbeat task. [`Self::leave`] waits for it to stop.
    hb_task: Option<Arc<tokio::task::JoinHandle<()>>>,
    fetch_rounds: u64,
    records_fetched: u64,
    bytes_fetched: u64,
    fetch_errors: u64,
    records_acknowledged: u64,
    fetch_latency: crate::metrics::LatencyTracker,
    topic_metrics: HashMap<String, crate::metrics::FetchTopicTracker>,
    /// Group id shared with multi-leader fetch tasks. Rebuilt only when the
    /// text changes.
    fetch_group_id: Arc<str>,
    /// Member id shared with multi-leader fetch tasks. Rebuilt only when the
    /// text changes.
    fetch_member_id: Arc<str>,
    /// ShareFetch requests sent and not yet applied. A multi-leader poll
    /// returns after the collection window once any peer has responded.
    inflight_share_fetches: Option<tokio::task::JoinSet<ShareFetchTask>>,
    inflight_share_nodes: HashMap<i32, InflightShareMeta>,
    /// Abort handles for [`Self::inflight_share_fetches`].
    inflight_share_tasks: Vec<tokio::task::AbortHandle>,
}

impl ShareGroup {
    /// Set the share acquisition mode. Each partition leader is negotiated
    /// before fetching; RecordLimit fails on a peer older than v2 before its RPC.
    pub fn set_acquire_mode(&mut self, mode: ShareAcquireMode) {
        self.acquire_mode = mode;
    }

    /// Last broker-reported acquisition lock duration (absent for v0 peers).
    #[must_use]
    pub fn acquisition_lock_timeout_ms(&self) -> Option<i32> {
        self.acquisition_lock_timeout_ms
    }

    /// Number of locally tracked acquisitions awaiting a terminal acknowledgement.
    #[must_use]
    pub fn acquired_record_count(&self) -> usize {
        acquisition_count(&self.acquisitions)
    }

    /// Kafka member id assigned by the coordinator.
    pub fn member_id(&self) -> &str {
        &self.member_id
    }

    /// Kafka `group.id`.
    #[must_use]
    pub fn group_id(&self) -> &str {
        &self.group_id
    }

    /// Returns the broker-directed heartbeat interval.
    #[must_use]
    pub fn heartbeat_interval(&self) -> Duration {
        let ms = self.hb_interval_ms.load(Ordering::SeqCst);
        if ms > 0 {
            if let Ok(ms_u64) = u64::try_from(ms) {
                return Duration::from_millis(ms_u64);
            }
        }
        self.cfg.heartbeat_interval
    }

    /// The recorded next heartbeat deadline computed from the broker interval,
    /// or `None` if no heartbeat is currently scheduled or the member has left.
    #[must_use]
    pub fn next_heartbeat_deadline(&self) -> Option<Instant> {
        *self.hb_deadline.lock()
    }

    /// Subscribed topic names, in join order.
    pub fn topics(&self) -> &[String] {
        &self.topics
    }

    /// Subscribed topic names. Same as [`Self::topics`] (Java `subscription`).
    #[must_use]
    pub fn subscription(&self) -> &[String] {
        self.topics()
    }

    /// Assigned partitions (Java `assignment`).
    #[must_use]
    pub fn assignment(&self) -> Vec<crate::TopicPartition> {
        self.assigned
            .iter()
            .map(|(t, p)| crate::TopicPartition::new(t.as_ref(), *p))
            .collect()
    }

    /// Same as [`Self::assignment`].
    ///
    /// Each name is copied. Order stays the same.
    #[must_use]
    pub async fn assignment_async(&self) -> Vec<crate::TopicPartition> {
        let mut out = Vec::with_capacity(self.assigned.len());
        for (topic, partition) in &self.assigned {
            out.push(crate::TopicPartition::new(topic.as_ref(), *partition));
        }
        out
    }

    /// Same as [`Self::assignment`].
    #[must_use]
    pub fn assigned_partitions(&self) -> Vec<crate::TopicPartition> {
        self.assignment()
    }

    /// Cluster Metadata for every topic (Java `listTopics`).
    ///
    /// Waits up to [`ConsumerConfig::request_timeout`].
    pub async fn list_topics(&mut self) -> Result<Vec<crate::PartitionInfo>> {
        self.consumer.list_topics().await
    }

    /// [`Self::list_topics`] with its own timeout (Java `listTopics(Duration)`).
    pub async fn list_topics_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Vec<crate::PartitionInfo>> {
        self.consumer.list_topics_timeout(timeout).await
    }

    /// ShareFetch / ShareAcknowledge counters and poll latency since join
    /// (min/mean/max and p50/p99).
    ///
    /// [`crate::ShareMetrics::topics`] is one row per topic that returned at least
    /// one record.
    #[must_use]
    pub fn metrics(&self) -> crate::ShareMetrics {
        crate::ShareMetrics {
            fetch_rounds: self.fetch_rounds,
            records_fetched: self.records_fetched,
            bytes_fetched: self.bytes_fetched,
            fetch_errors: self.fetch_errors,
            records_acknowledged: self.records_acknowledged,
            fetch_latency: self.fetch_latency.snapshot(),
            topics: crate::metrics::snapshot_fetch_topics(&self.topic_metrics),
        }
    }

    /// [`Self::metrics`], pausing while topic rows are copied.
    ///
    /// Rows stay sorted by topic name.
    #[must_use]
    pub async fn metrics_async(&self) -> crate::ShareMetrics {
        crate::ShareMetrics {
            fetch_rounds: self.fetch_rounds,
            records_fetched: self.records_fetched,
            bytes_fetched: self.bytes_fetched,
            fetch_errors: self.fetch_errors,
            records_acknowledged: self.records_acknowledged,
            fetch_latency: self.fetch_latency.snapshot(),
            topics: crate::metrics::snapshot_fetch_topics(&self.topic_metrics),
        }
    }

    /// Java `clientInstanceId` (KIP-714). Delegates to [`crate::Consumer::client_instance_id`].
    ///
    /// Returns [`crate::Uuid`] (Java `Uuid`).
    pub async fn client_instance_id(&mut self) -> Result<crate::Uuid> {
        self.consumer.client_instance_id().await
    }

    /// [`Self::client_instance_id`] with its own timeout (Java
    /// `clientInstanceId(Duration)`).
    pub async fn client_instance_id_timeout(&mut self, timeout: Duration) -> Result<crate::Uuid> {
        self.consumer.client_instance_id_timeout(timeout).await
    }

    /// Interrupt [`Self::poll`]. See [`crate::Consumer::wakeup`].
    pub fn wakeup(&self) {
        self.consumer.wakeup();
    }

    /// Cloneable handle for [`Self::wakeup`] from another task.
    #[must_use]
    pub fn wakeup_handle(&self) -> crate::WakeupHandle {
        self.consumer.wakeup_handle()
    }

    /// A share group that already holds `leader`, for tests of socket closes.
    #[cfg(test)]
    fn test_holding(consumer: Consumer, coord: BrokerConn, leader: BrokerConn) -> Self {
        let (hb_stop, _) = watch::channel(false);
        let mut share_conns = HashMap::new();
        let _stored = share_conns.insert(
            1,
            ShareNodeConnection {
                conn: leader,
                fetch_version: 0,
                acknowledge_version: 0,
            },
        );
        Self {
            consumer,
            coord,
            cfg: ConsumerConfig::default(),
            group_id: "g".to_string(),
            member_id: "m".to_string(),
            member_epoch: 0,
            topics: Vec::new(),
            topic_match: None,
            last_match_refresh: Instant::now(),
            assigned: Vec::new(),
            leader_topic: None,
            leader_ids: Vec::new(),
            metadata_names: Vec::new(),
            stale_metadata_names: Vec::new(),
            leader_plan: HashMap::new(),
            leader_nodes: Vec::new(),
            spare_fetch_topics: Vec::new(),
            spare_fetch_ids: Vec::new(),
            ack_offsets: Vec::new(),
            ack_topic: None,
            spare_ack_types: Vec::new(),
            ack_partitions: Vec::new(),
            spare_ack_batches: Vec::new(),
            ack_pairs: Vec::new(),
            fetch_cursors: HashMap::new(),
            spare_incoming: Vec::new(),
            spare_prepared: Vec::new(),
            spare_ready: Vec::new(),
            spare_fetched: Vec::new(),
            topic_ids: HashMap::new(),
            share_epochs: HashMap::new(),
            share_conns,
            share_addresses: HashMap::new(),
            share_api_keys: HashMap::new(),
            leader_patches: Vec::new(),
            leader_patch_slots: HashMap::new(),
            share_redial_nodes: Vec::new(),
            share_redial_seen: HashSet::new(),
            prior_coords: HashMap::new(),
            coord_addr: String::new(),
            coord_keys: Vec::new(),
            acquisitions: HashMap::new(),
            pending_delivery: Vec::new(),
            acquire_mode: ShareAcquireMode::BatchOptimized,
            acquisition_lock_timeout_ms: None,
            hb_err: Arc::new(AtomicI16::new(0)),
            hb_epoch: Arc::new(AtomicI32::new(0)),
            hb_member_id: Arc::new(Mutex::new(String::new())),
            hb_topics: Arc::new(Mutex::new(Vec::new())),
            hb_assignment: Arc::new(Mutex::new(None)),
            hb_interval_ms: Arc::new(AtomicI32::new(0)),
            hb_deadline: Arc::new(Mutex::new(None)),
            hb_wake: Arc::new(Notify::new()),
            hb_stop,
            hb_task: None,
            fetch_rounds: 0,
            records_fetched: 0,
            bytes_fetched: 0,
            fetch_errors: 0,
            records_acknowledged: 0,
            fetch_latency: crate::metrics::LatencyTracker::new(),
            topic_metrics: HashMap::new(),
            fetch_group_id: Arc::<str>::from("g"),
            fetch_member_id: Arc::<str>::from("m"),
            inflight_share_fetches: None,
            inflight_share_nodes: HashMap::new(),
            inflight_share_tasks: Vec::new(),
        }
    }
}

/// Java `ShareConsumerImpl.maybeThrowInvalidGroupIdException`.
fn reject_java_share_group_id(group_id: &str) -> Result<()> {
    if group_id.is_empty() {
        return Err(Error::protocol(
            "You must provide a valid group.id in the consumer configuration.",
        ));
    }
    Ok(())
}

/// Java `ShareConsumerImpl.poll` when `hasNoSubscriptionOrUserAssignment`.
fn reject_java_share_not_subscribed() -> Error {
    Error::protocol("Consumer is not subscribed to any topics.")
}

/// Java `ShareConsumerImpl.ensureExplicitAcknowledgement` when the mode is
/// `UNKNOWN` (acknowledge before the first poll).
fn reject_java_acknowledge_before_poll() -> Error {
    Error::protocol("Acknowledge called before poll.")
}
