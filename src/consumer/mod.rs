//! Fetch client with manual partition assignment.

mod ahead;
mod assignment;
mod close;
mod config;
mod connection;
mod epochs;
mod fetch;
mod fetch_apply;
mod fetch_session;
mod fetch_totals;
mod leader_dial;
mod list_offsets;
mod metadata;
mod offset_queries;
mod partition_map;
mod pending;
mod preferred;
mod record;
mod retained;
mod reuse;
mod seek;
mod short_set;
#[cfg(test)]
mod tests;
mod topic_ids;
mod topic_partition;
mod wakeup;

use crate::cluster::Cluster;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api::{ApiVersion, MetadataResponse};
use crate::protocol::fetch::FetchPartition;
use crate::protocol::records::EncodedBatch;
use connection::startup_remaining;
use fetch::{DecodedFetchReply, FetchReply};
use fetch_apply::{sum_fetched_bytes, AbortedIntervals};
use fetch_session::{BrokerFetchSession, SessionFetchRequest};
use partition_map::PartitionMap;
use pending::PendingRecords;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

pub use config::{ConsumerConfig, RebalanceListener};
pub(crate) use fetch::multi_leader_grace;
pub(crate) use fetch_apply::deliver_records;
pub(crate) use leader_dial::LeaderDialFlight;
pub(crate) use list_offsets::reset_position;
pub(crate) use metadata::{partition_infos_from, snapshot_named_topics, topics_metadata_fresh};
pub(crate) use record::{next_offsets_from, partitions_from};
pub use record::{ConsumerRecords, FetchedRecord, RecordBytes, TopicName};
pub use topic_partition::{
    OffsetAndMetadata, OffsetAndTimestamp, PartitionInfo, TopicIdPartition, TopicPartition,
};
pub use wakeup::WakeupHandle;

struct PollWindow {
    records: usize,
    next_offset: i64,
}

enum HeldReplay {
    Whole,
    // Only a fully checked, contiguous single-partition response can be
    // replayed in windows. Its next offset protects a cancelled replay.
    Window(PollWindow),
    // Payload charged by the decoder for the first checked batch at this cursor.
    Waiting { cursor: i64, bytes: usize },
}

struct HeldFetch {
    replay: HeldReplay,
    log_start_offset: i64,
    high_watermark: i64,
    last_stable_offset: i64,
    batches: VecDeque<EncodedBatch>,
}

/// Manual-assignment fetch client.
pub struct Consumer {
    cfg: ConsumerConfig,
    /// Rack copied once from the config. Fetch requests clone the pointer.
    rack_id: Option<Arc<str>>,
    conn: BrokerConn,
    versions: HashMap<i16, ApiVersion>,
    metadata_version: i16,
    metadata: Option<MetadataResponse>,
    /// When the cached image is a full topic listing, and it is still fresh.
    full_metadata_at: Option<Instant>,
    /// Name and id maps for `metadata`. Rebuilt when metadata is replaced.
    name_to_id: HashMap<Arc<str>, [u8; 16]>,
    id_to_name: HashMap<[u8; 16], Arc<str>>,
    cluster: Cluster,
    conns: HashMap<i32, BrokerConn>,
    /// Brokers whose fetch socket was dropped after a retriable error.
    ///
    /// Dialed again while metadata reloads. Recorded before topic leaders are
    /// dropped; broker addresses stay in the cluster.
    redial_nodes: Vec<i32>,
    redial_seen: HashSet<i32>,
    /// ListOffsets min/max negotiated for each dedicated leader socket.
    list_offsets_ranges: HashMap<i32, (i16, i16)>,
    /// OffsetForLeaderEpoch min/max negotiated for each dedicated leader socket.
    leader_epoch_ranges: HashMap<i32, (i16, i16)>,
    /// ApiVersions learned on each dedicated leader socket.
    ///
    /// Kept after the socket goes idle so the replacement skips that handshake.
    node_api_keys: HashMap<i32, Vec<ApiVersion>>,
    /// ApiVersions learned for a broker address before its node id is known.
    learned_broker_keys: HashMap<String, Vec<ApiVersion>>,
    fetch_throttles: HashMap<i32, Instant>,
    fetch_sessions: HashMap<i32, BrokerFetchSession>,
    /// Reused fetch grouping. Cleared and refilled each round so a stable
    /// assignment does not allocate a new partition list.
    fetch_plan: HashMap<i32, HashMap<Arc<str>, Vec<FetchPartition>>>,
    throttle_metrics: crate::metrics::ThrottleTracker,
    assigned: Vec<(Arc<str>, i32, i64)>,
    /// Positions in `assigned`. Cleared when membership changes.
    cursor_index: Option<CursorIndex>,
    /// Slot map for the topic currently being read, so later partitions skip
    /// hashing that topic name. The map is shared with `cursor_index`.
    cursor_slots: Option<(Arc<str>, CursorParts)>,
    /// Topic identity captured when each partition was assigned. Metadata
    /// refreshes must not bind delivered offsets to a recreated topic.
    assigned_topic_ids: HashMap<Arc<str>, HashMap<i32, [u8; 16]>>,
    /// Last consumed record-batch leader epoch (Fetch v12+ `LastFetchedEpoch`).
    ///
    /// One entry per `assigned` slot. A negative value is
    /// [`crate::RecordBatch::NO_PARTITION_LEADER_EPOCH`]. A fetch copies this
    /// list and writes it back by slot, without hashing the topic name.
    fetched_epochs: Vec<i32>,
    /// Offsets and epochs captured at the start of a fetch, reused across polls.
    /// Restored together when the fetch fails after moving a cursor.
    fetch_rollback: Vec<(i64, i32)>,
    preferred: PartitionMap<i32>,
    paused: PartitionMap<()>,
    pending: PendingRecords,
    /// Framed batches already fetched that did not fit in `buffer_memory`.
    /// Decoded on a later poll instead of being requested again.
    retained: PartitionMap<HeldFetch>,
    retained_bytes: usize,
    buffered_bytes: usize,
    aborted: PartitionMap<AbortedIntervals>,
    m_fetch_rounds: AtomicU64,
    m_records: AtomicU64,
    m_bytes: AtomicU64,
    m_errors: AtomicU64,
    m_reconnects: AtomicU64,
    wakeup: Arc<AtomicBool>,
    wakeup_tx: watch::Sender<bool>,
    telemetry_version: Option<i16>,
    client_instance_id: Option<[u8; 16]>,
    m_fetch_latency: crate::metrics::LatencyTracker,
    topic_metrics: HashMap<Arc<str>, crate::metrics::FetchTopicTracker>,
    /// Key/value bytes already summed for records currently in `out`, by topic.
    ///
    /// Used when `fetch` returns that vector unchanged, so metrics do not walk
    /// every record again. Cleared when a later filter returns a subset.
    fetch_return_totals: HashMap<Arc<str>, (u64, u64)>,
    /// Partitions finished in the current poll. Cleared and reused so the next
    /// poll does not allocate a new topic table.
    fetch_completed: PartitionMap<()>,
    /// Record count of the previous fetch buffer. The next buffer reserves this
    /// many slots so a steady poll does not grow from empty.
    last_fetch_records: usize,
    /// Fetch record buffer returned to the queue after a capped poll. The next
    /// poll refills it instead of allocating another staging buffer.
    spare_fetch_records: Vec<FetchedRecord>,
    /// Empty fetch-reply list returned after a poll. The next sequential fetch refills it.
    spare_replies: Vec<FetchReply>,
    /// Empty decoded-reply list returned after a poll. The next poll refills it.
    spare_decoded: Vec<DecodedFetchReply>,
    /// Empty leader-id list. The next fetch refills it.
    spare_leaders: Vec<i32>,
    /// Empty connected-leader list for a one-broker fetch.
    spare_connected: Vec<i32>,
    /// Previous fetch topic bodies. The next response refills their partition vectors.
    spare_fetch_topics: Vec<crate::protocol::fetch::FetchedTopic>,
    /// Topic names from the previous metadata refresh. A steady assignment
    /// refills these strings instead of allocating them again.
    metadata_topics: Vec<String>,
    /// Topic names for OffsetForLeaderEpoch recovery. Refilled in place.
    epoch_topics: Vec<String>,
    /// Fetched epochs for the same recovery. Refilled in place.
    epoch_fetched: Vec<i32>,
    reconnect_fails: HashMap<i32, u32>,
    /// Leaders whose Fetch was sent and not yet applied. A multi-leader round
    /// returns after [`MULTI_LEADER_COLLECTION_WINDOW`] once any peer has
    /// responded, and these tasks finish on a later `fetch`.
    inflight_fetches: Option<tokio::task::JoinSet<(FetchReply, BrokerConn, SessionFetchRequest)>>,
    inflight_nodes: HashSet<i32>,
    /// Abort handles for [`Self::inflight_fetches`]. A test clones these before
    /// close and checks that the tasks have left the runtime.
    inflight_fetch_tasks: Vec<tokio::task::AbortHandle>,
    /// The next Fetch from a single leader, sent before this reply is decoded.
    ahead: ahead::FetchAhead,
}

/// Position of each assigned partition in [`Consumer::assigned`].
///
/// The inner map is shared. Applying a fetch topic clones the pointer, not
/// every partition slot.
type CursorParts = Arc<HashMap<i32, usize>>;

type CursorIndex = HashMap<Arc<str>, CursorParts>;

impl Consumer {
    /// Fetch counters and round latency since connect (min/mean/max and p50/p99).
    ///
    /// [`crate::ConsumerMetrics::topics`] is one row per topic that returned at least
    /// one record.
    #[must_use]
    pub fn metrics(&self) -> crate::ConsumerMetrics {
        crate::ConsumerMetrics {
            fetch_rounds: self.m_fetch_rounds.load(Ordering::Relaxed),
            records_fetched: self.m_records.load(Ordering::Relaxed),
            bytes_fetched: self.m_bytes.load(Ordering::Relaxed),
            fetch_errors: self.m_errors.load(Ordering::Relaxed),
            reconnects: self.m_reconnects.load(Ordering::Relaxed),
            fetch_latency: self.m_fetch_latency.snapshot(),
            throttle: self.throttle_metrics.snapshot(),
            topics: crate::metrics::snapshot_fetch_topics(&self.topic_metrics),
        }
    }

    /// [`Self::metrics`] as an async method.
    ///
    /// Rows stay sorted by topic name.
    #[must_use]
    pub async fn metrics_async(&self) -> crate::ConsumerMetrics {
        self.metrics()
    }

    /// Java `clientInstanceId` (KIP-714 GetTelemetrySubscriptions).
    ///
    /// Returns [`crate::Uuid`] (Java `Uuid`). The first call sends a zero UUID; the
    /// broker assigns one. Later calls return the cached id without another
    /// round-trip. Waits up to [`ConsumerConfig::request_timeout`].
    pub async fn client_instance_id(&mut self) -> Result<crate::Uuid> {
        let timeout = self.cfg.request_timeout;
        self.client_instance_id_timeout(timeout).await
    }

    /// [`Self::client_instance_id`] with its own timeout (Java
    /// `clientInstanceId(Duration)`).
    ///
    /// `timeout` is the GetTelemetrySubscriptions RPC deadline. Cached after the
    /// first successful call; later calls ignore `timeout`.
    pub async fn client_instance_id_timeout(&mut self, timeout: Duration) -> Result<crate::Uuid> {
        if let Some(id) = self.client_instance_id {
            return Ok(crate::Uuid::from_bytes(id));
        }
        self.reject_pending_wakeup()?;
        let deadline = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        if self.conn.idle_expired(self.cfg.connections_max_idle) {
            let addr = self.conn.addr().to_string();
            let (conn, versions) = self.open_leader_socket(&addr, deadline).await?;
            self.apply_bootstrap_versions(versions)?;
            Self::retire_consumer_socket(&mut self.conn).await;
            self.conn = conn;
            // The new socket does not own the previous connection's fetch session.
            self.reset_fetch_sessions_using_bootstrap();
        }
        let version = self.telemetry_version.ok_or_else(|| {
            Error::Unsupported("broker does not support GetTelemetrySubscriptions".into())
        })?;
        let id = crate::admin::fetch_client_instance_id(
            &mut self.conn,
            version,
            startup_remaining(deadline)?,
            [0; 16],
        )
        .await?;
        self.client_instance_id = Some(id);
        Ok(crate::Uuid::from_bytes(id))
    }

    pub(crate) fn close_interceptors(&self) {
        self.cfg.interceptors.close();
    }

    /// Run fetch interceptors once, when a group poll actually returns records.
    ///
    /// No interceptor returns the fetched batch as it is, without copying
    /// each record.
    pub(crate) fn deliver_consumed(&self, records: ConsumerRecords) -> ConsumerRecords {
        deliver_records(&self.cfg.interceptors, records)
    }

    /// Put a poll batch back in front of any records still buffered.
    ///
    /// Used when a zero-interval auto-commit fails after the fetch cursor has
    /// already moved. The next poll returns this batch again.
    pub(crate) fn restore_fetched(&mut self, records: ConsumerRecords) {
        let added = sum_fetched_bytes(&records.records);
        self.buffered_bytes = self.buffered_bytes.saturating_add(added);
        self.pending.prepend(records.records);
    }
}

pub(crate) fn duration_millis_i32(d: Duration) -> i32 {
    i32::try_from(d.as_millis()).unwrap_or(i32::MAX).max(0)
}

/// Java `KafkaConsumer.poll` when `SubscriptionState.hasNoSubscriptionOrUserAssignment`.
pub(crate) fn reject_java_no_subscription_or_assignment() -> Error {
    Error::protocol("Consumer is not subscribed to any topics or assigned any partitions")
}

/// Java `KafkaConsumer.position` when the partition is not assigned.
fn reject_java_position_unassigned() -> Error {
    Error::protocol("You can only check the position for partitions assigned to this consumer.")
}

/// Java `SubscriptionState.assignedState` (seek / `currentLag`).
fn reject_java_no_current_assignment(topic: &str, partition: i32) -> Error {
    Error::protocol(format!(
        "No current assignment for partition {topic}-{partition}"
    ))
}
