//! Fetch client with manual partition assignment.

use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::watch;

use crate::cluster::Cluster;
use crate::error::{self, Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api::{
    decode_metadata_response_into_cooperative, encode_metadata_request_ref_cooperative,
    metadata_v0_names_ref, ApiVersion, ApiVersionsResponse, MetadataResponse, PartitionMetadata,
};
use crate::protocol::api_keys::{
    pick_version, FETCH, GET_TELEMETRY_SUBSCRIPTIONS, LIST_OFFSETS, METADATA,
    OFFSET_FOR_LEADER_EPOCH,
};
use crate::protocol::epoch::{
    decode_offset_for_leader_epoch_topics_response_cooperative,
    encode_borrowed_offset_for_leader_epoch_topics_cooperative, OffsetForLeaderPartition,
    OffsetForLeaderTopicResult,
};
#[cfg(test)]
use crate::protocol::fetch::fetch_metadata_budget;
use crate::protocol::fetch::{
    decode_fetch_response_raw_cooperative_with_budget, encode_fetch_request_topics,
    encode_fetch_request_topics_cooperative, FetchForgottenTopic, FetchMetadata, FetchPartition,
    FetchRequestTopic, FetchedTopic, FETCH_CRATE_MAX_VERSION, INVALID_LOG_START_OFFSET,
};
use crate::protocol::group::Topic;
use crate::protocol::offsets::{
    decode_list_offsets_topics_response_cooperative, encode_list_offsets_named_topics_cooperative,
    encode_list_offsets_request, minimum_version_for_timestamp, ListOffsetsPartitionRequest,
};
use crate::protocol::records::{
    split_record_batches_cooperative_with_budget, write_java_optional, write_java_optional_bytes,
    write_java_record_headers, BatchList, DecodeMetadataBudget, EncodedBatch, Header, SlotList,
    TimestampType,
};
use crate::protocol::sasl;

type RebalanceFn = dyn Fn(&[TopicPartition], &[TopicPartition]) + Send + Sync;

/// Called as `(revoked, assigned)` after a consumer-group assignment change.
///
/// Set with [`ConsumerConfig::on_rebalance`]. The first join reports an empty
/// revoked set.
#[derive(Clone, Default)]
pub struct RebalanceListener(Option<Arc<RebalanceFn>>);

impl RebalanceListener {
    /// Wrap a callback.
    pub fn from_fn(
        f: impl Fn(&[TopicPartition], &[TopicPartition]) + Send + Sync + 'static,
    ) -> Self {
        Self(Some(Arc::new(f)))
    }

    pub(crate) fn call(&self, revoked: &[TopicPartition], assigned: &[TopicPartition]) {
        if let Some(f) = &self.0 {
            f(revoked, assigned);
        }
    }
}

impl fmt::Debug for RebalanceListener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.0.is_some() {
            "RebalanceListener"
        } else {
            "None"
        })
    }
}

/// Fetch and group-member settings.
///
/// Prefer the chainable builders. Raw fields remain writable.
#[derive(Clone)]
pub struct ConsumerConfig {
    /// Bootstrap brokers, `host:port`.
    pub bootstrap: Vec<String>,
    /// Kafka `client.id`.
    pub client_id: String,
    /// Per-request timeout (fetch, metadata, offsets, group and share RPCs).
    pub request_timeout: Duration,
    /// TCP connect timeout.
    pub connect_timeout: Duration,
    /// SASL PLAIN `(username, password)`.
    pub sasl_plain: Option<(String, String)>,
    /// SASL SCRAM-SHA-256 `(username, password)`.
    pub sasl_scram: Option<(String, String)>,
    /// SASL SCRAM-SHA-512 `(username, password)`.
    pub sasl_scram_sha512: Option<(String, String)>,
    /// Unsecured OAUTHBEARER principal.
    pub sasl_oauthbearer: Option<String>,
    /// OIDC client-credentials, then OAUTHBEARER.
    pub sasl_oauthbearer_oidc: Option<crate::OidcConfig>,
    /// rustls. `None` is plain TCP.
    pub tls: Option<crate::net::TlsConfig>,
    /// `fetch.max.wait.ms`.
    pub max_wait_ms: i32,
    /// `fetch.min.bytes`.
    pub min_bytes: i32,
    /// Kafka `fetch.max.bytes`. Default 16 MiB. [`Self::max_bytes()`] sets
    /// this and [`Self::max_partition_fetch_bytes`] together.
    pub max_bytes: i32,
    /// Kafka `max.partition.fetch.bytes`. Default 16 MiB (Java defaults to
    /// 1 MiB). Independent of [`Self::max_bytes`] unless set via
    /// [`Self::max_bytes()`].
    pub max_partition_fetch_bytes: i32,
    /// Kafka `isolation.level`.
    pub isolation_level: crate::IsolationLevel,
    /// Kafka `client.rack`. Fetch-from-follower (KIP-392) and group heartbeats
    /// (ConsumerGroupHeartbeat / ShareGroupHeartbeat RackId). Empty means leader only.
    pub rack: Option<String>,
    /// Kafka `group.instance.id`. Static membership for classic and KIP-848 groups.
    pub group_instance_id: Option<String>,
    /// Kafka `auto.offset.reset` for group members with no committed offset.
    pub auto_offset_reset: crate::AutoOffsetReset,
    /// Cap on records returned from one [`Consumer::fetch`] / [`crate::ConsumerGroup::poll`].
    ///
    /// `None` (the default) returns every record from the Fetch round.
    pub max_poll_records: Option<usize>,
    /// Kafka `buffer.memory` equivalent for consumer fetch buffering.
    ///
    /// Upper bound on prefetched record bytes (key + value + headers) across all
    /// partitions and brokers. When records in the pending queue reach or exceed
    /// this limit, the consumer stops prefetching more bytes from brokers until
    /// application consumption drains the buffer below the budget.
    ///
    /// Default 32 MiB (matching producer `buffer_memory`). Zero means no aggregate cap.
    pub buffer_memory: usize,
    /// Maximum decoded Fetch response object and container capacity, per response.
    ///
    /// Shared wire and record payload bytes are accounted separately by the
    /// fetch and record byte limits. Defaults to 128 MiB. Values must be from
    /// 64 KiB through 1 GiB; exceeding the limit fails the response.
    pub fetch_metadata_max_bytes: usize,
    /// Kafka `session.timeout.ms` on classic JoinGroup. Default 10 seconds.
    pub session_timeout_ms: i32,
    /// How often the group member heartbeats. Default 150 ms (faster than Java's 3 s).
    pub heartbeat_interval: Duration,
    /// Optional `(revoked, assigned)` callback after a group assignment change.
    pub rebalance: RebalanceListener,
    /// Kafka `enable.auto.commit`. Off by default (Java defaults to on).
    pub enable_auto_commit: bool,
    /// Kafka `auto.commit.interval.ms`. Used when [`Self::enable_auto_commit`] is on.
    ///
    /// A zero interval commits after every [`crate::ConsumerGroup::poll`].
    pub auto_commit_interval: Duration,
    /// Kafka `max.poll.interval.ms`. Zero means no limit. Default 5 minutes.
    ///
    /// Classic JoinGroup `RebalanceTimeoutMs` is this interval (Java
    /// `ClassicKafkaConsumer` / `max.poll.interval.ms`). KIP-848
    /// ConsumerGroupHeartbeat join sends the same value; later heartbeats
    /// send [`crate::protocol::cgheartbeat::ConsumerGroupHeartbeatRequest::UNCHANGED_REBALANCE_TIMEOUT_MS`].
    /// Zero sends [`i32::MAX`]. The next [`crate::ConsumerGroup::poll`] errors with
    /// [`crate::Error::MaxPollInterval`] if exceeded. The heartbeat thread
    /// also leaves the group (classic `LeaveGroup` or KIP-848 epoch `-1`).
    pub max_poll_interval: Duration,
    /// Kafka `retry.backoff.ms`. Wait between retriable Fetch attempts,
    /// unresolved ListOffsets batches and scalar ListOffsets transport
    /// retries. Default 100ms.
    /// Zero retries immediately. Preferred-replica redirects do not wait.
    /// Grows as `base * 2^n` up to [`Self::retry_backoff_max`].
    pub retry_backoff: Duration,
    /// Kafka `retry.backoff.max.ms`. Cap on [`Self::retry_backoff`]
    /// exponential growth. Default 1s.
    pub retry_backoff_max: Duration,
    /// Kafka `metadata.max.age.ms`. Refresh cached Metadata after this age.
    /// Default 5 minutes (Java). Zero refreshes on every lookup.
    pub metadata_max_age: Duration,
    /// Kafka `reconnect.backoff.ms`. Wait after a failed TCP/TLS/SASL
    /// connect to a broker before the next attempt. Default 50ms (Java).
    /// Zero retries immediately. Grows as `base * 2^n` up to
    /// [`Self::reconnect_backoff_max`]. Distinct from [`Self::retry_backoff`]
    /// (Fetch and ListOffsets retries).
    pub reconnect_backoff: Duration,
    /// Kafka `reconnect.backoff.max.ms`. Cap on [`Self::reconnect_backoff`]
    /// exponential growth. Default 1s (Java).
    pub reconnect_backoff_max: Duration,
    /// Kafka `connections.max.idle.ms`. Close a broker TCP connection that
    /// has been unused for this long and reconnect on the next RPC. Default
    /// 9 minutes (Java). Zero never closes for idle.
    pub connections_max_idle: Duration,
    /// Kafka `allow.auto.create.topics` on Metadata. Default `false` (Java
    /// consumer defaults to `true`). When `true`, a Metadata request for a
    /// missing topic may create it on brokers that allow auto-create.
    pub allow_auto_topic_creation: bool,
    /// Fetch interceptors. Empty is a no-op.
    pub interceptors: crate::interceptor::ConsumerInterceptors,
}

impl fmt::Debug for ConsumerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConsumerConfig")
            .field("bootstrap", &self.bootstrap)
            .field("client_id", &self.client_id)
            .field("request_timeout", &self.request_timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field(
                "sasl_plain",
                &crate::config::RedactedUserPass(&self.sasl_plain),
            )
            .field(
                "sasl_scram",
                &crate::config::RedactedUserPass(&self.sasl_scram),
            )
            .field(
                "sasl_scram_sha512",
                &crate::config::RedactedUserPass(&self.sasl_scram_sha512),
            )
            .field("sasl_oauthbearer", &self.sasl_oauthbearer)
            .field("sasl_oauthbearer_oidc", &self.sasl_oauthbearer_oidc)
            .field("tls", &self.tls)
            .field("max_wait_ms", &self.max_wait_ms)
            .field("min_bytes", &self.min_bytes)
            .field("max_bytes", &self.max_bytes)
            .field("max_partition_fetch_bytes", &self.max_partition_fetch_bytes)
            .field("isolation_level", &self.isolation_level)
            .field("rack", &self.rack)
            .field("group_instance_id", &self.group_instance_id)
            .field("auto_offset_reset", &self.auto_offset_reset)
            .field("max_poll_records", &self.max_poll_records)
            .field("buffer_memory", &self.buffer_memory)
            .field("fetch_metadata_max_bytes", &self.fetch_metadata_max_bytes)
            .field("session_timeout_ms", &self.session_timeout_ms)
            .field("heartbeat_interval", &self.heartbeat_interval)
            .field("rebalance", &self.rebalance)
            .field("enable_auto_commit", &self.enable_auto_commit)
            .field("auto_commit_interval", &self.auto_commit_interval)
            .field("max_poll_interval", &self.max_poll_interval)
            .field("retry_backoff", &self.retry_backoff)
            .field("retry_backoff_max", &self.retry_backoff_max)
            .field("metadata_max_age", &self.metadata_max_age)
            .field("reconnect_backoff", &self.reconnect_backoff)
            .field("reconnect_backoff_max", &self.reconnect_backoff_max)
            .field("connections_max_idle", &self.connections_max_idle)
            .field("allow_auto_topic_creation", &self.allow_auto_topic_creation)
            .field("interceptors", &self.interceptors)
            .finish()
    }
}

impl Default for ConsumerConfig {
    fn default() -> Self {
        Self {
            bootstrap: vec!["127.0.0.1:9092".into()],
            client_id: "partitionline".into(),
            request_timeout: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(10),
            sasl_plain: None,
            sasl_scram: None,
            sasl_scram_sha512: None,
            sasl_oauthbearer: None,
            sasl_oauthbearer_oidc: None,
            tls: None,
            max_wait_ms: 500,
            min_bytes: 1,
            max_bytes: 16_777_216,
            max_partition_fetch_bytes: 16_777_216,
            isolation_level: crate::IsolationLevel::ReadUncommitted,
            rack: None,
            group_instance_id: None,
            auto_offset_reset: crate::AutoOffsetReset::Earliest,
            max_poll_records: None,
            buffer_memory: 32 * 1024 * 1024,
            fetch_metadata_max_bytes: 128 * 1024 * 1024,
            session_timeout_ms: 10_000,
            heartbeat_interval: Duration::from_millis(150),
            rebalance: RebalanceListener::default(),
            enable_auto_commit: false,
            auto_commit_interval: Duration::from_secs(5),
            max_poll_interval: Duration::from_secs(300),
            retry_backoff: crate::config::DEFAULT_RETRY_BACKOFF,
            retry_backoff_max: crate::config::DEFAULT_RETRY_BACKOFF_MAX,
            metadata_max_age: Duration::from_secs(300),
            reconnect_backoff: crate::config::DEFAULT_RECONNECT_BACKOFF,
            reconnect_backoff_max: crate::config::DEFAULT_RECONNECT_BACKOFF_MAX,
            connections_max_idle: crate::config::DEFAULT_CONNECTIONS_MAX_IDLE,
            allow_auto_topic_creation: false,
            interceptors: crate::interceptor::ConsumerInterceptors::default(),
        }
    }
}

impl ConsumerConfig {
    /// Bootstrap brokers, for example `["127.0.0.1:9092"]`.
    pub fn bootstrap<S: Into<String>>(servers: impl IntoIterator<Item = S>) -> Self {
        Self {
            bootstrap: servers.into_iter().map(Into::into).collect(),
            ..Self::default()
        }
    }

    /// Kafka `client.id`.
    #[must_use]
    pub fn client_id(mut self, id: impl Into<String>) -> Self {
        self.client_id = id.into();
        self
    }

    /// `fetch.max.wait.ms`.
    #[must_use]
    pub fn max_wait_ms(mut self, ms: i32) -> Self {
        self.max_wait_ms = ms;
        self
    }

    /// `fetch.min.bytes`.
    #[must_use]
    pub fn min_bytes(mut self, n: i32) -> Self {
        self.min_bytes = n;
        self
    }

    /// Kafka `fetch.max.bytes` and `max.partition.fetch.bytes` (same value).
    ///
    /// Default 16 MiB for both. Java defaults are 50 MiB / 1 MiB. For
    /// independent caps, use [`Self::fetch_max_bytes`] and
    /// [`Self::max_partition_fetch_bytes`].
    #[must_use]
    pub fn max_bytes(mut self, n: i32) -> Self {
        self.max_bytes = n;
        self.max_partition_fetch_bytes = n;
        self
    }

    /// Kafka `fetch.max.bytes` only (request-level Fetch cap).
    #[must_use]
    pub fn fetch_max_bytes(mut self, n: i32) -> Self {
        self.max_bytes = n;
        self
    }

    /// Kafka `max.partition.fetch.bytes` only (per-partition Fetch cap).
    #[must_use]
    pub fn max_partition_fetch_bytes(mut self, n: i32) -> Self {
        self.max_partition_fetch_bytes = n;
        self
    }

    /// `isolation.level`.
    #[must_use]
    pub fn isolation(mut self, level: crate::IsolationLevel) -> Self {
        self.isolation_level = level;
        self
    }

    /// `client.rack` for fetch-from-follower (KIP-392).
    #[must_use]
    pub fn rack(mut self, rack: impl Into<String>) -> Self {
        self.rack = Some(rack.into());
        self
    }

    /// `group.instance.id` (static membership).
    #[must_use]
    pub fn group_instance_id(mut self, id: impl Into<String>) -> Self {
        self.group_instance_id = Some(id.into());
        self
    }

    /// `auto.offset.reset` when a group member has no committed offset.
    #[must_use]
    pub fn auto_offset_reset(mut self, reset: crate::AutoOffsetReset) -> Self {
        self.auto_offset_reset = reset;
        self
    }

    /// Kafka `max.poll.records`. `None` means no cap. `0` is rejected when
    /// the consumer starts; Java requires at least one record.
    #[must_use]
    pub fn max_poll_records(mut self, n: usize) -> Self {
        self.max_poll_records = Some(n);
        self
    }

    /// Kafka `buffer.memory` equivalent for consumer fetch buffering.
    ///
    /// Upper bound on prefetched record bytes (key + value + headers) across all
    /// partitions and brokers. Default 32 MiB (matching producer `buffer_memory`).
    /// Zero means no aggregate cap.
    #[must_use]
    pub fn buffer_memory(mut self, bytes: usize) -> Self {
        self.buffer_memory = bytes;
        self
    }

    /// Set the per-response decoded Fetch metadata capacity limit.
    ///
    /// The accepted range is 64 KiB through 1 GiB. Validation occurs when
    /// constructing a consumer; the default is 128 MiB.
    #[must_use]
    pub fn fetch_metadata_max_bytes(mut self, bytes: usize) -> Self {
        self.fetch_metadata_max_bytes = bytes;
        self
    }

    /// Fetch buffer budget alias for [`Self::buffer_memory`].
    #[must_use]
    pub fn fetch_buffer_bytes(mut self, bytes: usize) -> Self {
        self.buffer_memory = bytes;
        self
    }

    /// Fetch buffer memory alias for [`Self::buffer_memory`].
    #[must_use]
    pub fn fetch_buffer_memory(mut self, bytes: usize) -> Self {
        self.buffer_memory = bytes;
        self
    }

    /// Kafka `session.timeout.ms` on classic JoinGroup.
    #[must_use]
    pub fn session_timeout(mut self, timeout: Duration) -> Self {
        let ms = timeout.as_millis();
        self.session_timeout_ms = i32::try_from(ms).unwrap_or(i32::MAX);
        self
    }

    /// How often this member heartbeats while in a group.
    #[must_use]
    pub fn heartbeat_interval(mut self, interval: Duration) -> Self {
        self.heartbeat_interval = interval;
        self
    }

    /// Called as `(revoked, assigned)` after a group assignment change.
    ///
    /// When [`Self::auto_commit`] is on, the revoked partitions' delivered
    /// positions are committed before this callback runs, and their buffered
    /// records are dropped. Retained partitions keep their positions and
    /// buffered records. With auto-commit off, nothing is committed for the
    /// revoked partitions; commit explicitly before the transfer if the next
    /// owner must not replay delivered work.
    #[must_use]
    pub fn on_rebalance(
        mut self,
        f: impl Fn(&[TopicPartition], &[TopicPartition]) + Send + Sync + 'static,
    ) -> Self {
        self.rebalance = RebalanceListener::from_fn(f);
        self
    }

    /// Kafka `enable.auto.commit`. Off by default.
    ///
    /// On covers the poll-interval commit of delivered positions and the
    /// rebalance commit of revoked partitions' delivered positions (see
    /// [`Self::on_rebalance`]). `leave`, `close` and `unsubscribe` never
    /// auto-commit.
    #[must_use]
    pub fn auto_commit(mut self, on: bool) -> Self {
        self.enable_auto_commit = on;
        self
    }

    /// Kafka `auto.commit.interval.ms`. Zero commits after every poll.
    #[must_use]
    pub fn auto_commit_interval(mut self, interval: Duration) -> Self {
        self.auto_commit_interval = interval;
        self
    }

    /// Kafka `max.poll.interval.ms`. Zero means no limit.
    #[must_use]
    pub fn max_poll_interval(mut self, interval: Duration) -> Self {
        self.max_poll_interval = interval;
        self
    }

    /// Kafka `retry.backoff.ms`. Wait before retrying a retriable Fetch,
    /// unresolved ListOffsets batch or scalar ListOffsets transport error.
    /// Successful partitions keep their results during a batch retry.
    ///
    /// Default 100ms. Zero retries immediately. Preferred-replica redirects
    /// (KIP-392) do not wait. Combined with [`Self::retry_backoff_max`] this
    /// is exponential (`base * 2^n`), no jitter.
    #[must_use]
    pub fn retry_backoff(mut self, backoff: Duration) -> Self {
        self.retry_backoff = backoff;
        self
    }

    /// Kafka `retry.backoff.max.ms`. Cap on Fetch and ListOffsets retry waits.
    ///
    /// Default 1s. Raised to [`Self::retry_backoff`] when set lower.
    #[must_use]
    pub fn retry_backoff_max(mut self, backoff: Duration) -> Self {
        self.retry_backoff_max = backoff;
        self
    }

    /// Kafka `metadata.max.age.ms`. Refresh cached Metadata after this age.
    ///
    /// Default 5 minutes (Java). Zero refreshes on every lookup.
    #[must_use]
    pub fn metadata_max_age(mut self, max_age: Duration) -> Self {
        self.metadata_max_age = max_age;
        self
    }

    /// Kafka `reconnect.backoff.ms`. Wait after a failed broker connect.
    ///
    /// Default 50ms (Java). Zero retries immediately. Combined with
    /// [`Self::reconnect_backoff_max`] this is exponential (`base * 2^n`),
    /// no jitter. See [`Self::retry_backoff`] for request retries.
    #[must_use]
    pub fn reconnect_backoff(mut self, backoff: Duration) -> Self {
        self.reconnect_backoff = backoff;
        self
    }

    /// Kafka `reconnect.backoff.max.ms`. Cap on exponential reconnect waits.
    ///
    /// Default 1s (Java). Raised to [`Self::reconnect_backoff`] when set lower.
    #[must_use]
    pub fn reconnect_backoff_max(mut self, backoff: Duration) -> Self {
        self.reconnect_backoff_max = backoff;
        self
    }

    /// Kafka `connections.max.idle.ms`. Close unused broker TCP connections.
    ///
    /// Default 9 minutes (Java). Zero never closes for idle. The next Fetch
    /// reconnects.
    #[must_use]
    pub fn connections_max_idle(mut self, idle: Duration) -> Self {
        self.connections_max_idle = idle;
        self
    }

    /// Kafka `allow.auto.create.topics` on Metadata.
    ///
    /// Default `false` (this crate; Java consumer defaults to `true`).
    #[must_use]
    pub fn allow_auto_create_topics(mut self, allow: bool) -> Self {
        self.allow_auto_topic_creation = allow;
        self
    }

    /// Append a fetch interceptor.
    #[must_use]
    pub fn interceptor(mut self, i: impl crate::interceptor::ConsumerInterceptor) -> Self {
        self.interceptors.push(i);
        self
    }

    /// SASL. Replaces any previously set mechanism.
    #[must_use]
    pub fn sasl(mut self, sasl: crate::Sasl) -> Self {
        sasl.apply_to(
            &mut self.sasl_plain,
            &mut self.sasl_scram,
            &mut self.sasl_scram_sha512,
            &mut self.sasl_oauthbearer,
            &mut self.sasl_oauthbearer_oidc,
        );
        self
    }

    /// rustls. No OpenSSL.
    #[must_use]
    pub fn tls(mut self, tls: crate::net::TlsConfig) -> Self {
        crate::config::apply_tls(&mut self.tls, tls);
        self
    }

    /// Per-request timeout.
    #[must_use]
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// TCP connect timeout.
    #[must_use]
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }
}

/// Topic name stored beside the record when it fits in 23 bytes.
///
/// Kafka topic names are at most 249 bytes. Names that fit inline clone
/// without a heap allocation. Longer names share one heap allocation.
#[derive(Clone, Debug)]
pub enum TopicName {
    /// UTF-8 bytes and their length, at most 23.
    Inline([u8; 23], u8),
    /// Topic longer than 23 bytes.
    Heap(Arc<str>),
}

impl TopicName {
    /// Reuse `topic` when it is too long to store inline.
    pub(crate) fn shared(topic: &Arc<str>) -> Self {
        if topic.len() <= 23 {
            Self::from(topic.as_ref())
        } else {
            Self::Heap(Arc::clone(topic))
        }
    }

    /// Borrow the topic as UTF-8.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Inline(buf, len) => {
                let end = usize::from(*len);
                buf.get(..end)
                    .and_then(|bytes| std::str::from_utf8(bytes).ok())
                    .unwrap_or("")
            }
            Self::Heap(topic) => topic.as_ref(),
        }
    }
}

impl From<&str> for TopicName {
    fn from(value: &str) -> Self {
        let bytes = value.as_bytes();
        if let Some(len) = u8::try_from(bytes.len()).ok().filter(|len| *len <= 23) {
            let mut buf = [0u8; 23];
            if let Some(slot) = buf.get_mut(..bytes.len()) {
                slot.copy_from_slice(bytes);
            }
            Self::Inline(buf, len)
        } else {
            Self::Heap(Arc::from(value))
        }
    }
}

impl From<String> for TopicName {
    fn from(value: String) -> Self {
        if value.len() <= 23 {
            Self::from(value.as_str())
        } else {
            Self::Heap(Arc::from(value))
        }
    }
}

impl From<&String> for TopicName {
    fn from(value: &String) -> Self {
        Self::from(value.as_str())
    }
}

impl From<TopicName> for String {
    fn from(value: TopicName) -> Self {
        match value {
            TopicName::Heap(topic) => topic.as_ref().to_owned(),
            inline => inline.as_str().to_owned(),
        }
    }
}

impl From<&TopicName> for String {
    fn from(value: &TopicName) -> Self {
        value.as_str().to_owned()
    }
}

impl std::ops::Deref for TopicName {
    type Target = str;
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for TopicName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl PartialEq for TopicName {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for TopicName {}

impl PartialOrd for TopicName {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TopicName {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_str().cmp(other.as_str())
    }
}

impl std::hash::Hash for TopicName {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

impl std::borrow::Borrow<str> for TopicName {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl PartialEq<str> for TopicName {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<&str> for TopicName {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<String> for TopicName {
    fn eq(&self, other: &String) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<TopicName> for String {
    fn eq(&self, other: &TopicName) -> bool {
        self.as_str() == other.as_str()
    }
}

/// Key or value bytes. Values up to 24 bytes live in the record.
const RECORD_BYTES_INLINE: usize = 24;

/// Bytes stored inline when they fit in 24 bytes, otherwise a shared buffer.
#[derive(Clone, Debug)]
pub enum RecordBytes {
    /// Inline payload and its length.
    Short([u8; RECORD_BYTES_INLINE], u8),
    /// Longer payload, shared with the fetched batch.
    Long(Bytes),
}

impl RecordBytes {
    /// Borrow the bytes.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        match self {
            Self::Short(buf, len) => buf.get(..usize::from(*len)).unwrap_or(&[]),
            Self::Long(bytes) => bytes.as_ref(),
        }
    }
}

impl std::ops::Deref for RecordBytes {
    type Target = [u8];
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl From<&[u8]> for RecordBytes {
    fn from(value: &[u8]) -> Self {
        if value.len() <= RECORD_BYTES_INLINE {
            let mut buf = [0u8; RECORD_BYTES_INLINE];
            if let Some(slot) = buf.get_mut(..value.len()) {
                slot.copy_from_slice(value);
            }
            Self::Short(buf, u8::try_from(value.len()).unwrap_or(0))
        } else {
            Self::Long(Bytes::copy_from_slice(value))
        }
    }
}

impl From<Bytes> for RecordBytes {
    fn from(value: Bytes) -> Self {
        if value.len() <= RECORD_BYTES_INLINE {
            Self::from(value.as_ref())
        } else {
            Self::Long(value)
        }
    }
}

impl From<RecordBytes> for Bytes {
    fn from(value: RecordBytes) -> Self {
        match value {
            RecordBytes::Long(bytes) => bytes,
            inline => Bytes::copy_from_slice(inline.as_slice()),
        }
    }
}

impl PartialEq for RecordBytes {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for RecordBytes {}

impl PartialEq<Bytes> for RecordBytes {
    fn eq(&self, other: &Bytes) -> bool {
        self.as_slice() == other.as_ref()
    }
}

impl PartialEq<RecordBytes> for Bytes {
    fn eq(&self, other: &RecordBytes) -> bool {
        self.as_ref() == other.as_slice()
    }
}

/// One record from Fetch.
#[derive(Debug, Clone)]
pub struct FetchedRecord {
    /// Topic name.
    pub topic: TopicName,
    /// Partition index.
    pub partition: i32,
    /// Record offset.
    pub offset: i64,
    /// Timestamp in milliseconds since the Unix epoch.
    pub timestamp: i64,
    /// Java `ConsumerRecord.timestampType`.
    pub timestamp_type: TimestampType,
    /// Optional key.
    pub key: Option<RecordBytes>,
    /// Optional value.
    pub value: Option<Bytes>,
    /// Record headers.
    pub headers: Vec<Header>,
    /// Partition leader epoch from the record batch (Java `leaderEpoch`).
    ///
    /// `None` when the wire value is [`crate::RecordBatch::NO_PARTITION_LEADER_EPOCH`]
    /// or otherwise negative.
    pub leader_epoch: Option<i32>,
}

impl FetchedRecord {
    /// Java `ConsumerRecord.NO_TIMESTAMP`.
    pub const NO_TIMESTAMP: i64 = crate::RecordBatch::NO_TIMESTAMP;
    /// Java `ConsumerRecord.NULL_SIZE`.
    pub const NULL_SIZE: i32 = -1;

    /// Topic and partition of this record.
    #[must_use]
    pub fn topic_partition(&self) -> TopicPartition {
        TopicPartition::new(self.topic.clone(), self.partition)
    }

    /// Serialized key size in bytes, or [`Self::NULL_SIZE`] if there is no key
    /// (Java `serializedKeySize`).
    #[must_use]
    pub fn serialized_key_size(&self) -> i32 {
        serialized_bytes_size(self.key.as_ref().map(|key| key.len()))
    }

    /// Serialized value size in bytes, or [`Self::NULL_SIZE`] if there is no value
    /// (Java `serializedValueSize`).
    #[must_use]
    pub fn serialized_value_size(&self) -> i32 {
        serialized_bytes_size(self.value.as_ref().map(Bytes::len))
    }

    /// Java `ConsumerRecord.topic`.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic.as_str()
    }

    /// Java `ConsumerRecord.partition`.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Java `ConsumerRecord.offset`.
    #[must_use]
    pub fn offset(&self) -> i64 {
        self.offset
    }

    /// Java `ConsumerRecord.timestamp`.
    #[must_use]
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }

    /// Java `ConsumerRecord.timestampType`.
    #[must_use]
    pub fn timestamp_type(&self) -> TimestampType {
        self.timestamp_type
    }

    /// Java `ConsumerRecord.key`.
    #[must_use]
    pub fn key(&self) -> Option<&[u8]> {
        self.key.as_deref()
    }

    /// Java `ConsumerRecord.value`.
    #[must_use]
    pub fn value(&self) -> Option<&[u8]> {
        self.value.as_deref()
    }

    /// Java `ConsumerRecord.headers`.
    #[must_use]
    pub fn headers(&self) -> &[Header] {
        &self.headers
    }

    /// Java `Headers.lastHeader`.
    #[must_use]
    pub fn last_header(&self, key: &str) -> Option<&Header> {
        Header::last_in(&self.headers, key)
    }

    /// Java `Headers.headers(String)`.
    pub fn headers_for_key<'a>(&'a self, key: &'a str) -> impl Iterator<Item = &'a Header> + 'a {
        Header::for_key(&self.headers, key)
    }

    /// Java `ConsumerRecord.leaderEpoch`.
    #[must_use]
    pub fn leader_epoch(&self) -> Option<i32> {
        self.leader_epoch
    }
}

impl fmt::Display for FetchedRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ConsumerRecord(topic = {}, partition = {}, leaderEpoch = ",
            self.topic, self.partition
        )?;
        write_java_optional(f, self.leader_epoch)?;
        write!(
            f,
            ", offset = {}, {} = {}, deliveryCount = null, serialized key size = {}, serialized value size = {}, headers = ",
            self.offset,
            self.timestamp_type,
            self.timestamp,
            self.serialized_key_size(),
            self.serialized_value_size()
        )?;
        write_java_record_headers(f, &self.headers, true)?;
        f.write_str(", key = ")?;
        write_java_optional_bytes(f, self.key.as_deref())?;
        f.write_str(", value = ")?;
        write_java_optional_bytes(f, self.value.as_deref())?;
        f.write_str(")")
    }
}

fn serialized_bytes_size(len: Option<usize>) -> i32 {
    len.map(|n| i32::try_from(n).unwrap_or(i32::MAX))
        .unwrap_or(FetchedRecord::NULL_SIZE)
}

/// Records from one fetch or poll (Java `ConsumerRecords`).
///
/// Indexes and iterates like a slice of [`FetchedRecord`]. [`Self::empty`] /
/// [`Self::is_empty`] / [`Self::partitions`] / [`Self::records`] /
/// [`Self::next_offsets`] match Java `empty` / `isEmpty` / `partitions` /
/// `records(TopicPartition)` / `nextOffsets`.
#[derive(Debug, Clone, Default)]
pub struct ConsumerRecords {
    records: Vec<FetchedRecord>,
}

impl ConsumerRecords {
    /// Java `ConsumerRecords.empty`.
    #[must_use]
    pub fn empty() -> Self {
        Self::default()
    }

    /// Java `ConsumerRecords.isEmpty`.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// Number of records (Java `count`). Same as slice `len` via [`Deref`].
    #[must_use]
    pub fn count(&self) -> usize {
        self.records.len()
    }

    /// Distinct partitions in this batch, in first-seen order.
    #[must_use]
    pub fn partitions(&self) -> Vec<TopicPartition> {
        partitions_from(&self.records, |rec| &rec.topic, |rec| rec.partition)
    }

    /// Records for this partition (Java `records(TopicPartition)`).
    pub fn records(
        &self,
        partition: impl Into<TopicPartition>,
    ) -> impl Iterator<Item = &FetchedRecord> {
        let tp = partition.into();
        self.records
            .iter()
            .filter(move |r| r.topic == tp.topic && r.partition == tp.partition)
    }

    /// Records for this topic name (Java `records(String)`).
    pub fn records_for_topic<'a>(
        &'a self,
        topic: &'a str,
    ) -> impl Iterator<Item = &'a FetchedRecord> {
        self.records.iter().filter(move |r| r.topic == topic)
    }

    /// Next offset to consume per partition (Java `nextOffsets`).
    ///
    /// For each partition that has at least one record, this is the last
    /// record's offset plus one, with that record's leader epoch and
    /// [`OffsetAndMetadata::NO_METADATA`]. Partitions appear in first-seen
    /// order. A record at [`i64::MAX`] has no next offset, so that partition
    /// is omitted. A large batch should use [`Self::next_offsets_async`].
    #[must_use]
    pub fn next_offsets(&self) -> Vec<(TopicPartition, OffsetAndMetadata)> {
        next_offsets_from(
            &self.records,
            |rec| &rec.topic,
            |rec| rec.partition,
            |rec| rec.offset,
            |rec| rec.leader_epoch,
        )
    }

    /// Distinct partitions in this batch, pausing every 8,192 records.
    ///
    /// This is the same first-run scan as [`Self::next_offsets_async`].
    /// First-seen order stays the same.
    #[must_use]
    pub async fn partitions_async(&self) -> Vec<TopicPartition> {
        partitions_from_cooperative(&self.records, |rec| &rec.topic, |rec| rec.partition).await
    }

    /// Next offset to consume per partition, pausing every 8,192 records.
    ///
    /// Reading 4,000,000 records of one partition held the caller for 192
    /// milliseconds. The last offset plus one, the leader epoch, and omission
    /// of [`i64::MAX`] stay the same. A later run of a partition still replaces
    /// the offset. Partitions stay in first-seen order.
    #[must_use]
    pub async fn next_offsets_async(&self) -> Vec<(TopicPartition, OffsetAndMetadata)> {
        next_offsets_from_cooperative(
            &self.records,
            |rec| &rec.topic,
            |rec| rec.partition,
            |rec| rec.offset,
            |rec| rec.leader_epoch,
        )
        .await
    }
}

/// Distinct partitions in first-seen order.
///
/// Adjacent records of one partition are one run, so a batch does not hash every record.
pub(crate) fn partitions_from<T>(
    records: &[T],
    topic_of: impl Fn(&T) -> &TopicName,
    partition_of: impl Fn(&T) -> i32,
) -> Vec<TopicPartition> {
    let Some(first) = records.first() else {
        return Vec::new();
    };
    let topic = topic_of(first);
    let partition = partition_of(first);
    let mut cursor = 1usize;
    while let Some(record) = records.get(cursor) {
        if partition_of(record) != partition || topic_of(record) != topic {
            break;
        }
        cursor = cursor.saturating_add(1);
    }
    if cursor == records.len() {
        return vec![TopicPartition::new(topic.clone(), partition)];
    }
    let mut seen_order: Vec<(&TopicName, i32)> = Vec::new();
    let mut seen: HashSet<(&TopicName, i32)> = HashSet::new();
    let _ = seen.insert((topic, partition));
    seen_order.push((topic, partition));
    let mut index = cursor;
    while index < records.len() {
        let Some(first) = records.get(index) else {
            break;
        };
        let topic = topic_of(first);
        let partition = partition_of(first);
        let mut cursor = index.saturating_add(1);
        while let Some(record) = records.get(cursor) {
            if partition_of(record) != partition || topic_of(record) != topic {
                break;
            }
            cursor = cursor.saturating_add(1);
        }
        if seen.insert((topic, partition)) {
            seen_order.push((topic, partition));
        }
        index = cursor;
    }
    seen_order
        .into_iter()
        .map(|(topic, partition)| TopicPartition::new(topic.clone(), partition))
        .collect()
}

/// Last offset plus one for each partition, in first-seen order.
///
/// A later run of a partition replaces the offset. [`i64::MAX`] omits that partition.
pub(crate) fn next_offsets_from<T>(
    records: &[T],
    topic_of: impl Fn(&T) -> &TopicName,
    partition_of: impl Fn(&T) -> i32,
    offset_of: impl Fn(&T) -> i64,
    epoch_of: impl Fn(&T) -> Option<i32>,
) -> Vec<(TopicPartition, OffsetAndMetadata)> {
    let Some(first) = records.first() else {
        return Vec::new();
    };
    let topic = topic_of(first);
    let partition = partition_of(first);
    let mut end = 0usize;
    let mut cursor = 1usize;
    while let Some(record) = records.get(cursor) {
        if partition_of(record) != partition || topic_of(record) != topic {
            break;
        }
        end = cursor;
        cursor = cursor.saturating_add(1);
    }
    if cursor == records.len() {
        let Some(tail) = records.get(end) else {
            return Vec::new();
        };
        let Some(next) = exclusive_fetch_offset(offset_of(tail)) else {
            return Vec::new();
        };
        let mut metadata = OffsetAndMetadata::new(next);
        if let Some(epoch) = epoch_of(tail) {
            metadata = metadata.with_leader_epoch(epoch);
        }
        return vec![(TopicPartition::new(topic.clone(), partition), metadata)];
    }
    let Some(tail) = records.get(end) else {
        return Vec::new();
    };
    let mut last: Vec<(&TopicName, i32, i64, Option<i32>)> = Vec::new();
    let mut slots: HashMap<(&TopicName, i32), usize> = HashMap::new();
    last.push((topic, partition, offset_of(tail), epoch_of(tail)));
    let _ = slots.insert((topic, partition), 0);
    let mut index = cursor;
    while index < records.len() {
        let Some(first) = records.get(index) else {
            break;
        };
        let topic = topic_of(first);
        let partition = partition_of(first);
        let mut end = index;
        let mut cursor = index.saturating_add(1);
        while let Some(record) = records.get(cursor) {
            if partition_of(record) != partition || topic_of(record) != topic {
                break;
            }
            end = cursor;
            cursor = cursor.saturating_add(1);
        }
        let Some(tail) = records.get(end) else {
            break;
        };
        let offset = offset_of(tail);
        let epoch = epoch_of(tail);
        if let Some(&slot) = slots.get(&(topic, partition)) {
            if let Some(existing) = last.get_mut(slot) {
                existing.2 = offset;
                existing.3 = epoch;
            }
        } else {
            let slot = last.len();
            let _ = slots.insert((topic, partition), slot);
            last.push((topic, partition, offset, epoch));
        }
        index = cursor;
    }
    last.into_iter()
        .filter_map(|(topic, partition, offset, epoch)| {
            next_offset_row(topic, partition, offset, epoch)
        })
        .collect()
}

/// Count one scanned record and pause every 8,192.
///
/// Reading 4,000,000 records of one partition held the caller for 192
/// milliseconds.
async fn pause_scanned_record(walked: &mut usize) {
    *walked = walked.saturating_add(1);
    if *walked == 1024 {
        tokio::task::yield_now().await;
        *walked = 0;
    }
}

fn next_offset_row(
    topic: &TopicName,
    partition: i32,
    offset: i64,
    epoch: Option<i32>,
) -> Option<(TopicPartition, OffsetAndMetadata)> {
    let next = exclusive_fetch_offset(offset)?;
    let mut metadata = OffsetAndMetadata::new(next);
    if let Some(epoch) = epoch {
        metadata = metadata.with_leader_epoch(epoch);
    }
    Some((TopicPartition::new(topic.clone(), partition), metadata))
}

/// Distinct partitions in first-seen order, pausing every 8,192 records.
///
/// The first run is the same scan as [`next_offsets_from_cooperative`].
pub(crate) async fn partitions_from_cooperative<T>(
    records: &[T],
    topic_of: impl Fn(&T) -> &TopicName,
    partition_of: impl Fn(&T) -> i32,
) -> Vec<TopicPartition> {
    let Some(first) = records.first() else {
        return Vec::new();
    };
    let topic = topic_of(first);
    let partition = partition_of(first);
    let mut cursor = 1usize;
    let mut walked = 0usize;
    pause_scanned_record(&mut walked).await;
    while let Some(record) = records.get(cursor) {
        if partition_of(record) != partition || topic_of(record) != topic {
            break;
        }
        cursor = cursor.saturating_add(1);
        pause_scanned_record(&mut walked).await;
    }
    if cursor == records.len() {
        return vec![TopicPartition::new(topic.clone(), partition)];
    }
    let mut seen_order: Vec<(&TopicName, i32)> = Vec::new();
    let mut seen: HashSet<(&TopicName, i32)> = HashSet::new();
    let _ = seen.insert((topic, partition));
    seen_order.push((topic, partition));
    let mut index = cursor;
    while index < records.len() {
        let Some(first) = records.get(index) else {
            break;
        };
        let topic = topic_of(first);
        let partition = partition_of(first);
        pause_scanned_record(&mut walked).await;
        let mut cursor = index.saturating_add(1);
        while let Some(record) = records.get(cursor) {
            if partition_of(record) != partition || topic_of(record) != topic {
                break;
            }
            cursor = cursor.saturating_add(1);
            pause_scanned_record(&mut walked).await;
        }
        if seen.insert((topic, partition)) {
            seen_order.push((topic, partition));
        }
        index = cursor;
    }
    let mut out = Vec::with_capacity(seen_order.len());
    let mut built = 0usize;
    for (topic, partition) in seen_order {
        out.push(TopicPartition::new(topic.clone(), partition));
        pause_scanned_record(&mut built).await;
    }
    out
}

/// Last offset plus one for each partition, pausing every 8,192 records.
///
/// Reading 4,000,000 records of one partition held the caller for 192
/// milliseconds. A later run of a partition still replaces the offset.
/// [`i64::MAX`] still omits that partition. First-seen order stays the same.
pub(crate) async fn next_offsets_from_cooperative<T>(
    records: &[T],
    topic_of: impl Fn(&T) -> &TopicName,
    partition_of: impl Fn(&T) -> i32,
    offset_of: impl Fn(&T) -> i64,
    epoch_of: impl Fn(&T) -> Option<i32>,
) -> Vec<(TopicPartition, OffsetAndMetadata)> {
    let Some(first) = records.first() else {
        return Vec::new();
    };
    let topic = topic_of(first);
    let partition = partition_of(first);
    let mut end = 0usize;
    let mut cursor = 1usize;
    let mut walked = 0usize;
    pause_scanned_record(&mut walked).await;
    while let Some(record) = records.get(cursor) {
        if partition_of(record) != partition || topic_of(record) != topic {
            break;
        }
        end = cursor;
        cursor = cursor.saturating_add(1);
        pause_scanned_record(&mut walked).await;
    }
    if cursor == records.len() {
        let Some(tail) = records.get(end) else {
            return Vec::new();
        };
        return match next_offset_row(topic, partition, offset_of(tail), epoch_of(tail)) {
            Some(row) => vec![row],
            None => Vec::new(),
        };
    }
    let Some(tail) = records.get(end) else {
        return Vec::new();
    };
    let mut last: Vec<(&TopicName, i32, i64, Option<i32>)> = Vec::new();
    let mut slots: HashMap<(&TopicName, i32), usize> = HashMap::new();
    last.push((topic, partition, offset_of(tail), epoch_of(tail)));
    let _ = slots.insert((topic, partition), 0);
    let mut index = cursor;
    while index < records.len() {
        let Some(first) = records.get(index) else {
            break;
        };
        let topic = topic_of(first);
        let partition = partition_of(first);
        pause_scanned_record(&mut walked).await;
        let mut end = index;
        let mut cursor = index.saturating_add(1);
        while let Some(record) = records.get(cursor) {
            if partition_of(record) != partition || topic_of(record) != topic {
                break;
            }
            end = cursor;
            cursor = cursor.saturating_add(1);
            pause_scanned_record(&mut walked).await;
        }
        let Some(tail) = records.get(end) else {
            break;
        };
        let offset = offset_of(tail);
        let epoch = epoch_of(tail);
        if let Some(&slot) = slots.get(&(topic, partition)) {
            if let Some(existing) = last.get_mut(slot) {
                existing.2 = offset;
                existing.3 = epoch;
            }
        } else {
            let slot = last.len();
            let _ = slots.insert((topic, partition), slot);
            last.push((topic, partition, offset, epoch));
        }
        index = cursor;
    }
    let mut out = Vec::with_capacity(last.len());
    let mut built = 0usize;
    for (topic, partition, offset, epoch) in last {
        if let Some(row) = next_offset_row(topic, partition, offset, epoch) {
            out.push(row);
        }
        pause_scanned_record(&mut built).await;
    }
    out
}

impl Deref for ConsumerRecords {
    type Target = [FetchedRecord];

    fn deref(&self) -> &Self::Target {
        &self.records
    }
}

impl AsRef<[FetchedRecord]> for ConsumerRecords {
    fn as_ref(&self) -> &[FetchedRecord] {
        &self.records
    }
}

impl From<Vec<FetchedRecord>> for ConsumerRecords {
    fn from(records: Vec<FetchedRecord>) -> Self {
        Self { records }
    }
}

impl IntoIterator for ConsumerRecords {
    type Item = FetchedRecord;
    type IntoIter = std::vec::IntoIter<FetchedRecord>;

    fn into_iter(self) -> Self::IntoIter {
        self.records.into_iter()
    }
}

impl<'a> IntoIterator for &'a ConsumerRecords {
    type Item = &'a FetchedRecord;
    type IntoIter = std::slice::Iter<'a, FetchedRecord>;

    fn into_iter(self) -> Self::IntoIter {
        self.records.iter()
    }
}

/// A topic name and partition index.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TopicPartition {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
}

impl TopicPartition {
    /// `topic` plus `partition`.
    pub fn new(topic: impl Into<String>, partition: i32) -> Self {
        Self {
            topic: topic.into(),
            partition,
        }
    }

    /// Java `Topic.CLUSTER_METADATA_TOPIC_PARTITION` (`__cluster_metadata`-0).
    #[must_use]
    pub fn cluster_metadata() -> Self {
        Self::new(Topic::CLUSTER_METADATA_TOPIC_NAME, 0)
    }

    /// Java `TopicPartition.topic`.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic.as_str()
    }

    /// Java `TopicPartition.partition`.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Copy topic names into topic partitions for a rebalance callback.
    ///
    /// The walk pauses every 8,192 partitions. Without that pause, copying
    /// 2,000,000 rebalance partitions held the caller for 152 milliseconds.
    ///
    /// Each name is copied. A repeated partition is copied again. Order stays
    /// the same.
    pub(crate) async fn list_from_cooperative(pairs: &[(String, i32)]) -> Vec<Self> {
        let mut out = Vec::with_capacity(pairs.len().min(4096));
        let mut walked = 0usize;
        for (index, pair) in pairs.iter().enumerate() {
            if out.len() == out.capacity() {
                out.reserve(pairs.len().saturating_sub(index).min(4096));
            }
            out.push(Self::from(pair));
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        out
    }
}

impl From<(String, i32)> for TopicPartition {
    fn from((topic, partition): (String, i32)) -> Self {
        Self { topic, partition }
    }
}

impl From<&(String, i32)> for TopicPartition {
    fn from((topic, partition): &(String, i32)) -> Self {
        Self {
            topic: topic.clone(),
            partition: *partition,
        }
    }
}

impl From<(&str, i32)> for TopicPartition {
    fn from((topic, partition): (&str, i32)) -> Self {
        Self {
            topic: topic.into(),
            partition,
        }
    }
}

impl From<&(&str, i32)> for TopicPartition {
    fn from((topic, partition): &(&str, i32)) -> Self {
        Self {
            topic: (*topic).into(),
            partition: *partition,
        }
    }
}

impl From<&TopicPartition> for TopicPartition {
    fn from(tp: &TopicPartition) -> Self {
        tp.clone()
    }
}

impl From<TopicPartition> for (String, i32) {
    fn from(tp: TopicPartition) -> Self {
        (tp.topic, tp.partition)
    }
}

impl fmt::Display for TopicPartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.topic, self.partition)
    }
}

/// Topic id plus topic-partition (Java `TopicIdPartition`).
///
/// [`std::fmt::Display`] is Java `TopicIdPartition.toString` (`topicId:topic-partition`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TopicIdPartition {
    /// Topic id.
    pub topic_id: crate::Uuid,
    /// Topic name and partition index.
    pub topic_partition: TopicPartition,
}

impl TopicIdPartition {
    /// Java `TopicIdPartition(Uuid, TopicPartition)`.
    #[must_use]
    pub fn new(topic_id: crate::Uuid, topic_partition: impl Into<TopicPartition>) -> Self {
        Self {
            topic_id,
            topic_partition: topic_partition.into(),
        }
    }

    /// Java `TopicIdPartition(Uuid, int, String)`.
    #[must_use]
    pub fn from_topic(topic_id: crate::Uuid, partition: i32, topic: impl Into<String>) -> Self {
        Self::new(topic_id, TopicPartition::new(topic, partition))
    }

    /// Java `TopicIdPartition.topicId`.
    #[must_use]
    pub fn topic_id(&self) -> crate::Uuid {
        self.topic_id
    }

    /// Java `TopicIdPartition.topic`.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic_partition.topic()
    }

    /// Java `TopicIdPartition.partition`.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.topic_partition.partition()
    }

    /// Java `TopicIdPartition.topicPartition`.
    #[must_use]
    pub fn topic_partition(&self) -> &TopicPartition {
        &self.topic_partition
    }
}

impl fmt::Display for TopicIdPartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}-{}", self.topic_id, self.topic(), self.partition())
    }
}

/// Committed offset plus optional leader epoch and user metadata.
///
/// Java `OffsetAndMetadata`. The epoch is `None` when the wire value is
/// [`crate::RecordBatch::NO_PARTITION_LEADER_EPOCH`] or otherwise negative
/// (Java `leaderEpoch()` is empty when the stored epoch is `null` or
/// negative).
/// [`Self::new`] uses [`Self::NO_METADATA`] (Java `OffsetFetchResponse.NO_METADATA`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetAndMetadata {
    /// Next fetch offset (the committed offset).
    pub offset: i64,
    /// Broker leader epoch, or `None` when unknown.
    pub leader_epoch: Option<i32>,
    /// Caller-supplied metadata string (Kafka `committed.metadata`).
    pub metadata: String,
}

impl OffsetAndMetadata {
    /// Java `OffsetFetchResponse.NO_METADATA` (empty string; Java
    /// `OffsetAndMetadata` stores this when the constructor metadata is
    /// null). Same sentinel as [`crate::protocol::group::FetchedOffset::NO_METADATA`].
    pub const NO_METADATA: &'static str = crate::protocol::group::FetchedOffset::NO_METADATA;

    /// Java `OffsetFetchResponse.INVALID_OFFSET`. Same sentinel as
    /// [`crate::protocol::group::FetchedOffset::INVALID_OFFSET`].
    pub const INVALID_OFFSET: i64 = crate::protocol::group::FetchedOffset::INVALID_OFFSET;

    /// Offset only: unknown epoch, [`Self::NO_METADATA`].
    #[must_use]
    pub fn new(offset: i64) -> Self {
        Self {
            offset,
            leader_epoch: None,
            metadata: Self::NO_METADATA.into(),
        }
    }

    /// Offset plus a metadata string.
    #[must_use]
    pub fn with_metadata(offset: i64, metadata: impl Into<String>) -> Self {
        Self {
            offset,
            leader_epoch: None,
            metadata: metadata.into(),
        }
    }

    /// Set the leader epoch. Negative values become `None`.
    #[must_use]
    pub fn with_leader_epoch(mut self, epoch: i32) -> Self {
        self.leader_epoch = (epoch >= 0).then_some(epoch);
        self
    }

    pub(crate) fn from_wire(offset: i64, leader_epoch: i32, metadata: String) -> Self {
        Self {
            offset,
            leader_epoch: (leader_epoch >= 0).then_some(leader_epoch),
            metadata,
        }
    }

    pub(crate) fn wire_epoch(&self) -> i32 {
        self.leader_epoch
            .unwrap_or(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH)
    }

    /// Java `OffsetAndMetadata.offset`.
    #[must_use]
    pub fn offset(&self) -> i64 {
        self.offset
    }

    /// Java `OffsetAndMetadata.leaderEpoch` (`None` is Java empty `Optional`).
    #[must_use]
    pub fn leader_epoch(&self) -> Option<i32> {
        self.leader_epoch
    }

    /// Java `OffsetAndMetadata.metadata`.
    #[must_use]
    pub fn metadata(&self) -> &str {
        self.metadata.as_str()
    }
}

impl fmt::Display for OffsetAndMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OffsetAndMetadata{{offset={}, leaderEpoch=", self.offset)?;
        write_optional_i32(f, self.leader_epoch)?;
        write!(f, ", metadata='{}'}}", self.metadata)
    }
}

fn write_optional_i32(f: &mut fmt::Formatter<'_>, v: Option<i32>) -> fmt::Result {
    match v {
        Some(n) => write!(f, "{n}"),
        None => f.write_str("null"),
    }
}

impl From<i64> for OffsetAndMetadata {
    fn from(offset: i64) -> Self {
        Self::new(offset)
    }
}

/// Offset plus the matching record timestamp from ListOffsets.
///
/// Java `OffsetAndTimestamp`. [`Self::leader_epoch`] is Java `getLeaderEpoch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OffsetAndTimestamp {
    /// Log offset, or `-1` when the broker has no match.
    pub offset: i64,
    /// Record timestamp in milliseconds since the Unix epoch, or `-1`.
    pub timestamp: i64,
    /// Leader epoch from ListOffsets v4+, or `None` when unknown.
    pub leader_epoch: Option<i32>,
}

impl OffsetAndTimestamp {
    /// Java `ListOffsetsResponse.UNKNOWN_OFFSET`.
    pub const UNKNOWN_OFFSET: i64 = -1;
    /// Java `ListOffsetsResponse.UNKNOWN_TIMESTAMP`.
    pub const UNKNOWN_TIMESTAMP: i64 = -1;

    /// Offset and timestamp with an unknown leader epoch.
    #[must_use]
    pub fn new(offset: i64, timestamp: i64) -> Self {
        Self {
            offset,
            timestamp,
            leader_epoch: None,
        }
    }

    /// Set the leader epoch. Negative values become `None`.
    #[must_use]
    pub fn with_leader_epoch(mut self, epoch: i32) -> Self {
        self.leader_epoch = (epoch >= 0).then_some(epoch);
        self
    }

    /// Java `OffsetAndTimestamp.offset`.
    #[must_use]
    pub fn offset(self) -> i64 {
        self.offset
    }

    /// Java `OffsetAndTimestamp.timestamp`.
    #[must_use]
    pub fn timestamp(self) -> i64 {
        self.timestamp
    }

    /// Java `OffsetAndTimestamp.getLeaderEpoch`.
    #[must_use]
    pub fn leader_epoch(self) -> Option<i32> {
        self.leader_epoch
    }
}

impl fmt::Display for OffsetAndTimestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "(timestamp={}, leaderEpoch=", self.timestamp)?;
        write_optional_i32(f, self.leader_epoch)?;
        write!(f, ", offset={})", self.offset)
    }
}

/// One partition from Metadata: leader, replicas, ISR, and offline replicas.
///
/// Java `PartitionInfo`. [`Self::offline_replicas`] is Java `offlineReplicas`.
/// [`Self::leader_epoch`] is Metadata v7+
/// ([`crate::RecordBatch::NO_PARTITION_LEADER_EPOCH`] when unknown).
/// [`Self::from_partition_metadata`] is Java `MetadataResponse.toPartitionInfo`
/// (broker ids, not `Node`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionInfo {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Leader broker id, or [`MetadataResponse::NO_LEADER_ID`].
    pub leader: i32,
    /// Leader epoch from Metadata v7+, or
    /// [`crate::RecordBatch::NO_PARTITION_LEADER_EPOCH`].
    pub leader_epoch: i32,
    /// Replica broker ids.
    pub replicas: Vec<i32>,
    /// In-sync replica broker ids.
    pub isr: Vec<i32>,
    /// Offline replica broker ids (Java `offlineReplicas`).
    pub offline_replicas: Vec<i32>,
}

impl PartitionInfo {
    /// Java `MetadataResponse.toPartitionInfo` (broker ids, not `Node`).
    ///
    /// Java `PartitionMetadata` carries the topic name; this type stores it as
    /// a field, so callers pass `topic`. Also copies Metadata `leader_epoch`
    /// (Java `PartitionInfo` has no epoch).
    #[must_use]
    pub fn from_partition_metadata(topic: impl Into<String>, p: &PartitionMetadata) -> Self {
        Self {
            topic: topic.into(),
            partition: p.partition_index,
            leader: p.leader_id,
            leader_epoch: p.leader_epoch,
            replicas: p.replica_nodes.clone(),
            isr: p.isr_nodes.clone(),
            offline_replicas: p.offline_replicas.clone(),
        }
    }

    /// Java `PartitionInfo.topic`.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic.as_str()
    }

    /// Java `PartitionInfo.partition`.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Java `PartitionInfo.leader` (broker id, or
    /// [`MetadataResponse::NO_LEADER_ID`]).
    #[must_use]
    pub fn leader(&self) -> i32 {
        self.leader
    }

    /// Metadata v7+ leader epoch
    /// ([`crate::RecordBatch::NO_PARTITION_LEADER_EPOCH`] when unknown).
    #[must_use]
    pub fn leader_epoch(&self) -> i32 {
        self.leader_epoch
    }

    /// Java `PartitionInfo.replicas`.
    #[must_use]
    pub fn replicas(&self) -> &[i32] {
        &self.replicas
    }

    /// Java `PartitionInfo.inSyncReplicas`.
    #[must_use]
    pub fn isr(&self) -> &[i32] {
        &self.isr
    }

    /// Java `PartitionInfo.offlineReplicas`.
    #[must_use]
    pub fn offline_replicas(&self) -> &[i32] {
        &self.offline_replicas
    }
}

impl fmt::Display for PartitionInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Partition(topic = {}, partition = {}, leader = ",
            self.topic, self.partition
        )?;
        if self.leader < 0 {
            f.write_str("none")?;
        } else {
            write!(f, "{}", self.leader)?;
        }
        f.write_str(", replicas = ")?;
        write_broker_id_list(f, &self.replicas)?;
        f.write_str(", isr = ")?;
        write_broker_id_list(f, &self.isr)?;
        f.write_str(", offlineReplicas = ")?;
        write_broker_id_list(f, &self.offline_replicas)?;
        f.write_str(")")
    }
}

fn write_broker_id_list(f: &mut fmt::Formatter<'_>, ids: &[i32]) -> fmt::Result {
    f.write_str("[")?;
    for (i, id) in ids.iter().enumerate() {
        if i > 0 {
            f.write_str(",")?;
        }
        write!(f, "{id}")?;
    }
    f.write_str("]")
}

/// Partition state indexed by borrowed topic names. A topic is owned only when
/// its first partition is inserted, and empty topic buckets are removed.
///
/// Short names stay inside the map entry. Longer names share one allocation.
#[derive(Clone)]
struct PartitionMap<V> {
    topics: HashMap<TopicName, HashMap<i32, V>>,
}

impl<V> PartitionMap<V> {
    fn new() -> Self {
        Self {
            topics: HashMap::new(),
        }
    }

    fn get(&self, topic: &str, partition: i32) -> Option<&V> {
        self.topics.get(topic)?.get(&partition)
    }

    fn get_mut(&mut self, topic: &str, partition: i32) -> Option<&mut V> {
        self.topics.get_mut(topic)?.get_mut(&partition)
    }

    fn contains(&self, topic: &str, partition: i32) -> bool {
        self.get(topic, partition).is_some()
    }

    // Collect just the keys to erase. A cancelled scan never detaches retained
    // queues, and finding the next key does not depend on HashMap iteration order.
    async fn unassigned_keys(&self, assigned: &PartitionMap<()>) -> Vec<(TopicName, i32)> {
        let mut keys = Vec::new();
        let mut walked = 0;
        for (topic, partitions) in &self.topics {
            for &partition in partitions.keys() {
                if !assigned.contains(topic, partition) {
                    keys.push((topic.clone(), partition));
                }
                walked += 1;
                if walked == 1024 {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
            }
        }
        keys
    }

    fn topic_partitions(&self, topic: &str) -> Option<&HashMap<i32, V>> {
        self.topics.get(topic)
    }

    fn insert(&mut self, topic: &str, partition: i32, value: V) -> Option<V> {
        if let Some(partitions) = self.topics.get_mut(topic) {
            return partitions.insert(partition, value);
        }
        let mut partitions = HashMap::new();
        let previous = partitions.insert(partition, value);
        let _previous_topic = self.topics.insert(TopicName::from(topic), partitions);
        previous
    }

    /// Insert `value` under a topic name that is already owned.
    ///
    /// A long name stays on its existing allocation. [`Self::insert`] only has
    /// borrowed text, so it would copy that name again.
    fn insert_owned(&mut self, topic: TopicName, partition: i32, value: V) -> Option<V> {
        if let Some(partitions) = self.topics.get_mut(topic.as_str()) {
            return partitions.insert(partition, value);
        }
        let mut partitions = HashMap::new();
        let previous = partitions.insert(partition, value);
        let _previous_topic = self.topics.insert(topic, partitions);
        previous
    }

    /// Insert `value` under a topic the caller already shares.
    ///
    /// A short name is stored inline. A long name clones the caller's
    /// allocation instead of copying the text again.
    fn insert_shared(&mut self, topic: &Arc<str>, partition: i32, value: V) -> Option<V> {
        if let Some(partitions) = self.topics.get_mut(topic.as_ref()) {
            return partitions.insert(partition, value);
        }
        let mut partitions = HashMap::new();
        let previous = partitions.insert(partition, value);
        let _previous_topic = self.topics.insert(TopicName::shared(topic), partitions);
        previous
    }

    fn remove(&mut self, topic: &str, partition: i32) -> Option<V> {
        let partitions = self.topics.get_mut(topic)?;
        let removed = partitions.remove(&partition);
        if partitions.is_empty() {
            let _removed_topic = self.topics.remove(topic);
        }
        removed
    }

    fn clear(&mut self) {
        self.topics.clear();
    }

    /// One name for each topic, with that topic's partition indexes.
    ///
    /// The name is the map key. A long topic keeps that allocation. A short
    /// topic is copied inline and does not allocate.
    #[cfg(test)]
    fn topic_groups(&self) -> Vec<(TopicName, Vec<i32>)> {
        let mut out = Vec::with_capacity(self.topics.len());
        for (topic, partitions) in &self.topics {
            let mut indexes = Vec::with_capacity(partitions.len());
            indexes.extend(partitions.keys().copied());
            out.push((topic.clone(), indexes));
        }
        out
    }

    fn is_empty(&self) -> bool {
        self.topics.is_empty()
    }

    /// Put a drained map back, then the partitions that stayed held.
    ///
    /// `drained` keeps the topic-table allocation. Parked inner maps move back
    /// with their topic names.
    fn restore_drained(&mut self, drained: Self, parked: Vec<(TopicName, HashMap<i32, V>)>) {
        *self = drained;
        for (topic, parts) in parked {
            if parts.is_empty() {
                continue;
            }
            let _ = self.topics.insert(topic, parts);
        }
    }
}

fn preferred_chunk() -> usize {
    1024
}

type PreferredEpochs = (TopicName, SlotList<(i32, i32)>);

/// Preferred partitions and the leader epoch cached for each one.
///
/// Pause every 1,024 partitions. Keep a single replica inline so canceling
/// a refresh need not free one allocation per single-partition topic.
async fn snapshot_preferred_epochs(
    preferred: &PartitionMap<i32>,
    cluster: &Cluster,
) -> Vec<PreferredEpochs> {
    let mut out = Vec::with_capacity(preferred.topics.len());
    let mut walked = 0usize;
    for (topic, partitions) in &preferred.topics {
        let epochs = cluster.leader_epochs_of(topic.as_str());
        let mut rows = if partitions.len() <= 1 {
            SlotList::Empty
        } else {
            SlotList::Many(Vec::with_capacity(partitions.len()))
        };
        for partition in partitions.keys().copied() {
            rows.push((partition, cached_epoch(epochs, partition)));
            walked = walked.saturating_add(1);
            if walked == preferred_chunk() {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        out.push((topic.clone(), rows));
    }
    out
}

/// Drop a preferred replica when its leader epoch changed.
///
/// Pause every 1,024 partitions. Finished slices stay dropped.
async fn drop_stale_preferred(
    preferred: &mut PartitionMap<i32>,
    cluster: &Cluster,
    watched: &[PreferredEpochs],
) {
    let mut walked = 0usize;
    for (topic, rows) in watched {
        let epochs = cluster.leader_epochs_of(topic.as_str());
        for &(partition, previous) in rows {
            if cached_epoch(epochs, partition) != previous {
                let _removed = preferred.remove(topic.as_str(), partition);
            }
            walked = walked.saturating_add(1);
            if walked == preferred_chunk() {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
    }
}

/// Framed batches from one fetch response that the memory budget did not decode.
struct LeaderDialConfig {
    client_id: String,
    connect_timeout: Duration,
    tls: Option<crate::net::TlsConfig>,
    sasl_plain: Option<(String, String)>,
    sasl_scram: Option<(String, String)>,
    sasl_scram_sha512: Option<(String, String)>,
    sasl_oauthbearer: Option<String>,
    sasl_oauthbearer_oidc: Option<crate::OidcConfig>,
    /// ApiVersions already learned for each node, used when that socket is replaced.
    node_keys: HashMap<i32, Vec<ApiVersion>>,
    /// ApiVersions already learned for a broker address.
    addr_keys: HashMap<String, Vec<ApiVersion>>,
}

type LeaderDialAttempt = (i32, Result<(BrokerConn, ApiVersionsResponse)>);

enum LeaderDialEvent {
    Joined(Box<Option<std::result::Result<LeaderDialAttempt, tokio::task::JoinError>>>),
    Wake,
    Timeout,
    WatchClosed,
}

/// Leader handshakes started by [`Consumer::start_leader_dials`].
pub(crate) struct LeaderDialFlight {
    task: tokio::task::JoinHandle<Vec<OpenedLeaderDial>>,
    ready: Option<Vec<OpenedLeaderDial>>,
}

impl LeaderDialFlight {
    /// Whether the spawned dial wave already completed.
    pub(crate) fn is_ready(&self) -> bool {
        self.ready.is_some()
    }

    /// Keep finished sockets. A flight that is still dialing is aborted.
    pub(crate) fn store(mut self, consumer: &mut Consumer) {
        if let Some(opened) = self.ready.take() {
            consumer.store_opened_leaders(opened);
        }
    }

    /// Stop a dial that is still running, then keep any socket that finished.
    ///
    /// Abort only schedules cancellation. On a current-thread runtime the
    /// handshake stays inside its broker read until this caller yields. The
    /// wait stops at `deadline`, then a few extra turns let the task notice
    /// the abort. A handshake that already finished is stored whole.
    pub(crate) async fn finish(self, consumer: &mut Consumer, deadline: Instant) {
        let opened = self.take(deadline).await;
        consumer.store_opened_leaders(opened);
    }

    async fn take(mut self, deadline: Instant) -> Vec<OpenedLeaderDial> {
        if let Some(opened) = self.ready.take() {
            self.ready = Some(Vec::new());
            return opened;
        }
        if !self.task.is_finished() {
            self.task.abort();
            let mut extra = 0u32;
            while !self.task.is_finished() {
                let open = Instant::now() < deadline;
                if !open {
                    if extra >= 8 {
                        break;
                    }
                    extra = extra.saturating_add(1);
                }
                tokio::task::yield_now().await;
            }
        }
        let opened = if self.task.is_finished() {
            (&mut self.task).await.unwrap_or_default()
        } else {
            Vec::new()
        };
        self.ready = Some(Vec::new());
        opened
    }
}

impl Drop for LeaderDialFlight {
    fn drop(&mut self) {
        if self.ready.is_none() {
            self.task.abort();
        }
    }
}

impl std::future::Future for LeaderDialFlight {
    type Output = ();

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        let this = self.get_mut();
        if this.ready.is_some() {
            return std::task::Poll::Ready(());
        }
        match std::pin::Pin::new(&mut this.task).poll(cx) {
            std::task::Poll::Ready(Ok(opened)) => {
                this.ready = Some(opened);
                std::task::Poll::Ready(())
            }
            std::task::Poll::Ready(Err(_)) => {
                this.ready = Some(Vec::new());
                std::task::Poll::Ready(())
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

struct OpenedLeaderDial {
    node: i32,
    conn: BrokerConn,
    versions: ApiVersionsResponse,
}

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

/// A contiguous arrival run. Separate runs of the same partition can straddle
/// other partitions, so queue grouping alone cannot preserve delivery order.
struct FetchOffsetReset<'a> {
    completed: &'a mut PartitionMap<()>,
    need_offsets: &'a mut Vec<(Arc<str>, i32, i64)>,
    dropped: &'a mut Vec<i32>,
}

struct PendingRun {
    topic: TopicName,
    partition: i32,
    count: usize,
}

struct PendingRecords {
    partitions: PartitionMap<VecDeque<FetchedRecord>>,
    order: VecDeque<PendingRun>,
}

impl PendingRecords {
    fn new() -> Self {
        Self {
            partitions: PartitionMap::new(),
            order: VecDeque::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    fn clear(&mut self) {
        self.partitions.clear();
        self.order.clear();
    }

    /// Drop every queued record.
    ///
    /// The walk pauses every 8,192 records. Without that pause, clearing
    /// 4,000,000 pending records held the caller for 305 milliseconds.
    ///
    /// The delivery order is cleared with the records.
    async fn clear_records(&mut self) {
        let topics = std::mem::take(&mut self.partitions.topics);
        let mut walked = 0usize;
        for (_, partitions) in topics {
            for (_, queue) in partitions {
                for record in queue {
                    drop(record);
                    walked = walked.saturating_add(1);
                    if walked == 1024 {
                        walked = 0;
                        tokio::task::yield_now().await;
                    }
                }
            }
        }
        self.order.clear();
    }

    async fn prepend(&mut self, records: Vec<FetchedRecord>) {
        if records.is_empty() {
            return;
        }
        let runs = self.reserve_record_runs(&records).await;
        self.order.reserve(runs);
        let mut staged: VecDeque<PendingRun> = VecDeque::new();
        staged.reserve(runs);
        let mut walked = 0usize;
        for rec in records.into_iter().rev() {
            if let Some(run) = staged
                .front_mut()
                .filter(|run| run.topic == rec.topic && run.partition == rec.partition)
            {
                run.count += 1;
            } else {
                staged.push_front(PendingRun {
                    topic: rec.topic.clone(),
                    partition: rec.partition,
                    count: 1,
                });
            }
            if let Some(queue) = self.partitions.get_mut(&rec.topic, rec.partition) {
                queue.push_front(rec);
            } else {
                let topic = rec.topic.clone();
                let _previous =
                    self.partitions
                        .insert_owned(topic, rec.partition, VecDeque::from([rec]));
            }
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        self.prepend_staged(staged).await;
    }

    /// Put staged runs back in front of the fetch order.
    ///
    /// The walk pauses every 8,192 runs. Without that pause, prepending
    /// 4,000,000 runs held the caller for 211 milliseconds.
    ///
    /// Runs stay in the order the records were returned.
    async fn prepend_staged(&mut self, mut staged: VecDeque<PendingRun>) {
        let mut walked = 0usize;
        while let Some(run) = staged.pop_back() {
            self.order.push_front(run);
            walked = walked.saturating_add(1);
            if walked == 2 * 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
    }

    #[cfg(test)]
    fn extend(&mut self, records: Vec<FetchedRecord>) {
        let _emptied = block_on_pending(self.extend_reusing(records));
    }

    #[cfg(test)]
    fn prepend_now(&mut self, records: Vec<FetchedRecord>) {
        block_on_pending(self.prepend(records));
    }

    #[cfg(test)]
    fn drain_now(
        &mut self,
        paused: &PartitionMap<()>,
        cap: usize,
        buffered_bytes: &mut usize,
    ) -> Vec<FetchedRecord> {
        block_on_pending(self.drain(paused, cap, buffered_bytes, &mut FetchTotals::new()))
    }

    /// All records belong to the sole assigned partition. An empty queue can
    /// take their vector allocation directly and give its spare buffer back.
    fn adopt_single_partition(&mut self, records: &mut Vec<FetchedRecord>) -> bool {
        let Some(first) = records.first() else {
            return false;
        };
        let queue = self
            .partitions
            .topics
            .entry(first.topic.clone())
            .or_default()
            .entry(first.partition)
            .or_default();
        if !queue.is_empty() {
            return false;
        }
        self.order.push_back(PendingRun {
            topic: first.topic.clone(),
            partition: first.partition,
            count: records.len(),
        });
        let previous = std::mem::replace(queue, std::mem::take(records).into());
        *records = previous.into();
        true
    }

    /// Move `records` into the queues and return the emptied buffer.
    ///
    /// A long batch pauses between slices so queueing does not hold the caller.
    async fn extend_reusing(&mut self, mut records: Vec<FetchedRecord>) -> Vec<FetchedRecord> {
        let runs = self.reserve_record_runs(&records).await;
        let continued = records.first().is_some_and(|first| {
            self.order
                .back()
                .is_some_and(|run| run.topic == first.topic && run.partition == first.partition)
        });
        let added = if continued {
            runs.saturating_sub(1)
        } else {
            runs
        };
        self.order.reserve(added);
        let mut walked = 0usize;
        let mut incoming = records.drain(..);
        while let Some(first) = incoming.next() {
            // A Fetch response commonly contains many records from the same
            // partition. Resolve its queue once for this slice of the run.
            let limit = (1023 - walked).min(incoming.len());
            let extra = if runs == 1 {
                limit
            } else {
                incoming
                    .as_slice()
                    .iter()
                    .take(limit)
                    .take_while(|rec| rec.partition == first.partition && rec.topic == first.topic)
                    .count()
            };
            let count = 1 + extra;
            if let Some(run) = self
                .order
                .back_mut()
                .filter(|run| run.partition == first.partition && run.topic == first.topic)
            {
                run.count += count;
            } else {
                self.order.push_back(PendingRun {
                    topic: first.topic.clone(),
                    partition: first.partition,
                    count,
                });
            }
            let queue = self
                .partitions
                .topics
                .entry(first.topic.clone())
                .or_default()
                .entry(first.partition)
                .or_default();
            queue.push_back(first);
            queue.extend(incoming.by_ref().take(extra));
            walked += count;
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        drop(incoming);
        records
    }

    /// Size each partition queue for the next contiguous run before records move.
    ///
    /// Returns the number of runs. The caller sizes the delivery-order list
    /// from that count. A long run pauses so the scan can still reach a deadline.
    async fn reserve_record_runs(&mut self, records: &[FetchedRecord]) -> usize {
        let mut runs = 0usize;
        let mut index = 0usize;
        let mut walked = 0usize;
        while index < records.len() {
            let Some(first) = records.get(index) else {
                break;
            };
            let partition = first.partition;
            let topic = first.topic.clone();
            let mut end = index.saturating_add(1);
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
            while records
                .get(end)
                .is_some_and(|record| record.partition == partition && record.topic == topic)
            {
                end = end.saturating_add(1);
                walked = walked.saturating_add(1);
                if walked == 1024 {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
            }
            let count = end.saturating_sub(index);
            runs = runs.saturating_add(1);
            if let Some(queue) = self.partitions.get_mut(&topic, partition) {
                queue.reserve(count);
            } else {
                let _previous =
                    self.partitions
                        .insert_owned(topic, partition, VecDeque::with_capacity(count));
            }
            index = end;
        }
        runs
    }

    fn drop_for(&mut self, topic: &str, partition: i32) -> usize {
        self.drop_many(&[(topic, partition)])
    }

    fn drop_queues(&mut self, parts: &[(&str, i32)]) -> usize {
        if parts.is_empty() {
            return 0;
        }
        let drop_set: HashSet<(&str, i32)> = parts.iter().copied().collect();
        let mut removed_bytes = 0usize;
        for &(topic, partition) in &drop_set {
            if let Some(queue) = self.partitions.remove(topic, partition) {
                removed_bytes = queue
                    .iter()
                    .map(record_bytes)
                    .fold(removed_bytes, usize::saturating_add);
            }
        }
        removed_bytes
    }

    fn drop_many(&mut self, parts: &[(&str, i32)]) -> usize {
        let removed = self.drop_queues(parts);
        if parts.is_empty() {
            return removed;
        }
        let drop_set: HashSet<(&str, i32)> = parts.iter().copied().collect();
        self.order
            .retain(|run| !drop_set.contains(&(run.topic.as_str(), run.partition)));
        removed
    }

    async fn drop_partitions(&mut self, parts: &[(&str, i32)], bytes: &mut usize) {
        if parts.is_empty() {
            return;
        }
        let dropped: HashSet<_> = parts.iter().copied().collect();
        self.prune_runs(bytes, |run| {
            !dropped.contains(&(run.topic.as_str(), run.partition))
        })
        .await;
        for (index, (topic, partition)) in dropped.into_iter().enumerate() {
            self.discard_remaining_queue(topic, partition, bytes).await;
            if (index + 1).is_multiple_of(1024) {
                tokio::task::yield_now().await;
            }
        }
    }

    async fn retain_assigned(&mut self, assigned: &PartitionMap<()>, bytes: &mut usize) {
        self.prune_runs(bytes, |run| assigned.contains(&run.topic, run.partition))
            .await;
        let unassigned = self.partitions.unassigned_keys(assigned).await;
        for (index, (topic, partition)) in unassigned.into_iter().enumerate() {
            self.discard_remaining_queue(&topic, partition, bytes).await;
            if (index + 1).is_multiple_of(1024) {
                tokio::task::yield_now().await;
            }
        }
    }

    // Reservations can leave empty queues without a delivery run. Keep any
    // remaining records and their charge in the map until each one is removed.
    async fn discard_remaining_queue(&mut self, topic: &str, partition: i32, bytes: &mut usize) {
        if let Some(queue) = self.partitions.get_mut(topic, partition) {
            let mut walked = 0;
            while let Some(record) = queue.pop_front() {
                *bytes = bytes.saturating_sub(record_bytes(&record));
                walked += 1;
                if walked == 1024 {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
            }
        }
        let _empty = self.partitions.remove(topic, partition);
    }

    async fn prune_runs(&mut self, bytes: &mut usize, keep: impl Fn(&PendingRun) -> bool) {
        // An unchanged assignment needs no queue rewrites. Until the first
        // removal, cancellation can simply leave the original order in place.
        let mut prefix = 0usize;
        for run in &self.order {
            if !keep(run) {
                break;
            }
            prefix += 1;
            if prefix.is_multiple_of(1024) {
                tokio::task::yield_now().await;
            }
        }
        let remaining = self.order.len() - prefix;
        if remaining == 0 {
            return;
        }
        struct Scan<'a> {
            order: &'a mut VecDeque<PendingRun>,
            kept: usize,
        }
        impl Drop for Scan<'_> {
            fn drop(&mut self) {
                self.order.rotate_right(self.kept);
            }
        }
        self.order.rotate_left(prefix);
        let mut scan = Scan {
            order: &mut self.order,
            kept: prefix,
        };
        let mut walked = prefix % 1024;
        for _ in 0..remaining {
            let Some(run) = scan.order.front_mut() else {
                break;
            };
            if keep(run) {
                if let Some(kept) = scan.order.pop_front() {
                    scan.order.push_back(kept);
                    scan.kept += 1;
                }
            } else {
                if let Some(queue) = self.partitions.get_mut(&run.topic, run.partition) {
                    while run.count > 0 {
                        let Some(record) = queue.pop_front() else {
                            break;
                        };
                        *bytes = bytes.saturating_sub(record_bytes(&record));
                        run.count -= 1;
                        walked += 1;
                        if walked == 1024 {
                            walked = 0;
                            tokio::task::yield_now().await;
                        }
                    }
                }
                let _removed = scan.order.pop_front();
            }
            walked += 1;
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
    }

    async fn drain(
        &mut self,
        paused: &PartitionMap<()>,
        cap: usize,
        buffered_bytes: &mut usize,
        totals: &mut FetchTotals,
    ) -> Vec<FetchedRecord> {
        zero_fetch_totals(totals).await;
        let total = self.count_runnable(paused, cap).await;
        // Only admitted, runnable records contribute to this allocation. Growing
        // the vector while polling can copy a large, already-delivered prefix.
        let mut out = Vec::with_capacity(total);
        let mut index = 0;
        let mut walked = 0usize;
        let mut skipped = 0usize;
        while out.len() < cap {
            let Some(run) = self.order.get_mut(index) else {
                break;
            };
            if paused.contains(&run.topic, run.partition) {
                index += 1;
                skipped = skipped.saturating_add(1);
                if skipped == 1024 {
                    skipped = 0;
                    tokio::task::yield_now().await;
                }
                continue;
            }
            let Some(queue) = self.partitions.get_mut(&run.topic, run.partition) else {
                break;
            };
            let count = run.count.min(cap - out.len()).min(queue.len());
            let mut remaining = count;
            let mut payload_bytes = 0u64;
            while remaining > 0 {
                let take = remaining.min(1024 - walked);
                for record in queue.drain(..take) {
                    let payload = record_payload_bytes(&record);
                    payload_bytes =
                        payload_bytes.saturating_add(u64::try_from(payload).unwrap_or(u64::MAX));
                    *buffered_bytes = buffered_bytes
                        .saturating_sub(payload.saturating_add(record_header_bytes(&record)));
                    out.push(record);
                }
                // Finish the slice and update the run before yielding. A
                // cancelled drain leaves the rest of the queue reachable.
                run.count -= take;
                remaining -= take;
                walked += take;
                if walked == 1024 {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
            }
            if count > 0 {
                let n = u64::try_from(count).unwrap_or(u64::MAX);
                if let Some(total) = totals.get_mut(run.topic.as_str()) {
                    total.0 = total.0.saturating_add(n);
                    total.1 = total.1.saturating_add(payload_bytes);
                } else {
                    let _ = totals.insert(Arc::from(run.topic.as_str()), (n, payload_bytes));
                }
            }
            if run.count == 0 {
                let _removed = self.order.remove(index);
            } else {
                break;
            }
        }
        out
    }

    /// Count up to one poll of runnable records, yielding on long paused prefixes.
    async fn count_runnable(&self, paused: &PartitionMap<()>, cap: usize) -> usize {
        if cap == 0 {
            return 0;
        }
        let mut sum = 0usize;
        let mut walked = 0usize;
        for run in &self.order {
            if !paused.contains(run.topic.as_str(), run.partition) {
                sum = sum.saturating_add(run.count);
                if sum >= cap {
                    return cap;
                }
            }
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        sum
    }
}

#[cfg(test)]
fn block_on_pending<T>(future: impl std::future::Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|error| panic!("{error}"));
    runtime.block_on(future)
}

/// Partition-local cursor over aborted starts. ABORT markers retire active
/// intervals, including those whose data and marker arrive in separate replies.
#[derive(Default)]
struct AbortedIntervals {
    pending: BinaryHeap<std::cmp::Reverse<(i64, i64)>>,
    /// `(first offset, producer id)` already waiting in `pending`.
    pending_keys: HashSet<(i64, i64)>,
    active: HashMap<i64, i64>,
    completed: HashSet<(i64, i64)>,
}

impl AbortedIntervals {
    fn extend(&mut self, intervals: &[(i64, i64)]) {
        for &(pid, first) in intervals {
            if self.completed.contains(&(pid, first)) || self.active.get(&pid) == Some(&first) {
                continue;
            }
            if self.pending_keys.insert((first, pid)) {
                self.pending.push(std::cmp::Reverse((first, pid)));
            }
        }
    }

    fn advance(&mut self, last: i64) {
        while let Some(&std::cmp::Reverse((first, pid))) = self.pending.peek() {
            if first > last {
                break;
            }
            let _pending = self.pending.pop();
            let _removed = self.pending_keys.remove(&(first, pid));
            let _previous = self.active.insert(pid, first);
        }
    }

    fn abort(&mut self, pid: i64) {
        if let Some(first) = self.active.remove(&pid) {
            let _previous = self.completed.insert((pid, first));
        }
    }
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
}

/// After one leader in a multi-leader round has responded, wait this long for
/// the others. A slower leader stays in flight and is applied on a later fetch.
pub(crate) const MULTI_LEADER_COLLECTION_WINDOW: Duration = Duration::from_millis(10);

/// How long to wait for the other leaders after the first fetch reply.
///
/// The window never extends past the fetch deadline.
pub(crate) fn multi_leader_grace(elapsed: Duration, until_deadline: Duration) -> Duration {
    MULTI_LEADER_COLLECTION_WINDOW
        .saturating_sub(elapsed)
        .min(until_deadline)
}

/// Preserve each peer's completion clock while collecting a concurrent round.
struct FetchReply {
    node: i32,
    version: i16,
    received_at: Instant,
    body: Result<Bytes>,
}

/// Aborts parked leader tasks if this round is cancelled before they are
/// stored back on the consumer.
struct InflightFetches {
    set: Option<tokio::task::JoinSet<(FetchReply, BrokerConn, SessionFetchRequest)>>,
    pending: HashSet<i32>,
}

impl Drop for InflightFetches {
    fn drop(&mut self) {
        if let Some(mut set) = self.set.take() {
            set.abort_all();
        }
    }
}

impl InflightFetches {
    fn park(mut self, consumer: &mut Consumer) {
        let set = self.set.take().unwrap_or_default();
        let pending = std::mem::take(&mut self.pending);
        if set.is_empty() {
            consumer.inflight_fetches = None;
            consumer.inflight_nodes.clear();
        } else {
            consumer.inflight_fetches = Some(set);
            consumer.inflight_nodes = pending;
        }
    }
}

/// Take fetch replies that have already finished. Does not wait.
fn reap_fetch_replies(
    set: &mut tokio::task::JoinSet<(FetchReply, BrokerConn, SessionFetchRequest)>,
    conns: &mut HashMap<i32, BrokerConn>,
    sessions: &mut HashMap<i32, BrokerFetchSession>,
    ready: &mut Vec<FetchReply>,
) -> Result<()> {
    while let Some(joined) = set.try_join_next() {
        let (reply, conn, request) =
            joined.map_err(|error| Error::protocol(format!("fetch task: {error}")))?;
        if let Some(session) = sessions.get_mut(&reply.node) {
            session.reclaim_request_partitions(request);
        }
        let _ = conns.insert(reply.node, conn);
        ready.push(reply);
    }
    Ok(())
}

struct FetchBody {
    /// Partition metadata; `records` stay empty (see `batches`).
    topics: Vec<FetchedTopic>,
    /// Framed, CRC-checked batches per `[topic][partition]`, decoded only
    /// when applied so batches past the buffer budget are never inflated.
    batches: SlotList<SlotList<BatchList>>,
    endpoints: Vec<crate::protocol::api::NodeEndpoint>,
    metadata: DecodeMetadataBudget,
}

struct DecodedFetchReply {
    node: i32,
    body: Result<FetchBody>,
    recovery: Option<FetchRetry>,
}

struct SessionPartition {
    id: [u8; 16],
    data: FetchPartition,
    /// Prepare generation that last listed this partition.
    stamp: u64,
}

type SessionParts = HashMap<i32, SessionPartition>;
type ChangedFetch = HashMap<Arc<str>, ([u8; 16], Vec<FetchPartition>)>;
type SessionIdNames = HashMap<[u8; 16], Arc<str>>;

/// Position of each assigned partition in [`Consumer::assigned`].
///
/// The inner map is shared. Applying a fetch topic clones the pointer, not
/// every partition slot.
type CursorParts = Arc<HashMap<i32, usize>>;
type CursorIndex = HashMap<Arc<str>, CursorParts>;

/// A broker's cached request map is bounded by this consumer's active assignment.
/// Preparing marks the map uncertain until a response arrives, so cancellation
/// cannot reuse an epoch whose request may already have reached the broker.
struct BrokerFetchSession {
    version: Option<i16>,
    metadata: FetchMetadata,
    /// One topic name is shared by every partition of that topic.
    partitions: HashMap<Arc<str>, SessionParts>,
    awaiting_response: bool,
    /// Bumps on each prepare. A stored partition from an older generation was
    /// not in this request.
    stamp: u64,
    /// Reused incremental-request scratch. Drained into the request.
    changed: ChangedFetch,
    /// Partition lists from the previous incremental fetch. The next poll
    /// clears and refills one instead of allocating it again.
    spare_changed_parts: Vec<Vec<FetchPartition>>,
    /// Topic list from the previous fetch request. The next poll refills it.
    spare_request_topics: Vec<SessionFetchTopic>,
    /// Topic id to the stored topic name. Rebuilt when a partition is added,
    /// removed, or given a new id.
    id_names: SessionIdNames,
    id_names_dirty: bool,
}

impl Default for BrokerFetchSession {
    fn default() -> Self {
        Self {
            version: None,
            metadata: FetchMetadata::INITIAL,
            partitions: HashMap::new(),
            awaiting_response: false,
            stamp: 0,
            changed: HashMap::new(),
            spare_changed_parts: Vec::new(),
            spare_request_topics: Vec::new(),
            id_names: HashMap::new(),
            id_names_dirty: false,
        }
    }
}

struct SessionFetchTopic {
    topic: Arc<str>,
    topic_id: [u8; 16],
    partitions: Vec<FetchPartition>,
}

struct SessionForgottenTopic {
    topic: Arc<str>,
    topic_id: [u8; 16],
    partitions: Vec<i32>,
}

impl FetchRequestTopic for SessionFetchTopic {
    fn request_topic_name(&self) -> &str {
        &self.topic
    }

    fn request_topic_id(&self) -> &[u8; 16] {
        &self.topic_id
    }

    fn request_partitions(&self) -> &[FetchPartition] {
        &self.partitions
    }
}

impl FetchForgottenTopic for SessionForgottenTopic {
    fn forgotten_name(&self) -> &str {
        &self.topic
    }

    fn forgotten_id(&self) -> &[u8; 16] {
        &self.topic_id
    }

    fn forgotten_partitions(&self) -> &[i32] {
        &self.partitions
    }
}

struct SessionFetchRequest {
    metadata: FetchMetadata,
    topics: Vec<SessionFetchTopic>,
    forgotten: Vec<SessionForgottenTopic>,
}

/// Record forgotten session partitions, pausing every 8,192.
///
/// Recording 2,000,000 forgotten partitions held the caller for 786
/// milliseconds. Each partition is still stored under its topic and id.
async fn record_session_forgotten(
    forgotten: &mut HashMap<Arc<str>, HashMap<[u8; 16], Vec<i32>>>,
    items: impl IntoIterator<Item = (Arc<str>, [u8; 16], i32)>,
) {
    let mut walked = 0usize;
    for (topic, id, partition) in items {
        remember_forgotten(forgotten, topic, id, partition);
        walked = walked.saturating_add(1);
        if walked == 2 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
}

fn remember_forgotten(
    forgotten: &mut HashMap<Arc<str>, HashMap<[u8; 16], Vec<i32>>>,
    topic: Arc<str>,
    id: [u8; 16],
    partition: i32,
) {
    if let Some(ids) = forgotten.get_mut(topic.as_ref()) {
        if let Some(parts) = ids.get_mut(&id) {
            parts.push(partition);
        } else {
            let _ = ids.insert(id, vec![partition]);
        }
        return;
    }
    let mut ids = HashMap::new();
    let _ = ids.insert(id, vec![partition]);
    let _ = forgotten.insert(topic, ids);
}

/// Fetch plan carried into session preparation without copying the topic name.
struct PlannedFetch<'a> {
    topic: &'a Arc<str>,
    topic_id: [u8; 16],
    partitions: &'a [FetchPartition],
}

/// One topic stays in an array. A multi-topic fetch owns a vector.
enum PlannedList<'a> {
    One([PlannedFetch<'a>; 1]),
    Many(Vec<PlannedFetch<'a>>),
}

impl<'a> PlannedList<'a> {
    fn as_slice(&self) -> &[PlannedFetch<'a>] {
        match self {
            Self::One(topic) => topic,
            Self::Many(topics) => topics,
        }
    }
}

fn planned_fetch<'a, K>(
    topic: &'a Arc<str>,
    partitions: &'a [FetchPartition],
    overrides: &HashMap<Arc<str>, [u8; 16]>,
    known_ids: &HashMap<K, [u8; 16]>,
) -> PlannedFetch<'a>
where
    K: std::borrow::Borrow<str> + std::hash::Hash + Eq,
{
    PlannedFetch {
        topic_id: overrides
            .get(topic.as_ref())
            .or_else(|| known_ids.get(topic.as_ref()))
            .copied()
            .filter(|id| *id != [0; 16])
            .unwrap_or([0; 16]),
        topic,
        partitions,
    }
}

/// Copy planned fetch partitions, pausing every 8,192.
///
/// Copying 4,000,000 fetch partitions held the caller for 189 milliseconds.
/// Order stays the same. Each partition is still copied.
async fn copy_planned_fetch_topics(topics: &[PlannedFetch<'_>]) -> Vec<SessionFetchTopic> {
    let mut out = Vec::with_capacity(topics.len());
    let mut walked = 0usize;
    for topic in topics {
        let mut partitions = Vec::with_capacity(topic.partitions.len());
        for partition in topic.partitions {
            partitions.push(partition.clone());
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        out.push(SessionFetchTopic {
            topic: Arc::clone(topic.topic),
            topic_id: topic.topic_id,
            partitions,
        });
    }
    out
}

#[derive(Debug)]
enum SessionValidationError {
    Invalid(Error),
    Budget(Error),
}

impl fmt::Display for SessionValidationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(error) | Self::Budget(error) => error.fmt(formatter),
        }
    }
}

impl BrokerFetchSession {
    fn reset(&mut self) {
        self.metadata = self.metadata.next_close_existing_attempt_new();
        self.awaiting_response = false;
    }

    /// Membership is the session map. The response set only catches duplicates.
    ///
    /// Reading each of 200,000 topics held the caller for 195ms. A partition is still checked.
    async fn validate_partitions(
        &self,
        topics: &[FetchedTopic],
        version: i16,
        full: bool,
        metadata: &mut DecodeMetadataBudget,
    ) -> std::result::Result<(), SessionValidationError> {
        // A full response is complete when those unique members cover every
        // stored partition, so the stored set does not need its own copy.
        let unique = session_response_is_unique(topics, version, &self.id_names, metadata)
            .await
            .map_err(SessionValidationError::Budget)?;
        let mut seen = HashSet::new();
        let mut count = 0usize;
        let mut walked = 0usize;
        for topic in topics {
            let name = if version >= 13 {
                self.id_names
                    .get(&topic.topic_id)
                    .map(Arc::as_ref)
                    .ok_or_else(|| {
                        SessionValidationError::Invalid(Error::protocol(
                            "Fetch session response has an unexpected topic ID",
                        ))
                    })?
            } else {
                topic.topic.as_str()
            };
            let stored = self.partitions.get(name);
            for partition in &topic.partitions {
                let known = stored.is_some_and(|parts| parts.contains_key(&partition.partition));
                if !known
                    || (!unique
                        && !fetch_hash_set_insert(&mut seen, (name, partition.partition), metadata)
                            .map_err(SessionValidationError::Budget)?)
                {
                    return Err(SessionValidationError::Invalid(Error::protocol(
                        "Fetch session response has an extra or duplicate partition",
                    )));
                }
                if unique {
                    count = count.saturating_add(1);
                }
                walked = walked.saturating_add(1);
                if walked == 1024 {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
            }
        }
        if full {
            let mut expected = 0usize;
            let mut stored_walked = 0usize;
            for parts in self.partitions.values() {
                expected = expected.saturating_add(parts.len());
                stored_walked = stored_walked.saturating_add(1);
                if stored_walked == 8 * 1024 {
                    stored_walked = 0;
                    tokio::task::yield_now().await;
                }
            }
            let response = if unique { count } else { seen.len() };
            if response != expected {
                return Err(SessionValidationError::Invalid(Error::protocol(
                    "Fetch full session response is missing partitions",
                )));
            }
        }
        let capacity = seen.capacity();
        drop(seen);
        let released =
            fetch_hash_bytes::<(&str, i32)>(capacity).map_err(SessionValidationError::Budget)?;
        metadata
            .release::<u8>(released)
            .map_err(SessionValidationError::Budget)?;
        Ok(())
    }

    async fn prepare(&mut self, topics: &[PlannedFetch<'_>], version: i16) -> SessionFetchRequest {
        if version < 7 {
            *self = Self::default();
            return SessionFetchRequest {
                metadata: FetchMetadata::LEGACY,
                topics: copy_planned_fetch_topics(topics).await,
                forgotten: Vec::new(),
            };
        }
        if self.awaiting_response || self.version != Some(version) {
            self.reset();
        }
        self.version = Some(version);
        self.recycle_changed();
        self.stamp = self.stamp.wrapping_add(1);
        if self.stamp == 0 {
            self.clear_session_stamps().await;
            self.stamp = 1;
        }
        let stamp = self.stamp;
        let full = self.metadata.is_full();
        let mut replaced: Vec<(Arc<str>, [u8; 16], i32)> = Vec::new();
        let mut walked = 0usize;
        for topic in topics {
            if !self.partitions.contains_key(topic.topic.as_ref()) {
                let _ = self
                    .partitions
                    .insert(Arc::clone(topic.topic), SessionParts::new());
            }
            let mut changed_parts = self.take_changed_parts();
            let mut replaced_here: Vec<([u8; 16], i32)> = Vec::new();
            if let Some(slot) = self.partitions.get_mut(topic.topic.as_ref()) {
                for partition in topic.partitions {
                    walked = walked.saturating_add(1);
                    if walked == 1024 {
                        walked = 0;
                        tokio::task::yield_now().await;
                    }
                    if let Some(stored) = slot.get_mut(&partition.partition) {
                        let from_before = stored.stamp != stamp;
                        if from_before && stored.id == topic.topic_id && stored.data == *partition {
                            stored.stamp = stamp;
                            continue;
                        }
                        if stored.id != topic.topic_id {
                            self.id_names_dirty = true;
                        }
                        if !full {
                            if from_before && stored.id != topic.topic_id {
                                replaced_here.push((stored.id, partition.partition));
                            }
                            changed_parts.push(partition.clone());
                        }
                        stored.id = topic.topic_id;
                        stored.data = partition.clone();
                        stored.stamp = stamp;
                    } else {
                        self.id_names_dirty = true;
                        if !full {
                            changed_parts.push(partition.clone());
                        }
                        let _ = slot.insert(
                            partition.partition,
                            SessionPartition {
                                id: topic.topic_id,
                                data: partition.clone(),
                                stamp,
                            },
                        );
                    }
                }
            }
            if self.changed.contains_key(topic.topic.as_ref()) {
                if let Some(entry) = self.changed.get_mut(topic.topic.as_ref()) {
                    entry.0 = topic.topic_id;
                    entry.1.append(&mut changed_parts);
                }
                self.park_changed_parts(changed_parts);
            } else if !changed_parts.is_empty() {
                let _ = self
                    .changed
                    .insert(Arc::clone(topic.topic), (topic.topic_id, changed_parts));
            } else {
                self.park_changed_parts(changed_parts);
            }
            if !replaced_here.is_empty() {
                if let Some((name, _)) = self.partitions.get_key_value(topic.topic.as_ref()) {
                    for (id, partition) in replaced_here {
                        replaced.push((Arc::clone(name), id, partition));
                    }
                }
            }
        }
        let (dropped, membership_changed) = self.drop_unprepared_partitions(stamp, full).await;
        if membership_changed {
            self.id_names_dirty = true;
        }
        self.refresh_id_names().await;
        let mut forgotten: HashMap<Arc<str>, HashMap<[u8; 16], Vec<i32>>> = HashMap::new();
        if !full {
            record_session_forgotten(&mut forgotten, replaced.into_iter().chain(dropped)).await;
        }
        let mut built = self.take_request_topics();
        if full {
            built.extend(copy_planned_fetch_topics(topics).await);
        } else {
            built.extend(self.changed.drain().map(|(topic, (topic_id, partitions))| {
                SessionFetchTopic {
                    topic,
                    topic_id,
                    partitions,
                }
            }));
        }
        let topics = built;
        self.awaiting_response = true;
        let mut forgotten: Vec<_> = forgotten
            .into_iter()
            .flat_map(|(topic, ids)| {
                ids.into_iter().map(move |(topic_id, mut partitions)| {
                    partitions.sort_unstable();
                    SessionForgottenTopic {
                        topic: Arc::clone(&topic),
                        topic_id,
                        partitions,
                    }
                })
            })
            .collect();
        forgotten.sort_by(|a, b| (&a.topic, a.topic_id).cmp(&(&b.topic, b.topic_id)));
        SessionFetchRequest {
            metadata: self.metadata,
            topics,
            forgotten,
        }
    }

    fn recycle_changed(&mut self) {
        let mut drained = std::mem::take(&mut self.changed);
        for (_, (_, parts)) in drained.drain() {
            self.park_changed_parts(parts);
        }
        self.changed = drained;
    }

    fn take_changed_parts(&mut self) -> Vec<FetchPartition> {
        let mut parts = self.spare_changed_parts.pop().unwrap_or_default();
        parts.clear();
        parts
    }

    fn park_changed_parts(&mut self, mut parts: Vec<FetchPartition>) {
        parts.clear();
        if parts.capacity() == 0 {
            return;
        }
        self.spare_changed_parts.push(parts);
    }

    fn take_request_topics(&mut self) -> Vec<SessionFetchTopic> {
        let mut topics = std::mem::take(&mut self.spare_request_topics);
        topics.clear();
        topics
    }

    fn park_request_topics(&mut self, mut topics: Vec<SessionFetchTopic>) {
        topics.clear();
        if topics.capacity() == 0 {
            return;
        }
        if topics.capacity() > self.spare_request_topics.capacity() {
            self.spare_request_topics = topics;
        }
    }

    fn reclaim_request_partitions(&mut self, mut request: SessionFetchRequest) {
        for topic in request.topics.drain(..) {
            self.park_changed_parts(topic.partitions);
        }
        self.park_request_topics(request.topics);
    }

    /// Drop stored partitions that this prepare did not list.
    ///
    /// Dropping 2,000,000 unprepared session partitions held the caller for
    /// 182 milliseconds. A partition listed in this request stays. An empty
    /// topic is removed.
    async fn drop_unprepared_partitions(
        &mut self,
        stamp: u64,
        full: bool,
    ) -> (Vec<(Arc<str>, [u8; 16], i32)>, bool) {
        let taken = std::mem::take(&mut self.partitions);
        let mut dropped = Vec::new();
        let mut membership_changed = false;
        let mut walked = 0usize;
        for (topic, parts) in taken {
            let mut next = SessionParts::new();
            for (partition, stored) in parts {
                if stored.stamp == stamp {
                    let _kept = next.insert(partition, stored);
                } else {
                    membership_changed = true;
                    if !full {
                        dropped.push((Arc::clone(&topic), stored.id, partition));
                    }
                }
                walked = walked.saturating_add(1);
                if walked == 2 * 1024 {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
            }
            if !next.is_empty() {
                let _stored = self.partitions.insert(topic, next);
            }
        }
        (dropped, membership_changed)
    }

    /// Zero every stored prepare generation, pausing every 8,192 partitions.
    ///
    /// Clearing 5,000,000 session stamps held the caller for 171 milliseconds.
    /// This runs when the prepare generation wraps. Each stored partition is
    /// still kept.
    async fn clear_session_stamps(&mut self) {
        let mut walked = 0usize;
        for parts in self.partitions.values_mut() {
            for stored in parts.values_mut() {
                stored.stamp = 0;
                walked = walked.saturating_add(1);
                if walked == 1024 {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
            }
        }
    }

    /// Rebuild the topic-id index, pausing every 8,192 partitions.
    ///
    /// Refreshing 2,000,000 session topic ids held the caller for 1.507
    /// seconds. The last stored name for an id wins. A clean index is left
    /// unchanged.
    async fn refresh_id_names(&mut self) {
        if !self.id_names_dirty {
            return;
        }
        self.id_names.clear();
        let mut walked = 0usize;
        for (name, parts) in &self.partitions {
            for stored in parts.values() {
                let _stored = self.id_names.insert(stored.id, Arc::clone(name));
                walked = walked.saturating_add(1);
                if walked == 1024 {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
            }
        }
        self.id_names_dirty = false;
    }

    fn response(&mut self, body: &Bytes, version: i16) -> Result<()> {
        if version < 7 {
            return Ok(());
        }
        let mut header = body.as_ref();
        let result = (|| {
            let _throttle = crate::protocol::buf::get_i32(&mut header)?;
            let code = crate::protocol::buf::get_i16(&mut header)?;
            let id = crate::protocol::buf::get_i32(&mut header)?;
            if code != 0 {
                if code == error::FETCH_SESSION_ID_NOT_FOUND {
                    self.metadata = FetchMetadata::INITIAL;
                }
                return Err(Error::broker(code, "Fetch session"));
            }
            if id < 0 || (!self.metadata.is_full() && id != 0 && id != self.metadata.session_id()) {
                return Err(Error::protocol(
                    "Fetch response has an invalid session identity",
                ));
            }
            self.metadata = if id == FetchMetadata::INVALID_SESSION_ID {
                FetchMetadata::INITIAL
            } else if self.metadata.is_full() {
                FetchMetadata::new_incremental(id)
            } else {
                self.metadata.next_incremental()
            };
            self.awaiting_response = false;
            Ok(())
        })();
        if result.is_err() {
            self.reset();
        }
        result
    }
}

/// Thread-safe handle that interrupts [`Consumer::fetch`] / group `poll`.
///
/// [`Consumer`] is not `Sync`. Clone this handle onto another task for shutdown.
#[derive(Clone)]
pub struct WakeupHandle {
    flag: Arc<AtomicBool>,
    tx: watch::Sender<bool>,
}

impl WakeupHandle {
    /// Make the next (or in-flight) fetch return [`Error::Wakeup`].
    pub fn wakeup(&self) {
        self.flag.store(true, Ordering::SeqCst);
        let _previous = self.tx.send_replace(true);
    }
}

/// Shut a dedicated fetch socket down after its session close.
///
/// The socket is not reused. Dropping it aborts the idle watch, so the broker
/// stays in its read until that watch is scheduled.
async fn retire_fetch_conn(mut conn: BrokerConn) {
    conn.close();
    conn.release_if_closed().await;
}

/// Send Fetch epoch `-1` on `conn` and leave the socket with that response read.
async fn send_fetch_session_close(
    conn: &mut crate::net::BrokerConn,
    session: &BrokerFetchSession,
    throttle_until: Option<Instant>,
    wakeup_tx: &watch::Sender<bool>,
    cfg: &ConsumerConfig,
    deadline: Instant,
) -> Result<()> {
    if Instant::now() >= deadline || conn.fetch_version() < 7 {
        return Ok(());
    }
    let version = conn.fetch_version();
    let mut wakeup = wakeup_tx.subscribe();
    if let Some(until) = throttle_until {
        // Terminal requests still obey the broker's quota. Drop the close
        // when the mute outlives the remaining retirement budget.
        if until >= deadline {
            return Ok(());
        }
        tokio::select! {
            biased;
            result = wakeup.wait_for(|on| *on) => {
                drop(result);
                return Err(Error::Wakeup);
            }
            // The quota wait is off the socket read. A broker that leaves
            // during it must not keep this connection until the quota ends.
            // A queued response must not finish the wait: that skips the
            // quota and sends the close immediately.
            _ = conn.peer_left() => {
                return Err(Error::Closed);
            }
            _ = tokio::time::sleep(until.saturating_duration_since(Instant::now())) => {}
        }
    }
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Ok(());
    }
    let metadata = session.metadata.next_close_existing();
    let rack = cfg.rack.clone();
    let isolation = cfg.isolation_level.as_i8();
    let max_bytes = cfg.max_bytes;
    tokio::select! {
        biased;
        result = wakeup.wait_for(|on| *on) => {
            drop(result);
            Err(Error::Wakeup)
        }
        result = conn.roundtrip(FETCH, version, |buf| {
            encode_fetch_request_topics(
                buf,
                version,
                0,
                1,
                max_bytes,
                isolation,
                &[] as &[SessionFetchTopic],
                rack.as_deref(),
                metadata,
                &[] as &[SessionForgottenTopic],
            )
        }, remaining) => {
            drop(result);
            Ok(())
        }
    }
}

fn configure_fetch_conn(conn: &mut BrokerConn, versions_resp: &ApiVersionsResponse) {
    if let Some(fv) = versions_resp
        .api_version(FETCH)
        .and_then(|v| pick_version(v.min_version, v.max_version, 4, FETCH_CRATE_MAX_VERSION))
    {
        conn.set_fetch_version(fv);
    }
    sasl::apply_api_keys(conn, &versions_resp.api_keys);
}

fn startup_remaining(deadline: Instant) -> Result<Duration> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        Err(Error::Timeout)
    } else {
        Ok(remaining)
    }
}

/// An aborted idle watcher may keep the socket until the runtime polls it
/// again. Retire an unfinished handshake even when its caller is cancelled.
struct PendingConsumerHandshake<'a> {
    conn: &'a mut BrokerConn,
    ready: bool,
}

impl<'a> PendingConsumerHandshake<'a> {
    fn new(conn: &'a mut BrokerConn) -> Self {
        Self { conn, ready: false }
    }

    fn complete(mut self) {
        self.ready = true;
    }
}

impl Drop for PendingConsumerHandshake<'_> {
    fn drop(&mut self) {
        if !self.ready {
            let _retired = self.conn.try_retire_physical();
        }
    }
}

impl Consumer {
    pub(crate) fn bootstrap_addr(&self) -> &str {
        self.conn.addr()
    }

    pub(crate) fn has_api_keys(&self) -> bool {
        !self.versions.is_empty()
    }

    pub(crate) fn copy_api_keys(&self) -> Vec<ApiVersion> {
        self.versions.values().cloned().collect()
    }

    /// Remember ApiVersions for the broker at `addr`.
    ///
    /// The node id is also recorded once metadata names that address. A new
    /// connection negotiates its own versions before using it.
    pub(crate) fn remember_broker_versions(&mut self, addr: &str, keys: Vec<ApiVersion>) {
        if keys.is_empty() || addr.is_empty() {
            return;
        }
        if !self.learned_broker_keys.contains_key(addr) {
            let _stored = self
                .learned_broker_keys
                .insert(addr.to_string(), keys.clone());
        }
        let Some(node) = self
            .cluster
            .brokers
            .iter()
            .find_map(|(id, broker)| (broker == addr).then_some(*id))
        else {
            return;
        };
        if self.node_api_keys.contains_key(&node) {
            return;
        }
        let _stored = self.node_api_keys.insert(node, keys);
    }

    pub(crate) fn learned_keys_for(&self, addr: &str) -> Option<Vec<ApiVersion>> {
        self.learned_broker_keys.get(addr).cloned()
    }

    /// ApiVersions learned by broker address, including sibling bootstraps.
    pub(crate) fn copy_learned_broker_keys(&self) -> HashMap<String, Vec<ApiVersion>> {
        self.learned_broker_keys.clone()
    }

    /// Connect with default config to one bootstrap server.
    pub async fn connect(bootstrap: impl Into<String>) -> Result<Self> {
        Self::new(ConsumerConfig::bootstrap([bootstrap.into()])).await
    }

    /// Connect using `cfg`. Negotiates ApiVersions and optional SASL/TLS.
    pub async fn new(cfg: ConsumerConfig) -> Result<Self> {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        Self::connect_within(cfg, deadline).await
    }

    /// Race bootstrap handshakes and return as soon as the losers have stopped.
    ///
    /// [`Self::new`] continues with metadata after this race, and those later
    /// awaits hide a handshake that was only aborted.
    #[doc(hidden)]
    pub async fn test_race_bootstrap(cfg: ConsumerConfig) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        let _opened = Self::open_bootstrap(&cfg, deadline).await?;
        Ok(())
    }

    /// Connect using only the time still left on `deadline`.
    async fn open_one_bootstrap(
        cfg: &ConsumerConfig,
        addr: &str,
        deadline: Instant,
    ) -> Result<(BrokerConn, crate::protocol::api::ApiVersionsResponse)> {
        let opened = async {
            let remaining = startup_remaining(deadline)?;
            let mut conn = tokio::time::timeout(
                remaining,
                BrokerConn::connect_tls(
                    addr,
                    &cfg.client_id,
                    cfg.connect_timeout.min(remaining),
                    cfg.tls.as_ref(),
                ),
            )
            .await
            .map_err(|_| Error::Timeout)??;
            let handshake = PendingConsumerHandshake::new(&mut conn);
            let remaining = startup_remaining(deadline)?;
            let resp = tokio::time::timeout(
                remaining,
                crate::protocol::api::negotiate_api_versions(handshake.conn, remaining),
            )
            .await
            .map_err(|_| Error::Timeout)??;
            sasl::apply_api_keys(handshake.conn, &resp.api_keys);
            let remaining = startup_remaining(deadline)?;
            tokio::time::timeout(
                remaining,
                sasl::authenticate(
                    handshake.conn,
                    cfg.sasl_plain.as_ref(),
                    cfg.sasl_scram.as_ref(),
                    cfg.sasl_scram_sha512.as_ref(),
                    cfg.sasl_oauthbearer.as_deref(),
                    cfg.sasl_oauthbearer_oidc.as_ref(),
                    remaining,
                ),
            )
            .await
            .map_err(|_| Error::Timeout)??;
            handshake.complete();
            Ok((conn, resp))
        }
        .await;
        // A failed handshake drops its socket in this call. Yield so the broker
        // observes that close before the error returns. A successful dial keeps
        // the socket and does not wait.
        if opened.is_err() {
            crate::net::settle_closed_socket().await;
        }
        opened
    }

    async fn open_bootstrap(
        cfg: &ConsumerConfig,
        deadline: Instant,
    ) -> Result<(
        BrokerConn,
        crate::protocol::api::ApiVersionsResponse,
        Vec<(String, Vec<ApiVersion>)>,
    )> {
        if cfg.bootstrap.len() <= 1 {
            let addr = cfg
                .bootstrap
                .first()
                .ok_or_else(|| Error::protocol("all bootstrap servers failed"))?;
            let (conn, resp) = Self::open_one_bootstrap(cfg, addr, deadline).await?;
            return Ok((conn, resp, Vec::new()));
        }
        let mut inflight = tokio::task::JoinSet::new();
        for addr in &cfg.bootstrap {
            let cfg = cfg.clone();
            let addr = addr.clone();
            let _ = inflight
                .spawn(async move { Consumer::open_one_bootstrap(&cfg, &addr, deadline).await });
        }
        let mut last = Error::protocol("all bootstrap servers failed");
        let mut finished = Vec::new();
        while !inflight.is_empty() {
            let Some(joined) = inflight.join_next().await else {
                break;
            };
            match joined {
                Ok(Ok(opened)) => {
                    finished.push(opened);
                    let gather = deadline
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(5));
                    let gather_done = tokio::time::sleep(gather);
                    tokio::pin!(gather_done);
                    loop {
                        tokio::select! {
                            biased;
                            joined = inflight.join_next(), if !inflight.is_empty() => {
                                match joined {
                                    Some(Ok(Ok(opened))) => finished.push(opened),
                                    Some(Ok(Err(error))) => last = error,
                                    _ => {}
                                }
                            }
                            () = &mut gather_done => break,
                        }
                    }
                    break;
                }
                Ok(Err(error)) => last = error,
                Err(error) => last = Error::protocol(format!("bootstrap handshake: {error}")),
            }
        }
        Self::finish_aborted_dial_set(&mut inflight).await;
        // The aborted task drops its socket when it is polled. One more turn
        // lets the peer observe that close before this race returns.
        tokio::task::yield_now().await;
        let mut rest = finished.into_iter();
        let Some((conn, resp)) = rest.next() else {
            return Err(last);
        };
        let mut learned = Vec::new();
        for (mut spare, versions) in rest {
            if !versions.api_keys.is_empty() {
                learned.push((spare.addr().to_string(), versions.api_keys));
            }
            Self::retire_consumer_socket(&mut spare).await;
        }
        Ok((conn, resp, learned))
    }

    pub(crate) async fn connect_within(cfg: ConsumerConfig, deadline: Instant) -> Result<Self> {
        crate::net::Deadline::from_std(deadline)
            .run(Self::new_until(cfg, deadline))
            .await
    }

    async fn new_until(cfg: ConsumerConfig, deadline: Instant) -> Result<Self> {
        if cfg.bootstrap.len() > 16 || cfg.client_id.len() > i16::MAX as usize {
            return Err(Error::protocol(
                "bootstrap/client ID exceeds discovery limit",
            ));
        }
        if !(64 * 1024..=1024 * 1024 * 1024).contains(&cfg.fetch_metadata_max_bytes) {
            return Err(Error::protocol(
                "fetch metadata limit must be between 64 KiB and 1 GiB",
            ));
        }
        if cfg.max_poll_records == Some(0) {
            return Err(Error::protocol("max.poll.records must be at least 1"));
        }
        let Ok(session_ms) = u128::try_from(cfg.session_timeout_ms) else {
            return Err(Error::protocol("session.timeout.ms must be at least 1"));
        };
        if session_ms == 0 {
            return Err(Error::protocol("session.timeout.ms must be at least 1"));
        }
        if cfg.heartbeat_interval.as_millis() >= session_ms {
            return Err(Error::protocol(
                "heartbeat.interval.ms must be lower than session.timeout.ms",
            ));
        }
        let mut cfg = cfg;
        for (field, value) in [
            ("max_wait_ms", cfg.max_wait_ms),
            ("min_bytes", cfg.min_bytes),
            ("max_bytes", cfg.max_bytes),
            ("max_partition_fetch_bytes", cfg.max_partition_fetch_bytes),
        ] {
            if value < 0 {
                return Err(Error::protocol(format!("{field} must be nonnegative")));
            }
        }
        let Ok(wait_ms) = u32::try_from(cfg.max_wait_ms) else {
            return Err(Error::protocol("max_wait_ms must be nonnegative"));
        };
        if u128::from(wait_ms) >= cfg.request_timeout.as_millis() {
            return Err(Error::protocol(
                "request.timeout.ms must be greater than fetch.max.wait.ms",
            ));
        }
        cfg.bootstrap = crate::net::parse_and_validate_addresses(&cfg.bootstrap)?;
        let rack_id = cfg.rack.as_deref().map(Arc::<str>::from);
        let (mut conn, resp, siblings) = Self::open_bootstrap(&cfg, deadline).await?;
        let mut versions = HashMap::new();
        for api in resp.api_keys {
            let _prev = versions.insert(api.api_key, api);
        }
        // Best-effort: each leader connection negotiates its own Fetch
        // version in `open_node_conn`; the fetch path fails per-peer when a
        // leader cannot speak Fetch v4-18 (KL03-22, mirrors KL03-11).
        if let Some(fv) = versions
            .get(&FETCH)
            .and_then(|v| pick_version(v.min_version, v.max_version, 4, FETCH_CRATE_MAX_VERSION))
        {
            conn.set_fetch_version(fv);
        }
        let metadata_version = versions
            .get(&METADATA)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 13))
            .ok_or_else(|| Error::Unsupported("broker does not support Metadata".into()))?;
        let telemetry_version = versions
            .get(&GET_TELEMETRY_SUBSCRIPTIONS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        Ok(Self {
            cfg,
            conn,
            versions,
            metadata_version,
            metadata: None,
            full_metadata_at: None,
            name_to_id: HashMap::new(),
            id_to_name: HashMap::new(),
            cluster: Cluster::default(),
            conns: HashMap::new(),
            redial_nodes: Vec::new(),
            redial_seen: HashSet::new(),
            list_offsets_ranges: HashMap::new(),
            leader_epoch_ranges: HashMap::new(),
            node_api_keys: HashMap::new(),
            learned_broker_keys: siblings.into_iter().collect(),
            fetch_throttles: HashMap::new(),
            fetch_sessions: HashMap::new(),
            fetch_plan: HashMap::new(),
            throttle_metrics: crate::metrics::ThrottleTracker::default(),
            assigned: Vec::new(),
            cursor_index: None,
            cursor_slots: None,
            assigned_topic_ids: HashMap::new(),
            fetched_epochs: Vec::new(),
            fetch_rollback: Vec::new(),
            preferred: PartitionMap::new(),
            paused: PartitionMap::new(),
            pending: PendingRecords::new(),
            retained: PartitionMap::new(),
            retained_bytes: 0,
            buffered_bytes: 0,
            aborted: PartitionMap::new(),
            m_fetch_rounds: AtomicU64::new(0),
            m_records: AtomicU64::new(0),
            m_bytes: AtomicU64::new(0),
            m_errors: AtomicU64::new(0),
            m_reconnects: AtomicU64::new(0),
            wakeup: Arc::new(AtomicBool::new(false)),
            wakeup_tx: watch::channel(false).0,
            telemetry_version,
            client_instance_id: None,
            m_fetch_latency: crate::metrics::LatencyTracker::new(),
            topic_metrics: HashMap::new(),
            fetch_return_totals: HashMap::new(),
            fetch_completed: PartitionMap::new(),
            last_fetch_records: 0,
            spare_fetch_records: Vec::new(),
            spare_replies: Vec::new(),
            spare_decoded: Vec::new(),
            spare_leaders: Vec::new(),
            spare_connected: Vec::new(),
            rack_id,
            spare_fetch_topics: Vec::new(),
            metadata_topics: Vec::new(),
            epoch_topics: Vec::new(),
            epoch_fetched: Vec::new(),
            reconnect_fails: HashMap::new(),
            inflight_fetches: None,
            inflight_nodes: HashSet::new(),
            inflight_fetch_tasks: Vec::new(),
        })
    }

    /// A consumer that already holds `conn`, for tests of socket waits.
    #[cfg(test)]
    pub(crate) fn test_holding(cfg: ConsumerConfig, conn: BrokerConn) -> Self {
        let rack_id = cfg.rack.as_deref().map(Arc::<str>::from);
        Self {
            cfg,
            conn,
            versions: HashMap::new(),
            metadata_version: 0,
            metadata: None,
            full_metadata_at: None,
            name_to_id: HashMap::new(),
            id_to_name: HashMap::new(),
            cluster: Cluster::default(),
            conns: HashMap::new(),
            redial_nodes: Vec::new(),
            redial_seen: HashSet::new(),
            list_offsets_ranges: HashMap::new(),
            leader_epoch_ranges: HashMap::new(),
            node_api_keys: HashMap::new(),
            learned_broker_keys: HashMap::new(),
            fetch_throttles: HashMap::new(),
            fetch_sessions: HashMap::new(),
            fetch_plan: HashMap::new(),
            throttle_metrics: crate::metrics::ThrottleTracker::default(),
            assigned: Vec::new(),
            cursor_index: None,
            cursor_slots: None,
            assigned_topic_ids: HashMap::new(),
            fetched_epochs: Vec::new(),
            fetch_rollback: Vec::new(),
            preferred: PartitionMap::new(),
            paused: PartitionMap::new(),
            pending: PendingRecords::new(),
            retained: PartitionMap::new(),
            retained_bytes: 0,
            buffered_bytes: 0,
            aborted: PartitionMap::new(),
            m_fetch_rounds: AtomicU64::new(0),
            m_records: AtomicU64::new(0),
            m_bytes: AtomicU64::new(0),
            m_errors: AtomicU64::new(0),
            m_reconnects: AtomicU64::new(0),
            wakeup: Arc::new(AtomicBool::new(false)),
            wakeup_tx: watch::channel(false).0,
            telemetry_version: None,
            client_instance_id: None,
            m_fetch_latency: crate::metrics::LatencyTracker::new(),
            topic_metrics: HashMap::new(),
            fetch_return_totals: HashMap::new(),
            fetch_completed: PartitionMap::new(),
            last_fetch_records: 0,
            spare_fetch_records: Vec::new(),
            spare_replies: Vec::new(),
            spare_decoded: Vec::new(),
            spare_leaders: Vec::new(),
            spare_connected: Vec::new(),
            rack_id,
            spare_fetch_topics: Vec::new(),
            metadata_topics: Vec::new(),
            epoch_topics: Vec::new(),
            epoch_fetched: Vec::new(),
            reconnect_fails: HashMap::new(),
            inflight_fetches: None,
            inflight_nodes: HashSet::new(),
            inflight_fetch_tasks: Vec::new(),
        }
    }

    /// Assign one partition at `offset`. Replaces a previous offset for the same pair.
    ///
    /// Java `assign` calls [`crate::protocol::group::Topic::validate`] on the topic name.
    pub async fn assign(
        &mut self,
        topic: impl Into<String>,
        partition: i32,
        offset: i64,
    ) -> Result<()> {
        let topic_name = topic.into();
        require_partition(partition)?;
        require_fetch_offset(offset)?;
        Topic::validate(&topic_name)?;
        self.reject_pending_wakeup()?;
        self.finish_inflight_fetches(self.cfg.request_timeout).await;
        self.refresh_topic_metadata(&topic_name).await?;
        self.drop_pending_for_cooperative(&topic_name, partition)
            .await;
        if let Some(pos) = self
            .assigned
            .iter()
            .position(|(t, p, _)| t.as_ref() == topic_name.as_str() && *p == partition)
        {
            self.remove_assigned_at(pos);
        }
        let topic = assigned_topic_name(&self.name_to_id, &topic_name);
        self.push_assigned(Arc::clone(&topic), partition, offset);
        self.cursor_index = None;
        self.cursor_slots = None;
        if let Some(parts) = self.assigned_topic_ids.get_mut(topic.as_ref()) {
            let _previous = parts.remove(&partition);
        }
        self.capture_assigned_topic_ids().await;
        Ok(())
    }

    /// Replace the assignment with these `(partition, offset)` pairs.
    pub async fn assign_many(
        &mut self,
        starts: impl IntoIterator<Item = (impl Into<TopicPartition>, i64)>,
    ) -> Result<()> {
        let triples: Vec<(String, i32, i64)> = starts
            .into_iter()
            .map(|(tp, offset)| {
                let tp = tp.into();
                (tp.topic, tp.partition, offset)
            })
            .collect();
        self.assign_all_opts(&triples, true, false).await
    }

    /// Replace the assignment (Java `assign(Collection)`).
    ///
    /// Offsets come from [`ConsumerConfig::auto_offset_reset`] via ListOffsets
    /// (`earliest` or `latest`). [`crate::AutoOffsetReset::None`] is an error
    /// (a manual consumer has no committed offsets). An empty list drops the
    /// assignment ([`Self::unassign`]). Each topic name is checked with
    /// [`crate::protocol::group::Topic::validate`].
    ///
    /// Waits up to [`ConsumerConfig::request_timeout`]. For a one-shot
    /// timeout, use [`Self::assign_partitions_timeout`].
    pub async fn assign_partitions(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<()> {
        let timeout = self.cfg.request_timeout;
        self.assign_partitions_timeout(partitions, timeout).await
    }

    /// [`Self::assign_partitions`] with a one-shot timeout for ListOffsets.
    pub async fn assign_partitions_timeout(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
        timeout: Duration,
    ) -> Result<()> {
        let tps: Vec<TopicPartition> = partitions.into_iter().map(Into::into).collect();
        if tps.is_empty() {
            self.unassign();
            return Ok(());
        }
        validate_topic_partitions(&tps).await?;
        let timestamp = match self.cfg.auto_offset_reset {
            crate::AutoOffsetReset::Earliest => crate::EARLIEST_TIMESTAMP,
            crate::AutoOffsetReset::Latest => crate::LATEST_TIMESTAMP,
            crate::AutoOffsetReset::None => {
                return Err(Error::protocol(
                    "auto.offset.reset=none: no offset for manual assign",
                ));
            }
        };
        let starts = self.offsets_at(tps, timestamp, timeout).await?;
        let triples: Vec<(String, i32, i64)> = starts
            .into_iter()
            .map(|(tp, offset)| (tp.topic, tp.partition, offset))
            .collect();
        self.assign_all(&triples).await
    }

    /// Drop every assigned partition (Java `unsubscribe` for a manual consumer).
    pub fn unassign(&mut self) {
        self.clear_assignment();
    }

    /// Assign every partition of `topic` at `offset` (from metadata).
    ///
    /// Java `assign` calls [`crate::protocol::group::Topic::validate`] on the topic name.
    pub async fn assign_topic(&mut self, topic: impl Into<String>, offset: i64) -> Result<()> {
        let topic = topic.into();
        require_fetch_offset(offset)?;
        Topic::validate(&topic)?;
        self.reject_pending_wakeup()?;
        self.refresh_topic_metadata(&topic).await?;
        let Some(md) = self.metadata.as_ref() else {
            return Err(Error::UnknownTopic(topic));
        };
        let entries: Vec<(i16, Vec<i32>)> = md
            .topics
            .iter()
            .filter(|tmd| tmd.name.as_deref() == Some(topic.as_str()))
            .map(|tmd| {
                (
                    tmd.error_code,
                    tmd.partitions
                        .iter()
                        .map(|partition| partition.partition_index)
                        .collect(),
                )
            })
            .collect();
        let parts = match listed_partition_indexes(
            entries.iter().map(|(error, ids)| (*error, ids.as_slice())),
        ) {
            ListedPartitions::Indexes(indexes) if !indexes.is_empty() => indexes,
            ListedPartitions::Indexes(_) | ListedPartitions::Missing => {
                return Err(Error::UnknownTopic(topic));
            }
            ListedPartitions::Error(code) => return Err(Error::broker(code, topic)),
        };
        self.retain_assigned_topics(|name| name != topic.as_str());
        let _removed = self.assigned_topic_ids.remove(topic.as_str());
        let name = assigned_topic_name(&self.name_to_id, &topic);
        let drop_parts: Vec<(&str, i32)> = parts
            .iter()
            .map(|partition| (topic.as_str(), *partition))
            .collect();
        self.drop_pending_many(&drop_parts).await;
        for p in parts {
            self.push_assigned(Arc::clone(&name), p, offset);
        }
        self.cursor_index = None;
        self.cursor_slots = None;
        self.capture_assigned_topic_ids().await;
        Ok(())
    }

    /// Assigned partitions (Java `assignment`). Offsets are [`Self::positions`].
    #[must_use]
    pub fn assignment(&self) -> Vec<TopicPartition> {
        self.assigned
            .iter()
            .map(|(t, p, _)| TopicPartition::new(t.as_ref(), *p))
            .collect()
    }

    /// [`Self::assignment`], pausing every 8,192 partitions.
    ///
    /// Copying 2,000,000 assignment partitions held the caller for 156
    /// milliseconds. Each name is copied. Order stays the same.
    #[must_use]
    pub async fn assignment_async(&self) -> Vec<TopicPartition> {
        self.assignment_cooperative().await
    }

    pub(crate) async fn assignment_cooperative(&self) -> Vec<TopicPartition> {
        let mut out = Vec::with_capacity(self.assigned.len());
        let mut walked = 0usize;
        for (topic, partition, _) in &self.assigned {
            out.push(TopicPartition::new(topic.as_ref(), *partition));
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        out
    }

    pub(crate) async fn assignment_pairs_cooperative(&self) -> Vec<(String, i32)> {
        let mut out = Vec::with_capacity(self.assigned.len());
        let mut walked = 0usize;
        for (topic, partition, _) in &self.assigned {
            out.push((topic.as_ref().to_owned(), *partition));
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        out
    }

    /// Same as [`Self::assignment`].
    #[must_use]
    pub fn assigned_partitions(&self) -> Vec<TopicPartition> {
        self.assignment()
    }

    /// Delivered positions that can be committed, with the leader epoch for each.
    ///
    /// Partitions of one topic share that topic's leader-epoch list and pending
    /// queue. A negative delivered offset is omitted. `out` is cleared and
    /// refilled so a poll can keep the previous allocation.
    pub(crate) fn fill_delivered_positions_shared(&self, out: &mut Vec<(Arc<str>, i32, i64)>) {
        out.clear();
        let mut cached_topic = None;
        let mut cached_name: Option<&str> = None;
        let mut pending_parts: Option<&HashMap<i32, VecDeque<FetchedRecord>>> = None;
        for (topic, partition, offset) in &self.assigned {
            if !reuse_topic_cache(&mut cached_topic, &mut cached_name, topic) {
                pending_parts = self.pending.partitions.topic_partitions(topic.as_ref());
            }
            let front = pending_parts
                .and_then(|parts| parts.get(partition))
                .and_then(|records| records.front());
            let delivered = front.map(|record| record.offset).unwrap_or(*offset);
            let Some(position) = defined_position(delivered) else {
                continue;
            };
            out.push((Arc::clone(topic), *partition, position));
        }
    }

    /// Fill delivered positions, pausing every 8,192 assigned partitions.
    ///
    /// Filling 5,000,000 positions held the caller for 218 milliseconds. A
    /// negative position is still omitted. Order stays the assignment order.
    pub(crate) async fn fill_delivered_positions_shared_cooperative(
        &self,
        out: &mut Vec<(Arc<str>, i32, i64)>,
    ) {
        out.clear();
        let mut cached_topic = None;
        let mut cached_name: Option<&str> = None;
        let mut pending_parts: Option<&HashMap<i32, VecDeque<FetchedRecord>>> = None;
        let mut walked = 0usize;
        for (topic, partition, offset) in &self.assigned {
            if !reuse_topic_cache(&mut cached_topic, &mut cached_name, topic) {
                pending_parts = self.pending.partitions.topic_partitions(topic.as_ref());
            }
            let front = pending_parts
                .and_then(|parts| parts.get(partition))
                .and_then(|records| records.front());
            let delivered = front.map(|record| record.offset).unwrap_or(*offset);
            if let Some(position) = defined_position(delivered) {
                out.push((Arc::clone(topic), *partition, position));
            }
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                cached_topic = None;
                cached_name = None;
                pending_parts = None;
                tokio::task::yield_now().await;
            }
        }
    }

    pub(crate) async fn delivered_commit_offsets_cooperative(
        &self,
    ) -> Vec<(TopicPartition, OffsetAndMetadata)> {
        let mut cached_topic = None;
        let mut cached_name: Option<&str> = None;
        let mut epochs: &[i32] = &[];
        let mut pending_parts: Option<&HashMap<i32, VecDeque<FetchedRecord>>> = None;
        let mut out = Vec::new();
        let mut walked = 0usize;
        for (slot, (topic, partition, offset)) in self.assigned.iter().enumerate() {
            let built = {
                if !reuse_topic_cache(&mut cached_topic, &mut cached_name, topic) {
                    epochs = self.cluster.leader_epochs_of(topic.as_ref());
                    pending_parts = self.pending.partitions.topic_partitions(topic.as_ref());
                }
                let front = pending_parts
                    .and_then(|parts| parts.get(partition))
                    .and_then(|records| records.front());
                let delivered = front.map(|record| record.offset).unwrap_or(*offset);
                defined_position(delivered).map(|position| {
                    let epoch = crate::group::commit_position_epoch(
                        front.and_then(|record| record.leader_epoch),
                        self.fetched_epochs
                            .get(slot)
                            .copied()
                            .unwrap_or(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH),
                        cached_epoch(epochs, *partition),
                    );
                    (
                        TopicPartition::new(topic.as_ref(), *partition),
                        OffsetAndMetadata::from_wire(position, epoch, String::new()),
                    )
                })
            };
            if let Some(item) = built {
                out.push(item);
            }
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                epochs = &[];
                pending_parts = None;
                cached_topic = None;
                cached_name = None;
                tokio::task::yield_now().await;
            }
        }
        out
    }

    /// Assigned partitions with their next consumable offsets (delivered positions).
    ///
    /// When [`ConsumerConfig::max_poll_records`] leaves fetched records buffered,
    /// each partition reports its next undelivered record offset rather than the
    /// ahead-of-delivery broker fetch cursor, matching Java `position(TopicPartition)`.
    /// A partition waiting to be placed in the log is omitted.
    #[must_use]
    pub fn positions(&self) -> Vec<(TopicPartition, i64)> {
        self.assigned
            .iter()
            .filter_map(|(t, p, o)| {
                let pos = self.delivered_position(t, *p, *o);
                defined_position(pos).map(|pos| (TopicPartition::new(t.as_ref(), *p), pos))
            })
            .collect()
    }

    /// [`Self::positions`], pausing every 8,192 partitions.
    ///
    /// Reading 2,000,000 positions held the caller for 223 milliseconds. A
    /// negative position is still omitted. Order stays the same.
    #[must_use]
    pub async fn positions_async(&self) -> Vec<(TopicPartition, i64)> {
        self.positions_cooperative().await
    }

    #[cfg(test)]
    pub(crate) async fn collect_topic_partitions(parts: &[(Arc<str>, i32)]) -> Vec<TopicPartition> {
        let mut out = Vec::with_capacity(parts.len());
        let mut walked = 0usize;
        for (topic, partition) in parts {
            out.push(TopicPartition::new(topic.as_ref(), *partition));
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        out
    }

    pub(crate) async fn positions_cooperative(&self) -> Vec<(TopicPartition, i64)> {
        let mut out = Vec::new();
        let mut walked = 0usize;
        for (t, p, o) in &self.assigned {
            let pos = self.delivered_position(t, *p, *o);
            if let Some(pos) = defined_position(pos) {
                out.push((TopicPartition::new(t.as_ref(), *p), pos));
            }
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        out
    }

    /// Broker fetch cursor (next offset to request from the broker) for an assigned partition.
    ///
    /// This may be ahead of [`Self::position`] when records are buffered in the consumer
    /// under [`ConsumerConfig::max_poll_records`]. A cursor below zero is waiting to be
    /// placed in the log and is not returned.
    pub fn fetch_cursor(&self, topic: &str, partition: i32) -> Result<i64> {
        let offset = self
            .assigned_offset(topic, partition)
            .ok_or_else(reject_java_position_unassigned)?;
        defined_position(offset).ok_or_else(|| {
            Error::protocol(format!(
                "fetch cursor for {topic}-{partition} is not in the log"
            ))
        })
    }

    /// Assigned partitions with their current broker fetch cursors.
    ///
    /// A partition waiting to be placed in the log is omitted.
    #[must_use]
    pub fn fetch_cursors(&self) -> Vec<(TopicPartition, i64)> {
        self.assigned
            .iter()
            .filter_map(|(t, p, o)| {
                defined_position(*o).map(|offset| (TopicPartition::new(t.as_ref(), *p), offset))
            })
            .collect()
    }

    /// Record bytes (keys, values, and headers) currently buffered in
    /// the pending-record queue.
    ///
    /// Process RSS is not bounded by this value.
    #[must_use]
    pub fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }

    fn delivered_position(&self, topic: &str, partition: i32, fetch_cursor: i64) -> i64 {
        self.pending
            .partitions
            .get(topic, partition)
            .and_then(|records| records.front())
            .map_or(fetch_cursor, |record| record.offset)
    }

    pub(crate) fn is_assigned(&self, topic: &str, partition: i32) -> bool {
        self.fetched_epoch_slot(topic, partition).is_some()
    }

    pub(crate) fn assigned_offsets(&self) -> &[(Arc<str>, i32, i64)] {
        &self.assigned
    }

    pub(crate) fn cluster(&self) -> &crate::cluster::Cluster {
        &self.cluster
    }

    pub(crate) fn leader_epoch(&self, topic: &str, partition: i32) -> i32 {
        self.cluster.leader_epoch(topic, partition)
    }

    /// Leader epoch for the next undelivered record, else the fetch cursor's epoch.
    pub(crate) fn position_epoch(&self, topic: &str, partition: i32) -> i32 {
        let pending = self
            .pending
            .partitions
            .get(topic, partition)
            .and_then(|records| records.front())
            .and_then(|record| record.leader_epoch);
        crate::group::commit_position_epoch(
            pending,
            self.last_fetched_epoch(topic, partition),
            self.leader_epoch(topic, partition),
        )
    }

    pub(crate) fn last_fetched_epoch(&self, topic: &str, partition: i32) -> i32 {
        self.fetched_epoch_slot(topic, partition)
            .and_then(|slot| self.fetched_epochs.get(slot).copied())
            .unwrap_or(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH)
    }

    fn fetched_epoch_slot(&self, topic: &str, partition: i32) -> Option<usize> {
        let slot = if self
            .cursor_slots
            .as_ref()
            .is_some_and(|(name, _)| name.as_ref() == topic)
        {
            self.cursor_slots
                .as_ref()
                .and_then(|(_, parts)| parts.get(&partition).copied())
        } else if let Some(index) = &self.cursor_index {
            index
                .get(topic)
                .and_then(|parts| parts.get(&partition).copied())
        } else {
            self.assigned
                .iter()
                .position(|(name, part, _)| name.as_ref() == topic && *part == partition)
        }?;
        self.assigned.get(slot).and_then(|(name, part, _)| {
            (name.as_ref() == topic && *part == partition).then_some(slot)
        })
    }

    fn assigned_offset(&self, topic: &str, partition: i32) -> Option<i64> {
        let slot = self.fetched_epoch_slot(topic, partition)?;
        self.assigned.get(slot).map(|(_, _, offset)| *offset)
    }

    pub(crate) fn set_last_fetched_epoch(&mut self, topic: &str, partition: i32, epoch: i32) {
        let mut slot = if self.cursor_index.is_some() {
            self.cursor_slot(topic, partition)
        } else {
            None
        };
        if slot.is_none() {
            slot = self
                .assigned
                .iter()
                .position(|(name, part, _)| name.as_ref() == topic && *part == partition);
        }
        let Some(slot) = slot else {
            return;
        };
        if self
            .assigned
            .get(slot)
            .is_some_and(|(name, part, _)| name.as_ref() == topic && *part == partition)
        {
            if let Some(entry) = self.fetched_epochs.get_mut(slot) {
                *entry = if epoch >= 0 {
                    epoch
                } else {
                    crate::RecordBatch::NO_PARTITION_LEADER_EPOCH
                };
            }
        }
    }

    fn push_assigned(&mut self, topic: Arc<str>, partition: i32, offset: i64) {
        self.assigned.push((topic, partition, offset));
        self.fetched_epochs
            .push(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH);
    }

    fn remove_assigned_at(&mut self, pos: usize) {
        let _ = self.assigned.remove(pos);
        if pos < self.fetched_epochs.len() {
            let _ = self.fetched_epochs.remove(pos);
        }
    }

    fn retain_assigned_topics(&mut self, keep: impl Fn(&str) -> bool) {
        let assigned = std::mem::take(&mut self.assigned);
        let epochs = std::mem::take(&mut self.fetched_epochs);
        let mut epochs = epochs.into_iter();
        let mut kept_assigned = Vec::with_capacity(assigned.len());
        let mut kept_epochs = Vec::with_capacity(assigned.len());
        for entry in assigned {
            let epoch = epochs
                .next()
                .unwrap_or(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH);
            if keep(entry.0.as_ref()) {
                kept_assigned.push(entry);
                kept_epochs.push(epoch);
            }
        }
        self.assigned = kept_assigned;
        self.fetched_epochs = kept_epochs;
    }

    /// Next consumable offset (delivered position) for an assigned partition.
    ///
    /// If records have been fetched and buffered (for example under
    /// [`ConsumerConfig::max_poll_records`]), this returns the offset of the
    /// next undelivered record. If all fetched records have been delivered,
    /// this matches the broker fetch cursor.
    ///
    /// An unassigned partition is Java `IllegalStateException`
    /// (`You can only check the position for partitions assigned to this consumer.`).
    /// A position below zero is waiting to be placed in the log and is not returned.
    pub fn position(&self, topic: &str, partition: i32) -> Result<i64> {
        let fetch_offset = self
            .assigned_offset(topic, partition)
            .ok_or_else(reject_java_position_unassigned)?;
        let position = self.delivered_position(topic, partition, fetch_offset);
        defined_position(position).ok_or_else(|| {
            Error::protocol(format!(
                "position for {topic}-{partition} is not in the log"
            ))
        })
    }

    /// [`Self::position`] for a [`TopicPartition`].
    pub fn position_of(&self, partition: impl Into<TopicPartition>) -> Result<i64> {
        let tp = partition.into();
        self.position(&tp.topic, tp.partition)
    }

    /// Stop fetching these assigned partitions until [`resume`](Self::resume).
    ///
    /// Pause is stored on the consumer, so it survives group rebalance. Fetch
    /// skips a partition only while it is both assigned and paused. Records
    /// already buffered for a paused partition are held until resume.
    pub fn pause(&mut self, partitions: impl IntoIterator<Item = impl Into<TopicPartition>>) {
        for p in partitions {
            let tp = p.into();
            let _inserted = self.paused.insert(&tp.topic, tp.partition, ());
        }
    }

    /// [`Self::pause`], pausing every 8,192 partitions.
    ///
    /// Pausing 2,000,000 partitions held the caller for 1.258 seconds. A
    /// partition that was already paused stays paused. Order of later pauses
    /// stays the same.
    pub async fn pause_async(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) {
        let mut walked = 0usize;
        for partition in partitions {
            let partition = partition.into();
            let _inserted = self
                .paused
                .insert(&partition.topic, partition.partition, ());
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
    }

    /// Undo [`pause`](Self::pause) for these partitions.
    pub fn resume(&mut self, partitions: impl IntoIterator<Item = impl Into<TopicPartition>>) {
        for p in partitions {
            let tp = p.into();
            let _removed = self.paused.remove(&tp.topic, tp.partition);
        }
    }

    /// [`Self::resume`], pausing every 8,192 partitions.
    ///
    /// Resuming 2,000,000 partitions held the caller for 993 milliseconds. A
    /// partition that was not paused stays resumed. An empty topic bucket is
    /// still removed.
    pub async fn resume_async(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) {
        let mut walked = 0usize;
        for partition in partitions {
            let partition = partition.into();
            let _removed = self.paused.remove(&partition.topic, partition.partition);
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
    }

    /// Assigned partitions that [`fetch`](Self::fetch) currently skips.
    pub fn paused(&self) -> Vec<TopicPartition> {
        self.assigned
            .iter()
            .filter(|(t, p, _)| self.paused.contains(t.as_ref(), *p))
            .map(|(t, p, _)| TopicPartition::new(t.as_ref(), *p))
            .collect()
    }

    /// [`Self::paused`], pausing every 8,192 assigned partitions.
    ///
    /// Listing 2,000,000 paused partitions held the caller for 1.004 seconds.
    /// A partition that is not paused is still omitted. Order stays the assignment
    /// order.
    #[must_use]
    pub async fn paused_async(&self) -> Vec<TopicPartition> {
        let mut out = Vec::new();
        let mut walked = 0usize;
        for (topic, partition, _) in &self.assigned {
            if self.paused.contains(topic.as_ref(), *partition) {
                out.push(TopicPartition::new(topic.as_ref(), *partition));
            }
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        out
    }

    pub(crate) fn clear_assignment(&mut self) {
        self.abort_inflight_fetches();
        self.assigned.clear();
        self.cursor_index = None;
        self.cursor_slots = None;
        self.assigned_topic_ids.clear();
        self.pending.clear();
        self.retained.clear();
        self.retained_bytes = 0;
        self.buffered_bytes = 0;
        self.fetched_epochs.clear();
        self.aborted.clear();
    }

    pub(crate) async fn clear_assignment_cooperative(&mut self) {
        // Clear logical ownership and both budgets together. Detached storage
        // can then be released cooperatively even if the caller cancels.
        let mut pending = std::mem::replace(&mut self.pending, PendingRecords::new());
        let mut retained = std::mem::replace(&mut self.retained, PartitionMap::new());
        self.clear_assignment();
        pending.clear_records().await;
        drop_held_fetches(&mut retained).await;
        self.pending = pending;
        self.retained = retained;
    }

    /// Replace the assignment. One Metadata refresh for the topic set.
    ///
    /// A failed refresh leaves the previous assignment, fetch epochs, and
    /// aborted-transaction cursors in place. An empty list still clears them.
    pub(crate) async fn assign_all(&mut self, starts: &[(String, i32, i64)]) -> Result<()> {
        self.assign_all_opts(starts, false, false).await
    }

    pub(crate) async fn assign_all_opts(
        &mut self,
        starts: &[(String, i32, i64)],
        force_refresh: bool,
        preserve_retained_pending: bool,
    ) -> Result<()> {
        self.reject_pending_wakeup()?;
        self.finish_inflight_fetches(self.cfg.request_timeout).await;
        if starts.len() > crate::protocol::group::OffsetLimits::default().array_elements {
            return Err(Error::protocol("too many assigned partitions"));
        }
        let mut topics = Vec::new();
        {
            let mut named = HashSet::new();
            let mut seen: HashMap<&str, HashSet<i32>> = HashMap::new();
            for (topic, partition, offset) in starts {
                require_partition(*partition)?;
                require_fetch_offset(*offset)?;
                Topic::validate(topic)?;
                if named.insert(topic.as_str()) {
                    topics.push(topic.clone());
                }
                if !claim_topic_partition(&mut seen, topic, *partition) {
                    return Err(Error::protocol("duplicate assigned partition"));
                }
            }
        }
        if starts.is_empty() {
            self.clear_assignment_cooperative().await;
            return Ok(());
        }
        // Keep the current positions, topic IDs and epochs available throughout
        // the network request. Dropping the future cannot run an error handler.
        if force_refresh
            || !topics
                .iter()
                .all(|topic| self.cluster.topic_fresh(topic, self.cfg.metadata_max_age))
        {
            self.refresh_metadata(Some(&topics)).await?;
        }
        let mut old_assigned = PartitionMap::new();
        Self::extend_assigned_rows(&mut old_assigned, &self.assigned, |offset| offset).await;
        let mut names: HashMap<&str, Arc<str>> = HashMap::new();
        let mut next = Vec::with_capacity(starts.len());
        let mut next_ids: HashMap<Arc<str>, HashMap<i32, [u8; 16]>> = HashMap::new();
        let mut keep = PartitionMap::new();
        let mut drop_parts = Vec::new();
        let mut walked = 0usize;
        for (topic, part, offset) in starts {
            let name = names
                .entry(topic.as_str())
                .or_insert_with(|| assigned_topic_name(&self.name_to_id, topic));
            next.push((Arc::clone(name), *part, *offset));
            let _ = keep.insert_shared(name, *part, ());
            let metadata_id = self.name_to_id.get(topic.as_str()).copied();
            if let Some(id) = metadata_id.filter(|id| *id != [0; 16]) {
                let _ = next_ids
                    .entry(Arc::clone(name))
                    .or_default()
                    .insert(*part, id);
            }
            let effective_old = if preserve_retained_pending {
                old_assigned.get(topic, *part).copied()
            } else {
                self.pending
                    .partitions
                    .get(topic.as_str(), *part)
                    .and_then(|queue| queue.front().map(|rec| rec.offset))
                    .or_else(|| old_assigned.get(topic, *part).copied())
            };
            let drop_pending = if let Some(old_offset) = effective_old {
                old_offset != *offset
                    || self
                        .assigned_topic_ids
                        .get(topic.as_str())
                        .and_then(|parts| parts.get(part))
                        .copied()
                        != metadata_id
            } else {
                true
            };
            if drop_pending {
                drop_parts.push((topic.as_str(), *part));
            }
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        self.drop_pending_many(&drop_parts).await;
        self.pending
            .retain_assigned(&keep, &mut self.buffered_bytes)
            .await;
        retain_held_topics(&mut self.retained, &mut self.retained_bytes, &keep).await;
        // Install the complete assignment together after the last cancellation point.
        self.assigned = next;
        self.assigned_topic_ids = next_ids;
        self.cursor_index = None;
        self.cursor_slots = None;
        self.fetched_epochs.clear();
        self.fetched_epochs
            .resize(starts.len(), crate::RecordBatch::NO_PARTITION_LEADER_EPOCH);
        self.aborted.clear();
        Ok(())
    }

    async fn index_live_partitions(
        assigned: &[(Arc<str>, i32, i64)],
    ) -> HashMap<Arc<str>, HashSet<i32>> {
        let mut live: HashMap<Arc<str>, HashSet<i32>> = HashMap::new();
        let mut walked = 0usize;
        for (topic, partition, _) in assigned {
            if let Some(parts) = live.get_mut(topic.as_ref()) {
                let _ = parts.insert(*partition);
            } else {
                let mut parts = HashSet::new();
                let _ = parts.insert(*partition);
                let _ = live.insert(Arc::clone(topic), parts);
            }
            walked = walked.saturating_add(1);
            if walked == 2 * 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        live
    }

    async fn capture_assigned_topic_ids(&mut self) {
        let live = Self::index_live_partitions(&self.assigned).await;
        Self::retain_assigned_topic_ids(&mut self.assigned_topic_ids, &live).await;
        let mut captured = Vec::new();
        let mut walked = 0usize;
        for (topic, partition, _) in &self.assigned {
            if let Some(id) = self
                .name_to_id
                .get(topic.as_ref())
                .copied()
                .filter(|id| *id != [0; 16])
            {
                captured.push((Arc::clone(topic), *partition, id));
            }
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        walked = 0;
        for (topic, partition, id) in captured {
            let _previous = self
                .assigned_topic_ids
                .entry(topic)
                .or_default()
                .entry(partition)
                .or_insert(id);
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
    }

    /// Drop stored topic ids for partitions that are no longer assigned.
    ///
    /// Keeping 2,000,000 stored ids held the caller for 424 milliseconds. A
    /// partition that is still assigned keeps its id. An empty topic is dropped.
    async fn retain_assigned_topic_ids(
        stored: &mut HashMap<Arc<str>, HashMap<i32, [u8; 16]>>,
        live: &HashMap<Arc<str>, HashSet<i32>>,
    ) {
        let topics: Vec<Arc<str>> = stored.keys().cloned().collect();
        let mut walked = 0usize;
        for topic in topics {
            let Some(kept) = live.get(topic.as_ref()) else {
                let _removed = stored.remove(topic.as_ref());
                walked = walked.saturating_add(1);
                if walked == 1024 {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
                continue;
            };
            let empty = if let Some(parts) = stored.get_mut(topic.as_ref()) {
                let mut removed = Vec::new();
                for &partition in parts.keys() {
                    if !kept.contains(&partition) {
                        removed.push(partition);
                    }
                    walked += 1;
                    if walked == 1024 {
                        walked = 0;
                        tokio::task::yield_now().await;
                    }
                }
                for partition in removed {
                    let _ = parts.remove(&partition);
                    walked += 1;
                    if walked == 1024 {
                        walked = 0;
                        tokio::task::yield_now().await;
                    }
                }
                parts.is_empty()
            } else {
                false
            };
            if empty {
                let _removed = stored.remove(topic.as_ref());
            }
        }
    }

    pub(crate) fn assigned_topic_id(&self, topic: &str, partition: i32) -> Option<[u8; 16]> {
        self.assigned_topic_ids
            .get(topic)
            .and_then(|parts| parts.get(&partition))
            .copied()
    }

    /// Partition indexes from the metadata image already loaded for `names`.
    ///
    /// The caller refreshes that image. This does not send another Metadata
    /// request. Names are resolved together, in request order.
    pub(crate) async fn partition_ids_all<T: AsRef<str>>(
        &self,
        names: &[T],
    ) -> Result<Vec<Vec<i32>>> {
        if names.is_empty() {
            return Ok(Vec::new());
        }
        let Some(md) = self.metadata.as_ref() else {
            let name = names
                .first()
                .map(|topic| topic.as_ref().to_string())
                .unwrap_or_default();
            return Err(Error::UnknownTopic(name));
        };
        partition_indexes_for_names(&md.topics, names.iter().map(topic_name_ref)).await
    }

    /// Set the next fetch offset without a ListOffsets call.
    pub(crate) fn advance(&mut self, topic: &str, partition: i32, next_offset: i64) {
        if self.cursor_index.is_some() {
            self.advance_indexed(topic, partition, next_offset);
            return;
        }
        if let Some(slot) = self
            .assigned
            .iter_mut()
            .find(|(t, p, _)| t.as_ref() == topic && *p == partition)
        {
            slot.2 = next_offset;
        }
    }

    async fn ensure_cursor_index(&mut self) {
        if self.cursor_index.is_some() {
            return;
        }
        self.cursor_index = Some(build_cursor_index(&self.assigned).await);
        self.cursor_slots = None;
    }

    fn cursor_slot(&mut self, topic: &str, partition: i32) -> Option<usize> {
        let cached = self
            .cursor_slots
            .as_ref()
            .is_some_and(|(name, _)| name.as_ref() == topic);
        if !cached {
            let index = self.cursor_index.as_ref()?;
            let (name, parts) = index.get_key_value(topic)?;
            self.cursor_slots = Some((Arc::clone(name), Arc::clone(parts)));
        }
        self.cursor_slots
            .as_ref()
            .and_then(|(_, parts)| parts.get(&partition).copied())
    }

    fn cursor_at(&mut self, topic: &str, partition: i32) -> Option<i64> {
        let slot = self.cursor_slot(topic, partition)?;
        self.assigned.get(slot).and_then(|(name, part, offset)| {
            (name.as_ref() == topic && *part == partition).then_some(*offset)
        })
    }

    fn advance_indexed(&mut self, topic: &str, partition: i32, next_offset: i64) {
        let Some(slot) = self.cursor_slot(topic, partition) else {
            return;
        };
        if let Some(entry) = self.assigned.get_mut(slot) {
            if entry.0.as_ref() == topic && entry.1 == partition {
                entry.2 = next_offset;
            }
        }
    }

    fn apply_bootstrap_versions(&mut self, resp: ApiVersionsResponse) -> Result<()> {
        let metadata_version = resp
            .api_version(METADATA)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 13))
            .ok_or_else(|| Error::Unsupported("broker does not support Metadata".into()))?;
        let telemetry_version = resp
            .api_version(GET_TELEMETRY_SUBSCRIPTIONS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        self.metadata_version = metadata_version;
        self.telemetry_version = telemetry_version;
        self.versions = resp.api_keys.into_iter().map(|v| (v.api_key, v)).collect();
        Ok(())
    }

    async fn reconnect_bootstrap(&mut self, deadline: Instant) -> Result<()> {
        let nodes: Vec<i32> = self.conns.keys().copied().collect();
        for node in nodes {
            self.drop_node(node).await;
        }
        let addr = self.conn.addr().to_string();
        let (conn, resp) = self.open_leader_socket(&addr, deadline).await?;
        self.apply_bootstrap_versions(resp)?;
        Self::retire_consumer_socket(&mut self.conn).await;
        self.conn = conn;
        self.list_offsets_ranges.clear();
        self.leader_epoch_ranges.clear();
        // Dedicated sockets were dropped above, and this bootstrap socket is new.
        // An incremental fetch session belongs to the previous connection.
        for session in self.fetch_sessions.values_mut() {
            session.reset();
        }
        Ok(())
    }

    async fn refresh_topic_metadata(&mut self, topic: &String) -> Result<()> {
        if self.cached_partition_metadata(topic) {
            return Ok(());
        }
        self.refresh_metadata(Some(std::slice::from_ref(topic)))
            .await
    }

    async fn refresh_metadata(&mut self, topics: Option<&[String]>) -> Result<()> {
        self.refresh_metadata_timeout(topics, self.cfg.request_timeout)
            .await
    }

    /// Refresh metadata for `topics`, bounded by one `timeout`.
    pub(crate) fn refresh_metadata_timeout<'a>(
        &'a mut self,
        topics: Option<&'a [String]>,
        timeout: Duration,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        self.refresh_metadata_timeout_ref(topics, timeout)
    }

    /// [`Self::refresh_metadata_timeout`] for caller-owned topic names.
    pub(crate) async fn refresh_metadata_timeout_ref<T: AsRef<str> + Sync>(
        &mut self,
        topics: Option<&[T]>,
        timeout: Duration,
    ) -> Result<()> {
        let deadline = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        self.refresh_metadata_until(topics, deadline).await
    }

    async fn refresh_metadata_until<T: AsRef<str> + Sync>(
        &mut self,
        topics: Option<&[T]>,
        deadline: Instant,
    ) -> Result<()> {
        let full_listing = topics.is_none();
        self.full_metadata_at = None;
        if self.conn.idle_expired(self.cfg.connections_max_idle) {
            self.reconnect_bootstrap(deadline).await?;
        }
        if self.metadata_version == 0 {
            // A rejected body must fail here. Encode failure inside roundtrip
            // closes the bootstrap socket.
            let allow = self.cfg.allow_auto_topic_creation || topics.is_none();
            metadata_v0_names_ref(topics, allow)?;
        }
        let mut version = self.metadata_version;
        let allow = self.cfg.allow_auto_topic_creation || version < 4 && topics.is_none();
        let mut encoded = bytes::BytesMut::new();
        encode_metadata_request_ref_cooperative(&mut encoded, version, topics, allow).await?;
        let mut body = match self
            .conn
            .roundtrip(
                METADATA,
                version,
                |buf| {
                    buf.extend_from_slice(&encoded);
                    Ok(())
                },
                startup_remaining(deadline)?,
            )
            .await
        {
            Ok(b) => b,
            Err(e) if e.is_retriable() || matches!(e, Error::Closed) => {
                self.reconnect_bootstrap(deadline).await?;
                version = self.metadata_version;
                let allow = self.cfg.allow_auto_topic_creation || version < 4 && topics.is_none();
                encoded.clear();
                encode_metadata_request_ref_cooperative(&mut encoded, version, topics, allow)
                    .await?;
                self.conn
                    .roundtrip(
                        METADATA,
                        version,
                        |buf| {
                            buf.extend_from_slice(&encoded);
                            Ok(())
                        },
                        startup_remaining(deadline)?,
                    )
                    .await?
            }
            Err(e) => return Err(e),
        };
        if version >= 10
            && [
                crate::protocol::api_keys::OFFSET_COMMIT,
                crate::protocol::api_keys::OFFSET_FETCH,
            ]
            .iter()
            .any(|api| {
                self.versions
                    .get(api)
                    .is_some_and(|range| range.min_version <= 10 && range.max_version >= 10)
            })
        {
            crate::protocol::group::validate_offset_metadata_bounds(
                &body,
                version,
                crate::protocol::group::OffsetLimits::default(),
            )?;
        }
        let mut md = self.metadata.take().unwrap_or_else(MetadataResponse::blank);
        decode_metadata_response_into_cooperative(&mut body, version, &mut md).await?;
        md.check()?;
        if full_listing {
            self.full_metadata_at = Some(Instant::now());
        }
        if self.preferred.is_empty() {
            self.cluster.apply_image(&md, version).await;
        } else {
            let watched = snapshot_preferred_epochs(&self.preferred, &self.cluster).await;
            self.cluster.apply_image(&md, version).await;
            drop_stale_preferred(&mut self.preferred, &self.cluster, &watched).await;
        }
        self.metadata = Some(md);
        self.refresh_topic_identities().await;
        self.adopt_recreated_topics().await;
        Ok(())
    }

    /// A topic id change means the name was deleted and created again.
    ///
    /// The captured assignment id and delivered position stay in place so a
    /// commit still names the log the application read. Buffered records from
    /// the deleted topic are dropped. Fetch refuses the mismatched id, and the
    /// next group assignment resolves the new log. ListOffsets is not called
    /// here: that lookup refreshes metadata and would recurse.
    ///
    /// The search pauses every 8,192 partitions. Finished slices are kept, so
    /// a deadline can fire between them.
    async fn adopt_recreated_topics(&mut self) {
        let changed = recreated_topic_partitions(
            &self.assigned,
            &self.assigned_topic_ids,
            self.topic_name_ids(),
        )
        .await;
        if changed.is_empty() {
            return;
        }
        self.ensure_cursor_index().await;
        let mut index = 0usize;
        while index < changed.len() {
            let end = index.saturating_add(recreated_chunk()).min(changed.len());
            let Some(slice) = changed.get(index..end) else {
                break;
            };
            let drop_parts: Vec<(&str, i32)> = slice
                .iter()
                .map(|(topic, partition, _)| (topic.as_str(), *partition))
                .collect();
            self.drop_pending_many(&drop_parts).await;
            for (topic, partition, _) in slice {
                let _removed = self.preferred.remove(topic.as_str(), *partition);
                self.set_last_fetched_epoch(
                    topic,
                    *partition,
                    crate::RecordBatch::NO_PARTITION_LEADER_EPOCH,
                );
            }
            index = end;
            if index < changed.len() {
                tokio::task::yield_now().await;
            }
        }
    }

    pub(crate) fn topic_metadata_fresh(&self, topic: &str) -> bool {
        self.cluster.topic_fresh(topic, self.cfg.metadata_max_age)
    }

    pub(crate) fn topic_id_names(&self) -> &HashMap<[u8; 16], Arc<str>> {
        &self.id_to_name
    }

    pub(crate) fn topic_name_ids(&self) -> &HashMap<Arc<str>, [u8; 16]> {
        &self.name_to_id
    }

    async fn refresh_topic_identities(&mut self) {
        if let Some(md) = self.metadata.as_ref() {
            resolved_topic_identities(
                &md.topics,
                &self.cluster.topic_ids,
                &mut self.name_to_id,
                &mut self.id_to_name,
            )
            .await;
        } else {
            self.name_to_id.clear();
            self.id_to_name.clear();
        }
    }

    fn add_fetch_totals(&mut self, topic: &Arc<str>, records: u64, bytes: u64) {
        if records == 0 {
            return;
        }
        if let Some(totals) = self.fetch_return_totals.get_mut(topic.as_ref()) {
            totals.0 = totals.0.saturating_add(records);
            totals.1 = totals.1.saturating_add(bytes);
        } else {
            let _previous = self
                .fetch_return_totals
                .insert(Arc::clone(topic), (records, bytes));
        }
    }

    /// Assignment name for a fetch topic, sharing the stored allocation when the
    /// topic is already assigned.
    fn fetch_topic_arc(&self, response_name: &str, topic_id: [u8; 16]) -> Result<Option<Arc<str>>> {
        let Some(resolved) = resolved_fetch_topic(response_name, topic_id, &self.id_to_name)?
        else {
            return Ok(None);
        };
        // The cursor index is prepared before processing a response. A topic
        // absent from it cannot deliver records, so avoid allocating a name or
        // duplicate-tracking entries for broker-supplied unassigned topics.
        Ok(self
            .cursor_index
            .as_ref()
            .and_then(|index| index.get_key_value(resolved))
            .map(|(key, _)| Arc::clone(key)))
    }

    pub(crate) fn broker_known(&self, node: i32) -> bool {
        self.cluster.brokers.contains_key(&node)
    }

    pub(crate) fn leader_of(&self, topic: &str, partition: i32) -> Result<(i32, String)> {
        self.cluster.leader(topic, partition)
    }

    /// Store Produce/Fetch/Share NodeEndpoints before a CurrentLeader patch.
    pub(crate) async fn apply_node_endpoints(
        &mut self,
        endpoints: &[crate::protocol::api::NodeEndpoint],
    ) {
        self.cluster
            .apply_node_endpoints_cooperative(endpoints)
            .await;
    }

    /// Patch one partition leader from a share response. A negative id and an
    /// epoch older than the cached leader epoch leave the cache unchanged.
    pub(crate) fn apply_share_leader(
        &mut self,
        topic: &str,
        partition: i32,
        leader_id: i32,
        leader_epoch: i32,
    ) -> bool {
        leader_id >= 0
            && self
                .cluster
                .apply_current_leader(topic, partition, leader_id, leader_epoch)
    }

    pub(crate) fn invalidate_topic(&mut self, topic: &str) {
        self.cluster.invalidate_topic(topic);
    }

    pub(crate) async fn invalidate_topics_cooperative(&mut self, topics: &[String]) {
        self.cluster
            .invalidate_topics_cooperative(topics.iter().map(String::as_str))
            .await;
    }

    pub(crate) async fn drop_node(&mut self, node: i32) {
        if let Some(mut conn) = self.conns.remove(&node) {
            conn.close();
            conn.release_if_closed().await;
        }
    }

    /// Shut a consumer socket down before another connection replaces it.
    ///
    /// Assignment drops the previous connection. The idle watch is aborted with
    /// that drop, so the broker stays in its read until the watch is scheduled.
    async fn retire_consumer_socket(conn: &mut BrokerConn) {
        conn.close();
        conn.release_if_closed().await;
    }

    async fn connect_node(&mut self, node: i32, deadline: Instant) -> Result<()> {
        self.connect_node_inner(node, true, deadline).await
    }

    /// Connection that speaks to `node`: the dedicated socket, or the bootstrap
    /// socket when one-node fetch is already using it.
    fn broker_conn_mut(&mut self, node: i32) -> Result<&mut crate::net::BrokerConn> {
        if self.conns.contains_key(&node) {
            return self
                .conns
                .get_mut(&node)
                .ok_or_else(|| Error::protocol("missing broker conn"));
        }
        let same_broker = self
            .cluster
            .brokers
            .get(&node)
            .is_some_and(|addr| addr == self.conn.addr());
        if same_broker && !self.conn.is_closed() {
            return Ok(&mut self.conn);
        }
        Err(Error::protocol("missing broker conn"))
    }

    fn reset_fetch_sessions_using_bootstrap(&mut self) {
        let bootstrap = self.conn.addr().to_string();
        let nodes: Vec<i32> = self
            .cluster
            .brokers
            .iter()
            .filter(|(_, addr)| *addr == &bootstrap)
            .map(|(node, _)| *node)
            .collect();
        for node in nodes {
            if self.conns.contains_key(&node) {
                continue;
            }
            if let Some(session) = self.fetch_sessions.get_mut(&node) {
                session.reset();
            }
        }
    }

    async fn drop_broker_conn(&mut self, node: i32) {
        let used_bootstrap = !self.conns.contains_key(&node)
            && self
                .cluster
                .brokers
                .get(&node)
                .is_some_and(|addr| addr == self.conn.addr());
        if let Some(mut conn) = self.conns.remove(&node) {
            conn.close();
            conn.release_if_closed().await;
        }
        let _ = self.list_offsets_ranges.remove(&node);
        let _ = self.leader_epoch_ranges.remove(&node);
        if used_bootstrap {
            self.conn.close();
            self.conn.release_if_closed().await;
        }
    }

    async fn connect_node_inner(
        &mut self,
        node: i32,
        reuse_bootstrap: bool,
        deadline: Instant,
    ) -> Result<()> {
        let connected = async {
            if self
                .conns
                .get(&node)
                .is_some_and(|c| c.idle_expired(self.cfg.connections_max_idle))
            {
                self.drop_node(node).await;
                let _ = self.list_offsets_ranges.remove(&node);
                let _ = self.leader_epoch_ranges.remove(&node);
                if let Some(session) = self.fetch_sessions.get_mut(&node) {
                    session.reset();
                }
            }
            if self.conns.contains_key(&node) {
                return Ok(());
            }
            // The one-node leader is the bootstrap socket, which is not stored in
            // `conns`. Match that address without copying it. A dial still copies
            // the address it has to keep across the handshake.
            enum CachedBroker {
                Missing,
                Bootstrap,
                Other,
            }
            let known = match self.cluster.brokers.get(&node) {
                None => CachedBroker::Missing,
                Some(addr)
                    if reuse_bootstrap
                        && self.conn.fetch_version() >= 0
                        && addr == self.conn.addr() =>
                {
                    CachedBroker::Bootstrap
                }
                Some(_) => CachedBroker::Other,
            };
            if matches!(known, CachedBroker::Missing) {
                return Err(Error::protocol(format!("unknown broker {node}")));
            }
            if matches!(known, CachedBroker::Bootstrap) {
                if self.conn.idle_expired(self.cfg.connections_max_idle) {
                    if let Some(session) = self.fetch_sessions.get_mut(&node) {
                        session.reset();
                    }
                    let addr = self
                        .cluster
                        .brokers
                        .get(&node)
                        .cloned()
                        .ok_or_else(|| Error::protocol(format!("unknown broker {node}")))?;
                    let (conn, versions) = if self.versions.is_empty() {
                        self.open_node_conn_until(&addr, deadline).await?
                    } else {
                        self.open_leader_socket(&addr, deadline).await?
                    };
                    self.apply_bootstrap_versions(versions)?;
                    Self::retire_consumer_socket(&mut self.conn).await;
                    self.conn = conn;
                }
                return Ok(());
            }
            let addr = self
                .cluster
                .brokers
                .get(&node)
                .cloned()
                .ok_or_else(|| Error::protocol(format!("unknown broker {node}")))?;
            if let Some(session) = self.fetch_sessions.get_mut(&node) {
                session.reset();
            }
            loop {
                if self.woken() {
                    return Err(Error::Wakeup);
                }
                let fails = self.reconnect_fails.get(&node).copied().unwrap_or(0);
                self.sleep_reconnect_backoff(fails, deadline).await?;
                if Instant::now() >= deadline {
                    return Err(Error::Timeout);
                }
                let opened = self.open_node_or_remembered(node, &addr, deadline).await;
                match opened {
                    Ok((conn, versions)) => {
                        let _ = self.reconnect_fails.remove(&node);
                        self.remember_opened_conn(node, conn, &versions);
                        return Ok(());
                    }
                    Err(e) if e.is_retriable() => {
                        self.note_reconnect_failure(node);
                        if Instant::now() >= deadline {
                            return Err(Error::Timeout);
                        }
                    }
                    Err(e) => {
                        self.note_reconnect_failure(node);
                        return Err(e);
                    }
                }
            }
        }
        .await;
        if connected.is_err() {
            crate::net::settle_closed_socket().await;
        } else {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
        }
        connected
    }

    /// Dial, negotiate, and authenticate inside `deadline`.
    async fn open_node_conn_until(
        &self,
        addr: &str,
        deadline: Instant,
    ) -> Result<(BrokerConn, ApiVersionsResponse)> {
        Self::open_fetch_conn(
            addr,
            &self.cfg.client_id,
            self.cfg.connect_timeout,
            self.cfg.tls.as_ref(),
            self.cfg.sasl_plain.as_ref(),
            self.cfg.sasl_scram.as_ref(),
            self.cfg.sasl_scram_sha512.as_ref(),
            self.cfg.sasl_oauthbearer.as_deref(),
            self.cfg.sasl_oauthbearer_oidc.as_ref(),
            deadline,
        )
        .await
    }

    /// How many leader handshakes a multi-broker fetch may open at once.
    const FETCH_DIAL_PARALLELISM: usize = 8;

    #[expect(
        clippy::too_many_arguments,
        reason = "a leader dial carries the shared SASL and TLS settings"
    )]
    pub(crate) async fn open_fetch_conn(
        addr: &str,
        client_id: &str,
        connect_timeout: Duration,
        tls: Option<&crate::net::TlsConfig>,
        sasl_plain: Option<&(String, String)>,
        sasl_scram: Option<&(String, String)>,
        sasl_scram_sha512: Option<&(String, String)>,
        sasl_oauthbearer: Option<&str>,
        sasl_oauthbearer_oidc: Option<&crate::OidcConfig>,
        deadline: Instant,
    ) -> Result<(BrokerConn, ApiVersionsResponse)> {
        let opened = async {
            let remaining = startup_remaining(deadline)?;
            let mut conn = tokio::time::timeout(
                remaining,
                BrokerConn::connect_tls(addr, client_id, connect_timeout.min(remaining), tls),
            )
            .await
            .map_err(|_| Error::Timeout)??;
            let handshake = PendingConsumerHandshake::new(&mut conn);
            let remaining = startup_remaining(deadline)?;
            let versions_resp = tokio::time::timeout(
                remaining,
                crate::protocol::api::negotiate_api_versions(handshake.conn, remaining),
            )
            .await
            .map_err(|_| Error::Timeout)??;
            configure_fetch_conn(handshake.conn, &versions_resp);
            let remaining = startup_remaining(deadline)?;
            tokio::time::timeout(
                remaining,
                sasl::authenticate(
                    handshake.conn,
                    sasl_plain,
                    sasl_scram,
                    sasl_scram_sha512,
                    sasl_oauthbearer,
                    sasl_oauthbearer_oidc,
                    remaining,
                ),
            )
            .await
            .map_err(|_| Error::Timeout)??;
            handshake.complete();
            Ok((conn, versions_resp))
        }
        .await;
        // A failed handshake drops its socket in this call. Yield so the broker
        // observes that close before the error returns. A successful dial keeps
        // the socket and does not wait.
        if opened.is_err() {
            crate::net::settle_closed_socket().await;
        }
        opened
    }

    /// Open a leader socket and negotiate the versions it supports.
    pub(crate) async fn open_leader_socket(
        &self,
        addr: &str,
        deadline: Instant,
    ) -> Result<(BrokerConn, ApiVersionsResponse)> {
        if let Some(keys) = self.learned_keys_for(addr) {
            return Self::open_fetch_conn_known(
                addr,
                &self.cfg.client_id,
                self.cfg.connect_timeout,
                self.cfg.tls.as_ref(),
                self.cfg.sasl_plain.as_ref(),
                self.cfg.sasl_scram.as_ref(),
                self.cfg.sasl_scram_sha512.as_ref(),
                self.cfg.sasl_oauthbearer.as_deref(),
                self.cfg.sasl_oauthbearer_oidc.as_ref(),
                &keys,
                deadline,
            )
            .await;
        }
        if addr == self.conn.addr() && !self.versions.is_empty() {
            let keys: Vec<ApiVersion> = self.versions.values().cloned().collect();
            return Self::open_fetch_conn_known(
                addr,
                &self.cfg.client_id,
                self.cfg.connect_timeout,
                self.cfg.tls.as_ref(),
                self.cfg.sasl_plain.as_ref(),
                self.cfg.sasl_scram.as_ref(),
                self.cfg.sasl_scram_sha512.as_ref(),
                self.cfg.sasl_oauthbearer.as_deref(),
                self.cfg.sasl_oauthbearer_oidc.as_ref(),
                &keys,
                deadline,
            )
            .await;
        }
        Self::open_fetch_conn(
            addr,
            &self.cfg.client_id,
            self.cfg.connect_timeout,
            self.cfg.tls.as_ref(),
            self.cfg.sasl_plain.as_ref(),
            self.cfg.sasl_scram.as_ref(),
            self.cfg.sasl_scram_sha512.as_ref(),
            self.cfg.sasl_oauthbearer.as_deref(),
            self.cfg.sasl_oauthbearer_oidc.as_ref(),
            deadline,
        )
        .await
    }

    /// Negotiate versions for the newly opened socket, even for a known address.
    #[expect(
        clippy::too_many_arguments,
        reason = "a leader dial carries the shared SASL and TLS settings"
    )]
    pub(crate) async fn open_fetch_conn_known(
        addr: &str,
        client_id: &str,
        connect_timeout: Duration,
        tls: Option<&crate::net::TlsConfig>,
        sasl_plain: Option<&(String, String)>,
        sasl_scram: Option<&(String, String)>,
        sasl_scram_sha512: Option<&(String, String)>,
        sasl_oauthbearer: Option<&str>,
        sasl_oauthbearer_oidc: Option<&crate::OidcConfig>,
        _keys: &[ApiVersion],
        deadline: Instant,
    ) -> Result<(BrokerConn, ApiVersionsResponse)> {
        Self::open_fetch_conn(
            addr,
            client_id,
            connect_timeout,
            tls,
            sasl_plain,
            sasl_scram,
            sasl_scram_sha512,
            sasl_oauthbearer,
            sasl_oauthbearer_oidc,
            deadline,
        )
        .await
    }

    async fn connect_parallel_fetch_nodes(
        &mut self,
        mut queue: Vec<i32>,
        connected: &mut Vec<i32>,
        by_leader: &mut HashMap<i32, HashMap<Arc<str>, Vec<FetchPartition>>>,
        deadline: Instant,
    ) -> Result<()> {
        let mut dials = Vec::new();
        let mut dial_ids = HashSet::new();
        let mut connected_seen: HashSet<i32> = connected.iter().copied().collect();
        let mut preferred_dials = HashSet::new();
        while let Some(node) = queue.pop() {
            if parallel_fetch_target_seen(&connected_seen, &dial_ids, node) {
                continue;
            }
            if Instant::now() >= deadline {
                break;
            }
            // A rack replica dials with the other leaders. One slow handshake
            // must not hold the rest of the fetch.
            let preferred_only =
                is_preferred_only_target(&self.preferred, &self.cluster, node, by_leader);
            if self
                .conns
                .get(&node)
                .is_some_and(|conn| conn.idle_expired(self.cfg.connections_max_idle))
            {
                self.drop_node(node).await;
                let _ = self.list_offsets_ranges.remove(&node);
                let _ = self.leader_epoch_ranges.remove(&node);
                if let Some(session) = self.fetch_sessions.get_mut(&node) {
                    session.reset();
                }
            }
            if self.conns.contains_key(&node) {
                connected.push(node);
                let _ = connected_seen.insert(node);
                continue;
            }
            let Some(addr) = self.cluster.brokers.get(&node).cloned() else {
                self.park_leaders(queue);
                return Err(Error::protocol(format!("unknown broker {node}")));
            };
            if let Some(session) = self.fetch_sessions.get_mut(&node) {
                session.reset();
            }
            if preferred_only {
                let _ = preferred_dials.insert(node);
            }
            let _ = dial_ids.insert(node);
            dials.push((node, addr));
        }
        self.park_leaders(queue);
        if dials.is_empty() {
            if connected.is_empty() {
                return Err(Error::Timeout);
            }
            return Ok(());
        }
        let client_id = self.cfg.client_id.clone();
        let connect_timeout = self.cfg.connect_timeout;
        let tls = self.cfg.tls.clone();
        let sasl_plain = self.cfg.sasl_plain.clone();
        let sasl_scram = self.cfg.sasl_scram.clone();
        let sasl_scram_sha512 = self.cfg.sasl_scram_sha512.clone();
        let sasl_oauthbearer = self.cfg.sasl_oauthbearer.clone();
        let sasl_oauthbearer_oidc = self.cfg.sasl_oauthbearer_oidc.clone();
        let bootstrap_addr = self.conn.addr().to_string();
        let known_keys = if self.versions.is_empty() {
            Vec::new()
        } else {
            self.copy_api_keys()
        };
        let node_api_keys = self.node_api_keys.clone();
        let learned_broker_keys = self.learned_broker_keys.clone();
        let mut waiting: VecDeque<(i32, String)> = dials.into();
        let mut waiting_ids: HashSet<i32> = waiting.iter().map(|(id, _)| *id).collect();
        let mut inflight = tokio::task::JoinSet::new();
        let mut inflight_ids = HashSet::new();
        let mut stop_scheduling = false;
        let spawn = |inflight: &mut tokio::task::JoinSet<(
            i32,
            Result<(BrokerConn, ApiVersionsResponse)>,
        )>,
                     node: i32,
                     addr: String| {
            let client_id = client_id.clone();
            let tls = tls.clone();
            let sasl_plain = sasl_plain.clone();
            let sasl_scram = sasl_scram.clone();
            let sasl_scram_sha512 = sasl_scram_sha512.clone();
            let sasl_oauthbearer = sasl_oauthbearer.clone();
            let sasl_oauthbearer_oidc = sasl_oauthbearer_oidc.clone();
            let known_keys = known_keys.clone();
            let bootstrap_addr = bootstrap_addr.clone();
            let node_keys = node_api_keys
                .get(&node)
                .cloned()
                .or_else(|| learned_broker_keys.get(&addr).cloned());
            let _ = inflight.spawn(async move {
                let result = if addr == bootstrap_addr && !known_keys.is_empty() {
                    Consumer::open_fetch_conn_known(
                        &addr,
                        &client_id,
                        connect_timeout,
                        tls.as_ref(),
                        sasl_plain.as_ref(),
                        sasl_scram.as_ref(),
                        sasl_scram_sha512.as_ref(),
                        sasl_oauthbearer.as_deref(),
                        sasl_oauthbearer_oidc.as_ref(),
                        &known_keys,
                        deadline,
                    )
                    .await
                } else if let Some(keys) = node_keys {
                    Consumer::open_fetch_conn_known(
                        &addr,
                        &client_id,
                        connect_timeout,
                        tls.as_ref(),
                        sasl_plain.as_ref(),
                        sasl_scram.as_ref(),
                        sasl_scram_sha512.as_ref(),
                        sasl_oauthbearer.as_deref(),
                        sasl_oauthbearer_oidc.as_ref(),
                        &keys,
                        deadline,
                    )
                    .await
                } else {
                    Consumer::open_fetch_conn(
                        &addr,
                        &client_id,
                        connect_timeout,
                        tls.as_ref(),
                        sasl_plain.as_ref(),
                        sasl_scram.as_ref(),
                        sasl_scram_sha512.as_ref(),
                        sasl_oauthbearer.as_deref(),
                        sasl_oauthbearer_oidc.as_ref(),
                        deadline,
                    )
                    .await
                };
                (node, result)
            });
        };
        while inflight.len() < Self::FETCH_DIAL_PARALLELISM {
            let Some((node, addr)) = waiting.pop_front() else {
                break;
            };
            let _ = waiting_ids.remove(&node);
            let _ = inflight_ids.insert(node);
            spawn(&mut inflight, node, addr);
        }
        let mut retry = Vec::new();
        let mut wake = self.wakeup_tx.subscribe();
        while !inflight.is_empty() {
            if self.woken() {
                self.cancel_fetch_dials(&mut inflight, &mut inflight_ids, connected)
                    .await;
                return Err(Error::Wakeup);
            }
            if Instant::now() >= deadline {
                self.cancel_fetch_dials(&mut inflight, &mut inflight_ids, connected)
                    .await;
                break;
            }
            let rest = deadline.saturating_duration_since(Instant::now());
            let joined = tokio::select! {
                biased;
                joined = inflight.join_next() => Some(joined),
                result = wake.wait_for(|on| *on) => {
                    drop(result);
                    None
                }
                _ = tokio::time::sleep(rest) => None,
            };
            let Some(joined) = joined else {
                let woken = self.woken();
                self.cancel_fetch_dials(&mut inflight, &mut inflight_ids, connected)
                    .await;
                if woken {
                    return Err(Error::Wakeup);
                }
                break;
            };
            let Some(joined) = joined else {
                break;
            };
            let (node, result) =
                joined.map_err(|error| Error::protocol(format!("fetch dial task: {error}")))?;
            let _ = inflight_ids.remove(&node);
            match result {
                Ok((conn, versions)) => {
                    let _ = self.reconnect_fails.remove(&node);
                    self.remember_opened_conn(node, conn, &versions);
                    connected.push(node);
                    let _ = connected_seen.insert(node);
                }
                Err(error) if preferred_dials.contains(&node) => {
                    self.note_reconnect_failure(node);
                    if reroute_unreachable_preferred(
                        &mut self.preferred,
                        &self.cluster,
                        node,
                        by_leader,
                    ) {
                        let leaders: Vec<i32> = by_leader.keys().copied().collect();
                        for leader in leaders {
                            if parallel_fetch_target_seen(&connected_seen, &inflight_ids, leader)
                                || waiting_ids.contains(&leader)
                            {
                                continue;
                            }
                            if self.conns.contains_key(&leader) {
                                connected.push(leader);
                                let _ = connected_seen.insert(leader);
                                continue;
                            }
                            let Some(addr) = self.cluster.brokers.get(&leader).cloned() else {
                                self.cancel_fetch_dials(
                                    &mut inflight,
                                    &mut inflight_ids,
                                    connected,
                                )
                                .await;
                                return Err(Error::protocol(format!("unknown broker {leader}")));
                            };
                            if let Some(session) = self.fetch_sessions.get_mut(&leader) {
                                session.reset();
                            }
                            waiting.push_back((leader, addr));
                            let _ = waiting_ids.insert(leader);
                        }
                    } else if matches!(error, Error::Timeout) {
                        stop_scheduling = true;
                    } else {
                        self.cancel_fetch_dials(&mut inflight, &mut inflight_ids, connected)
                            .await;
                        return Err(Error::Timeout);
                    }
                }
                Err(error) if error.is_retriable() || matches!(error, Error::Timeout) => {
                    self.note_reconnect_failure(node);
                    retry.push(node);
                }
                Err(error) => {
                    self.cancel_fetch_dials(&mut inflight, &mut inflight_ids, connected)
                        .await;
                    return Err(error);
                }
            }
            if stop_scheduling {
                continue;
            }
            while inflight.len() < Self::FETCH_DIAL_PARALLELISM {
                let Some((node, addr)) = waiting.pop_front() else {
                    break;
                };
                let _ = waiting_ids.remove(&node);
                let _ = inflight_ids.insert(node);
                spawn(&mut inflight, node, addr);
            }
        }
        for node in retry {
            if Instant::now() >= deadline {
                break;
            }
            match self.connect_node_inner(node, false, deadline).await {
                Ok(()) => {
                    connected.push(node);
                    let _ = connected_seen.insert(node);
                }
                Err(Error::Timeout) => break,
                Err(error) if error.is_retriable() => {}
                Err(error) => return Err(error),
            }
        }
        if connected.is_empty() {
            return Err(Error::Timeout);
        }
        Ok(())
    }

    /// One dial for a rack replica. A refusal must leave time to fetch from the leader.
    async fn connect_preferred_once(&mut self, node: i32, deadline: Instant) -> Result<()> {
        if self
            .conns
            .get(&node)
            .is_some_and(|conn| conn.idle_expired(self.cfg.connections_max_idle))
        {
            self.drop_node(node).await;
            let _ = self.list_offsets_ranges.remove(&node);
            let _ = self.leader_epoch_ranges.remove(&node);
            if let Some(session) = self.fetch_sessions.get_mut(&node) {
                session.reset();
            }
        }
        if self.conns.contains_key(&node) {
            return Ok(());
        }
        let addr = self
            .cluster
            .brokers
            .get(&node)
            .cloned()
            .ok_or_else(|| Error::protocol(format!("unknown broker {node}")))?;
        if self.conn.fetch_version() >= 0 && addr == self.conn.addr() {
            return self.connect_node(node, deadline).await;
        }
        if let Some(session) = self.fetch_sessions.get_mut(&node) {
            session.reset();
        }
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        match self.open_node_or_remembered(node, &addr, deadline).await {
            Ok((conn, versions)) => {
                let _ = self.reconnect_fails.remove(&node);
                self.remember_opened_conn(node, conn, &versions);
                Ok(())
            }
            Err(error) => {
                self.note_reconnect_failure(node);
                Err(error)
            }
        }
    }

    fn remember_opened_conn(
        &mut self,
        node: i32,
        conn: BrokerConn,
        versions: &ApiVersionsResponse,
    ) {
        Self::store_api_range(
            &mut self.list_offsets_ranges,
            node,
            versions.api_version(LIST_OFFSETS),
        );
        Self::store_api_range(
            &mut self.leader_epoch_ranges,
            node,
            versions.api_version(OFFSET_FOR_LEADER_EPOCH),
        );
        let _previous = self.conns.insert(node, conn);
        let _previous_keys = self.node_api_keys.insert(node, versions.api_keys.clone());
    }

    /// Keep leader sockets that already finished before the rest of the wave is aborted.
    ///
    /// `abort_all` drops a `JoinHandle` output that was never joined. A dial that
    /// has already returned stays usable for the next fetch.
    fn keep_completed_fetch_dials(
        &mut self,
        inflight: &mut tokio::task::JoinSet<(i32, Result<(BrokerConn, ApiVersionsResponse)>)>,
        inflight_ids: &mut HashSet<i32>,
        connected: &mut Vec<i32>,
    ) {
        while let Some(joined) = inflight.try_join_next() {
            let Ok((node, result)) = joined else {
                continue;
            };
            let _ = inflight_ids.remove(&node);
            match result {
                Ok((conn, versions)) => {
                    let _ = self.reconnect_fails.remove(&node);
                    self.remember_opened_conn(node, conn, &versions);
                    connected.push(node);
                }
                Err(error) if error.is_retriable() => {
                    self.note_reconnect_failure(node);
                }
                Err(_) => {}
            }
        }
    }

    /// Keep finished fetch dials, then wait until the rest leave the runtime.
    async fn cancel_fetch_dials(
        &mut self,
        inflight: &mut tokio::task::JoinSet<(i32, Result<(BrokerConn, ApiVersionsResponse)>)>,
        inflight_ids: &mut HashSet<i32>,
        connected: &mut Vec<i32>,
    ) {
        self.keep_completed_fetch_dials(inflight, inflight_ids, connected);
        for _ in 0..2 {
            if inflight.is_empty() {
                break;
            }
            tokio::task::yield_now().await;
            self.keep_completed_fetch_dials(inflight, inflight_ids, connected);
        }
        Self::finish_aborted_dial_set(inflight).await;
    }

    /// Open a leader socket and negotiate its current versions.
    async fn open_node_or_remembered(
        &self,
        node: i32,
        addr: &str,
        deadline: Instant,
    ) -> Result<(BrokerConn, ApiVersionsResponse)> {
        if addr == self.conn.addr() && !self.versions.is_empty() {
            return self.open_leader_socket(addr, deadline).await;
        }
        if let Some(keys) = self.learned_keys_for(addr) {
            return Self::open_fetch_conn_known(
                addr,
                &self.cfg.client_id,
                self.cfg.connect_timeout,
                self.cfg.tls.as_ref(),
                self.cfg.sasl_plain.as_ref(),
                self.cfg.sasl_scram.as_ref(),
                self.cfg.sasl_scram_sha512.as_ref(),
                self.cfg.sasl_oauthbearer.as_deref(),
                self.cfg.sasl_oauthbearer_oidc.as_ref(),
                &keys,
                deadline,
            )
            .await;
        }
        if let Some(keys) = self.node_api_keys.get(&node) {
            return Self::open_fetch_conn_known(
                addr,
                &self.cfg.client_id,
                self.cfg.connect_timeout,
                self.cfg.tls.as_ref(),
                self.cfg.sasl_plain.as_ref(),
                self.cfg.sasl_scram.as_ref(),
                self.cfg.sasl_scram_sha512.as_ref(),
                self.cfg.sasl_oauthbearer.as_deref(),
                self.cfg.sasl_oauthbearer_oidc.as_ref(),
                keys,
                deadline,
            )
            .await;
        }
        self.open_node_conn_until(addr, deadline).await
    }

    fn store_api_range(
        ranges: &mut HashMap<i32, (i16, i16)>,
        node: i32,
        version: Option<&ApiVersion>,
    ) {
        match version {
            Some(range) => {
                let _previous = ranges.insert(node, (range.min_version, range.max_version));
            }
            None => {
                let _previous = ranges.remove(&node);
            }
        }
    }

    fn note_reconnect_failure(&mut self, node: i32) {
        let _fails = crate::config::bump_reconnect_fails(&mut self.reconnect_fails, node);
        let _ = self.m_reconnects.fetch_add(1, Ordering::Relaxed);
    }

    /// Wait [`ConsumerConfig::reconnect_backoff`] unless a wakeup arrives.
    async fn sleep_reconnect_backoff(&self, fails: u32, deadline: Instant) -> Result<()> {
        if self.woken() {
            return Err(Error::Wakeup);
        }
        let delay = crate::config::reconnect_backoff_delay(
            self.cfg.reconnect_backoff,
            self.cfg.reconnect_backoff_max,
            fails,
        );
        if delay.is_zero() {
            return Ok(());
        }
        let now = Instant::now();
        if now >= deadline {
            return Ok(());
        }
        let rest = delay.min(deadline.saturating_duration_since(now));
        let mut rx = self.wakeup_tx.subscribe();
        tokio::select! {
            biased;
            result = rx.wait_for(|on| *on) => {
                drop(result);
                Err(Error::Wakeup)
            }
            _ = tokio::time::sleep(rest) => Ok(())
        }
    }

    async fn recover_leader_epoch(
        &mut self,
        topic: &str,
        partition: i32,
        deadline: Instant,
    ) -> Result<()> {
        let topic: Arc<str> = Arc::from(topic);
        self.recover_leader_epochs(&[(topic, partition)], deadline)
            .await
    }

    fn offset_for_leader_epoch_version(&self, node: i32) -> Result<i16> {
        let uses_bootstrap = !self.conns.contains_key(&node)
            && self
                .cluster
                .brokers
                .get(&node)
                .is_some_and(|addr| addr == self.conn.addr());
        let version = if uses_bootstrap {
            self.versions
                .get(&OFFSET_FOR_LEADER_EPOCH)
                .and_then(|v| pick_version(v.min_version, v.max_version, 0, 4))
        } else {
            self.leader_epoch_ranges
                .get(&node)
                .copied()
                .and_then(|(min_version, max_version)| pick_version(min_version, max_version, 0, 4))
        };
        version.ok_or_else(|| {
            Error::Unsupported("broker does not support OffsetForLeaderEpoch v0-4".into())
        })
    }

    async fn recover_leader_epochs(
        &mut self,
        coords: &[(Arc<str>, i32)],
        deadline: Instant,
    ) -> Result<()> {
        let mut names = std::mem::take(&mut self.epoch_topics);
        let mut fetched = std::mem::take(&mut self.epoch_fetched);
        let result = self
            .recover_leader_epochs_with(&mut names, &mut fetched, coords, deadline)
            .await;
        self.restore_epoch_topics(names);
        keep_buf(&mut self.epoch_fetched, fetched);
        result
    }

    async fn recover_leader_epochs_with(
        &mut self,
        names: &mut Vec<String>,
        fetched: &mut Vec<i32>,
        coords: &[(Arc<str>, i32)],
        deadline: Instant,
    ) -> Result<()> {
        if coords.is_empty() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        // Preferred replica may have returned the fence; OffsetForLeaderEpoch is leader-only.
        // Refresh Metadata first so `current_leader_epoch` is not the value that just fenced us.
        for (topic, partition) in coords {
            let _ = self.preferred.remove(topic, *partition);
        }
        fill_reused_topics_cooperative(names, coords.iter().map(|(topic, _)| topic.as_ref())).await;
        names.sort();
        self.refresh_metadata_timeout(
            Some(names),
            remaining_offset_timeout(deadline, Instant::now()),
        )
        .await?;
        let mut remaining: Vec<(&str, i32)> = coords
            .iter()
            .map(|(topic, partition)| (topic.as_ref(), *partition))
            .collect();
        remaining.sort();
        remaining.dedup();
        loop {
            if remaining.is_empty() {
                return Ok(());
            }
            let mut leaders = crate::cluster::LeaderList::new();
            let mut missing_leader = false;
            for (topic, partition) in &remaining {
                if leaders.node(&self.cluster, topic, *partition).is_err() {
                    missing_leader = true;
                    break;
                }
            }
            if missing_leader {
                if Instant::now() >= deadline {
                    return Err(Error::Timeout);
                }
                self.refresh_metadata_timeout(
                    Some(names),
                    remaining_offset_timeout(deadline, Instant::now()),
                )
                .await?;
                leaders = crate::cluster::LeaderList::new();
            }
            let mut by_leader: HashMap<i32, Vec<(&str, i32)>> = HashMap::new();
            let mut retry = Vec::new();
            for (topic, partition) in remaining {
                match leaders.node(&self.cluster, topic, partition) {
                    Ok(node) => by_leader.entry(node).or_default().push((topic, partition)),
                    Err(_) => retry.push((topic, partition)),
                }
            }
            let mut nodes: Vec<i32> = by_leader.keys().copied().collect();
            nodes.sort_unstable();
            if nodes.len() > 1 {
                self.recover_epochs_parallel(&mut by_leader, &nodes, deadline, &mut retry)
                    .await?;
                remaining = retry;
                remaining.sort();
                remaining.dedup();
                if remaining.is_empty() {
                    return Ok(());
                }
                if Instant::now() >= deadline {
                    return Err(Error::Timeout);
                }
                fill_reused_topics_cooperative(
                    names,
                    remaining.iter().map(|(topic, _): &(&str, i32)| *topic),
                )
                .await;
                names.sort();
                self.refresh_metadata_timeout(
                    Some(names),
                    remaining_offset_timeout(deadline, Instant::now()),
                )
                .await?;
                continue;
            }
            for node in nodes {
                let Some(parts) = by_leader.remove(&node) else {
                    continue;
                };
                if Instant::now() >= deadline {
                    return Err(Error::Timeout);
                }
                self.connect_node(node, deadline).await?;
                let version = self.offset_for_leader_epoch_version(node)?;
                self.ensure_cursor_index().await;
                push_fetched_epochs(&mut *fetched, &parts, |topic, partition| {
                    self.last_fetched_epoch(topic, partition)
                })
                .await;
                let topics = offset_for_leader_epoch_topics(&self.cluster, fetched, &parts).await;
                let mut encoded = bytes::BytesMut::new();
                encode_borrowed_offset_for_leader_epoch_topics_cooperative(
                    &mut encoded,
                    version,
                    &topics,
                )
                .await?;
                let body = {
                    let request_deadline = crate::net::Deadline::from_std(deadline);
                    request_deadline.check_expired()?;
                    let conn = self.broker_conn_mut(node)?;
                    conn.roundtrip_deadline(
                        OFFSET_FOR_LEADER_EPOCH,
                        version,
                        |buf| {
                            buf.extend_from_slice(&encoded);
                            Ok(())
                        },
                        request_deadline,
                    )
                    .await
                };
                let body = match body {
                    Ok(b) => b,
                    Err(e) if e.is_retriable() => {
                        self.drop_broker_conn(node).await;
                        retry.extend(parts);
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                match decode_offset_for_leader_epoch_topics_response_cooperative(
                    &mut body.clone(),
                    version,
                )
                .await
                {
                    Ok((got, ..)) => {
                        let more = self.apply_epoch_end_offsets(&parts, &got).await?;
                        if !more.is_empty() {
                            self.drop_broker_conn(node).await;
                            retry.extend(more);
                        }
                    }
                    Err(e) if e.is_retriable() => {
                        self.drop_broker_conn(node).await;
                        retry.extend(parts);
                    }
                    Err(e) => return Err(e),
                }
            }
            remaining = retry;
            remaining.sort();
            remaining.dedup();
            if remaining.is_empty() {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            fill_reused_topics_cooperative(
                names,
                remaining.iter().map(|(topic, _): &(&str, i32)| *topic),
            )
            .await;
            names.sort();
            self.refresh_metadata_timeout(
                Some(names),
                remaining_offset_timeout(deadline, Instant::now()),
            )
            .await?;
        }
    }

    async fn recover_epochs_parallel<'a>(
        &mut self,
        by_leader: &mut HashMap<i32, Vec<(&'a str, i32)>>,
        nodes: &[i32],
        deadline: Instant,
        retry: &mut Vec<(&'a str, i32)>,
    ) -> Result<()> {
        let mut prepared = Vec::new();
        let mut parts_of: HashMap<i32, Vec<(&str, i32)>> = HashMap::new();
        self.warm_leader_conns(nodes, deadline).await;
        for node in nodes {
            let Some(parts) = by_leader.remove(node) else {
                continue;
            };
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            self.connect_node(*node, deadline).await?;
            let version = self.offset_for_leader_epoch_version(*node)?;
            self.ensure_cursor_index().await;
            let mut fetched = Vec::with_capacity(parts.len());
            push_fetched_epochs(&mut fetched, &parts, |topic, partition| {
                self.last_fetched_epoch(topic, partition)
            })
            .await;
            let topics = offset_for_leader_epoch_topics(&self.cluster, &fetched, &parts).await;
            let mut payload = bytes::BytesMut::new();
            encode_borrowed_offset_for_leader_epoch_topics_cooperative(
                &mut payload,
                version,
                &topics,
            )
            .await?;
            let uses_bootstrap = !self.conns.contains_key(node)
                && self
                    .cluster
                    .brokers
                    .get(node)
                    .is_some_and(|addr| addr == self.conn.addr());
            let _ = parts_of.insert(*node, parts);
            prepared.push(PreparedListOffsets {
                node: *node,
                api_key: OFFSET_FOR_LEADER_EPOCH,
                version,
                indexes: Vec::new(),
                payload: payload.freeze(),
                uses_bootstrap,
            });
        }
        let mut flights = self.exchange_list_offsets(prepared, deadline).await;
        flights.sort_by_key(|flight| flight.node);
        for flight in flights {
            let Some(parts) = parts_of.remove(&flight.node) else {
                continue;
            };
            let body = match flight.body.ok_or(Error::Timeout)? {
                Ok(body) => body,
                Err(error) if error.is_retriable() => {
                    self.drop_broker_conn(flight.node).await;
                    retry.extend(parts);
                    continue;
                }
                Err(error) => return Err(error),
            };
            match decode_offset_for_leader_epoch_topics_response_cooperative(
                &mut body.clone(),
                flight.version,
            )
            .await
            {
                Ok((got, ..)) => {
                    let more = self.apply_epoch_end_offsets(&parts, &got).await?;
                    if !more.is_empty() {
                        self.drop_broker_conn(flight.node).await;
                        retry.extend(more);
                    }
                }
                Err(error) if error.is_retriable() => {
                    self.drop_broker_conn(flight.node).await;
                    retry.extend(parts);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    async fn apply_epoch_end_offsets<'a>(
        &mut self,
        requested: &[(&'a str, i32)],
        topics: &[OffsetForLeaderTopicResult],
    ) -> Result<Vec<(&'a str, i32)>> {
        self.ensure_cursor_index().await;
        let mut cluster = std::mem::take(&mut self.cluster);
        let mut dropped: Vec<(String, i32)> = Vec::new();
        let outcome = walk_epoch_topics(
            &mut cluster,
            requested,
            topics,
            |topic, partition, epoch, end_offset| {
                let assigned = self.cursor_at(topic, partition);
                if let Some(off) = assigned {
                    if let Some(next) = truncated_fetch_offset(off, end_offset) {
                        self.advance(topic, partition, next);
                        self.set_last_fetched_epoch(topic, partition, epoch);
                        dropped.push((topic.to_owned(), partition));
                    }
                }
            },
        )
        .await;
        self.cluster = cluster;
        let drop_parts: Vec<(&str, i32)> = dropped
            .iter()
            .map(|(topic, partition)| (topic.as_str(), *partition))
            .collect();
        self.drop_pending_many(&drop_parts).await;
        outcome
    }

    /// Fetch one round from every assigned partition that is not paused.
    ///
    /// Returns [`ConsumerRecords`], which indexes like a slice of
    /// [`FetchedRecord`]. Empty when every assigned partition is paused.
    /// Nothing assigned is Java `IllegalStateException` (`Consumer is not
    /// subscribed to any topics or assigned any partitions`).
    /// Partitions that share a leader go in one Fetch. Distinct leaders are
    /// fetched at the same time.
    ///
    /// When [`ConsumerConfig::max_poll_records`] is set, extra records from
    /// the Fetch stay buffered and are returned on the next call.
    #[cfg_attr(feature = "tracing", tracing::instrument(skip(self)))]
    pub async fn fetch(&mut self) -> Result<ConsumerRecords> {
        self.fetch_records(true, self.cfg.max_wait_ms, true).await
    }

    /// [`Self::fetch`] for a subscribed [`crate::ConsumerGroup`] (assignment
    /// may still be empty while the coordinator is joining).
    ///
    /// Fetch interceptors run when the group returns the records, after a
    /// zero-interval auto-commit has succeeded.
    pub(crate) fn fetch_for_group(
        &mut self,
        wait: Option<Duration>,
    ) -> impl std::future::Future<Output = Result<ConsumerRecords>> + '_ {
        let max_wait_ms = wait.map_or(self.cfg.max_wait_ms, duration_millis_i32);
        self.fetch_records(false, max_wait_ms, false)
    }

    async fn fetch_records(
        &mut self,
        require_assignment: bool,
        max_wait_ms: i32,
        intercept: bool,
    ) -> Result<ConsumerRecords> {
        if self.take_wakeup() {
            return Err(Error::Wakeup);
        }
        if require_assignment && self.assigned.is_empty() {
            return Err(reject_java_no_subscription_or_assignment());
        }
        let started = Instant::now();
        let result = self.fetch_assigned(max_wait_ms).await;
        match result {
            Ok(recs) => {
                let elapsed = started.elapsed();
                self.m_fetch_latency.record(elapsed);
                let _ = self.m_fetch_rounds.fetch_add(1, Ordering::Relaxed);
                let n = u64::try_from(recs.len()).unwrap_or(u64::MAX);
                let _ = self.m_records.fetch_add(n, Ordering::Relaxed);
                let bytes = if let Some(bytes) = note_returned_totals(
                    &mut self.fetch_return_totals,
                    &mut self.topic_metrics,
                    recs.len(),
                    elapsed,
                )
                .await
                {
                    bytes
                } else {
                    account_fetched_delivery(&mut self.topic_metrics, &recs, elapsed).await
                };
                let _ = self.m_bytes.fetch_add(bytes, Ordering::Relaxed);
                let recs = if intercept {
                    self.cfg.interceptors.on_consume(recs)
                } else {
                    recs
                };
                Ok(ConsumerRecords::from(recs))
            }
            Err(Error::Wakeup) => {
                let _ = self.take_wakeup();
                Err(Error::Wakeup)
            }
            Err(e) => {
                let _ = self.m_errors.fetch_add(1, Ordering::Relaxed);
                Err(e)
            }
        }
    }

    /// Fetch with a one-shot `fetch.max.wait.ms` (Java `poll(Duration)`).
    ///
    /// A cancelled one-shot future leaves [`ConsumerConfig::max_wait_ms`] intact. Nothing
    /// assigned is the same Java `IllegalStateException` as [`Self::fetch`].
    pub async fn fetch_timeout(&mut self, timeout: Duration) -> Result<ConsumerRecords> {
        self.fetch_records_timeout(timeout, true, true).await
    }

    async fn fetch_records_timeout(
        &mut self,
        timeout: Duration,
        require_assignment: bool,
        intercept: bool,
    ) -> Result<ConsumerRecords> {
        // Carry the one-shot value through the future instead of mutating cfg:
        // cancellation during a quota wait must not change later poll settings.
        self.fetch_records(require_assignment, duration_millis_i32(timeout), intercept)
            .await
    }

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

    /// [`Self::metrics`], pausing while topic rows are copied.
    ///
    /// Snapshotting 200,000 fetch topics held the caller for 247 milliseconds.
    /// Rows stay sorted by topic name.
    #[must_use]
    pub async fn metrics_async(&self) -> crate::ConsumerMetrics {
        crate::ConsumerMetrics {
            fetch_rounds: self.m_fetch_rounds.load(Ordering::Relaxed),
            records_fetched: self.m_records.load(Ordering::Relaxed),
            bytes_fetched: self.m_bytes.load(Ordering::Relaxed),
            fetch_errors: self.m_errors.load(Ordering::Relaxed),
            reconnects: self.m_reconnects.load(Ordering::Relaxed),
            fetch_latency: self.m_fetch_latency.snapshot(),
            throttle: self.throttle_metrics.snapshot(),
            topics: crate::metrics::snapshot_fetch_topics_cooperative(&self.topic_metrics).await,
        }
    }

    /// Java `clientInstanceId` (KIP-714 GetTelemetrySubscriptions).
    ///
    /// Returns [`crate::Uuid`] (Java `Uuid`). The first call sends a zero
    /// UUID; the broker assigns one. Later calls return the cached id
    /// without another round-trip. Waits up to
    /// [`ConsumerConfig::request_timeout`]. For a one-shot timeout, use
    /// [`Self::client_instance_id_timeout`].
    pub async fn client_instance_id(&mut self) -> Result<crate::Uuid> {
        let timeout = self.cfg.request_timeout;
        self.client_instance_id_timeout(timeout).await
    }

    /// [`Self::client_instance_id`] with a one-shot timeout (Java
    /// `clientInstanceId(Duration)`).
    ///
    /// `timeout` is the GetTelemetrySubscriptions RPC deadline. Cached after
    /// the first successful call; later calls ignore `timeout`.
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

    pub(crate) fn wakeup_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.wakeup)
    }

    /// Watch the same flag [`Self::wakeup`] sets, so a dial can stop mid-read.
    pub(crate) fn subscribe_wakeup(&self) -> watch::Receiver<bool> {
        self.wakeup_tx.subscribe()
    }

    /// Interrupt [`Self::fetch`] (and group `poll` that calls it).
    ///
    /// Safe to call while fetch is running on this task. From another task,
    /// use [`Self::wakeup_handle`].
    pub fn wakeup(&self) {
        self.wakeup.store(true, Ordering::SeqCst);
        let _previous = self.wakeup_tx.send_replace(true);
    }

    /// Cloneable handle for [`Self::wakeup`] from another task.
    #[must_use]
    pub fn wakeup_handle(&self) -> WakeupHandle {
        WakeupHandle {
            flag: Arc::clone(&self.wakeup),
            tx: self.wakeup_tx.clone(),
        }
    }

    /// Close known Fetch sessions within the request timeout, then drop connections.
    /// Session retirement is best effort and does not commit offsets.
    pub async fn close(self) -> Result<()> {
        let timeout = self.cfg.request_timeout;
        self.close_timeout(timeout).await
    }

    /// Best-effort terminal Fetch requests, bounded by one total caller budget.
    ///
    /// A zero budget drops connections immediately. Fetches already in flight
    /// are cancelled and polled until they exit, including a few turns after
    /// the budget so a current-thread task notices the abort. A manual
    /// consumer has no LeaveGroup RPC; group and share members use
    /// [`crate::ConsumerGroup::close_timeout`] /
    /// [`crate::ShareGroup::close_timeout`].
    pub async fn close_timeout(mut self, timeout: Duration) -> Result<()> {
        self.cfg.interceptors.close();
        self.close_fetch_sessions(timeout).await;
        self.close_open_sockets().await;
        // Dropping the remaining sockets only schedules their close. Yield so
        // the broker observes it before close returns.
        drop(self);
        crate::net::settle_closed_socket().await;
        Ok(())
    }

    pub(crate) async fn close_open_sockets(&mut self) {
        for (_, mut conn) in self.conns.drain() {
            conn.close();
            conn.release_if_closed().await;
        }
        self.conn.close();
        self.conn.release_if_closed().await;
    }

    /// Test hook: fetches whose replies have not been applied yet.
    #[doc(hidden)]
    #[must_use]
    pub fn test_inflight_fetches(&self) -> Vec<tokio::task::AbortHandle> {
        self.inflight_fetch_tasks.clone()
    }

    /// Test hook: force the negotiated Fetch version on an open leader socket.
    #[doc(hidden)]
    pub fn test_set_node_fetch_version(&mut self, node: i32, version: i16) -> bool {
        let Some(conn) = self.conns.get_mut(&node) else {
            return false;
        };
        conn.set_fetch_version(version);
        true
    }

    fn abort_inflight_fetches(&mut self) {
        if let Some(mut set) = self.inflight_fetches.take() {
            set.abort_all();
        }
        self.inflight_nodes.clear();
        self.inflight_fetch_tasks.clear();
    }

    fn park_inflight(&mut self, inflight: InflightFetches) {
        inflight.park(self);
        self.inflight_fetch_tasks
            .retain(|handle| !handle.is_finished());
    }

    /// Stop leader reads cancelled by wakeup.
    ///
    /// The fetch future's drop only schedules those aborts. On a current-thread
    /// runtime the broker read stays alive until this caller yields.
    async fn finish_cancelled_fetches(&mut self) {
        if let Some(mut set) = self.inflight_fetches.take() {
            set.abort_all();
            let mut extra = 0u32;
            while !set.is_empty() {
                tokio::select! {
                    biased;
                    joined = set.join_next() => {
                        let Some(joined) = joined else {
                            break;
                        };
                        if let Ok((_, mut conn, _)) = joined {
                            conn.close();
                            conn.release_if_closed().await;
                        }
                    }
                    () = tokio::task::yield_now() => {
                        extra = extra.saturating_add(1);
                        if extra >= 8 {
                            break;
                        }
                    }
                }
            }
        }
        for handle in &self.inflight_fetch_tasks {
            handle.abort();
        }
        let mut extra = 0u32;
        while self
            .inflight_fetch_tasks
            .iter()
            .any(|task| !task.is_finished())
        {
            if extra >= 8 {
                break;
            }
            extra = extra.saturating_add(1);
            tokio::task::yield_now().await;
        }
        // A cancelled fetch drops its socket when the task is polled. The idle
        // watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    /// Stop leader fetches that this round will not park.
    ///
    /// A later leader can fail after an earlier fetch is already in a broker
    /// read. Dropping that set only schedules the abort. The abort handles stay
    /// so the caller can see that those reads have finished.
    async fn abandon_fetch_flight(&mut self, mut inflight: InflightFetches) {
        let Some(mut set) = inflight.set.take() else {
            self.inflight_nodes.clear();
            return;
        };
        set.abort_all();
        self.inflight_nodes.clear();
        let mut extra = 0u32;
        while !set.is_empty() {
            tokio::select! {
                biased;
                joined = set.join_next() => {
                    let Some(joined) = joined else {
                        break;
                    };
                    if let Ok((_, mut conn, _)) = joined {
                        conn.close();
                        conn.release_if_closed().await;
                    }
                }
                () = tokio::task::yield_now() => {
                    extra = extra.saturating_add(1);
                    if extra >= 8 {
                        break;
                    }
                }
            }
        }
        // A cancelled fetch drops its socket when the task is polled. The idle
        // watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    /// Cancel leader fetches and poll until they leave the runtime.
    ///
    /// Abort only schedules cancellation. On a current-thread runtime the task
    /// stays inside its broker read until this caller yields. Broker waits
    /// stop at `timeout`. A few extra turns let a task already at an await
    /// notice the abort.
    async fn finish_inflight_fetches(&mut self, timeout: Duration) {
        let Some(mut set) = self.inflight_fetches.take() else {
            self.inflight_nodes.clear();
            self.inflight_fetch_tasks.clear();
            return;
        };
        set.abort_all();
        self.inflight_nodes.clear();
        self.inflight_fetch_tasks.clear();
        let deadline = Instant::now().checked_add(timeout);
        let mut extra = 0u32;
        while !set.is_empty() {
            let open = deadline.is_some_and(|deadline| Instant::now() < deadline);
            if !open {
                if extra >= 8 {
                    break;
                }
                extra = extra.saturating_add(1);
            }
            tokio::select! {
                biased;
                joined = set.join_next() => {
                    let Some(joined) = joined else {
                        break;
                    };
                    if let Ok((_, mut conn, _)) = joined {
                        conn.close();
                        conn.release_if_closed().await;
                    }
                }
                () = tokio::task::yield_now() => {}
            }
        }
        // A cancelled fetch drops its socket when the task is polled. The idle
        // watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    pub(crate) async fn close_fetch_sessions(&mut self, timeout: Duration) {
        self.finish_inflight_fetches(timeout).await;
        if !timeout.is_zero() {
            if let Some(deadline) = Instant::now().checked_add(timeout) {
                let nodes = self.fetch_sessions.keys().copied().collect();
                let _closed = self.retire_fetch_sessions(nodes, deadline).await;
            }
        }
        self.fetch_sessions.clear();
    }

    async fn retire_fetch_sessions(
        &mut self,
        mut nodes: Vec<i32>,
        deadline: Instant,
    ) -> Result<()> {
        nodes.sort_unstable();
        let mut jobs = Vec::new();
        for node in nodes {
            let Some(session) = self.fetch_sessions.remove(&node) else {
                continue;
            };
            if session.metadata.session_id() == FetchMetadata::INVALID_SESSION_ID {
                continue;
            }
            let throttle_until = self.fetch_throttles.get(&node).copied();
            let uses_bootstrap = !self.conns.contains_key(&node)
                && self
                    .cluster
                    .brokers
                    .get(&node)
                    .is_some_and(|addr| addr == self.conn.addr());
            jobs.push((node, session, throttle_until, uses_bootstrap));
        }
        if jobs.len() <= 1 {
            for (node, session, throttle_until, uses_bootstrap) in jobs {
                self.retire_one_fetch_session(
                    node,
                    session,
                    throttle_until,
                    uses_bootstrap,
                    deadline,
                )
                .await?;
            }
            return Ok(());
        }
        let mut set = tokio::task::JoinSet::new();
        let mut bootstrap = None;
        for (node, session, throttle_until, uses_bootstrap) in jobs {
            if uses_bootstrap {
                bootstrap = Some((session, throttle_until));
                continue;
            }
            let Some(mut conn) = self.conns.remove(&node) else {
                continue;
            };
            let cfg = self.cfg.clone();
            let wakeup_tx = self.wakeup_tx.clone();
            let _ = set.spawn(async move {
                let closed = send_fetch_session_close(
                    &mut conn,
                    &session,
                    throttle_until,
                    &wakeup_tx,
                    &cfg,
                    deadline,
                )
                .await;
                retire_fetch_conn(conn).await;
                closed
            });
        }
        let bootstrap_close = async {
            let Some((session, throttle_until)) = bootstrap else {
                return Ok(());
            };
            send_fetch_session_close(
                &mut self.conn,
                &session,
                throttle_until,
                &self.wakeup_tx,
                &self.cfg,
                deadline,
            )
            .await
        };
        let first_error = {
            let mut bootstrap_fut = std::pin::pin!(bootstrap_close);
            let mut bootstrap_done = None;
            let mut first_error = None;
            loop {
                tokio::select! {
                    biased;
                    done = &mut bootstrap_fut, if bootstrap_done.is_none() => {
                        bootstrap_done = Some(done);
                    }
                    joined = set.join_next(), if !set.is_empty() => {
                        if let Some(Ok(Err(error))) = joined {
                            if first_error.is_none() {
                                first_error = Some(error);
                            }
                        }
                    }
                }
                if bootstrap_done.is_some() && set.is_empty() {
                    break;
                }
            }
            if let Some(Err(error)) = bootstrap_done {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
            first_error
        };
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn retire_one_fetch_session(
        &mut self,
        node: i32,
        session: BrokerFetchSession,
        throttle_until: Option<Instant>,
        uses_bootstrap: bool,
        deadline: Instant,
    ) -> Result<()> {
        if uses_bootstrap {
            // One-node fetch keeps this leader on the bootstrap socket.
            return send_fetch_session_close(
                &mut self.conn,
                &session,
                throttle_until,
                &self.wakeup_tx,
                &self.cfg,
                deadline,
            )
            .await;
        }
        let Some(mut conn) = self.conns.remove(&node) else {
            return Ok(());
        };
        let closed = send_fetch_session_close(
            &mut conn,
            &session,
            throttle_until,
            &self.wakeup_tx,
            &self.cfg,
            deadline,
        )
        .await;
        // The dedicated socket is not reused. An interrupted roundtrip must
        // not be put back with an unread frame.
        retire_fetch_conn(conn).await;
        closed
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
    pub(crate) async fn restore_fetched(&mut self, records: ConsumerRecords) {
        let added = sum_fetched_bytes(&records.records).await;
        self.buffered_bytes = self.buffered_bytes.saturating_add(added);
        self.pending.prepend(records.records).await;
    }

    pub(crate) fn take_wakeup(&self) -> bool {
        let was = self.wakeup.swap(false, Ordering::SeqCst);
        if was {
            let _previous = self.wakeup_tx.send_replace(false);
        }
        was
    }

    fn reject_pending_wakeup(&self) -> Result<()> {
        if self.take_wakeup() {
            Err(Error::Wakeup)
        } else {
            Ok(())
        }
    }

    fn woken(&self) -> bool {
        self.wakeup.load(Ordering::SeqCst)
    }

    /// Wait [`ConsumerConfig::retry_backoff`] (exponential) unless a wakeup arrives.
    /// Wait out a fetch retry and drop a leader socket that closes during it.
    async fn sleep_fetch_retry(&mut self, attempt: u32, deadline: Instant) -> Result<()> {
        if self.woken() {
            return Err(Error::Wakeup);
        }
        let delay = crate::config::retry_backoff_delay(
            self.cfg.retry_backoff,
            self.cfg.retry_backoff_max,
            attempt,
        );
        if delay.is_zero() || Instant::now() >= deadline {
            return Ok(());
        }
        let rest = delay.min(deadline.saturating_duration_since(Instant::now()));
        let sleep = tokio::time::sleep(rest);
        tokio::pin!(sleep);
        let mut wakeup = self.wakeup_tx.subscribe();
        let mut watch = !self.conns.is_empty()
            || self
                .cluster
                .brokers
                .values()
                .any(|addr| addr == self.conn.addr());
        loop {
            let mut nodes: Vec<i32> = self.conns.keys().copied().collect();
            if let Some((&id, _)) = self
                .cluster
                .brokers
                .iter()
                .find(|(_, addr)| *addr == self.conn.addr())
            {
                if !nodes.contains(&id) {
                    nodes.push(id);
                }
            }
            tokio::select! {
                biased;
                result = wakeup.wait_for(|on| *on) => {
                    drop(result);
                    return Err(Error::Wakeup);
                }
                () = &mut sleep => return Ok(()),
                _closed = self.watch_muted_fetch_sockets(&nodes), if watch => {
                    watch = !self.conns.is_empty();
                }
            }
        }
    }

    /// ListOffsets can lose a response even when every reconnect succeeds.
    /// Apply the request backoff once per retry round within the caller's budget.
    async fn sleep_offset_retry(&mut self, attempt: u32, deadline: Instant) -> Result<()> {
        self.reject_pending_wakeup()?;
        let delay = crate::config::retry_backoff_delay(
            self.cfg.retry_backoff,
            self.cfg.retry_backoff_max,
            attempt,
        );
        if delay.is_zero() {
            return Ok(());
        }
        let now = Instant::now();
        if now >= deadline {
            return Ok(());
        }
        let rest = delay.min(deadline.saturating_duration_since(now));
        let mut rx = self.wakeup_tx.subscribe();
        // The channel can still carry a notification consumed by a previous call.
        let flag = &self.wakeup;
        tokio::select! {
            biased;
            result = rx.wait_for(|_| flag.load(Ordering::SeqCst)) => {
                drop(result);
                self.reject_pending_wakeup()
            }
            _ = tokio::time::sleep(rest) => Ok(())
        }
    }

    async fn fetch_assigned(&mut self, max_wait_ms: i32) -> Result<Vec<FetchedRecord>> {
        if let Some(ready) = self.take_ready().await {
            return Ok(ready);
        }
        if self.assigned.is_empty() {
            return Ok(Vec::new());
        }
        if self.cfg.buffer_memory > 0 && self.buffered_bytes >= self.cfg.buffer_memory {
            return Ok(Vec::new());
        }
        if !self.pending.is_empty() && self.retained_batch_blocked() {
            // The pending scan can yield. Preserve the wakeup check that
            // fetch_assigned_loop would make before detaching held batches.
            if self.woken() {
                return Err(Error::Wakeup);
            }
            return Ok(Vec::new());
        }
        let started = Instant::now();
        let deadline = started + self.cfg.request_timeout;
        let poll_deadline =
            started + Duration::from_millis(u64::try_from(max_wait_ms).unwrap_or(0));
        let epoch_len = self.capture_fetch_rollback();
        match self
            .fetch_assigned_inner(deadline, poll_deadline, max_wait_ms)
            .await
        {
            Ok(records) => Ok(records),
            Err(error) => {
                self.restore_fetch_rollback(epoch_len);
                Err(error)
            }
        }
    }

    fn capture_fetch_rollback(&mut self) -> usize {
        let epoch_len = self.fetched_epochs.len();
        self.fetch_rollback.clear();
        self.fetch_rollback
            .reserve(self.assigned.len().max(epoch_len));
        for slot in 0..self.assigned.len() {
            let offset = self
                .assigned
                .get(slot)
                .map(|(_, _, offset)| *offset)
                .unwrap_or(0);
            let epoch = self
                .fetched_epochs
                .get(slot)
                .copied()
                .unwrap_or(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH);
            self.fetch_rollback.push((offset, epoch));
        }
        if epoch_len > self.assigned.len() {
            for epoch in self.fetched_epochs.iter().skip(self.assigned.len()) {
                self.fetch_rollback.push((0, *epoch));
            }
        }
        epoch_len
    }

    fn restore_fetch_rollback(&mut self, epoch_len: usize) {
        for (slot, (offset, _)) in self.fetch_rollback.iter().enumerate() {
            if let Some(entry) = self.assigned.get_mut(slot) {
                entry.2 = *offset;
            }
        }
        self.fetched_epochs.clear();
        self.fetched_epochs.extend(
            self.fetch_rollback
                .iter()
                .take(epoch_len)
                .map(|(_, epoch)| *epoch),
        );
    }

    async fn fetch_assigned_inner(
        &mut self,
        deadline: Instant,
        poll_deadline: Instant,
        max_wait_ms: i32,
    ) -> Result<Vec<FetchedRecord>> {
        let mut completed = std::mem::replace(&mut self.fetch_completed, PartitionMap::new());
        completed.clear();
        let result = self
            .fetch_assigned_loop(&mut completed, deadline, poll_deadline, max_wait_ms)
            .await;
        self.fetch_completed = completed;
        result
    }

    fn place_fetch_chunk() -> usize {
        1024
    }

    /// Plan one fetch for each assigned partition.
    ///
    /// The walk pauses every 8,192 partitions. Without that pause, placing
    /// 2,000,000 fetches held the caller for 776 milliseconds.
    ///
    /// A paused, completed, or retained partition is skipped. The first
    /// missing leader stops the walk and returns true.
    async fn place_assigned_fetches(
        &self,
        by_leader: &mut HashMap<i32, HashMap<Arc<str>, Vec<FetchPartition>>>,
        completed: &PartitionMap<()>,
    ) -> bool {
        let cluster = &self.cluster;
        let mut cached_topic = None;
        let mut cached_name: Option<&str> = None;
        let mut leaders: &[i32] = &[];
        let mut epochs: &[i32] = &[];
        let mut paused_parts: Option<&HashMap<i32, ()>> = None;
        let mut completed_parts: Option<&HashMap<i32, ()>> = None;
        let mut retained_parts: Option<&HashMap<i32, HeldFetch>> = None;
        let mut walked = 0usize;
        for (slot, (topic, part, offset)) in self.assigned.iter().enumerate() {
            walked = walked.saturating_add(1);
            if !reuse_topic_cache(&mut cached_topic, &mut cached_name, topic) {
                leaders = cluster.leader_ids(topic.as_ref());
                epochs = cluster.leader_epochs_of(topic.as_ref());
                paused_parts = self.paused.topic_partitions(topic.as_ref());
                completed_parts = completed.topic_partitions(topic.as_ref());
                retained_parts = self.retained.topic_partitions(topic.as_ref());
            }
            let skipped = paused_parts.is_some_and(|parts| parts.contains_key(part))
                || completed_parts.is_some_and(|parts| parts.contains_key(part))
                || retained_parts.is_some_and(|parts| parts.contains_key(part));
            if !skipped {
                let preferred = if self.cfg.rack.is_some() {
                    self.preferred.get(topic, *part).copied()
                } else {
                    None
                };
                let leader = cached_leader(leaders, *part);
                let preferred_known =
                    preferred.is_some_and(|node| cluster.brokers.contains_key(&node));
                let node = fetch_target(preferred, preferred_known, leader);
                match node {
                    Some(node) => {
                        let planned = FetchPartition {
                            partition: *part,
                            current_leader_epoch: cached_epoch(epochs, *part),
                            fetch_offset: *offset,
                            last_fetched_epoch: self
                                .fetched_epochs
                                .get(slot)
                                .copied()
                                .unwrap_or(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH),
                            log_start_offset: INVALID_LOG_START_OFFSET,
                            partition_max_bytes: self.cfg.max_partition_fetch_bytes,
                            replica_directory_id: [0; 16],
                        };
                        let topics = by_leader.entry(node).or_default();
                        if let Some(parts) = topics.get_mut(topic.as_ref()) {
                            parts.push(planned);
                        } else {
                            let _ = topics.insert(Arc::clone(topic), vec![planned]);
                        }
                    }
                    None => return true,
                }
            }
            if walked == Self::place_fetch_chunk() {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        false
    }

    /// Clear every planned partition list.
    ///
    /// The walk pauses every 8,192 topics. Clearing and pruning 2,000,000
    /// planned topics in one pass held the caller for 521 milliseconds.
    ///
    /// Topic names stay in the map so the next plan can reuse them.
    async fn clear_fetch_plan(plan: &mut HashMap<i32, HashMap<Arc<str>, Vec<FetchPartition>>>) {
        let mut walked = 0usize;
        for topics in plan.values_mut() {
            for parts in topics.values_mut() {
                parts.clear();
                walked = walked.saturating_add(1);
                if walked == Self::place_fetch_chunk() {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
            }
        }
    }

    /// Drop topics that this plan left empty, and leaders that have none left.
    ///
    /// The walk pauses every 8,192 topics. Clearing and pruning 2,000,000
    /// planned topics in one pass held the caller for 521 milliseconds.
    ///
    /// A topic that still has partitions stays, including its list allocation.
    async fn prune_fetch_plan(plan: &mut HashMap<i32, HashMap<Arc<str>, Vec<FetchPartition>>>) {
        let nodes: Vec<i32> = plan.keys().copied().collect();
        let mut drop_nodes = Vec::new();
        for node in nodes {
            if let Some(topics) = plan.get_mut(&node) {
                Self::prune_empty_topics(topics).await;
                if topics.is_empty() {
                    drop_nodes.push(node);
                }
            }
        }
        for node in drop_nodes {
            let _removed = plan.remove(&node);
        }
    }

    async fn prune_empty_topics(topics: &mut HashMap<Arc<str>, Vec<FetchPartition>>) {
        let mut pending = std::mem::take(topics);
        let mut kept = Vec::new();
        loop {
            let keys: Vec<Arc<str>> = pending
                .keys()
                .take(Self::place_fetch_chunk())
                .cloned()
                .collect();
            if keys.is_empty() {
                break;
            }
            let full = keys.len() == Self::place_fetch_chunk();
            for key in keys {
                if let Some(parts) = pending.remove(&key) {
                    if !parts.is_empty() {
                        kept.push((key, parts));
                    }
                }
            }
            if !full {
                break;
            }
            tokio::task::yield_now().await;
        }
        if topics.capacity() < pending.capacity() {
            *topics = pending;
        }
        let mut walked = 0usize;
        for (topic, parts) in kept {
            let _stored = topics.insert(topic, parts);
            walked = walked.saturating_add(1);
            if walked == Self::place_fetch_chunk() {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
    }

    /// True when every assigned partition is paused or already fetched.
    ///
    /// The walk pauses every 8,192 partitions. Without that pause, finishing
    /// 2,000,000 assigned fetches held the caller for 1.12 seconds.
    ///
    /// The first partition that is still fetching stops the walk.
    async fn assigned_fetches_finished(
        assigned: &[(Arc<str>, i32, i64)],
        paused: &PartitionMap<()>,
        completed: &PartitionMap<()>,
    ) -> bool {
        let mut walked = 0usize;
        for (topic, partition, _) in assigned {
            if !paused.contains(topic, *partition) && !completed.contains(topic, *partition) {
                return false;
            }
            walked = walked.saturating_add(1);
            if walked == Self::place_fetch_chunk() {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        true
    }

    async fn fetch_assigned_loop(
        &mut self,
        completed: &mut PartitionMap<()>,
        deadline: Instant,
        poll_deadline: Instant,
        max_wait_ms: i32,
    ) -> Result<Vec<FetchedRecord>> {
        let mut attempt = 0u32;
        let mut out = self.take_fetch_records();
        let mut out_bytes = 0usize;
        reset_fetch_totals(&mut self.fetch_return_totals);
        loop {
            if self.woken() {
                self.park_fetch_records(out);
                return Err(Error::Wakeup);
            }
            if let Some(body) = self.detach_unpaused_retained() {
                let mut fenced = Vec::new();
                let mut need_offsets = Vec::new();
                let mut budget_reached = false;
                let _retry = self
                    .apply_fetch_body(
                        -1,
                        body,
                        &mut out,
                        &mut out_bytes,
                        &mut fenced,
                        &mut need_offsets,
                        completed,
                        &mut budget_reached,
                    )
                    .await?;
                if budget_reached {
                    return Ok(self.finish_fetch(out, out_bytes).await);
                }
            }
            let metadata_stale = assignment_metadata_stale(
                &self.assigned,
                completed,
                &self.cluster,
                self.cfg.metadata_max_age,
            )
            .await;
            if metadata_stale {
                let mut topics = std::mem::take(&mut self.metadata_topics);
                fill_reused_topics_cooperative(
                    &mut topics,
                    self.assigned.iter().filter_map(|(topic, partition, _)| {
                        (!completed.contains(topic, *partition)).then_some(topic.as_ref())
                    }),
                )
                .await;
                if Instant::now() >= deadline {
                    self.restore_metadata_topics(topics);
                    return self
                        .fetched_or_timeout(out, out_bytes, Error::Timeout)
                        .await;
                }
                let cached = self.cached_fetch_nodes(completed).await;
                let nodes = self.fetch_redial_nodes(cached);
                // Known leaders reconnect while this metadata request runs.
                // A leader that moves is dialed again when the fetch plan is built.
                let refreshed = self
                    .refresh_metadata_while_dialing(&topics, &nodes, deadline)
                    .await;
                self.restore_metadata_topics(topics);
                if let Err(error) = refreshed {
                    // A later metadata refresh must not drop records already read.
                    return self.fetched_or_timeout(out, out_bytes, error).await;
                }
            }
            let mut by_leader = std::mem::take(&mut self.fetch_plan);
            Self::clear_fetch_plan(&mut by_leader).await;
            let missing_leader = self.place_assigned_fetches(&mut by_leader, completed).await;
            Self::prune_fetch_plan(&mut by_leader).await;
            if missing_leader {
                if Instant::now() >= deadline {
                    self.fetch_plan = by_leader;
                    return if !out.is_empty() {
                        Ok(self.finish_fetch(out, out_bytes).await)
                    } else {
                        self.park_fetch_records(out);
                        Err(Error::Timeout)
                    };
                }
                if let Err(error) = self.sleep_fetch_retry(attempt, deadline).await {
                    self.fetch_plan = by_leader;
                    self.park_fetch_records(out);
                    return Err(error);
                }
                attempt = attempt.saturating_add(1);
                if Instant::now() >= deadline {
                    self.fetch_plan = by_leader;
                    return if !out.is_empty() {
                        Ok(self.finish_fetch(out, out_bytes).await)
                    } else {
                        self.park_fetch_records(out);
                        Err(Error::Timeout)
                    };
                }
                let mut topics = std::mem::take(&mut self.metadata_topics);
                fill_reused_topics_cooperative(
                    &mut topics,
                    self.assigned.iter().map(|(topic, _, _)| topic.as_ref()),
                )
                .await;
                let cached = self.cached_fetch_nodes(completed).await;
                let nodes = self.fetch_redial_nodes(cached);
                self.cluster
                    .invalidate_topics_cooperative(topics.iter().map(String::as_str))
                    .await;
                let refreshed = self
                    .refresh_metadata_while_dialing(&topics, &nodes, deadline)
                    .await;
                self.restore_metadata_topics(topics);
                if let Err(error) = refreshed {
                    self.fetch_plan = by_leader;
                    return self.fetched_or_timeout(out, out_bytes, error).await;
                }
                self.fetch_plan = by_leader;
                continue;
            }
            let retired = self
                .fetch_sessions
                .keys()
                .filter(|node| !by_leader.contains_key(node) && !self.inflight_nodes.contains(node))
                .copied()
                .collect();
            if let Err(error) = self
                .retire_fetch_sessions(retired, deadline.min(poll_deadline))
                .await
            {
                self.fetch_plan = by_leader;
                self.park_fetch_records(out);
                return Err(error);
            }
            if by_leader.is_empty() {
                self.fetch_plan = by_leader;
                return Ok(self.finish_fetch(out, out_bytes).await);
            }
            if !self.fetch_throttles.is_empty() {
                let now = Instant::now();
                self.fetch_throttles.retain(|_, until| *until > now);
                let mut earliest: Option<(i32, Instant)> = None;
                by_leader.retain(|node, _| {
                    if let Some(until) = self.fetch_throttles.get(node) {
                        earliest = Some(match earliest {
                            Some((id, old)) if old <= *until => (id, old),
                            _ => (*node, *until),
                        });
                        false
                    } else {
                        true
                    }
                });
                if by_leader.is_empty() {
                    // Deliver previously accumulated work before waiting for
                    // any muted peer; no fetch/position advance for that peer.
                    if !out.is_empty() {
                        self.fetch_plan = by_leader;
                        return Ok(self.finish_fetch(out, out_bytes).await);
                    }
                    if now >= deadline {
                        self.fetch_plan = by_leader;
                        self.park_fetch_records(out);
                        return Err(Error::Timeout);
                    }
                    if now >= poll_deadline {
                        self.fetch_plan = by_leader;
                        return Ok(self.finish_fetch(out, out_bytes).await);
                    }
                    if let Some((_, until)) = earliest {
                        let wake = until.min(deadline).min(poll_deadline);
                        let mut rx = self.wakeup_tx.subscribe();
                        let muted: Vec<i32> = self.fetch_throttles.keys().copied().collect();
                        // The quota wait is off the fetch read. Every muted
                        // leader is watched, not only the soonest one.
                        tokio::select! {
                            biased;
                            result = rx.wait_for(|on| *on) => {
                                drop(result);
                                self.fetch_plan = by_leader;
                                self.park_fetch_records(out);
                                return Err(Error::Wakeup);
                            }
                            _closed = self.watch_muted_fetch_sockets(&muted) => {}
                            _ = tokio::time::sleep(wake.saturating_duration_since(now)) => {}
                        }
                        self.fetch_plan = by_leader;
                        continue;
                    }
                }
            }
            let wait = max_wait_ms.min(duration_millis_i32(
                poll_deadline.saturating_duration_since(Instant::now()),
            ));
            let fetched = self
                .fetch_from_leaders(&mut by_leader, deadline, wait)
                .await;
            self.fetch_plan = by_leader;
            let mut bodies = match fetched {
                Ok(bodies) => bodies,
                // Dialing or waiting out the deadline must not roll back records
                // this poll already took from an earlier leader.
                Err(error) => return self.fetched_or_timeout(out, out_bytes, error).await,
            };
            // ThrottleTimeMs is the first INT32 on every negotiated Fetch
            // version. Observe every completed response's header before the
            // record budget can discard another peer's body. Normal decoding
            // retains responsibility for truncated/invalid response errors.
            for reply in &bodies {
                if reply.version < 8 {
                    continue;
                }
                let Ok(body) = &reply.body else { continue };
                let mut header = body.as_ref();
                if let Ok(millis) = crate::protocol::buf::get_i32(&mut header) {
                    self.observe_fetch_throttle(reply.node, millis, reply.received_at);
                }
            }
            // Decode each envelope once, before any record application. Validate
            // every session even when the record budget will discard its body.
            let mut decoded = self.take_decoded(bodies.len());
            for reply in bodies.drain(..) {
                decoded.push(self.decode_fetch_reply(reply).await);
            }
            self.park_replies(bodies);
            let mut retry = FetchRetry::None;
            let mut fenced = Vec::new();
            let mut need_offsets = Vec::new();
            let mut budget_reached = false;
            for reply in decoded.drain(..) {
                let node = reply.node;
                let body = match reply.body {
                    Ok(b) => b,
                    Err(_) if reply.recovery.is_some() => {
                        if let Some(recovery) = reply.recovery {
                            retry = retry.merge(recovery);
                        }
                        continue;
                    }
                    Err(e) if e.is_retriable() || matches!(e, Error::Closed) => {
                        let used_bootstrap = !self.conns.contains_key(&node)
                            && self
                                .cluster
                                .brokers
                                .get(&node)
                                .is_some_and(|addr| addr == self.conn.addr());
                        self.note_fetch_redial(node);
                        self.drop_node(node).await;
                        if used_bootstrap {
                            self.conn.close();
                            self.conn.release_if_closed().await;
                        }
                        retry = retry.merge(FetchRetry::Backoff);
                        continue;
                    }
                    Err(e) => {
                        self.park_fetch_records(out);
                        return Err(e);
                    }
                };
                let applied = self
                    .apply_fetch_body(
                        node,
                        body,
                        &mut out,
                        &mut out_bytes,
                        &mut fenced,
                        &mut need_offsets,
                        completed,
                        &mut budget_reached,
                    )
                    .await;
                if applied.is_err() {
                    if let Some(session) = self.fetch_sessions.get_mut(&node) {
                        session.reset();
                    }
                }
                retry = retry.merge(applied?);
                if budget_reached {
                    break;
                }
            }
            self.park_decoded(decoded);
            if !need_offsets.is_empty() {
                // Start with one ListOffsets per leader. A timeout keeps
                // completed resets and leaves the rest for the next poll.
                let listed = self.list_offset_queries(&need_offsets, deadline).await;
                let mut dropped = Vec::with_capacity(need_offsets.len());
                for ((topic, partition, _), found) in need_offsets.iter().zip(&listed.values) {
                    let Some(offset) = reset_position(found.0) else {
                        self.drop_pending_many(&dropped).await;
                        self.park_fetch_records(out);
                        return Err(Error::protocol(format!(
                            "ListOffsets returned no reset offset for {topic}-{partition}"
                        )));
                    };
                    self.advance(topic, *partition, offset);
                    self.set_last_fetched_epoch(
                        topic,
                        *partition,
                        crate::RecordBatch::NO_PARTITION_LEADER_EPOCH,
                    );
                    dropped.push((topic.as_ref(), *partition));
                    let _ = completed.insert_shared(topic, *partition, ());
                }
                self.drop_pending_many(&dropped).await;
                if let Some(error) = listed.error {
                    // Records already fetched stay delivered. Partitions
                    // still out of range are placed on the next poll.
                    if matches!(error, Error::Timeout) && !out.is_empty() {
                        return Ok(self.finish_fetch(out, out_bytes).await);
                    }
                    self.park_fetch_records(out);
                    return Err(error);
                }
            }
            if !fenced.is_empty() {
                fenced.sort();
                fenced.dedup();
                let recovery = self.recover_leader_epochs(&fenced, deadline).await;
                let mut cuts = Vec::with_capacity(fenced.len());
                for (topic, partition) in &fenced {
                    if let Ok(cursor) = self.fetch_cursor(topic.as_ref(), *partition) {
                        cuts.push((topic.as_ref(), *partition, cursor));
                    }
                }
                out_bytes =
                    out_bytes.saturating_sub(drop_records_at_cursors(&mut out, &cuts).await);
                match recovery {
                    Ok(()) => retry = retry.merge(FetchRetry::Backoff),
                    // Keep records that are still below the recovered cursor.
                    // A timeout must not roll the successful fetches back.
                    Err(Error::Timeout) if !out.is_empty() => {
                        return Ok(self.finish_fetch(out, out_bytes).await);
                    }
                    Err(error) => {
                        self.park_fetch_records(out);
                        return Err(error);
                    }
                }
            }
            if budget_reached {
                return Ok(self.finish_fetch(out, out_bytes).await);
            }
            let all_done =
                Self::assigned_fetches_finished(&self.assigned, &self.paused, completed).await;
            if !all_done && retry.should_retry() {
                if Instant::now() >= deadline {
                    return if !out.is_empty() {
                        Ok(self.finish_fetch(out, out_bytes).await)
                    } else {
                        self.park_fetch_records(out);
                        Err(Error::Timeout)
                    };
                }
                if retry.needs_backoff() {
                    self.sleep_fetch_retry(attempt, deadline).await?;
                    attempt = attempt.saturating_add(1);
                    if Instant::now() >= deadline {
                        return if !out.is_empty() {
                            Ok(self.finish_fetch(out, out_bytes).await)
                        } else {
                            self.park_fetch_records(out);
                            Err(Error::Timeout)
                        };
                    }
                    if retry == FetchRetry::Backoff {
                        let mut topics = std::mem::take(&mut self.metadata_topics);
                        fill_reused_topics_cooperative(
                            &mut topics,
                            self.assigned.iter().map(|(topic, _, _)| topic.as_ref()),
                        )
                        .await;
                        let nodes = self.fetch_redial_nodes(Vec::new());
                        let refreshed = self
                            .refresh_metadata_while_dialing(&topics, &nodes, deadline)
                            .await;
                        self.restore_metadata_topics(topics);
                        if let Err(error) = refreshed {
                            return self.fetched_or_timeout(out, out_bytes, error).await;
                        }
                    }
                }
                continue;
            }
            return Ok(self.finish_fetch(out, out_bytes).await);
        }
    }

    /// Deliver records already taken when a later step times out.
    ///
    /// Any other error still fails the fetch, and the caller rolls the cursors
    /// back. A timeout with nothing in hand is a timeout.
    async fn fetched_or_timeout(
        &mut self,
        out: Vec<FetchedRecord>,
        out_bytes: usize,
        error: Error,
    ) -> Result<Vec<FetchedRecord>> {
        if matches!(error, Error::Timeout) && !out.is_empty() {
            Ok(self.finish_fetch(out, out_bytes).await)
        } else {
            self.park_fetch_records(out);
            Err(error)
        }
    }

    /// Replies that finished while this poll was dialing or out of time.
    ///
    /// Brokers that are still running stay parked. Nothing ready is a timeout.
    fn ready_fetches_or_timeout(&mut self) -> Result<Vec<FetchReply>> {
        let Some(mut set) = self.inflight_fetches.take() else {
            return Err(Error::Timeout);
        };
        let mut ready = self.take_replies(0);
        if let Err(error) = reap_fetch_replies(
            &mut set,
            &mut self.conns,
            &mut self.fetch_sessions,
            &mut ready,
        ) {
            self.park_replies(ready);
            self.inflight_fetches = Some(set);
            return Err(error);
        }
        ready.sort_by_key(|reply| reply.node);
        for reply in &ready {
            let _ = self.inflight_nodes.remove(&reply.node);
        }
        if set.is_empty() {
            self.inflight_nodes.clear();
        } else {
            self.inflight_fetches = Some(set);
        }
        if ready.is_empty() {
            self.park_replies(ready);
            Err(Error::Timeout)
        } else {
            Ok(ready)
        }
    }

    /// Drop leader sockets a wakeup will not use again.
    ///
    /// Clearing the map drops each connection. The idle watch is aborted with
    /// that drop, so the broker stays in its read until the watch is scheduled.
    async fn discard_leader_sockets(&mut self) {
        let nodes: Vec<i32> = self.conns.keys().copied().collect();
        for node in nodes {
            self.drop_node(node).await;
        }
    }

    async fn fetch_from_leaders(
        &mut self,
        by_leader: &mut HashMap<i32, HashMap<Arc<str>, Vec<FetchPartition>>>,
        deadline: Instant,
        max_wait: i32,
    ) -> Result<Vec<FetchReply>> {
        if self.woken() {
            self.discard_leader_sockets().await;
            return Err(Error::Wakeup);
        }
        let mut rx = self.wakeup_tx.subscribe();
        tokio::select! {
            biased;
            () = async { drop(rx.wait_for(|on| *on).await) } => {
                // Cancelling the fetch only schedules aborts for leader reads
                // that were already sent. Wait until those tasks leave.
                self.finish_cancelled_fetches().await;
                self.discard_leader_sockets().await;
                Err(Error::Wakeup)
            }
            result = self.fetch_from_leaders_io(by_leader, deadline, max_wait) => {
                result
            }
        }
    }

    async fn fetch_from_leaders_io(
        &mut self,
        by_leader: &mut HashMap<i32, HashMap<Arc<str>, Vec<FetchPartition>>>,
        deadline: Instant,
        max_wait: i32,
    ) -> Result<Vec<FetchReply>> {
        let mut nodes = self.take_leaders(by_leader.len());
        nodes.extend(by_leader.keys().copied());
        nodes.sort_unstable();
        let min_bytes = self.cfg.min_bytes;
        let max_bytes = if self.cfg.buffer_memory > 0 {
            let headroom = self.cfg.buffer_memory.saturating_sub(self.buffered_bytes);
            if self.buffered_bytes == 0 {
                self.cfg.max_bytes
            } else {
                self.cfg
                    .max_bytes
                    .min(i32::try_from(headroom).unwrap_or(i32::MAX))
                    .max(1)
            }
        } else {
            self.cfg.max_bytes
        };
        let isolation_level = self.cfg.isolation_level.as_i8();
        if deadline.saturating_duration_since(Instant::now()).is_zero() {
            return self.ready_fetches_or_timeout();
        }
        let rack = self.rack_id.clone();
        let mut name_ids: HashMap<Arc<str>, [u8; 16]> = HashMap::new();
        for by_topic in by_leader.values() {
            for (topic, partitions) in by_topic {
                let current = self.name_to_id.get(topic.as_ref()).copied();
                let captured = self.assigned_topic_ids.get(topic.as_ref());
                let mut bound = None;
                for partition in partitions {
                    if let Some(id) = captured
                        .and_then(|parts| parts.get(&partition.partition))
                        .copied()
                    {
                        if current.is_some_and(|current| current != id)
                            || bound.is_some_and(|bound| bound != id)
                        {
                            return Err(Error::broker(
                                crate::error::UNKNOWN_TOPIC_ID,
                                "assigned topic identity changed",
                            ));
                        }
                        bound = Some(id);
                    }
                }
                // Metadata already carries this id. Remember only an assigned id it lacks.
                if current.is_none() {
                    if let Some(id) = bound.filter(|id| *id != [0; 16]) {
                        let _previous = name_ids.insert(Arc::clone(topic), id);
                    }
                }
            }
        }
        let collect_parallel = nodes.len() > 1 || self.inflight_fetches.is_some();
        let mut queue = nodes;
        let mut connected = self.take_connected(queue.len());
        if collect_parallel {
            match self
                .connect_parallel_fetch_nodes(queue, &mut connected, by_leader, deadline)
                .await
            {
                Ok(()) => {}
                Err(Error::Timeout) => {
                    self.park_connected(connected);
                    return self.ready_fetches_or_timeout();
                }
                Err(error) => {
                    self.park_connected(connected);
                    return Err(error);
                }
            }
        } else {
            let mut queued: HashSet<i32> = queue.iter().copied().collect();
            let mut connected_seen: HashSet<i32> = connected.iter().copied().collect();
            while let Some(node) = queue.pop() {
                let _ = queued.remove(&node);
                if connected_seen.contains(&node) {
                    continue;
                }
                let rest = deadline.saturating_duration_since(Instant::now());
                if rest.is_zero() {
                    if connected.is_empty() {
                        return self.ready_fetches_or_timeout();
                    }
                    break;
                }
                let preferred_only =
                    is_preferred_only_target(&self.preferred, &self.cluster, node, by_leader);
                let connected_ok = if preferred_only {
                    match self.connect_preferred_once(node, deadline).await {
                        Ok(()) => true,
                        Err(error) => {
                            if !reroute_unreachable_preferred(
                                &mut self.preferred,
                                &self.cluster,
                                node,
                                by_leader,
                            ) {
                                if matches!(error, Error::Timeout) {
                                    return self.ready_fetches_or_timeout();
                                }
                                return Err(Error::Timeout);
                            }
                            false
                        }
                    }
                } else {
                    match self
                        .connect_node_inner(node, !collect_parallel, deadline)
                        .await
                    {
                        Ok(()) => true,
                        Err(Error::Timeout) => {
                            if connected.is_empty() {
                                return self.ready_fetches_or_timeout();
                            }
                            break;
                        }
                        Err(error) => return Err(error),
                    }
                };
                if connected_ok {
                    connected.push(node);
                    let _ = connected_seen.insert(node);
                    continue;
                }
                enqueue_missing_leaders(
                    &mut queue,
                    &mut queued,
                    &connected_seen,
                    by_leader.keys().copied(),
                );
            }
            self.park_leaders(queue);
        }
        let nodes: Vec<i32> = connected;
        // Dialing spent part of the deadline. The broker wait and the RPC
        // timeout are the time still left, not the time that remained before
        // the first connection.
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            self.park_connected(nodes);
            return self.ready_fetches_or_timeout();
        }
        let max_wait = max_wait.min(duration_millis_i32(timeout));
        if !collect_parallel {
            let mut out = self.take_replies(nodes.len());
            let mut node_at = 0usize;
            while let Some(node) = nodes.get(node_at).copied() {
                node_at = node_at.saturating_add(1);
                let timeout = deadline.saturating_duration_since(Instant::now());
                if timeout.is_zero() {
                    if !out.is_empty() {
                        self.park_connected(nodes);
                        return Ok(out);
                    }
                    self.park_replies(out);
                    self.park_connected(nodes);
                    return self.ready_fetches_or_timeout();
                }
                let max_wait = max_wait.min(duration_millis_i32(timeout));
                let Some(by_topic) = by_leader.get(&node) else {
                    continue;
                };
                let topics = fetch_topics(by_topic, &name_ids, &self.name_to_id);
                let reuse_bootstrap = !self.conns.contains_key(&node)
                    && self
                        .cluster
                        .brokers
                        .get(&node)
                        .is_some_and(|addr| addr == self.conn.addr())
                    && self.conn.fetch_version() >= 0;
                let (fetch_version, body) = {
                    // Each leader speaks its own negotiated Fetch version; a
                    // newer bootstrap never forces its schema on an older
                    // leader (KL03-22, mirrors KL03-11). The same broker's
                    // bootstrap connection already negotiated that schema.
                    let fetch_version = if reuse_bootstrap {
                        self.conn.fetch_version()
                    } else {
                        self.conns
                            .get(&node)
                            .ok_or_else(|| Error::protocol("missing fetch conn"))?
                            .fetch_version()
                    };
                    if fetch_version < 0 {
                        self.park_replies(out);
                        self.park_connected(nodes);
                        return Err(Error::Unsupported(format!(
                            "broker at {} does not support Fetch v4-17",
                            if reuse_bootstrap {
                                self.conn.addr()
                            } else {
                                self.conns.get(&node).map(|conn| conn.addr()).unwrap_or("")
                            }
                        )));
                    }
                    let request = self
                        .fetch_sessions
                        .entry(node)
                        .or_default()
                        .prepare(topics.as_slice(), fetch_version)
                        .await;
                    let mut encoded = bytes::BytesMut::new();
                    encode_fetch_request_topics_cooperative(
                        &mut encoded,
                        fetch_version,
                        max_wait,
                        min_bytes,
                        max_bytes,
                        isolation_level,
                        &request.topics,
                        rack.as_deref(),
                        request.metadata,
                        &request.forgotten,
                    )
                    .await?;
                    let encode = |buf: &mut bytes::BytesMut| {
                        buf.extend_from_slice(&encoded);
                        Ok(())
                    };
                    let body = if reuse_bootstrap {
                        self.conn
                            .roundtrip(FETCH, fetch_version, encode, timeout)
                            .await
                    } else {
                        let Some(conn) = self.conns.get_mut(&node) else {
                            if let Some(session) = self.fetch_sessions.get_mut(&node) {
                                session.reclaim_request_partitions(request);
                            }
                            return Err(Error::protocol("missing fetch conn"));
                        };
                        conn.roundtrip(FETCH, fetch_version, encode, timeout).await
                    };
                    if let Some(session) = self.fetch_sessions.get_mut(&node) {
                        session.reclaim_request_partitions(request);
                    }
                    (fetch_version, body)
                };
                out.push(FetchReply {
                    node,
                    version: fetch_version,
                    received_at: Instant::now(),
                    body,
                });
            }
            self.park_connected(nodes);
            return Ok(out);
        }
        let mut inflight = InflightFetches {
            set: Some(self.inflight_fetches.take().unwrap_or_default()),
            pending: std::mem::take(&mut self.inflight_nodes),
        };
        let node_count = nodes.len();
        for index in 0..node_count {
            let Some(node) = nodes.get(index).copied() else {
                continue;
            };
            if inflight.pending.contains(&node) {
                continue;
            }
            let Some(by_topic) = by_leader.get(&node) else {
                continue;
            };
            let topics = fetch_topics(by_topic, &name_ids, &self.name_to_id);
            let fetch_version = {
                let Some(conn) = self.conns.get(&node) else {
                    self.park_connected(nodes);
                    self.abandon_fetch_flight(inflight).await;
                    return Err(Error::protocol("missing fetch conn"));
                };
                if conn.fetch_version() < 0 {
                    let addr = conn.addr().to_string();
                    self.park_connected(nodes);
                    self.abandon_fetch_flight(inflight).await;
                    return Err(Error::Unsupported(format!(
                        "broker at {addr} does not support Fetch v4-17"
                    )));
                }
                conn.fetch_version()
            };
            let Some(mut conn) = self.conns.remove(&node) else {
                self.park_connected(nodes);
                self.abandon_fetch_flight(inflight).await;
                return Err(Error::protocol("missing fetch conn"));
            };
            let request = self
                .fetch_sessions
                .entry(node)
                .or_default()
                .prepare(topics.as_slice(), fetch_version)
                .await;
            let mut encoded = bytes::BytesMut::new();
            if let Err(error) = encode_fetch_request_topics_cooperative(
                &mut encoded,
                fetch_version,
                max_wait,
                min_bytes,
                max_bytes,
                isolation_level,
                &request.topics,
                rack.as_deref(),
                request.metadata,
                &request.forgotten,
            )
            .await
            {
                if let Some(session) = self.fetch_sessions.get_mut(&node) {
                    session.reclaim_request_partitions(request);
                }
                self.park_connected(nodes);
                self.abandon_fetch_flight(inflight).await;
                return Err(error);
            }
            let _ = inflight.pending.insert(node);
            let Some(set) = inflight.set.as_mut() else {
                if let Some(session) = self.fetch_sessions.get_mut(&node) {
                    session.reclaim_request_partitions(request);
                }
                self.park_connected(nodes);
                self.abandon_fetch_flight(inflight).await;
                return Err(Error::protocol("inflight fetch set missing"));
            };
            let handle = set.spawn(async move {
                let result = conn
                    .roundtrip(
                        FETCH,
                        fetch_version,
                        |buf| {
                            buf.extend_from_slice(&encoded);
                            Ok(())
                        },
                        timeout,
                    )
                    .await;
                (
                    FetchReply {
                        node,
                        version: fetch_version,
                        received_at: Instant::now(),
                        body: result,
                    },
                    conn,
                    request,
                )
            });
            self.inflight_fetch_tasks.push(handle);
        }
        self.park_connected(nodes);
        let mut out = self.take_replies(inflight.pending.len());
        let mut first_reply: Option<Instant> = None;
        while let Some(set) = inflight.set.as_mut().filter(|set| !set.is_empty()) {
            let joined = if let Some(started) = first_reply {
                let grace = multi_leader_grace(
                    started.elapsed(),
                    deadline.saturating_duration_since(Instant::now()),
                );
                if grace.is_zero() {
                    break;
                }
                tokio::select! {
                    biased;
                    joined = set.join_next() => joined,
                    () = tokio::time::sleep(grace) => break,
                }
            } else {
                let rest = deadline.saturating_duration_since(Instant::now());
                if rest.is_zero() {
                    break;
                }
                tokio::select! {
                    biased;
                    joined = set.join_next() => joined,
                    () = tokio::time::sleep(rest) => break,
                }
            };
            let Some(joined) = joined else {
                break;
            };
            let (reply, conn, request) = match joined {
                Ok(joined) => joined,
                Err(error) => {
                    self.park_replies(out);
                    self.park_inflight(inflight);
                    return Err(Error::protocol(format!("fetch task: {error}")));
                }
            };
            if let Some(session) = self.fetch_sessions.get_mut(&reply.node) {
                session.reclaim_request_partitions(request);
            }
            let _ = inflight.pending.remove(&reply.node);
            let _ = self.conns.insert(reply.node, conn);
            if first_reply.is_none() {
                first_reply = Some(reply.received_at);
            }
            out.push(reply);
        }
        // A reply can land in the instant the deadline ends the wait. Take it
        // before parking the brokers that are still running.
        let start = out.len();
        if let Some(set) = inflight.set.as_mut() {
            if let Err(error) =
                reap_fetch_replies(set, &mut self.conns, &mut self.fetch_sessions, &mut out)
            {
                self.park_replies(out);
                self.park_inflight(inflight);
                return Err(error);
            }
        }
        for reply in out.iter().skip(start) {
            let _ = inflight.pending.remove(&reply.node);
        }
        self.park_inflight(inflight);
        if out.is_empty() && Instant::now() >= deadline {
            self.park_replies(out);
            return Err(Error::Timeout);
        }
        out.sort_by_key(|reply| reply.node);
        Ok(out)
    }

    /// Read muted leader sockets until one closes.
    ///
    /// The sockets stay in the consumer map. Cancelling this wait, which is
    /// how a quota sleep ends, must not drop a leader that is still up.
    /// A queued response does not count as a close.
    async fn watch_muted_fetch_sockets(&mut self, nodes: &[i32]) -> bool {
        if nodes.is_empty() {
            std::future::pending::<()>().await;
            return false;
        }
        loop {
            let mut watched = false;
            for &node in nodes {
                if self.conns.contains_key(&node) {
                    watched = true;
                    let closed = {
                        let Some(conn) = self.conns.get_mut(&node) else {
                            continue;
                        };
                        tokio::select! {
                            biased;
                            _ = conn.peer_left() => true,
                            _ = tokio::time::sleep(Duration::from_millis(50)) => false,
                        }
                    };
                    if closed {
                        let _ = self.conns.remove(&node);
                        return true;
                    }
                    continue;
                }
                let bootstrap = self
                    .cluster
                    .brokers
                    .get(&node)
                    .is_some_and(|addr| addr == self.conn.addr());
                if !bootstrap {
                    continue;
                }
                watched = true;
                let closed = if self.conn.is_closed() {
                    self.conn.release_if_closed().await;
                    true
                } else {
                    tokio::select! {
                        biased;
                        _ = self.conn.peer_left() => true,
                        _ = tokio::time::sleep(Duration::from_millis(50)) => false,
                    }
                };
                if !closed {
                    continue;
                }
                let addr = self.conn.addr().to_string();
                let fails = self.reconnect_fails.get(&node).copied().unwrap_or(0);
                let backoff = crate::config::reconnect_backoff_delay(
                    self.cfg.reconnect_backoff,
                    self.cfg.reconnect_backoff_max,
                    fails,
                );
                if !backoff.is_zero() {
                    tokio::time::sleep(backoff).await;
                }
                let dial_deadline = Instant::now() + self.cfg.connect_timeout;
                if let Ok((conn, versions)) = self.open_leader_socket(&addr, dial_deadline).await {
                    if self.apply_bootstrap_versions(versions).is_err() {
                        self.conn.close();
                        self.note_reconnect_failure(node);
                        return true;
                    }
                    self.conn = conn;
                    let _previous = self.reconnect_fails.remove(&node);
                    self.reset_fetch_sessions_using_bootstrap();
                } else {
                    self.conn.close();
                    self.note_reconnect_failure(node);
                }
                return true;
            }
            if !watched {
                std::future::pending::<()>().await;
                return false;
            }
        }
    }

    fn observe_fetch_throttle(&mut self, node: i32, millis: i32, received_at: Instant) {
        self.throttle_metrics.observe(millis);
        let Ok(millis) = u64::try_from(millis) else {
            return;
        };
        if millis == 0 {
            return;
        }
        if let Some(until) = received_at.checked_add(Duration::from_millis(millis)) {
            // A fast peer's quota can expire while another response is pending;
            // processing the aggregate result must not restart that interval.
            if until > Instant::now() {
                let previous = self.fetch_throttles.entry(node).or_insert(until);
                *previous = (*previous).max(until);
            }
        }
    }

    async fn decode_fetch_reply(&mut self, reply: FetchReply) -> DecodedFetchReply {
        let mut recovery = None;
        let session = self.fetch_sessions.get_mut(&reply.node);
        let mut session = session;
        let mut retained_topics = Vec::new();
        let body = async {
            let mut bytes = reply.body?;
            let full = session.as_ref().is_some_and(|s| s.metadata.is_full());
            if let Some(session) = session.as_mut() {
                if let Err(error) = session.response(&bytes, reply.version) {
                    if let Error::Broker { code, .. } = &error {
                        recovery = match *code {
                            error::FETCH_SESSION_ID_NOT_FOUND
                            | error::INVALID_FETCH_SESSION_EPOCH => Some(FetchRetry::Session),
                            error::FETCH_SESSION_TOPIC_ID_ERROR => Some(FetchRetry::Backoff),
                            _ => None,
                        };
                    }
                    return Err(error);
                }
            }
            let scratch = std::mem::take(&mut self.spare_fetch_topics);
            let mut metadata = DecodeMetadataBudget::with_limit(self.cfg.fetch_metadata_max_bytes);
            let (topics, retained, raw, endpoints, _, _, throttle) =
                decode_fetch_response_raw_cooperative_with_budget(
                    &mut bytes,
                    reply.version,
                    scratch,
                    &mut metadata,
                )
                .await?;
            retained_topics = retained;
            let mut batches = SlotList::try_with_budget(raw.len(), &mut metadata)?;
            for partitions in raw {
                let mut split = SlotList::try_with_budget(partitions.len(), &mut metadata)?;
                for bytes in partitions {
                    let batch =
                        split_record_batches_cooperative_with_budget(bytes, &mut metadata).await?;
                    split.try_push_with_budget(batch, &mut metadata)?;
                }
                batches.try_push_with_budget(split, &mut metadata)?;
            }
            if reply.version >= 7 {
                if let Some(session) = session.as_mut() {
                    // Apache treats an empty throttled full response as a
                    // declined session. The quota scheduler owns the next wait.
                    if full && throttle > 0 && topics.is_empty() {
                        session.metadata = FetchMetadata::INITIAL;
                    } else if let Err(error) = session
                        .validate_partitions(&topics, reply.version, full, &mut metadata)
                        .await
                    {
                        let error = match error {
                            SessionValidationError::Budget(error) => {
                                return Err(Error::protocol(format!(
                                    "fetch session metadata: {error}"
                                )));
                            }
                            SessionValidationError::Invalid(error) => error,
                        };
                        if full {
                            session.metadata = FetchMetadata::INITIAL;
                        }
                        recovery = Some(FetchRetry::Session);
                        if topics.capacity() > retained_topics.capacity() {
                            retained_topics = topics;
                        }
                        return Err(error);
                    }
                }
            }
            Ok(FetchBody {
                topics,
                batches,
                endpoints,
                metadata,
            })
        }
        .await;
        if body.is_err() {
            if let Some(session) = session {
                session.reset();
            }
        }
        self.park_fetch_topics(retained_topics);
        DecodedFetchReply {
            node: reply.node,
            body,
            recovery,
        }
    }

    fn reset_fetched_offset(
        &mut self,
        name: &Arc<str>,
        partition: i32,
        log_start: i64,
        high_watermark: i64,
        reset: &mut FetchOffsetReset<'_>,
    ) -> Result<()> {
        if log_boundary_conflict(log_start, high_watermark) {
            return Err(Error::protocol(format!(
                "Fetch {name}-{partition} log start {log_start} is past high watermark {high_watermark}"
            )));
        }
        match self.cfg.auto_offset_reset {
            crate::AutoOffsetReset::None => Err(Error::broker(
                error::OFFSET_OUT_OF_RANGE,
                format!("{name}-{partition}"),
            )),
            crate::AutoOffsetReset::Earliest => {
                if log_start >= 0 {
                    self.advance_indexed(name, partition, log_start);
                    self.set_last_fetched_epoch(
                        name,
                        partition,
                        crate::RecordBatch::NO_PARTITION_LEADER_EPOCH,
                    );
                    reset.dropped.push(partition);
                    let _ = reset.completed.insert_shared(name, partition, ());
                } else {
                    reset.need_offsets.push((
                        Arc::clone(name),
                        partition,
                        crate::EARLIEST_TIMESTAMP,
                    ));
                }
                Ok(())
            }
            crate::AutoOffsetReset::Latest => {
                if high_watermark >= 0 {
                    self.advance_indexed(name, partition, high_watermark);
                    self.set_last_fetched_epoch(
                        name,
                        partition,
                        crate::RecordBatch::NO_PARTITION_LEADER_EPOCH,
                    );
                    reset.dropped.push(partition);
                    let _ = reset.completed.insert_shared(name, partition, ());
                } else {
                    reset
                        .need_offsets
                        .push((Arc::clone(name), partition, crate::LATEST_TIMESTAMP));
                }
                Ok(())
            }
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "private helper accumulates records, byte budgets, error recovery, and completed partitions across leaders"
    )]
    async fn apply_fetch_body(
        &mut self,
        node: i32,
        body: FetchBody,
        out: &mut Vec<FetchedRecord>,
        out_bytes: &mut usize,
        fenced: &mut Vec<(Arc<str>, i32)>,
        need_offsets: &mut Vec<(Arc<str>, i32, i64)>,
        completed: &mut PartitionMap<()>,
        budget_reached: &mut bool,
    ) -> Result<FetchRetry> {
        let FetchBody {
            topics: fetched,
            batches,
            endpoints,
            mut metadata,
        } = body;
        let mut declared = 0usize;
        let mut saw_batch = false;
        let mut walked_declared = 0usize;
        for batch in batches.iter().flatten().flatten() {
            saw_batch = true;
            declared = declared.saturating_add(batch.reserve_hint());
            walked_declared = walked_declared.saturating_add(1);
            if walked_declared == 2 * 1024 {
                walked_declared = 0;
                tokio::task::yield_now().await;
            }
        }
        metadata.charge::<FetchedRecord>(out.capacity())?;
        reserve_fetch_records(
            out,
            declared,
            saw_batch,
            self.last_fetch_records,
            &mut metadata,
        )?;
        self.cluster
            .apply_node_endpoints_cooperative(&endpoints)
            .await;
        self.ensure_cursor_index().await;
        let mut retry = FetchRetry::None;
        // A partition listed twice must not rewind the cursor or deliver twice.
        // One topic with one partition cannot repeat, so that fetch skips the set.
        // A topic that appears once, with partition indexes in increasing order,
        // cannot repeat either.
        let sole_partition = fetched.len() <= 1
            && fetched
                .first()
                .is_none_or(|topic| topic.partitions.len() <= 1);
        let mut repeated_topics: HashSet<Arc<str>> = HashSet::new();
        let mut trust_unique = true;
        if (2..=16).contains(&fetched.len()) {
            let mut resolved: [Option<Arc<str>>; 16] = std::array::from_fn(|_| None);
            for (index, topic) in fetched.iter().enumerate() {
                match self.fetch_topic_arc(&topic.topic, topic.topic_id) {
                    Ok(Some(name)) => {
                        let repeated = resolved.iter().take(index).any(|earlier| {
                            earlier
                                .as_ref()
                                .is_some_and(|prior| prior.as_ref() == name.as_ref())
                        });
                        if repeated {
                            let _ = fetch_hash_set_insert(
                                &mut repeated_topics,
                                Arc::clone(&name),
                                &mut metadata,
                            )?;
                        }
                        if let Some(slot) = resolved.get_mut(index) {
                            *slot = Some(name);
                        }
                    }
                    Ok(None) => {}
                    Err(_) => {
                        trust_unique = false;
                        break;
                    }
                }
            }
        } else if fetched.len() > 16 {
            trust_unique = note_repeated_fetch_topics(
                &fetched,
                |name, id| self.fetch_topic_arc(name, id),
                &mut repeated_topics,
                &mut metadata,
            )
            .await?;
        }
        let mut seen_partitions: HashMap<Arc<str>, HashSet<i32>> = HashMap::new();
        let mut topic_batches_iter = batches.into_iter();
        let mut topics_walked = 0usize;
        for topic in &fetched {
            let Some(topic_batches) = topic_batches_iter.next() else {
                break;
            };
            let Some(name) = self.fetch_topic_arc(&topic.topic, topic.topic_id)? else {
                pause_fetch_topic_note(&mut topics_walked).await;
                continue;
            };
            pause_fetch_topic_note(&mut topics_walked).await;
            let increasing = partitions_strictly_increase(&topic.partitions);
            let repeated = trust_unique && repeated_topics.contains(name.as_ref());
            let mut topic_seen = if sole_partition || (trust_unique && increasing && !repeated) {
                None
            } else {
                Some(seen_partitions.remove(name.as_ref()).unwrap_or_default())
            };
            let mut topic_records = 0u64;
            let mut topic_bytes = 0u64;
            if *budget_reached {
                let mut part_batches_iter = topic_batches.into_iter();
                for part in &topic.partitions {
                    let Some(part_batches) = part_batches_iter.next() else {
                        break;
                    };
                    if self.cursor_at(&name, part.partition).is_none() {
                        continue;
                    }
                    if let Some(seen) = topic_seen.as_mut() {
                        if !fetch_hash_set_insert(seen, part.partition, &mut metadata)? {
                            continue;
                        }
                    }
                    if part.error_code == 0 {
                        self.retain_held(&name, part, part_batches, HeldReplay::Whole);
                    }
                }
                self.add_fetch_totals(&name, topic_records, topic_bytes);
                if let Some(parts) = topic_seen {
                    if !parts.is_empty() {
                        let _ = fetch_hash_map_insert(
                            &mut seen_partitions,
                            Arc::clone(&name),
                            parts,
                            &mut metadata,
                        )?;
                    }
                }
                continue;
            }
            let topic_name = TopicName::shared(&name);
            let node_known = self.broker_known(node);
            let mut topic_leaders: Option<Vec<i32>> = None;
            let mut topic_leaders_live = true;
            let mut part_batches_iter = topic_batches.into_iter();
            let mut dropped_pending = Vec::new();
            for part in &topic.partitions {
                let Some(part_batches) = part_batches_iter.next() else {
                    break;
                };
                let Some(req_offset) = self.cursor_at(&name, part.partition) else {
                    continue;
                };
                if let Some(seen) = topic_seen.as_mut() {
                    if !fetch_hash_set_insert(seen, part.partition, &mut metadata)? {
                        continue;
                    }
                }
                if *budget_reached {
                    if part.error_code == 0 {
                        self.retain_held(&name, part, part_batches, HeldReplay::Whole);
                    }
                    continue;
                }
                if self.cfg.rack.is_some() {
                    if let Some(replica) = part.preferred_read_replica() {
                        if replica != node {
                            let _prev =
                                self.preferred.insert_shared(&name, part.partition, replica);
                            retry = retry.merge(FetchRetry::Redirect);
                            continue;
                        }
                    }
                }
                if part.error_code == error::OFFSET_OUT_OF_RANGE {
                    let is_leader = fetch_response_is_leader(
                        topic_leaders
                            .get_or_insert_with(|| self.cluster.leader_ids(name.as_ref()).to_vec()),
                        topic_leaders_live,
                        node_known,
                        part.partition,
                        node,
                    );
                    if self.preferred.remove(&name, part.partition).is_some() || !is_leader {
                        let _ = self.preferred.remove(&name, part.partition);
                        retry = retry.merge(FetchRetry::Redirect);
                        continue;
                    }
                    if let Err(error) = self.reset_fetched_offset(
                        &name,
                        part.partition,
                        part.log_start_offset,
                        part.high_watermark,
                        &mut FetchOffsetReset {
                            completed,
                            need_offsets,
                            dropped: &mut dropped_pending,
                        },
                    ) {
                        self.drop_pending_partitions(name.as_ref(), &mut dropped_pending)
                            .await;
                        return Err(error);
                    }
                    continue;
                }
                if part.error_code == error::FENCED_LEADER_EPOCH
                    || part.error_code == error::UNKNOWN_LEADER_EPOCH
                {
                    fenced.push((Arc::clone(&name), part.partition));
                    continue;
                }
                if part.error_code != 0 {
                    let e = Error::broker(part.error_code, format!("{}-{}", name, part.partition));
                    if e.is_retriable() {
                        // The follower chosen for the previous leader epoch must
                        // not keep serving this partition after the leader moves.
                        let _ = self.preferred.remove(&name, part.partition);
                        let applied = part.current_leader_id >= 0
                            && self.cluster.apply_current_leader(
                                &name,
                                part.partition,
                                part.current_leader_id,
                                part.current_leader_epoch,
                            );
                        if applied {
                            self.drop_node(node).await;
                            retry = retry.merge(FetchRetry::Redirect);
                        } else {
                            self.note_fetch_redial(node);
                            self.cluster.invalidate_topic(&name);
                            topic_leaders_live = false;
                            self.drop_node(node).await;
                            retry = retry.merge(FetchRetry::Backoff);
                        }
                        continue;
                    }
                    self.drop_pending_partitions(name.as_ref(), &mut dropped_pending)
                        .await;
                    return Err(e);
                }
                if part.is_diverging_epoch() && part.diverging_end_offset >= 0 {
                    self.advance_indexed(&name, part.partition, part.diverging_end_offset);
                    self.set_last_fetched_epoch(&name, part.partition, part.diverging_epoch);
                    dropped_pending.push(part.partition);
                    retry = retry.merge(FetchRetry::Redirect);
                    continue;
                }
                if position_past_high_watermark(req_offset, part.high_watermark)
                    || position_before_log_start(req_offset, part.log_start_offset)
                {
                    let is_leader = fetch_response_is_leader(
                        topic_leaders
                            .get_or_insert_with(|| self.cluster.leader_ids(name.as_ref()).to_vec()),
                        topic_leaders_live,
                        node_known,
                        part.partition,
                        node,
                    );
                    if self.preferred.remove(&name, part.partition).is_some() || !is_leader {
                        let _ = self.preferred.remove(&name, part.partition);
                        retry = retry.merge(FetchRetry::Redirect);
                        continue;
                    }
                    if let Err(error) = self.reset_fetched_offset(
                        &name,
                        part.partition,
                        part.log_start_offset,
                        part.high_watermark,
                        &mut FetchOffsetReset {
                            completed,
                            need_offsets,
                            dropped: &mut dropped_pending,
                        },
                    ) {
                        self.drop_pending_partitions(name.as_ref(), &mut dropped_pending)
                            .await;
                        return Err(error);
                    }
                    continue;
                }
                let isolation = self.cfg.isolation_level;
                let mut aborted = if isolation == crate::IsolationLevel::ReadCommitted {
                    if !self.aborted.contains(&name, part.partition) {
                        let _previous = self.aborted.insert_shared(
                            &name,
                            part.partition,
                            AbortedIntervals::default(),
                        );
                    }
                    self.aborted.get_mut(&name, part.partition)
                } else {
                    None
                };
                if let Some(state) = aborted.as_deref_mut() {
                    state.extend(&part.aborted_transactions);
                }
                let has_aborts = aborted
                    .as_ref()
                    .is_some_and(|state| !state.active.is_empty() || !state.pending.is_empty());
                let mut has_txn_headers = aborted
                    .as_ref()
                    .is_some_and(|state| !state.active.is_empty());
                // Inspect every batch only when the abort table needs us to
                // distinguish transactional from ordinary producer records.
                if has_aborts && !has_txn_headers {
                    let mut walked_txn = 0usize;
                    for batch in &part_batches {
                        if batch.is_transactional() || batch.is_control_batch() {
                            has_txn_headers = true;
                            break;
                        }
                        walked_txn = walked_txn.saturating_add(1);
                        if walked_txn == 2 * 1024 {
                            walked_txn = 0;
                            tokio::task::yield_now().await;
                        }
                    }
                }

                let visible_end = if isolation == crate::IsolationLevel::ReadCommitted
                    && part.last_stable_offset >= 0
                {
                    cap_fetch_cursor(part.last_stable_offset, part.high_watermark)
                } else {
                    part.high_watermark
                };
                let plain_committed = isolation == crate::IsolationLevel::ReadCommitted
                    && !has_aborts
                    && part.last_stable_offset >= 0
                    && part.high_watermark >= 0;

                let mut next: Option<i64> = None;
                let mut last_epoch = crate::RecordBatch::NO_PARTITION_LEADER_EPOCH;
                let mut reached_lso = false;

                let mut part_batches = part_batches;
                let window = self
                    .cfg
                    .max_poll_records
                    .map(|cap| cap.saturating_mul(2).max(1024));
                let mut deferred = None;
                if let Some(window) = window {
                    if node >= 0
                        && self.assigned.len() == 1
                        && sole_partition
                        && out.is_empty()
                        && self.pending.is_empty()
                        && self.retained.is_empty()
                        && !has_aborts
                        && (isolation == crate::IsolationLevel::ReadUncommitted || plain_committed)
                        && declared > window
                    {
                        deferred = checked_poll_tail(
                            &mut part_batches,
                            window,
                            req_offset,
                            visible_end,
                            self.cfg.buffer_memory,
                            part,
                            &mut metadata,
                        )
                        .await;
                    }
                }
                let mut encoded_iter = part_batches.into_iter();
                // 250,000 one-record batches held the caller for 289 milliseconds.
                // The record pause restarts on every batch, so one record never
                // pauses. This counts batches across the partition.
                let mut batches_walked = 0usize;
                while let Some(encoded) = encoded_iter.next() {
                    batches_walked = batches_walked.saturating_add(1);
                    if batches_walked == 1024 {
                        batches_walked = 0;
                        tokio::task::yield_now().await;
                    }
                    let header_end = encoded.header_exclusive_end();
                    let is_control = encoded.is_control_batch();
                    let is_first_batch = out.is_empty() && self.pending.is_empty();
                    let budget = self.cfg.buffer_memory;
                    // Already over budget: keep the framed batch and decode it
                    // after the application drains pending records.
                    if budget > 0
                        && !is_first_batch
                        && !is_control
                        && self.buffered_bytes.saturating_add(*out_bytes) > budget
                    {
                        self.retain_held(
                            &name,
                            part,
                            std::iter::once(encoded).chain(encoded_iter),
                            HeldReplay::Whole,
                        );
                        *budget_reached = true;
                        break;
                    }
                    // The short-record visitor accepts only uncompressed batches.
                    // Their entire frame bounds their decoded key and value bytes.
                    // Near the retention limit use exact accounting in the full decoder.
                    let stable_plain = plain_committed
                        && encoded.wholly_before(header_end, visible_end)
                        && (budget == 0
                            || is_first_batch
                            || self
                                .buffered_bytes
                                .saturating_add(*out_bytes)
                                .saturating_add(encoded.framed_len())
                                <= budget);
                    if !is_control
                        && !encoded.is_transactional()
                        && (isolation == crate::IsolationLevel::ReadUncommitted || stable_plain)
                    {
                        let mark = out.len();
                        let mark_bytes = *out_bytes;
                        let mut added = 0usize;
                        let mut added_records = 0u64;
                        let mut outside_stable_range = false;
                        // Last record in the batch, including ones below
                        // `req_offset`. A compacted gap can make that offset
                        // plus one larger than `base + count`.
                        let mut last_record_off = None;
                        // Highest `offset + 1` among records that are delivered.
                        let mut included_next: Option<i64> = None;
                        let mut cursor_overflow = false;
                        let mut reserve_error = None;
                        let visited = match encoded
                            .try_visit_short_keys_cooperative(|rec, batch| {
                                last_record_off = Some(rec.offset);
                                // A record delta can exceed lastOffsetDelta.
                                // Replay that batch with the full visibility
                                // checks before committing any of its output.
                                if !record_is_visible(rec.offset, visible_end) {
                                    outside_stable_range = stable_plain;
                                    return;
                                }
                                if rec.offset < req_offset
                                    || !record_is_retained(rec.offset, part.log_start_offset)
                                {
                                    return;
                                }
                                let Some(advanced) = exclusive_fetch_offset(rec.offset) else {
                                    cursor_overflow = true;
                                    return;
                                };
                                let key_len =
                                    rec.key.as_ref().map_or(0, |(_, len)| usize::from(*len));
                                let val_len = rec.value.as_ref().map_or(0, Bytes::len);
                                added = added.saturating_add(key_len.saturating_add(val_len));
                                added_records = added_records.saturating_add(1);
                                included_next = Some(
                                    included_next.map_or(advanced, |current| current.max(advanced)),
                                );
                                if reserve_error.is_some() {
                                    return;
                                }
                                if let Err(error) = grow_fetch_records(out, &mut metadata) {
                                    reserve_error = Some(error);
                                    return;
                                }
                                out.push(FetchedRecord {
                                    topic: topic_name.clone(),
                                    partition: part.partition,
                                    offset: rec.offset,
                                    timestamp: if batch.timestamp_type
                                        == TimestampType::LogAppendTime
                                    {
                                        batch.max_timestamp
                                    } else {
                                        rec.timestamp
                                    },
                                    timestamp_type: batch.timestamp_type,
                                    key: rec.key.map(|(bytes, len)| RecordBytes::Short(bytes, len)),
                                    value: rec.value,
                                    headers: Vec::new(),
                                    leader_epoch: (batch.partition_leader_epoch >= 0)
                                        .then_some(batch.partition_leader_epoch),
                                });
                            })
                            .await
                        {
                            Ok(visited) => visited,
                            Err(error) => {
                                self.drop_pending_partitions(name.as_ref(), &mut dropped_pending)
                                    .await;
                                return Err(error);
                            }
                        };
                        if let Some(error) = reserve_error {
                            out.truncate(mark);
                            *out_bytes = mark_bytes;
                            self.drop_pending_partitions(name.as_ref(), &mut dropped_pending)
                                .await;
                            return Err(error);
                        }
                        if cursor_overflow {
                            self.drop_pending_partitions(name.as_ref(), &mut dropped_pending)
                                .await;
                            return Err(Error::protocol("fetch cursor overflow"));
                        }
                        if let Some(meta) = visited.filter(|_| !outside_stable_range) {
                            let decoded_bytes = mark_bytes.saturating_add(added);
                            // A paused partition can still own pending records
                            // when we revisit a held batch for another partition.
                            if budget > 0
                                && !is_first_batch
                                && self.buffered_bytes.saturating_add(decoded_bytes) > budget
                            {
                                out.truncate(mark);
                                *out_bytes = mark_bytes;
                                self.retain_held(
                                    &name,
                                    part,
                                    std::iter::once(encoded).chain(encoded_iter),
                                    HeldReplay::Waiting {
                                        cursor: req_offset,
                                        bytes: added,
                                    },
                                );
                                *budget_reached = true;
                                break;
                            }
                            *out_bytes = decoded_bytes;
                            if added_records > 0 {
                                topic_records = topic_records.saturating_add(added_records);
                                topic_bytes = topic_bytes
                                    .saturating_add(u64::try_from(added).unwrap_or(u64::MAX));
                            }
                            let batch_next = match fetch_end_after(header_end, last_record_off) {
                                Ok(batch_next) => batch_next,
                                Err(error) => {
                                    self.drop_pending_partitions(
                                        name.as_ref(),
                                        &mut dropped_pending,
                                    )
                                    .await;
                                    return Err(error);
                                }
                            };
                            if let Some(advanced) = included_next {
                                next = Some(next.map_or(advanced, |c| c.max(advanced)));
                                last_epoch = meta.partition_leader_epoch;
                            }
                            if batch_next >= req_offset {
                                next = Some(next.map_or(batch_next, |c| c.max(batch_next)));
                                last_epoch = meta.partition_leader_epoch;
                            }
                            continue;
                        }
                        out.truncate(mark);
                        *out_bytes = mark_bytes;
                    }
                    let batch = match encoded
                        .decode_shared_cooperative_with_budget(&mut metadata)
                        .await
                    {
                        Ok(batch) => batch,
                        Err(error) => {
                            self.drop_pending_partitions(name.as_ref(), &mut dropped_pending)
                                .await;
                            return Err(error);
                        }
                    };
                    if budget > 0 && !is_first_batch && !is_control {
                        let batch_bytes = batch_records_bytes(&batch.records);
                        let current_total = self.buffered_bytes.saturating_add(*out_bytes);
                        if current_total.saturating_add(batch_bytes) > budget {
                            self.retain_held(
                                &name,
                                part,
                                std::iter::once(encoded).chain(encoded_iter),
                                HeldReplay::Waiting {
                                    cursor: req_offset,
                                    bytes: batch_bytes,
                                },
                            );
                            *budget_reached = true;
                            break;
                        }
                    }

                    if isolation == crate::IsolationLevel::ReadCommitted
                        && part.last_stable_offset >= 0
                        && batch.base_offset >= part.last_stable_offset
                    {
                        break;
                    }

                    let batch_last = batch.last_offset();
                    let batch_next = match fetch_end_after(
                        header_end,
                        batch.records.last().map(|record| record.offset),
                    ) {
                        Ok(batch_next) => batch_next,
                        Err(error) => {
                            self.drop_pending_partitions(name.as_ref(), &mut dropped_pending)
                                .await;
                            return Err(error);
                        }
                    };

                    if let Some(state) = aborted.as_deref_mut() {
                        state.advance(batch_last);

                        if batch.is_control_batch() {
                            if is_abort_marker(&batch) {
                                state.abort(batch.producer_id);
                            }
                            if batch_next >= req_offset {
                                next = Some(next.map_or(batch_next, |c| c.max(batch_next)));
                                last_epoch = batch.partition_leader_epoch;
                            }
                            continue;
                        }

                        if has_txn_headers && batch.is_transactional() {
                            if let Some(&first) = state.active.get(&batch.producer_id) {
                                if batch.base_offset >= first {
                                    if batch_next >= req_offset {
                                        next = Some(next.map_or(batch_next, |c| c.max(batch_next)));
                                        last_epoch = batch.partition_leader_epoch;
                                    }
                                    continue;
                                }
                            }
                        }
                    } else if batch.is_control_batch() {
                        if batch_next >= req_offset {
                            next = Some(next.map_or(batch_next, |c| c.max(batch_next)));
                            last_epoch = batch.partition_leader_epoch;
                        }
                        continue;
                    }

                    let is_transactional = batch.is_transactional();
                    let timestamp_type = batch.timestamp_type();
                    let log_append_timestamp = (timestamp_type == TimestampType::LogAppendTime)
                        .then_some(batch.max_timestamp());
                    let mut batch_records = 0u64;
                    let mut batch_bytes = 0u64;
                    // No transaction state changes within one decoded data batch.
                    let abort_from = aborted.as_ref().and_then(|state| {
                        if !has_txn_headers || is_transactional {
                            state.active.get(&batch.producer_id).copied()
                        } else {
                            None
                        }
                    });
                    let mut walked = 0usize;
                    let record_capacity = batch.records.capacity();
                    for rec in batch.records {
                        let offset = rec.offset;
                        if isolation == crate::IsolationLevel::ReadCommitted
                            && part.last_stable_offset >= 0
                            && offset >= part.last_stable_offset
                        {
                            reached_lso = true;
                            break;
                        }
                        if !record_is_visible(offset, part.high_watermark) {
                            break;
                        }
                        if offset >= req_offset {
                            let Some(exclusive) = exclusive_fetch_offset(offset) else {
                                self.drop_pending_partitions(name.as_ref(), &mut dropped_pending)
                                    .await;
                                return Err(Error::protocol("fetch cursor overflow"));
                            };
                            let advanced = cap_fetch_cursor(exclusive, part.high_watermark);
                            next = Some(next.map_or(advanced, |c| c.max(advanced)));
                            last_epoch = batch.partition_leader_epoch;
                        } else {
                            continue;
                        }
                        if !record_is_retained(offset, part.log_start_offset) {
                            continue;
                        }
                        if isolation == crate::IsolationLevel::ReadCommitted
                            && abort_from.is_some_and(|first| offset >= first)
                        {
                            continue;
                        }
                        let rec_b = single_record_bytes(&rec);
                        *out_bytes = out_bytes.saturating_add(rec_b);
                        batch_records = batch_records.saturating_add(1);
                        batch_bytes = batch_bytes.saturating_add(
                            u64::try_from(
                                rec.key
                                    .as_ref()
                                    .map_or(0, Bytes::len)
                                    .saturating_add(rec.value.as_ref().map_or(0, Bytes::len)),
                            )
                            .unwrap_or(u64::MAX),
                        );
                        let timestamp = log_append_timestamp.unwrap_or(rec.timestamp);
                        grow_fetch_records(out, &mut metadata)?;
                        out.push(FetchedRecord {
                            topic: topic_name.clone(),
                            partition: part.partition,
                            offset,
                            timestamp,
                            timestamp_type,
                            key: rec.key.map(RecordBytes::from),
                            value: rec.value,
                            headers: rec.headers,
                            leader_epoch: (batch.partition_leader_epoch >= 0)
                                .then_some(batch.partition_leader_epoch),
                        });
                        walked = walked.saturating_add(1);
                        if walked == 1024 {
                            walked = 0;
                            tokio::task::yield_now().await;
                        }
                    }
                    // The record vector has been consumed and freed. Header vectors
                    // moved into returned records stay charged to the response.
                    metadata.release::<crate::protocol::records::Record>(record_capacity)?;
                    if batch_records > 0 {
                        topic_records = topic_records.saturating_add(batch_records);
                        topic_bytes = topic_bytes.saturating_add(batch_bytes);
                    }
                    if reached_lso {
                        break;
                    }
                    if batch_next >= req_offset {
                        next = Some(next.map_or(batch_next, |c| c.max(batch_next)));
                        last_epoch = batch.partition_leader_epoch;
                    }
                }
                if let Some((held, bytes)) = deferred {
                    self.retained_bytes = self.retained_bytes.saturating_add(bytes);
                    let _previous = self.retained.insert_shared(&name, part.partition, held);
                }
                if let Some(n) = next {
                    // A compacted batch can end beyond the stable offset even
                    // when every remaining record is visible. Keep an explicit
                    // seek past that boundary in place until the log catches up.
                    let n = cap_fetch_cursor(n, visible_end).max(req_offset);
                    self.advance_indexed(&name, part.partition, n);
                    self.set_last_fetched_epoch(&name, part.partition, last_epoch);
                    let _ = completed.insert_shared(&name, part.partition, ());
                } else if !*budget_reached {
                    let _ = completed.insert_shared(&name, part.partition, ());
                }
                if *budget_reached {
                    break;
                }
            }
            self.drop_pending_partitions(name.as_ref(), &mut dropped_pending)
                .await;
            self.add_fetch_totals(&name, topic_records, topic_bytes);
            if let Some(parts) = topic_seen {
                if !parts.is_empty() {
                    let _ =
                        fetch_hash_map_insert(&mut seen_partitions, name, parts, &mut metadata)?;
                }
            }
            if *budget_reached {
                break;
            }
        }
        self.park_fetch_topics(fetched);
        Ok(retry)
    }

    fn park_fetch_topics(&mut self, topics: Vec<crate::protocol::fetch::FetchedTopic>) {
        if topics.capacity() > self.spare_fetch_topics.capacity() {
            self.spare_fetch_topics = topics;
        }
    }

    /// Negotiated ApiVersions for this connection.
    pub fn versions(&self) -> &HashMap<i16, ApiVersion> {
        &self.versions
    }

    #[expect(
        dead_code,
        reason = "callers that already hold a Consumer use this to hop FindCoordinator"
    )]
    pub(crate) fn conn_mut(&mut self) -> &mut BrokerConn {
        &mut self.conn
    }

    /// ListOffsets timestamp: [`crate::EARLIEST_TIMESTAMP`] (`-2`),
    /// [`crate::LATEST_TIMESTAMP`] (`-1`), [`crate::MAX_TIMESTAMP`] (`-3`),
    /// [`crate::EARLIEST_LOCAL_TIMESTAMP`] (`-4`),
    /// [`crate::LATEST_TIERED_TIMESTAMP`] (`-5`),
    /// [`crate::EARLIEST_PENDING_UPLOAD_TIMESTAMP`] (`-6`, requires v11), or milliseconds.
    ///
    /// Negotiates ListOffsets v1–v11 (v6+ flexible; v10+ TimeoutMs). Waits up to
    /// [`ConsumerConfig::request_timeout`]. Each attempt refreshes the selected
    /// leader's range (one ApiVersions RPC); unsupported selector/isolation
    /// combinations fail explicitly. Metadata, connection, lookup and retries
    /// share that budget. For a one-shot timeout, use [`Self::list_offsets_timeout`].
    pub async fn list_offsets(
        &mut self,
        topic: impl Into<String>,
        partition: i32,
        timestamp: i64,
    ) -> Result<i64> {
        let timeout = self.cfg.request_timeout;
        self.list_offsets_timeout(topic, partition, timestamp, timeout)
            .await
    }

    /// [`Self::list_offsets`] with a one-shot timeout.
    pub async fn list_offsets_timeout(
        &mut self,
        topic: impl Into<String>,
        partition: i32,
        timestamp: i64,
        timeout: Duration,
    ) -> Result<i64> {
        let topic = topic.into();
        Ok(self
            .list_offset_at(&topic, partition, timestamp, timeout)
            .await?
            .0)
    }

    /// [`Self::list_offsets`] for a [`TopicPartition`].
    pub async fn list_offset(
        &mut self,
        partition: impl Into<TopicPartition>,
        timestamp: i64,
    ) -> Result<i64> {
        let timeout = self.cfg.request_timeout;
        self.list_offset_timeout(partition, timestamp, timeout)
            .await
    }

    /// [`Self::list_offset`] with a one-shot timeout.
    pub async fn list_offset_timeout(
        &mut self,
        partition: impl Into<TopicPartition>,
        timestamp: i64,
        timeout: Duration,
    ) -> Result<i64> {
        let tp = partition.into();
        self.list_offsets_timeout(tp.topic, tp.partition, timestamp, timeout)
            .await
    }

    pub(crate) async fn list_offset_at(
        &mut self,
        topic: &str,
        partition: i32,
        timestamp: i64,
        timeout: Duration,
    ) -> Result<(i64, i64, i32)> {
        self.reject_pending_wakeup()?;
        require_list_offset_target(topic, partition)?;
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::protocol("ListOffsets deadline overflow"))?;
        let mut transport_retries = 0u32;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let node = match self.cluster.leader_id(topic, partition) {
                Ok(node) => node,
                Err(_) => {
                    self.refresh_metadata_timeout_ref(
                        Some(std::slice::from_ref(&topic)),
                        deadline.saturating_duration_since(Instant::now()),
                    )
                    .await?;
                    self.cluster.leader_id(topic, partition)?
                }
            };
            self.connect_node(node, deadline).await?;
            let isolation = self.cfg.isolation_level.as_i8();
            let minimum = minimum_version_for_timestamp(timestamp, isolation);
            let version = self.list_offsets_version(node, minimum)?;
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return Err(Error::Timeout);
            }
            let current_leader_epoch = self.cluster.leader_epoch(topic, partition);
            let body = {
                let conn = self.broker_conn_mut(node)?;
                conn.roundtrip(
                    LIST_OFFSETS,
                    version,
                    |buf| {
                        encode_list_offsets_request(
                            buf,
                            version,
                            isolation,
                            topic,
                            partition,
                            current_leader_epoch,
                            timestamp,
                            duration_millis_i32(timeout),
                        )
                    },
                    timeout,
                )
                .await
            };
            let body = match body {
                Ok(b) => b,
                Err(e) if e.is_retriable() => {
                    self.drop_broker_conn(node).await;
                    self.sleep_offset_retry(transport_retries, deadline).await?;
                    transport_retries = transport_retries.saturating_add(1);
                    continue;
                }
                Err(e) => return Err(e),
            };
            let decoded = async {
                let mut cursor = body.as_ref();
                let (topics, _) =
                    decode_list_offsets_topics_response_cooperative(&mut cursor, version).await?;
                if !cursor.is_empty() {
                    return Err(Error::protocol("trailing ListOffsets response bytes"));
                }
                let mut matching = topics
                    .into_iter()
                    .filter(|t| t.name == topic)
                    .flat_map(|t| t.partitions)
                    .filter(|p| p.partition_index == partition);
                let result = matching
                    .next()
                    .ok_or_else(|| Error::protocol("ListOffsets missing requested partition"))?;
                if matching.next().is_some() {
                    return Err(Error::protocol("duplicate ListOffsets result"));
                }
                if result.error_code != 0 {
                    return Err(Error::broker(result.error_code, "ListOffsets"));
                }
                Ok(result)
            }
            .await;
            match decoded {
                Ok(got) => return Ok((got.offset, got.timestamp, got.leader_epoch)),
                Err(e)
                    if matches!(
                        &e,
                        Error::Broker {
                            code: error::FENCED_LEADER_EPOCH | error::UNKNOWN_LEADER_EPOCH,
                            ..
                        }
                    ) =>
                {
                    self.recover_leader_epoch(topic, partition, deadline)
                        .await?;
                    if Instant::now() >= deadline {
                        return Err(Error::Timeout);
                    }
                    continue;
                }
                Err(e) if e.is_retriable() => {
                    // NOT_LEADER_OR_FOLLOWER (6) and friends: reload Metadata
                    // while the previous leader socket is opened again. A
                    // moved leader is dialed on the next attempt.
                    let previous = node;
                    self.drop_broker_conn(previous).await;
                    let dials = self.leader_dials_for(&[previous]).await;
                    self.cluster.invalidate_topic(topic);
                    if Instant::now() >= deadline {
                        return Err(Error::Timeout);
                    }
                    if dials.is_empty() {
                        self.refresh_metadata_timeout_ref(
                            Some(std::slice::from_ref(&topic)),
                            deadline.saturating_duration_since(Instant::now()),
                        )
                        .await?;
                    } else {
                        let opened = Self::open_leader_dials(
                            self.leader_dial_config(),
                            dials,
                            Arc::clone(&self.wakeup),
                            self.wakeup_tx.subscribe(),
                            deadline,
                        );
                        let refreshed = self.refresh_metadata_timeout_ref(
                            Some(std::slice::from_ref(&topic)),
                            deadline.saturating_duration_since(Instant::now()),
                        );
                        let (opened, refreshed) = tokio::join!(opened, refreshed);
                        self.store_opened_leaders(opened);
                        refreshed?;
                    }
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn list_offsets_version(&self, node: i32, minimum: i16) -> Result<i16> {
        let uses_bootstrap = !self.conns.contains_key(&node)
            && self
                .cluster
                .brokers
                .get(&node)
                .is_some_and(|addr| addr == self.conn.addr());
        let version = if uses_bootstrap {
            self.versions
                .get(&LIST_OFFSETS)
                .and_then(|range| pick_version(range.min_version, range.max_version, minimum, 11))
        } else if let Some((min_version, max_version)) =
            self.list_offsets_ranges.get(&node).copied()
        {
            pick_version(min_version, max_version, minimum, 11)
        } else {
            // `connect_node` already stored the leader handshake. A missing
            // range means that handshake omitted ListOffsets.
            None
        };
        version.ok_or_else(|| {
            Error::Unsupported(format!(
                "broker does not support requested ListOffsets selector/isolation (requires v{minimum}+)"
            ))
        })
    }

    /// ListOffsets for every query, initially one request per leader.
    ///
    /// `values` is the successful prefix in query order. `error` is the first
    /// failure after that prefix. A lost large reply from a single leader
    /// can cause the remaining queries to be retried in smaller pages.
    async fn list_offset_queries<T: AsRef<str>>(
        &mut self,
        queries: &[(T, i32, i64)],
        deadline: Instant,
    ) -> ListedOffsets {
        let mut slots: Vec<OffsetSlot> = Vec::new();
        slots.resize_with(queries.len(), || None);
        let mut pending: Vec<usize> = (0..queries.len()).collect();
        let mut stop: Option<Error> = None;
        let mut retries = 0u32;
        let mut paged_leader = None;
        while !pending.is_empty() {
            if let Err(error) = self.reject_pending_wakeup() {
                stop = Some(error);
                break;
            }
            if Instant::now() >= deadline {
                stop = Some(Error::Timeout);
                break;
            }
            self.resolve_list_offset_leaders(queries, &pending, deadline, &mut slots)
                .await;
            if prefix_failed(&slots) {
                break;
            }
            let by_node =
                Self::group_offset_query_leaders(&self.cluster, queries, &pending, &mut slots)
                    .await;
            pending.retain(|&index| matches!(slots.get(index), Some(None)));
            if prefix_failed(&slots) {
                break;
            }
            if by_node.len() > 1 {
                let mut nodes: Vec<i32> = by_node.keys().copied().collect();
                nodes.sort_unstable();
                self.list_offsets_leaders_parallel(queries, &by_node, &nodes, deadline, &mut slots)
                    .await;
            } else if let Some((&node, indexes)) = by_node.iter().next() {
                let width = if paged_leader == Some(node) {
                    LIST_OFFSETS_RETRY_PAGE
                } else {
                    usize::MAX
                };
                for page in indexes.chunks(width) {
                    if let Err(error) = self.reject_pending_wakeup() {
                        stop = Some(error);
                        break;
                    }
                    if Instant::now() >= deadline {
                        stop = Some(Error::Timeout);
                        break;
                    }
                    if let Err(error) = self
                        .list_offsets_on_leader(
                            queries,
                            page,
                            node,
                            deadline,
                            &mut slots,
                            &mut paged_leader,
                        )
                        .await
                    {
                        for &index in page {
                            if let Some(slot @ None) = slots.get_mut(index) {
                                *slot = Some(Err(error.clone()));
                            }
                        }
                        break;
                    }
                    // An incomplete page may have invalidated a leader or its
                    // socket. Regroup only unresolved keys after the usual backoff.
                    if page.len() < indexes.len()
                        && page
                            .iter()
                            .any(|&i| !matches!(slots.get(i), Some(Some(Ok(_)))))
                    {
                        break;
                    }
                }
            }
            pending.retain(|&index| matches!(slots.get(index), Some(None)));
            if pending.is_empty() || stop.is_some() || prefix_failed(&slots) {
                break;
            }
            if let Err(error) = self.sleep_offset_retry(retries, deadline).await {
                stop = Some(error);
                break;
            }
            retries = retries.saturating_add(1);
        }
        listed_prefix(&slots, stop)
    }

    async fn resolve_list_offset_leaders<T: AsRef<str>>(
        &mut self,
        queries: &[(T, i32, i64)],
        pending: &[usize],
        deadline: Instant,
        slots: &mut [OffsetSlot],
    ) {
        let (missing_names, missing_indexes) =
            collect_missing_leader_names(queries, pending, |topic, partition| {
                self.cluster.cached_leader_id(topic, partition).is_none()
            })
            .await;
        // Retries only retain indexes, so both lists stay in query order.
        let Some(&earliest_missing) = missing_indexes.first() else {
            return;
        };
        if Instant::now() >= deadline {
            if let Some(slot) = slots.get_mut(earliest_missing) {
                *slot = Some(Err(Error::Timeout));
            }
            return;
        }
        let known = known_offset_nodes(pending, &missing_indexes, |index| {
            let (topic, partition, _) = queries.get(index)?;
            self.cluster.cached_leader_id(topic.as_ref(), *partition)
        })
        .await;
        if let Err(error) = self
            .refresh_metadata_while_dialing(missing_names.as_slice(), &known, deadline)
            .await
        {
            if let Some(slot) = slots.get_mut(earliest_missing) {
                *slot = Some(Err(error));
            }
        }
        // Grouping checks each leader against the refreshed image and
        // records missing partitions in their original slots.
    }

    /// Group ListOffsets queries by leader.
    ///
    /// Grouping 2,000,000 offset leaders held the caller for 311ms. A missing topic is still reported.
    async fn group_offset_query_leaders<T: AsRef<str>>(
        cluster: &Cluster,
        queries: &[(T, i32, i64)],
        pending: &[usize],
        slots: &mut [OffsetSlot],
    ) -> HashMap<i32, Vec<usize>> {
        let mut by_node: HashMap<i32, Vec<usize>> = HashMap::new();
        let mut walked = 0usize;
        for index in pending {
            let Some((topic, partition, _)) = queries.get(*index) else {
                continue;
            };
            match cluster.leader_id(topic.as_ref(), *partition) {
                Ok(node) => by_node.entry(node).or_default().push(*index),
                Err(error) => {
                    if let Some(slot) = slots.get_mut(*index) {
                        *slot = Some(Err(error));
                    }
                }
            }
            Self::pause_offset_leader(&mut walked).await;
        }
        by_node
    }

    async fn pause_offset_leader(walked: &mut usize) {
        *walked = walked.saturating_add(1);
        if *walked == 2 * 1024 {
            *walked = 0;
            tokio::task::yield_now().await;
        }
    }

    async fn list_offsets_on_leader<T: AsRef<str>>(
        &mut self,
        queries: &[(T, i32, i64)],
        indexes: &[usize],
        node: i32,
        deadline: Instant,
        slots: &mut [OffsetSlot],
        paged_leader: &mut Option<i32>,
    ) -> Result<()> {
        self.connect_node(node, deadline).await?;
        let isolation = self.cfg.isolation_level.as_i8();
        let mut minimum = 1i16;
        for index in indexes {
            let Some((_, _, timestamp)) = queries.get(*index) else {
                continue;
            };
            minimum = minimum.max(minimum_version_for_timestamp(*timestamp, isolation));
        }
        let version = self.list_offsets_version(node, minimum)?;
        let request_deadline = crate::net::Deadline::from_std(deadline);
        request_deadline.check_expired()?;
        let topics = list_offset_topic_groups(queries, indexes, &self.cluster).await;
        let timeout = request_deadline.remaining()?;
        let mut encoded = bytes::BytesMut::new();
        encode_list_offsets_named_topics_cooperative(
            &mut encoded,
            version,
            isolation,
            &topics,
            duration_millis_i32(timeout),
        )
        .await?;
        let body = {
            let conn = self.broker_conn_mut(node)?;
            conn.roundtrip_deadline(
                LIST_OFFSETS,
                version,
                |buf| {
                    buf.extend_from_slice(&encoded);
                    Ok(())
                },
                request_deadline,
            )
            .await
        };
        let body = match body {
            Ok(body) => body,
            Err(error) if error.is_retriable() => {
                // A broker may close an oversized request without an error
                // response. I/O alone cannot establish a permanent broker cap.
                if matches!(error, Error::Io(_)) && indexes.len() > LIST_OFFSETS_RETRY_PAGE {
                    *paged_leader = Some(node);
                }
                self.drop_broker_conn(node).await;
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        let read = self
            .read_list_offset_body(queries, indexes, version, body, slots)
            .await?;
        if read.drop_conn {
            self.drop_broker_conn(node).await;
        }
        if !read.fenced.is_empty() {
            if let Err(error) = self.recover_leader_epochs(&read.fenced, deadline).await {
                for index in read.fenced_indexes {
                    if let Some(slot) = slots.get_mut(index) {
                        if slot.is_none() {
                            *slot = Some(Err(error.clone()));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn note_fetch_redial(&mut self, node: i32) {
        if node < 0 || !self.redial_seen.insert(node) {
            return;
        }
        self.redial_nodes.push(node);
    }

    /// Pending redial ids plus `nodes`, without repeating an id.
    fn fetch_redial_nodes(&mut self, mut nodes: Vec<i32>) -> Vec<i32> {
        let mut seen: HashSet<i32> = nodes.iter().copied().collect();
        for node in self.redial_nodes.drain(..) {
            if seen.insert(node) {
                nodes.push(node);
            }
        }
        self.redial_seen.clear();
        nodes
    }

    /// Reload metadata while known leaders reconnect under `deadline`.
    async fn refresh_metadata_while_dialing<T: AsRef<str> + Sync>(
        &mut self,
        topics: &[T],
        nodes: &[i32],
        deadline: Instant,
    ) -> Result<()> {
        let dials = self.leader_dials_for(nodes).await;
        if dials.is_empty() {
            return self
                .refresh_metadata_timeout_ref(
                    Some(topics),
                    remaining_offset_timeout(deadline, Instant::now()),
                )
                .await;
        }
        let opened = Self::open_leader_dials(
            self.leader_dial_config(),
            dials,
            Arc::clone(&self.wakeup),
            self.wakeup_tx.subscribe(),
            deadline,
        );
        let refreshed = self.refresh_metadata_timeout_ref(
            Some(topics),
            remaining_offset_timeout(deadline, Instant::now()),
        );
        let (opened, refreshed) = tokio::join!(opened, refreshed);
        self.store_opened_leaders(opened);
        refreshed
    }

    async fn cached_fetch_nodes(&self, completed: &PartitionMap<()>) -> Vec<i32> {
        fetch_nodes_for(&self.assigned, completed, &self.paused, &self.cluster).await
    }

    pub(crate) fn remember_node(nodes: &mut Vec<i32>, seen: &mut HashSet<i32>, node: i32) {
        if seen.insert(node) {
            nodes.push(node);
        }
    }

    async fn leader_dials_for(&mut self, nodes: &[i32]) -> Vec<(i32, String)> {
        let mut dials = Vec::new();
        for &node in nodes {
            if self.woken() {
                break;
            }
            if self
                .conns
                .get(&node)
                .is_some_and(|conn| conn.idle_expired(self.cfg.connections_max_idle))
            {
                self.drop_node(node).await;
                let _ = self.list_offsets_ranges.remove(&node);
                let _ = self.leader_epoch_ranges.remove(&node);
                if let Some(session) = self.fetch_sessions.get_mut(&node) {
                    session.reset();
                }
            }
            if self.conns.contains_key(&node) {
                continue;
            }
            let Some(addr) = self.cluster.brokers.get(&node).cloned() else {
                continue;
            };
            if self.conn.fetch_version() >= 0 && addr == self.conn.addr() {
                continue;
            }
            if let Some(session) = self.fetch_sessions.get_mut(&node) {
                session.reset();
            }
            dials.push((node, addr));
        }
        dials
    }

    fn leader_dial_config(&self) -> LeaderDialConfig {
        LeaderDialConfig {
            client_id: self.cfg.client_id.clone(),
            connect_timeout: self.cfg.connect_timeout,
            tls: self.cfg.tls.clone(),
            sasl_plain: self.cfg.sasl_plain.clone(),
            sasl_scram: self.cfg.sasl_scram.clone(),
            sasl_scram_sha512: self.cfg.sasl_scram_sha512.clone(),
            sasl_oauthbearer: self.cfg.sasl_oauthbearer.clone(),
            sasl_oauthbearer_oidc: self.cfg.sasl_oauthbearer_oidc.clone(),
            node_keys: self.node_api_keys.clone(),
            addr_keys: self.learned_broker_keys.clone(),
        }
    }

    /// Start leader handshakes without holding this consumer across the dials.
    ///
    /// [`LeaderDialFlight::store`] keeps sockets from a dial that finished.
    /// [`LeaderDialFlight::finish`] stops a dial that is still running and
    /// waits until that task leaves the runtime. Dropping the flight only
    /// schedules the abort.
    pub(crate) async fn start_leader_dials(
        &mut self,
        nodes: &[i32],
        deadline: Instant,
    ) -> LeaderDialFlight {
        let dials = self.leader_dials_for(nodes).await;
        let cfg = self.leader_dial_config();
        let wakeup = Arc::clone(&self.wakeup);
        let wakeup_rx = self.wakeup_tx.subscribe();
        let task = tokio::spawn(async move {
            Consumer::open_leader_dials(cfg, dials, wakeup, wakeup_rx, deadline).await
        });
        LeaderDialFlight { task, ready: None }
    }

    /// Cancel dials that are still reading and wait until those tasks leave the runtime.
    ///
    /// Abort only schedules cancellation. On a current-thread runtime a handshake
    /// blocked in a broker read stays alive until this caller yields.
    async fn finish_aborted_dial_set<T: 'static>(set: &mut tokio::task::JoinSet<T>) {
        set.abort_all();
        let mut extra = 0u32;
        while !set.is_empty() {
            tokio::select! {
                biased;
                joined = set.join_next() => {
                    if joined.is_none() {
                        break;
                    }
                }
                () = tokio::task::yield_now() => {
                    extra = extra.saturating_add(1);
                    if extra >= 8 {
                        break;
                    }
                }
            }
        }
        // The finished dial drops its socket while this call is still in the
        // same poll. Yield so the broker observes that close before the caller
        // continues.
        crate::net::settle_closed_socket().await;
    }

    /// Keep leader sockets that already finished before the rest of the wave is aborted.
    async fn drain_completed_leader_dials(
        inflight: &mut tokio::task::JoinSet<LeaderDialAttempt>,
        opened: &mut Vec<OpenedLeaderDial>,
    ) {
        Self::keep_completed_leader_dials(inflight, opened);
        if !inflight.is_empty() {
            tokio::task::yield_now().await;
            Self::keep_completed_leader_dials(inflight, opened);
        }
        if !inflight.is_empty() {
            tokio::time::sleep(Duration::from_millis(2)).await;
            Self::keep_completed_leader_dials(inflight, opened);
        }
    }

    fn keep_completed_leader_dials(
        inflight: &mut tokio::task::JoinSet<LeaderDialAttempt>,
        opened: &mut Vec<OpenedLeaderDial>,
    ) {
        while let Some(joined) = inflight.try_join_next() {
            let Ok((node, Ok((conn, versions)))) = joined else {
                continue;
            };
            opened.push(OpenedLeaderDial {
                node,
                conn,
                versions,
            });
        }
    }

    async fn open_leader_dials(
        cfg: LeaderDialConfig,
        dials: Vec<(i32, String)>,
        wakeup: Arc<AtomicBool>,
        mut wakeup_rx: watch::Receiver<bool>,
        deadline: Instant,
    ) -> Vec<OpenedLeaderDial> {
        if dials.is_empty() {
            return Vec::new();
        }
        let mut waiting: VecDeque<(i32, String)> = dials.into();
        let mut inflight = tokio::task::JoinSet::<LeaderDialAttempt>::new();
        let spawn =
            |inflight: &mut tokio::task::JoinSet<LeaderDialAttempt>, node: i32, addr: String| {
                let cfg = LeaderDialConfig {
                    client_id: cfg.client_id.clone(),
                    connect_timeout: cfg.connect_timeout,
                    tls: cfg.tls.clone(),
                    sasl_plain: cfg.sasl_plain.clone(),
                    sasl_scram: cfg.sasl_scram.clone(),
                    sasl_scram_sha512: cfg.sasl_scram_sha512.clone(),
                    sasl_oauthbearer: cfg.sasl_oauthbearer.clone(),
                    sasl_oauthbearer_oidc: cfg.sasl_oauthbearer_oidc.clone(),
                    node_keys: cfg.node_keys.clone(),
                    addr_keys: cfg.addr_keys.clone(),
                };
                let node_keys = cfg
                    .node_keys
                    .get(&node)
                    .cloned()
                    .or_else(|| cfg.addr_keys.get(&addr).cloned());
                let _ = inflight.spawn(async move {
                    let result = if let Some(keys) = node_keys {
                        Consumer::open_fetch_conn_known(
                            &addr,
                            &cfg.client_id,
                            cfg.connect_timeout,
                            cfg.tls.as_ref(),
                            cfg.sasl_plain.as_ref(),
                            cfg.sasl_scram.as_ref(),
                            cfg.sasl_scram_sha512.as_ref(),
                            cfg.sasl_oauthbearer.as_deref(),
                            cfg.sasl_oauthbearer_oidc.as_ref(),
                            &keys,
                            deadline,
                        )
                        .await
                    } else {
                        Consumer::open_fetch_conn(
                            &addr,
                            &cfg.client_id,
                            cfg.connect_timeout,
                            cfg.tls.as_ref(),
                            cfg.sasl_plain.as_ref(),
                            cfg.sasl_scram.as_ref(),
                            cfg.sasl_scram_sha512.as_ref(),
                            cfg.sasl_oauthbearer.as_deref(),
                            cfg.sasl_oauthbearer_oidc.as_ref(),
                            deadline,
                        )
                        .await
                    };
                    (node, result)
                });
            };
        while inflight.len() < Self::FETCH_DIAL_PARALLELISM {
            let Some((node, addr)) = waiting.pop_front() else {
                break;
            };
            spawn(&mut inflight, node, addr);
        }
        let mut opened = Vec::new();
        let mut watch_live = true;
        while !inflight.is_empty() {
            if wakeup.load(Ordering::SeqCst) || Instant::now() >= deadline {
                Self::drain_completed_leader_dials(&mut inflight, &mut opened).await;
                Self::finish_aborted_dial_set(&mut inflight).await;
                break;
            }
            let rest = deadline.saturating_duration_since(Instant::now());
            let event = tokio::select! {
                biased;
                joined = inflight.join_next() => LeaderDialEvent::Joined(Box::new(joined)),
                result = wakeup_rx.wait_for(|on| *on), if watch_live => {
                    match result {
                        Ok(flag) => {
                            drop(flag);
                            LeaderDialEvent::Wake
                        }
                        Err(_) => LeaderDialEvent::WatchClosed,
                    }
                }
                () = tokio::time::sleep(rest) => LeaderDialEvent::Timeout,
            };
            let joined = match event {
                LeaderDialEvent::Joined(joined) => *joined,
                LeaderDialEvent::WatchClosed => {
                    watch_live = false;
                    continue;
                }
                LeaderDialEvent::Wake | LeaderDialEvent::Timeout => {
                    Self::drain_completed_leader_dials(&mut inflight, &mut opened).await;
                    Self::finish_aborted_dial_set(&mut inflight).await;
                    break;
                }
            };
            let Some(Ok((node, result))) = joined else {
                break;
            };
            if let Ok((conn, versions)) = result {
                opened.push(OpenedLeaderDial {
                    node,
                    conn,
                    versions,
                });
            }
            while inflight.len() < Self::FETCH_DIAL_PARALLELISM {
                let Some((node, addr)) = waiting.pop_front() else {
                    break;
                };
                spawn(&mut inflight, node, addr);
            }
        }
        opened
    }

    fn store_opened_leaders(&mut self, opened: Vec<OpenedLeaderDial>) {
        for dial in opened {
            let _ = self.reconnect_fails.remove(&dial.node);
            self.remember_opened_conn(dial.node, dial.conn, &dial.versions);
        }
    }

    /// Open dedicated leader sockets together.
    ///
    /// The bootstrap socket stays on its own connection. A dial that fails is
    /// left for [`Self::connect_node`], which reports that error and retries.
    pub(crate) async fn warm_leader_conns(&mut self, nodes: &[i32], deadline: Instant) {
        let dials = self.leader_dials_for(nodes).await;
        let opened = Self::open_leader_dials(
            self.leader_dial_config(),
            dials,
            Arc::clone(&self.wakeup),
            self.wakeup_tx.subscribe(),
            deadline,
        )
        .await;
        self.store_opened_leaders(opened);
    }

    /// Ask every leader at once. One slow broker does not hold the others.
    async fn list_offsets_leaders_parallel<T: AsRef<str>>(
        &mut self,
        queries: &[(T, i32, i64)],
        by_node: &HashMap<i32, Vec<usize>>,
        nodes: &[i32],
        deadline: Instant,
        slots: &mut [OffsetSlot],
    ) {
        self.warm_leader_conns(nodes, deadline).await;
        let isolation = self.cfg.isolation_level.as_i8();
        let mut prepared = Vec::new();
        for node in nodes {
            let Some(indexes) = by_node.get(node).cloned() else {
                continue;
            };
            if Instant::now() >= deadline {
                for index in &indexes {
                    if let Some(slot) = slots.get_mut(*index) {
                        if slot.is_none() {
                            *slot = Some(Err(Error::Timeout));
                        }
                    }
                }
                continue;
            }
            if let Err(error) = self.connect_node(*node, deadline).await {
                for index in &indexes {
                    if let Some(slot) = slots.get_mut(*index) {
                        if slot.is_none() {
                            *slot = Some(Err(error.clone()));
                        }
                    }
                }
                continue;
            }
            let mut minimum = 1i16;
            for index in &indexes {
                if let Some((_, _, timestamp)) = queries.get(*index) {
                    minimum = minimum.max(minimum_version_for_timestamp(*timestamp, isolation));
                }
            }
            let version = match self.list_offsets_version(*node, minimum) {
                Ok(version) => version,
                Err(error) => {
                    for index in &indexes {
                        if let Some(slot) = slots.get_mut(*index) {
                            if slot.is_none() {
                                *slot = Some(Err(error.clone()));
                            }
                        }
                    }
                    continue;
                }
            };
            let topics = list_offset_topic_groups(queries, &indexes, &self.cluster).await;
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                for index in &indexes {
                    if let Some(slot) = slots.get_mut(*index) {
                        if slot.is_none() {
                            *slot = Some(Err(Error::Timeout));
                        }
                    }
                }
                continue;
            }
            let mut payload = bytes::BytesMut::new();
            if let Err(error) = encode_list_offsets_named_topics_cooperative(
                &mut payload,
                version,
                isolation,
                &topics,
                duration_millis_i32(timeout),
            )
            .await
            {
                for index in &indexes {
                    if let Some(slot) = slots.get_mut(*index) {
                        if slot.is_none() {
                            *slot = Some(Err(error.clone()));
                        }
                    }
                }
                continue;
            }
            let uses_bootstrap = !self.conns.contains_key(node)
                && self
                    .cluster
                    .brokers
                    .get(node)
                    .is_some_and(|addr| addr == self.conn.addr());
            prepared.push(PreparedListOffsets {
                node: *node,
                api_key: LIST_OFFSETS,
                version,
                indexes,
                payload: payload.freeze(),
                uses_bootstrap,
            });
        }
        if prepared.is_empty() {
            return;
        }
        let flights = self.exchange_list_offsets(prepared, deadline).await;
        let mut fenced = Vec::new();
        let mut fenced_indexes = Vec::new();
        for flight in flights {
            let Some(body) = flight.body else {
                // The task first ran after expiry. Leave these slots unresolved
                // for the caller's deadline check and keep the untouched socket.
                continue;
            };
            match body {
                Err(error) if error.is_retriable() => {
                    self.drop_broker_conn(flight.node).await;
                }
                Err(error) => {
                    for index in &flight.indexes {
                        if let Some(slot) = slots.get_mut(*index) {
                            if slot.is_none() {
                                *slot = Some(Err(error.clone()));
                            }
                        }
                    }
                }
                Ok(body) => {
                    match self
                        .read_list_offset_body(
                            queries,
                            &flight.indexes,
                            flight.version,
                            body,
                            slots,
                        )
                        .await
                    {
                        Ok(read) => {
                            if read.drop_conn {
                                self.drop_broker_conn(flight.node).await;
                            }
                            fenced.extend(read.fenced);
                            fenced_indexes.extend(read.fenced_indexes);
                        }
                        Err(error) => {
                            for index in &flight.indexes {
                                if let Some(slot) = slots.get_mut(*index) {
                                    if slot.is_none() {
                                        *slot = Some(Err(error.clone()));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        if !fenced.is_empty() {
            if let Err(error) = self.recover_leader_epochs(&fenced, deadline).await {
                for index in fenced_indexes {
                    if let Some(slot) = slots.get_mut(index) {
                        if slot.is_none() {
                            *slot = Some(Err(error.clone()));
                        }
                    }
                }
            }
        }
    }

    async fn exchange_list_offsets(
        &mut self,
        prepared: Vec<PreparedListOffsets>,
        deadline: Instant,
    ) -> Vec<ListOffsetFlight> {
        let deadline = crate::net::Deadline::from_std(deadline);
        let mut dedicated: Vec<(PreparedListOffsets, Option<BrokerConn>)> = Vec::new();
        let mut bootstrap = None;
        for item in prepared {
            if item.uses_bootstrap {
                bootstrap = Some(item);
                continue;
            }
            let conn = self.conns.remove(&item.node);
            dedicated.push((item, conn));
        }
        let mut set = tokio::task::JoinSet::new();
        let mut missing = Vec::new();
        for (item, conn) in dedicated {
            let Some(mut conn) = conn else {
                missing.push(ListOffsetFlight {
                    node: item.node,
                    version: item.version,
                    indexes: item.indexes,
                    body: Some(Err(Error::protocol("missing broker conn"))),
                });
                continue;
            };
            let _ = set.spawn(async move {
                let flight = item.exchange(&mut conn, deadline).await;
                (flight, conn)
            });
        }
        let bootstrap_flight = async {
            let item = bootstrap?;
            Some(item.exchange(&mut self.conn, deadline).await)
        };
        let (flights, returned) = {
            let mut bootstrap_fut = std::pin::pin!(bootstrap_flight);
            let mut bootstrap_done = None;
            let mut returned = Vec::new();
            let mut flights = missing;
            loop {
                tokio::select! {
                    biased;
                    done = &mut bootstrap_fut, if bootstrap_done.is_none() => {
                        bootstrap_done = Some(done);
                    }
                    joined = set.join_next(), if !set.is_empty() => {
                        if let Some(Ok((flight, conn))) = joined {
                            returned.push((flight.node, conn));
                            flights.push(flight);
                        }
                    }
                }
                if bootstrap_done.is_some() && set.is_empty() {
                    break;
                }
            }
            if let Some(Some(flight)) = bootstrap_done {
                flights.push(flight);
            }
            (flights, returned)
        };
        for (node, conn) in returned {
            let _previous = self.conns.insert(node, conn);
        }
        flights
    }

    async fn read_list_offset_body<T: AsRef<str>>(
        &mut self,
        queries: &[(T, i32, i64)],
        indexes: &[usize],
        version: i16,
        body: Bytes,
        slots: &mut [OffsetSlot],
    ) -> Result<ListOffsetRead> {
        let mut cursor = body.as_ref();
        let (response, _) =
            decode_list_offsets_topics_response_cooperative(&mut cursor, version).await?;
        if !cursor.is_empty() {
            return Err(Error::protocol("trailing ListOffsets response bytes"));
        }
        let mut by_topic = crate::admin::index_listed_offsets(response).await;
        let mut read = ListOffsetRead {
            fenced: Vec::new(),
            fenced_indexes: Vec::new(),
            drop_conn: false,
        };
        let mut walked = 0usize;
        for index in indexes {
            if let Some((topic, partition, _)) = queries.get(*index) {
                let topic_name = topic.as_ref();
                use crate::admin::ListedOffset;
                match by_topic
                    .get_mut(topic_name)
                    .and_then(|parts| parts.remove(partition))
                {
                    Some(ListedOffset::Duplicate) => {
                        if let Some(slot) = slots.get_mut(*index) {
                            *slot = Some(Err(Error::protocol("duplicate ListOffsets result")));
                        }
                    }
                    Some(ListedOffset::Unique(part)) if part.error_code == 0 => {
                        if let Some(slot) = slots.get_mut(*index) {
                            *slot = Some(Ok((part.offset, part.timestamp, part.leader_epoch)));
                        }
                    }
                    Some(ListedOffset::Unique(part)) => {
                        let error = Error::broker(part.error_code, "ListOffsets");
                        if matches!(
                            part.error_code,
                            error::FENCED_LEADER_EPOCH | error::UNKNOWN_LEADER_EPOCH
                        ) {
                            read.fenced.push((Arc::<str>::from(topic_name), *partition));
                            read.fenced_indexes.push(*index);
                        } else if error.is_retriable() {
                            self.cluster.invalidate_topic(topic_name);
                            read.drop_conn = true;
                        } else if let Some(slot) = slots.get_mut(*index) {
                            *slot = Some(Err(error));
                        }
                    }
                    None => {
                        if let Some(slot) = slots.get_mut(*index) {
                            *slot = Some(Err(Error::protocol(
                                "ListOffsets missing requested partition",
                            )));
                        }
                    }
                }
            }
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        Ok(read)
    }

    /// Set the next fetch offset for an assigned partition (Java
    /// `seek(TopicPartition, long)`).
    ///
    /// A negative offset is Java `IllegalArgumentException` (`seek offset
    /// must not be a negative number`). An unassigned partition is Java
    /// `IllegalStateException` (`No current assignment for partition`).
    /// Clears Fetch `LastFetchedEpoch` (KIP-320). To keep a leader epoch,
    /// use [`Self::seek_with_metadata`].
    pub fn seek(&mut self, topic: &str, partition: i32, offset: i64) -> Result<()> {
        self.seek_with_epoch(
            topic,
            partition,
            offset,
            crate::RecordBatch::NO_PARTITION_LEADER_EPOCH,
        )
    }

    /// [`Self::seek`] for a [`TopicPartition`].
    pub fn seek_to(&mut self, partition: impl Into<TopicPartition>, offset: i64) -> Result<()> {
        let tp = partition.into();
        self.seek(&tp.topic, tp.partition, offset)
    }

    /// Seek using [`OffsetAndMetadata`] (Java `seek(TopicPartition, OffsetAndMetadata)`).
    ///
    /// The offset is the next fetch position. A negative offset and an
    /// unassigned partition use the same Java messages as [`Self::seek`].
    /// The leader epoch is sent as Fetch `LastFetchedEpoch` (KIP-320).
    /// Unknown epoch (`None`) clears it, matching Java `Optional.empty()`.
    /// The metadata string is ignored (Java does the same).
    pub fn seek_with_metadata(
        &mut self,
        partition: impl Into<TopicPartition>,
        offset: impl Into<OffsetAndMetadata>,
    ) -> Result<()> {
        let tp = partition.into();
        let md = offset.into();
        self.seek_with_epoch(&tp.topic, tp.partition, md.offset, md.wire_epoch())
    }

    fn seek_with_epoch(
        &mut self,
        topic: &str,
        partition: i32,
        offset: i64,
        last_fetched_epoch: i32,
    ) -> Result<()> {
        require_partition(partition)?;
        require_fetch_offset(offset)?;
        // The in-flight request still carries the pre-seek offset.
        self.abort_inflight_fetches();
        if let Some(slot) = self
            .assigned
            .iter_mut()
            .find(|(t, p, _)| t.as_ref() == topic && *p == partition)
        {
            slot.2 = offset;
            self.set_last_fetched_epoch(topic, partition, last_fetched_epoch);
            self.drop_pending_for(topic, partition);
            return Ok(());
        }
        Err(reject_java_no_current_assignment(topic, partition))
    }

    /// Write ListOffsets results back as seeks.
    ///
    /// Seeking 20,000 assigned partitions one at a time held the caller for
    /// 2.8 seconds. Each seek scanned the assignment from the start. The
    /// cursor index finds the slot, and the walk pauses every 8,192
    /// partitions. Offsets already written stay when the deadline fires.
    /// An unknown partition is still an error.
    async fn apply_listed_seeks<T: AsRef<str>>(
        &mut self,
        queries: &[(T, i32, i64)],
        values: &[(i64, i64, i32)],
    ) -> Result<()> {
        let count = queries.len().min(values.len());
        if count == 0 {
            return Ok(());
        }
        self.ensure_cursor_index().await;
        let mut aborted = false;
        let mut walked = 0usize;
        let mut dropping: Vec<(Arc<str>, i32)> = Vec::new();
        for index in 0..count {
            let Some((topic, partition, _)) = queries.get(index) else {
                break;
            };
            let Some((offset, _, _)) = values.get(index) else {
                break;
            };
            require_partition(*partition)?;
            require_fetch_offset(*offset)?;
            if !aborted {
                self.abort_inflight_fetches();
                aborted = true;
            }
            let name = topic.as_ref();
            let Some(slot) = self.cursor_slot(name, *partition) else {
                let error = reject_java_no_current_assignment(name, *partition);
                self.drop_seek_batch(&mut dropping).await;
                return Err(error);
            };
            let matches = self
                .assigned
                .get(slot)
                .is_some_and(|(assigned_name, part, _)| {
                    assigned_name.as_ref() == name && *part == *partition
                });
            if !matches {
                let error = reject_java_no_current_assignment(name, *partition);
                self.drop_seek_batch(&mut dropping).await;
                return Err(error);
            }
            if let Some(entry) = self.assigned.get_mut(slot) {
                entry.2 = *offset;
            }
            if let Some(epoch) = self.fetched_epochs.get_mut(slot) {
                *epoch = crate::RecordBatch::NO_PARTITION_LEADER_EPOCH;
            }
            if let Some((assigned_name, _, _)) = self.assigned.get(slot) {
                dropping.push((Arc::clone(assigned_name), *partition));
            }
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                self.drop_seek_batch(&mut dropping).await;
                tokio::task::yield_now().await;
            }
        }
        self.drop_seek_batch(&mut dropping).await;
        Ok(())
    }

    /// Drop queued records for one slice of seeks.
    async fn drop_seek_batch(&mut self, batch: &mut Vec<(Arc<str>, i32)>) {
        if batch.is_empty() {
            return;
        }
        let pairs: Vec<(&str, i32)> = batch
            .iter()
            .map(|(topic, partition)| (topic.as_ref(), *partition))
            .collect();
        self.drop_pending_many(&pairs).await;
        batch.clear();
    }

    /// Seek every assigned partition to the log start (`ListOffsets` earliest).
    pub async fn seek_to_beginning(&mut self) -> Result<()> {
        self.seek_assigned(crate::EARLIEST_TIMESTAMP).await
    }

    /// Seek these assigned partitions to the log start (Java `seekToBeginning`).
    pub async fn seek_to_beginning_of(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<()> {
        self.seek_partitions(crate::EARLIEST_TIMESTAMP, partitions)
            .await
    }

    /// Seek every assigned partition to the high watermark (`ListOffsets` latest).
    pub async fn seek_to_end(&mut self) -> Result<()> {
        self.seek_assigned(crate::LATEST_TIMESTAMP).await
    }

    /// Seek these assigned partitions to the high watermark (Java `seekToEnd`).
    pub async fn seek_to_end_of(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<()> {
        self.seek_partitions(crate::LATEST_TIMESTAMP, partitions)
            .await
    }

    async fn seek_assigned(&mut self, timestamp: i64) -> Result<()> {
        require_unique_offset_partitions_cooperative(
            self.assigned
                .iter()
                .map(|(topic, partition, _)| (topic.as_ref(), *partition)),
        )
        .await?;
        // The in-flight fetch still carries the pre-seek offset. Abort only
        // schedules cancellation, so wait until that read has left the runtime
        // before ListOffsets uses the leader socket.
        self.finish_inflight_fetches(self.cfg.request_timeout).await;
        let deadline = offset_lookup_deadline(self.cfg.request_timeout)?;
        let queries: Vec<(Arc<str>, i32, i64)> = self
            .assigned
            .iter()
            .map(|(topic, partition, _)| (Arc::clone(topic), *partition, timestamp))
            .collect();
        let listed = self.list_offset_queries(&queries, deadline).await;
        self.apply_listed_seeks(&queries, &listed.values).await?;
        match listed.error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn seek_partitions(
        &mut self,
        timestamp: i64,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<()> {
        let listed: Vec<(String, i32)> = partitions
            .into_iter()
            .map(|p| {
                let tp = p.into();
                (tp.topic, tp.partition)
            })
            .collect();
        self.seek_listed(timestamp, listed).await
    }

    async fn seek_listed(&mut self, timestamp: i64, partitions: Vec<(String, i32)>) -> Result<()> {
        require_unique_offset_partitions_cooperative(
            partitions
                .iter()
                .map(|(topic, partition)| (topic.as_str(), *partition)),
        )
        .await?;
        // Same as `seek_assigned`: a blocked fetch must stop before ListOffsets.
        self.finish_inflight_fetches(self.cfg.request_timeout).await;
        let deadline = offset_lookup_deadline(self.cfg.request_timeout)?;
        let queries: Vec<(String, i32, i64)> = partitions
            .into_iter()
            .map(|(topic, partition)| (topic, partition, timestamp))
            .collect();
        let listed = self.list_offset_queries(&queries, deadline).await;
        self.apply_listed_seeks(&queries, &listed.values).await?;
        match listed.error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Partition metadata for `topic` (Java `partitionsFor`: leader, replicas, ISR, offline replicas, leader epoch).
    ///
    /// Waits up to [`ConsumerConfig::request_timeout`]. For a one-shot
    /// timeout, use [`Self::partitions_for_timeout`].
    pub async fn partitions_for(&mut self, topic: impl Into<String>) -> Result<Vec<PartitionInfo>> {
        let timeout = self.cfg.request_timeout;
        self.partitions_for_timeout(topic, timeout).await
    }

    /// [`Self::partitions_for`] with a one-shot timeout (Java `partitionsFor(String, Duration)`).
    ///
    /// A topic still inside [`ConsumerConfig::metadata_max_age`] is returned
    /// from the cached image. A zero max age always asks the broker.
    pub async fn partitions_for_timeout(
        &mut self,
        topic: impl Into<String>,
        timeout: Duration,
    ) -> Result<Vec<PartitionInfo>> {
        let topic = topic.into();
        self.reject_pending_wakeup()?;
        Topic::validate(&topic)?;
        if !self.cached_partition_metadata(&topic) {
            self.refresh_metadata_timeout(Some(std::slice::from_ref(&topic)), timeout)
                .await?;
        }
        let infos = self.partition_infos(Some(topic.as_str())).await?;
        if infos.is_empty() {
            return Err(Error::UnknownTopic(topic));
        }
        Ok(infos)
    }

    /// True when the metadata image still has a usable copy of `topic` and
    /// that copy is inside `metadata_max_age`.
    fn cached_partition_metadata(&self, topic: &str) -> bool {
        if !self.topic_metadata_fresh(topic) {
            return false;
        }
        self.metadata.as_ref().is_some_and(|metadata| {
            metadata.topics.iter().any(|item| {
                item.name.as_deref() == Some(topic)
                    && item.error_code == 0
                    && !item.partitions.is_empty()
            })
        })
    }

    /// Cluster Metadata for every topic (Java `listTopics`).
    ///
    /// A full listing still inside [`ConsumerConfig::metadata_max_age`] is
    /// reused. Waits up to [`ConsumerConfig::request_timeout`]. For a one-shot
    /// timeout, use [`Self::list_topics_timeout`].
    pub async fn list_topics(&mut self) -> Result<Vec<PartitionInfo>> {
        let timeout = self.cfg.request_timeout;
        self.list_topics_timeout(timeout).await
    }

    /// [`Self::list_topics`] with a one-shot timeout (Java `listTopics(Duration)`).
    pub async fn list_topics_timeout(&mut self, timeout: Duration) -> Result<Vec<PartitionInfo>> {
        self.reject_pending_wakeup()?;
        let fresh = self.full_metadata_at.is_some_and(|at| {
            !self.cfg.metadata_max_age.is_zero() && at.elapsed() < self.cfg.metadata_max_age
        });
        if !fresh {
            self.refresh_metadata_timeout(None, timeout).await?;
        }
        self.partition_infos(None).await
    }

    #[expect(
        clippy::manual_async_fn,
        reason = "The explicit Send future avoids lifetime inference failures"
    )]
    fn partition_infos<'a>(
        &'a self,
        only: Option<&'a str>,
    ) -> impl std::future::Future<Output = Result<Vec<PartitionInfo>>> + Send + 'a {
        async move {
            match &self.metadata {
                Some(md) => partition_infos_from_cooperative(md, only).await,
                None => Ok(Vec::new()),
            }
        }
    }

    /// Log-start offset for each partition (`ListOffsets` earliest).
    ///
    /// Waits up to [`ConsumerConfig::request_timeout`]. For a one-shot
    /// timeout, use [`Self::beginning_offsets_timeout`].
    pub async fn beginning_offsets(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<Vec<(TopicPartition, i64)>> {
        let timeout = self.cfg.request_timeout;
        self.beginning_offsets_timeout(partitions, timeout).await
    }

    /// [`Self::beginning_offsets`] with a one-shot timeout
    /// (Java `beginningOffsets(Collection, Duration)`).
    pub async fn beginning_offsets_timeout(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
        timeout: Duration,
    ) -> Result<Vec<(TopicPartition, i64)>> {
        self.offsets_at(partitions, crate::EARLIEST_TIMESTAMP, timeout)
            .await
    }

    /// High-watermark offset for each partition (`ListOffsets` latest).
    ///
    /// Waits up to [`ConsumerConfig::request_timeout`]. For a one-shot
    /// timeout, use [`Self::end_offsets_timeout`].
    pub async fn end_offsets(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<Vec<(TopicPartition, i64)>> {
        let timeout = self.cfg.request_timeout;
        self.end_offsets_timeout(partitions, timeout).await
    }

    /// [`Self::end_offsets`] with a one-shot timeout
    /// (Java `endOffsets(Collection, Duration)`).
    pub async fn end_offsets_timeout(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
        timeout: Duration,
    ) -> Result<Vec<(TopicPartition, i64)>> {
        self.offsets_at(partitions, crate::LATEST_TIMESTAMP, timeout)
            .await
    }

    /// High watermark minus the delivered position (Java `currentLag`).
    ///
    /// Buffered records still count as lag. A position past the high
    /// watermark reports `0`. `None` when the high watermark is unknown
    /// (`-1`). An unassigned partition is Java `IllegalStateException`
    /// (`No current assignment for partition`).
    pub async fn current_lag(
        &mut self,
        partition: impl Into<TopicPartition>,
    ) -> Result<Option<i64>> {
        let timeout = self.cfg.request_timeout;
        self.current_lag_timeout(partition, timeout).await
    }

    /// [`Self::current_lag`] with a one-shot timeout for the ListOffsets RPC.
    ///
    /// An unassigned partition is the same Java `IllegalStateException` as
    /// [`Self::current_lag`].
    pub async fn current_lag_timeout(
        &mut self,
        partition: impl Into<TopicPartition>,
        timeout: Duration,
    ) -> Result<Option<i64>> {
        let tp = partition.into();
        let fetch_cursor = self
            .assigned_offset(&tp.topic, tp.partition)
            .ok_or_else(|| reject_java_no_current_assignment(&tp.topic, tp.partition))?;
        let pos = self.delivered_position(&tp.topic, tp.partition, fetch_cursor);
        let hw = self
            .list_offset_at(&tp.topic, tp.partition, crate::LATEST_TIMESTAMP, timeout)
            .await?
            .0;
        Ok(partition_lag(hw, pos))
    }

    /// First offset at or after each timestamp (Java `offsetsForTimes`).
    ///
    /// A negative timestamp is Java `IllegalArgumentException`
    /// (`The target time cannot be negative`). Use [`Self::beginning_offsets`]
    /// / [`Self::end_offsets`] (or [`Self::list_offsets`] with
    /// [`crate::EARLIEST_TIMESTAMP`] / [`crate::LATEST_TIMESTAMP`]) for
    /// those sentinels. Partitions with no matching record return `None`.
    /// [`OffsetAndTimestamp::leader_epoch`] is Java `getLeaderEpoch`.
    /// Waits up to [`ConsumerConfig::request_timeout`]. For a one-shot
    /// timeout, use [`Self::offsets_for_times_timeout`].
    pub async fn offsets_for_times(
        &mut self,
        queries: impl IntoIterator<Item = (impl Into<TopicPartition>, i64)>,
    ) -> Result<Vec<(TopicPartition, Option<OffsetAndTimestamp>)>> {
        let timeout = self.cfg.request_timeout;
        self.offsets_for_times_timeout(queries, timeout).await
    }

    /// [`Self::offsets_for_times`] with a one-shot timeout
    /// (Java `offsetsForTimes(Map, Duration)`).
    pub async fn offsets_for_times_timeout(
        &mut self,
        queries: impl IntoIterator<Item = (impl Into<TopicPartition>, i64)>,
        timeout: Duration,
    ) -> Result<Vec<(TopicPartition, Option<OffsetAndTimestamp>)>> {
        let queries: Vec<(TopicPartition, i64)> = queries
            .into_iter()
            .map(|(tp, timestamp)| (tp.into(), timestamp))
            .collect();
        for (tp, timestamp) in &queries {
            if *timestamp < 0 {
                return Err(Error::protocol(format!(
                    "The target time for partition {tp} is {timestamp}. The target time cannot be negative."
                )));
            }
        }
        require_unique_offset_partitions_cooperative(
            queries
                .iter()
                .map(|(tp, _)| (tp.topic.as_str(), tp.partition)),
        )
        .await?;
        let deadline = offset_lookup_deadline(timeout)?;
        let looked: Vec<(&str, i32, i64)> = queries
            .iter()
            .map(|(tp, timestamp)| (tp.topic.as_str(), tp.partition, *timestamp))
            .collect();
        let listed = self.list_offset_queries(&looked, deadline).await;
        if let Some(error) = listed.error {
            return Err(error);
        }
        let mut out = Vec::new();
        for ((tp, _), (offset, ts, epoch)) in queries.into_iter().zip(listed.values) {
            let found = if offset < 0 {
                None
            } else {
                Some(OffsetAndTimestamp {
                    offset,
                    timestamp: ts,
                    leader_epoch: (epoch >= 0).then_some(epoch),
                })
            };
            out.push((tp, found));
        }
        Ok(out)
    }

    async fn offsets_at(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
        timestamp: i64,
        timeout: Duration,
    ) -> Result<Vec<(TopicPartition, i64)>> {
        let partitions: Vec<TopicPartition> = partitions.into_iter().map(Into::into).collect();
        require_unique_offset_partitions_cooperative(partitions.iter().map(topic_partition_ref))
            .await?;
        let deadline = offset_lookup_deadline(timeout)?;
        let queries: Vec<(&str, i32, i64)> = partitions
            .iter()
            .map(|tp| (tp.topic.as_str(), tp.partition, timestamp))
            .collect();
        let listed = self.list_offset_queries(&queries, deadline).await;
        if let Some(error) = listed.error {
            return Err(error);
        }
        Ok(partitions
            .into_iter()
            .zip(listed.values)
            .map(|(tp, (offset, _, _))| (tp, offset))
            .collect())
    }

    fn drop_pending_for(&mut self, topic: &str, partition: i32) {
        self.buffered_bytes = self
            .buffered_bytes
            .saturating_sub(self.pending.drop_for(topic, partition));
        self.drop_retained_for(topic, partition);
        let _state = self.aborted.remove(topic, partition);
    }

    async fn drop_pending_for_cooperative(&mut self, topic: &str, partition: i32) {
        self.drop_pending_many(&[(topic, partition)]).await;
    }

    async fn drop_pending_partitions(&mut self, topic: &str, parts: &mut Vec<i32>) {
        if parts.is_empty() {
            return;
        }
        let pairs: Vec<(&str, i32)> = parts
            .drain(..)
            .map(|partition| (topic, partition))
            .collect();
        self.drop_pending_many(&pairs).await;
    }

    async fn drop_pending_many(&mut self, parts: &[(&str, i32)]) {
        self.pending
            .drop_partitions(parts, &mut self.buffered_bytes)
            .await;
        for &(topic, partition) in parts {
            self.drop_retained_for(topic, partition);
            let _state = self.aborted.remove(topic, partition);
        }
    }

    async fn extend_assigned_rows<V: Copy>(
        map: &mut PartitionMap<V>,
        assigned: &[(Arc<str>, i32, i64)],
        value_of: fn(i64) -> V,
    ) {
        let mut walked = 0usize;
        for (topic, partition, offset) in assigned {
            let _previous = map.insert_shared(topic, *partition, value_of(*offset));
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
    }

    fn drop_retained_for(&mut self, topic: &str, partition: i32) {
        let Some(held) = self.retained.remove(topic, partition) else {
            return;
        };
        for batch in held.batches {
            self.retained_bytes = self.retained_bytes.saturating_sub(batch.framed_len());
        }
    }

    // After draining ready records, only paused ones can hold the budget.
    // Skip a repeat decode only when there is no other retained queue to visit.
    fn retained_batch_blocked(&self) -> bool {
        if self.retained.topics.len() != 1 || self.cursor_index.is_none() {
            return false;
        }
        let Some((topic, parts)) = self.retained.topics.iter().next() else {
            return false;
        };
        if parts.len() != 1 {
            return false;
        }
        let Some((&partition, held)) = parts.iter().next() else {
            return false;
        };
        let HeldReplay::Waiting { cursor, bytes } = held.replay else {
            return false;
        };
        self.buffered_bytes.saturating_add(bytes) > self.cfg.buffer_memory
            && !self.paused.contains(topic, partition)
            && self.assigned_offset(topic, partition) == Some(cursor)
    }

    /// Keep framed batches so a later poll can decode them without another fetch.
    ///
    /// `buffer_memory == 0` keeps every batch. Otherwise retained framed bytes
    /// stay within `max(buffer_memory, max_bytes)`, except one batch may be
    /// kept when the partition has nothing held yet so that batch is not
    /// downloaded again. Decoded payload remains under `buffer_memory`.
    fn retain_held(
        &mut self,
        topic: &str,
        part: &crate::protocol::fetch::FetchedPartition,
        batches: impl IntoIterator<Item = EncodedBatch>,
        replay: HeldReplay,
    ) {
        let partition = part.partition;
        let mut incoming = batches.into_iter();
        let Some(first) = incoming.next() else {
            return;
        };
        if self.retained.get(topic, partition).is_none() {
            let _previous = self.retained.insert(
                topic,
                partition,
                HeldFetch {
                    replay,
                    log_start_offset: part.log_start_offset,
                    high_watermark: part.high_watermark,
                    last_stable_offset: part.last_stable_offset,
                    batches: VecDeque::new(),
                },
            );
        }
        let Some(held) = self.retained.get_mut(topic, partition) else {
            return;
        };
        // Appending to an existing queue can change its visibility boundary.
        if !held.batches.is_empty() && matches!(held.replay, HeldReplay::Waiting { .. }) {
            held.replay = HeldReplay::Whole;
        }
        held.log_start_offset = part.log_start_offset;
        held.high_watermark = part.high_watermark;
        held.last_stable_offset = part.last_stable_offset;
        // Decoded records stay within buffer_memory. Framed batches already
        // fetched are kept up to the larger of that budget and max_bytes,
        // which is the response the broker was asked to send.
        let cap = if self.cfg.buffer_memory == 0 {
            0
        } else {
            self.cfg
                .buffer_memory
                .max(usize::try_from(self.cfg.max_bytes.max(0)).unwrap_or(usize::MAX))
        };
        for batch in std::iter::once(first).chain(incoming) {
            let size = batch.framed_len();
            let fits = cap == 0 || self.retained_bytes.saturating_add(size) <= cap;
            if !fits && !held.batches.is_empty() {
                break;
            }
            self.retained_bytes = self.retained_bytes.saturating_add(size);
            held.batches.push_back(batch);
            if !fits {
                break;
            }
        }
        let empty = held.batches.is_empty();
        if empty {
            self.drop_retained_for(topic, partition);
        }
    }

    /// Move unpaused held batches into a fetch body. Paused partitions stay held.
    fn detach_unpaused_retained(&mut self) -> Option<FetchBody> {
        if self.retained.is_empty() {
            return None;
        }
        let mut drained = std::mem::replace(&mut self.retained, PartitionMap::new());
        let mut topics = Vec::new();
        let mut all_batches = SlotList::with_capacity(drained.topics.len());
        let mut parked = Vec::new();
        for (topic, partitions) in drained.topics.drain() {
            if partitions
                .keys()
                .all(|partition| self.paused.contains(&topic, *partition))
            {
                parked.push((topic, partitions));
                continue;
            }
            let mut parts = Vec::new();
            let mut topic_batches = SlotList::with_capacity(partitions.len());
            let mut keep = HashMap::new();
            for (partition, mut held) in partitions {
                if self.paused.contains(&topic, partition) {
                    let _ = keep.insert(partition, held);
                    continue;
                }
                if held.batches.is_empty() {
                    continue;
                }
                let mut take = held.batches.len();
                if let HeldReplay::Window(window) = &mut held.replay {
                    if self.cursor_at(&topic, partition) != Some(window.next_offset) {
                        // A previous poll was cancelled before its cursor moved.
                        // Refetch at the last applied offset, including that window.
                        for batch in held.batches {
                            self.retained_bytes =
                                self.retained_bytes.saturating_sub(batch.framed_len());
                        }
                        continue;
                    }
                    if self.assigned.len() == 1 {
                        let mut count = 0usize;
                        for (index, batch) in held.batches.iter().enumerate() {
                            count = count.saturating_add(batch.declared_count());
                            if count >= window.records {
                                take = index.saturating_add(1);
                                if let Some(end) = batch.header_exclusive_end() {
                                    window.next_offset = end;
                                }
                                break;
                            }
                        }
                    }
                }
                let mut part =
                    crate::protocol::fetch::FetchedPartition::partition_response(partition, 0);
                part.log_start_offset = held.log_start_offset;
                part.high_watermark = held.high_watermark;
                part.last_stable_offset = held.last_stable_offset;
                parts.push(part);
                let batches = held
                    .batches
                    .drain(..take)
                    .inspect(|batch| {
                        self.retained_bytes =
                            self.retained_bytes.saturating_sub(batch.framed_len());
                    })
                    .collect();
                topic_batches.push(batches);
                if !held.batches.is_empty() {
                    let _ = keep.insert(partition, held);
                }
            }
            if !parts.is_empty() {
                topics.push(crate::protocol::fetch::FetchedTopic {
                    topic: topic.as_str().to_owned(),
                    topic_id: [0; 16],
                    partitions: parts,
                });
                all_batches.push(topic_batches);
            }
            if !keep.is_empty() {
                parked.push((topic, keep));
            }
        }
        self.retained.restore_drained(drained, parked);
        if topics.is_empty() {
            None
        } else {
            Some(FetchBody {
                topics,
                batches: all_batches,
                endpoints: Vec::new(),
                metadata: DecodeMetadataBudget::with_limit(self.cfg.fetch_metadata_max_bytes),
            })
        }
    }

    async fn take_ready(&mut self) -> Option<Vec<FetchedRecord>> {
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

    fn take_replies(&mut self, hint: usize) -> Vec<FetchReply> {
        take_spare(&mut self.spare_replies, hint)
    }

    fn park_replies(&mut self, replies: Vec<FetchReply>) {
        park_spare(&mut self.spare_replies, replies);
    }

    fn take_decoded(&mut self, hint: usize) -> Vec<DecodedFetchReply> {
        take_spare(&mut self.spare_decoded, hint)
    }

    fn park_decoded(&mut self, replies: Vec<DecodedFetchReply>) {
        park_spare(&mut self.spare_decoded, replies);
    }

    fn take_leaders(&mut self, hint: usize) -> Vec<i32> {
        take_spare(&mut self.spare_leaders, hint)
    }

    fn park_leaders(&mut self, nodes: Vec<i32>) {
        park_spare(&mut self.spare_leaders, nodes);
    }

    fn take_connected(&mut self, hint: usize) -> Vec<i32> {
        take_spare(&mut self.spare_connected, hint)
    }

    fn park_connected(&mut self, nodes: Vec<i32>) {
        park_spare(&mut self.spare_connected, nodes);
    }

    async fn finish_fetch(
        &mut self,
        mut recs: Vec<FetchedRecord>,
        out_bytes: usize,
    ) -> Vec<FetchedRecord> {
        note_fetch_records(&mut self.last_fetch_records, recs.len());
        if self.pending.is_empty()
            && self.paused.is_empty()
            && self
                .cfg
                .max_poll_records
                .is_none_or(|cap| recs.len() <= cap)
        {
            return recs;
        }
        // Applying the fetch already counted keys, values and headers, including
        // adjustments for records discarded during epoch recovery.
        self.buffered_bytes = self.buffered_bytes.saturating_add(out_bytes);
        let emptied = if self.assigned.len() == 1 && self.pending.adopt_single_partition(&mut recs)
        {
            recs
        } else {
            self.pending.extend_reusing(recs).await
        };
        self.park_fetch_records(emptied);
        self.drain_pending().await
    }

    fn take_fetch_records(&mut self) -> Vec<FetchedRecord> {
        let mut records = std::mem::take(&mut self.spare_fetch_records);
        records.clear();
        records
    }

    fn park_fetch_records(&mut self, records: Vec<FetchedRecord>) {
        if records.capacity() > self.spare_fetch_records.capacity() {
            self.spare_fetch_records = records;
        }
    }

    async fn drain_pending(&mut self) -> Vec<FetchedRecord> {
        let cap = self.cfg.max_poll_records.unwrap_or(usize::MAX);
        self.pending
            .drain(
                &self.paused,
                cap,
                &mut self.buffered_bytes,
                &mut self.fetch_return_totals,
            )
            .await
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FetchRetry {
    None,
    /// Preferred replica (KIP-392), applied CurrentLeader, or DivergingEpoch
    /// seek. Retry Fetch immediately without Metadata.
    Redirect,
    /// Retriable broker / IO error. Wait `retry.backoff.ms`.
    Backoff,
    /// Reset a session within the request budget, keeping its healthy socket.
    Session,
}

impl FetchRetry {
    fn should_retry(self) -> bool {
        self != Self::None
    }

    fn needs_backoff(self) -> bool {
        matches!(self, Self::Backoff | Self::Session)
    }

    fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::Backoff, _) | (_, Self::Backoff) => Self::Backoff,
            (Self::Session, _) | (_, Self::Session) => Self::Session,
            (Self::Redirect, _) | (_, Self::Redirect) => Self::Redirect,
            (Self::None, Self::None) => Self::None,
        }
    }
}

fn is_abort_marker(batch: &crate::protocol::records::RecordBatch) -> bool {
    if !batch.is_control_batch() {
        return false;
    }
    batch
        .records
        .first()
        .and_then(|r| r.key.as_ref())
        .is_some_and(|k| {
            crate::protocol::records::ControlRecordType::parse(k)
                .is_ok_and(|t| t == crate::protocol::records::ControlRecordType::Abort)
        })
}

fn fetch_topics<'a, K: std::borrow::Borrow<str> + std::hash::Hash + Eq>(
    by_topic: &'a HashMap<Arc<str>, Vec<FetchPartition>>,
    overrides: &HashMap<Arc<str>, [u8; 16]>,
    known_ids: &HashMap<K, [u8; 16]>,
) -> PlannedList<'a> {
    if by_topic.len() == 1 {
        if let Some((topic, partitions)) = by_topic.iter().next() {
            return PlannedList::One([planned_fetch(topic, partitions, overrides, known_ids)]);
        }
    }
    PlannedList::Many(
        by_topic
            .iter()
            .map(|(topic, partitions)| planned_fetch(topic, partitions, overrides, known_ids))
            .collect(),
    )
}

/// Next fetch offset when `position` sits past the epoch end.
///
/// [`crate::protocol::epoch::EpochEndOffset::UNDEFINED_EPOCH_OFFSET`] is not a
/// log position. A successful lookup with that sentinel must not rewind.
/// Java `SubscriptionState.partitionLag`: unknown watermark is empty, and a
/// position past the high watermark is zero rather than negative.
/// A successful Fetch whose position is past the high watermark was truncated
/// without an out-of-range error. The high watermark itself is still readable.
fn position_past_high_watermark(position: i64, high_watermark: i64) -> bool {
    high_watermark >= 0 && position > high_watermark
}

/// The requested offset was deleted when it is below a known log start.
fn position_before_log_start(position: i64, log_start: i64) -> bool {
    log_start >= 0 && position < log_start
}

/// A log start past the high watermark cannot be used to reset a fetch.
fn log_boundary_conflict(log_start: i64, high_watermark: i64) -> bool {
    log_start >= 0 && high_watermark >= 0 && log_start > high_watermark
}

/// A record is visible when it is strictly below a known high watermark.
fn record_is_visible(offset: i64, high_watermark: i64) -> bool {
    high_watermark < 0 || offset < high_watermark
}

/// A record remains in the log when it is at or after a known log start.
fn record_is_retained(offset: i64, log_start: i64) -> bool {
    log_start < 0 || offset >= log_start
}

/// Offset after `offset`. [`i64::MAX`] has no exclusive end.
fn exclusive_fetch_offset(offset: i64) -> Option<i64> {
    offset.checked_add(1)
}

/// Fetch cursor after a batch.
///
/// The end is the later of the last record's exclusive offset and the
/// header's exclusive end (`baseOffset + lastOffsetDelta + 1`). Compaction
/// keeps that header end after it deletes the tail, so a cursor that stopped
/// on the last remaining record would fetch the same batch again. A header
/// end that does not fit must not fail the fetch when the last record still
/// has an end.
fn fetch_end_after(header_end: Option<i64>, last_record: Option<i64>) -> Result<i64> {
    let from_record = match last_record {
        Some(offset) => Some(
            exclusive_fetch_offset(offset)
                .ok_or_else(|| Error::protocol("fetch cursor overflow"))?,
        ),
        None => None,
    };
    match (from_record, header_end) {
        (Some(record_end), Some(header_end)) => Ok(record_end.max(header_end)),
        (Some(record_end), None) => Ok(record_end),
        (None, Some(header_end)) => Ok(header_end),
        (None, None) => Err(Error::protocol("fetch cursor overflow")),
    }
}

/// Fetch cursor after a decoded batch that has no header `lastOffsetDelta`.
///
/// The count end stands in for that header. The live fetch path reads the
/// header end from the framed batch instead.
#[cfg(test)]
fn batch_fetch_end(batch: &crate::RecordBatch) -> Result<i64> {
    let count_end = i64::try_from(batch.records.len())
        .ok()
        .and_then(|count| batch.base_offset.checked_add(count));
    fetch_end_after(count_end, batch.records.last().map(|record| record.offset))
}

type FetchTotals = HashMap<Arc<str>, (u64, u64)>;
const RETURNED_TOTALS_YIELD_INTERVAL: usize = 1024;

/// Reset staged counts without discarding the topic keys.
fn reset_fetch_totals(totals: &mut FetchTotals) {
    for value in totals.values_mut() {
        *value = (0, 0);
    }
}

/// Record per-topic fetch totals when they match `record_count`.
///
/// The walk pauses every 1,024 topics. Without that pause, noting
/// 500,000 returned totals held the caller for 9,742 milliseconds.
///
/// Matching totals keep each topic key and reset the counts, so the next poll
/// updates the same map entry. An empty poll keeps every key. A poll that
/// returned records drops topics that contributed nothing. A mismatch zeros
/// the counts and returns none; the caller sums the returned records instead.
async fn note_returned_totals(
    totals: &mut FetchTotals,
    metrics: &mut HashMap<Arc<str>, crate::metrics::FetchTopicTracker>,
    record_count: usize,
    elapsed: Duration,
) -> Option<u64> {
    let mut staged_records = 0u64;
    let mut staged_bytes = 0u64;
    let mut walked = 0usize;
    for (count, topic_bytes) in totals.values() {
        staged_records = staged_records.saturating_add(*count);
        staged_bytes = staged_bytes.saturating_add(*topic_bytes);
        pause_returned_totals(&mut walked).await;
    }
    if staged_records != u64::try_from(record_count).unwrap_or(u64::MAX) {
        zero_fetch_totals(totals).await;
        return None;
    }
    let mut fresh = Vec::new();
    walked = 0;
    for (topic, (count, topic_bytes)) in totals.iter() {
        if *count != 0 {
            if let Some(tracker) = metrics.get_mut(topic.as_ref()) {
                tracker.note_fetched(*count, *topic_bytes, elapsed);
            } else {
                fresh.push((Arc::clone(topic), *count, *topic_bytes));
            }
        }
        pause_returned_totals(&mut walked).await;
    }
    walked = 0;
    for (topic, count, topic_bytes) in fresh {
        let tracker = crate::metrics::FetchTopicTracker::new();
        tracker.note_fetched(count, topic_bytes, elapsed);
        let _ = metrics.insert(topic, tracker);
        pause_returned_totals(&mut walked).await;
    }
    if staged_records == 0 {
        return Some(staged_bytes);
    }
    // retain scans capacity, including empty buckets. Reuse small tables
    // only when the old cleanup loop could not reach a cooperative yield.
    if totals.capacity() < RETURNED_TOTALS_YIELD_INTERVAL {
        totals.retain(|_, value| std::mem::take(value).0 != 0);
        return Some(staged_bytes);
    }
    let pending = std::mem::take(totals);
    walked = 0;
    for (topic, value) in pending {
        if value.0 > 0 {
            let _ = totals.insert(topic, (0, 0));
        }
        pause_returned_totals(&mut walked).await;
    }
    Some(staged_bytes)
}

async fn pause_returned_totals(walked: &mut usize) {
    *walked = walked.saturating_add(1);
    if *walked == RETURNED_TOTALS_YIELD_INTERVAL {
        *walked = 0;
        tokio::task::yield_now().await;
    }
}

async fn zero_fetch_totals(totals: &mut FetchTotals) {
    let mut walked = 0usize;
    for value in totals.values_mut() {
        *value = (0, 0);
        pause_returned_totals(&mut walked).await;
    }
}

#[tokio::test]
async fn fetch_totals_keep_their_buckets() {
    // A fresh map with just the live keys would lose this reserved capacity.
    let mut totals = HashMap::with_capacity(64);
    let _ = totals.insert(Arc::from("idle"), (0, 0));
    let orders: Arc<str> = Arc::from("orders");
    let payments: Arc<str> = Arc::from("payments");
    let _ = totals.insert(Arc::clone(&orders), (2, 8));
    let _ = totals.insert(Arc::clone(&payments), (1, 4));
    let capacity = totals.capacity();
    let orders_key = totals
        .get_key_value(orders.as_ref())
        .map(|(key, _)| Arc::clone(key));
    let mut metrics = HashMap::new();
    let bytes = note_returned_totals(&mut totals, &mut metrics, 3, Duration::from_millis(1)).await;
    assert_eq!(bytes, Some(12));
    assert!(!totals.contains_key("idle"));
    assert!(!metrics.contains_key("idle"));
    assert!(totals.capacity() >= capacity);
    assert_eq!(totals.get(orders.as_ref()), Some(&(0, 0)));
    assert_eq!(totals.get(payments.as_ref()), Some(&(0, 0)));
    assert!(orders_key.is_some_and(|key| totals
        .get_key_value(orders.as_ref())
        .is_some_and(|(kept, _)| Arc::ptr_eq(&key, kept))));
    assert_eq!(
        metrics
            .get(orders.as_ref())
            .map(|tracker| tracker.snapshot(String::new()).records_fetched),
        Some(2)
    );
    let kept = totals.capacity();
    let bytes = note_returned_totals(&mut totals, &mut metrics, 0, Duration::from_millis(1)).await;
    assert_eq!(bytes, Some(0));
    assert_eq!(totals.get(orders.as_ref()), Some(&(0, 0)));
    assert_eq!(totals.get(payments.as_ref()), Some(&(0, 0)));
    assert!(totals.capacity() >= kept);
    let bytes = note_returned_totals(&mut totals, &mut metrics, 1, Duration::from_millis(1)).await;
    assert_eq!(bytes, None);
    assert_eq!(totals.get(orders.as_ref()), Some(&(0, 0)));
    assert!(totals.capacity() >= kept);
}

#[test]
fn a_fetch_reply_list_keeps_its_capacity() {
    let mut spare = Vec::new();
    let mut taken = take_spare(&mut spare, 1);
    taken.push(FetchReply {
        node: 1,
        version: 4,
        received_at: Instant::now(),
        body: Ok(Bytes::new()),
    });
    let capacity = taken.capacity();
    assert!(capacity > 0);
    park_spare(&mut spare, taken);
    assert!(spare.capacity() >= capacity);
    let again = take_spare(&mut spare, 1);
    assert!(again.capacity() >= capacity);
    assert!(again.is_empty());
    assert!(spare.is_empty());
}

#[test]
fn an_empty_fetch_does_not_allocate_a_record_buffer() {
    let mut out = Vec::new();
    let mut metadata = fetch_metadata_budget();
    reserve_fetch_records(&mut out, 0, false, 4, &mut metadata).unwrap();
    assert_eq!(out.capacity(), 0);
    assert!(out.is_empty());
    reserve_fetch_records(&mut out, 3, true, 4, &mut metadata).unwrap();
    assert!(out.capacity() >= 3);
    let mut compressed = Vec::new();
    reserve_fetch_records(&mut compressed, 0, true, 4, &mut metadata).unwrap();
    assert!(compressed.capacity() >= 4);
    assert!(compressed.is_empty());
}

#[test]
fn a_fetch_completion_map_keeps_its_buckets() {
    let mut slot = PartitionMap::new();
    let _ = slot.insert("orders", 0, ());
    let _ = slot.insert("payments", 1, ());
    let capacity = slot.topics.capacity();
    let mut completed = std::mem::replace(&mut slot, PartitionMap::new());
    completed.clear();
    assert!(completed.is_empty());
    assert!(completed.topics.capacity() >= capacity);
    let _ = completed.insert("orders", 0, ());
    let _ = completed.insert("payments", 3, ());
    assert!(completed.topics.capacity() >= capacity);
    slot = completed;
    assert!(slot.topics.capacity() >= capacity);
}

#[tokio::test]
async fn retained_topics_share_a_long_name() {
    let mut retained = PartitionMap::new();
    let long = TopicName::from("topic-name-longer-than-twenty-three");
    let TopicName::Heap(stored) = &long else {
        panic!("long topic");
    };
    let stored = Arc::as_ptr(stored);
    let held = || HeldFetch {
        replay: HeldReplay::Whole,
        log_start_offset: -1,
        high_watermark: -1,
        last_stable_offset: 1,
        batches: std::collections::VecDeque::new(),
    };
    let mut assigned = PartitionMap::new();
    for partition in [0, 1] {
        let _ = assigned.insert_owned(long.clone(), partition, ());
        let _ = retained.insert_owned(long.clone(), partition, held());
    }
    let mut bytes = 0;
    retain_held_topics(&mut retained, &mut bytes, &assigned).await;
    let groups = retained.topic_groups();
    let Some((topic, partitions)) = groups.first() else {
        panic!("missing topic");
    };
    let TopicName::Heap(shared) = topic else {
        panic!("long topic was copied");
    };
    assert_eq!(Arc::as_ptr(shared), stored);
    assert_eq!(partitions.len(), 2);
    assert_eq!(
        retained
            .get("topic-name-longer-than-twenty-three", 0)
            .map(|held| held.last_stable_offset),
        Some(1)
    );
    assert_eq!(
        retained
            .get("topic-name-longer-than-twenty-three", 1)
            .map(|held| held.last_stable_offset),
        Some(1)
    );
}

#[test]
fn shared_topic_inserts_keep_the_callers_allocation() {
    let long: Arc<str> = Arc::from("topic-name-longer-than-twenty-three");
    let stored = Arc::as_ptr(&long);
    let mut completed = PartitionMap::new();
    let _ = completed.insert_shared(&long, 0, ());
    let _ = completed.insert_shared(&long, 1, ());
    let mut preferred = PartitionMap::new();
    let _ = preferred.insert_shared(&long, 2, 7i32);
    assert_eq!(heap_topic_ptr(&completed), stored);
    assert_eq!(heap_topic_ptr(&preferred), stored);
    assert!(completed.contains(long.as_ref(), 0));
    assert!(completed.contains(long.as_ref(), 1));
    assert_eq!(preferred.get(long.as_ref(), 2).copied(), Some(7));
    let short: Arc<str> = Arc::from("orders");
    let _ = completed.insert_shared(&short, 0, ());
    let inline = completed
        .topics
        .keys()
        .find(|topic| topic.as_str() == "orders");
    assert!(matches!(inline, Some(TopicName::Inline(_, _))));
}

#[test]
fn an_assignment_keeps_the_cached_topic_name() {
    let topic: Arc<str> = Arc::from("topic-name-longer-than-twenty-three");
    let stored = Arc::as_ptr(&topic);
    let mut cached = HashMap::new();
    let _ = cached.insert(Arc::clone(&topic), [1u8; 16]);
    let assigned = assigned_topic_name(&cached, topic.as_ref());
    assert!(std::ptr::addr_eq(Arc::as_ptr(&assigned), stored));
    let missing = assigned_topic_name(&HashMap::<Arc<str>, [u8; 16]>::new(), "payments");
    assert_eq!(missing.as_ref(), "payments");
}

#[cfg(test)]
fn heap_topic_ptr<V>(map: &PartitionMap<V>) -> *const str {
    let topic = map
        .topics
        .keys()
        .find(|topic| topic.as_str().len() > 23)
        .expect("long topic");
    let TopicName::Heap(shared) = topic else {
        panic!("long topic was copied");
    };
    Arc::as_ptr(shared)
}

#[test]
fn retained_topics_keep_their_table_when_a_paused_partition_stays() {
    let mut retained = PartitionMap::new();
    let mut paused = PartitionMap::new();
    let _ = retained.insert("orders", 0, 1u8);
    let _ = retained.insert("orders", 1, 2u8);
    let _ = retained.insert("payments", 0, 3u8);
    let _ = paused.insert("orders", 1, ());
    let capacity = retained.topics.capacity();
    let mut drained = std::mem::replace(&mut retained, PartitionMap::new());
    let mut parked = Vec::new();
    let mut delivered = Vec::new();
    for (topic, partitions) in drained.topics.drain() {
        if partitions
            .keys()
            .all(|partition| paused.contains(&topic, *partition))
        {
            parked.push((topic, partitions));
            continue;
        }
        let mut keep = HashMap::new();
        for (partition, value) in partitions {
            if paused.contains(&topic, partition) {
                let _ = keep.insert(partition, value);
            } else {
                delivered.push((topic.as_str().to_owned(), partition, value));
            }
        }
        if !keep.is_empty() {
            parked.push((topic, keep));
        }
    }
    retained.restore_drained(drained, parked);
    assert_eq!(retained.get("orders", 1), Some(&2));
    assert!(retained.get("orders", 0).is_none());
    assert!(retained.get("payments", 0).is_none());
    assert_eq!(delivered.len(), 2);
    assert!(retained.topics.capacity() >= capacity);
}

/// Reserve a fetch buffer from the previous poll's record count.
fn parallel_fetch_target_seen(connected: &HashSet<i32>, tracked: &HashSet<i32>, node: i32) -> bool {
    connected.contains(&node) || tracked.contains(&node)
}

fn enqueue_missing_leaders(
    queue: &mut Vec<i32>,
    queued: &mut HashSet<i32>,
    connected: &HashSet<i32>,
    leaders: impl IntoIterator<Item = i32>,
) {
    for leader in leaders {
        if connected.contains(&leader) || !queued.insert(leader) {
            continue;
        }
        queue.push(leader);
    }
}

fn take_spare<T>(spare: &mut Vec<T>, hint: usize) -> Vec<T> {
    let mut out = std::mem::take(spare);
    out.clear();
    if out.capacity() < hint {
        out.reserve(hint);
    }
    out
}

fn park_spare<T>(spare: &mut Vec<T>, mut values: Vec<T>) {
    values.clear();
    if values.capacity() > spare.capacity() {
        *spare = values;
    }
}

/// Separate complete batches for later polls only after validating the entire
/// page. The ordinary decoder handles compacted, transactional and mixed data.
async fn checked_poll_tail(
    batches: &mut BatchList,
    window: usize,
    start: i64,
    visible_end: i64,
    buffer_memory: usize,
    part: &crate::protocol::fetch::FetchedPartition,
    metadata: &mut DecodeMetadataBudget,
) -> Option<(HeldFetch, usize)> {
    let BatchList::Many(frames) = batches else {
        return None;
    };
    let mut next = start;
    let mut prefix = None;
    let mut bytes = 0usize;
    let window_end = start.checked_add(i64::try_from(window).ok()?)?;
    for (i, batch) in frames.iter().enumerate() {
        // Single-record batches pay more to traverse the batch list twice
        // than they save on deferring record construction.
        if batch.declared_count() <= 1 && i.saturating_add(1) < frames.len() {
            return None;
        }
        bytes = bytes.checked_add(batch.framed_len())?;
        if buffer_memory > 0 && bytes > buffer_memory {
            return None;
        }
        next = batch.checked_plain_end(next, visible_end).await?;
        if prefix.is_none() && next >= window_end {
            prefix = Some((i.saturating_add(1), next, bytes));
        }
        if i % 1024 == 1023 {
            tokio::task::yield_now().await;
        }
    }
    let (count, next_offset, prefix_bytes) = prefix.filter(|(n, _, _)| *n < frames.len())?;
    // The prefix allocation and original frame vector coexist.
    let mut front = Vec::new();
    metadata.reserve(&mut front, count).ok()?;
    let mut tail = VecDeque::from(std::mem::take(frames));
    front.extend(tail.drain(..count));
    *frames = front;
    Some((
        HeldFetch {
            replay: HeldReplay::Window(PollWindow {
                records: window,
                next_offset,
            }),
            log_start_offset: part.log_start_offset,
            high_watermark: part.high_watermark,
            last_stable_offset: part.last_stable_offset,
            batches: tail,
        },
        bytes.saturating_sub(prefix_bytes),
    ))
}

/// Reserve a bounded initial hint; declared counts are controlled by the peer.
fn reserve_fetch_records(
    out: &mut Vec<FetchedRecord>,
    declared: usize,
    saw_batch: bool,
    previous: usize,
    metadata: &mut DecodeMetadataBudget,
) -> Result<()> {
    let hint = if declared > 0 {
        declared
    } else if saw_batch {
        previous
    } else {
        0
    };
    let additional = hint.min(previous.max(1024));
    let target = out
        .len()
        .saturating_add(additional)
        .min(metadata.remaining_slots::<FetchedRecord>());
    metadata.reserve(out, target)
}

fn grow_fetch_records(
    out: &mut Vec<FetchedRecord>,
    metadata: &mut DecodeMetadataBudget,
) -> Result<()> {
    if out.len() == out.capacity() {
        let maximum = metadata.remaining_slots::<FetchedRecord>();
        let target = out.capacity().saturating_mul(2).max(4).min(maximum);
        if target <= out.capacity() {
            return Err(Error::protocol(
                "fetch response metadata exceeds maximum allowable size",
            ));
        }
        metadata.reserve(out, target)?;
    }
    Ok(())
}

/// Topic stored on an assignment.
///
/// Metadata that already holds the name is shared. A name the cache has not
/// seen is copied once.
fn assigned_topic_name(cached: &HashMap<Arc<str>, [u8; 16]>, topic: &str) -> Arc<str> {
    cached
        .get_key_value(topic)
        .map(|(name, _)| Arc::clone(name))
        .unwrap_or_else(|| Arc::from(topic))
}

fn note_fetch_records(previous: &mut usize, count: usize) {
    *previous = count;
}

/// Do not advance a fetch cursor to or past a known high watermark.
fn cap_fetch_cursor(next: i64, high_watermark: i64) -> i64 {
    if high_watermark >= 0 {
        next.min(high_watermark)
    } else {
        next
    }
}

type NameIds = HashMap<Arc<str>, [u8; 16]>;
type IdNames = HashMap<[u8; 16], Arc<str>>;

fn identity_chunk() -> usize {
    1024
}

/// Record each topic's id and the name for each id.
///
/// The walk pauses every 8,192 topics. Without that pause, resolving
/// 2,000,000 topics held the caller for 12.40 seconds.
///
/// A cached name stays on its existing allocation. A later copy with id zero
/// does not erase an id already recorded for that name. An id shared by two
/// names is not recorded.
async fn resolved_topic_identities(
    topics: &[crate::protocol::api::TopicMetadata],
    cached: &NameIds,
    names: &mut NameIds,
    ids: &mut IdNames,
) {
    let mut seen_names: ShortSet<&str> = ShortSet::new();
    let mut seen_ids: ShortSet<[u8; 16]> = ShortSet::new();
    let mut ambiguous = HashSet::new();
    let mut walked = 0usize;
    for topic in topics {
        walked = walked.saturating_add(1);
        let Some(name) = topic.name.as_deref() else {
            if walked == identity_chunk() {
                walked = 0;
                tokio::task::yield_now().await;
            }
            continue;
        };
        let metadata_id = topic.topic_id;
        let id = cached
            .get(name)
            .copied()
            .filter(|id| *id != [0; 16])
            .unwrap_or(metadata_id);
        if id == [0; 16]
            && seen_names.contains(&name)
            && names.get(name).is_some_and(|current| *current != [0; 16])
        {
            continue;
        }
        if let Some(slot) = names.get_mut(name) {
            *slot = id;
        } else {
            let key = cached
                .get_key_value(name)
                .map(|(key, _)| Arc::clone(key))
                .unwrap_or_else(|| Arc::from(name));
            let _previous = names.insert(key, id);
        }
        let _ = seen_names.insert(name);
        if id == [0; 16] || ambiguous.contains(&id) {
            continue;
        }
        match ids.get(&id).map(|existing: &Arc<str>| existing.as_ref()) {
            Some(existing) if seen_ids.contains(&id) && existing != name => {
                let _removed = ids.remove(&id);
                let _ = seen_ids.remove(&id);
                let _inserted = ambiguous.insert(id);
            }
            Some(existing) if existing == name => {
                let _ = seen_ids.insert(id);
            }
            _ => {
                let owned = names
                    .get_key_value(name)
                    .map(|(key, _)| Arc::clone(key))
                    .unwrap_or_else(|| Arc::from(name));
                let _previous = ids.insert(id, owned);
                let _ = seen_ids.insert(id);
            }
        }
        if walked == identity_chunk() {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    retain_seen_names(names, &seen_names).await;
    retain_seen_ids(ids, &seen_ids, &ambiguous).await;
}

async fn retain_seen_names(names: &mut NameIds, seen: &ShortSet<&str>) {
    let mut keys = Vec::new();
    let mut walked = 0usize;
    for key in names.keys() {
        keys.push(Arc::clone(key));
        walked = walked.saturating_add(1);
        if walked == identity_chunk() {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    walked = 0;
    for key in keys {
        if !seen.contains(&key.as_ref()) {
            let _removed = names.remove(key.as_ref());
        }
        walked = walked.saturating_add(1);
        if walked == identity_chunk() {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
}

async fn retain_seen_ids(
    ids: &mut IdNames,
    seen: &ShortSet<[u8; 16]>,
    ambiguous: &HashSet<[u8; 16]>,
) {
    let mut keys = Vec::new();
    let mut walked = 0usize;
    for key in ids.keys() {
        keys.push(*key);
        walked = walked.saturating_add(1);
        if walked == identity_chunk() {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    walked = 0;
    for key in keys {
        if !seen.contains(&key) || ambiguous.contains(&key) {
            let _removed = ids.remove(&key);
        }
        walked = walked.saturating_add(1);
        if walked == identity_chunk() {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
}

/// Name to use for one Fetch topic.
///
/// A non-zero topic id selects the subscribed name. A response name that
/// disagrees with that id is rejected. An unknown id does not borrow another
/// topic's name; an empty response name is then skipped.
fn resolved_fetch_topic<'a, N: AsRef<str>>(
    response_name: &'a str,
    topic_id: [u8; 16],
    id_names: &'a HashMap<[u8; 16], N>,
) -> Result<Option<&'a str>> {
    if topic_id != [0; 16] {
        if let Some(mapped) = id_names.get(&topic_id) {
            let mapped = mapped.as_ref();
            if !response_name.is_empty() && response_name != mapped {
                return Err(Error::protocol(
                    "fetch topic id does not match the topic name",
                ));
            }
            return Ok(Some(mapped));
        }
    }
    if response_name.is_empty() {
        Ok(None)
    } else {
        Ok(Some(response_name))
    }
}

#[cfg(test)]
fn fetch_topic_name<N: AsRef<str>>(
    response_name: &str,
    topic_id: [u8; 16],
    id_names: &HashMap<[u8; 16], N>,
) -> Result<Option<String>> {
    resolved_fetch_topic(response_name, topic_id, id_names).map(|name| name.map(str::to_owned))
}

/// Whether this fetch node is still the metadata leader for `partition`.
///
/// `leaders` is the topic list loaded once for the response. After the topic
/// is invalidated, `live` is false and later partitions are not leaders.
fn fetch_response_is_leader(
    leaders: &[i32],
    live: bool,
    node_known: bool,
    partition: i32,
    node: i32,
) -> bool {
    live && node_known && cached_leader(leaders, partition) == Some(node)
}

fn cached_leader(leaders: &[i32], partition: i32) -> Option<i32> {
    let idx = usize::try_from(partition).ok()?;
    leaders.get(idx).copied().filter(|id| *id >= 0)
}

fn cached_epoch(epochs: &[i32], partition: i32) -> i32 {
    crate::cluster::partition_epoch(epochs, partition)
}

/// True when `topic` is the same topic as the previous call.
///
/// The same allocation hits immediately. A new allocation of the same name,
/// which `assign` creates for each partition, still reuses the loaded lists.
fn reuse_topic_cache<'a>(
    cached_topic: &mut Option<&'a Arc<str>>,
    cached_name: &mut Option<&'a str>,
    topic: &'a Arc<str>,
) -> bool {
    if cached_topic.is_some_and(|cached| Arc::ptr_eq(cached, topic)) {
        return true;
    }
    let name = topic.as_ref();
    let same = *cached_name == Some(name);
    *cached_topic = Some(topic);
    if !same {
        *cached_name = Some(name);
    }
    same
}

/// Sorted topic names from an epoch-recovery coordinate list, once each.
#[cfg(test)]
fn unique_coord_topics<'a>(topics: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    let mut names = Vec::new();
    let mut seen = HashSet::new();
    for topic in topics {
        if seen.insert(topic) {
            names.push(topic.to_owned());
        }
    }
    names.sort();
    names
}

/// Topic names in assignment order, once each.
///
/// A missing-leader refresh asks Metadata for these names. One entry per
/// partition would repeat the topic and the broker would skip the copies.
#[cfg(test)]
fn unique_assigned_topics(assigned: &[(Arc<str>, i32, i64)]) -> Vec<String> {
    let mut topics = Vec::new();
    fill_reused_topics(
        &mut topics,
        assigned.iter().map(|(topic, _, _)| topic.as_ref()),
    );
    topics
}

/// Drop every framed batch kept for a later poll.
///
/// The walk pauses every 8,192 batches. Without that pause, dropping
/// 16,000,000 framed batches held the caller for 360 milliseconds.
async fn drop_held_fetches(retained: &mut PartitionMap<HeldFetch>) {
    let topics = std::mem::take(&mut retained.topics);
    let mut walked = 0usize;
    for (_, partitions) in topics {
        for (_, held) in partitions {
            for batch in held.batches {
                drop(batch);
                walked = walked.saturating_add(1);
                if walked == 1024 {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
            }
        }
    }
}

/// Keep assigned framed batches in place across cancellation and debit each
/// discarded frame before yielding to the runtime.
async fn retain_held_topics(
    retained: &mut PartitionMap<HeldFetch>,
    retained_bytes: &mut usize,
    assigned: &PartitionMap<()>,
) {
    let keys = retained.unassigned_keys(assigned).await;
    let mut walked = 0;
    for (topic, partition) in keys {
        if let Some(held) = retained.get_mut(&topic, partition) {
            while let Some(batch) = held.batches.pop_front() {
                *retained_bytes = retained_bytes.saturating_sub(batch.framed_len());
                walked += 1;
                if walked == 1024 {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
            }
        }
        let _empty = retained.remove(&topic, partition);
        walked += 1;
        if walked == 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
}

/// A few values stay on the stack. The seventeenth value allocates a set.
struct ShortSet<T> {
    stack: [Option<T>; 16],
    filled: usize,
    heap: HashSet<T>,
}

impl<T: Copy + Eq + std::hash::Hash> ShortSet<T> {
    fn new() -> Self {
        Self {
            stack: [None; 16],
            filled: 0,
            heap: HashSet::new(),
        }
    }

    fn contains(&self, value: &T) -> bool {
        if self.heap.is_empty() {
            self.stack
                .iter()
                .take(self.filled)
                .any(|slot| slot.as_ref() == Some(value))
        } else {
            self.heap.contains(value)
        }
    }

    fn insert(&mut self, value: T) -> bool {
        if self.contains(&value) {
            return false;
        }
        if self.heap.capacity() == 0 && self.filled < self.stack.len() {
            if let Some(slot) = self.stack.get_mut(self.filled) {
                *slot = Some(value);
            }
            self.filled = self.filled.saturating_add(1);
            return true;
        }
        if self.heap.is_empty() {
            for seen in self.stack.iter().take(self.filled).copied().flatten() {
                let _ = self.heap.insert(seen);
            }
        }
        self.heap.insert(value)
    }

    fn remove(&mut self, value: &T) -> bool {
        if !self.heap.is_empty() {
            return self.heap.remove(value);
        }
        let Some(index) = self
            .stack
            .iter()
            .take(self.filled)
            .position(|slot| slot.as_ref() == Some(value))
        else {
            return false;
        };
        self.filled = self.filled.saturating_sub(1);
        if index != self.filled {
            let tail = self.stack.get(self.filled).copied().flatten();
            if let Some(slot) = self.stack.get_mut(index) {
                *slot = tail;
            }
        }
        true
    }
}

fn keep_buf<T>(slot: &mut Vec<T>, values: Vec<T>) {
    if values.capacity() >= slot.capacity() {
        *slot = values;
    }
}

#[cfg(test)]
fn fill_reused_topics<'a>(topics: &mut Vec<String>, names: impl IntoIterator<Item = &'a str>) {
    let mut used = 0usize;
    let mut seen = ShortSet::new();
    for topic in names {
        if !seen.insert(topic) {
            continue;
        }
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
    topics.truncate(used);
}

fn reused_topic_chunk() -> usize {
    1024
}

/// Store the first copy of each topic name, reusing existing string buffers.
///
/// The walk pauses every 8,192 names. Without that pause, filling 2,000,000
/// names held the caller for 2.10 seconds.
///
/// A later copy of the same name is dropped. A buffer that already holds the
/// name is left as it is.
fn fill_reused_topics_cooperative<'a, 'b, I>(
    topics: &'b mut Vec<String>,
    names: I,
) -> impl std::future::Future<Output = ()> + Send + 'b
where
    'a: 'b,
    I: IntoIterator<Item = &'a str> + Send + 'b,
    I::IntoIter: Send,
{
    async move {
        let mut used = 0usize;
        let mut seen = ShortSet::new();
        let mut walked = 0usize;
        for topic in names {
            walked = walked.saturating_add(1);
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
            if walked == reused_topic_chunk() {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        topics.truncate(used);
    }
}

impl Consumer {
    fn restore_metadata_topics(&mut self, topics: Vec<String>) {
        keep_buf(&mut self.metadata_topics, topics);
    }

    fn restore_epoch_topics(&mut self, topics: Vec<String>) {
        keep_buf(&mut self.epoch_topics, topics);
    }
}

fn metadata_fresh_chunk() -> usize {
    1024
}

/// Whether every topic still has fresh metadata.
///
/// The walk pauses every 8,192 topics. Without that pause, checking
/// 2,000,000 fresh topics held the caller for 982 milliseconds.
///
/// The first stale topic stops the walk.
pub(crate) async fn topics_metadata_fresh<'a>(
    topics: impl IntoIterator<Item = &'a str>,
    mut fresh: impl FnMut(&str) -> bool,
) -> bool {
    let mut walked = 0usize;
    for topic in topics {
        if !fresh(topic) {
            return false;
        }
        walked = walked.saturating_add(1);
        if walked == metadata_fresh_chunk() {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    true
}

fn assignment_fresh_chunk() -> usize {
    1024
}

/// Whether any incomplete assignment needs a metadata refresh.
///
/// The walk pauses every 8,192 partitions. Without that pause, checking
/// 2,000,000 fresh topics held the caller for 1.05 seconds.
///
/// One topic name is checked once. A fresh topic does not inspect every
/// partition's age. The first stale, incomplete partition stops the walk.
async fn assignment_metadata_stale(
    assigned: &[(Arc<str>, i32, i64)],
    completed: &PartitionMap<()>,
    cluster: &Cluster,
    max_age: Duration,
) -> bool {
    let mut cached: Option<&str> = None;
    let mut fresh = false;
    let mut walked = 0usize;
    for (topic, partition, _) in assigned {
        walked = walked.saturating_add(1);
        let name = topic.as_ref();
        if cached != Some(name) {
            fresh = cluster.topic_fresh(name, max_age);
            cached = Some(name);
        }
        if !fresh && !completed.contains(topic, *partition) {
            return true;
        }
        if walked == assignment_fresh_chunk() {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    false
}

/// First copy of a fetch partition wins. A later copy is ignored.
///
/// The topic name is stored once. Later partitions of that topic only record
/// the partition index.
#[cfg(test)]
fn take_fetch_partition(
    seen: &mut HashMap<Arc<str>, HashSet<i32>>,
    topic: &Arc<str>,
    partition: i32,
) -> bool {
    if let Some(parts) = seen.get_mut(topic.as_ref()) {
        return parts.insert(partition);
    }
    let mut parts = HashSet::new();
    let inserted = parts.insert(partition);
    let _ = seen.insert(Arc::clone(topic), parts);
    inserted
}

/// Partition indexes for one topic across every copy in a Metadata response.
///
/// A later successful copy supplies indexes even when an earlier copy has a
/// topic error. Negative indexes are omitted. The result is sorted and unique.
enum ListedPartitions {
    Missing,
    Error(i16),
    Indexes(Vec<i32>),
}

fn metadata_name_chunk() -> usize {
    1024
}

/// List partition indexes for each requested topic.
///
/// The walk pauses every 8,192 metadata topics. Without that pause, indexing
/// 2,000,000 topic names held the caller for 1.69 seconds.
///
/// A topic named twice keeps every copy until the list is resolved. A missing
/// topic returns an error.
fn topic_name_ref<T: AsRef<str>>(topic: &T) -> &str {
    topic.as_ref()
}

fn topic_partition_ref(tp: &TopicPartition) -> (&str, i32) {
    (tp.topic.as_str(), tp.partition)
}

async fn partition_indexes_for_names<'a>(
    topics: &[crate::protocol::api::TopicMetadata],
    names: impl IntoIterator<Item = &'a str>,
) -> Result<Vec<Vec<i32>>> {
    let mut copies: HashMap<&str, Vec<usize>> = HashMap::with_capacity(topics.len().min(4096));
    let mut walked = 0usize;
    for (index, topic) in topics.iter().enumerate() {
        walked = walked.saturating_add(1);
        if let Some(name) = topic.name.as_deref() {
            if let Some(slots) = copies.get_mut(name) {
                slots.push(index);
            } else {
                if copies.len() == copies.capacity() {
                    copies.reserve(topics.len().saturating_sub(index).min(4096));
                }
                let _ = copies.insert(name, vec![index]);
            }
        }
        if walked == metadata_name_chunk() {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    let mut out = Vec::new();
    walked = 0;
    for name in names {
        walked = walked.saturating_add(1);
        let entries: Vec<(i16, Vec<i32>)> = copies
            .get(name)
            .into_iter()
            .flatten()
            .filter_map(|index| topics.get(*index))
            .map(|topic| {
                (
                    topic.error_code,
                    topic
                        .partitions
                        .iter()
                        .map(|partition| partition.partition_index)
                        .collect(),
                )
            })
            .collect();
        out.push(
            match listed_partition_indexes(
                entries.iter().map(|(error, ids)| (*error, ids.as_slice())),
            ) {
                ListedPartitions::Indexes(indexes) => indexes,
                ListedPartitions::Error(code) => return Err(Error::broker(code, name.to_string())),
                ListedPartitions::Missing => return Err(Error::UnknownTopic(name.to_string())),
            },
        );
        if walked == metadata_name_chunk() {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    Ok(out)
}

fn listed_partition_indexes<'a>(
    entries: impl IntoIterator<Item = (i16, &'a [i32])>,
) -> ListedPartitions {
    let mut saw = false;
    let mut error = None;
    let mut indexes = Vec::new();
    for (error_code, partitions) in entries {
        saw = true;
        if error_code != 0 {
            if error.is_none() {
                error = Some(error_code);
            }
            continue;
        }
        error = None;
        indexes.extend(partitions.iter().copied().filter(|index| *index >= 0));
    }
    if !saw {
        return ListedPartitions::Missing;
    }
    if indexes.is_empty() {
        if let Some(code) = error {
            return ListedPartitions::Error(code);
        }
    }
    indexes.sort_unstable();
    indexes.dedup();
    ListedPartitions::Indexes(indexes)
}

fn recreated_chunk() -> usize {
    1024
}

/// Partitions whose topic id changed since they were assigned.
///
/// The walk pauses every 8,192 partitions. Without that pause, finding
/// 2,000,000 recreated topics held the caller for 4.40 seconds.
///
/// A topic id of zero is ignored. The first stored id is not a recreation.
async fn recreated_topic_partitions<K: std::borrow::Borrow<str> + std::hash::Hash + Eq>(
    assigned: &[(Arc<str>, i32, i64)],
    assigned_ids: &HashMap<Arc<str>, HashMap<i32, [u8; 16]>>,
    metadata_ids: &HashMap<K, [u8; 16]>,
) -> Vec<(String, i32, [u8; 16])> {
    let mut changed = Vec::new();
    let mut walked = 0usize;
    for (topic, partition, _) in assigned {
        walked = walked.saturating_add(1);
        if let Some(id) = metadata_ids
            .get(topic.as_ref())
            .copied()
            .filter(|id| *id != [0; 16])
        {
            if assigned_ids
                .get(topic.as_ref())
                .and_then(|parts| parts.get(partition))
                .is_some_and(|current| *current != id)
            {
                changed.push((topic.to_string(), *partition, id));
            }
        }
        if walked == recreated_chunk() {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    changed
}

/// A negative offset is the reset marker, not a consumable position.
fn defined_position(offset: i64) -> Option<i64> {
    if offset < 0 {
        None
    } else {
        Some(offset)
    }
}

fn partition_lag(high_watermark: i64, position: i64) -> Option<i64> {
    if high_watermark < 0 || position < 0 {
        None
    } else {
        Some(high_watermark.saturating_sub(position).max(0))
    }
}

fn require_list_offset_target(topic: &str, partition: i32) -> Result<()> {
    Topic::validate(topic)?;
    require_partition(partition)
}

fn claim_topic_partition<'a>(
    seen: &mut HashMap<&'a str, HashSet<i32>>,
    topic: &'a str,
    partition: i32,
) -> bool {
    if let Some(parts) = seen.get_mut(topic) {
        return parts.insert(partition);
    }
    let mut parts = HashSet::new();
    let _ = parts.insert(partition);
    let _ = seen.insert(topic, parts);
    true
}

#[cfg(test)]
fn require_unique_offset_partitions<'a>(
    partitions: impl IntoIterator<Item = (&'a str, i32)>,
) -> Result<()> {
    let mut seen: HashMap<&str, HashSet<i32>> = HashMap::new();
    for (topic, partition) in partitions {
        require_list_offset_target(topic, partition)?;
        if !claim_topic_partition(&mut seen, topic, partition) {
            return Err(Error::protocol("duplicate offset partition"));
        }
    }
    Ok(())
}

/// Check topic names, pausing every 8,192 partitions.
///
/// Validating 2,000,000 assigned topic names held the caller for 235
/// milliseconds. An illegal name is still an error.
async fn validate_topic_partitions(partitions: &[TopicPartition]) -> Result<()> {
    let mut walked = 0usize;
    for partition in partitions {
        Topic::validate(&partition.topic)?;
        walked = walked.saturating_add(1);
        if walked == 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    Ok(())
}

/// Reject a duplicate partition, pausing every 8,192.
///
/// Checking 2,000,000 assigned partitions held the caller for 1.556 seconds.
/// A repeated partition is still an error. A negative partition is still an
/// error.
async fn require_unique_offset_partitions_cooperative<'a>(
    partitions: impl IntoIterator<Item = (&'a str, i32)>,
) -> Result<()> {
    let mut seen: HashMap<&str, HashSet<i32>> = HashMap::new();
    let mut walked = 0usize;
    for (topic, partition) in partitions {
        require_list_offset_target(topic, partition)?;
        if !claim_topic_partition(&mut seen, topic, partition) {
            return Err(Error::protocol("duplicate offset partition"));
        }
        walked = walked.saturating_add(1);
        if walked == 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    Ok(())
}

fn require_partition(partition: i32) -> Result<()> {
    if partition < 0 {
        Err(Error::protocol(
            "partition index must not be a negative number",
        ))
    } else {
        Ok(())
    }
}

fn require_fetch_offset(offset: i64) -> Result<()> {
    if offset < 0 {
        Err(Error::protocol("seek offset must not be a negative number"))
    } else {
        Ok(())
    }
}

// The ordinary RF1 listener accepts this many partition entries per request.
// Only a retry uses this width. Healthy leaders keep their full initial request.
const LIST_OFFSETS_RETRY_PAGE: usize = 1_024;

/// One deadline for every partition in a ListOffsets batch.
///
/// Java `beginningOffsets`, `endOffsets`, and `offsetsForTimes` spend the
/// caller timeout once. A later partition sees only the time still left.
type OffsetSlot = Option<Result<(i64, i64, i32)>>;

struct PreparedListOffsets {
    node: i32,
    api_key: i16,
    version: i16,
    indexes: Vec<usize>,
    payload: Bytes,
    uses_bootstrap: bool,
}

impl PreparedListOffsets {
    async fn exchange(
        self,
        conn: &mut BrokerConn,
        deadline: crate::net::Deadline,
    ) -> ListOffsetFlight {
        // Encoding other leaders and waiting in the task queue consume the
        // caller's budget. Do not start a round trip on an expired request.
        let body = if deadline.is_expired() {
            None
        } else {
            Some(
                conn.roundtrip_deadline(
                    self.api_key,
                    self.version,
                    |buf| {
                        buf.extend_from_slice(&self.payload);
                        Ok(())
                    },
                    deadline,
                )
                .await,
            )
        };
        ListOffsetFlight {
            node: self.node,
            version: self.version,
            indexes: self.indexes,
            body,
        }
    }
}

struct ListOffsetFlight {
    node: i32,
    version: i16,
    indexes: Vec<usize>,
    /// None if the deadline expired before the first send.
    body: Option<Result<Bytes>>,
}

struct ListOffsetRead {
    fenced: Vec<(Arc<str>, i32)>,
    fenced_indexes: Vec<usize>,
    drop_conn: bool,
}

struct ListedOffsets {
    values: Vec<(i64, i64, i32)>,
    error: Option<Error>,
}

fn prefix_failed(slots: &[OffsetSlot]) -> bool {
    let mut saw_gap = false;
    for slot in slots {
        match slot {
            Some(Err(_)) => return !saw_gap,
            Some(Ok(_)) if saw_gap => return false,
            Some(Ok(_)) => {}
            None => saw_gap = true,
        }
    }
    false
}

fn listed_prefix(slots: &[OffsetSlot], stop: Option<Error>) -> ListedOffsets {
    let mut values = Vec::new();
    for slot in slots {
        match slot {
            Some(Ok(value)) => values.push(*value),
            Some(Err(error)) => {
                return ListedOffsets {
                    values,
                    error: Some(error.clone()),
                };
            }
            None => {
                return ListedOffsets {
                    values,
                    error: Some(stop.unwrap_or(Error::Timeout)),
                };
            }
        }
    }
    ListedOffsets {
        values,
        error: None,
    }
}

async fn list_offset_topic_groups<'a, T: AsRef<str>>(
    queries: &'a [(T, i32, i64)],
    indexes: &[usize],
    cluster: &Cluster,
) -> Vec<(&'a str, Vec<ListOffsetsPartitionRequest>)> {
    let mut groups: Vec<(&str, Vec<ListOffsetsPartitionRequest>)> = Vec::new();
    // One immutable metadata image per request. Keep the epoch slice with
    // each topic's position and reuse it across adjacent partitions.
    let mut slots = HashMap::new();
    let mut last = None;
    let mut walked = 0usize;
    for index in indexes {
        let Some((topic, partition, timestamp)) = queries.get(*index) else {
            continue;
        };
        let topic = topic.as_ref();
        let (slot, epochs) = match last {
            Some((name, entry)) if topic == name => entry,
            _ => {
                let entry = *slots.entry(topic).or_insert_with(|| {
                    let slot = groups.len();
                    groups.push((topic, Vec::new()));
                    (slot, cluster.leader_epochs_of(topic))
                });
                last = Some((topic, entry));
                entry
            }
        };
        if let Some((_, parts)) = groups.get_mut(slot) {
            parts.push(ListOffsetsPartitionRequest::new(
                *partition,
                cached_epoch(epochs, *partition),
                *timestamp,
            ));
        }
        walked = walked.saturating_add(1);
        if walked == 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    groups
}

pub(crate) fn offset_lookup_deadline(timeout: Duration) -> Result<Instant> {
    Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| Error::protocol("ListOffsets deadline overflow"))
}

pub(crate) fn remaining_offset_timeout(deadline: Instant, now: Instant) -> Duration {
    deadline.saturating_duration_since(now)
}

/// Bytes of records being put back into the fetch buffer.
///
/// The walk pauses every 8,192 records. Without that pause, counting
/// 4,000,000 restored records held the caller for 264 milliseconds.
///
/// Each record contributes its key, value, and header bytes.
async fn sum_fetched_bytes(records: &[FetchedRecord]) -> usize {
    let mut sum = 0usize;
    let mut walked = 0usize;
    for record in records {
        sum = sum.saturating_add(record_bytes(record));
        walked = walked.saturating_add(1);
        if walked == 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    sum
}

/// A ListOffsets reset position. Offset `-1` means the broker has no offset.
/// Return `records` to the caller, running consume interceptors when any are installed.
///
/// An empty interceptor list does not copy the records. A list runs each
/// interceptor in order. The records stay in the order the last interceptor returned.
pub(crate) fn deliver_records(
    interceptors: &crate::interceptor::ConsumerInterceptors,
    records: ConsumerRecords,
) -> ConsumerRecords {
    if interceptors.is_empty() {
        records
    } else {
        ConsumerRecords::from(interceptors.on_consume(records.records))
    }
}

pub(crate) fn reset_position(offset: i64) -> Option<i64> {
    (offset >= 0).then_some(offset)
}

/// Drop fetched records at or after each partition cursor.
///
/// The walk pauses every 8,192 records. Without that pause, dropping
/// 2,000,000 fetched records held the caller for 471 milliseconds.
///
/// A repeated partition keeps the earlier cursor. Records for partitions
/// that are not listed stay. Kept records stay in their original order.
async fn drop_records_at_cursors(
    records: &mut Vec<FetchedRecord>,
    cuts: &[(&str, i32, i64)],
) -> usize {
    if cuts.is_empty() || records.is_empty() {
        return 0;
    }
    let mut cursors: HashMap<(&str, i32), i64> = HashMap::with_capacity(cuts.len());
    for &(topic, partition, cursor) in cuts {
        if let Some(existing) = cursors.get_mut(&(topic, partition)) {
            if cursor < *existing {
                *existing = cursor;
            }
        } else {
            let _ = cursors.insert((topic, partition), cursor);
        }
    }
    let mut removed = 0usize;
    let mut write = 0usize;
    let mut index = 0usize;
    while index < records.len() {
        let end = index.saturating_add(8 * 1024).min(records.len());
        while index < end {
            let keep = match records.get(index) {
                Some(record) => match cursors.get(&(record.topic.as_str(), record.partition)) {
                    Some(cursor) => record.offset < *cursor,
                    None => true,
                },
                None => false,
            };
            if keep {
                if write != index {
                    records.swap(write, index);
                }
                write = write.saturating_add(1);
            } else if let Some(record) = records.get(index) {
                removed = removed.saturating_add(record_bytes(record));
            }
            index = index.saturating_add(1);
        }
        if index < records.len() {
            tokio::task::yield_now().await;
        }
    }
    records.truncate(write);
    removed
}

async fn session_response_is_unique(
    topics: &[FetchedTopic],
    version: i16,
    ids: &SessionIdNames,
    metadata: &mut DecodeMetadataBudget,
) -> Result<bool> {
    if topics.len() <= 1 {
        return Ok(topics
            .first()
            .is_none_or(|topic| partitions_strictly_increase(&topic.partitions)));
    }
    if topics.len() <= 16 {
        for (index, topic) in topics.iter().enumerate() {
            if !partitions_strictly_increase(&topic.partitions) {
                return Ok(false);
            }
            let Some(name) = session_topic_name(topic, version, ids) else {
                return Ok(false);
            };
            for earlier in topics.iter().take(index) {
                if session_topic_name(earlier, version, ids) == Some(name) {
                    return Ok(false);
                }
            }
        }
        return Ok(true);
    }
    let mut names = HashSet::new();
    let mut walked = 0usize;
    let mut unique = true;
    for topic in topics {
        let Some(name) = session_topic_name(topic, version, ids) else {
            unique = false;
            break;
        };
        if !fetch_hash_set_insert(&mut names, name, metadata)?
            || !partitions_strictly_increase(&topic.partitions)
        {
            unique = false;
            break;
        }
        walked = walked.saturating_add(1);
        if walked == 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    let capacity = names.capacity();
    drop(names);
    metadata.release::<u8>(fetch_hash_bytes::<&str>(capacity)?)?;
    Ok(unique)
}

fn session_topic_name<'a>(
    topic: &'a FetchedTopic,
    version: i16,
    ids: &'a SessionIdNames,
) -> Option<&'a str> {
    if version >= 13 {
        ids.get(&topic.topic_id).map(Arc::as_ref)
    } else {
        Some(topic.topic.as_str())
    }
}

/// Names that appear more than once in one fetch response.
///
/// Noting 2,000,000 topics held the caller for 2110ms. A topic name is still stored.
// Hash tables expose element capacity rather than allocated bytes. Charge four
// buckets per capacity slot, with 16 control/alignment bytes per bucket. This
// conservatively covers the current table load factor and control array.
fn fetch_hash_bytes<T>(capacity: usize) -> Result<usize> {
    capacity
        .checked_mul(4)
        .and_then(|slots| slots.checked_mul(std::mem::size_of::<T>().saturating_add(16)))
        .ok_or_else(|| Error::protocol("fetch duplicate table size overflow"))
}

fn fetch_hash_reservation<T>(capacity: usize) -> Result<usize> {
    let maximum = capacity
        .checked_add(1)
        .and_then(|n| n.checked_mul(2))
        .ok_or_else(|| Error::protocol("fetch duplicate table size overflow"))?
        .max(7);
    fetch_hash_bytes::<T>(maximum)
}

fn fetch_hash_set_insert<T: std::hash::Hash + Eq>(
    set: &mut HashSet<T>,
    item: T,
    metadata: &mut DecodeMetadataBudget,
) -> Result<bool> {
    if set.contains(&item) {
        return Ok(false);
    }
    if set.len() == set.capacity() {
        let old = fetch_hash_bytes::<T>(set.capacity())?;
        let provisional = fetch_hash_reservation::<T>(set.capacity())?;
        metadata.charge::<u8>(provisional)?;
        set.try_reserve(1)
            .map_err(|_| Error::protocol("fetch duplicate set reserve"))?;
        let actual = fetch_hash_bytes::<T>(set.capacity())?;
        if actual > provisional {
            return Err(Error::protocol("fetch duplicate set capacity"));
        }
        metadata.release::<u8>(old.saturating_add(provisional - actual))?;
    }
    Ok(set.insert(item))
}

fn fetch_hash_map_insert<K: std::hash::Hash + Eq, V>(
    map: &mut HashMap<K, V>,
    key: K,
    value: V,
    metadata: &mut DecodeMetadataBudget,
) -> Result<Option<V>> {
    if !map.contains_key(&key) && map.len() == map.capacity() {
        let old = fetch_hash_bytes::<(K, V)>(map.capacity())?;
        let provisional = fetch_hash_reservation::<(K, V)>(map.capacity())?;
        metadata.charge::<u8>(provisional)?;
        map.try_reserve(1)
            .map_err(|_| Error::protocol("fetch duplicate map reserve"))?;
        let actual = fetch_hash_bytes::<(K, V)>(map.capacity())?;
        if actual > provisional {
            return Err(Error::protocol("fetch duplicate map capacity"));
        }
        metadata.release::<u8>(old.saturating_add(provisional - actual))?;
    }
    Ok(map.insert(key, value))
}

async fn note_repeated_fetch_topics<F>(
    fetched: &[FetchedTopic],
    mut resolve: F,
    repeated: &mut HashSet<Arc<str>>,
    metadata: &mut DecodeMetadataBudget,
) -> Result<bool>
where
    F: FnMut(&str, [u8; 16]) -> Result<Option<Arc<str>>>,
{
    let mut once = HashSet::new();
    let mut walked = 0usize;
    let mut trust = true;
    for topic in fetched {
        match resolve(topic.topic.as_str(), topic.topic_id) {
            Ok(Some(name)) => {
                if !fetch_hash_set_insert(&mut once, Arc::clone(&name), metadata)? {
                    let _ = fetch_hash_set_insert(repeated, name, metadata)?;
                }
            }
            Ok(None) => {}
            Err(_) => {
                trust = false;
                break;
            }
        }
        pause_fetch_topic_note(&mut walked).await;
    }
    let capacity = once.capacity();
    drop(once);
    metadata.release::<u8>(fetch_hash_bytes::<Arc<str>>(capacity)?)?;
    Ok(trust)
}

async fn pause_fetch_topic_note(walked: &mut usize) {
    *walked = walked.saturating_add(1);
    if *walked == 1024 {
        *walked = 0;
        tokio::task::yield_now().await;
    }
}

fn partitions_strictly_increase(parts: &[crate::protocol::fetch::FetchedPartition]) -> bool {
    let mut previous = None;
    for part in parts {
        if previous.is_some_and(|earlier| part.partition <= earlier) {
            return false;
        }
        previous = Some(part.partition);
    }
    true
}

fn truncated_fetch_offset(position: i64, end_offset: i64) -> Option<i64> {
    if end_offset >= 0 && position > end_offset {
        Some(end_offset)
    } else {
        None
    }
}

async fn offset_for_leader_epoch_topics<'a>(
    cluster: &Cluster,
    last_fetched: &[i32],
    parts: &[(&'a str, i32)],
) -> Vec<(&'a str, Vec<OffsetForLeaderPartition>)> {
    let mut epochs = crate::cluster::EpochList::new();
    let mut groups: Vec<(&str, Vec<OffsetForLeaderPartition>)> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    let mut walked = 0usize;
    for (index, (topic, partition)) in parts.iter().enumerate() {
        let current = epochs.epoch(cluster, topic, *partition);
        // KIP-320: current_leader_epoch fences the leader. The epoch to resolve
        // is the one already fetched. An unknown fetch epoch keeps the current
        // epoch so a broker does not treat -1 as older than the log.
        let looked_up = last_fetched
            .get(index)
            .copied()
            .filter(|epoch| *epoch >= 0)
            .unwrap_or(current);
        let part = OffsetForLeaderPartition::new(*partition, current, looked_up);
        if let Some(slot) = slots.get(*topic).copied() {
            if let Some((_, stored)) = groups.get_mut(slot) {
                stored.push(part);
            } else {
                let slot = groups.len();
                groups.push((*topic, vec![part]));
                let _ = slots.insert(*topic, slot);
            }
        } else {
            let slot = groups.len();
            groups.push((*topic, vec![part]));
            let _ = slots.insert(*topic, slot);
        }
        walked = walked.saturating_add(1);
        if walked == 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    for (_, partitions) in &mut groups {
        partitions.sort_by_key(|partition| partition.partition);
    }
    groups
}

fn record_payload_bytes(rec: &FetchedRecord) -> usize {
    let k = rec.key.as_ref().map_or(0, |key| key.len());
    let v = rec.value.as_ref().map_or(0, Bytes::len);
    k.saturating_add(v)
}

fn record_header_bytes(rec: &FetchedRecord) -> usize {
    rec.headers
        .iter()
        .map(|h| {
            h.key
                .len()
                .saturating_add(h.value.as_ref().map_or(0, Bytes::len))
        })
        .fold(0, usize::saturating_add)
}

fn record_bytes(rec: &FetchedRecord) -> usize {
    record_payload_bytes(rec).saturating_add(record_header_bytes(rec))
}

fn single_record_bytes(rec: &crate::protocol::records::Record) -> usize {
    let k = rec.key.as_ref().map_or(0, Bytes::len);
    let v = rec.value.as_ref().map_or(0, Bytes::len);
    let h: usize = rec
        .headers
        .iter()
        .map(|h| {
            h.key
                .len()
                .saturating_add(h.value.as_ref().map_or(0, Bytes::len))
        })
        .fold(0, usize::saturating_add);
    k.saturating_add(v).saturating_add(h)
}

fn batch_records_bytes(records: &[crate::protocol::records::Record]) -> usize {
    records
        .iter()
        .map(single_record_bytes)
        .fold(0, usize::saturating_add)
}

/// Count returned records once for the fetch total and the topic metrics.
///
/// The walk pauses every 8,192 records. Without that pause, summing
/// 4,000,000 returned records held the caller for 948 milliseconds.
///
/// Each record is counted once. Topic totals keep the same record and byte counts.
async fn account_fetched_delivery(
    metrics: &mut HashMap<Arc<str>, crate::metrics::FetchTopicTracker>,
    recs: &[FetchedRecord],
    latency: Duration,
) -> u64 {
    let mut totals: HashMap<&str, (u64, u64)> = HashMap::new();
    let mut sum = 0u64;
    let mut walked = 0usize;
    for record in recs {
        let bytes = fetched_bytes(record);
        sum = sum.saturating_add(bytes);
        let entry = totals.entry(record.topic.as_str()).or_insert((0, 0));
        entry.0 = entry.0.saturating_add(1);
        entry.1 = entry.1.saturating_add(bytes);
        walked = walked.saturating_add(1);
        if walked == 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    walked = 0;
    for (topic, (count, bytes)) in totals {
        metrics
            .entry(Arc::from(topic))
            .or_insert_with(crate::metrics::FetchTopicTracker::new)
            .note_fetched(count, bytes, latency);
        walked = walked.saturating_add(1);
        if walked == 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    sum
}

fn fetched_bytes(rec: &FetchedRecord) -> u64 {
    u64::try_from(record_payload_bytes(rec)).unwrap_or(u64::MAX)
}

#[cfg(test)]
fn epoch_at(epochs: &HashMap<String, Vec<i32>>, topic: &str, partition: i32) -> i32 {
    usize::try_from(partition)
        .ok()
        .and_then(|index| {
            epochs
                .get(topic)
                .and_then(|values| values.get(index).copied())
        })
        .unwrap_or(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH)
}

/// True when every partition on `node` is a rack hint for a different leader.
fn is_preferred_only_target<T>(
    preferred: &PartitionMap<i32>,
    cluster: &Cluster,
    node: i32,
    by_leader: &HashMap<i32, HashMap<T, Vec<FetchPartition>>>,
) -> bool
where
    T: std::hash::Hash + Eq + AsRef<str>,
{
    let Some(by_topic) = by_leader.get(&node) else {
        return false;
    };
    let mut leaders = crate::cluster::LeaderList::new();
    let mut saw_partition = false;
    for (topic, parts) in by_topic {
        for part in parts {
            saw_partition = true;
            if preferred.get(topic.as_ref(), part.partition).copied() != Some(node) {
                return false;
            }
            match leaders.node(cluster, topic.as_ref(), part.partition) {
                Ok(leader) if leader != node => {}
                _ => return false,
            }
        }
    }
    saw_partition
}

/// Move partitions off a preferred replica that could not be dialed.
///
/// The hint is dropped and the partitions return to their metadata leaders.
/// A node that is itself the leader is left unchanged so the caller reports
/// the connection failure.
fn reroute_unreachable_preferred<T>(
    preferred: &mut PartitionMap<i32>,
    cluster: &Cluster,
    node: i32,
    by_leader: &mut HashMap<i32, HashMap<T, Vec<FetchPartition>>>,
) -> bool
where
    T: std::hash::Hash + Eq + Clone + AsRef<str> + std::borrow::Borrow<str>,
{
    if !is_preferred_only_target(preferred, cluster, node, by_leader) {
        return false;
    }
    let Some(by_topic) = by_leader.remove(&node) else {
        return false;
    };
    let mut leaders = crate::cluster::LeaderList::new();
    for (topic, parts) in by_topic {
        for part in parts {
            let leader = leaders
                .node(cluster, topic.as_ref(), part.partition)
                .unwrap_or(node);
            if leader != node {
                let _removed = preferred.remove(topic.as_ref(), part.partition);
            }
            let topics = by_leader.entry(leader).or_default();
            if let Some(slot) = topics.get_mut(topic.as_ref()) {
                slot.push(part);
            } else {
                let _ = topics.insert(topic.clone(), vec![part]);
            }
        }
    }
    true
}

/// Use a rack-local replica only when its address is already cached.
///
/// Fetch can name a preferred replica before Metadata or NodeEndpoints have
/// supplied a dialable host. That id stays remembered, and this fetch uses the
/// leader until the address arrives.
fn fetch_target(preferred: Option<i32>, preferred_known: bool, leader: Option<i32>) -> Option<i32> {
    match preferred {
        Some(node) if preferred_known => Some(node),
        _ => leader,
    }
}

/// Preferred replicas belong to a leader epoch. Drop one when that epoch changes.
#[cfg(test)]
fn preferred_partitions_to_drop(
    preferred: &[(String, i32)],
    previous: &HashMap<String, Vec<i32>>,
    current: &HashMap<String, Vec<i32>>,
) -> Vec<(String, i32)> {
    preferred
        .iter()
        .filter(|(topic, partition)| {
            epoch_at(previous, topic, *partition) != epoch_at(current, topic, *partition)
        })
        .cloned()
        .collect()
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

#[cfg(test)]
pub(crate) fn partition_infos_from(
    md: &MetadataResponse,
    only: Option<&str>,
) -> Result<Vec<PartitionInfo>> {
    // Names stay borrowed from the metadata image until each kept partition
    // copies its topic into PartitionInfo.
    let mut order: Vec<&str> = Vec::new();
    let mut parts: Vec<Vec<&PartitionMetadata>> = Vec::new();
    let mut seen_indexes: Vec<HashSet<i32>> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    let mut topic_error: HashMap<&str, i16> = HashMap::new();
    let mut first_error: Option<(&str, i16)> = None;
    for tmd in &md.topics {
        let Some(name) = tmd.name.as_deref() else {
            continue;
        };
        if only.is_some_and(|wanted| name != wanted) {
            continue;
        }
        if tmd.error_code != 0 {
            if first_error.is_none() {
                first_error = Some((name, tmd.error_code));
            }
            if let std::collections::hash_map::Entry::Vacant(slot) = topic_error.entry(name) {
                let _ = slot.insert(tmd.error_code);
            }
            continue;
        }
        let slot = if let Some(&slot) = slots.get(name) {
            slot
        } else {
            let slot = parts.len();
            let _ = slots.insert(name, slot);
            order.push(name);
            parts.push(Vec::with_capacity(tmd.partitions.len()));
            seen_indexes.push(HashSet::with_capacity(tmd.partitions.len()));
            slot
        };
        for partition in &tmd.partitions {
            if partition.partition_index < 0 {
                continue;
            }
            let fresh = match seen_indexes.get_mut(slot) {
                Some(seen) => seen.insert(partition.partition_index),
                None => false,
            };
            if !fresh {
                continue;
            }
            if let Some(stored) = parts.get_mut(slot) {
                stored.push(partition);
            }
        }
    }
    if let Some(wanted) = only {
        if !slots.contains_key(wanted) {
            if let Some(code) = topic_error.get(wanted) {
                return Err(Error::broker(*code, wanted.to_owned()));
            }
            return Ok(Vec::new());
        }
    } else if parts.is_empty() {
        if let Some((name, code)) = first_error {
            return Err(Error::broker(code, name.to_owned()));
        }
    }
    let mut out = Vec::new();
    for (index, name) in order.into_iter().enumerate() {
        let Some(partitions) = parts.get(index) else {
            continue;
        };
        for partition in partitions {
            out.push(PartitionInfo::from_partition_metadata(name, partition));
        }
    }
    Ok(out)
}

/// [`partition_infos_from`], yielding while partitions are copied.
///
/// Listing 2,000,000 partition infos held the caller for 968ms. A topic name is still copied.
/// Copy topics named `name` without holding `image` across a pause.
///
/// Cloning 2,000,000 topic partitions held the caller for 261ms. A partition is still copied.
pub(crate) async fn snapshot_named_topics(
    image: &parking_lot::Mutex<MetadataResponse>,
    name: &str,
) -> Vec<crate::protocol::api::TopicMetadata> {
    let mut out = Vec::new();
    let mut topic_at = 0usize;
    let mut copied = 0usize;
    loop {
        let more = {
            let guard = image.lock();
            let found = guard
                .topics
                .iter()
                .enumerate()
                .skip(topic_at)
                .find(|(_, topic)| topic.name.as_deref() == Some(name))
                .map(|(index, _)| index);
            if let Some(index) = found {
                if index != topic_at {
                    topic_at = index;
                    copied = 0;
                }
                if let Some(topic) = guard.topics.get(topic_at) {
                    if copied == 0 {
                        out.push(crate::protocol::api::TopicMetadata {
                            error_code: topic.error_code,
                            name: topic.name.clone(),
                            topic_id: topic.topic_id,
                            is_internal: topic.is_internal,
                            partitions: Vec::with_capacity(topic.partitions.len()),
                            topic_authorized_operations: topic.topic_authorized_operations,
                        });
                    }
                    let end = copied.saturating_add(8 * 1024).min(topic.partitions.len());
                    if let Some(slice) = topic.partitions.get(copied..end) {
                        if let Some(dest) = out.last_mut() {
                            dest.partitions.extend_from_slice(slice);
                        }
                    }
                    copied = end;
                    if copied >= topic.partitions.len() {
                        topic_at = topic_at.saturating_add(1);
                        copied = 0;
                    }
                    topic_at < guard.topics.len() || copied != 0
                } else {
                    false
                }
            } else {
                false
            }
        };
        if !more {
            break;
        }
        tokio::task::yield_now().await;
    }
    out
}

#[expect(
    clippy::manual_async_fn,
    reason = "The explicit Send future avoids lifetime inference failures"
)]
pub(crate) fn partition_infos_from_cooperative<'a>(
    md: &'a MetadataResponse,
    only: Option<&'a str>,
) -> impl std::future::Future<Output = Result<Vec<PartitionInfo>>> + Send + 'a {
    async move {
        let mut order: Vec<&str> = Vec::new();
        let mut parts: Vec<Vec<&PartitionMetadata>> = Vec::new();
        let mut seen_indexes: Vec<HashSet<i32>> = Vec::new();
        let mut slots: HashMap<&str, usize> = HashMap::new();
        let mut topic_error: HashMap<&str, i16> = HashMap::new();
        let mut first_error: Option<(&str, i16)> = None;
        let mut walked = 0usize;
        for tmd in &md.topics {
            let Some(name) = tmd.name.as_deref() else {
                continue;
            };
            if only.is_some_and(|wanted| name != wanted) {
                continue;
            }
            if tmd.error_code != 0 {
                if first_error.is_none() {
                    first_error = Some((name, tmd.error_code));
                }
                if let std::collections::hash_map::Entry::Vacant(slot) = topic_error.entry(name) {
                    let _ = slot.insert(tmd.error_code);
                }
                continue;
            }
            let slot = if let Some(&slot) = slots.get(name) {
                slot
            } else {
                let slot = parts.len();
                let _ = slots.insert(name, slot);
                order.push(name);
                parts.push(Vec::with_capacity(tmd.partitions.len()));
                seen_indexes.push(HashSet::with_capacity(tmd.partitions.len()));
                slot
            };
            for partition in &tmd.partitions {
                if partition.partition_index >= 0 {
                    let fresh = match seen_indexes.get_mut(slot) {
                        Some(seen) => seen.insert(partition.partition_index),
                        None => false,
                    };
                    if fresh {
                        if let Some(stored) = parts.get_mut(slot) {
                            stored.push(partition);
                        }
                    }
                }
                pause_partition_info(&mut walked).await;
            }
        }
        if let Some(wanted) = only {
            if !slots.contains_key(wanted) {
                if let Some(code) = topic_error.get(wanted) {
                    return Err(Error::broker(*code, wanted.to_owned()));
                }
                return Ok(Vec::new());
            }
        } else if parts.is_empty() {
            if let Some((name, code)) = first_error {
                return Err(Error::broker(code, name.to_owned()));
            }
        }
        let mut out = Vec::new();
        let mut copied = 0usize;
        for (index, name) in order.into_iter().enumerate() {
            let Some(partitions) = parts.get(index) else {
                continue;
            };
            for partition in partitions {
                out.push(PartitionInfo::from_partition_metadata(name, partition));
                pause_partition_info(&mut copied).await;
            }
        }
        Ok(out)
    }
}

async fn pause_partition_info(walked: &mut usize) {
    *walked = walked.saturating_add(1);
    if *walked == 1024 {
        *walked = 0;
        tokio::task::yield_now().await;
    }
}

async fn fetch_nodes_for(
    assigned: &[(Arc<str>, i32, i64)],
    completed: &PartitionMap<()>,
    paused: &PartitionMap<()>,
    cluster: &Cluster,
) -> Vec<i32> {
    let mut nodes = Vec::new();
    let mut seen = HashSet::new();
    let mut walked = 0usize;
    for (topic, partition, _) in assigned {
        if !completed.contains(topic, *partition) && !paused.contains(topic, *partition) {
            if let Ok(node) = cluster.leader_id(topic.as_ref(), *partition) {
                Consumer::remember_node(&mut nodes, &mut seen, node);
            }
        }
        walked = walked.saturating_add(1);
        if walked == 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    nodes
}

async fn build_cursor_index(assigned: &[(Arc<str>, i32, i64)]) -> CursorIndex {
    let mut built: HashMap<Arc<str>, HashMap<i32, usize>> = HashMap::new();
    let mut walked = 0usize;
    for (slot, (topic, partition, _)) in assigned.iter().enumerate() {
        if let Some(parts) = built.get_mut(topic.as_ref()) {
            let _ = parts.insert(*partition, slot);
        } else {
            let mut parts = HashMap::new();
            let _ = parts.insert(*partition, slot);
            let _ = built.insert(Arc::clone(topic), parts);
        }
        walked = walked.saturating_add(1);
        if walked == 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    let mut index = HashMap::with_capacity(built.len());
    walked = 0;
    for (topic, parts) in built {
        let _ = index.insert(topic, Arc::new(parts));
        walked = walked.saturating_add(1);
        if walked == 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    index
}

async fn push_fetched_epochs(
    out: &mut Vec<i32>,
    parts: &[(&str, i32)],
    mut epoch_of: impl FnMut(&str, i32) -> i32,
) {
    out.clear();
    let mut walked = 0usize;
    for (topic, partition) in parts {
        out.push(epoch_of(topic, *partition));
        walked = walked.saturating_add(1);
        if walked == 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
}

async fn walk_epoch_topics<'a, F>(
    cluster: &mut Cluster,
    requested: &[(&'a str, i32)],
    topics: &[OffsetForLeaderTopicResult],
    mut on_success: F,
) -> Result<Vec<(&'a str, i32)>>
where
    F: FnMut(&str, i32, i32, i64),
{
    let mut seen: HashMap<&str, HashSet<i32>> = HashMap::new();
    let mut requested_at: HashMap<(&str, i32), &str> = HashMap::with_capacity(requested.len());
    for &(name, partition) in requested {
        if let std::collections::hash_map::Entry::Vacant(slot) =
            requested_at.entry((name, partition))
        {
            let _ = slot.insert(name);
        }
    }
    let mut retry = Vec::new();
    let mut walked = 0usize;
    for topic in topics {
        let answered = seen.entry(topic.topic.as_str()).or_default();
        for partition in &topic.partitions {
            let _ = answered.insert(partition.partition);
            if partition.error_code == 0 {
                cluster.set_leader_epoch(&topic.topic, partition.partition, partition.leader_epoch);
                on_success(
                    topic.topic.as_str(),
                    partition.partition,
                    partition.leader_epoch,
                    partition.end_offset,
                );
            } else {
                let error = Error::broker(
                    partition.error_code,
                    format!(
                        "OffsetForLeaderEpoch {}-{}",
                        topic.topic, partition.partition
                    ),
                );
                let fence = partition.error_code == error::FENCED_LEADER_EPOCH
                    || partition.error_code == error::UNKNOWN_LEADER_EPOCH;
                if error.is_retriable() || fence {
                    cluster.invalidate_topic(&topic.topic);
                    if let Some(name) = requested_at
                        .get(&(topic.topic.as_str(), partition.partition))
                        .copied()
                    {
                        retry.push((name, partition.partition));
                    }
                } else {
                    return Err(error);
                }
            }
            walked = walked.saturating_add(1);
            if walked == 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
    }
    walked = 0;
    for (topic, partition) in requested {
        let answered = seen
            .get(*topic)
            .is_some_and(|parts| parts.contains(partition));
        if !answered {
            retry.push((*topic, *partition));
        }
        walked = walked.saturating_add(1);
        if walked == 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    Ok(retry)
}

async fn collect_missing_leader_names<'a, T, F>(
    queries: &'a [(T, i32, i64)],
    pending: &[usize],
    mut missing: F,
) -> (Vec<&'a str>, Vec<usize>)
where
    T: AsRef<str>,
    F: FnMut(&str, i32) -> bool,
{
    let mut missing_names = Vec::new();
    let mut missing_indexes = Vec::new();
    let mut seen = HashSet::new();
    for chunk in pending.chunks(1024) {
        for &index in chunk {
            let Some((topic, partition, _)) = queries.get(index) else {
                continue;
            };
            let topic = topic.as_ref();
            if missing(topic, *partition) {
                missing_indexes.push(index);
                if missing_names.last() != Some(&topic) && seen.insert(topic) {
                    missing_names.push(topic);
                }
            }
        }
        if chunk.len() == 1024 {
            tokio::task::yield_now().await;
        }
    }
    (missing_names, missing_indexes)
}

/// Find leaders to dial during metadata refresh. The missing indexes are a
/// subsequence of pending, so skip those lookups without another set of keys.
async fn known_offset_nodes(
    pending: &[usize],
    missing: &[usize],
    mut leader: impl FnMut(usize) -> Option<i32>,
) -> Vec<i32> {
    if pending.len() == missing.len() {
        return Vec::new();
    }
    let mut nodes = Vec::new();
    let mut seen = HashSet::new();
    let mut missing = missing.iter().copied().peekable();
    for chunk in pending.chunks(1024) {
        for &index in chunk {
            if missing.next_if_eq(&index).is_some() {
                continue;
            }
            if let Some(node) = leader(index) {
                Consumer::remember_node(&mut nodes, &mut seen, node);
            }
        }
        if chunk.len() == 1024 {
            tokio::task::yield_now().await;
        }
    }
    nodes
}

#[cfg(test)]
mod tests {
    async fn read_sasl_handshake(mut socket: tokio::net::TcpStream) -> tokio::net::TcpStream {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        async fn frame(socket: &mut tokio::net::TcpStream) -> Vec<u8> {
            let size = socket.read_i32().await.unwrap();
            assert!((8..=4096).contains(&size));
            let mut request = vec![0; usize::try_from(size).unwrap()];
            let _read = socket.read_exact(&mut request).await.unwrap();
            request
        }
        let request = frame(&mut socket).await;
        assert_eq!(i16::from_be_bytes(request[0..2].try_into().unwrap()), 18);
        assert_eq!(i16::from_be_bytes(request[2..4].try_into().unwrap()), 4);
        let versions = crate::protocol::api::ApiVersionsResponse {
            error_code: 0,
            api_keys: vec![
                crate::protocol::api::ApiVersion {
                    api_key: crate::protocol::api_keys::FIND_COORDINATOR,
                    min_version: 0,
                    max_version: 6,
                },
                crate::protocol::api::ApiVersion {
                    api_key: crate::protocol::api_keys::SASL_HANDSHAKE,
                    min_version: 0,
                    max_version: 1,
                },
                crate::protocol::api::ApiVersion {
                    api_key: crate::protocol::api_keys::SASL_AUTHENTICATE,
                    min_version: 0,
                    max_version: 2,
                },
            ],
            throttle_time_ms: 0,
            supported_features: Vec::new(),
            finalized_features_epoch: None,
            finalized_features: Vec::new(),
            zk_migration_ready: false,
        };
        let mut body = bytes::BytesMut::new();
        crate::protocol::api::encode_api_versions_response(&mut body, 4, &versions).unwrap();
        socket
            .write_i32(i32::try_from(4 + body.len()).unwrap())
            .await
            .unwrap();
        socket.write_all(&request[4..8]).await.unwrap();
        socket.write_all(&body).await.unwrap();
        let request = frame(&mut socket).await;
        assert_eq!(i16::from_be_bytes(request[0..2].try_into().unwrap()), 17);
        socket
    }

    use std::collections::{HashMap, HashSet};

    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn copying_many_rebalance_partitions_does_not_hold_the_caller() {
        let pairs: Vec<(String, i32)> = (0..2_000_000)
            .map(|partition| ("orders".to_string(), partition))
            .collect();
        let elapsed = {
            let mut work = std::pin::pin!(TopicPartition::list_from_cooperative(&pairs));
            let started = std::time::Instant::now();
            tokio::select! {
                _ = &mut work => started.elapsed(),
                _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => started.elapsed(),
            }
        };
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "copying rebalance partitions held the caller for {elapsed:?}"
        );
        let sample = vec![
            ("orders".to_string(), 1),
            ("payments".to_string(), 2),
            ("orders".to_string(), 1),
        ];
        let copied = TopicPartition::list_from_cooperative(&sample).await;
        assert_eq!(
            copied,
            vec![
                TopicPartition::new("orders", 1),
                TopicPartition::new("payments", 2),
                TopicPartition::new("orders", 1),
            ]
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cloning_many_topic_partitions_does_not_hold_the_caller() {
        let partitions: Vec<crate::protocol::api::PartitionMetadata> = (0..2_000_000)
            .map(|index| crate::protocol::api::PartitionMetadata {
                error_code: 0,
                partition_index: index,
                leader_id: 1,
                leader_epoch: 1,
                replica_nodes: Vec::new(),
                isr_nodes: Vec::new(),
                offline_replicas: Vec::new(),
            })
            .collect();
        let topic = crate::protocol::api::TopicMetadata {
            error_code: 0,
            name: Some("orders".into()),
            topic_id: [0; 16],
            is_internal: false,
            partitions,
            topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        };
        let mut image = MetadataResponse::blank();
        image.topics = vec![topic];
        let stored = parking_lot::Mutex::new(image);
        let started = std::time::Instant::now();
        tokio::select! {
            _ = snapshot_named_topics(&stored, "orders") => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        assert!(
            started.elapsed() < std::time::Duration::from_millis(80),
            "cloning topic partitions held the caller for {:?}",
            started.elapsed()
        );
        let mut sample = MetadataResponse::blank();
        sample.topics = vec![crate::protocol::api::TopicMetadata {
            error_code: 0,
            name: Some("orders".into()),
            topic_id: [1; 16],
            is_internal: false,
            partitions: vec![crate::protocol::api::PartitionMetadata {
                error_code: 0,
                partition_index: 3,
                leader_id: 4,
                leader_epoch: 1,
                replica_nodes: Vec::new(),
                isr_nodes: Vec::new(),
                offline_replicas: Vec::new(),
            }],
            topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        }];
        let copied = snapshot_named_topics(&parking_lot::Mutex::new(sample), "orders").await;
        let kept = copied.first().expect("orders");
        assert_eq!(kept.name.as_deref(), Some("orders"));
        assert_eq!(kept.topic_id, [1; 16]);
        assert_eq!(kept.partitions.len(), 1);
        assert_eq!(
            kept.partitions.first().map(|part| part.partition_index),
            Some(3)
        );
        assert_eq!(kept.partitions.first().map(|part| part.leader_id), Some(4));
        assert!(snapshot_named_topics(
            &parking_lot::Mutex::new(MetadataResponse::blank()),
            "orders"
        )
        .await
        .is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn copying_many_partition_infos_does_not_hold_the_caller() {
        let partitions: Vec<crate::protocol::api::PartitionMetadata> = (0..2_000_000)
            .map(|index| crate::protocol::api::PartitionMetadata {
                error_code: 0,
                partition_index: index,
                leader_id: 1,
                leader_epoch: 1,
                replica_nodes: Vec::new(),
                isr_nodes: Vec::new(),
                offline_replicas: Vec::new(),
            })
            .collect();
        let md = MetadataResponse {
            throttle_time_ms: 0,
            brokers: Vec::new(),
            cluster_id: None,
            controller_id: 1,
            topics: vec![crate::protocol::api::TopicMetadata {
                error_code: 0,
                name: Some("orders".into()),
                topic_id: [0; 16],
                is_internal: false,
                partitions,
                topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
            }],
            cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
            error_code: 0,
        };
        let started = std::time::Instant::now();
        tokio::select! {
            _ = partition_infos_from_cooperative(&md, None) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        assert!(
            started.elapsed() < std::time::Duration::from_millis(80),
            "listing partition infos held the caller for {:?}",
            started.elapsed()
        );
        let mut sample = MetadataResponse::blank();
        sample.topics = vec![crate::protocol::api::TopicMetadata {
            error_code: 0,
            name: Some("orders".into()),
            topic_id: [0; 16],
            is_internal: false,
            partitions: vec![crate::protocol::api::PartitionMetadata {
                error_code: 0,
                partition_index: 3,
                leader_id: 4,
                leader_epoch: 1,
                replica_nodes: Vec::new(),
                isr_nodes: Vec::new(),
                offline_replicas: Vec::new(),
            }],
            topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        }];
        let listed = partition_infos_from_cooperative(&sample, None)
            .await
            .unwrap();
        let info = listed.first().expect("orders");
        assert_eq!(info.topic(), "orders");
        assert_eq!(info.partition(), 3);
        assert_eq!(info.leader(), 4);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouping_many_offset_leaders_does_not_hold_the_caller() {
        let queries: Vec<(&str, i32, i64)> =
            (0..2_000_000).map(|index| ("orders", index, 0)).collect();
        let pending: Vec<usize> = (0..queries.len()).collect();
        let mut slots = vec![None; queries.len()];
        let cluster = Cluster::default();
        let started = std::time::Instant::now();
        {
            let grouping =
                Consumer::group_offset_query_leaders(&cluster, &queries, &pending, &mut slots);
            tokio::pin!(grouping);
            tokio::select! {
                _ = &mut grouping => {}
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
            }
            assert!(
                started.elapsed() < std::time::Duration::from_millis(80),
                "grouping offset leaders held the caller for {:?}",
                started.elapsed()
            );
        }
        let mut known = Cluster::default();
        let mut image = MetadataResponse::blank();
        image.brokers = vec![crate::protocol::api::Broker::new(
            4,
            "127.0.0.1",
            9092,
            None,
        )];
        image.topics = vec![crate::protocol::api::TopicMetadata::new(
            0,
            "orders",
            false,
            vec![crate::protocol::api::PartitionMetadata {
                error_code: 0,
                partition_index: 0,
                leader_id: 4,
                leader_epoch: 1,
                replica_nodes: Vec::new(),
                isr_nodes: Vec::new(),
                offline_replicas: Vec::new(),
            }],
        )];
        known.apply_image(&image, 1).await;
        let sample = [("orders", 0, 0i64), ("payments", 0, 0)];
        let mut sample_slots = vec![None, None];
        let grouped =
            Consumer::group_offset_query_leaders(&known, &sample, &[0, 1], &mut sample_slots).await;
        assert_eq!(grouped.get(&4).map(Vec::as_slice), Some(&[0usize][..]));
        assert!(matches!(
            sample_slots.get(1),
            Some(Some(Err(Error::UnknownTopic(name)))) if name == "payments"
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn preparing_many_fetch_partitions_does_not_hold_the_caller() {
        let topic = Arc::<str>::from("orders");
        let partitions: Vec<crate::protocol::fetch::FetchPartition> = (0..200_000)
            .map(|index| {
                crate::protocol::fetch::FetchPartition::partition_data(
                    index, 0, -1, 1_048_576, None, None,
                )
            })
            .collect();
        let plan = [PlannedFetch {
            topic: &topic,
            topic_id: [0; 16],
            partitions: &partitions,
        }];
        let mut session = BrokerFetchSession::default();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = session.prepare(&plan, 12) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "preparing fetch partitions held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn validating_many_fetch_topics_does_not_hold_the_caller() {
        let count = 200_000;
        let mut session = BrokerFetchSession::default();
        let mut topics = Vec::with_capacity(count);
        for index in 0..count {
            let name = format!("topic-{index}");
            let topic: Arc<str> = Arc::from(name.as_str());
            let mut parts = SessionParts::new();
            let _stored = parts.insert(
                0,
                SessionPartition {
                    id: [0; 16],
                    data: crate::protocol::fetch::FetchPartition::partition_data(
                        0, 0, -1, 1_048_576, None, None,
                    ),
                    stamp: 0,
                },
            );
            let _previous = session.partitions.insert(topic, parts);
            topics.push(crate::protocol::fetch::FetchedTopic {
                topic: name,
                topic_id: [0; 16],
                partitions: vec![
                    crate::protocol::fetch::FetchedPartition::partition_response(0, 0),
                ],
            });
        }
        let started = std::time::Instant::now();
        let mut metadata = fetch_metadata_budget();
        tokio::select! {
            validated = session.validate_partitions(&topics, 12, true, &mut metadata) => {
                validated.unwrap_or_else(|error| panic!("{error}"));
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "validating fetch topics held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn scheduling_many_parallel_dials_does_not_hold_the_caller() {
        // 8_192 leaders: scanning dials held the caller 125ms. 20_000 held it 782ms.
        let queue: Vec<i32> = (0..20_000).collect();
        let connected = HashSet::from([7]);
        let mut dial_ids = HashSet::new();
        let mut dials = Vec::new();
        let started = std::time::Instant::now();
        tokio::select! {
            () = async {
                for &node in queue.iter().rev() {
                    if parallel_fetch_target_seen(&connected, &dial_ids, node) {
                        continue;
                    }
                    let _ = dial_ids.insert(node);
                    dials.push(node);
                }
                for &node in queue.iter().rev() {
                    if parallel_fetch_target_seen(&connected, &dial_ids, node) {
                        continue;
                    }
                    dials.push(node);
                }
            } => {
                assert_eq!(dials.len(), 19_999);
                assert_eq!(dials.first().copied(), Some(19_999));
                assert!(!dials.contains(&7));
                assert_eq!(dials.last().copied(), Some(0));
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "scheduling parallel dials held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn enqueueing_many_leaders_does_not_hold_the_caller() {
        // 8_192 leaders: scanning the queue held the caller 125ms.
        // 20_000 leaders held it 782ms.
        let leaders: Vec<i32> = (0..20_000).collect();
        let mut queue = Vec::new();
        let mut queued = HashSet::new();
        let connected = HashSet::from([7]);
        let started = std::time::Instant::now();
        tokio::select! {
            () = async {
                enqueue_missing_leaders(&mut queue, &mut queued, &connected, leaders.iter().copied());
                enqueue_missing_leaders(&mut queue, &mut queued, &connected, leaders.iter().copied());
            } => {
                assert_eq!(queue.len(), 19_999);
                assert_eq!(queue.first().copied(), Some(0));
                assert!(!queue.contains(&7));
                assert_eq!(queue.last().copied(), Some(19_999));
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "enqueueing leaders held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn remembering_many_nodes_does_not_hold_the_caller() {
        // 8_192 distinct nodes held the caller 125ms. 20_000 held it 782ms.
        let mut nodes = Vec::new();
        let mut seen = HashSet::new();
        Consumer::remember_node(&mut nodes, &mut seen, 4);
        Consumer::remember_node(&mut nodes, &mut seen, 4);
        assert_eq!(nodes, vec![4]);
        nodes.clear();
        seen.clear();
        let started = std::time::Instant::now();
        tokio::select! {
            () = async {
                for id in 0..20_000 {
                    Consumer::remember_node(&mut nodes, &mut seen, id);
                }
            } => {
                assert_eq!(nodes.len(), 20_000);
                assert_eq!(nodes.first().copied(), Some(0));
                assert_eq!(nodes.last().copied(), Some(19_999));
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "remembering nodes held the caller for {elapsed:?}"
        );
    }

    fn many_fetched(count: i64) -> Vec<FetchedRecord> {
        let topic = TopicName::from("orders");
        let value = Bytes::from_static(b"x");
        let mut records = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
        for offset in 0..count {
            records.push(FetchedRecord {
                topic: topic.clone(),
                partition: 0,
                offset,
                timestamp: 1,
                timestamp_type: TimestampType::CreateTime,
                key: None,
                value: Some(value.clone()),
                headers: Vec::new(),
                leader_epoch: Some(4),
            });
        }
        records
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_many_held_fetches_does_not_hold_the_caller() {
        let mut retained = PartitionMap::new();
        let batches: std::collections::VecDeque<crate::protocol::records::EncodedBatch> = (0
            ..16_000_000)
            .map(|_| crate::protocol::records::EncodedBatch::test_tiny())
            .collect();
        let _ = retained.insert_owned(
            TopicName::from("orders"),
            0,
            HeldFetch {
                replay: HeldReplay::Whole,
                log_start_offset: -1,
                high_watermark: -1,
                last_stable_offset: 1,
                batches,
            },
        );
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move { drop_held_fetches(&mut retained).await });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        worker.abort();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "dropping held fetches held the caller for {elapsed:?}"
        );
        let mut few = PartitionMap::new();
        let _ = few.insert_owned(
            TopicName::from("orders"),
            1,
            HeldFetch {
                replay: HeldReplay::Whole,
                log_start_offset: -1,
                high_watermark: -1,
                last_stable_offset: 2,
                batches: std::collections::VecDeque::from([
                    crate::protocol::records::EncodedBatch::test_tiny(),
                ]),
            },
        );
        drop_held_fetches(&mut few).await;
        assert!(few.topics.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reading_many_next_offsets_does_not_hold_the_caller() {
        let records = ConsumerRecords::from(many_fetched(4_000_000));
        let started = std::time::Instant::now();
        let finished = tokio::select! {
            offsets = records.next_offsets_async() => Some(offsets),
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => None,
        };
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "reading next offsets held the caller for {elapsed:?}"
        );
        let offsets = match finished {
            Some(offsets) => offsets,
            None => records.next_offsets_async().await,
        };
        let next = offsets.first().map(|(partition, metadata)| {
            (
                partition.partition,
                metadata.offset(),
                metadata.leader_epoch(),
            )
        });
        assert_eq!(next, Some((0, 4_000_000, Some(4))));
        let parts = records.partitions_async().await;
        assert_eq!(parts.len(), 1);
        let mut later = rec("a", 0, 8);
        later.leader_epoch = Some(9);
        let interleaved = ConsumerRecords::from(vec![rec("a", 0, 1), rec("b", 0, 4), later]);
        assert_eq!(
            interleaved.next_offsets_async().await,
            vec![
                (
                    TopicPartition::new("a", 0),
                    OffsetAndMetadata::new(9).with_leader_epoch(9)
                ),
                (TopicPartition::new("b", 0), OffsetAndMetadata::new(5)),
            ]
        );
        let at_end = ConsumerRecords::from(vec![rec("a", 0, i64::MAX)]);
        assert!(at_end.next_offsets_async().await.is_empty());
        assert_eq!(
            at_end.partitions_async().await,
            vec![TopicPartition::new("a", 0)]
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn clearing_many_pending_records_does_not_hold_the_caller() {
        let mut pending = PendingRecords::new();
        let _ = pending.partitions.insert_owned(
            TopicName::from("orders"),
            0,
            std::collections::VecDeque::from(many_fetched(4_000_000)),
        );
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move { pending.clear_records().await });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        worker.abort();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "clearing pending records held the caller for {elapsed:?}"
        );
        let mut few = PendingRecords::new();
        let _ = few.partitions.insert_owned(
            TopicName::from("orders"),
            0,
            std::collections::VecDeque::from(many_fetched(2)),
        );
        few.order.push_back(PendingRun {
            topic: TopicName::from("orders"),
            partition: 0,
            count: 2,
        });
        few.clear_records().await;
        assert!(few.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn delivering_many_records_does_not_hold_the_caller() {
        let records = ConsumerRecords::from(many_fetched(4_000_000));
        let started = std::time::Instant::now();
        let delivered = deliver_records(
            &crate::interceptor::ConsumerInterceptors::default(),
            records,
        );
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "delivering records held the caller for {elapsed:?}"
        );
        assert_eq!(delivered.count(), 4_000_000);
        drop(delivered);
        struct KeepFirst;
        impl crate::interceptor::ConsumerInterceptor for KeepFirst {
            fn on_consume(&self, mut recs: Vec<FetchedRecord>) -> Vec<FetchedRecord> {
                recs.truncate(1);
                recs
            }
        }
        let mut interceptors = crate::interceptor::ConsumerInterceptors::default();
        interceptors.push(KeepFirst);
        let delivered = deliver_records(&interceptors, ConsumerRecords::from(many_fetched(2)));
        assert_eq!(delivered.count(), 1);
        assert_eq!(
            delivered.records.first().map(|record| record.offset),
            Some(0)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn noting_many_returned_totals_does_not_hold_the_caller() {
        let mut totals = HashMap::new();
        for index in 0..500_000 {
            let name: Arc<str> = Arc::from(format!("t{index}"));
            let _ = totals.insert(name, (1u64, 1u64));
        }
        let mut metrics = HashMap::new();
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move {
            note_returned_totals(
                &mut totals,
                &mut metrics,
                500_000,
                std::time::Duration::from_millis(1),
            )
            .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        worker.abort();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "noting returned totals held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn summing_many_returned_records_does_not_hold_the_caller() {
        let recs = many_fetched(4_000_000);
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move {
            let mut metrics: HashMap<Arc<str>, crate::metrics::FetchTopicTracker> = HashMap::new();
            account_fetched_delivery(&mut metrics, &recs, std::time::Duration::from_millis(1)).await
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        worker.abort();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "summing returned records held the caller for {elapsed:?}"
        );
        let one = many_fetched(1);
        let mut metrics: HashMap<Arc<str>, crate::metrics::FetchTopicTracker> = HashMap::new();
        let bytes =
            account_fetched_delivery(&mut metrics, &one, std::time::Duration::from_millis(1)).await;
        assert_eq!(bytes, 1);
        assert_eq!(
            metrics
                .get("orders")
                .map(|tracker| tracker.snapshot(String::new()).records_fetched),
            Some(1)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn summing_many_restored_records_does_not_hold_the_caller() {
        let records = many_fetched(4_000_000);
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move { sum_fetched_bytes(&records).await });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        worker.abort();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "summing restored records held the caller for {elapsed:?}"
        );
        let one = many_fetched(1);
        assert_eq!(sum_fetched_bytes(&one).await, 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn releasing_many_unassigned_records_does_not_hold_the_caller() {
        let mut pending = PendingRecords::new();
        let records = many_fetched(4_000_000);
        let _ = pending.partitions.insert_owned(
            TopicName::from("orders"),
            0,
            std::collections::VecDeque::from(records),
        );
        let assigned = PartitionMap::new();
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move {
            let mut bytes = 4_000_000;
            pending.retain_assigned(&assigned, &mut bytes).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        worker.abort();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "releasing unassigned records held the caller for {elapsed:?}"
        );
        let mut few = PendingRecords::new();
        let _ = few.partitions.insert_owned(
            TopicName::from("orders"),
            1,
            std::collections::VecDeque::from(many_fetched(1)),
        );
        let _ = few.partitions.insert_owned(
            TopicName::from("payments"),
            2,
            std::collections::VecDeque::from(many_fetched(1)),
        );
        let mut keep = PartitionMap::new();
        let _ = keep.insert("orders", 1, ());
        let mut bytes = 2;
        few.retain_assigned(&keep, &mut bytes).await;
        assert_eq!(bytes, 1);
        assert!(few.partitions.contains("orders", 1));
        assert!(!few.partitions.contains("payments", 2));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn accounting_many_dropped_records_does_not_hold_the_caller() {
        let mut pending = PendingRecords::new();
        let records = many_fetched(4_000_000);
        let _ = pending.partitions.insert_owned(
            TopicName::from("orders"),
            0,
            std::collections::VecDeque::from(records),
        );
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move {
            let mut bytes = 4_000_000;
            pending.drop_partitions(&[("orders", 0)], &mut bytes).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        worker.abort();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "accounting dropped records held the caller for {elapsed:?}"
        );
        let mut few = PendingRecords::new();
        let _ = few.partitions.insert_owned(
            TopicName::from("orders"),
            0,
            std::collections::VecDeque::from(vec![many_fetched(1).remove(0)]),
        );
        let _ = few.partitions.insert_owned(
            TopicName::from("payments"),
            1,
            std::collections::VecDeque::from(many_fetched(1)),
        );
        let mut bytes = 2;
        few.drop_partitions(&[("orders", 0)], &mut bytes).await;
        assert_eq!(bytes, 1);
        assert!(few.partitions.contains("payments", 1));
        assert!(!few.partitions.contains("orders", 0));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retaining_many_held_fetches_does_not_hold_the_caller() {
        let name = TopicName::from("orders");
        let mut retained = PartitionMap::new();
        for partition in 0..2_000_000 {
            let _ = retained.insert_owned(
                name.clone(),
                partition,
                HeldFetch {
                    replay: HeldReplay::Whole,
                    log_start_offset: -1,
                    high_watermark: -1,
                    last_stable_offset: 1,
                    batches: std::collections::VecDeque::new(),
                },
            );
        }
        let mut assigned = PartitionMap::new();
        for partition in 0..2_000_000 {
            let _ = assigned.insert("orders", partition, ());
        }
        let mut retained_bytes = 0usize;
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move {
            retain_held_topics(&mut retained, &mut retained_bytes, &assigned).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        worker.abort();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "retaining held fetches held the caller for {elapsed:?}"
        );
        let mut sample = PartitionMap::new();
        let _ = sample.insert_owned(
            TopicName::from("orders"),
            1,
            HeldFetch {
                replay: HeldReplay::Whole,
                log_start_offset: -1,
                high_watermark: -1,
                last_stable_offset: 1,
                batches: std::collections::VecDeque::new(),
            },
        );
        let _ = sample.insert_owned(
            TopicName::from("orders"),
            2,
            HeldFetch {
                replay: HeldReplay::Whole,
                log_start_offset: -1,
                high_watermark: -1,
                last_stable_offset: 1,
                batches: std::collections::VecDeque::new(),
            },
        );
        let mut keep = PartitionMap::new();
        let _ = keep.insert("orders", 1, ());
        let mut bytes = 0usize;
        retain_held_topics(&mut sample, &mut bytes, &keep).await;
        assert!(sample.contains("orders", 1));
        assert!(!sample.contains("orders", 2));
    }

    #[tokio::test]
    async fn cancelling_retained_fetch_cleanup_preserves_frames_and_their_charge() {
        let mut retained = PartitionMap::new();
        let mut assigned = PartitionMap::new();
        let mut bytes = 0;
        for partition in 0..2048 {
            let count = if partition == 0 { 4096 } else { 1 };
            let batches: VecDeque<_> = (0..count).map(|_| EncodedBatch::test_tiny()).collect();
            bytes += batches.iter().map(EncodedBatch::framed_len).sum::<usize>();
            let _ = retained.insert(
                "orders",
                partition,
                HeldFetch {
                    replay: HeldReplay::Whole,
                    log_start_offset: -1,
                    high_watermark: -1,
                    last_stable_offset: 1,
                    batches,
                },
            );
            if partition != 0 {
                let _ = assigned.insert("orders", partition, ());
            }
        }
        let kept_bytes = 2047 * EncodedBatch::test_tiny().framed_len();
        // Stop during key discovery, then again after the first batch cleanup slice.
        for polls in [1, 3] {
            {
                let mut cleanup =
                    std::pin::pin!(retain_held_topics(&mut retained, &mut bytes, &assigned));
                for _ in 0..polls {
                    tokio::select! {
                        biased;
                        () = &mut cleanup => panic!("cleanup finished before cancellation"),
                        () = std::future::ready(()) => {}
                    }
                }
            }
            for partition in 1..2048 {
                assert_eq!(retained.get("orders", partition).unwrap().batches.len(), 1);
            }
            let remaining = retained.get("orders", 0).unwrap().batches.len();
            assert_eq!(remaining, if polls == 1 { 4096 } else { 3072 });
            assert_eq!(
                bytes,
                kept_bytes + remaining * EncodedBatch::test_tiny().framed_len()
            );
        }
        retain_held_topics(&mut retained, &mut bytes, &assigned).await;
        assert_eq!(bytes, kept_bytes);
        assert!(!retained.contains("orders", 0));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn prepending_many_pending_runs_does_not_hold_the_caller() {
        let topic = TopicName::from("orders");
        let staged: std::collections::VecDeque<PendingRun> = (0..4_000_000)
            .map(|partition| PendingRun {
                topic: topic.clone(),
                partition,
                count: 1,
            })
            .collect();
        let mut pending = PendingRecords::new();
        let elapsed = {
            let mut work = std::pin::pin!(pending.prepend_staged(staged));
            let started = std::time::Instant::now();
            tokio::select! {
                _ = &mut work => started.elapsed(),
                _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => started.elapsed(),
            }
        };
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "prepending pending runs held the caller for {elapsed:?}"
        );
        let mut few = PendingRecords::new();
        let mut sample = std::collections::VecDeque::new();
        sample.push_back(PendingRun {
            topic: TopicName::from("orders"),
            partition: 1,
            count: 2,
        });
        sample.push_back(PendingRun {
            topic: TopicName::from("orders"),
            partition: 4,
            count: 1,
        });
        few.prepend_staged(sample).await;
        assert_eq!(few.order.front().map(|run| run.partition), Some(1));
        assert_eq!(few.order.back().map(|run| run.partition), Some(4));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn counting_many_pending_runs_does_not_hold_the_caller() {
        let topic = TopicName::from("orders");
        let mut pending = PendingRecords::new();
        pending.order = (0..2_000_000)
            .map(|partition| PendingRun {
                topic: topic.clone(),
                partition,
                count: 1,
            })
            .collect();
        let mut paused = PartitionMap::new();
        for partition in 0..2_000_000 {
            let _ = paused.insert("orders", partition, ());
        }
        let mut bytes = 0usize;
        let started = std::time::Instant::now();
        let mut totals = FetchTotals::new();
        tokio::select! {
            _ = pending.drain(&paused, 1, &mut bytes, &mut totals) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "counting pending runs held the caller for {elapsed:?}"
        );
        let mut few = PendingRecords::new();
        few.order.push_back(PendingRun {
            topic: TopicName::from("orders"),
            partition: 1,
            count: 4,
        });
        few.order.push_back(PendingRun {
            topic: TopicName::from("orders"),
            partition: 2,
            count: 3,
        });
        let mut paused_few = PartitionMap::new();
        let _ = paused_few.insert("orders", 2, ());
        assert_eq!(few.count_runnable(&paused_few, usize::MAX).await, 4);
        assert_eq!(few.count_runnable(&paused_few, 2).await, 2);
    }

    #[tokio::test]
    async fn a_capped_drain_returns_the_ready_prefix_without_walking_later_runs() {
        let mut records = many_fetched(4096);
        for record in &mut records {
            record.partition = i32::from(record.offset % 2 != 0);
        }
        let mut pending = PendingRecords::new();
        let _spare = pending.extend_reusing(records).await;
        let mut bytes = 4096;
        let mut totals = FetchTotals::new();
        let paused = PartitionMap::new();
        let first = tokio::select! {
            biased;
            records = pending.drain(&paused, 1, &mut bytes, &mut totals) => records,
            () = std::future::ready(()) => panic!("a one-record poll scanned the queued suffix"),
        };
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].offset, 0);
        assert_eq!(bytes, 4095);
        assert_eq!(totals.get("orders"), Some(&(1, 1)));
        assert_eq!(pending.order.len(), 4095);
    }

    #[tokio::test]
    async fn canceled_bulk_assignment_during_metadata_keeps_the_previous_position_and_identity() {
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let conn = BrokerConn::connect(&addr, "assign-many", Duration::from_secs(2))
            .await
            .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
        consumer.metadata_version = 9;
        let topic: Arc<str> = Arc::from("orders");
        consumer.push_assigned(Arc::clone(&topic), 3, 71);
        consumer.set_last_fetched_epoch("orders", 3, 8);
        let _ = consumer
            .assigned_topic_ids
            .entry(topic)
            .or_default()
            .insert(3, [7; 16]);
        let (mut peer, _) = listener.accept().await.unwrap();
        // An independent peer receives Metadata and never replies. Cancel only
        // after the request has left the client.
        tokio::select! {
            biased;
            result = consumer.assign_many([(TopicPartition::new("replacement", 1), 42)]) => panic!("completed before reply: {result:?}"),
            header = async {
                let mut frame = [0u8; 6];
                let _ = peer.read_exact(&mut frame).await.unwrap();
                frame
            } => assert_eq!(i16::from_be_bytes([header[4], header[5]]), METADATA)
        }
        assert_eq!(
            consumer.assignment(),
            vec![TopicPartition::new("orders", 3)]
        );
        assert_eq!(consumer.position("orders", 3).unwrap(), 71);
        assert_eq!(consumer.fetched_epochs, [8]);
        assert_eq!(consumer.assigned_topic_ids["orders"][&3], [7; 16]);
    }

    #[tokio::test]
    async fn canceled_assignment_preserves_buffered_fetch_order_for_other_partitions() {
        use crate::protocol::api::{PartitionMetadata, TopicMetadata};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let conn = crate::net::BrokerConn::connect(&address, "test", Duration::from_secs(2))
            .await
            .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
        let mut metadata = MetadataResponse::blank();
        let partitions = (0..3)
            .map(|id| PartitionMetadata::new(0, id, Some(1), Some(1), vec![1], vec![1], vec![]))
            .collect();
        metadata
            .topics
            .push(TopicMetadata::new(0, "orders", false, partitions));
        consumer.cluster.apply_image(&metadata, 12).await;
        consumer.metadata = Some(metadata);
        for partition in 0..3 {
            consumer.assign("orders", partition, 0).await.unwrap();
        }

        let mut records = many_fetched(3000);
        for record in &mut records {
            record.partition = if matches!(record.offset, 47 | 2080) {
                2
            } else {
                i32::from(record.offset % 2 != 0)
            };
        }
        let expected: Vec<_> = records
            .iter()
            .filter(|r| r.partition != 2)
            .map(|r| (r.partition, r.offset))
            .collect();
        consumer.buffered_bytes = sum_fetched_bytes(&records).await;
        let _spare = consumer.pending.extend_reusing(records).await;

        // Stop the actual assign future at the first yield while pruning queue order.
        tokio::select! {
            biased;
            result = consumer.assign("orders", 2, 100) => panic!("scan finished before yielding: {result:?}"),
            () = std::future::ready(()) => {}
        }
        assert_eq!(consumer.buffered_bytes, 2999); // The later revoked run has not been visited.
        consumer.assign("orders", 2, 100).await.unwrap();
        let delivered = consumer.fetch().await.unwrap();
        let actual: Vec<_> = delivered.iter().map(|r| (r.partition, r.offset)).collect();
        assert_eq!(actual.len(), expected.len());
        assert_eq!(actual, expected);
        assert_eq!(consumer.buffered_bytes, 0);

        // Cancel inside a single large revoked queue, before order pruning
        // used to start. Record ownership and its byte charge must agree.
        let mut records = many_fetched(4096);
        for record in &mut records {
            record.partition = if record.offset < 2048 {
                2
            } else {
                i32::from(record.offset % 2 != 0)
            };
        }
        let expected: Vec<_> = records
            .iter()
            .filter(|r| r.partition != 2)
            .map(|r| (r.partition, r.offset))
            .collect();
        consumer.buffered_bytes = sum_fetched_bytes(&records).await;
        let _spare = consumer.pending.extend_reusing(records).await;
        for _ in 0..2 {
            tokio::select! {
                biased;
                result = consumer.assign("orders", 2, 200) => panic!("assignment completed before cancellation: {result:?}"),
                () = std::future::ready(()) => {}
            }
            let live_bytes: usize = consumer
                .pending
                .partitions
                .topics
                .values()
                .flat_map(|partitions| partitions.values())
                .flatten()
                .map(record_bytes)
                .sum();
            assert_eq!(consumer.buffered_bytes, live_bytes);
        }
        consumer.assign("orders", 2, 200).await.unwrap();
        let delivered = consumer.fetch().await.unwrap();
        assert_eq!(
            delivered
                .iter()
                .map(|r| (r.partition, r.offset))
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(consumer.buffered_bytes, 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn scanning_many_pending_runs_does_not_hold_the_caller() {
        let topic = TopicName::from("orders");
        let mut pending = PendingRecords::new();
        pending.order = (0..2_000_000)
            .map(|partition| PendingRun {
                topic: topic.clone(),
                partition,
                count: 1,
            })
            .collect();
        let mut bytes = 0;
        let started = std::time::Instant::now();
        tokio::select! {
            _ = pending.drop_partitions(&[("orders", 0)], &mut bytes) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "dropping pending runs held the caller for {elapsed:?}"
        );
        let mut few = PendingRecords::new();
        few.order.push_back(PendingRun {
            topic: TopicName::from("orders"),
            partition: 1,
            count: 1,
        });
        few.order.push_back(PendingRun {
            topic: TopicName::from("payments"),
            partition: 0,
            count: 1,
        });
        few.order.push_back(PendingRun {
            topic: TopicName::from("orders"),
            partition: 3,
            count: 1,
        });
        few.drop_partitions(&[("orders", 1)], &mut bytes).await;
        assert_eq!(few.order.len(), 2);
        assert_eq!(few.order.front().map(|run| run.partition), Some(0));
        assert_eq!(few.order.back().map(|run| run.partition), Some(3));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retaining_many_pending_runs_does_not_hold_the_caller() {
        let topic = TopicName::from("orders");
        let mut pending = PendingRecords::new();
        pending.order = (0..2_000_000)
            .map(|partition| PendingRun {
                topic: topic.clone(),
                partition,
                count: 1,
            })
            .collect();
        let mut assigned = PartitionMap::new();
        for partition in 0..2_000_000 {
            let _ = assigned.insert("orders", partition, ());
        }
        let mut bytes = 0;
        let started = std::time::Instant::now();
        tokio::select! {
            _ = pending.retain_assigned(&assigned, &mut bytes) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "retaining pending runs held the caller for {elapsed:?}"
        );
        let mut few = PendingRecords::new();
        few.order.push_back(PendingRun {
            topic: TopicName::from("orders"),
            partition: 1,
            count: 1,
        });
        few.order.push_back(PendingRun {
            topic: TopicName::from("payments"),
            partition: 2,
            count: 1,
        });
        few.order.push_back(PendingRun {
            topic: TopicName::from("orders"),
            partition: 3,
            count: 1,
        });
        let mut keep = PartitionMap::new();
        let _ = keep.insert("orders", 1, ());
        let _ = keep.insert("orders", 3, ());
        few.retain_assigned(&keep, &mut bytes).await;
        assert_eq!(few.order.len(), 2);
        assert_eq!(few.order.front().map(|run| run.partition), Some(1));
        assert_eq!(few.order.back().map(|run| run.partition), Some(3));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_many_fetched_records_at_cursors_does_not_hold_the_caller() {
        let mut records = many_fetched(2_000_000);
        let started = std::time::Instant::now();
        tokio::select! {
            _ = drop_records_at_cursors(&mut records, &[("orders", 0, 1_000_000)]) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "dropping fetched records held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn queueing_many_fetched_records_does_not_hold_the_caller() {
        // 2_000_000 records: queueing a fetch held the caller 1.10s.
        let records = many_fetched(2_000_000);
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move {
            let mut pending = PendingRecords::new();
            let _emptied = pending.extend_reusing(records).await;
            pending
                .partitions
                .get("orders", 0)
                .map(|queue| queue.len())
                .unwrap_or(0)
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        worker.abort();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "queueing fetched records held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn draining_many_fetched_records_does_not_hold_the_caller() {
        // 2_000_000 records: draining the fetch buffer held the caller 257ms.
        let mut pending = PendingRecords::new();
        let _emptied = pending.extend_reusing(many_fetched(2_000_000)).await;
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move {
            let mut bytes = 0usize;
            pending
                .drain(
                    &PartitionMap::new(),
                    usize::MAX,
                    &mut bytes,
                    &mut FetchTotals::new(),
                )
                .await
                .len()
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let elapsed = started.elapsed();
        worker.abort();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "draining fetched records held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn prepending_many_fetched_records_does_not_hold_the_caller() {
        // 2_000_000 records: putting a returned batch back held the caller 1.27s.
        let records = many_fetched(2_000_000);
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move {
            let mut pending = PendingRecords::new();
            pending.prepend(records).await;
            pending
                .partitions
                .get("orders", 0)
                .map(|queue| queue.len())
                .unwrap_or(0)
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let elapsed = started.elapsed();
        worker.abort();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "prepending fetched records held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn copying_many_fetched_records_does_not_hold_the_caller() {
        // 2_000_000 decoded records: copying them into the fetch buffer held the caller 342ms.
        let topic = TopicName::from("orders");
        let value = Bytes::from_static(b"x");
        let mut records = Vec::with_capacity(2_000_000);
        for offset in 0..2_000_000 {
            records.push(crate::protocol::records::Record {
                offset,
                timestamp: 1,
                key: None,
                value: Some(value.clone()),
                headers: Vec::new(),
            });
        }
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move {
            let mut out = Vec::with_capacity(records.len());
            let mut walked = 0usize;
            for rec in records {
                out.push(FetchedRecord {
                    topic: topic.clone(),
                    partition: 0,
                    offset: rec.offset,
                    timestamp: rec.timestamp,
                    timestamp_type: TimestampType::CreateTime,
                    key: rec.key.map(RecordBytes::from),
                    value: rec.value,
                    headers: rec.headers,
                    leader_epoch: Some(4),
                });
                walked = walked.saturating_add(1);
                if walked == 1024 {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
            }
            out.len()
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        worker.abort();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "copying fetched records held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn checking_many_previous_offsets_does_not_hold_the_caller() {
        // 2_000_000 partitions: checking the previous offset held the caller 529ms.
        let mut previous = HashMap::new();
        for partition in 0..2_000_000 {
            let _ = previous.insert(partition, 0i64);
        }
        let started = std::time::Instant::now();
        tokio::select! {
            hits = async {
                let mut hits = 0usize;
                let mut walked = 0usize;
                for partition in 0..2_000_000 {
                    if previous.contains_key(&partition) {
                        hits = hits.saturating_add(1);
                    }
                    walked = walked.saturating_add(1);
                    if walked == 1024 {
                        walked = 0;
                        tokio::task::yield_now().await;
                    }
                }
                hits
            } => {
                assert_eq!(hits, 2_000_000);
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "checking previous offsets held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn remembering_many_assigned_partitions_does_not_hold_the_caller() {
        // 2_000_000 partitions: remembering the assignment held the caller 1.27s.
        let topic: Arc<str> = Arc::from("orders");
        let assigned: Vec<(Arc<str>, i32, i64)> = (0..2_000_000)
            .map(|partition| (Arc::clone(&topic), partition, 0))
            .collect();
        let mut marks: PartitionMap<i64> = PartitionMap::new();
        let started = std::time::Instant::now();
        tokio::select! {
            () = Consumer::extend_assigned_rows(&mut marks, &assigned, |offset| offset) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "remembering assigned partitions held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn indexing_many_live_partitions_does_not_hold_the_caller() {
        // 2_000_000 partitions: indexing the live set held the caller 1.40s.
        let topic: Arc<str> = Arc::from("orders");
        let assigned: Vec<(Arc<str>, i32, i64)> = (0..2_000_000)
            .map(|partition| (Arc::clone(&topic), partition, 0))
            .collect();
        let started = std::time::Instant::now();
        let indexing = Consumer::index_live_partitions(&assigned);
        tokio::pin!(indexing);
        tokio::select! {
            live = &mut indexing => {
                assert_eq!(
                    live.get(topic.as_ref()).map(|parts| parts.len()),
                    Some(2_000_000)
                );
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "indexing live partitions held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn copying_many_positions_does_not_hold_the_caller() {
        // 2_000_000 partitions: copying topic names held the caller 164ms.
        let topic: Arc<str> = Arc::from("orders");
        let parts: Vec<(Arc<str>, i32)> = (0..2_000_000)
            .map(|partition| (Arc::clone(&topic), partition))
            .collect();
        let started = std::time::Instant::now();
        tokio::select! {
            copied = Consumer::collect_topic_partitions(&parts) => {
                assert_eq!(copied.len(), 2_000_000);
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "copying positions held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn indexing_many_assigned_cursors_does_not_hold_the_caller() {
        // 2_000_000 partitions: indexing the assignment held the caller 1.3s.
        let topic: Arc<str> = Arc::from("orders");
        let assigned: Vec<(Arc<str>, i32, i64)> = (0..2_000_000)
            .map(|index| (Arc::clone(&topic), index, 0))
            .collect();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = build_cursor_index(&assigned) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "indexing assigned cursors held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn indexed_cursors_keep_the_partition_slot() {
        let topic: Arc<str> = Arc::from("orders");
        let assigned = vec![(Arc::clone(&topic), 2, 0), (topic, 0, 4)];
        let index = build_cursor_index(&assigned).await;
        let parts = index.get("orders").expect("topic");
        assert_eq!(parts.get(&2).copied(), Some(0));
        assert_eq!(parts.get(&0).copied(), Some(1));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn copying_many_fetched_epochs_does_not_hold_the_caller() {
        // 2_000_000 partitions: copying the epochs held the caller 449ms.
        let slots: HashMap<i32, i32> = (0..2_000_000).map(|index| (index, index)).collect();
        let parts: Vec<(&str, i32)> = (0..2_000_000).map(|index| ("orders", index)).collect();
        let mut out = Vec::new();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = push_fetched_epochs(&mut out, &parts, |_, partition| {
                slots.get(&partition).copied().unwrap_or(-1)
            }) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "copying fetched epochs held the caller for {elapsed:?}"
        );
    }

    #[test]
    fn fetch_duplicate_tables_fail_within_metadata_budget_and_keep_entries() {
        let mut metadata = DecodeMetadataBudget::with_limit(16 * 1024);
        let mut seen = HashSet::new();
        let mut accepted = 0_i32;
        while fetch_hash_set_insert(&mut seen, accepted, &mut metadata).is_ok() {
            accepted += 1;
        }
        assert!(accepted > 0 && accepted < 10_000);
        for index in 0..accepted {
            assert!(seen.contains(&index));
        }
        assert!(!fetch_hash_set_insert(&mut seen, 0, &mut metadata).unwrap());
        let mut metadata = DecodeMetadataBudget::with_limit(16 * 1024);
        let mut map = HashMap::new();
        let mut accepted = 0_i32;
        while fetch_hash_map_insert(&mut map, accepted, accepted, &mut metadata).is_ok() {
            accepted += 1;
        }
        assert!(accepted > 0 && accepted < 10_000);
        for index in 0..accepted {
            assert_eq!(map.get(&index), Some(&index));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn fetch_session_validation_rejects_v12_duplicates_and_bounds_topic_tracking() {
        let mut session = BrokerFetchSession::default();
        let mut parts = SessionParts::new();
        let _ = parts.insert(
            0,
            SessionPartition {
                id: [0; 16],
                data: crate::protocol::fetch::FetchPartition::partition_data(
                    0, 0, -1, 1024, None, None,
                ),
                stamp: 0,
            },
        );
        let _ = session.partitions.insert(Arc::<str>::from("t"), parts);
        let topic = FetchedTopic {
            topic: "t".into(),
            topic_id: [0; 16],
            partitions: vec![
                crate::protocol::fetch::FetchedPartition::partition_response(0, 0),
                crate::protocol::fetch::FetchedPartition::partition_response(0, 0),
            ],
        };
        let mut metadata = DecodeMetadataBudget::with_limit(64 * 1024);
        let error = session
            .validate_partitions(&[topic], 12, true, &mut metadata)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("duplicate partition"));

        let mut many = SessionParts::new();
        for partition in 0..200 {
            let _ = many.insert(
                partition,
                SessionPartition {
                    id: [0; 16],
                    data: crate::protocol::fetch::FetchPartition::partition_data(
                        partition, 0, -1, 1024, None, None,
                    ),
                    stamp: 0,
                },
            );
        }
        let _ = session.partitions.insert(Arc::<str>::from("t"), many);
        let reversed = FetchedTopic {
            topic: "t".into(),
            topic_id: [0; 16],
            partitions: (0..200)
                .rev()
                .map(|partition| {
                    crate::protocol::fetch::FetchedPartition::partition_response(partition, 0)
                })
                .collect(),
        };
        let mut metadata = DecodeMetadataBudget::with_limit(4096);
        assert!(matches!(
            session
                .validate_partitions(&[reversed], 12, true, &mut metadata)
                .await,
            Err(SessionValidationError::Budget(_))
        ));

        let topics: Vec<_> = (0..2000)
            .map(|index| FetchedTopic {
                topic: format!("t-{index}"),
                topic_id: [0; 16],
                partitions: Vec::new(),
            })
            .collect();
        let mut metadata = DecodeMetadataBudget::with_limit(64 * 1024);
        assert!(
            session_response_is_unique(&topics, 12, &HashMap::new(), &mut metadata)
                .await
                .is_err()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn noting_many_fetch_topics_does_not_hold_the_caller() {
        let topics: Vec<FetchedTopic> = (0..2_000_000)
            .map(|index| FetchedTopic {
                topic: format!("topic-{index}"),
                topic_id: [0; 16],
                partitions: Vec::new(),
            })
            .collect();
        let mut repeated = HashSet::new();
        let mut metadata = fetch_metadata_budget();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = note_repeated_fetch_topics(
                &topics,
                |name, _| Ok(Some(Arc::<str>::from(name))),
                &mut repeated,
                &mut metadata,
            ) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        assert!(
            started.elapsed() < std::time::Duration::from_millis(80),
            "noting fetch topics held the caller for {:?}",
            started.elapsed()
        );
        let sample = [
            FetchedTopic {
                topic: "orders".into(),
                topic_id: [0; 16],
                partitions: Vec::new(),
            },
            FetchedTopic {
                topic: "orders".into(),
                topic_id: [0; 16],
                partitions: Vec::new(),
            },
            FetchedTopic {
                topic: "payments".into(),
                topic_id: [0; 16],
                partitions: Vec::new(),
            },
        ];
        let mut noted = HashSet::new();
        let trust = note_repeated_fetch_topics(
            &sample,
            |name, _| Ok(Some(Arc::<str>::from(name))),
            &mut noted,
            &mut fetch_metadata_budget(),
        )
        .await
        .unwrap();
        assert!(trust);
        assert!(noted.contains("orders"));
        assert!(!noted.contains("payments"));
        let mut rejected = HashSet::new();
        let mismatched = note_repeated_fetch_topics(
            &sample,
            |_, _| {
                Err(Error::protocol(
                    "fetch topic id does not match the topic name",
                ))
            },
            &mut rejected,
            &mut fetch_metadata_budget(),
        )
        .await
        .unwrap();
        assert!(!mismatched);
        assert!(rejected.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouping_many_epoch_requests_does_not_hold_the_caller() {
        // 2_000_000 partitions: grouping the request held the caller 401ms.
        let parts: Vec<(&str, i32)> = (0..2_000_000).map(|index| ("orders", index)).collect();
        let fetched = vec![1i32; parts.len()];
        let cluster = Cluster::default();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = offset_for_leader_epoch_topics(&cluster, &fetched, &parts) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "grouping leader epochs held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn applying_many_epoch_offsets_does_not_hold_the_caller() {
        use crate::protocol::epoch::{EpochEndOffset, OffsetForLeaderTopicResult};
        // 1_000_000 partitions: applying the epochs held the caller 625ms.
        let partitions: Vec<EpochEndOffset> = (0..1_000_000)
            .map(|index| EpochEndOffset::new(0, index, 1, 0))
            .collect();
        let topics = vec![OffsetForLeaderTopicResult::new("orders", partitions)];
        let mut cluster = Cluster::default();
        let started = std::time::Instant::now();
        tokio::select! {
            result = walk_epoch_topics(&mut cluster, &[], &topics, |_, _, _, _| {}) => {
                let _applied = result.unwrap_or_else(|error| panic!("{error}"));
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "applying leader epochs held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn applied_epoch_offsets_keep_the_newer_epoch() {
        use crate::protocol::epoch::{EpochEndOffset, OffsetForLeaderTopicResult};
        let topics = vec![OffsetForLeaderTopicResult::new(
            "orders",
            vec![
                EpochEndOffset::new(0, 0, 4, 10),
                EpochEndOffset::new(0, 0, 2, 10),
            ],
        )];
        let mut cluster = Cluster::default();
        let retry = walk_epoch_topics(&mut cluster, &[("orders", 1)], &topics, |_, _, _, _| {})
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(cluster.leader_epoch("orders", 0), 4);
        assert_eq!(retry, vec![("orders", 1)]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn collecting_many_missing_topics_does_not_hold_the_caller() {
        // Scanning the missing-name list is the same scan that held assignment
        // grouping for 1.2s. Collecting 1_000_000 names without a pause held the
        // caller 781ms.
        let queries: Vec<(String, i32, i64)> = (0..1_000_000)
            .map(|index| (format!("topic-{index}"), 0, 0))
            .collect();
        let pending: Vec<usize> = (0..queries.len()).collect();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = collect_missing_leader_names(&queries, &pending, |_, _| true) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "collecting missing topics held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn missing_topics_keep_the_first_name() {
        let queries = vec![
            ("orders".to_string(), 0, 0),
            ("orders".to_string(), 1, 0),
            ("payments".to_string(), 0, 0),
        ];
        let (names, indexes) =
            collect_missing_leader_names(&queries, &[0, 1, 2], |topic, _| topic == "orders").await;
        assert_eq!(names, vec!["orders"]);
        assert_eq!(indexes, vec![0, 1]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn offset_dials_skip_missing_lookups_and_yield_across_gaps() {
        let pending: Vec<usize> = (0..1028).map(|i| i * 2).collect();
        let all_missing = known_offset_nodes(&pending, &pending, |_| panic!("missing leader"));
        tokio::select! {
            biased;
            nodes = all_missing => assert!(nodes.is_empty()),
            () = std::future::ready(()) => panic!("walked an entirely missing batch"),
        }

        let mut missing = pending[..1024].to_vec();
        missing.push(2050);
        let mut looked_up = Vec::new();
        {
            let mut nodes = std::pin::pin!(known_offset_nodes(&pending, &missing, |index| {
                looked_up.push(index);
                Some(if index == 2052 { 3 } else { 7 })
            }));
            tokio::select! {
                biased;
                _ = &mut nodes => panic!("skipped the yield across missing indexes"),
                () = std::future::ready(()) => {}
            }
            assert_eq!(nodes.await, [7, 3]);
        }
        assert_eq!(looked_up, [2048, 2052, 2054]);
    }
    use crate::protocol::api::ApiVersion;
    use crate::protocol::api_keys::FETCH;

    #[tokio::test(flavor = "current_thread")]
    async fn retiring_a_fetch_session_lets_the_broker_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&open);
        let peer = tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let _started = flag.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 8];
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
            let _left = flag.fetch_sub(1, Ordering::SeqCst);
        });
        let conn = crate::net::BrokerConn::connect(&addr, "fetch-retire", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        retire_fetch_conn(conn).await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "retiring a fetch session left the broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_wakeup_lets_the_leader_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::AsyncReadExt;

        let leader_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let leader_addr = leader_listener.local_addr().unwrap().to_string();
        let other = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other_addr = other.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&open);
        let leader_peer = tokio::spawn(async move {
            let Ok((mut socket, _)) = leader_listener.accept().await else {
                return;
            };
            let _started = flag.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 8];
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
            let _left = flag.fetch_sub(1, Ordering::SeqCst);
        });
        let other_peer = tokio::spawn(async move {
            let Ok((mut socket, _)) = other.accept().await else {
                return;
            };
            let mut buf = [0u8; 8];
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
        });
        let leader =
            crate::net::BrokerConn::connect(&leader_addr, "wakeup-leader", Duration::from_secs(2))
                .await
                .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let bootstrap = crate::net::BrokerConn::connect(
            &other_addr,
            "wakeup-bootstrap",
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), bootstrap);
        let _stored = consumer.conns.insert(1, leader);
        consumer.discard_leader_sockets().await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "a wakeup left the leader blocked in a read"
        );
        drop(consumer);
        leader_peer.abort();
        other_peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_consumer_bootstrap_race_lets_the_other_broker_leave() {
        use crate::protocol::api::{encode_api_versions_response, ApiVersionsResponse};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn answer(
            mut socket: tokio::net::TcpStream,
            open: Arc<AtomicUsize>,
            accepted: Arc<AtomicUsize>,
        ) {
            let _accepted = accepted.fetch_add(1, Ordering::SeqCst);
            let _started = open.fetch_add(1, Ordering::SeqCst);
            let mut size_buf = [0u8; 4];
            if socket.read_exact(&mut size_buf).await.is_ok() {
                let size = usize::try_from(i32::from_be_bytes(size_buf).max(0))
                    .expect("nonnegative test frame size fits usize");
                let mut request = vec![0u8; size];
                if socket.read_exact(&mut request).await.is_ok() {
                    if let Some(bytes) = request.get(4..8) {
                        let correlation = i32::from_be_bytes([
                            bytes.first().copied().unwrap_or(0),
                            bytes.get(1).copied().unwrap_or(0),
                            bytes.get(2).copied().unwrap_or(0),
                            bytes.get(3).copied().unwrap_or(0),
                        ]);
                        let mut body = bytes::BytesMut::new();
                        let encoded = encode_api_versions_response(
                            &mut body,
                            4,
                            &ApiVersionsResponse {
                                error_code: 0,
                                api_keys: Vec::new(),
                                throttle_time_ms: 0,
                                supported_features: Vec::new(),
                                finalized_features_epoch: None,
                                finalized_features: Vec::new(),
                                zk_migration_ready: false,
                            },
                        );
                        if encoded.is_ok() {
                            let mut response = Vec::new();
                            let len = i32::try_from(4 + body.len()).unwrap_or(0);
                            response.extend_from_slice(&len.to_be_bytes());
                            response.extend_from_slice(&correlation.to_be_bytes());
                            response.extend_from_slice(&body);
                            let _wrote = socket.write_all(&response).await;
                        }
                    }
                }
            }
            let mut buf = [0u8; 8];
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
            let _left = open.fetch_sub(1, Ordering::SeqCst);
        }

        let first = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let second = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let first_addr = first.local_addr().unwrap().to_string();
        let second_addr = second.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::new(AtomicUsize::new(0));
        let first_peer = {
            let open = Arc::clone(&open);
            let accepted = Arc::clone(&accepted);
            tokio::spawn(async move {
                let Ok((socket, _)) = first.accept().await else {
                    return;
                };
                answer(socket, open, accepted).await;
            })
        };
        let second_peer = {
            let open = Arc::clone(&open);
            let accepted = Arc::clone(&accepted);
            tokio::spawn(async move {
                let Ok((socket, _)) = second.accept().await else {
                    return;
                };
                answer(socket, open, accepted).await;
            })
        };
        let cfg = ConsumerConfig::bootstrap([first_addr, second_addr]);
        let opened = Consumer::open_bootstrap(&cfg, Instant::now() + Duration::from_secs(2)).await;
        assert!(opened.is_ok(), "the consumer bootstrap race did not finish");
        assert_eq!(
            accepted.load(Ordering::SeqCst),
            2,
            "a bootstrap was not dialed"
        );
        assert_eq!(
            open.load(Ordering::SeqCst),
            1,
            "a consumer bootstrap race left the unused broker blocked in a read"
        );
        drop(opened);
        first_peer.abort();
        second_peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn replacing_a_bootstrap_socket_lets_the_broker_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&open);
        let peer = tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let _started = flag.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 8];
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
            let _left = flag.fetch_sub(1, Ordering::SeqCst);
        });
        let mut conn =
            crate::net::BrokerConn::connect(&addr, "replace-bootstrap", Duration::from_secs(2))
                .await
                .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        Consumer::retire_consumer_socket(&mut conn).await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "replacing a bootstrap socket left the broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_idle_leader_socket_is_shut_down_before_the_dial_returns() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::AsyncReadExt;

        let leader_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let leader_addr = leader_listener.local_addr().unwrap().to_string();
        let other = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other_addr = other.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&open);
        let leader_peer = tokio::spawn(async move {
            let Ok((mut socket, _)) = leader_listener.accept().await else {
                return;
            };
            let _started = flag.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 8];
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
            let _left = flag.fetch_sub(1, Ordering::SeqCst);
        });
        let other_peer = tokio::spawn(async move {
            let Ok((mut socket, _)) = other.accept().await else {
                return;
            };
            let mut buf = [0u8; 8];
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
        });
        let leader =
            crate::net::BrokerConn::connect(&leader_addr, "idle-leader", Duration::from_secs(2))
                .await
                .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let bootstrap =
            crate::net::BrokerConn::connect(&other_addr, "idle-bootstrap", Duration::from_secs(2))
                .await
                .unwrap();
        let mut consumer = Consumer::test_holding(
            ConsumerConfig::default().connections_max_idle(Duration::from_nanos(1)),
            bootstrap,
        );
        let _stored = consumer.conns.insert(1, leader);
        let mut connected = Vec::new();
        let mut by_leader = HashMap::new();
        let result = consumer
            .connect_parallel_fetch_nodes(
                vec![1],
                &mut connected,
                &mut by_leader,
                Instant::now() + Duration::from_secs(2),
            )
            .await;
        assert!(result.is_err(), "an unknown idle leader was dialed");
        assert!(
            !consumer.conns.contains_key(&1),
            "the idle leader socket was kept"
        );
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "an idle leader socket left the broker blocked in a read"
        );
        drop(consumer);
        leader_peer.abort();
        other_peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_retriable_fetch_error_lets_the_broker_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::AsyncReadExt;

        let leader_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let leader_addr = leader_listener.local_addr().unwrap().to_string();
        let other = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other_addr = other.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&open);
        let leader_peer = tokio::spawn(async move {
            let Ok((mut socket, _)) = leader_listener.accept().await else {
                return;
            };
            let _started = flag.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 8];
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
            let _left = flag.fetch_sub(1, Ordering::SeqCst);
        });
        let other_peer = tokio::spawn(async move {
            let Ok((mut socket, _)) = other.accept().await else {
                return;
            };
            let mut buf = [0u8; 8];
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
        });
        let leader =
            crate::net::BrokerConn::connect(&leader_addr, "fetch-leader", Duration::from_secs(2))
                .await
                .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let bootstrap =
            crate::net::BrokerConn::connect(&other_addr, "fetch-bootstrap", Duration::from_secs(2))
                .await
                .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), bootstrap);
        let topic: Arc<str> = Arc::from("t");
        consumer.assigned.push((Arc::clone(&topic), 0, 0));
        let _stored = consumer.conns.insert(7, leader);
        let mut parts = crate::protocol::records::SlotList::with_capacity(1);
        parts.push(crate::protocol::records::BatchList::Empty);
        let mut topics = crate::protocol::records::SlotList::with_capacity(1);
        topics.push(parts);
        let body = FetchBody {
            topics: vec![crate::protocol::fetch::FetchedTopic {
                topic: "t".to_string(),
                topic_id: [0; 16],
                partitions: vec![
                    crate::protocol::fetch::FetchedPartition::partition_response(
                        0,
                        crate::error::NOT_LEADER_OR_FOLLOWER,
                    ),
                ],
            }],
            batches: topics,
            endpoints: Vec::new(),
            metadata: fetch_metadata_budget(),
        };
        let mut out = Vec::new();
        let mut out_bytes = 0usize;
        let mut fenced = Vec::new();
        let mut need_offsets = Vec::new();
        let mut completed = PartitionMap::new();
        let mut budget_reached = false;
        let applied = consumer
            .apply_fetch_body(
                7,
                body,
                &mut out,
                &mut out_bytes,
                &mut fenced,
                &mut need_offsets,
                &mut completed,
                &mut budget_reached,
            )
            .await;
        assert!(applied.is_ok(), "a moved leader was treated as fatal");
        assert!(
            !consumer.conns.contains_key(&7),
            "the leader socket was kept after a retriable fetch error"
        );
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "a retriable fetch error left the broker blocked in a read"
        );
        drop(consumer);
        leader_peer.abort();
        other_peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn applying_many_one_record_fetch_batches_does_not_hold_the_caller() {
        // 250_000 one-record batches: applying them held the caller 289ms.
        use crate::protocol::records::{
            encode_record_batch, split_record_batches, BatchList, Record, RecordBatch, SlotList,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let _accept = tokio::spawn(async move {
            loop {
                if listener.accept().await.is_err() {
                    break;
                }
            }
        });
        let conn = crate::net::BrokerConn::connect(&addr, "fetch-batches", Duration::from_secs(2))
            .await
            .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
        consumer.push_assigned(Arc::<str>::from("orders"), 0, 0);
        let count = 250_000i64;
        let mut buf = bytes::BytesMut::new();
        let template = Record {
            offset: 0,
            timestamp: 1,
            key: None,
            value: Some(bytes::Bytes::from_static(b"n")),
            headers: Vec::new(),
        };
        for offset in 0..count {
            let mut rec = template.clone();
            rec.offset = offset;
            let mut batch = RecordBatch::from_records(vec![rec]);
            batch.base_offset = offset;
            encode_record_batch(&mut buf, &batch).unwrap();
        }
        let BatchList::Many(batches) = split_record_batches(buf.freeze()).unwrap() else {
            panic!("many batches");
        };
        let mut parts = SlotList::with_capacity(1);
        parts.push(BatchList::Many(batches));
        let mut topics = SlotList::with_capacity(1);
        topics.push(parts);
        let body = FetchBody {
            topics: vec![crate::protocol::fetch::FetchedTopic {
                topic: "orders".to_string(),
                topic_id: [0; 16],
                partitions: vec![
                    crate::protocol::fetch::FetchedPartition::partition_response(0, 0),
                ],
            }],
            batches: topics,
            endpoints: Vec::new(),
            metadata: fetch_metadata_budget(),
        };
        let mut out = Vec::new();
        let mut out_bytes = 0usize;
        let mut fenced = Vec::new();
        let mut need_offsets = Vec::new();
        let mut completed = PartitionMap::new();
        let mut budget_reached = false;
        let elapsed = {
            let mut work = std::pin::pin!(consumer.apply_fetch_body(
                1,
                body,
                &mut out,
                &mut out_bytes,
                &mut fenced,
                &mut need_offsets,
                &mut completed,
                &mut budget_reached,
            ));
            let started = std::time::Instant::now();
            tokio::select! {
                applied = &mut work => {
                    let elapsed = started.elapsed();
                    let _applied = applied.unwrap_or(FetchRetry::None);
                    elapsed
                }
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => started.elapsed(),
            }
        };
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "applying one-record fetch batches held the caller for {elapsed:?}"
        );
        if let Some(slot) = consumer.assigned.get_mut(0) {
            slot.2 = 0;
        }
        let mut few_buf = bytes::BytesMut::new();
        for offset in 0..2i64 {
            let mut rec = template.clone();
            rec.offset = offset;
            let mut batch = RecordBatch::from_records(vec![rec]);
            batch.base_offset = offset;
            encode_record_batch(&mut few_buf, &batch).unwrap();
        }
        let BatchList::Many(few) = split_record_batches(few_buf.freeze()).unwrap() else {
            panic!("two batches");
        };
        let mut parts = SlotList::with_capacity(1);
        parts.push(BatchList::Many(few));
        let mut topics = SlotList::with_capacity(1);
        topics.push(parts);
        let body = FetchBody {
            topics: vec![crate::protocol::fetch::FetchedTopic {
                topic: "orders".to_string(),
                topic_id: [0; 16],
                partitions: vec![
                    crate::protocol::fetch::FetchedPartition::partition_response(0, 0),
                ],
            }],
            batches: topics,
            endpoints: Vec::new(),
            metadata: fetch_metadata_budget(),
        };
        out.clear();
        let applied = consumer
            .apply_fetch_body(
                1,
                body,
                &mut out,
                &mut out_bytes,
                &mut fenced,
                &mut need_offsets,
                &mut completed,
                &mut budget_reached,
            )
            .await;
        assert!(applied.is_ok());
        assert_eq!(out.len(), 2);
        assert_eq!(out.first().map(|record| record.offset), Some(0));
        assert_eq!(out.get(1).map(|record| record.offset), Some(1));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_a_leader_socket_lets_the_broker_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::AsyncReadExt;

        let leader_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let leader_addr = leader_listener.local_addr().unwrap().to_string();
        let other = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other_addr = other.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&open);
        let leader_peer = tokio::spawn(async move {
            let Ok((mut socket, _)) = leader_listener.accept().await else {
                return;
            };
            let _started = flag.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 8];
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
            let _left = flag.fetch_sub(1, Ordering::SeqCst);
        });
        let other_peer = tokio::spawn(async move {
            let Ok((mut socket, _)) = other.accept().await else {
                return;
            };
            let mut buf = [0u8; 8];
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
        });
        let leader =
            crate::net::BrokerConn::connect(&leader_addr, "leader-drop", Duration::from_secs(2))
                .await
                .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let bootstrap =
            crate::net::BrokerConn::connect(&other_addr, "bootstrap-drop", Duration::from_secs(2))
                .await
                .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), bootstrap);
        let _stored = consumer.conns.insert(1, leader);
        consumer.drop_node(1).await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "dropping a leader socket left the broker blocked in a read"
        );
        drop(consumer);
        leader_peer.abort();
        other_peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_the_bootstrap_socket_lets_the_broker_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&open);
        let peer = tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let _started = flag.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 8];
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
            let _left = flag.fetch_sub(1, Ordering::SeqCst);
        });
        let conn = crate::net::BrokerConn::connect(&addr, "drop-bootstrap", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
        let _inserted = consumer
            .cluster
            .brokers
            .insert(1, consumer.conn.addr().to_string());
        consumer.drop_broker_conn(1).await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "dropping the bootstrap socket left the broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ending_a_fetch_quota_watch_keeps_the_leader_socket() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepted = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let (mut reader, mut writer) = socket.into_split();
            writer.write_all(&[0x01]).await.unwrap();
            let mut buf = [0u8; 8];
            tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
        });
        let leader = crate::net::BrokerConn::connect(
            &addr.to_string(),
            "fetch-keep",
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let queued = tokio::time::timeout(Duration::from_millis(300), async {
            loop {
                if leader.has_queued_response() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(queued.is_ok(), "the queued byte never became visible");
        let boot_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let boot_addr = boot_listener.local_addr().unwrap();
        let _boot = tokio::spawn(async move {
            let (socket, _) = boot_listener.accept().await.unwrap();
            let _held = socket;
            tokio::time::sleep(Duration::from_secs(2)).await;
        });
        let bootstrap = crate::net::BrokerConn::connect(
            &boot_addr.to_string(),
            "fetch-keep-boot",
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let mut cfg = ConsumerConfig::bootstrap([boot_addr.to_string()]);
        cfg.max_wait_ms = 10;
        cfg.request_timeout = Duration::from_secs(2);
        let mut consumer = Consumer::test_holding(cfg, bootstrap);
        let _ = consumer.conns.insert(1, leader);
        {
            let mut watching = std::pin::pin!(consumer.watch_muted_fetch_sockets(&[1]));
            tokio::select! {
                biased;
                done = &mut watching => panic!("the quota watch finished before the wait ended: {done}"),
                _ = tokio::time::sleep(Duration::from_millis(30)) => {}
            }
        }
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let saw = accepted.await.unwrap();
        assert!(
            saw.is_err(),
            "ending the fetch quota watch shut a live leader socket: {saw:?}"
        );
        assert!(
            consumer.conns.contains_key(&1),
            "ending the fetch quota watch dropped the leader connection"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn muted_bootstrap_already_marked_closed_is_reconnected() {
        use crate::protocol::api::{encode_api_versions_response, ApiVersion, ApiVersionsResponse};
        use crate::protocol::api_keys::{FETCH, METADATA};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let conn = BrokerConn::connect(&addr, "closed-muted", Duration::from_secs(1))
            .await
            .unwrap();
        let (old_peer, _) = listener.accept().await.unwrap();
        let mut cfg = ConsumerConfig::bootstrap([addr.clone()]);
        cfg.max_wait_ms = 10;
        let mut consumer = Consumer::test_holding(cfg, conn);
        let _previous = consumer.cluster.brokers.insert(1, addr);
        let session = BrokerFetchSession {
            metadata: FetchMetadata::new(42, 3),
            awaiting_response: true,
            ..BrokerFetchSession::default()
        };
        let _previous = consumer.fetch_sessions.insert(1, session);
        consumer.conn.close();
        assert!(consumer.conn.is_closed());
        let peer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let size = socket.read_i32().await.unwrap();
            assert!((8..=4096).contains(&size));
            let mut request = vec![0; usize::try_from(size).unwrap()];
            let _read = socket.read_exact(&mut request).await.unwrap();
            assert_eq!(i16::from_be_bytes(request[0..2].try_into().unwrap()), 18);
            assert_eq!(i16::from_be_bytes(request[2..4].try_into().unwrap()), 4);
            let versions = ApiVersionsResponse {
                api_keys: vec![
                    ApiVersion {
                        api_key: METADATA,
                        min_version: 0,
                        max_version: 7,
                    },
                    ApiVersion {
                        api_key: FETCH,
                        min_version: 4,
                        max_version: 7,
                    },
                ],
                ..ApiVersionsResponse::default()
            };
            let mut body = bytes::BytesMut::new();
            encode_api_versions_response(&mut body, 4, &versions).unwrap();
            socket
                .write_i32(i32::try_from(4 + body.len()).unwrap())
                .await
                .unwrap();
            socket.write_all(&request[4..8]).await.unwrap();
            socket.write_all(&body).await.unwrap();
            socket
        });
        let watched = tokio::time::timeout(
            Duration::from_secs(1),
            consumer.watch_muted_fetch_sockets(&[1]),
        )
        .await
        .expect("watch ignored an already-closed bootstrap");
        assert!(watched);
        assert!(!consumer.conn.is_closed());
        assert_eq!(consumer.metadata_version, 7);
        assert_eq!(consumer.conn.fetch_version(), 7);
        let session = consumer.fetch_sessions.get(&1).unwrap();
        assert_eq!(session.metadata.epoch(), FetchMetadata::INITIAL_EPOCH);
        assert!(!session.awaiting_response);
        let mut replacement_peer = peer.await.unwrap();
        let mut byte = [0u8; 1];
        assert!(
            tokio::time::timeout(Duration::from_millis(20), replacement_peer.read(&mut byte))
                .await
                .is_err(),
            "the quota watcher sent a request after negotiation"
        );
        drop(replacement_peer);
        drop(old_peer);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn muted_bootstrap_failed_redials_follow_reconnect_backoff() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let conn = BrokerConn::connect(&addr, "closed-muted-backoff", Duration::from_secs(1))
            .await
            .unwrap();
        let (old_peer, _) = listener.accept().await.unwrap();
        drop(listener);
        let mut cfg = ConsumerConfig::bootstrap([addr.clone()]);
        cfg.max_wait_ms = 10;
        cfg.connect_timeout = Duration::from_millis(200);
        cfg.reconnect_backoff = Duration::from_millis(100);
        cfg.reconnect_backoff_max = Duration::from_millis(100);
        let mut consumer = Consumer::test_holding(cfg, conn);
        let _previous = consumer.cluster.brokers.insert(1, addr);
        consumer.conn.close();
        assert!(tokio::time::timeout(
            Duration::from_secs(1),
            consumer.watch_muted_fetch_sockets(&[1]),
        )
        .await
        .unwrap());
        assert_eq!(consumer.reconnect_fails.get(&1), Some(&1));
        let started = Instant::now();
        assert!(tokio::time::timeout(
            Duration::from_secs(1),
            consumer.watch_muted_fetch_sockets(&[1]),
        )
        .await
        .unwrap());
        assert!(
            started.elapsed() >= Duration::from_millis(80),
            "a repeated refused connection skipped the configured backoff: {:?}",
            started.elapsed()
        );
        assert_eq!(consumer.reconnect_fails.get(&1), Some(&2));
        drop(old_peer);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn queued_byte_does_not_finish_the_fetch_quota_watch() {
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepted = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let (_reader, mut writer) = socket.into_split();
            writer.write_all(&[0x01]).await.unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
        });
        let leader = crate::net::BrokerConn::connect(
            &addr.to_string(),
            "fetch-quota",
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let queued = tokio::time::timeout(Duration::from_millis(300), async {
            loop {
                if leader.has_queued_response() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(queued.is_ok(), "the queued byte never became visible");
        let boot_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let boot_addr = boot_listener.local_addr().unwrap();
        let _boot = tokio::spawn(async move {
            let (socket, _) = boot_listener.accept().await.unwrap();
            let _held = socket;
            tokio::time::sleep(Duration::from_secs(2)).await;
        });
        let bootstrap = crate::net::BrokerConn::connect(
            &boot_addr.to_string(),
            "fetch-boot",
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let mut cfg = ConsumerConfig::bootstrap([boot_addr.to_string()]);
        cfg.max_wait_ms = 10;
        cfg.request_timeout = Duration::from_secs(2);
        let mut consumer = Consumer::test_holding(cfg, bootstrap);
        let _ = consumer.conns.insert(1, leader);
        let started = Instant::now();
        let mut watching = Box::pin(consumer.watch_muted_fetch_sockets(&[1]));
        tokio::select! {
            biased;
            done = &mut watching => panic!(
                "a queued byte finished the fetch quota watch after {:?}: {done}",
                started.elapsed()
            ),
            _ = tokio::time::sleep(Duration::from_millis(300)) => {}
        }
        drop(watching);
        drop(accepted);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn queued_byte_does_not_skip_the_fetch_close_quota() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (wrote_tx, wrote_rx) = tokio::sync::oneshot::channel::<Instant>();
        let accepted = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let (mut reader, mut writer) = socket.into_split();
            writer.write_all(&[0x01]).await.unwrap();
            let mut buf = [0u8; 64];
            let n = reader.read(&mut buf).await.unwrap();
            let _unused_result = wrote_tx.send(Instant::now());
            assert!(n > 0, "the fetch close was not written");
            tokio::time::sleep(Duration::from_secs(2)).await;
        });
        let mut conn = crate::net::BrokerConn::connect(
            &addr.to_string(),
            "fetch-close",
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        conn.set_fetch_version(11);
        let queued = tokio::time::timeout(Duration::from_millis(300), async {
            loop {
                if conn.has_queued_response() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(queued.is_ok(), "the queued byte never became visible");
        let started = Instant::now();
        let (wakeup_tx, _wakeup_rx) = watch::channel(false);
        let session = BrokerFetchSession::default();
        let mut cfg = ConsumerConfig::bootstrap([addr.to_string()]);
        cfg.max_wait_ms = 10;
        let mut closing = Box::pin(send_fetch_session_close(
            &mut conn,
            &session,
            Some(Instant::now() + Duration::from_millis(400)),
            &wakeup_tx,
            &cfg,
            Instant::now() + Duration::from_secs(2),
        ));
        let wrote = tokio::select! {
            result = &mut closing => panic!("the close finished before the peer read it: {result:?}"),
            wrote = wrote_rx => wrote,
        };
        let wrote = wrote.unwrap();
        assert!(
            wrote.saturating_duration_since(started) >= Duration::from_millis(300),
            "a queued byte skipped the fetch-close quota: {:?}",
            wrote.saturating_duration_since(started)
        );
        drop(closing);
        drop(accepted);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn bootstrap_handshake_timeout_closes_the_socket() {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let open_flag = Arc::clone(&open);
        let peer = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let _started = open_flag.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 64];
            loop {
                match sock.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
            let _left = open_flag.fetch_sub(1, Ordering::SeqCst);
        });
        let mut cfg = ConsumerConfig::bootstrap([addr.clone()]);
        cfg.request_timeout = Duration::from_millis(200);
        cfg.connect_timeout = Duration::from_millis(200);
        cfg.max_wait_ms = 10;
        let result =
            Consumer::open_one_bootstrap(&cfg, &addr, Instant::now() + Duration::from_millis(200))
                .await;
        assert!(
            matches!(result, Err(Error::Timeout)),
            "a silent bootstrap should time out the handshake"
        );
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "bootstrap handshake left the socket blocked in a broker read"
        );
        peer.abort();
    }

    #[test]
    fn cancelling_consumer_startup_retires_the_socket_without_another_poll() {
        use std::io::Read;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut peer = runtime.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut cfg = ConsumerConfig::bootstrap([listener.local_addr().unwrap().to_string()]);
            cfg.sasl_plain = Some(("user".to_owned(), "pass".to_owned()));
            let handshake = async {
                let (socket, _) = listener.accept().await.unwrap();
                read_sasl_handshake(socket).await
            };
            tokio::select! {
                _ = Consumer::new(cfg) => panic!("startup finished before the SASL response"),
                peer = tokio::time::timeout(Duration::from_secs(2), handshake) => {
                    peer.unwrap().into_std().unwrap()
                }
            }
        });
        // Leave the runtime parked. An aborted idle watcher holding the last
        // socket reference cannot release it by running on a later turn.
        peer.set_nonblocking(false).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        match peer.read(&mut [0]) {
            Ok(0) => {}
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
            other => panic!("expected EOF or reset on startup cancellation, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn sasl_handshake_timeout_closes_the_socket() {
        use crate::protocol::api::ApiVersion;
        use crate::protocol::api_keys::{SASL_AUTHENTICATE, SASL_HANDSHAKE};
        use std::sync::atomic::AtomicUsize;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let open_flag = Arc::clone(&open);
        let saw_sasl = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let peer_saw_sasl = Arc::clone(&saw_sasl);
        let peer = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let _started = open_flag.fetch_add(1, Ordering::SeqCst);
            let mut sock = read_sasl_handshake(sock).await;
            peer_saw_sasl.store(true, Ordering::SeqCst);
            let mut buf = [0; 64];
            while matches!(sock.read(&mut buf).await, Ok(n) if n > 0) {}
            let _left = open_flag.fetch_sub(1, Ordering::SeqCst);
        });
        let keys = [
            ApiVersion {
                api_key: SASL_HANDSHAKE,
                min_version: 0,
                max_version: 1,
            },
            ApiVersion {
                api_key: SASL_AUTHENTICATE,
                min_version: 0,
                max_version: 2,
            },
        ];
        let plain = ("user".to_string(), "pass".to_string());
        let result = Consumer::open_fetch_conn_known(
            &addr,
            "fetch-sasl",
            Duration::from_millis(200),
            None,
            Some(&plain),
            None,
            None,
            None,
            None,
            &keys,
            Instant::now() + Duration::from_millis(200),
        )
        .await;
        assert!(
            matches!(result, Err(Error::Timeout)),
            "a silent peer should time out SASL"
        );
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "sasl handshake left the socket blocked in a broker read"
        );
        peer.await.unwrap();
        assert!(
            saw_sasl.load(Ordering::SeqCst),
            "the peer did not receive SASL_HANDSHAKE"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn fetch_handshake_timeout_closes_the_socket() {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let open_flag = Arc::clone(&open);
        let peer = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let _started = open_flag.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 64];
            loop {
                match sock.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
            let _left = open_flag.fetch_sub(1, Ordering::SeqCst);
        });
        let result = Consumer::open_fetch_conn(
            &addr,
            "fetch-stop",
            Duration::from_millis(200),
            None,
            None,
            None,
            None,
            None,
            None,
            Instant::now() + Duration::from_millis(200),
        )
        .await;
        assert!(
            matches!(result, Err(Error::Timeout)),
            "a silent leader should time out the handshake"
        );
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "fetch handshake left the socket blocked in a broker read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn wakeup_stops_a_blocked_leader_dial() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let accepted = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let accepted_flag = Arc::clone(&accepted);
        let dropped_flag = Arc::clone(&dropped);
        let peer = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            accepted_flag.store(true, Ordering::SeqCst);
            let mut buf = [0u8; 1];
            let _read = tokio::io::AsyncReadExt::read(&mut sock, &mut buf).await;
            dropped_flag.store(true, Ordering::SeqCst);
            drop(sock);
        });
        let wakeup = Arc::new(AtomicBool::new(false));
        let (wake_tx, wake_rx) = tokio::sync::watch::channel(false);
        let dial = Consumer::open_leader_dials(
            LeaderDialConfig {
                client_id: "dial-wake".to_string(),
                connect_timeout: Duration::from_secs(30),
                tls: None,
                sasl_plain: None,
                sasl_scram: None,
                sasl_scram_sha512: None,
                sasl_oauthbearer: None,
                sasl_oauthbearer_oidc: None,
                node_keys: HashMap::new(),
                addr_keys: HashMap::new(),
            },
            vec![(2, addr)],
            Arc::clone(&wakeup),
            wake_rx,
            Instant::now() + Duration::from_secs(2),
        );
        tokio::pin!(dial);
        while !accepted.load(Ordering::SeqCst) {
            tokio::select! {
                biased;
                _ = &mut dial => panic!("dial returned before the broker accepted"),
                () = tokio::task::yield_now() => {}
            }
        }
        wakeup.store(true, Ordering::SeqCst);
        wake_tx.send(true).unwrap_or(());
        let started = Instant::now();
        let opened = (&mut dial).await;
        assert!(
            opened.is_empty(),
            "a blocked handshake is not a finished dial"
        );
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "wakeup waited for the blocked handshake: {:?}",
            started.elapsed()
        );
        assert!(
            dropped.load(Ordering::SeqCst),
            "wakeup left the leader dial blocked in a broker read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn wakeup_keeps_a_leader_dial_that_already_finished() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn answer_versions(mut socket: tokio::net::TcpStream) -> tokio::net::TcpStream {
            let size = socket.read_i32().await.unwrap();
            let mut request = vec![0u8; usize::try_from(size).unwrap()];
            let _read = socket.read_exact(&mut request).await.unwrap();
            let versions = crate::protocol::api::ApiVersionsResponse {
                error_code: 0,
                api_keys: vec![ApiVersion {
                    api_key: FETCH,
                    min_version: 0,
                    max_version: 4,
                }],
                throttle_time_ms: 0,
                supported_features: Vec::new(),
                finalized_features_epoch: None,
                finalized_features: Vec::new(),
                zk_migration_ready: false,
            };
            let mut body = bytes::BytesMut::new();
            crate::protocol::api::encode_api_versions_response(&mut body, 4, &versions).unwrap();
            socket
                .write_i32(i32::try_from(4 + body.len()).unwrap())
                .await
                .unwrap();
            socket.write_all(&request[4..8]).await.unwrap();
            socket.write_all(&body).await.unwrap();
            socket
        }

        let listener_a = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener_b = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener_a.local_addr().unwrap().to_string();
        let addr_b = listener_b.local_addr().unwrap().to_string();
        let wakeup = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&wakeup);
        let hold = tokio::spawn(async move {
            let ((sock_a, _), (sock_b, _)) =
                tokio::join!(async { listener_a.accept().await.unwrap() }, async {
                    listener_b.accept().await.unwrap()
                },);
            let answered = tokio::join!(answer_versions(sock_a), answer_versions(sock_b));
            flag.store(true, Ordering::SeqCst);
            std::future::pending::<()>().await;
            drop(answered);
        });
        let mut node_keys = HashMap::new();
        let learned = vec![ApiVersion {
            api_key: FETCH,
            min_version: 0,
            max_version: 4,
        }];
        let _ = node_keys.insert(1, learned.clone());
        let _ = node_keys.insert(2, learned);
        let opened = Consumer::open_leader_dials(
            LeaderDialConfig {
                client_id: "dial-drain".to_string(),
                connect_timeout: Duration::from_secs(2),
                tls: None,
                sasl_plain: None,
                sasl_scram: None,
                sasl_scram_sha512: None,
                sasl_oauthbearer: None,
                sasl_oauthbearer_oidc: None,
                node_keys,
                addr_keys: HashMap::new(),
            },
            vec![(1, addr_a), (2, addr_b)],
            wakeup,
            tokio::sync::watch::channel(false).1,
            Instant::now() + Duration::from_secs(2),
        )
        .await;
        hold.abort();
        let mut nodes: Vec<i32> = opened.iter().map(|dial| dial.node).collect();
        nodes.sort_unstable();
        assert_eq!(nodes, vec![1, 2]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn finishing_a_leader_dial_stops_the_task() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let accepted = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&accepted);
        let hold = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            flag.store(true, Ordering::SeqCst);
            std::future::pending::<()>().await;
            drop(sock);
        });
        let task = tokio::spawn(Consumer::open_leader_dials(
            LeaderDialConfig {
                client_id: "dial-finish".to_string(),
                connect_timeout: Duration::from_secs(30),
                tls: None,
                sasl_plain: None,
                sasl_scram: None,
                sasl_scram_sha512: None,
                sasl_oauthbearer: None,
                sasl_oauthbearer_oidc: None,
                node_keys: HashMap::new(),
                addr_keys: HashMap::new(),
            },
            vec![(2, addr)],
            Arc::new(AtomicBool::new(false)),
            tokio::sync::watch::channel(false).1,
            Instant::now() + Duration::from_secs(30),
        ));
        let handle = task.abort_handle();
        let flight = LeaderDialFlight { task, ready: None };
        while !accepted.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        assert!(
            !handle.is_finished(),
            "the dial should still be waiting on the broker"
        );
        let started = Instant::now();
        let opened = flight.take(Instant::now()).await;
        assert!(
            opened.is_empty(),
            "an aborted handshake has no socket to keep"
        );
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "finish waited for the broker read: {:?}",
            started.elapsed()
        );
        assert!(
            handle.is_finished(),
            "finish returned while the dial task was still alive"
        );
        hold.abort();
    }

    #[test]
    fn an_aborted_interval_is_remembered_once() {
        let mut intervals = AbortedIntervals::default();
        intervals.extend(&[(7, 1), (7, 1), (8, 4)]);
        assert_eq!(intervals.pending.len(), 2);
        assert_eq!(intervals.pending_keys.len(), 2);
        intervals.advance(1);
        assert!(intervals.pending_keys.contains(&(4, 8)));
        assert!(!intervals.pending_keys.contains(&(1, 7)));
        assert_eq!(intervals.active.get(&7), Some(&1));
        intervals.extend(&[(7, 1), (9, 2)]);
        assert!(!intervals.pending_keys.contains(&(1, 7)));
        assert!(intervals.pending_keys.contains(&(2, 9)));
        intervals.abort(7);
        intervals.extend(&[(7, 1)]);
        assert_eq!(intervals.pending.len(), 2);
        assert!(!intervals.pending_keys.contains(&(1, 7)));
        assert!(intervals.completed.contains(&(7, 1)));
    }

    #[test]
    fn a_missing_leader_refreshes_each_topic_once() {
        let orders = Arc::<str>::from("orders");
        let other_orders = Arc::<str>::from("orders");
        let payments = Arc::<str>::from("payments");
        let assigned = [
            (Arc::clone(&orders), 0, 1),
            (other_orders, 1, 2),
            (Arc::clone(&payments), 0, 3),
            (orders, 2, 4),
        ];
        assert_eq!(
            unique_assigned_topics(&assigned),
            vec!["orders".to_owned(), "payments".to_owned()]
        );
        assert!(unique_assigned_topics(&[]).is_empty());
        let long = Arc::<str>::from("orders-topic-name-is-long");
        let repeated = [
            (Arc::clone(&long), 0, 1),
            (Arc::clone(&long), 1, 2),
            (Arc::<str>::from("payments"), 0, 3),
        ];
        let mut topics = Vec::new();
        fill_reused_topics(
            &mut topics,
            repeated.iter().map(|(topic, _, _)| topic.as_ref()),
        );
        let kept = topics.first().map(|topic| topic.as_ptr());
        fill_reused_topics(
            &mut topics,
            repeated.iter().map(|(topic, _, _)| topic.as_ref()),
        );
        assert_eq!(
            topics.iter().map(String::as_str).collect::<Vec<_>>(),
            vec!["orders-topic-name-is-long", "payments"]
        );
        assert_eq!(topics.first().map(|topic| topic.as_ptr()), kept);
        fill_reused_topics(&mut topics, std::iter::once(long.as_ref()));
        assert_eq!(topics.len(), 1);
        assert_eq!(topics.first().map(|topic| topic.as_ptr()), kept);
    }

    #[test]
    fn a_fetch_topic_reuses_its_leader_list() {
        let leaders = [2, 2, -1];
        assert!(fetch_response_is_leader(&leaders, true, true, 0, 2));
        assert!(fetch_response_is_leader(&leaders, true, true, 1, 2));
        assert!(!fetch_response_is_leader(&leaders, true, true, 1, 9));
        assert!(!fetch_response_is_leader(&leaders, true, true, 2, 2));
        assert!(!fetch_response_is_leader(&leaders, false, true, 0, 2));
        assert!(!fetch_response_is_leader(&leaders, true, false, 0, 2));
    }

    struct OwnedPlan {
        topic: Arc<str>,
        topic_id: [u8; 16],
        partitions: Vec<FetchPartition>,
    }

    impl OwnedPlan {
        fn as_plan(&self) -> PlannedFetch<'_> {
            PlannedFetch {
                topic: &self.topic,
                topic_id: self.topic_id,
                partitions: &self.partitions,
            }
        }
    }

    fn prepare_session(
        session: &mut BrokerFetchSession,
        topics: &[PlannedFetch<'_>],
        version: i16,
    ) -> SessionFetchRequest {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap_or_else(|error| panic!("{error}"));
        runtime.block_on(session.prepare(topics, version))
    }

    fn prepare_topic(
        session: &mut BrokerFetchSession,
        id: [u8; 16],
        offset: i64,
        version: i16,
    ) -> SessionFetchRequest {
        let topic = session_topic(id, offset);
        prepare_session(session, &[topic.as_plan()], version)
    }

    fn session_topic(id: [u8; 16], offset: i64) -> OwnedPlan {
        OwnedPlan {
            topic: Arc::from("t"),
            topic_id: id,
            partitions: vec![FetchPartition {
                partition: 0,
                current_leader_epoch: 1,
                fetch_offset: offset,
                last_fetched_epoch: -1,
                log_start_offset: -1,
                partition_max_bytes: 1024,
                replica_directory_id: [0; 16],
            }],
        }
    }

    #[test]
    fn fetch_topics_use_metadata_ids_and_prefer_an_assigned_override() {
        let topic = Arc::<str>::from("orders");
        let partitions = session_topic([0; 16], 0).partitions;
        let mut known = HashMap::new();
        let _ = known.insert("orders".to_owned(), [1; 16]);
        let mut planned = HashMap::new();
        let _ = planned.insert(Arc::clone(&topic), partitions.clone());
        let resolved = fetch_topics(&planned, &HashMap::new(), &known);
        assert!(matches!(resolved, PlannedList::One(_)));
        assert_eq!(
            resolved.as_slice().first().map(|topic| topic.topic_id),
            Some([1; 16])
        );

        let mut overrides = HashMap::new();
        let _ = overrides.insert(Arc::clone(&topic), [2; 16]);
        let mut planned = HashMap::new();
        let _ = planned.insert(Arc::clone(&topic), partitions.clone());
        let resolved = fetch_topics(&planned, &overrides, &known);
        assert!(matches!(resolved, PlannedList::One(_)));
        assert_eq!(
            resolved.as_slice().first().map(|topic| topic.topic_id),
            Some([2; 16])
        );

        let mut zeros = HashMap::new();
        let _ = zeros.insert("orders".to_owned(), [0; 16]);
        let mut planned = HashMap::new();
        let _ = planned.insert(topic, partitions);
        let resolved = fetch_topics(&planned, &HashMap::new(), &zeros);
        assert!(matches!(resolved, PlannedList::One(_)));
        assert_eq!(
            resolved.as_slice().first().map(|topic| topic.topic_id),
            Some([0; 16])
        );
    }

    #[test]
    fn fetch_session_reuses_the_topic_name() {
        let mut session = BrokerFetchSession::default();
        let _ = prepare_topic(&mut session, [1; 16], 0, 7);
        let first = Arc::clone(
            session
                .partitions
                .get_key_value("t")
                .map(|(name, _)| name)
                .unwrap(),
        );
        let _ = prepare_topic(&mut session, [1; 16], 4, 7);
        let second = session
            .partitions
            .get_key_value("t")
            .map(|(name, _)| name)
            .unwrap();
        assert!(Arc::ptr_eq(&first, second));
    }

    fn session_header(code: i16, id: i32) -> Bytes {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&0i32.to_be_bytes());
        bytes.extend_from_slice(&code.to_be_bytes());
        bytes.extend_from_slice(&id.to_be_bytes());
        Bytes::from(bytes)
    }

    fn fetched_at(topic: &str, partition: i32, offset: i64) -> FetchedRecord {
        FetchedRecord {
            topic: TopicName::from(topic),
            partition,
            offset,
            timestamp: 0,
            timestamp_type: TimestampType::CreateTime,
            key: None,
            value: None,
            headers: Vec::new(),
            leader_epoch: None,
        }
    }

    #[test]
    fn pending_prepend_keeps_returned_records_ahead_of_the_buffer() {
        let mut pending = PendingRecords::new();
        pending.extend(vec![fetched_at("t", 0, 1), fetched_at("t", 1, 4)]);
        pending.prepend_now(vec![fetched_at("t", 0, 0), fetched_at("t", 1, 3)]);
        let mut bytes = 0usize;
        let drained = pending.drain_now(&PartitionMap::new(), 10, &mut bytes);
        assert_eq!(
            drained
                .iter()
                .map(|record| (record.partition, record.offset))
                .collect::<Vec<_>>(),
            vec![(0, 0), (1, 3), (0, 1), (1, 4)]
        );
        assert!(drained.capacity() >= 4);
        let mut pending = PendingRecords::new();
        pending.extend(vec![
            fetched_at("t", 0, 1),
            fetched_at("t", 0, 2),
            fetched_at("t", 0, 3),
        ]);
        let mut bytes = 0usize;
        let limited = pending.drain_now(&PartitionMap::new(), 2, &mut bytes);
        assert_eq!(limited.len(), 2);
        assert!(limited.capacity() >= 2);
    }

    #[test]
    fn a_drained_fetch_keeps_the_partition_queue() {
        let mut pending = PendingRecords::new();
        pending.extend(vec![fetched_at("orders", 0, 1), fetched_at("orders", 0, 2)]);
        let capacity = pending
            .partitions
            .get("orders", 0)
            .map(|queue| queue.capacity())
            .expect("queue");
        let mut bytes = 0usize;
        let drained = pending.drain_now(&PartitionMap::new(), 10, &mut bytes);
        assert_eq!(drained.len(), 2);
        assert!(pending.is_empty());
        let kept = pending.partitions.get("orders", 0).expect("queue");
        assert!(kept.is_empty());
        assert!(kept.capacity() >= capacity);
        pending.extend(vec![fetched_at("orders", 0, 3)]);
        let again = pending.partitions.get("orders", 0).expect("queue");
        assert_eq!(again.len(), 1);
        assert!(again.capacity() >= capacity);
        assert_eq!(again.front().map(|record| record.offset), Some(3));
        let mut bytes = 0usize;
        let next = pending.drain_now(&PartitionMap::new(), 10, &mut bytes);
        assert_eq!(next.len(), 1);
        assert_eq!(next.first().map(|record| record.offset), Some(3));
        assert!(pending.is_empty());
        assert!(pending.partitions.get("orders", 0).is_some());
    }

    #[test]
    fn a_fetch_sizes_each_partition_queue_once() {
        let mut pending = PendingRecords::new();
        pending.extend(vec![
            fetched_at("orders", 0, 1),
            fetched_at("orders", 0, 2),
            fetched_at("orders", 0, 3),
            fetched_at("orders", 0, 4),
            fetched_at("payments", 1, 8),
            fetched_at("payments", 1, 9),
        ]);
        let orders = pending
            .partitions
            .get("orders", 0)
            .map(|queue| queue.capacity())
            .expect("orders");
        let payments = pending
            .partitions
            .get("payments", 1)
            .map(|queue| queue.capacity())
            .expect("payments");
        assert!(orders >= 4);
        assert!(payments >= 2);
        let order_capacity = pending.order.capacity();
        assert!(order_capacity >= 2);
        assert_eq!(
            pending.partitions.get("orders", 0).map(|queue| queue.len()),
            Some(4)
        );
        let mut bytes = 0usize;
        let _drained = pending.drain_now(&PartitionMap::new(), 10, &mut bytes);
        pending.extend(vec![
            fetched_at("orders", 0, 5),
            fetched_at("orders", 0, 6),
            fetched_at("orders", 0, 7),
            fetched_at("orders", 0, 8),
            fetched_at("payments", 1, 10),
            fetched_at("payments", 1, 11),
        ]);
        assert_eq!(
            pending
                .partitions
                .get("orders", 0)
                .map(|queue| queue.capacity()),
            Some(orders)
        );
        assert_eq!(
            pending
                .partitions
                .get("payments", 1)
                .map(|queue| queue.capacity()),
            Some(payments)
        );
        assert_eq!(pending.order.capacity(), order_capacity);
    }

    #[tokio::test]
    async fn capped_drain_counts_payload_by_topic_and_releases_header_bytes() {
        let record = |topic, offset| {
            let mut rec = fetched_at(topic, 0, offset);
            rec.key = Some(RecordBytes::from(&b"k"[..]));
            rec.value = Some(Bytes::from_static(b"ab"));
            rec.headers.push(Header::new("h", "xyz"));
            rec
        };
        let records = vec![
            record("a", 0),
            record("b", 0),
            record("a", 1),
            record("a", 2),
        ];
        let mut pending = PendingRecords::new();
        let _spare = pending.extend_reusing(records).await;
        let mut bytes = 28;
        let mut totals = FetchTotals::from([(Arc::from("a"), (99, 999))]);
        let mut paused = PartitionMap::new();
        let _ = paused.insert("b", 0, ());
        let first = pending.drain(&paused, 2, &mut bytes, &mut totals).await;
        assert_eq!(first.iter().map(|r| r.offset).collect::<Vec<_>>(), [0, 1]);
        assert_eq!(bytes, 14);
        assert_eq!(totals.get("a"), Some(&(2, 6)));
        assert!(!totals.contains_key("b"));

        paused.clear();
        let last = pending.drain(&paused, 2, &mut bytes, &mut totals).await;
        assert_eq!(
            last.iter()
                .map(|r| (r.topic.as_str(), r.offset))
                .collect::<Vec<_>>(),
            [("b", 0), ("a", 2)]
        );
        assert_eq!(bytes, 0);
        assert_eq!(totals.get("a"), Some(&(1, 3)));
        assert_eq!(totals.get("b"), Some(&(1, 3)));
    }

    #[test]
    fn single_partition_fetch_adopts_and_recycles_the_record_allocation() {
        let mut pending = PendingRecords::new();
        let mut records = vec![fetched_at("t", 0, 0), fetched_at("t", 0, 1)];
        let original = records.as_ptr();
        assert!(pending.adopt_single_partition(&mut records));
        assert!(records.is_empty());
        let queue = pending.partitions.get("t", 0).expect("staged queue");
        assert_eq!(queue.as_slices().0.as_ptr(), original);

        let mut next = vec![fetched_at("t", 0, 2)];
        assert!(!pending.adopt_single_partition(&mut next));
        assert_eq!(next.len(), 1);
        let mut bytes = 0;
        let first = pending.drain_now(&PartitionMap::new(), 2, &mut bytes);
        assert_eq!(
            first.iter().map(|rec| rec.offset).collect::<Vec<_>>(),
            [0, 1]
        );
        assert!(pending.adopt_single_partition(&mut next));
        assert!(next.is_empty());
        assert_eq!(next.as_ptr(), original);
        let last = pending.drain_now(&PartitionMap::new(), 1, &mut bytes);
        assert_eq!(last[0].offset, 2);
    }

    #[test]
    fn a_capped_fetch_returns_its_record_buffer() {
        let mut pending = PendingRecords::new();
        let mut records = Vec::with_capacity(4);
        records.push(fetched_at("orders", 0, 1));
        records.push(fetched_at("orders", 0, 2));
        let capacity = records.capacity();
        let emptied = block_on_pending(pending.extend_reusing(records));
        assert!(emptied.is_empty());
        assert!(emptied.capacity() >= capacity);
        let mut bytes = 0usize;
        let drained = pending.drain_now(&PartitionMap::new(), 1, &mut bytes);
        assert_eq!(drained.len(), 1);
        assert_eq!(drained.first().map(|record| record.offset), Some(1));
        assert_eq!(
            pending
                .partitions
                .get("orders", 0)
                .map(|queue| queue.front().map(|record| record.offset)),
            Some(Some(2))
        );
    }

    #[test]
    fn listing_many_partition_infos_does_not_hold_the_caller() {
        // 20_000 partitions: scanning earlier indexes held the caller 539ms.
        use crate::protocol::api::{PartitionMetadata, TopicMetadata};

        let partitions: Vec<_> = (0..20_000)
            .map(|index| PartitionMetadata {
                error_code: 0,
                partition_index: index,
                leader_id: 1,
                leader_epoch: 1,
                replica_nodes: Vec::new(),
                isr_nodes: Vec::new(),
                offline_replicas: Vec::new(),
            })
            .collect();
        let md = MetadataResponse {
            throttle_time_ms: 0,
            brokers: Vec::new(),
            cluster_id: None,
            controller_id: 1,
            topics: vec![TopicMetadata {
                error_code: 0,
                name: Some("orders".into()),
                topic_id: [0; 16],
                is_internal: false,
                partitions,
                topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
            }],
            cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
            error_code: 0,
        };
        let started = std::time::Instant::now();
        let listed = partition_infos_from(&md, None).unwrap_or_else(|error| panic!("{error}"));
        let elapsed = started.elapsed();
        assert_eq!(listed.len(), 20_000);
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "listing partition infos held the caller for {elapsed:?}"
        );
    }

    #[test]
    fn recording_many_next_offsets_does_not_hold_the_caller() {
        // 20_000 partitions: scanning earlier runs held the caller 541ms.
        let topic = TopicName::from("orders");
        let records: Vec<(TopicName, i32, i64)> = (0..20_000)
            .map(|index| (topic.clone(), index, i64::from(index)))
            .collect();
        let started = std::time::Instant::now();
        let listed = next_offsets_from(
            &records,
            |record| &record.0,
            |record| record.1,
            |record| record.2,
            |_| None,
        );
        let elapsed = started.elapsed();
        assert_eq!(listed.len(), 20_000);
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "recording next offsets held the caller for {elapsed:?}"
        );
    }

    #[test]
    fn a_later_run_keeps_the_newest_offset() {
        let orders = TopicName::from("orders");
        let payments = TopicName::from("payments");
        let records = [
            (orders.clone(), 0, 1i64),
            (payments.clone(), 1, 4),
            (orders, 0, 9),
        ];
        let listed = next_offsets_from(
            &records,
            |record| &record.0,
            |record| record.1,
            |record| record.2,
            |_| Some(7),
        );
        assert_eq!(listed.len(), 2);
        let (first_tp, first_offset) = listed.first().expect("orders");
        assert_eq!(first_tp.topic(), "orders");
        assert_eq!(first_tp.partition(), 0);
        assert_eq!(first_offset.offset(), 10);
        assert_eq!(first_offset.leader_epoch(), Some(7));
        let (second_tp, second_offset) = listed.get(1).expect("payments");
        assert_eq!(second_tp.topic(), "payments");
        assert_eq!(second_tp.partition(), 1);
        assert_eq!(second_offset.offset(), 5);
    }

    #[test]
    fn a_repeated_partition_is_listed_once() {
        let topic = TopicName::from("orders");
        let records = [(topic.clone(), 1), (topic.clone(), 0), (topic, 1)];
        let listed = partitions_from(&records, |record| &record.0, |record| record.1);
        assert_eq!(listed.len(), 2);
        assert_eq!(listed.first().map(TopicPartition::partition), Some(1));
        assert_eq!(listed.get(1).map(TopicPartition::partition), Some(0));
    }

    #[test]
    fn listing_many_distinct_partitions_does_not_hold_the_caller() {
        // 20_000 partitions: scanning earlier runs held the caller 580ms.
        let topic = TopicName::from("orders");
        let records: Vec<(TopicName, i32)> =
            (0..20_000).map(|index| (topic.clone(), index)).collect();
        let started = std::time::Instant::now();
        let listed = partitions_from(&records, |record| &record.0, |record| record.1);
        let elapsed = started.elapsed();
        assert_eq!(listed.len(), 20_000);
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "listing distinct partitions held the caller for {elapsed:?}"
        );
    }

    #[test]
    fn a_later_topic_copy_is_listed_when_the_first_has_an_error() {
        use crate::protocol::api::{PartitionMetadata, TopicMetadata};

        let partition = |index: i32, leader: i32| PartitionMetadata {
            error_code: 0,
            partition_index: index,
            leader_id: leader,
            leader_epoch: 1,
            replica_nodes: vec![leader],
            isr_nodes: vec![leader],
            offline_replicas: Vec::new(),
        };
        let topic = |name: &str, error_code: i16, parts: Vec<PartitionMetadata>| TopicMetadata {
            error_code,
            name: Some(name.into()),
            topic_id: [0; 16],
            is_internal: false,
            partitions: parts,
            topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        };
        let md = MetadataResponse {
            throttle_time_ms: 0,
            brokers: Vec::new(),
            cluster_id: None,
            controller_id: 1,
            topics: vec![
                topic("t", 5, Vec::new()),
                topic(
                    "t",
                    0,
                    vec![partition(1, 2), partition(0, 1), partition(0, 9)],
                ),
                topic("u", 3, Vec::new()),
                topic("v", 0, vec![partition(0, 1)]),
            ],
            cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
            error_code: 0,
        };
        let listed = partition_infos_from(&md, None).unwrap();
        let topics: Vec<_> = listed.iter().map(|info| info.partition()).collect();
        assert_eq!(topics, vec![1, 0, 0]);
        assert_eq!(listed[0].topic(), "t");
        assert_eq!(listed[1].topic(), "t");
        assert_eq!(listed[1].leader(), 1);
        assert_eq!(listed[2].topic(), "v");
        assert!(partition_infos_from(&md, Some("u")).is_err());
        assert!(partition_infos_from(&md, Some("missing"))
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn listing_many_topic_partitions_does_not_hold_the_caller() {
        // 20_000 names: scanning the image for each name held the caller 4.08s.
        use crate::protocol::api::{PartitionMetadata, TopicMetadata};
        let topics: Vec<TopicMetadata> = (0..20_000)
            .map(|index| TopicMetadata::new(0, format!("t{index}"), false, Vec::new()))
            .collect();
        let names: Vec<String> = (0..20_000).map(|index| format!("t{index}")).collect();
        let started = std::time::Instant::now();
        let listed = partition_indexes_for_names(&topics, names.iter().map(String::as_str))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let elapsed = started.elapsed();
        assert_eq!(listed.len(), 20_000);
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "listing topic partitions held the caller for {elapsed:?}"
        );
        let copies = [
            TopicMetadata::error(3, Some("t0"), [0; 16]),
            TopicMetadata {
                error_code: 0,
                name: Some("t0".into()),
                topic_id: [0; 16],
                is_internal: false,
                partitions: vec![PartitionMetadata {
                    error_code: 0,
                    partition_index: 4,
                    leader_id: 1,
                    leader_epoch: 1,
                    replica_nodes: vec![1],
                    isr_nodes: vec![1],
                    offline_replicas: Vec::new(),
                }],
                topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
            },
        ];
        let recovered = partition_indexes_for_names(&copies, ["t0"])
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(recovered.first().map(Vec::as_slice), Some([4].as_slice()));
        assert!(partition_indexes_for_names(&topics, ["missing"])
            .await
            .is_err());
    }

    #[test]
    fn a_later_metadata_copy_supplies_partition_indexes() {
        let none: &[(i16, &[i32])] = &[];
        let empty: &[i32] = &[];
        assert!(matches!(
            listed_partition_indexes(none.iter().copied()),
            ListedPartitions::Missing
        ));
        assert!(matches!(
            listed_partition_indexes([(3, empty)]),
            ListedPartitions::Error(3)
        ));
        assert!(matches!(
            listed_partition_indexes([(5, empty), (0, &[1, 0, 0, -1][..])]),
            ListedPartitions::Indexes(ref indexes) if indexes == &[0, 1]
        ));
        assert!(matches!(
            listed_partition_indexes([(0, &[0, 1][..]), (5, empty)]),
            ListedPartitions::Indexes(ref indexes) if indexes == &[0, 1]
        ));
    }

    #[test]
    fn cached_partition_leaders_match_a_missing_topic() {
        assert_eq!(cached_leader(&[], 0), None);
        assert_eq!(cached_leader(&[1, -1], 0), Some(1));
        assert_eq!(cached_leader(&[1, -1], 1), None);
        assert_eq!(cached_leader(&[1], -1), None);
        assert_eq!(
            cached_epoch(&[], 0),
            crate::RecordBatch::NO_PARTITION_LEADER_EPOCH
        );
        assert_eq!(cached_epoch(&[4], 0), 4);
        assert_eq!(
            cached_epoch(&[4], -1),
            crate::RecordBatch::NO_PARTITION_LEADER_EPOCH
        );
    }

    #[test]
    fn a_repeated_topic_name_reuses_the_partition_cache() {
        let first = Arc::<str>::from("orders");
        let second = Arc::<str>::from("orders");
        let other = Arc::<str>::from("payments");
        assert!(!Arc::ptr_eq(&first, &second));
        let mut ptr = None;
        let mut name = None;
        assert!(!reuse_topic_cache(&mut ptr, &mut name, &first));
        assert!(reuse_topic_cache(&mut ptr, &mut name, &first));
        assert!(reuse_topic_cache(&mut ptr, &mut name, &second));
        assert!(!reuse_topic_cache(&mut ptr, &mut name, &other));
        assert!(reuse_topic_cache(&mut ptr, &mut name, &other));
    }

    #[tokio::test]
    async fn one_topic_assignment_checks_metadata_freshness_once() {
        let topic = Arc::<str>::from("orders");
        let assigned = vec![
            (Arc::clone(&topic), 0, 0),
            (Arc::clone(&topic), 1, 0),
            (topic, 2, 0),
        ];
        let cluster = Cluster::default();
        let open = PartitionMap::new();
        assert!(
            assignment_metadata_stale(&assigned, &open, &cluster, Duration::from_secs(5)).await
        );
        let mut done = PartitionMap::new();
        let _ = done.insert("orders", 0, ());
        let _ = done.insert("orders", 1, ());
        let _ = done.insert("orders", 2, ());
        assert!(
            !assignment_metadata_stale(&assigned, &done, &cluster, Duration::from_secs(5)).await
        );
        assert!(!assignment_metadata_stale(&[], &open, &cluster, Duration::from_secs(5)).await);
        use crate::protocol::api::NodeEndpoint;
        let mut fresh_cluster = Cluster::default();
        fresh_cluster.apply_node_endpoints(&[NodeEndpoint::new(1, "127.0.0.1", 9092, None)]);
        assert!(fresh_cluster.apply_current_leader("orders", 0, 1, 1));
        let separate = vec![
            (Arc::<str>::from("orders"), 0, 0),
            (Arc::<str>::from("orders"), 1, 0),
        ];
        assert!(
            !assignment_metadata_stale(&separate, &open, &fresh_cluster, Duration::from_secs(30))
                .await
        );
    }

    #[test]
    fn a_repeated_fetch_partition_is_applied_once() {
        let topic_t = Arc::<str>::from("t");
        let topic_u = Arc::<str>::from("u");
        let mut seen = HashMap::new();
        assert!(take_fetch_partition(&mut seen, &topic_t, 0));
        assert!(!take_fetch_partition(&mut seen, &topic_t, 0));
        assert!(take_fetch_partition(&mut seen, &topic_t, 1));
        assert!(take_fetch_partition(&mut seen, &topic_u, 0));
        assert!(Arc::ptr_eq(
            seen.get_key_value("t").map(|(name, _)| name).unwrap(),
            &topic_t
        ));
    }

    #[tokio::test]
    async fn a_topic_id_shared_by_two_names_is_not_resolved() {
        let mut by_name = HashMap::new();
        let mut by_id = HashMap::new();
        resolved_topic_identities(
            &[
                crate::protocol::api::TopicMetadata::error(0, Some("orders"), [7u8; 16]),
                crate::protocol::api::TopicMetadata::error(0, Some("trades"), [7u8; 16]),
            ],
            &HashMap::new(),
            &mut by_name,
            &mut by_id,
        )
        .await;
        assert_eq!(by_name.get("orders").copied(), Some([7u8; 16]));
        assert_eq!(by_name.get("trades").copied(), Some([7u8; 16]));
        assert!(!by_id.contains_key(&[7u8; 16]));
        let named = fetch_topic_name("", [7u8; 16], &by_id);
        assert!(named.is_ok());
        if let Ok(name) = named {
            assert!(name.is_none());
        }
        let agreed = fetch_topic_name(
            "",
            [1u8; 16],
            &HashMap::from([([1u8; 16], "orders".to_owned())]),
        );
        assert!(agreed.is_ok());
        if let Ok(name) = agreed {
            assert_eq!(name.as_deref(), Some("orders"));
        }
        assert!(fetch_topic_name(
            "trades",
            [1u8; 16],
            &HashMap::from([([1u8; 16], "orders".to_owned())])
        )
        .is_err());
        let plain = fetch_topic_name("orders", [0u8; 16], &HashMap::<[u8; 16], String>::new());
        assert!(plain.is_ok());
        if let Ok(name) = plain {
            assert_eq!(name.as_deref(), Some("orders"));
        }
    }

    #[tokio::test]
    async fn resolved_topic_identities_share_the_cached_name() {
        let name: Arc<str> = Arc::from("topic-name-longer-than-twenty-three");
        let stored = Arc::as_ptr(&name);
        let cached = HashMap::from([(Arc::clone(&name), [1u8; 16])]);
        let mut by_name = HashMap::new();
        let mut by_id = HashMap::new();
        resolved_topic_identities(
            &[crate::protocol::api::TopicMetadata::error(
                0,
                Some(name.as_ref()),
                [1u8; 16],
            )],
            &cached,
            &mut by_name,
            &mut by_id,
        )
        .await;
        assert_eq!(
            by_name
                .get_key_value(name.as_ref())
                .map(|(key, _)| Arc::as_ptr(key)),
            Some(stored)
        );
        assert_eq!(by_id.get(&[1u8; 16]).map(Arc::as_ptr), Some(stored));
    }

    #[tokio::test]
    async fn a_later_zero_topic_id_does_not_erase_the_cached_id() {
        let cached = HashMap::from([(std::sync::Arc::<str>::from("t"), [1u8; 16])]);
        let mut by_name = HashMap::new();
        let mut by_id = HashMap::new();
        resolved_topic_identities(
            &[
                crate::protocol::api::TopicMetadata::error(0, Some("t"), [1u8; 16]),
                crate::protocol::api::TopicMetadata::error(0, Some("t"), [0u8; 16]),
                crate::protocol::api::TopicMetadata::error(0, Some("u"), [2u8; 16]),
            ],
            &cached,
            &mut by_name,
            &mut by_id,
        )
        .await;
        assert_eq!(by_name.get("t").copied(), Some([1u8; 16]));
        assert_eq!(by_name.get("u").copied(), Some([2u8; 16]));
        assert_eq!(by_id.get(&[1u8; 16]).map(|name| name.as_ref()), Some("t"));
        let mut by_name = HashMap::new();
        resolved_topic_identities(
            &[
                crate::protocol::api::TopicMetadata::error(0, Some("t"), [4u8; 16]),
                crate::protocol::api::TopicMetadata::error(0, Some("t"), [0u8; 16]),
            ],
            &HashMap::new(),
            &mut by_name,
            &mut HashMap::new(),
        )
        .await;
        assert_eq!(
            by_name.get("t").copied(),
            Some([4u8; 16]),
            "a zero copy must not erase an earlier id in the same response"
        );
        let mut names = HashMap::new();
        let mut ids = HashMap::new();
        resolved_topic_identities(
            &[crate::protocol::api::TopicMetadata::error(
                0,
                Some("orders"),
                [1u8; 16],
            )],
            &HashMap::new(),
            &mut names,
            &mut ids,
        )
        .await;
        let name_ptr = names
            .get_key_value("orders")
            .map(|(name, _)| name.as_ptr())
            .unwrap_or(std::ptr::null());
        let id_ptr = ids
            .get(&[1u8; 16])
            .map(|name| name.as_ptr())
            .unwrap_or(std::ptr::null());
        let buckets = names.capacity();
        resolved_topic_identities(
            &[crate::protocol::api::TopicMetadata::error(
                0,
                Some("orders"),
                [1u8; 16],
            )],
            &HashMap::new(),
            &mut names,
            &mut ids,
        )
        .await;
        assert!(names.capacity() >= buckets);
        assert_eq!(
            names.get_key_value("orders").map(|(name, _)| name.as_ptr()),
            Some(name_ptr)
        );
        assert_eq!(ids.get(&[1u8; 16]).map(|name| name.as_ptr()), Some(id_ptr));
    }

    #[tokio::test]
    async fn a_changed_topic_id_is_a_new_log() {
        let assigned = vec![(Arc::<str>::from("t"), 0, 4), (Arc::<str>::from("u"), 1, 0)];
        let mut assigned_ids: HashMap<Arc<str>, HashMap<i32, [u8; 16]>> = HashMap::new();
        let _ = assigned_ids
            .entry(Arc::from("t"))
            .or_default()
            .insert(0, [1u8; 16]);
        let _ = assigned_ids
            .entry(Arc::from("u"))
            .or_default()
            .insert(1, [4u8; 16]);
        let mut metadata_ids = HashMap::new();
        let _ = metadata_ids.insert("t".to_string(), [2u8; 16]);
        let _ = metadata_ids.insert("u".to_string(), [4u8; 16]);
        assert_eq!(
            recreated_topic_partitions(&assigned, &assigned_ids, &metadata_ids).await,
            vec![("t".to_string(), 0, [2u8; 16])]
        );
        let _ = metadata_ids.insert("t".to_string(), [0u8; 16]);
        assert!(
            recreated_topic_partitions(&assigned, &assigned_ids, &metadata_ids)
                .await
                .is_empty()
        );
        assigned_ids.clear();
        let _ = metadata_ids.insert("t".to_string(), [2u8; 16]);
        assert!(
            recreated_topic_partitions(&assigned, &assigned_ids, &metadata_ids)
                .await
                .is_empty(),
            "the first stored id is not a recreation"
        );
    }

    #[test]
    fn a_negative_fetch_offset_is_rejected() {
        assert!(require_fetch_offset(-1).is_err());
        assert!(require_fetch_offset(0).is_ok());
        assert!(require_partition(-1).is_err());
        assert!(require_partition(0).is_ok());
    }

    #[test]
    fn a_position_past_the_high_watermark_is_truncated() {
        assert!(!position_past_high_watermark(2, 2));
        assert!(position_past_high_watermark(3, 2));
        assert!(!position_past_high_watermark(3, -1));
        assert!(position_before_log_start(1, 2));
        assert!(!position_before_log_start(2, 2));
        assert!(!position_before_log_start(0, -1));
        assert!(log_boundary_conflict(5, 2));
        assert!(!log_boundary_conflict(2, 2));
        assert!(!log_boundary_conflict(1, 4));
        assert!(!log_boundary_conflict(-1, 4));
        assert!(record_is_visible(1, 2));
        assert!(!record_is_visible(2, 2));
        assert!(record_is_visible(9, -1));
        assert!(!record_is_retained(1, 2));
        assert!(record_is_retained(2, 2));
        assert!(record_is_retained(0, -1));
        assert_eq!(cap_fetch_cursor(5, 2), 2);
        assert_eq!(cap_fetch_cursor(1, 2), 1);
        assert_eq!(cap_fetch_cursor(5, -1), 5);
    }

    #[test]
    fn lag_counts_buffered_records_and_does_not_go_negative() {
        assert_eq!(partition_lag(5, 2), Some(3));
        assert_eq!(partition_lag(5, 5), Some(0));
        assert_eq!(partition_lag(2, 5), Some(0));
        assert_eq!(partition_lag(-1, 0), None);
        assert_eq!(partition_lag(5, -1), None);
        assert_eq!(defined_position(0), Some(0));
        assert_eq!(defined_position(4), Some(4));
        assert_eq!(defined_position(-1), None);
    }

    #[test]
    fn an_unknown_list_offset_is_not_a_reset_position() {
        assert_eq!(reset_position(0), Some(0));
        assert_eq!(reset_position(4), Some(4));
        assert_eq!(reset_position(-1), None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reading_many_fetch_leaders_does_not_hold_the_caller() {
        // 2_000_000 leader ids: reading them in one pass held the caller 939ms.
        let mut cluster = crate::cluster::Cluster::default();
        for node in 0..8 {
            let _ = cluster
                .brokers
                .insert(node, format!("127.0.0.1:{}", 9092 + node));
        }
        let _ = cluster.leaders.insert(
            std::sync::Arc::from("orders"),
            (0..2_000_000).map(|index| index % 8).collect(),
        );
        let topic: std::sync::Arc<str> = std::sync::Arc::from("orders");
        let assigned: Vec<(std::sync::Arc<str>, i32, i64)> = (0..2_000_000)
            .map(|partition| (std::sync::Arc::clone(&topic), partition, 0))
            .collect();
        let completed = PartitionMap::new();
        let paused = PartitionMap::new();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = fetch_nodes_for(&assigned, &completed, &paused, &cluster) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "reading fetch leaders held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn matching_many_epoch_errors_does_not_hold_the_caller() {
        // 8_192 fenced partitions: scanning the request for each one held the caller 287ms.
        use crate::protocol::epoch::{EpochEndOffset, OffsetForLeaderTopicResult};
        let partitions: Vec<EpochEndOffset> = (0..8_192)
            .map(|partition| {
                EpochEndOffset::new(crate::error::FENCED_LEADER_EPOCH, partition, 1, -1)
            })
            .collect();
        let topics = vec![OffsetForLeaderTopicResult::new("orders", partitions)];
        let requested: Vec<(&str, i32)> =
            (0..8_192).map(|partition| ("orders", partition)).collect();
        let mut cluster = crate::cluster::Cluster::default();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = walk_epoch_topics(&mut cluster, &requested, &topics, |_, _, _, _| {}) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "matching epoch errors held the caller for {elapsed:?}"
        );
        let early = String::from("orders");
        let late = String::from("orders");
        let requested = [(early.as_str(), 0), (late.as_str(), 0)];
        let topics = vec![OffsetForLeaderTopicResult::new(
            "orders",
            vec![
                EpochEndOffset::new(crate::error::FENCED_LEADER_EPOCH, 0, 1, -1),
                EpochEndOffset::new(crate::error::FENCED_LEADER_EPOCH, 1, 1, -1),
            ],
        )];
        let retry = walk_epoch_topics(&mut cluster, &requested, &topics, |_, _, _, _| {})
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(retry, vec![(early.as_str(), 0)]);
        assert!(std::ptr::eq(
            retry.first().map(|(name, _)| *name).unwrap_or(""),
            early.as_str()
        ));
    }

    #[test]
    fn dropping_many_pending_runs_does_not_hold_the_caller() {
        // 8_192 partitions: scanning the arrival order for each one held the caller 2.22s.
        let mut pending = PendingRecords::new();
        for partition in 0..8_192 {
            pending.order.push_back(PendingRun {
                topic: TopicName::from("orders"),
                partition,
                count: 1,
            });
        }
        pending.order.push_back(PendingRun {
            topic: TopicName::from("payments"),
            partition: 0,
            count: 1,
        });
        let parts: Vec<(&str, i32)> = (0..8_192).map(|partition| ("orders", partition)).collect();
        let started = std::time::Instant::now();
        let _removed = pending.drop_many(&parts);
        let elapsed = started.elapsed();
        assert_eq!(pending.order.len(), 1);
        assert_eq!(
            pending.order.front().map(|run| run.topic.as_str()),
            Some("payments")
        );
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "dropping pending runs held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_many_fenced_records_does_not_hold_the_caller() {
        // 8_192 partitions: scanning the buffer for each one held the caller 1.19s.
        let mut records: Vec<FetchedRecord> = (0..8_192)
            .map(|partition| fetched_at("orders", partition, 10))
            .collect();
        records.push(fetched_at("payments", 0, 3));
        let cuts: Vec<(&str, i32, i64)> = (0..8_192)
            .map(|partition| ("orders", partition, 0))
            .collect();
        let started = std::time::Instant::now();
        let _removed = drop_records_at_cursors(&mut records, &cuts).await;
        let elapsed = started.elapsed();
        assert_eq!(records.len(), 1);
        assert_eq!(
            records.first().map(|record| record.topic.as_str()),
            Some("payments")
        );
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "dropping fenced records held the caller for {elapsed:?}"
        );
        let mut repeated = vec![fetched_at("orders", 0, 4), fetched_at("orders", 0, 9)];
        let _removed =
            drop_records_at_cursors(&mut repeated, &[("orders", 0, 8), ("orders", 0, 5)]).await;
        assert_eq!(repeated.len(), 1);
        assert_eq!(repeated.first().map(|record| record.offset), Some(4));
    }

    #[tokio::test]
    async fn truncation_drops_records_at_the_new_cursor() {
        let mut records = vec![
            fetched_at("t", 0, 1),
            fetched_at("t", 0, 4),
            fetched_at("u", 0, 4),
        ];
        let dropped = records.get(1).map(record_bytes);
        let removed = drop_records_at_cursors(&mut records, &[("t", 0, 4)]).await;
        assert_eq!(Some(removed), dropped);
        let kept: Vec<_> = records
            .iter()
            .map(|record| (record.topic.as_str(), record.offset))
            .collect();
        assert_eq!(kept, vec![("t", 1), ("u", 4)]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_increasing_partition_list_cannot_repeat() {
        use crate::protocol::fetch::FetchedPartition;
        let parts = [
            FetchedPartition::partition_response(0, 0),
            FetchedPartition::partition_response(1, 0),
            FetchedPartition::partition_response(4, 0),
        ];
        assert!(partitions_strictly_increase(&parts));
        assert!(partitions_strictly_increase(&[]));
        let repeated = [
            FetchedPartition::partition_response(0, 0),
            FetchedPartition::partition_response(0, 0),
        ];
        assert!(!partitions_strictly_increase(&repeated));
        let backwards = [
            FetchedPartition::partition_response(2, 0),
            FetchedPartition::partition_response(1, 0),
        ];
        assert!(!partitions_strictly_increase(&backwards));
        let orders = FetchedTopic {
            topic: "orders".to_owned(),
            topic_id: [0; 16],
            partitions: vec![
                FetchedPartition::partition_response(0, 0),
                FetchedPartition::partition_response(1, 0),
            ],
        };
        let payments = FetchedTopic {
            topic: "payments".to_owned(),
            topic_id: [0; 16],
            partitions: vec![FetchedPartition::partition_response(0, 0)],
        };
        let ids = HashMap::new();
        assert!(session_response_is_unique(
            std::slice::from_ref(&orders),
            11,
            &ids,
            &mut fetch_metadata_budget()
        )
        .await
        .unwrap());
        assert!(session_response_is_unique(
            &[orders.clone(), payments.clone()],
            11,
            &ids,
            &mut fetch_metadata_budget()
        )
        .await
        .unwrap());
        assert!(!session_response_is_unique(
            &[orders.clone(), orders],
            11,
            &ids,
            &mut fetch_metadata_budget()
        )
        .await
        .unwrap());
        let backwards = FetchedTopic {
            topic: "payments".to_owned(),
            topic_id: [0; 16],
            partitions: vec![
                FetchedPartition::partition_response(1, 0),
                FetchedPartition::partition_response(0, 0),
            ],
        };
        assert!(!session_response_is_unique(
            &[payments, backwards],
            11,
            &ids,
            &mut fetch_metadata_budget()
        )
        .await
        .unwrap());
    }

    #[test]
    fn undefined_epoch_end_does_not_rewind_the_fetch_position() {
        assert_eq!(truncated_fetch_offset(10, 4), Some(4));
        assert_eq!(truncated_fetch_offset(4, 4), None);
        assert_eq!(truncated_fetch_offset(0, 0), None);
        assert_eq!(
            truncated_fetch_offset(
                3,
                crate::protocol::epoch::EpochEndOffset::UNDEFINED_EPOCH_OFFSET
            ),
            None
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn offset_for_leader_epoch_resolves_the_fetched_epoch() {
        let mut cluster = Cluster::default();
        let _ = cluster
            .leader_epochs
            .insert(std::sync::Arc::from("t"), vec![4, 6]);
        let topics = offset_for_leader_epoch_topics(
            &cluster,
            &[2, crate::RecordBatch::NO_PARTITION_LEADER_EPOCH],
            &[("t", 0), ("t", 1)],
        )
        .await;
        assert_eq!(topics.len(), 1);
        assert!(std::ptr::eq(topics[0].0, "t"));
        assert_eq!(topics[0].1[0].partition, 0);
        assert_eq!(topics[0].1[0].current_leader_epoch, 4);
        assert_eq!(topics[0].1[0].leader_epoch, 2);
        assert_eq!(topics[0].1[1].partition, 1);
        assert_eq!(topics[0].1[1].current_leader_epoch, 6);
        assert_eq!(topics[0].1[1].leader_epoch, 6);
        let _ = cluster
            .leader_epochs
            .insert(std::sync::Arc::from("u"), vec![8]);
        let mixed =
            offset_for_leader_epoch_topics(&cluster, &[1, 3, 5], &[("t", 1), ("u", 0), ("t", 0)])
                .await;
        assert_eq!(mixed.len(), 2);
        assert_eq!(mixed[0].0, "t");
        assert_eq!(mixed[0].1[0].partition, 0);
        assert_eq!(mixed[0].1[0].leader_epoch, 5);
        assert_eq!(mixed[0].1[1].partition, 1);
        assert_eq!(mixed[0].1[1].leader_epoch, 1);
        assert_eq!(mixed[1].0, "u");
        assert_eq!(mixed[1].1[0].partition, 0);
        assert_eq!(mixed[1].1[0].leader_epoch, 3);
    }

    #[test]
    fn a_short_topic_list_does_not_allocate_a_set() {
        let mut seen = ShortSet::new();
        assert!(seen.insert("orders"));
        assert!(seen.insert("payments"));
        assert!(!seen.insert("orders"));
        assert!(seen.contains(&"payments"));
        assert!(!seen.contains(&"trades"));
        assert_eq!(seen.heap.capacity(), 0);
        let names = [
            "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p", "q",
        ];
        let mut many = ShortSet::new();
        for name in names {
            assert!(many.insert(name));
        }
        assert!(many.heap.capacity() > 0);
        assert!(many.contains(&"a"));
        assert!(many.contains(&"q"));
        assert!(many.remove(&"a"));
        assert!(!many.contains(&"a"));
        assert!(many.contains(&"q"));
    }

    #[test]
    fn epoch_recovery_names_are_unique_and_sorted() {
        let names = unique_coord_topics(["payments", "orders", "orders", "payments"]);
        assert_eq!(names, vec!["orders".to_owned(), "payments".to_owned()]);
        let mut reused = Vec::new();
        fill_reused_topics(&mut reused, ["payments", "orders", "orders", "payments"]);
        reused.sort();
        assert_eq!(reused, names);
        let capacity = reused.capacity();
        fill_reused_topics(&mut reused, ["orders"]);
        reused.sort();
        assert_eq!(reused, vec!["orders".to_owned()]);
        assert!(reused.capacity() >= capacity);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn clearing_many_fetch_plan_topics_does_not_hold_the_caller() {
        let mut topics: HashMap<std::sync::Arc<str>, Vec<FetchPartition>> = HashMap::new();
        for index in 0..2_000_000 {
            let _stored = topics.insert(std::sync::Arc::from(format!("topic-{index}")), Vec::new());
        }
        let mut plan = HashMap::new();
        let _stored = plan.insert(1, topics);
        let started = std::time::Instant::now();
        tokio::select! {
            _ = Consumer::clear_fetch_plan(&mut plan) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let clear_elapsed = started.elapsed();
        let started = std::time::Instant::now();
        let task = tokio::spawn(async move {
            Consumer::prune_fetch_plan(&mut plan).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let prune_elapsed = started.elapsed();
        task.abort();
        assert!(
            clear_elapsed < std::time::Duration::from_millis(80)
                && prune_elapsed < std::time::Duration::from_millis(80),
            "clearing a fetch plan held the caller for {clear_elapsed:?}; pruning it held the caller for {prune_elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn finishing_many_assigned_fetches_does_not_hold_the_caller() {
        let mut assigned = Vec::with_capacity(2_000_000);
        let paused: PartitionMap<()> = PartitionMap::new();
        let mut completed: PartitionMap<()> = PartitionMap::new();
        for index in 0..2_000_000 {
            let name: std::sync::Arc<str> = std::sync::Arc::from(format!("topic-{index}"));
            let _stored = completed.insert_shared(&name, 0, ());
            assigned.push((name, 0, 0i64));
        }
        let started = std::time::Instant::now();
        tokio::select! {
            _ = Consumer::assigned_fetches_finished(&assigned, &paused, &completed) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "finishing assigned fetches held the caller for {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn a_fetch_plan_drops_empty_topics_and_keeps_filled_ones() {
        let mut plan: HashMap<i32, HashMap<std::sync::Arc<str>, Vec<FetchPartition>>> =
            HashMap::new();
        let mut topics = HashMap::new();
        let _stored = topics.insert(
            std::sync::Arc::<str>::from("orders"),
            vec![FetchPartition::partition_data(0, 4, -1, 1, Some(1), None)],
        );
        let _stored = topics.insert(std::sync::Arc::<str>::from("idle"), Vec::new());
        let _stored = plan.insert(1, topics);
        let _stored = plan.insert(2, HashMap::new());
        Consumer::prune_fetch_plan(&mut plan).await;
        assert!(!plan.contains_key(&2));
        let kept = plan.get(&1).and_then(|topics| topics.get("orders"));
        assert_eq!(kept.map(|parts| parts.len()), Some(1));
        assert_eq!(
            kept.and_then(|parts| parts.first())
                .map(|part| part.fetch_offset),
            Some(4)
        );
        assert!(plan
            .get(&1)
            .is_some_and(|topics| topics.get("idle").is_none()));
        Consumer::clear_fetch_plan(&mut plan).await;
        assert!(plan
            .get(&1)
            .is_some_and(|topics| topics.get("orders").is_some_and(|parts| parts.is_empty())));
    }

    #[tokio::test]
    async fn an_unfinished_partition_stops_the_fetch_check() {
        let paused = PartitionMap::new();
        let mut completed = PartitionMap::new();
        let orders: std::sync::Arc<str> = std::sync::Arc::from("orders");
        let payments: std::sync::Arc<str> = std::sync::Arc::from("payments");
        let _stored = completed.insert_shared(&orders, 0, ());
        let assigned = vec![
            (std::sync::Arc::clone(&orders), 0, 1),
            (std::sync::Arc::clone(&payments), 1, 2),
        ];
        assert!(
            !Consumer::assigned_fetches_finished(&assigned, &paused, &completed).await,
            "payments is still fetching"
        );
        let _stored = completed.insert_shared(&payments, 1, ());
        assert!(Consumer::assigned_fetches_finished(&assigned, &paused, &completed).await);
        let assigned = vec![(std::sync::Arc::clone(&payments), 1, 2)];
        let mut paused = PartitionMap::new();
        let _stored = paused.insert_shared(&payments, 1, ());
        assert!(
            Consumer::assigned_fetches_finished(&assigned, &paused, &PartitionMap::new()).await
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouping_many_preferred_partitions_does_not_hold_the_caller() {
        let mut preferred: PartitionMap<i32> = PartitionMap::new();
        for index in 0..2_000_000 {
            let _stored = preferred.insert_owned(TopicName::from(format!("topic-{index}")), 0, 1);
        }
        let cluster = Cluster::default();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = snapshot_preferred_epochs(&preferred, &cluster) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let snapshot_elapsed = started.elapsed();
        let watched = snapshot_preferred_epochs(&preferred, &cluster).await;
        let started = std::time::Instant::now();
        tokio::select! {
            _ = drop_stale_preferred(&mut preferred, &cluster, &watched) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let drop_elapsed = started.elapsed();
        assert!(
            snapshot_elapsed < std::time::Duration::from_millis(80)
                && drop_elapsed < std::time::Duration::from_millis(80),
            "grouping preferred partitions held the caller for {snapshot_elapsed:?}; dropping stale ones held it for {drop_elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn finding_many_recreated_topics_does_not_hold_the_caller() {
        let mut assigned = Vec::with_capacity(2_000_000);
        let mut assigned_ids: HashMap<std::sync::Arc<str>, HashMap<i32, [u8; 16]>> = HashMap::new();
        let mut metadata_ids: HashMap<std::sync::Arc<str>, [u8; 16]> = HashMap::new();
        for index in 0..2_000_000 {
            let name: std::sync::Arc<str> = std::sync::Arc::from(format!("topic-{index}"));
            let mut parts = HashMap::new();
            let _stored = parts.insert(0, [1u8; 16]);
            let _stored = assigned_ids.insert(std::sync::Arc::clone(&name), parts);
            let _stored = metadata_ids.insert(std::sync::Arc::clone(&name), [2u8; 16]);
            assigned.push((name, 0, 0));
        }
        let started = std::time::Instant::now();
        let task = tokio::spawn(async move {
            let _changed =
                recreated_topic_partitions(&assigned, &assigned_ids, &metadata_ids).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let elapsed = started.elapsed();
        task.abort();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "finding recreated topics held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn resolving_many_topic_identities_does_not_hold_the_caller() {
        let topics: Vec<(String, [u8; 16])> = (0..2_000_000)
            .map(|index| {
                let mut topic_id = [0u8; 16];
                topic_id[..8].copy_from_slice(
                    &u64::try_from(index)
                        .expect("nonnegative test index")
                        .to_le_bytes(),
                );
                (format!("topic-{index}"), topic_id)
            })
            .collect();
        let cached: HashMap<std::sync::Arc<str>, [u8; 16]> = HashMap::new();
        let listed: Vec<crate::protocol::api::TopicMetadata> = topics
            .iter()
            .map(|(name, id)| crate::protocol::api::TopicMetadata::error(0, Some(name), *id))
            .collect();
        let started = std::time::Instant::now();
        let task = tokio::spawn(async move {
            let mut names = HashMap::new();
            let mut ids = HashMap::new();
            resolved_topic_identities(&listed, &cached, &mut names, &mut ids).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let elapsed = started.elapsed();
        task.abort();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "resolving topic identities held the caller for {elapsed:?}"
        );
        let mut names = HashMap::new();
        let mut ids = HashMap::new();
        resolved_topic_identities(
            &[crate::protocol::api::TopicMetadata::error(
                0,
                Some("orders"),
                [1u8; 16],
            )],
            &HashMap::new(),
            &mut names,
            &mut ids,
        )
        .await;
        assert_eq!(names.get("orders").copied(), Some([1u8; 16]));
        assert_eq!(
            ids.get(&[1u8; 16]).map(|name| name.as_ref()),
            Some("orders")
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn indexing_many_metadata_names_does_not_hold_the_caller() {
        let topics: Vec<crate::protocol::api::TopicMetadata> = (0..2_000_000)
            .map(|index| crate::protocol::api::TopicMetadata {
                error_code: 0,
                name: Some(format!("topic-{index}")),
                topic_id: [0; 16],
                is_internal: false,
                partitions: Vec::new(),
                topic_authorized_operations: -1,
            })
            .collect();
        let elapsed = {
            let mut work = std::pin::pin!(partition_indexes_for_names(&topics, ["topic-0"]));
            let started = std::time::Instant::now();
            tokio::select! {
                _ = &mut work => started.elapsed(),
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => started.elapsed(),
            }
        };
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "indexing metadata names held the caller for {elapsed:?}",
        );
        let sample = [
            crate::protocol::api::TopicMetadata {
                error_code: 0,
                name: Some("orders".to_string()),
                topic_id: [1; 16],
                is_internal: false,
                partitions: Vec::new(),
                topic_authorized_operations: -1,
            },
            crate::protocol::api::TopicMetadata {
                error_code: 0,
                name: Some("payments".to_string()),
                topic_id: [2; 16],
                is_internal: false,
                partitions: Vec::new(),
                topic_authorized_operations: -1,
            },
        ];
        let indexed = partition_indexes_for_names(&sample, ["payments", "orders"])
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(indexed.len(), 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn checking_many_topic_metadata_does_not_hold_the_caller() {
        let mut cluster = Cluster::default();
        let _broker = cluster.brokers.insert(1, "127.0.0.1:9092".to_string());
        let topics: Vec<String> = (0..2_000_000)
            .map(|index| {
                let name = format!("topic-{index}");
                assert!(cluster.apply_current_leader(&name, 0, 1, 1));
                name
            })
            .collect();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = topics_metadata_fresh(topics.iter().map(String::as_str), |topic| {
                cluster.topic_fresh(topic, std::time::Duration::from_secs(30))
            }) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        assert!(
            started.elapsed() < std::time::Duration::from_millis(80),
            "checking topic metadata held the caller for {:?}",
            started.elapsed()
        );
        assert!(
            !topics_metadata_fresh(["missing"], |topic| {
                cluster.topic_fresh(topic, std::time::Duration::from_secs(30))
            })
            .await
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn checking_many_fresh_assignments_does_not_hold_the_caller() {
        let mut cluster = Cluster::default();
        let _broker = cluster.brokers.insert(1, "127.0.0.1:9092".to_string());
        let assigned: Vec<(std::sync::Arc<str>, i32, i64)> = (0..2_000_000)
            .map(|index| {
                let name: std::sync::Arc<str> = std::sync::Arc::from(format!("topic-{index}"));
                assert!(cluster.apply_current_leader(name.as_ref(), 0, 1, 1));
                (name, 0, 0)
            })
            .collect();
        let completed = PartitionMap::new();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = assignment_metadata_stale(
                &assigned,
                &completed,
                &cluster,
                std::time::Duration::from_secs(30),
            ) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        assert!(
            started.elapsed() < std::time::Duration::from_millis(80),
            "checking fresh assignments held the caller for {:?}",
            started.elapsed()
        );
        assert!(
            !assignment_metadata_stale(
                &assigned[..1],
                &completed,
                &cluster,
                std::time::Duration::from_secs(30),
            )
            .await
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn filling_many_reused_topics_does_not_hold_the_caller() {
        let names: Vec<String> = (0..2_000_000)
            .map(|index| format!("topic-{index}"))
            .collect();
        let mut topics = Vec::new();
        let started = std::time::Instant::now();
        tokio::select! {
            () = fill_reused_topics_cooperative(&mut topics, names.iter().map(String::as_str)) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        assert!(
            started.elapsed() < std::time::Duration::from_millis(80),
            "filling reused topics held the caller for {:?}",
            started.elapsed()
        );
        let mut got = vec!["kept".to_string()];
        fill_reused_topics_cooperative(&mut got, ["payments", "orders", "orders"]).await;
        let mut expect = vec!["kept".to_string()];
        fill_reused_topics(&mut expect, ["payments", "orders", "orders"]);
        assert_eq!(got, expect);
        let capacity = got.capacity();
        fill_reused_topics_cooperative(&mut got, ["orders"]).await;
        assert_eq!(got, vec!["orders".to_string()]);
        assert!(got.capacity() >= capacity);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn validating_many_assigned_partitions_does_not_hold_the_caller() {
        let raw: Vec<(String, i32)> = (0..2_000_000i32)
            .map(|partition| ("orders".to_string(), partition))
            .collect();
        let tps: Vec<TopicPartition> = raw.into_iter().map(Into::into).collect();
        let started = std::time::Instant::now();
        tokio::select! {
            result = validate_topic_partitions(&tps) => {
                result.unwrap_or(());
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let validate_elapsed = started.elapsed();
        assert!(
            validate_elapsed < std::time::Duration::from_millis(80),
            "validating assigned partitions held the caller for {validate_elapsed:?}"
        );
        let started = std::time::Instant::now();
        tokio::select! {
            result = require_unique_offset_partitions_cooperative(
                tps.iter().map(|tp| (tp.topic.as_str(), tp.partition)),
            ) => {
                result.unwrap_or(());
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let unique_elapsed = started.elapsed();
        assert!(
            unique_elapsed < std::time::Duration::from_millis(80),
            "checking unique assigned partitions held the caller for {unique_elapsed:?}"
        );
        assert!(
            validate_topic_partitions(&[TopicPartition::new("bad name", 0)])
                .await
                .is_err()
        );
        assert!(
            validate_topic_partitions(&[TopicPartition::new("orders", 0)])
                .await
                .is_ok()
        );
        assert!(
            require_unique_offset_partitions_cooperative([("orders", 0), ("orders", 0)])
                .await
                .is_err()
        );
        assert!(
            require_unique_offset_partitions_cooperative([("orders", 0), ("orders", 1)])
                .await
                .is_ok()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn seeking_many_assigned_partitions_does_not_hold_the_caller() {
        // 20_000 one-at-a-time seeks held the caller for 2.8s.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let _accept = tokio::spawn(async move {
            loop {
                if listener.accept().await.is_err() {
                    break;
                }
            }
        });
        let conn = crate::net::BrokerConn::connect(&addr, "seek-hold", Duration::from_secs(2))
            .await
            .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
        let topic: Arc<str> = Arc::from("orders");
        let count = 2_000_000i32;
        for partition in 0..count {
            consumer.push_assigned(Arc::clone(&topic), partition, 0);
        }
        consumer.ensure_cursor_index().await;
        let queries: Vec<(&str, i32, i64)> = (0..count)
            .map(|partition| ("orders", partition, 0))
            .collect();
        let values: Vec<(i64, i64, i32)> = (0..count).map(|_| (3, 0, 0)).collect();
        let started = std::time::Instant::now();
        tokio::select! {
            result = consumer.apply_listed_seeks(&queries, &values) => {
                result.unwrap_or(());
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "seeking assigned partitions held the caller for {elapsed:?}"
        );
        consumer
            .apply_listed_seeks(
                &[("orders", 0i32, 0i64), ("orders", 1, 0)],
                &[(11i64, 0, 0), (12, 0, 0)],
            )
            .await
            .unwrap();
        assert_eq!(consumer.assigned_offset("orders", 0), Some(11));
        assert_eq!(consumer.assigned_offset("orders", 1), Some(12));
        assert_eq!(
            consumer.fetched_epochs.first().copied(),
            Some(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH)
        );
        let before = consumer.assigned_offset("orders", 4);
        assert!(consumer
            .apply_listed_seeks(&[("orders", 4i32, 0i64)], &[(-1i64, 0, 0)])
            .await
            .is_err());
        assert_eq!(consumer.assigned_offset("orders", 4), before);
        assert!(consumer
            .apply_listed_seeks(&[("orders", -1i32, 0i64)], &[(1i64, 0, 0)])
            .await
            .is_err());
        assert!(consumer
            .apply_listed_seeks(&[("missing", 0i32, 0i64)], &[(1i64, 0, 0)])
            .await
            .is_err());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn copying_many_fetch_partitions_does_not_hold_the_caller() {
        let topic: Arc<str> = Arc::from("orders");
        let partitions: Vec<FetchPartition> = (0..4_000_000i32)
            .map(|partition| FetchPartition::partition_data(partition, 0, -1, 1, None, None))
            .collect();
        let planned = [PlannedFetch {
            topic: &topic,
            topic_id: [1u8; 16],
            partitions: &partitions,
        }];
        let started = std::time::Instant::now();
        tokio::select! {
            _ = copy_planned_fetch_topics(&planned) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "copying fetch partitions held the caller for {elapsed:?}"
        );
        let few = [
            FetchPartition::partition_data(1, 9, -1, 1, None, None),
            FetchPartition::partition_data(2, 8, -1, 1, None, None),
        ];
        let planned = PlannedFetch {
            topic: &topic,
            topic_id: [2u8; 16],
            partitions: &few,
        };
        let copied = copy_planned_fetch_topics(std::slice::from_ref(&planned)).await;
        let first = copied.first();
        assert_eq!(first.map(|topic| topic.topic_id), Some([2u8; 16]));
        assert_eq!(
            first
                .and_then(|topic| topic.partitions.first())
                .map(|partition| { (partition.partition, partition.fetch_offset) }),
            Some((1, 9))
        );
        assert_eq!(
            first
                .and_then(|topic| topic.partitions.get(1))
                .map(|partition| { (partition.partition, partition.fetch_offset) }),
            Some((2, 8))
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn clearing_many_session_stamps_does_not_hold_the_caller() {
        let mut session_for_stamps = BrokerFetchSession::default();
        let mut parts = SessionParts::new();
        for partition in 0..5_000_000i32 {
            let _ = parts.insert(
                partition,
                SessionPartition {
                    id: [1u8; 16],
                    data: FetchPartition::partition_data(partition, 0, -1, 1, None, None),
                    stamp: 1,
                },
            );
        }
        let _stored = session_for_stamps
            .partitions
            .insert(Arc::from("orders"), parts);
        let started = std::time::Instant::now();
        tokio::select! {
            () = session_for_stamps.clear_session_stamps() => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert_eq!(
            session_for_stamps
                .partitions
                .values()
                .map(HashMap::len)
                .sum::<usize>(),
            5_000_000
        );
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "clearing session stamps held the caller for {elapsed:?}"
        );
        let mut few = BrokerFetchSession::default();
        let mut one = SessionParts::new();
        let _ = one.insert(
            3,
            SessionPartition {
                id: [1u8; 16],
                data: FetchPartition::partition_data(3, 0, -1, 1, None, None),
                stamp: 9,
            },
        );
        let _stored = few.partitions.insert(Arc::from("orders"), one);
        few.clear_session_stamps().await;
        assert_eq!(
            few.partitions
                .get("orders")
                .and_then(|parts| parts.get(&3))
                .map(|stored| stored.stamp),
            Some(0)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn refreshing_many_session_topic_ids_does_not_hold_the_caller() {
        let topic: Arc<str> = Arc::from("orders");
        let mut session = BrokerFetchSession {
            id_names_dirty: true,
            ..BrokerFetchSession::default()
        };
        let mut parts = SessionParts::new();
        for partition in 0..2_000_000i32 {
            let mut id = [0u8; 16];
            id[..4].copy_from_slice(&partition.to_le_bytes());
            let _ = parts.insert(
                partition,
                SessionPartition {
                    id,
                    data: FetchPartition::partition_data(partition, 0, -1, 1, None, None),
                    stamp: 1,
                },
            );
        }
        let _stored = session.partitions.insert(topic, parts);
        let elapsed = {
            let mut work = std::pin::pin!(session.refresh_id_names());
            let started = std::time::Instant::now();
            tokio::select! {
                () = &mut work => started.elapsed(),
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => started.elapsed(),
            }
        };
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "refreshing session topic ids held the caller for {elapsed:?}"
        );
        let mut clean = BrokerFetchSession {
            id_names_dirty: false,
            ..BrokerFetchSession::default()
        };
        let _ = clean.id_names.insert([9u8; 16], Arc::from("kept"));
        clean.refresh_id_names().await;
        assert_eq!(
            clean.id_names.get(&[9u8; 16]).map(Arc::as_ref),
            Some("kept")
        );
        let topic: Arc<str> = Arc::from("orders");
        let mut fresh = BrokerFetchSession {
            id_names_dirty: true,
            ..BrokerFetchSession::default()
        };
        let mut parts = SessionParts::new();
        let _ = parts.insert(
            1,
            SessionPartition {
                id: [1u8; 16],
                data: FetchPartition::partition_data(1, 0, -1, 1, None, None),
                stamp: 1,
            },
        );
        let _ = parts.insert(
            2,
            SessionPartition {
                id: [1u8; 16],
                data: FetchPartition::partition_data(2, 0, -1, 1, None, None),
                stamp: 1,
            },
        );
        let _stored = fresh.partitions.insert(Arc::clone(&topic), parts);
        fresh.refresh_id_names().await;
        assert_eq!(
            fresh.id_names.get(&[1u8; 16]).map(Arc::as_ref),
            Some(topic.as_ref())
        );
        assert!(!fresh.id_names_dirty);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_many_unprepared_session_partitions_does_not_hold_the_caller() {
        let topic: Arc<str> = Arc::from("orders");
        let mut session = BrokerFetchSession {
            version: Some(12),
            metadata: FetchMetadata::new(7, 1),
            stamp: 1,
            ..BrokerFetchSession::default()
        };
        let mut parts = SessionParts::new();
        for partition in 0..2_000_000 {
            let _ = parts.insert(
                partition,
                SessionPartition {
                    id: [1u8; 16],
                    data: FetchPartition::partition_data(partition, 0, -1, 1, None, None),
                    stamp: 1,
                },
            );
        }
        let _stored = session.partitions.insert(Arc::clone(&topic), parts);
        let elapsed = {
            let mut work = std::pin::pin!(session.prepare(&[], 12));
            let started = std::time::Instant::now();
            tokio::select! {
                _ = &mut work => started.elapsed(),
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => started.elapsed(),
            }
        };
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "dropping unprepared session partitions held the caller for {elapsed:?}"
        );
        let topic: Arc<str> = Arc::from("orders");
        let mut session = BrokerFetchSession {
            version: Some(12),
            metadata: FetchMetadata::new(7, 1),
            stamp: 1,
            ..BrokerFetchSession::default()
        };
        let kept = FetchPartition::partition_data(1, 0, -1, 1, None, None);
        let mut parts = SessionParts::new();
        let _ = parts.insert(
            1,
            SessionPartition {
                id: [1u8; 16],
                data: kept.clone(),
                stamp: 1,
            },
        );
        let _ = parts.insert(
            2,
            SessionPartition {
                id: [1u8; 16],
                data: FetchPartition::partition_data(2, 0, -1, 1, None, None),
                stamp: 1,
            },
        );
        let _stored = session.partitions.insert(Arc::clone(&topic), parts);
        let planned = PlannedFetch {
            topic: &topic,
            topic_id: [1u8; 16],
            partitions: std::slice::from_ref(&kept),
        };
        let request = session.prepare(std::slice::from_ref(&planned), 12).await;
        assert!(session
            .partitions
            .get(topic.as_ref())
            .is_some_and(|parts| parts.contains_key(&1)));
        assert!(session
            .partitions
            .get(topic.as_ref())
            .is_none_or(|parts| !parts.contains_key(&2)));
        assert!(request
            .forgotten
            .iter()
            .any(|topic| topic.partitions.contains(&2)));
        let topic: Arc<str> = Arc::from("orders");
        let items: Vec<(Arc<str>, [u8; 16], i32)> = (0..2_000_000)
            .map(|partition| (Arc::clone(&topic), [1u8; 16], partition))
            .collect();
        let mut forgotten = HashMap::new();
        let forgotten_elapsed = {
            let mut recording = std::pin::pin!(record_session_forgotten(&mut forgotten, items));
            let started = std::time::Instant::now();
            tokio::select! {
                () = &mut recording => started.elapsed(),
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => started.elapsed(),
            }
        };
        assert!(
            forgotten_elapsed < std::time::Duration::from_millis(80),
            "recording forgotten session partitions held the caller for {forgotten_elapsed:?}"
        );
        let mut ids: Vec<i32> = (0..2_000_000).collect();
        let started = std::time::Instant::now();
        ids.sort_unstable();
        let sort_elapsed = started.elapsed();
        assert!(
            sort_elapsed < std::time::Duration::from_millis(80),
            "sorting forgotten partitions held the caller for {sort_elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retaining_many_assigned_topic_ids_does_not_hold_the_caller() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let accept = tokio::spawn(async move {
            let _held = listener.accept().await;
            std::future::pending::<()>().await;
        });
        let conn =
            crate::net::BrokerConn::connect(&address, "plan", std::time::Duration::from_secs(2))
                .await
                .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
        let topic: Arc<str> = Arc::from("orders");
        let mut parts = HashMap::new();
        for partition in 0..2_000_000 {
            let _ = parts.insert(partition, [1u8; 16]);
        }
        let _stored = consumer
            .assigned_topic_ids
            .insert(Arc::clone(&topic), parts);
        consumer.assigned = (0..2_000_000)
            .map(|partition| (Arc::clone(&topic), partition, 4))
            .collect();
        let live = Consumer::index_live_partitions(&consumer.assigned).await;
        let elapsed = {
            let mut work = std::pin::pin!(Consumer::retain_assigned_topic_ids(
                &mut consumer.assigned_topic_ids,
                &live,
            ));
            let started = std::time::Instant::now();
            tokio::select! {
                () = &mut work => started.elapsed(),
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => started.elapsed(),
            }
        };
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "retaining assigned topic ids held the caller for {elapsed:?}"
        );
        let payments: Arc<str> = Arc::from("payments");
        let mut stored = HashMap::new();
        let _ = stored.insert(
            Arc::clone(&topic),
            HashMap::from([(1, [1u8; 16]), (2, [2u8; 16])]),
        );
        let _ = stored.insert(Arc::clone(&payments), HashMap::from([(4, [4u8; 16])]));
        let mut live = HashMap::new();
        let _ = live.insert(Arc::clone(&topic), HashSet::from([1]));
        Consumer::retain_assigned_topic_ids(&mut stored, &live).await;
        assert_eq!(
            stored
                .get(topic.as_ref())
                .and_then(|parts| parts.get(&1))
                .copied(),
            Some([1u8; 16])
        );
        assert!(stored
            .get(topic.as_ref())
            .is_none_or(|parts| parts.get(&2).is_none()));
        assert!(!stored.contains_key(payments.as_ref()));
        drop(accept);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn filling_many_delivered_positions_does_not_hold_the_caller() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let accept = tokio::spawn(async move {
            let _held = listener.accept().await;
            std::future::pending::<()>().await;
        });
        let conn =
            crate::net::BrokerConn::connect(&address, "plan", std::time::Duration::from_secs(2))
                .await
                .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
        let topic: Arc<str> = Arc::from("orders");
        consumer.assigned = (0..5_000_000)
            .map(|partition| (Arc::clone(&topic), partition, 4))
            .collect();
        let mut positions = Vec::new();
        let started = std::time::Instant::now();
        tokio::select! {
            () = consumer.fill_delivered_positions_shared_cooperative(&mut positions) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "filling delivered positions held the caller for {elapsed:?}"
        );
        consumer.assigned = vec![(Arc::from("orders"), 1, 4), (Arc::from("payments"), 2, -1)];
        let mut positions = Vec::new();
        consumer
            .fill_delivered_positions_shared_cooperative(&mut positions)
            .await;
        assert_eq!(
            positions
                .iter()
                .map(|(topic, partition, offset)| (topic.as_ref(), *partition, *offset))
                .collect::<Vec<_>>(),
            vec![("orders", 1, 4)]
        );
        drop(accept);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reading_many_commit_offsets_does_not_hold_the_caller() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let accept = tokio::spawn(async move {
            let _held = listener.accept().await;
            std::future::pending::<()>().await;
        });
        let conn =
            crate::net::BrokerConn::connect(&address, "plan", std::time::Duration::from_secs(2))
                .await
                .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
        let topic: Arc<str> = Arc::from("orders");
        consumer.assigned = (0..2_000_000)
            .map(|partition| (Arc::clone(&topic), partition, 4))
            .collect();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = consumer.delivered_commit_offsets_cooperative() => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "reading commit offsets held the caller for {elapsed:?}"
        );
        consumer.assigned = vec![(Arc::from("orders"), 1, 4), (Arc::from("payments"), 2, -1)];
        let offsets = consumer.delivered_commit_offsets_cooperative().await;
        let first = offsets.first().map(|(partition, metadata)| {
            (
                partition.topic.clone(),
                partition.partition,
                metadata.offset(),
            )
        });
        assert_eq!(first, Some(("orders".to_string(), 1, 4)));
        assert_eq!(offsets.len(), 1);
        drop(accept);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn listing_many_paused_partitions_does_not_hold_the_caller() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let accept = tokio::spawn(async move {
            let _held = listener.accept().await;
            std::future::pending::<()>().await;
        });
        let conn =
            crate::net::BrokerConn::connect(&address, "plan", std::time::Duration::from_secs(2))
                .await
                .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
        let topic: Arc<str> = Arc::from("orders");
        consumer.assigned = (0..2_000_000)
            .map(|partition| (Arc::clone(&topic), partition, 0))
            .collect();
        let parts: Vec<TopicPartition> = (0..2_000_000)
            .map(|partition| TopicPartition::new("orders", partition))
            .collect();
        consumer.pause_async(parts).await;
        let started = std::time::Instant::now();
        tokio::select! {
            _ = consumer.paused_async() => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "listing paused partitions held the caller for {elapsed:?}"
        );
        consumer.assigned = vec![
            (Arc::from("orders"), 1, 0),
            (Arc::from("payments"), 2, 0),
            (Arc::from("billing"), 3, 0),
        ];
        consumer.paused.clear();
        consumer
            .pause_async([
                TopicPartition::new("orders", 1),
                TopicPartition::new("billing", 3),
            ])
            .await;
        assert_eq!(
            consumer.paused_async().await,
            vec![
                TopicPartition::new("orders", 1),
                TopicPartition::new("billing", 3),
            ]
        );
        drop(accept);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pausing_many_partitions_does_not_hold_the_caller() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let accept = tokio::spawn(async move {
            loop {
                if listener.accept().await.is_err() {
                    break;
                }
            }
        });
        let conn =
            crate::net::BrokerConn::connect(&address, "plan", std::time::Duration::from_secs(2))
                .await
                .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
        let parts: Vec<TopicPartition> = (0..2_000_000)
            .map(|partition| TopicPartition::new("orders", partition))
            .collect();
        let resume_parts = parts.clone();
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move { consumer.pause_async(parts).await });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let elapsed = started.elapsed();
        worker.abort();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "pausing partitions held the caller for {elapsed:?}"
        );
        let conn =
            crate::net::BrokerConn::connect(&address, "plan", std::time::Duration::from_secs(2))
                .await
                .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
        consumer.pause_async(resume_parts.clone()).await;
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move { consumer.resume_async(resume_parts).await });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let resume_elapsed = started.elapsed();
        worker.abort();
        assert!(
            resume_elapsed < std::time::Duration::from_millis(80),
            "resuming partitions held the caller for {resume_elapsed:?}"
        );
        let conn =
            crate::net::BrokerConn::connect(&address, "plan", std::time::Duration::from_secs(2))
                .await
                .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
        consumer
            .pause_async([
                TopicPartition::new("orders", 1),
                TopicPartition::new("payments", 2),
            ])
            .await;
        consumer
            .resume_async([TopicPartition::new("orders", 1)])
            .await;
        assert!(consumer.paused.contains("payments", 2));
        assert!(!consumer.paused.contains("orders", 1));
        drop(accept);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reading_many_positions_does_not_hold_the_caller() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let accept = tokio::spawn(async move {
            let _held = listener.accept().await;
            std::future::pending::<()>().await;
        });
        let conn =
            crate::net::BrokerConn::connect(&address, "plan", std::time::Duration::from_secs(2))
                .await
                .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
        let topic: Arc<str> = Arc::from("orders");
        consumer.assigned = (0..2_000_000)
            .map(|partition| (Arc::clone(&topic), partition, 4))
            .collect();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = consumer.positions_async() => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "reading positions held the caller for {elapsed:?}"
        );
        consumer.assigned = vec![
            (Arc::from("orders"), 1, 4),
            (Arc::from("payments"), 2, -1),
            (Arc::from("billing"), 3, 9),
        ];
        assert_eq!(
            consumer.positions_async().await,
            vec![
                (TopicPartition::new("orders", 1), 4),
                (TopicPartition::new("billing", 3), 9),
            ]
        );
        drop(accept);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reading_many_assignments_does_not_hold_the_caller() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let accept = tokio::spawn(async move {
            let _held = listener.accept().await;
            std::future::pending::<()>().await;
        });
        let conn =
            crate::net::BrokerConn::connect(&address, "plan", std::time::Duration::from_secs(2))
                .await
                .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
        let topic: Arc<str> = Arc::from("orders");
        consumer.assigned = (0..2_000_000)
            .map(|partition| (Arc::clone(&topic), partition, 0))
            .collect();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = consumer.assignment_async() => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "reading an assignment held the caller for {elapsed:?}"
        );
        consumer.assigned = vec![(Arc::from("orders"), 1, 0), (Arc::from("payments"), 2, 0)];
        let assigned = consumer.assignment_async().await;
        assert_eq!(
            assigned,
            vec![
                TopicPartition::new("orders", 1),
                TopicPartition::new("payments", 2),
            ]
        );
        drop(accept);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn placing_many_assigned_fetches_does_not_hold_the_caller() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let accept = tokio::spawn(async move {
            let _held = listener.accept().await;
            std::future::pending::<()>().await;
        });
        let conn =
            crate::net::BrokerConn::connect(&address, "plan", std::time::Duration::from_secs(2))
                .await
                .unwrap();
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
        let topic: Arc<str> = Arc::from("orders");
        consumer.assigned = (0..2_000_000)
            .map(|partition| (Arc::clone(&topic), partition, 0))
            .collect();
        let _stored = consumer
            .cluster
            .leaders
            .insert(Arc::clone(&topic), vec![1; 2_000_000]);
        let mut planned = HashMap::new();
        let completed = PartitionMap::new();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = consumer.place_assigned_fetches(&mut planned, &completed) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        assert!(
            started.elapsed() < std::time::Duration::from_millis(80),
            "placing assigned fetches held the caller for {:?}",
            started.elapsed()
        );
        let sample_topic: Arc<str> = Arc::from("payments");
        consumer.assigned = vec![
            (Arc::clone(&sample_topic), 0, 4),
            (Arc::clone(&sample_topic), 1, 9),
        ];
        let _sample_leaders = consumer
            .cluster
            .leaders
            .insert(Arc::clone(&sample_topic), vec![4]);
        let mut sample = HashMap::new();
        let missing = consumer
            .place_assigned_fetches(&mut sample, &completed)
            .await;
        assert!(missing);
        assert_eq!(
            sample
                .get(&4)
                .and_then(|topics| topics.get(sample_topic.as_ref()))
                .map(Vec::len),
            Some(1)
        );
        accept.abort();
    }

    #[test]
    fn an_unreachable_preferred_replica_returns_to_the_leader() {
        use crate::protocol::api::NodeEndpoint;
        let mut cluster = Cluster::default();
        cluster.apply_node_endpoints(&[
            NodeEndpoint::new(1, "10.0.0.1", 9092, None),
            NodeEndpoint::new(7, "10.0.0.7", 9092, None),
        ]);
        assert!(cluster.apply_current_leader("t", 0, 1, 4));
        let mut preferred = PartitionMap::new();
        let _ = preferred.insert("t", 0, 7);
        let part = FetchPartition {
            partition: 0,
            current_leader_epoch: 4,
            fetch_offset: 3,
            last_fetched_epoch: -1,
            log_start_offset: INVALID_LOG_START_OFFSET,
            partition_max_bytes: 1,
            replica_directory_id: [0; 16],
        };
        let mut by_leader: HashMap<i32, HashMap<String, Vec<FetchPartition>>> = HashMap::new();
        by_leader
            .entry(7)
            .or_default()
            .entry("t".to_owned())
            .or_default()
            .push(part.clone());
        assert!(is_preferred_only_target(
            &preferred, &cluster, 7, &by_leader
        ));
        assert!(reroute_unreachable_preferred(
            &mut preferred,
            &cluster,
            7,
            &mut by_leader
        ));
        assert!(preferred.get("t", 0).is_none());
        assert!(!by_leader.contains_key(&7));
        assert_eq!(
            by_leader
                .get(&1)
                .and_then(|topics| topics.get("t"))
                .and_then(|parts| parts.first())
                .map(|part| part.fetch_offset),
            Some(3)
        );
        by_leader
            .entry(1)
            .or_default()
            .entry("t".to_owned())
            .or_default()
            .push(part);
        let _ = preferred.insert("t", 0, 1);
        assert!(!is_preferred_only_target(
            &preferred, &cluster, 1, &by_leader
        ));
        assert!(!reroute_unreachable_preferred(
            &mut preferred,
            &cluster,
            1,
            &mut by_leader
        ));
        assert_eq!(preferred.get("t", 0).copied(), Some(1));
    }

    #[test]
    fn an_unknown_preferred_replica_uses_the_leader() {
        assert_eq!(fetch_target(Some(7), false, Some(1)), Some(1));
        assert_eq!(fetch_target(Some(7), true, Some(1)), Some(7));
        assert_eq!(fetch_target(None, false, Some(1)), Some(1));
        assert_eq!(fetch_target(Some(7), false, None), None);
    }

    #[test]
    fn a_leader_epoch_change_drops_the_preferred_replica() {
        let mut previous = HashMap::new();
        let _ = previous.insert("t".into(), vec![4, 4]);
        let _ = previous.insert("u".into(), vec![2]);
        let mut current = HashMap::new();
        let _ = current.insert("t".into(), vec![4, 9]);
        let preferred = vec![("t".into(), 0), ("t".into(), 1), ("u".into(), 0)];
        let dropped = preferred_partitions_to_drop(&preferred, &previous, &current);
        assert_eq!(dropped, vec![("t".into(), 1), ("u".into(), 0)]);
        let kept = preferred_partitions_to_drop(&[("t".into(), 0)], &previous, &current);
        assert!(kept.is_empty());
    }

    #[test]
    fn a_fetch_session_reuses_the_topic_allocation() {
        let topic = session_topic([1; 16], 4);
        let mut session = BrokerFetchSession::default();
        let legacy = prepare_session(&mut session, &[topic.as_plan()], 4);
        assert_eq!(
            legacy.topics.first().map(|item| Arc::as_ptr(&item.topic)),
            Some(Arc::as_ptr(&topic.topic))
        );
        let full = prepare_session(&mut session, &[topic.as_plan()], 12);
        assert_eq!(
            full.topics.first().map(|item| Arc::as_ptr(&item.topic)),
            Some(Arc::as_ptr(&topic.topic))
        );
        session.response(&session_header(0, 91), 12).unwrap();
        let mut moved = session_topic([1; 16], 5);
        moved.topic = Arc::clone(&topic.topic);
        let incremental = prepare_session(&mut session, &[moved.as_plan()], 12);
        assert_eq!(
            incremental
                .topics
                .first()
                .map(|item| Arc::as_ptr(&item.topic)),
            Some(Arc::as_ptr(&topic.topic))
        );
        let kept = incremental
            .topics
            .first()
            .map(|item| item.partitions.as_ptr())
            .expect("partition list");
        let kept_topics = incremental.topics.as_ptr();
        session.response(&session_header(0, 91), 12).unwrap();
        session.reclaim_request_partitions(incremental);
        let mut again = session_topic([1; 16], 6);
        again.topic = Arc::clone(&topic.topic);
        let next = prepare_session(&mut session, &[again.as_plan()], 12);
        assert_eq!(
            next.topics.first().map(|item| item.partitions.as_ptr()),
            Some(kept)
        );
        assert_eq!(next.topics.as_ptr(), kept_topics);
    }

    #[test]
    fn a_steady_fetch_session_keeps_the_topic_id_index() {
        let topic = session_topic([1; 16], 4);
        let mut session = BrokerFetchSession::default();
        let _ = prepare_session(&mut session, &[topic.as_plan()], 13);
        let first = session
            .id_names
            .get(&[1; 16])
            .cloned()
            .unwrap_or_else(|| panic!("topic id"));
        assert!(Arc::ptr_eq(&first, &topic.topic));
        let _ = prepare_session(&mut session, &[topic.as_plan()], 13);
        let second = session
            .id_names
            .get(&[1; 16])
            .cloned()
            .unwrap_or_else(|| panic!("topic id"));
        assert!(Arc::ptr_eq(&first, &second));
        assert!(!session.id_names_dirty);
    }

    #[test]
    fn fetch_session_abandoned_request_requires_full_map_and_closes_known_session() {
        let topic = session_topic([1; 16], 0);
        let mut session = BrokerFetchSession::default();
        let first = prepare_session(&mut session, &[topic.as_plan()], 17);
        assert_eq!(first.metadata, FetchMetadata::INITIAL);
        session.response(&session_header(0, 91), 17).unwrap();
        let second = prepare_session(&mut session, &[topic.as_plan()], 17);
        assert_eq!(second.metadata, FetchMetadata::new(91, 1));
        assert!(second.topics.is_empty());
        // No response was observed; an outer future may have been canceled.
        let third = prepare_session(&mut session, &[topic.as_plan()], 17);
        assert_eq!(third.metadata, FetchMetadata::new(91, 0));
        assert_eq!(third.topics.len(), 1);
        assert!(third.forgotten.is_empty());
    }

    #[test]
    fn fetch_session_topic_id_replacement_forgets_old_identity() {
        let mut session = BrokerFetchSession::default();
        let _ = prepare_topic(&mut session, [1; 16], 0, 17);
        session.response(&session_header(0, 91), 17).unwrap();
        let request = prepare_topic(&mut session, [2; 16], 0, 17);
        assert_eq!(request.topics[0].topic_id, [2; 16]);
        assert_eq!(request.forgotten[0].topic_id, [1; 16]);
        assert_eq!(request.forgotten[0].partitions, [0]);
    }

    #[test]
    fn fetch_session_failure_or_malformed_header_resets_before_partition_application() {
        for code in [
            error::FETCH_SESSION_ID_NOT_FOUND,
            error::INVALID_FETCH_SESSION_EPOCH,
            error::FETCH_SESSION_TOPIC_ID_ERROR,
        ] {
            let mut session = BrokerFetchSession::default();
            let _ = prepare_topic(&mut session, [1; 16], 0, 17);
            session.response(&session_header(0, 91), 17).unwrap();
            let _ = prepare_topic(&mut session, [1; 16], 0, 17);
            assert!(
                matches!(session.response(&session_header(code, 0), 17), Err(Error::Broker { code: got, .. }) if got == code)
            );
            let request = prepare_topic(&mut session, [1; 16], 0, 17);
            assert!(request.metadata.is_full());
            assert_eq!(request.topics.len(), 1);
            if code == error::FETCH_SESSION_ID_NOT_FOUND {
                assert_eq!(request.metadata, FetchMetadata::INITIAL);
            } else {
                assert_eq!(request.metadata, FetchMetadata::new(91, 0));
            }
        }
        let mut session = BrokerFetchSession::default();
        let _ = prepare_topic(&mut session, [1; 16], 0, 17);
        assert!(session.response(&Bytes::from_static(&[0; 6]), 17).is_err());
        assert!(prepare_topic(&mut session, [1; 16], 0, 17)
            .metadata
            .is_full());
    }

    #[test]
    fn fetch_session_decline_version_change_and_epoch_wrap() {
        let mut session = BrokerFetchSession::default();
        let _ = prepare_topic(&mut session, [1; 16], 0, 17);
        session.response(&session_header(0, 0), 17).unwrap();
        assert_eq!(prepare_topic(&mut session, [1; 16], 0, 17).topics.len(), 1);
        session.response(&session_header(0, 91), 17).unwrap();
        session.metadata = FetchMetadata::new(91, i32::MAX);
        let _ = prepare_topic(&mut session, [1; 16], 0, 17);
        session.response(&session_header(0, 91), 17).unwrap();
        assert_eq!(session.metadata, FetchMetadata::new(91, 1));
        let changed = prepare_topic(&mut session, [1; 16], 0, 12);
        assert!(changed.metadata.is_full());
        assert_eq!(changed.topics.len(), 1);
        let legacy = prepare_topic(&mut session, [1; 16], 0, 6);
        assert_eq!(legacy.metadata, FetchMetadata::LEGACY);
        assert_eq!(legacy.topics.len(), 1);
        assert!(session.partitions.is_empty());
    }

    #[test]
    fn topic_name_inlines_short_names_and_heaps_long_ones() {
        let short = TopicName::from("nb-fetch");
        assert_eq!(short.as_str(), "nb-fetch");
        assert!(matches!(short, TopicName::Inline(_, _)));
        let cloned = short.clone();
        assert_eq!(cloned, short);
        assert_eq!(cloned, "nb-fetch");
        assert_eq!(String::from("nb-fetch"), cloned);
        let long = "topic-name-longer-than-twenty-three";
        let heaped = TopicName::from(long);
        let cloned = heaped.clone();
        assert!(matches!(
            (&heaped, &cloned),
            (TopicName::Heap(left), TopicName::Heap(right)) if Arc::ptr_eq(left, right)
        ));
        assert_eq!(heaped.as_str(), long);
        assert_eq!(String::from(heaped.as_str()), long);
        assert_eq!(TopicPartition::new(&short, 0).topic, "nb-fetch");
        assert_eq!(TopicPartition::new(&heaped, 1).topic, long);
    }

    #[test]
    fn fetch_future_can_move_between_runtime_threads() {
        fn assert_send<T: Send>(_: T) {}
        fn check(consumer: &mut Consumer) {
            assert_send(consumer.fetch());
        }
        let _ = check as fn(&mut Consumer);
    }

    #[test]
    fn record_bytes_convert_to_producer_bytes() {
        let short = RecordBytes::from(&b"key"[..]);
        assert_eq!(Bytes::from(short), &b"key"[..]);

        let long = Bytes::from(vec![42; RECORD_BYTES_INLINE + 1]);
        let original = long.as_ptr();
        let converted = Bytes::from(RecordBytes::from(long));
        assert_eq!(converted.as_ptr(), original);
        assert_eq!(converted, vec![42; RECORD_BYTES_INLINE + 1]);
    }

    #[test]
    fn preferred_topic_groups_share_a_long_name() {
        let mut preferred = PartitionMap::new();
        let long = TopicName::from("topic-name-longer-than-twenty-three");
        let TopicName::Heap(stored) = &long else {
            panic!("long topic");
        };
        let stored = Arc::as_ptr(stored);
        let _ = preferred.insert_owned(long, 1, 4);
        let _ = preferred.insert_owned(TopicName::from("nb-fetch"), 0, 1);
        let groups = preferred.topic_groups();
        let long_group = groups.iter().find(|(topic, _)| topic.as_str().len() > 23);
        let Some((topic, partitions)) = long_group else {
            panic!("missing long topic");
        };
        let TopicName::Heap(shared) = topic else {
            panic!("long topic was copied");
        };
        assert_eq!(Arc::as_ptr(shared), stored);
        assert_eq!(partitions.as_slice(), [1]);
        let short = groups
            .iter()
            .find(|(topic, _)| topic.as_str() == "nb-fetch");
        assert!(matches!(
            short.map(|(topic, _)| topic),
            Some(TopicName::Inline(_, _))
        ));
    }

    #[tokio::test]
    async fn a_changed_leader_epoch_drops_only_that_preferred_replica() {
        let mut preferred = PartitionMap::new();
        let long = TopicName::from("topic-name-longer-than-twenty-three");
        let TopicName::Heap(stored) = &long else {
            panic!("long topic");
        };
        let stored = Arc::as_ptr(stored);
        let _ = preferred.insert_owned(long, 0, 4);
        let _ = preferred.insert_owned(TopicName::from("nb-fetch"), 1, 1);
        let _ = preferred.insert_owned(TopicName::from("nb-fetch"), 2, 2);
        let mut cluster = Cluster::default();
        cluster.set_leader_epoch("nb-fetch", 1, 4);
        cluster.set_leader_epoch("nb-fetch", 2, 7);
        let watched = snapshot_preferred_epochs(&preferred, &cluster).await;
        let long_group = watched.iter().find(|(topic, _)| topic.as_str().len() > 23);
        let Some((topic, rows)) = long_group else {
            panic!("missing long topic");
        };
        let TopicName::Heap(shared) = topic else {
            panic!("long topic was copied");
        };
        assert_eq!(Arc::as_ptr(shared), stored);
        assert!(matches!(
            rows,
            SlotList::One((0, crate::RecordBatch::NO_PARTITION_LEADER_EPOCH))
        ));
        drop_stale_preferred(&mut preferred, &cluster, &watched).await;
        assert_eq!(preferred.get("nb-fetch", 1).copied(), Some(1));
        cluster.set_leader_epoch("nb-fetch", 1, 5);
        drop_stale_preferred(&mut preferred, &cluster, &watched).await;
        assert!(preferred.get("nb-fetch", 1).is_none());
        assert_eq!(preferred.get("nb-fetch", 2).copied(), Some(2));
        assert_eq!(
            preferred
                .get("topic-name-longer-than-twenty-three", 0)
                .copied(),
            Some(4)
        );
    }

    fn rec(topic: &str, partition: i32, offset: i64) -> FetchedRecord {
        FetchedRecord {
            topic: topic.into(),
            partition,
            offset,
            timestamp: 0,
            timestamp_type: TimestampType::CreateTime,
            key: None,
            value: None,
            headers: Vec::new(),
            leader_epoch: None,
        }
    }

    #[test]
    fn consumer_records_partitions_and_filters() {
        let mut last_a0 = rec("a", 0, 3);
        last_a0.leader_epoch = Some(7);
        let recs = ConsumerRecords::from(vec![
            rec("a", 0, 1),
            rec("a", 1, 2),
            last_a0,
            rec("b", 0, 4),
        ]);
        assert_eq!(recs.count(), 4);
        assert_eq!(recs.len(), 4);
        assert!(!recs.is_empty());
        assert!(ConsumerRecords::empty().is_empty());
        assert_eq!(ConsumerRecords::empty().count(), 0);
        assert_eq!(
            recs.partitions(),
            vec![
                TopicPartition::new("a", 0),
                TopicPartition::new("a", 1),
                TopicPartition::new("b", 0),
            ]
        );
        let a0: Vec<_> = recs.records(("a", 0)).map(|r| r.offset).collect();
        assert_eq!(a0, vec![1, 3]);
        assert_eq!(recs.records_for_topic("a").count(), 3);
        assert_eq!(recs.records_for_topic("missing").count(), 0);
        let via_ref: Vec<_> = (&recs).into_iter().map(|r| r.offset).collect();
        assert_eq!(via_ref, vec![1, 2, 3, 4]);
        assert_eq!(
            recs.next_offsets(),
            vec![
                (
                    TopicPartition::new("a", 0),
                    OffsetAndMetadata::new(4).with_leader_epoch(7)
                ),
                (TopicPartition::new("a", 1), OffsetAndMetadata::new(3),),
                (TopicPartition::new("b", 0), OffsetAndMetadata::new(5),),
            ]
        );
        let mut later = rec("a", 0, 8);
        later.leader_epoch = Some(9);
        let one = ConsumerRecords::from(vec![rec("a", 0, 1), rec("a", 0, 2)]);
        assert_eq!(one.partitions(), vec![TopicPartition::new("a", 0)]);
        assert_eq!(
            one.next_offsets(),
            vec![(TopicPartition::new("a", 0), OffsetAndMetadata::new(3))]
        );
        let at_end = ConsumerRecords::from(vec![rec("a", 0, i64::MAX)]);
        assert_eq!(at_end.partitions(), vec![TopicPartition::new("a", 0)]);
        assert!(at_end.next_offsets().is_empty());
        let interleaved = ConsumerRecords::from(vec![rec("a", 0, 1), rec("b", 0, 4), later]);
        assert_eq!(
            interleaved.partitions(),
            vec![TopicPartition::new("a", 0), TopicPartition::new("b", 0)]
        );
        assert_eq!(
            interleaved.next_offsets(),
            vec![
                (
                    TopicPartition::new("a", 0),
                    OffsetAndMetadata::new(9).with_leader_epoch(9)
                ),
                (TopicPartition::new("b", 0), OffsetAndMetadata::new(5)),
            ]
        );
    }

    #[test]
    fn a_multi_leader_fetch_does_not_wait_past_the_deadline() {
        let window = Duration::from_millis(10);
        assert_eq!(
            multi_leader_grace(Duration::ZERO, Duration::from_secs(1)),
            window
        );
        assert_eq!(
            multi_leader_grace(Duration::from_millis(4), Duration::from_millis(20)),
            Duration::from_millis(6)
        );
        assert_eq!(
            multi_leader_grace(Duration::from_millis(4), Duration::from_millis(3)),
            Duration::from_millis(3)
        );
        assert_eq!(
            multi_leader_grace(window, Duration::from_secs(1)),
            Duration::ZERO
        );
        assert_eq!(
            multi_leader_grace(Duration::ZERO, Duration::ZERO),
            Duration::ZERO
        );
    }

    #[test]
    fn a_shared_list_offsets_deadline_keeps_only_the_time_left() {
        let start = Instant::now();
        let deadline = start + Duration::from_millis(100);
        assert_eq!(
            remaining_offset_timeout(deadline, start),
            Duration::from_millis(100)
        );
        assert_eq!(
            remaining_offset_timeout(deadline, start + Duration::from_millis(40)),
            Duration::from_millis(60)
        );
        assert_eq!(
            remaining_offset_timeout(deadline, start + Duration::from_millis(100)),
            Duration::ZERO
        );
        assert_eq!(
            remaining_offset_timeout(deadline, start + Duration::from_millis(150)),
            Duration::ZERO
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouping_many_list_offsets_does_not_hold_the_caller() {
        // 2_000_000 partitions: grouping the request held the caller 396ms.
        let queries: Vec<(&str, i32, i64)> =
            (0..2_000_000).map(|index| ("orders", index, 0)).collect();
        let indexes: Vec<usize> = (0..queries.len()).collect();
        let cluster = Cluster::default();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = list_offset_topic_groups(&queries, &indexes, &cluster) => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "grouping list offsets held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouped_list_offsets_keep_topic_order() {
        let queries = [
            ("orders", 1, -1i64),
            ("orders", 2, -1),
            ("payments", 0, -2),
            ("orders", 0, -1),
        ];
        let mut cluster = Cluster::default();
        cluster.set_leader_epoch("orders", 0, 7);
        cluster.set_leader_epoch("orders", 1, 11);
        cluster.set_leader_epoch("payments", 0, 5);
        let groups = list_offset_topic_groups(&queries, &[0, 1, 2, 3], &cluster).await;
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].0, "orders");
        let orders: Vec<_> = groups[0]
            .1
            .iter()
            .map(|p| (p.partition, p.current_leader_epoch))
            .collect();
        assert_eq!(orders, [(1, 11), (2, -1), (0, 7)]);
        assert_eq!(groups[1].0, "payments");
        assert_eq!(groups[1].1[0].timestamp, -2);
        assert_eq!(groups[1].1[0].current_leader_epoch, 5);
    }

    #[test]
    fn list_offsets_rejects_an_invalid_topic_before_a_request() {
        let err = require_list_offset_target("bad name", 0)
            .unwrap_err()
            .to_string();
        assert!(err.contains("Topic name is invalid"), "{err}");
        assert!(require_list_offset_target("", 0).is_err());
        assert!(require_list_offset_target("orders", -1).is_err());
        assert!(require_list_offset_target("orders", 0).is_ok());
        assert!(require_unique_offset_partitions([("orders", 0), ("orders", 1)]).is_ok());
        let mut claimed: HashMap<&str, HashSet<i32>> = HashMap::new();
        assert!(claim_topic_partition(&mut claimed, "orders", 0));
        assert!(claim_topic_partition(&mut claimed, "orders", 1));
        assert!(!claim_topic_partition(&mut claimed, "orders", 0));
        assert!(claim_topic_partition(&mut claimed, "payments", 0));
        let duplicate = require_unique_offset_partitions([("orders", 0), ("orders", 0)])
            .unwrap_err()
            .to_string();
        assert!(
            duplicate.contains("duplicate offset partition"),
            "{duplicate}"
        );
    }

    #[test]
    fn a_saturated_batch_count_does_not_jump_the_fetch_cursor() {
        let record = |offset| crate::protocol::records::Record {
            offset,
            timestamp: 0,
            key: None,
            value: None,
            headers: Vec::new(),
        };
        let mut batch = crate::RecordBatch::from_records(vec![record(0), record(0), record(0)]);
        batch.base_offset = i64::MAX - 1;
        for item in &mut batch.records {
            item.offset = i64::MAX - 2;
        }
        assert_eq!(batch_fetch_end(&batch).unwrap(), i64::MAX - 1);
        assert_eq!(
            fetch_end_after(None, Some(i64::MAX - 2)).unwrap(),
            i64::MAX - 1
        );
        assert_eq!(fetch_end_after(Some(11), Some(1)).unwrap(), 11);
        assert_eq!(fetch_end_after(Some(2), Some(5)).unwrap(), 6);
        let mut normal = crate::RecordBatch::from_records(vec![record(0), record(0)]);
        normal.records[0].offset = 0;
        normal.records[1].offset = 4;
        assert_eq!(batch_fetch_end(&normal).unwrap(), 5);
    }

    #[test]
    fn a_record_at_i64_max_has_no_next_offset() {
        assert_eq!(exclusive_fetch_offset(10), Some(11));
        assert_eq!(exclusive_fetch_offset(i64::MAX), None);
        let recs = ConsumerRecords::from(vec![rec("a", 0, i64::MAX), rec("b", 0, 4)]);
        assert_eq!(
            recs.next_offsets(),
            vec![(TopicPartition::new("b", 0), OffsetAndMetadata::new(5))]
        );
    }

    #[test]
    fn java_core_type_getters_match_fields() {
        let tp = TopicPartition::new("events", 3);
        assert_eq!(tp.topic(), "events");
        assert_eq!(tp.partition(), 3);
        let cluster_md = TopicPartition::cluster_metadata();
        assert_eq!(cluster_md.topic(), Topic::CLUSTER_METADATA_TOPIC_NAME);
        assert_eq!(cluster_md.partition(), 0);
        assert_eq!(cluster_md.to_string(), "__cluster_metadata-0");
        let tid = TopicIdPartition::from_topic(crate::Uuid::ONE, 3, "events");
        assert_eq!(tid.topic_id(), crate::Uuid::ONE);
        assert_eq!(tid.topic(), "events");
        assert_eq!(tid.partition(), 3);
        assert_eq!(tid.topic_partition(), &tp);
        assert_eq!(
            TopicIdPartition::new(crate::Uuid::ONE, tp.clone()).to_string(),
            "AAAAAAAAAAAAAAAAAAAAAQ:events-3"
        );
        assert_eq!(tid.to_string(), "AAAAAAAAAAAAAAAAAAAAAQ:events-3");
        let committed = OffsetAndMetadata::with_metadata(9, "meta").with_leader_epoch(2);
        assert_eq!(committed.offset(), 9);
        assert_eq!(committed.leader_epoch(), Some(2));
        assert_eq!(committed.metadata(), "meta");
        assert_eq!(
            committed.to_string(),
            "OffsetAndMetadata{offset=9, leaderEpoch=2, metadata='meta'}"
        );
        assert_eq!(
            OffsetAndMetadata::new(1).to_string(),
            "OffsetAndMetadata{offset=1, leaderEpoch=null, metadata=''}"
        );
        assert_eq!(OffsetAndMetadata::NO_METADATA, "");
        assert_eq!(OffsetAndMetadata::INVALID_OFFSET, -1);
        assert_eq!(
            OffsetAndMetadata::new(1).metadata(),
            OffsetAndMetadata::NO_METADATA
        );
        let listed = OffsetAndTimestamp::new(5, 1_700_000_000_000).with_leader_epoch(4);
        assert_eq!(listed.offset(), 5);
        assert_eq!(listed.timestamp(), 1_700_000_000_000);
        assert_eq!(listed.leader_epoch(), Some(4));
        assert_eq!(
            listed.to_string(),
            "(timestamp=1700000000000, leaderEpoch=4, offset=5)"
        );
        assert_eq!(
            OffsetAndTimestamp::new(1, 2).to_string(),
            "(timestamp=2, leaderEpoch=null, offset=1)"
        );
        assert_eq!(OffsetAndTimestamp::UNKNOWN_OFFSET, -1);
        assert_eq!(OffsetAndTimestamp::UNKNOWN_TIMESTAMP, -1);
        let info = PartitionInfo {
            topic: "t".into(),
            partition: 1,
            leader: 2,
            leader_epoch: 8,
            replicas: vec![2, 3],
            isr: vec![2],
            offline_replicas: vec![3],
        };
        assert_eq!(info.topic(), "t");
        assert_eq!(info.partition(), 1);
        assert_eq!(info.leader(), 2);
        assert_eq!(info.leader_epoch(), 8);
        assert_eq!(info.replicas(), &[2, 3]);
        assert_eq!(info.isr(), &[2]);
        assert_eq!(info.offline_replicas(), &[3]);
        assert_eq!(
            info.to_string(),
            "Partition(topic = t, partition = 1, leader = 2, replicas = [2,3], isr = [2], offlineReplicas = [3])"
        );
        let md = PartitionMetadata {
            error_code: 0,
            partition_index: 1,
            leader_id: 2,
            leader_epoch: 8,
            replica_nodes: vec![2, 3],
            isr_nodes: vec![2],
            offline_replicas: vec![3],
        };
        assert_eq!(PartitionInfo::from_partition_metadata("t", &md), info);
        assert_eq!(
            PartitionInfo::from_partition_metadata("t", &md.without_leader_epoch()).leader_epoch(),
            crate::RecordBatch::NO_PARTITION_LEADER_EPOCH
        );
        let no_leader = PartitionInfo {
            topic: "t".into(),
            partition: 0,
            leader: MetadataResponse::NO_LEADER_ID,
            leader_epoch: crate::RecordBatch::NO_PARTITION_LEADER_EPOCH,
            replicas: Vec::new(),
            isr: Vec::new(),
            offline_replicas: Vec::new(),
        };
        assert_eq!(no_leader.leader(), MetadataResponse::NO_LEADER_ID);
        assert_eq!(
            no_leader.leader_epoch(),
            crate::RecordBatch::NO_PARTITION_LEADER_EPOCH
        );
        assert_eq!(
            no_leader.to_string(),
            "Partition(topic = t, partition = 0, leader = none, replicas = [], isr = [], offlineReplicas = [])"
        );
        let rec = rec("t", 0, 11);
        assert_eq!(rec.topic(), "t");
        assert_eq!(rec.partition(), 0);
        assert_eq!(rec.offset(), 11);
        assert_eq!(rec.timestamp(), 0);
        assert_eq!(rec.timestamp_type(), TimestampType::CreateTime);
        assert!(rec.key().is_none());
        assert!(rec.value().is_none());
        assert!(rec.headers().is_empty());
        assert!(rec.last_header("k").is_none());
        assert_eq!(rec.headers_for_key("k").count(), 0);
        assert!(rec.leader_epoch().is_none());
        assert_eq!(
            FetchedRecord::NO_TIMESTAMP,
            crate::RecordBatch::NO_TIMESTAMP
        );
        assert_eq!(FetchedRecord::NULL_SIZE, -1);
        assert_eq!(rec.serialized_key_size(), FetchedRecord::NULL_SIZE);
        assert_eq!(rec.serialized_value_size(), FetchedRecord::NULL_SIZE);
        assert_eq!(
            rec.to_string(),
            "ConsumerRecord(topic = t, partition = 0, leaderEpoch = null, offset = 11, CreateTime = 0, deliveryCount = null, serialized key size = -1, serialized value size = -1, headers = RecordHeaders(headers = [], isReadOnly = true), key = null, value = null)"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn abandoning_a_finished_fetch_lets_the_broker_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&open);
        let peer = tokio::spawn(async move {
            let mut first = true;
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                if first {
                    first = false;
                    let flag = Arc::clone(&flag);
                    let _started = flag.fetch_add(1, Ordering::SeqCst);
                    let _reader = tokio::spawn(async move {
                        let mut buf = [0u8; 8];
                        loop {
                            match socket.read(&mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => continue,
                            }
                        }
                        let _left = flag.fetch_sub(1, Ordering::SeqCst);
                    });
                } else {
                    let _held = tokio::spawn(async move {
                        let mut buf = [0u8; 8];
                        loop {
                            match socket.read(&mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => continue,
                            }
                        }
                    });
                }
            }
        });
        let leader = BrokerConn::connect(&addr, "finished-fetch", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let holding = BrokerConn::connect(&addr, "fetch-holder", Duration::from_secs(2))
            .await
            .unwrap();
        let mut set = tokio::task::JoinSet::new();
        let _ = set.spawn(async move {
            (
                FetchReply {
                    node: 1,
                    version: 4,
                    received_at: Instant::now(),
                    body: Ok(bytes::Bytes::new()),
                },
                leader,
                SessionFetchRequest {
                    metadata: crate::protocol::fetch::FetchMetadata::INITIAL,
                    topics: Vec::new(),
                    forgotten: Vec::new(),
                },
            )
        });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), holding);
        consumer
            .abandon_fetch_flight(InflightFetches {
                set: Some(set),
                pending: HashSet::new(),
            })
            .await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "abandoning a finished fetch left the broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn abandoning_an_inflight_fetch_lets_the_broker_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&open);
        let peer = tokio::spawn(async move {
            let mut first = true;
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                if first {
                    first = false;
                    let flag = Arc::clone(&flag);
                    let _started = flag.fetch_add(1, Ordering::SeqCst);
                    let _reader = tokio::spawn(async move {
                        let mut buf = [0u8; 8];
                        loop {
                            match socket.read(&mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => continue,
                            }
                        }
                        let _left = flag.fetch_sub(1, Ordering::SeqCst);
                    });
                } else {
                    let _held = tokio::spawn(async move {
                        let mut buf = [0u8; 8];
                        loop {
                            match socket.read(&mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => continue,
                            }
                        }
                    });
                }
            }
        });
        let leader = BrokerConn::connect(&addr, "inflight-fetch", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let holding = BrokerConn::connect(&addr, "fetch-holder", Duration::from_secs(2))
            .await
            .unwrap();
        let mut set = tokio::task::JoinSet::new();
        let _spawned = set.spawn(async move {
            let _hold = leader;
            std::future::pending::<(FetchReply, BrokerConn, SessionFetchRequest)>().await
        });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), holding);
        consumer
            .abandon_fetch_flight(InflightFetches {
                set: Some(set),
                pending: HashSet::new(),
            })
            .await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "abandoning an in-flight fetch left the broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_wakeup_drops_a_finished_fetch_and_lets_the_broker_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&open);
        let peer = tokio::spawn(async move {
            let mut first = true;
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                if first {
                    first = false;
                    let flag = Arc::clone(&flag);
                    let _started = flag.fetch_add(1, Ordering::SeqCst);
                    let _reader = tokio::spawn(async move {
                        let mut buf = [0u8; 8];
                        loop {
                            match socket.read(&mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => continue,
                            }
                        }
                        let _left = flag.fetch_sub(1, Ordering::SeqCst);
                    });
                } else {
                    let _held = tokio::spawn(async move {
                        let mut buf = [0u8; 8];
                        loop {
                            match socket.read(&mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => continue,
                            }
                        }
                    });
                }
            }
        });
        let leader = BrokerConn::connect(&addr, "wakeup-fetch", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let holding = BrokerConn::connect(&addr, "wakeup-holder", Duration::from_secs(2))
            .await
            .unwrap();
        let mut set = tokio::task::JoinSet::new();
        let _ = set.spawn(async move {
            (
                FetchReply {
                    node: 1,
                    version: 4,
                    received_at: Instant::now(),
                    body: Ok(bytes::Bytes::new()),
                },
                leader,
                SessionFetchRequest {
                    metadata: crate::protocol::fetch::FetchMetadata::INITIAL,
                    topics: Vec::new(),
                    forgotten: Vec::new(),
                },
            )
        });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), holding);
        consumer.inflight_fetches = Some(set);
        consumer.finish_cancelled_fetches().await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "a wakeup left a finished fetch broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelling_an_inflight_fetch_lets_the_broker_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&open);
        let peer = tokio::spawn(async move {
            let mut first = true;
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                if first {
                    first = false;
                    let flag = Arc::clone(&flag);
                    let _started = flag.fetch_add(1, Ordering::SeqCst);
                    let _reader = tokio::spawn(async move {
                        let mut buf = [0u8; 8];
                        loop {
                            match socket.read(&mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => continue,
                            }
                        }
                        let _left = flag.fetch_sub(1, Ordering::SeqCst);
                    });
                } else {
                    let _held = tokio::spawn(async move {
                        let mut buf = [0u8; 8];
                        loop {
                            match socket.read(&mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => continue,
                            }
                        }
                    });
                }
            }
        });
        let leader = BrokerConn::connect(&addr, "cancel-fetch", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let holding = BrokerConn::connect(&addr, "cancel-holder", Duration::from_secs(2))
            .await
            .unwrap();
        let mut set = tokio::task::JoinSet::new();
        let _spawned = set.spawn(async move {
            let _hold = leader;
            std::future::pending::<(FetchReply, BrokerConn, SessionFetchRequest)>().await
        });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), holding);
        consumer.inflight_fetches = Some(set);
        consumer.finish_cancelled_fetches().await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "cancelling an in-flight fetch left the broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn finishing_an_inflight_fetch_lets_the_broker_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&open);
        let peer = tokio::spawn(async move {
            let mut first = true;
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                if first {
                    first = false;
                    let flag = Arc::clone(&flag);
                    let _started = flag.fetch_add(1, Ordering::SeqCst);
                    let _reader = tokio::spawn(async move {
                        let mut buf = [0u8; 8];
                        loop {
                            match socket.read(&mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => continue,
                            }
                        }
                        let _left = flag.fetch_sub(1, Ordering::SeqCst);
                    });
                } else {
                    let _held = tokio::spawn(async move {
                        let mut buf = [0u8; 8];
                        loop {
                            match socket.read(&mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => continue,
                            }
                        }
                    });
                }
            }
        });
        let leader = BrokerConn::connect(&addr, "finish-fetch", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let holding = BrokerConn::connect(&addr, "finish-holder", Duration::from_secs(2))
            .await
            .unwrap();
        let mut set = tokio::task::JoinSet::new();
        let _spawned = set.spawn(async move {
            let _hold = leader;
            std::future::pending::<(FetchReply, BrokerConn, SessionFetchRequest)>().await
        });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let mut consumer = Consumer::test_holding(ConsumerConfig::default(), holding);
        consumer.inflight_fetches = Some(set);
        consumer
            .finish_inflight_fetches(Duration::from_millis(200))
            .await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "finishing an in-flight fetch left the broker blocked in a read"
        );
        peer.abort();
    }
}
