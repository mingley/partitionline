use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI16, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::{BufMut, Bytes, BytesMut};
use tokio::sync::{mpsc, oneshot, Mutex, Notify};

use crate::cluster::Cluster;
use crate::error::{self, Error, Result};
use crate::net::{BrokerConn, TlsConfig};
use crate::partitioner::{
    partition_for_key, to_positive, Partitioner, PartitionerBox, StickyState, StickyTag,
};
use crate::protocol::api::{
    decode_metadata_response_into_cooperative, decode_produce_acks_into_cooperative,
    encode_metadata_request, encode_metadata_request_ref_cooperative, ApiVersion,
    ApiVersionsResponse, MetadataResponse, ProduceAck, ProduceRequest,
};
use crate::protocol::api_keys::{
    pick_version, ADD_OFFSETS_TO_TXN, ADD_PARTITIONS_TO_TXN, END_TXN, FIND_COORDINATOR,
    GET_TELEMETRY_SUBSCRIPTIONS, INIT_PRODUCER_ID, METADATA, PRODUCE, TXN_OFFSET_COMMIT,
};
use crate::protocol::group::{
    decode_find_coordinator_response, encode_find_coordinator_request_typed, Topic,
    COORDINATOR_GROUP, COORDINATOR_TRANSACTION,
};
use crate::protocol::header::encode_request_header_fields;
use crate::protocol::idem::{decode_init_producer_id_response, encode_init_producer_id_request};
use crate::protocol::records::{
    record_size_upper_bound, write_java_optional, write_java_optional_bytes,
    write_java_record_headers, BatchHeader, CompressScratch, Compression, EncodeRecord,
    Header as RecordHeader, RecordBatch, Records,
};
use crate::protocol::txn::{
    can_handle_abortable_error, classify_add_offsets_error, classify_add_partitions_error,
    classify_end_txn_error, classify_produce_error, classify_txn_offset_commit_error,
    client_epoch_bump_capable, decode_add_offsets_to_txn_response,
    decode_add_partitions_to_txn_response_cooperative, decode_end_txn_response,
    decode_txn_offset_commit_response_cooperative, encode_add_offsets_to_txn_request,
    encode_add_partitions_to_txn_borrowed_cooperative, encode_end_txn_request,
    encode_txn_offset_commit_borrowed_cooperative, BorrowedTxnOffsetPartition,
    BorrowedTxnOffsetTopic, BorrowedTxnTopic, EndTxnRequest, TransactionResult,
    TxnErrorDisposition, TxnOffsetCommitMember, TxnOffsetCommitRequest,
};

/// Pre-send failure injection point for testing buffer ownership and resource contracts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreSendFault {
    /// No pre-send fault injection.
    None,
    /// Inject a transaction-partition error during `add_txn_partitions`.
    TxnPartition,
    /// Inject a serialization/encoding error during produce body encoding.
    Encode,
    /// Inject a non-retriable socket write failure.
    Write,
    /// Inject a retriable socket write failure.
    WriteRetriable,
}

/// Produce settings. Prefer the chainable builders; raw fields remain writable.
#[derive(Clone)]
pub struct ProducerConfig {
    /// Bootstrap brokers, `host:port`.
    pub bootstrap: Vec<String>,
    /// Kafka `client.id`.
    pub client_id: String,
    /// Kafka `acks` (`0`, `1`, or `-1`). Prefer [`Self::acks`] with [`crate::Acks`].
    pub acks: i16,
    /// How long to wait for a batch to fill.
    pub linger: Duration,
    /// Max records in one Produce batch.
    pub batch_records: usize,
    /// Max bytes in one Produce batch.
    pub batch_bytes: usize,
    /// Kafka `buffer.memory`. Visible key, value and header bytes of accepted
    /// records not yet acknowledged. Admission compacts shared or oversized
    /// backing buffers; exact unique allocations may be reused. Allocator and
    /// record-object overhead, encoding scratch and socket buffers are separate.
    /// Default 32 MiB (Java). Zero means no client-side cap (the
    /// per-connection channel still bounds how many records sit in memory).
    /// [`crate::Producer::send`] waits up to [`Self::max_block`];
    /// [`crate::Producer::try_send`] returns [`crate::Error::QueueFull`].
    /// A single record whose
    /// [`crate::protocol::records::Records::estimate_size_in_bytes_upper_bound`]
    /// is larger than this returns [`crate::Error::RecordTooLarge`] (Java
    /// `ensureValidRecordSize` `buffer.memory` check) without waiting.
    pub buffer_memory: usize,
    /// Kafka `max.request.size`. Java `KafkaProducer.ensureValidRecordSize`
    /// compares [`crate::protocol::records::Records::estimate_size_in_bytes_upper_bound`]
    /// to this, then to [`Self::buffer_memory`].
    /// Produce batches are also capped at
    /// `min(batch_bytes, max_request_size)` when both are non-zero. Default
    /// 1 MiB (Java). Zero means no extra cap ([`Self::batch_bytes`] still
    /// applies). Oversized records return [`crate::Error::RecordTooLarge`].
    pub max_request_size: usize,
    /// Per-request timeout (produce, metadata, init pid).
    pub request_timeout: Duration,
    /// Kafka `delivery.timeout.ms`. Time from queue until ack or timeout,
    /// including retries. Default 30s (this crate; Java defaults to 120s).
    pub delivery_timeout: Duration,
    /// Kafka `max.block.ms`. How long [`crate::Producer::send`] waits for
    /// metadata, a leader connection, and [`Self::buffer_memory`]. Default
    /// 30s (this crate; Java defaults to 60s). [`crate::Producer::try_send`]
    /// does not wait.
    pub max_block: Duration,
    /// Kafka `retry.backoff.ms`. Wait after a retriable Produce failure
    /// before the next attempt. Default 100ms (Java / librdkafka). Zero
    /// retries immediately. Grows as `base * 2^n` up to
    /// [`Self::retry_backoff_max`].
    pub retry_backoff: Duration,
    /// Kafka `retry.backoff.max.ms`. Cap on [`Self::retry_backoff`]
    /// exponential growth. Default 1s.
    pub retry_backoff_max: Duration,
    /// Kafka `metadata.max.age.ms`. Refresh cached Metadata after this age.
    /// Default 5 minutes (Java). Zero refreshes on every lookup.
    /// [`crate::Producer::try_send`] still uses a stale cache and nudges a
    /// background refresh; [`crate::Producer::send`] waits for a fresh copy.
    pub metadata_max_age: Duration,
    /// TCP connect timeout.
    pub connect_timeout: Duration,
    /// Kafka `reconnect.backoff.ms`. Wait after a failed TCP/TLS/SASL
    /// connect to a broker before the next attempt. Default 50ms (Java).
    /// Zero retries immediately. Grows as `base * 2^n` up to
    /// [`Self::reconnect_backoff_max`]. Distinct from [`Self::retry_backoff`]
    /// (Produce RPC retries).
    pub reconnect_backoff: Duration,
    /// Kafka `reconnect.backoff.max.ms`. Cap on [`Self::reconnect_backoff`]
    /// exponential growth. Default 1s (Java).
    pub reconnect_backoff_max: Duration,
    /// Kafka `connections.max.idle.ms`. Close a broker TCP connection that
    /// has been unused for this long and reconnect on the next RPC. Default
    /// 9 minutes (Java). Zero never closes for idle.
    pub connections_max_idle: Duration,
    /// Kafka `allow.auto.create.topics` on Metadata.
    pub allow_auto_topic_creation: bool,
    /// Record batch compression.
    pub compression: Compression,
    /// Validated zstd compression level (default 3); requires the `zstd` feature.
    #[cfg(feature = "zstd")]
    pub zstd_level: crate::protocol::records::ZstdLevel,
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
    /// TCP connections per leader. Idempotent produce uses one per partition.
    pub connections: usize,
    /// Pipelined Produce requests per connection. Capped at 5 when idempotent.
    pub max_in_flight: usize,
    /// Kafka `enable.idempotence`.
    pub enable_idempotence: bool,
    /// Kafka `transactional.id`. Implies idempotence.
    pub transactional_id: Option<String>,
    /// Kafka `transaction.timeout.ms` on InitProducerId. Default 60s (Java).
    ///
    /// The transaction coordinator aborts the txn if the producer does not
    /// finish within this timeout. Must not exceed the broker's
    /// `transaction.max.timeout.ms`.
    pub transaction_timeout: Duration,
    /// rustls. `None` is plain TCP.
    pub tls: Option<TlsConfig>,
    /// How records without an explicit partition are mapped.
    pub partitioner: PartitionerBox,
    /// Produce interceptors. Empty is a no-op.
    pub interceptors: crate::interceptor::ProducerInterceptors,
    /// Test-only pre-send fault injection hook at the actual ownership transition.
    #[doc(hidden)]
    pub pre_send_fault: Option<(PreSendFault, Option<u32>)>,
}

impl fmt::Debug for ProducerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut config = f.debug_struct("ProducerConfig");
        #[cfg(feature = "zstd")]
        let _ = config.field("zstd_level", &self.zstd_level);
        config
            .field("bootstrap", &self.bootstrap)
            .field("client_id", &self.client_id)
            .field("acks", &self.acks)
            .field("linger", &self.linger)
            .field("batch_records", &self.batch_records)
            .field("batch_bytes", &self.batch_bytes)
            .field("buffer_memory", &self.buffer_memory)
            .field("max_request_size", &self.max_request_size)
            .field("request_timeout", &self.request_timeout)
            .field("delivery_timeout", &self.delivery_timeout)
            .field("max_block", &self.max_block)
            .field("retry_backoff", &self.retry_backoff)
            .field("retry_backoff_max", &self.retry_backoff_max)
            .field("metadata_max_age", &self.metadata_max_age)
            .field("connect_timeout", &self.connect_timeout)
            .field("reconnect_backoff", &self.reconnect_backoff)
            .field("reconnect_backoff_max", &self.reconnect_backoff_max)
            .field("connections_max_idle", &self.connections_max_idle)
            .field("allow_auto_topic_creation", &self.allow_auto_topic_creation)
            .field("compression", &self.compression)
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
            .field("connections", &self.connections)
            .field("max_in_flight", &self.max_in_flight)
            .field("enable_idempotence", &self.enable_idempotence)
            .field("transactional_id", &self.transactional_id)
            .field("transaction_timeout", &self.transaction_timeout)
            .field("tls", &self.tls)
            .field("partitioner", &self.partitioner)
            .field("interceptors", &self.interceptors)
            .field("pre_send_fault", &self.pre_send_fault)
            .finish()
    }
}

impl Default for ProducerConfig {
    fn default() -> Self {
        Self {
            bootstrap: vec!["127.0.0.1:9092".into()],
            client_id: "partitionline".into(),
            acks: 1,
            linger: Duration::from_millis(5),
            batch_records: 32_768,
            batch_bytes: 1_000_000,
            buffer_memory: 32 * 1024 * 1024,
            max_request_size: 1024 * 1024,
            request_timeout: Duration::from_secs(30),
            delivery_timeout: Duration::from_secs(30),
            max_block: Duration::from_secs(30),
            retry_backoff: crate::config::DEFAULT_RETRY_BACKOFF,
            retry_backoff_max: crate::config::DEFAULT_RETRY_BACKOFF_MAX,
            metadata_max_age: Duration::from_secs(300),
            connect_timeout: Duration::from_secs(10),
            reconnect_backoff: crate::config::DEFAULT_RECONNECT_BACKOFF,
            reconnect_backoff_max: crate::config::DEFAULT_RECONNECT_BACKOFF_MAX,
            connections_max_idle: crate::config::DEFAULT_CONNECTIONS_MAX_IDLE,
            allow_auto_topic_creation: false,
            compression: Compression::None,
            #[cfg(feature = "zstd")]
            zstd_level: crate::protocol::records::ZstdLevel::default(),
            sasl_plain: None,
            sasl_scram: None,
            sasl_scram_sha512: None,
            sasl_oauthbearer: None,
            sasl_oauthbearer_oidc: None,
            connections: 8,
            max_in_flight: 16,
            enable_idempotence: false,
            transactional_id: None,
            transaction_timeout: Duration::from_secs(60),
            tls: None,
            partitioner: PartitionerBox::default(),
            interceptors: crate::interceptor::ProducerInterceptors::default(),
            pre_send_fault: None,
        }
    }
}

impl ProducerConfig {
    /// Test hook: inject pre-send failures at the actual ownership transition.
    #[doc(hidden)]
    #[must_use]
    pub fn pre_send_fault(mut self, fault: PreSendFault) -> Self {
        self.pre_send_fault = Some((fault, Some(1)));
        self
    }

    /// Test hook: inject pre-send failures for the next `n` batches.
    #[doc(hidden)]
    #[must_use]
    pub fn pre_send_fault_times(mut self, fault: PreSendFault, n: u32) -> Self {
        self.pre_send_fault = Some((fault, Some(n)));
        self
    }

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

    /// Acknowledgements. Prefer this over writing [`Self::acks`] as a raw `i16`.
    #[must_use]
    pub fn acks(mut self, acks: crate::Acks) -> Self {
        self.acks = acks.as_i16();
        self
    }

    /// How long to wait for a batch to fill before sending.
    #[must_use]
    pub fn linger(mut self, linger: Duration) -> Self {
        self.linger = linger;
        self
    }

    /// Max records in one Produce batch.
    #[must_use]
    pub fn batch_records(mut self, n: usize) -> Self {
        self.batch_records = n;
        self
    }

    /// Max bytes in one Produce batch.
    #[must_use]
    pub fn batch_bytes(mut self, n: usize) -> Self {
        self.batch_bytes = n;
        self
    }

    /// Kafka `buffer.memory`. Key plus value bytes queued and not yet acked.
    ///
    /// Default 32 MiB (Java). Zero means no client-side cap. A record whose
    /// Java `estimateSizeInBytesUpperBound` is larger than this returns
    /// [`crate::Error::RecordTooLarge`] without waiting.
    #[must_use]
    pub fn buffer_memory(mut self, bytes: usize) -> Self {
        self.buffer_memory = bytes;
        self
    }

    /// Kafka `max.request.size`. Java `ensureValidRecordSize` compares
    /// [`crate::protocol::records::Records::estimate_size_in_bytes_upper_bound`]
    /// to this, then to [`Self::buffer_memory`].
    ///
    /// Default 1 MiB (Java). Zero means no extra cap. A record larger than
    /// this returns [`crate::Error::RecordTooLarge`] from `send` / `try_send`
    /// without waiting for [`Self::max_block`].
    #[must_use]
    pub fn max_request_size(mut self, bytes: usize) -> Self {
        self.max_request_size = bytes;
        self
    }

    /// Record batch compression.
    #[must_use]
    pub fn compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    /// Select a validated zstd encoder level (1 through 19, default 3).
    /// This does not change the selected compression codec.
    #[cfg(feature = "zstd")]
    #[must_use]
    pub fn zstd_level(mut self, level: crate::protocol::records::ZstdLevel) -> Self {
        self.zstd_level = level;
        self
    }

    /// TCP connections per leader. Idempotent produce uses one per partition.
    #[must_use]
    pub fn connections(mut self, n: usize) -> Self {
        self.connections = n.max(1);
        self
    }

    /// Pipelined Produce requests per connection. Capped at 5 when idempotent.
    #[must_use]
    pub fn max_in_flight(mut self, n: usize) -> Self {
        self.max_in_flight = n.max(1);
        self
    }

    /// `enable.idempotence`. Also forces `acks=all` and `max_in_flight ≤ 5`.
    #[must_use]
    pub fn idempotent(mut self, on: bool) -> Self {
        self.enable_idempotence = on;
        self
    }

    /// `transactional.id`. Implies idempotence.
    #[must_use]
    pub fn transactional_id(mut self, id: impl Into<String>) -> Self {
        self.transactional_id = Some(id.into());
        self
    }

    /// Kafka `transaction.timeout.ms` on InitProducerId. Default 60s (Java).
    #[must_use]
    pub fn transaction_timeout(mut self, timeout: Duration) -> Self {
        self.transaction_timeout = timeout;
        self
    }

    /// Replace the default murmur2 / round-robin partitioner.
    #[must_use]
    pub fn partitioner(mut self, p: impl Partitioner) -> Self {
        self.partitioner = PartitionerBox::new(p);
        self
    }

    /// Append a produce interceptor. They run in insertion order.
    #[must_use]
    pub fn interceptor(mut self, i: impl crate::interceptor::ProducerInterceptor) -> Self {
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
    pub fn tls(mut self, tls: TlsConfig) -> Self {
        crate::config::apply_tls(&mut self.tls, tls);
        self
    }

    /// Per-request timeout (produce, metadata, init pid).
    #[must_use]
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Kafka `delivery.timeout.ms`. Time from queue until ack or [`crate::Error::Timeout`].
    ///
    /// Default 30s. Java `delivery.timeout.ms` defaults to 120s. Per-RPC waits
    /// still use [`Self::request_timeout`].
    #[must_use]
    pub fn delivery_timeout(mut self, timeout: Duration) -> Self {
        self.delivery_timeout = timeout;
        self
    }

    /// Kafka `max.block.ms`. How long [`crate::Producer::send`] waits for metadata
    /// and [`Self::buffer_memory`].
    ///
    /// Default 30s. Java `max.block.ms` defaults to 60s. [`crate::Producer::try_send`]
    /// returns [`crate::Error::QueueFull`] instead of waiting.
    #[must_use]
    pub fn max_block(mut self, timeout: Duration) -> Self {
        self.max_block = timeout;
        self
    }

    /// Kafka `retry.backoff.ms`. Wait after a retriable Produce before retrying.
    ///
    /// Default 100ms. Zero retries immediately. Combined with
    /// [`Self::retry_backoff_max`] this is exponential (`base * 2^n`), no jitter.
    #[must_use]
    pub fn retry_backoff(mut self, backoff: Duration) -> Self {
        self.retry_backoff = backoff;
        self
    }

    /// Kafka `retry.backoff.max.ms`. Cap on exponential produce retry waits.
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

    /// TCP connect timeout.
    #[must_use]
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Kafka `reconnect.backoff.ms`. Wait after a failed broker connect.
    ///
    /// Default 50ms (Java). Zero retries immediately. Combined with
    /// [`Self::reconnect_backoff_max`] this is exponential (`base * 2^n`),
    /// no jitter. Startup handshakes do not wait between hosts.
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
    /// Default 9 minutes (Java). Zero never closes for idle. The next Produce
    /// reconnects.
    #[must_use]
    pub fn connections_max_idle(mut self, idle: Duration) -> Self {
        self.connections_max_idle = idle;
        self
    }

    /// Kafka `allow.auto.create.topics` on Metadata.
    #[must_use]
    pub fn allow_auto_create_topics(mut self, allow: bool) -> Self {
        self.allow_auto_topic_creation = allow;
        self
    }

    fn produce_batch_bytes(&self) -> usize {
        match (self.batch_bytes, self.max_request_size) {
            (b, 0) => b,
            (0, m) => m,
            (b, m) => b.min(m),
        }
    }
}

/// One record to produce.
#[derive(Debug, Clone)]
pub struct ProduceRecord {
    /// Topic name.
    pub topic: Arc<str>,
    /// Explicit partition. `None` uses the [`Partitioner`].
    pub partition: Option<i32>,
    /// Optional key (murmur2 when the default partitioner is used).
    pub key: Option<Bytes>,
    /// Optional value.
    pub value: Option<Bytes>,
    /// Timestamp in milliseconds since the Unix epoch. `None` uses the producer clock.
    pub timestamp: Option<i64>,
    /// Record headers.
    pub headers: Vec<RecordHeader>,
}

impl ProduceRecord {
    /// Start a record for `topic`.
    pub fn to(topic: impl Into<Arc<str>>) -> Self {
        Self {
            topic: topic.into(),
            partition: None,
            key: None,
            value: None,
            timestamp: None,
            headers: Vec::new(),
        }
    }

    /// Java `ProducerRecord.topic`.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic.as_ref()
    }

    /// Java `Headers.lastHeader`.
    #[must_use]
    pub fn last_header(&self, key: &str) -> Option<&RecordHeader> {
        RecordHeader::last_in(&self.headers, key)
    }

    /// Java `Headers.headers(String)`.
    pub fn headers_for_key<'a>(
        &'a self,
        key: &'a str,
    ) -> impl Iterator<Item = &'a RecordHeader> + 'a {
        RecordHeader::for_key(&self.headers, key)
    }

    /// Set the key. The default partitioner hashes it with murmur2.
    #[must_use]
    pub fn key(mut self, key: impl Into<Bytes>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// Set the value.
    #[must_use]
    pub fn value(mut self, value: impl Into<Bytes>) -> Self {
        self.value = Some(value.into());
        self
    }

    /// Pin the partition. Skips the [`Partitioner`].
    ///
    /// Java `ProducerRecord` constructor rejects a negative partition
    /// (`Invalid partition`). [`Producer::send`] / [`Producer::try_send`]
    /// enforce that.
    #[must_use]
    pub fn partition(mut self, partition: i32) -> Self {
        self.partition = Some(partition);
        self
    }

    /// Record timestamp in milliseconds since the Unix epoch.
    ///
    /// `None` (the default) uses the producer clock when the batch is written.
    /// Java `ProducerRecord` constructor rejects a negative timestamp
    /// (`Invalid timestamp`). [`Producer::send`] / [`Producer::try_send`]
    /// enforce that.
    #[must_use]
    pub fn timestamp(mut self, timestamp: i64) -> Self {
        self.timestamp = Some(timestamp);
        self
    }

    /// Append one header. Call more than once for several headers.
    #[must_use]
    pub fn header(mut self, key: impl Into<String>, value: impl Into<Bytes>) -> Self {
        self.headers.push(RecordHeader::new(key, value));
        self
    }

    /// Append a header with a null value (Java `RecordHeader(key, null)`).
    #[must_use]
    pub fn null_header(mut self, key: impl Into<String>) -> Self {
        self.headers.push(RecordHeader::null(key));
        self
    }

    /// Replace all headers.
    #[must_use]
    pub fn headers(mut self, headers: Vec<RecordHeader>) -> Self {
        self.headers = headers;
        self
    }
}

impl fmt::Display for ProduceRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ProducerRecord(topic={}, partition=", self.topic)?;
        write_java_optional(f, self.partition)?;
        f.write_str(", headers=")?;
        write_java_record_headers(f, &self.headers, false)?;
        f.write_str(", key=")?;
        write_java_optional_bytes(f, self.key.as_deref())?;
        f.write_str(", value=")?;
        write_java_optional_bytes(f, self.value.as_deref())?;
        f.write_str(", timestamp=")?;
        write_java_optional(f, self.timestamp)?;
        f.write_str(")")
    }
}

/// Broker acknowledgement for a produced record.
///
/// Java `RecordMetadata`. [`Self::new`] is Java
/// `RecordMetadata(TopicPartition, long, int, long, int, int)` (`baseOffset`
/// [`Self::INVALID_OFFSET`] keeps offset `-1` and ignores `batchIndex`).
/// [`Self::has_offset`] is Java `hasOffset` (`offset` is not
/// [`Self::INVALID_OFFSET`]).
/// [`Self::has_timestamp`] is Java `hasTimestamp` (`timestamp` is not
/// [`RecordBatch::NO_TIMESTAMP`]). [`Self::serialized_key_size`] /
/// [`Self::serialized_value_size`] are `-1` when the key or value is null.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordMetadata {
    /// Topic name, shared with the produced record.
    pub topic: Arc<str>,
    /// Partition the record was written to.
    pub partition: i32,
    /// Assigned offset, or `-1` when `acks=0`.
    pub offset: i64,
    /// Java `RecordMetadata.timestamp` ([`RecordBatch::NO_TIMESTAMP`] when
    /// unknown). Log-append time from the Produce response when the broker
    /// sends it; otherwise the produce timestamp (or the producer clock).
    pub timestamp: i64,
    /// Java `serializedKeySize` (`-1` if there is no key).
    pub serialized_key_size: i32,
    /// Java `serializedValueSize` (`-1` if there is no value).
    pub serialized_value_size: i32,
}

impl RecordMetadata {
    /// Java `RecordMetadata.UNKNOWN_PARTITION`.
    pub const UNKNOWN_PARTITION: i32 = -1;
    /// Java `ProduceResponse.INVALID_OFFSET`. Same sentinel as
    /// [`crate::protocol::api::ProducePartitionResponse::INVALID_OFFSET`].
    pub const INVALID_OFFSET: i64 = crate::protocol::api::ProducePartitionResponse::INVALID_OFFSET;

    /// Java `RecordMetadata(TopicPartition, long, int, long, int, int)`.
    ///
    /// Offset is `base_offset + batch_index` unless `base_offset` is
    /// [`Self::INVALID_OFFSET`] (`-1`), in which case the index is ignored
    /// (Java `baseOffset == -1 ? baseOffset : baseOffset + batchIndex`).
    #[must_use]
    pub fn new(
        topic_partition: impl Into<crate::TopicPartition>,
        base_offset: i64,
        batch_index: i32,
        timestamp: i64,
        serialized_key_size: i32,
        serialized_value_size: i32,
    ) -> Self {
        let tp = topic_partition.into();
        let offset = if base_offset == Self::INVALID_OFFSET {
            base_offset
        } else {
            base_offset + i64::from(batch_index)
        };
        Self {
            topic: Arc::from(tp.topic),
            partition: tp.partition,
            offset,
            timestamp,
            serialized_key_size,
            serialized_value_size,
        }
    }

    /// Java `RecordMetadata.topic`.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic.as_ref()
    }

    /// Java `RecordMetadata.partition`.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Java `RecordMetadata.offset` (`-1` when `acks=0`).
    #[must_use]
    pub fn offset(&self) -> i64 {
        self.offset
    }

    /// Java `RecordMetadata.hasOffset`.
    #[must_use]
    pub fn has_offset(&self) -> bool {
        self.offset != Self::INVALID_OFFSET
    }

    /// Java `RecordMetadata.timestamp` ([`RecordBatch::NO_TIMESTAMP`] when
    /// [`Self::has_timestamp`] is false).
    #[must_use]
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }

    /// Java `RecordMetadata.hasTimestamp`.
    #[must_use]
    pub fn has_timestamp(&self) -> bool {
        self.timestamp != RecordBatch::NO_TIMESTAMP
    }

    /// Java `RecordMetadata.serializedKeySize` (`-1` if there is no key).
    #[must_use]
    pub fn serialized_key_size(&self) -> i32 {
        self.serialized_key_size
    }

    /// Java `RecordMetadata.serializedValueSize` (`-1` if there is no value).
    #[must_use]
    pub fn serialized_value_size(&self) -> i32 {
        self.serialized_value_size
    }

    /// Topic and partition of this ack (Java `TopicPartition` inside
    /// `RecordMetadata`).
    #[must_use]
    pub fn topic_partition(&self) -> crate::TopicPartition {
        crate::TopicPartition::new(self.topic.as_ref(), self.partition)
    }
}

impl fmt::Display for RecordMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}@{}", self.topic, self.partition, self.offset)
    }
}

/// A producer-wide record-slot bound, independent of payload byte accounting.
/// Fresh per Producer, including when cloned configs share a partitioner Arc.
struct StickyRecordBudget {
    limit: usize,
    used: AtomicUsize,
    nudge: Notify,
}

impl StickyRecordBudget {
    fn new(limit: usize) -> Self {
        Self {
            limit: limit.clamp(1, 100_000),
            used: AtomicUsize::new(0),
            nudge: Notify::new(),
        }
    }
    fn acquire(self: &Arc<Self>) -> Option<StickyRecordPermit> {
        let mut used = self.used.load(Ordering::Acquire);
        loop {
            if used >= self.limit {
                return None;
            }
            match self.used.compare_exchange_weak(
                used,
                used + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(StickyRecordPermit {
                        budget: Arc::clone(self),
                    })
                }
                Err(current) => used = current,
            }
        }
    }
}

/// Non-Clone: one reservation moves with Pending through every owner and retry.
struct StickyRecordPermit {
    budget: Arc<StickyRecordBudget>,
}
impl Drop for StickyRecordPermit {
    fn drop(&mut self) {
        let _ = self.budget.used.fetch_sub(1, Ordering::AcqRel);
        self.budget.nudge.notify_waiters();
    }
}

struct Pending {
    sticky_record: Option<StickyRecordPermit>,
    sticky: Option<StickyTag>,
    rec: ProduceRecord,
    tx: Option<oneshot::Sender<Result<RecordMetadata>>>,
    seq: Option<i32>,
    batch_base_seq: Option<i32>,
    batch_len: usize,
    /// [`Shared::epoch_gen`] observed when the sequence was assigned. A
    /// mismatch means a producer-epoch bump (or identity renewal) happened
    /// while this batch was retained, so the stale sequence must be
    /// re-assigned before the next Produce (KL03-09).
    epoch_gen: u64,
    deadline: Instant,
    queued_at: Instant,
    /// Failed Produce attempts so far. The first retry sleeps
    /// [`ProducerConfig::retry_backoff`].
    retry: u32,
    /// Produce v10+ CurrentLeader already patched cluster metadata.
    skip_meta_refresh: bool,
    retry_after: Instant,
}

enum Ctrl {
    Flush(oneshot::Sender<Result<()>>),
    Close(oneshot::Sender<Result<()>>),
    /// Redial an idle leader socket. Ignored when a produce is already in flight.
    Reconnect,
}

#[derive(Clone)]
struct WorkerHandle {
    id: Arc<()>,
    admission: Arc<WorkerAdmission>,
    data: mpsc::Sender<Pending>,
    ctrl: mpsc::Sender<Ctrl>,
    task: Arc<WorkerTask>,
}

/// Final worker ownership is separate from task handles used for observation.
struct WorkerTask {
    handle: Arc<tokio::task::JoinHandle<()>>,
    admission: Arc<WorkerAdmission>,
}

impl WorkerTask {
    fn abort(&self) {
        self.handle.abort();
    }

    #[cfg(test)]
    fn is_finished(&self) -> bool {
        self.handle.is_finished()
    }
}

impl Drop for WorkerTask {
    fn drop(&mut self) {
        self.admission.close();
        self.handle.abort();
    }
}

/// Linearizes a channel send with worker retirement. Receiver::close alone
/// cannot reject a permit that a sender acquired before the close.
struct WorkerAdmission {
    accepting: AtomicBool,
    commit: parking_lot::Mutex<()>,
    producer_closed: Option<Arc<AtomicBool>>,
    closed: Notify,
}

impl WorkerAdmission {
    fn new() -> Self {
        Self {
            accepting: AtomicBool::new(true),
            commit: parking_lot::Mutex::new(()),
            producer_closed: None,
            closed: Notify::new(),
        }
    }

    fn for_producer(closed: Arc<AtomicBool>) -> Self {
        Self {
            producer_closed: Some(closed),
            ..Self::new()
        }
    }

    fn is_accepting(&self) -> bool {
        self.accepting.load(Ordering::Acquire)
            && self
                .producer_closed
                .as_ref()
                .is_none_or(|closed| !closed.load(Ordering::SeqCst))
    }

    fn close(&self) {
        let commit = self.commit.lock();
        let was_accepting = self.accepting.swap(false, Ordering::AcqRel);
        drop(commit);
        if was_accepting {
            self.closed.notify_waiters();
        }
    }
}

struct WorkerPermit<'a> {
    admission: &'a WorkerAdmission,
    permit: mpsc::Permit<'a, Pending>,
}

impl WorkerPermit<'_> {
    #[expect(
        clippy::result_large_err,
        reason = "Rejected sends return the owned record without allocating."
    )]
    fn send(self, pending: Pending) -> std::result::Result<(), Pending> {
        let _commit = self.admission.commit.lock();
        if !self.admission.is_accepting() {
            return Err(pending);
        }
        self.permit.send(pending);
        Ok(())
    }
}

impl WorkerHandle {
    fn new(
        id: Arc<()>,
        admission: Arc<WorkerAdmission>,
        data: mpsc::Sender<Pending>,
        ctrl: mpsc::Sender<Ctrl>,
        task: Arc<tokio::task::JoinHandle<()>>,
    ) -> Self {
        let task = Arc::new(WorkerTask {
            handle: task,
            admission: Arc::clone(&admission),
        });
        Self {
            id,
            admission,
            data,
            ctrl,
            task,
        }
    }

    async fn reserve(&self) -> std::result::Result<WorkerPermit<'_>, mpsc::error::SendError<()>> {
        if !self.admission.is_accepting() {
            return Err(mpsc::error::SendError(()));
        }
        match self.data.try_reserve() {
            Ok(permit) => {
                return Ok(WorkerPermit {
                    admission: &self.admission,
                    permit,
                });
            }
            Err(mpsc::error::TrySendError::Closed(())) => {
                return Err(mpsc::error::SendError(()));
            }
            Err(mpsc::error::TrySendError::Full(())) => {}
        }
        // Register before checking closure. Retirement need not wait for the
        // old receiver to be dropped before a blocked admission can reroute.
        let closed = self.admission.closed.notified();
        tokio::pin!(closed);
        let _registered = closed.as_mut().enable();
        if !self.admission.is_accepting() {
            return Err(mpsc::error::SendError(()));
        }
        let permit = tokio::select! {
            biased;
            () = closed.as_mut() => return Err(mpsc::error::SendError(())),
            result = self.data.reserve() => result?,
        };
        Ok(WorkerPermit {
            admission: &self.admission,
            permit,
        })
    }

    #[expect(
        clippy::result_large_err,
        reason = "Rejected sends return the owned record without allocating."
    )]
    async fn send(
        &self,
        pending: Pending,
    ) -> std::result::Result<(), mpsc::error::SendError<Pending>> {
        match self.reserve().await {
            Ok(permit) => permit.send(pending).map_err(mpsc::error::SendError),
            Err(_) => Err(mpsc::error::SendError(pending)),
        }
    }

    #[expect(
        clippy::result_large_err,
        reason = "Rejected sends return the owned record without allocating."
    )]
    fn try_send(
        &self,
        pending: Pending,
    ) -> std::result::Result<(), mpsc::error::TrySendError<Pending>> {
        let _commit = self.admission.commit.lock();
        if !self.admission.is_accepting() {
            return Err(mpsc::error::TrySendError::Closed(pending));
        }
        self.data.try_send(pending)
    }
}

/// Topics kept with a ready partition-to-connection map.
const FAST_ROUTE_TOPICS: usize = 8;

struct FastRoute {
    np: i32,
    handles: Vec<Arc<WorkerHandle>>,
    tracker: Arc<crate::metrics::ProduceTopicTracker>,
    /// Metadata time captured when this route was built.
    fetched_at: Option<Instant>,
}

#[derive(Default)]
struct FastRoutes {
    order: VecDeque<Arc<str>>,
    routes: HashMap<Arc<str>, FastRoute>,
}

impl FastRoutes {
    fn clear(&mut self) {
        self.order.clear();
        self.routes.clear();
    }
}

/// One broker's client quota, shared by all its connection slots. The atomic
/// fast path avoids a clock read and mutex when the broker has never throttled
/// or its interval has expired. Keep an outstanding interval across reconnects.
#[derive(Default)]
struct BrokerThrottle {
    active: AtomicBool,
    until: parking_lot::Mutex<Option<Instant>>,
}

impl BrokerThrottle {
    fn remaining(&self) -> Option<Duration> {
        if !self.active.load(Ordering::Acquire) {
            return None;
        }
        let mut until = self.until.lock();
        let rest = until.map(|end| end.saturating_duration_since(Instant::now()));
        if rest.is_some_and(|rest| !rest.is_zero()) {
            rest
        } else {
            *until = None;
            self.active.store(false, Ordering::Release);
            None
        }
    }

    fn observe(&self, millis: i32) {
        // Zero and negative values never cancel another connection's quota.
        let Ok(millis) = u64::try_from(millis) else {
            return;
        };
        if millis == 0 {
            return;
        }
        let Some(end) = Instant::now().checked_add(Duration::from_millis(millis)) else {
            return;
        };
        let mut until = self.until.lock();
        *until = Some(until.map_or(end, |old| old.max(end)));
        self.active.store(true, Ordering::Release);
    }
}

// Keep the exact coordinator negotiation beside its connection, so a moved
// coordinator cannot inherit an InitProducerId version from the old socket.
struct CoordinatorConnection {
    conn: BrokerConn,
    init_producer_id_version: Option<i16>,
    /// ApiVersions learned on this coordinator. A later socket to the same
    /// address reuses them.
    keys: Vec<ApiVersion>,
}

/// Idempotent sequence numbers, keyed by topic so a steady partition does not
/// copy the topic name on every batch.
type SequenceMap = HashMap<Arc<str>, HashMap<i32, i32>>;

const TXN_ERROR_KIND_MASK: u64 = 7;
const TXN_ERROR_NONE: u64 = 0;
const TXN_ERROR_ABORT_PENDING: u64 = 1;
const TXN_ERROR_ABORTABLE: u64 = 2;
const TXN_ERROR_FATAL_PENDING: u64 = 3;
const TXN_ERROR_FATAL_COMMITTED: u64 = 4;
const TXN_ERROR_TICKET_STEP: u64 = 8;

struct Shared {
    cfg: ProducerConfig,
    cluster: parking_lot::Mutex<Cluster>,
    meta: Mutex<BrokerConn>,
    /// Transaction coordinator. `None` when `transactional.id` is unset.
    txn: Mutex<Option<CoordinatorConnection>>,
    metadata_version: AtomicI16,
    /// ApiVersions learned on the initial metadata socket.
    api_keys: Vec<ApiVersion>,
    /// API ranges observed on prior sessions, keyed by address. A replacement
    /// physical socket negotiates its own ranges.
    produce_keys: parking_lot::Mutex<HashMap<String, Vec<ApiVersion>>>,
    /// Last metadata image. The next refresh refills it.
    metadata_image: parking_lot::Mutex<MetadataResponse>,
    /// Fixed at initialization: finalized transaction.version >= 2 and EndTxn v5.
    transaction_v2: bool,
    add_partitions_version: i16,
    add_offsets_version: i16,
    end_txn_version: i16,
    txn_offset_version: i16,
    find_coord_version: Option<i16>,
    init_producer_id_version: i16,
    // Stored with the metadata socket; -1 means the API is unavailable.
    telemetry_version: AtomicI16,
    client_instance_id: parking_lot::Mutex<Option<[u8; 16]>>,
    partitioner: Arc<dyn Partitioner>,
    /// Present only for the explicit opt-in; mutable history is per producer.
    sticky: Option<parking_lot::Mutex<StickyState>>,
    sticky_records: Option<Arc<StickyRecordBudget>>,
    producer_id: AtomicI64,
    producer_epoch: AtomicI16,
    /// Generation of the shared idempotent identity. Incremented on every
    /// local epoch bump and on every producer-identity renewal, so retained
    /// batches (pending, in-flight, retry queue, any worker or partition)
    /// can detect that their assigned sequence belongs to a superseded
    /// epoch and must be re-assigned (KL03-09).
    epoch_gen: AtomicU64,
    /// After an abortable transactional produce failure, abort re-inits with
    /// the last producer id and epoch (KIP-360). Set only when
    /// [`client_epoch_bump_capable`] holds; transaction V2 (`EndTxn` v5+)
    /// carries the bumped identity in the `EndTxn` response instead. Never a
    /// local invention: the replacement identity always comes from the
    /// broker (`InitProducerId` response). `INVALID_PRODUCER_ID_MAPPING` on
    /// Produce is fatal (pinned Java `maybeTransitionToErrorState`) and never
    /// sets this flag.
    epoch_bump_required: AtomicBool,
    /// Atomic severity and ticket summarize the mutex-owned error cause.
    /// Pending severities fence before a setter acquires the cause lock.
    txn_error_state: AtomicU64,
    txn_error: parking_lot::Mutex<Option<Error>>,
    seqs: parking_lot::Mutex<SequenceMap>,
    cache_nudge: Notify,
    buffer_nudge: Notify,
    meta_tx: mpsc::Sender<Arc<str>>,
    connect_tx: mpsc::Sender<(i32, usize)>,
    retry_tx: mpsc::Sender<Pending>,
    retry_admission: WorkerAdmission,
    meta_task: parking_lot::Mutex<Option<Arc<tokio::task::JoinHandle<()>>>>,
    connect_task: parking_lot::Mutex<Option<Arc<tokio::task::JoinHandle<()>>>>,
    retry_task: parking_lot::Mutex<Option<Arc<tokio::task::JoinHandle<()>>>>,
    last_meta_err: parking_lot::Mutex<Option<Error>>,
    /// Set when [`Self::last_meta_err`] holds an error. The produce fast path
    /// loads this before taking the mutex.
    meta_err_set: AtomicBool,
    nodes: parking_lot::Mutex<HashMap<i32, Vec<Option<WorkerHandle>>>>,
    broker_throttles: parking_lot::Mutex<HashMap<i32, Arc<BrokerThrottle>>>,
    throttle_metrics: crate::metrics::ThrottleTracker,
    reconnect_fails: parking_lot::Mutex<HashMap<i32, u32>>,
    /// (Broker, slot) pairs with a connect or reconnect-backoff in flight.
    reconnect_busy: parking_lot::Mutex<HashSet<(i32, usize)>>,
    /// Sleeping reconnect timers. Close aborts them so they do not outlive the producer.
    reconnect_tasks: parking_lot::Mutex<Vec<Arc<tokio::task::JoinHandle<()>>>>,
    /// Workers still owning resources, including unpolled and retired tasks
    /// whose handles are absent from the published node map.
    live_workers: AtomicUsize,
    /// `send_all` metadata refreshes still inside their broker call.
    live_metadata_refreshes: AtomicUsize,
    /// Abort handles for those refreshes. Close cancels a refresh blocked in
    /// a broker read and waits until it leaves the runtime.
    metadata_refreshes: parking_lot::Mutex<Vec<tokio::task::AbortHandle>>,
    retries_out: AtomicUsize,
    in_txn: AtomicBool,
    txn_partitions: parking_lot::Mutex<TxnPartSet>,
    txn_added: parking_lot::Mutex<TxnPartSet>,
    fast: parking_lot::RwLock<FastRoutes>,
    m_queued: AtomicU64,
    m_acked: AtomicU64,
    m_errors: AtomicU64,
    m_bytes: AtomicU64,
    buffered_bytes: AtomicU64,
    /// Set by [`Producer::close`] / [`Producer::close_timeout`] so clones cannot
    /// respawn workers after shutdown (KL-02 durable Closed outcome).
    closed: Arc<AtomicBool>,
    ack_latency: crate::metrics::LatencyTracker,
    interceptors: crate::interceptor::ProducerInterceptors,
    topics: parking_lot::Mutex<HashMap<Arc<str>, Arc<crate::metrics::ProduceTopicTracker>>>,
    pub(crate) pre_send_fault: parking_lot::Mutex<Option<(PreSendFault, Option<u32>)>>,
}

/// Produce client: queue records, batch, and wait for offsets.
#[derive(Clone)]
pub struct Producer {
    inner: Arc<Inner>,
}

struct Inner {
    shared: Arc<Shared>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::SeqCst);
        self.shared.buffer_nudge.notify_waiters();
        self.shared.cache_nudge.notify_waiters();

        let workers: Vec<WorkerHandle> = self
            .shared
            .nodes
            .lock()
            .values()
            .flatten()
            .flatten()
            .cloned()
            .collect();
        for w in &workers {
            w.task.abort();
        }
        for task in self.shared.reconnect_tasks.lock().drain(..) {
            task.abort();
        }
        self.shared.nodes.lock().clear();
        self.shared.fast.write().clear();

        if let Some(h) = self.shared.meta_task.lock().take() {
            h.abort();
        }
        if let Some(h) = self.shared.connect_task.lock().take() {
            h.abort();
        }
        if let Some(h) = self.shared.retry_task.lock().take() {
            h.abort();
        }
        for task in self.shared.metadata_refreshes.lock().drain(..) {
            task.abort();
        }

        self.shared.clear_sticky();
        self.shared.interceptors.close();
    }
}

/// Abort a spawned task if the caller drops it before joining.
struct AbortOnDrop<T> {
    task: tokio::task::JoinHandle<T>,
}

impl<T> AbortOnDrop<T> {
    fn new(task: tokio::task::JoinHandle<T>) -> Self {
        Self { task }
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl<T> std::future::Future for AbortOnDrop<T> {
    type Output = std::result::Result<T, tokio::task::JoinError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::pin::Pin::new(&mut self.task).poll(cx)
    }
}

/// Signal every task in a shutdown phase before yielding. Dropping the
/// close future during a wait must not detach the remaining tasks after
/// their handles have been removed from the producer.
async fn abort_and_wait<'a>(
    tasks: impl Iterator<Item = &'a tokio::task::JoinHandle<()>> + Clone,
    deadline: Option<Instant>,
) {
    let mut any = false;
    for task in tasks.clone() {
        task.abort();
        any = true;
    }
    if !any {
        return;
    }
    // Abort schedules cancellation. Preserve each task's bounded chance
    // to finish, including on a current-thread runtime after the deadline.
    for task in tasks {
        let mut turns = 0u32;
        while !task.is_finished() {
            let deadline_open = deadline.is_none_or(|deadline| Instant::now() < deadline);
            if (!deadline_open && turns >= 8) || turns >= 64 {
                break;
            }
            turns = turns.saturating_add(1);
            tokio::task::yield_now().await;
        }
    }
    // Idle socket watchers for the entire phase can run in the same turn.
    crate::net::settle_closed_socket().await;
}

/// Per-record queue-to-ack latency against one batch ack timestamp
/// (no clock read; definition preserved: ack time minus queued_at).
fn ack_latency_ns(ack: Instant, queued_at: Instant) -> u64 {
    u64::try_from(ack.saturating_duration_since(queued_at).as_nanos()).unwrap_or(u64::MAX)
}

/// Owns a reserved payload budget until the real enqueue transfers ownership.
/// Dropping an async admission future before enqueue releases its reservation.
struct BufferReservation<'a> {
    shared: &'a Shared,
    bytes: u64,
    active: bool,
}
impl Drop for BufferReservation<'_> {
    fn drop(&mut self) {
        if self.active {
            self.shared.release_buffer(self.bytes);
        }
    }
}

impl Shared {
    #[expect(
        clippy::result_large_err,
        reason = "Rejected sends return the owned record without allocating."
    )]
    fn try_retry(
        &self,
        pending: Pending,
    ) -> std::result::Result<(), mpsc::error::TrySendError<Pending>> {
        let _commit = self.retry_admission.commit.lock();
        if self.closed.load(Ordering::SeqCst) || !self.retry_admission.is_accepting() {
            return Err(mpsc::error::TrySendError::Closed(pending));
        }
        self.retry_tx.try_send(pending)
    }

    fn clear_sticky(&self) {
        if let Some(state) = &self.sticky {
            state.lock().clear();
        }
        if let Some(records) = &self.sticky_records {
            records.nudge.notify_waiters();
        }
    }

    fn retire_sticky(&self, pending: &[Pending], failed: bool) {
        let Some(state) = &self.sticky else {
            return;
        };
        // Lock order is always metadata -> policy; neither lock crosses an await.
        let cluster = self.cluster.lock();
        let mut state = state.lock();
        for p in pending {
            if let Some(tag) = p.sticky {
                if failed && p.seq.is_some() {
                    state.cancel(tag);
                }
                state.release(tag, 1, &cluster);
            }
        }
        drop(state);
        drop(cluster);
        self.cache_nudge.notify_waiters();
    }
    fn broker_throttle(&self, node: i32) -> Arc<BrokerThrottle> {
        let mut map = self.broker_throttles.lock();
        // Retain only live workers and unexpired intervals, including those
        // whose last socket disconnected. No history per record or response.
        map.retain(|_, throttle| Arc::strong_count(throttle) > 1 || throttle.remaining().is_some());
        Arc::clone(map.entry(node).or_default())
    }

    fn topic_tracker(&self, topic: &Arc<str>) -> Arc<crate::metrics::ProduceTopicTracker> {
        let mut map = self.topics.lock();
        if let Some(tracker) = map.get(topic.as_ref()) {
            return Arc::clone(tracker);
        }
        let tracker = Arc::new(crate::metrics::ProduceTopicTracker::new());
        let _ = map.insert(Arc::clone(topic), Arc::clone(&tracker));
        tracker
    }

    fn note_queued_totals(&self, n: u64, bytes: u64) {
        let _ = self.m_queued.fetch_add(n, Ordering::Relaxed);
        let _ = self.m_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Apply EndTxn v5 ProducerId / ProducerEpoch. Ignores
    /// [`RecordBatch::NO_PRODUCER_ID`] (JSON default / NOT_COORDINATOR).
    /// Clears per-partition sequences when the identity changes (Java
    /// resets sequences on epoch bump).
    fn apply_end_txn_identity(&self, version: i16, producer_id: i64, producer_epoch: i16) {
        if version <= EndTxnRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2
            || producer_id <= RecordBatch::NO_PRODUCER_ID
        {
            return;
        }
        let old_pid = self.producer_id.load(Ordering::SeqCst);
        let old_epoch = self.producer_epoch.load(Ordering::SeqCst);
        if producer_id != old_pid || producer_epoch != old_epoch {
            self.seqs.lock().clear();
            let _ = self.epoch_gen.fetch_add(1, Ordering::SeqCst);
        }
        self.producer_id.store(producer_id, Ordering::SeqCst);
        self.producer_epoch.store(producer_epoch, Ordering::SeqCst);
    }

    /// Local epoch bump for the idempotent producer (KIP-360). Clears
    /// per-partition sequences and advances [`Self::epoch_gen`] so every
    /// retained batch re-takes its sequence under the new epoch instead of
    /// reusing a stale one. At `i16::MAX` no bump is possible; the caller
    /// must renew the producer identity instead (KL03-09).
    ///
    /// Nontransactional only: the transactional fencing path never bumps
    /// locally. Transactional recovery identities always come from the broker
    /// (`InitProducerId` re-init or `EndTxn` v5+ response); retries reuse the
    /// broker-authorized identity and never invent one.
    fn bump_idempotent_epoch(&self) {
        let epoch = self.producer_epoch.load(Ordering::SeqCst);
        if epoch <= RecordBatch::NO_PRODUCER_EPOCH || epoch == i16::MAX {
            return;
        }
        self.producer_epoch
            .store(epoch.saturating_add(1), Ordering::SeqCst);
        self.seqs.lock().clear();
        let _ = self.epoch_gen.fetch_add(1, Ordering::SeqCst);
    }

    /// Fail with the remembered error while fatal or abort-required.
    fn fail_on_txn_error(&self) -> Result<()> {
        match self.txn_error_state.load(Ordering::SeqCst) & TXN_ERROR_KIND_MASK {
            TXN_ERROR_NONE => return Ok(()),
            TXN_ERROR_ABORT_PENDING => {
                return Err(Error::protocol("transaction in error state"));
            }
            TXN_ERROR_FATAL_PENDING => {
                return Err(Error::protocol(
                    "transactional producer in fatal error state",
                ));
            }
            _ => {}
        }
        #[cfg(test)]
        txn_error_state_controls::pause(self, txn_error_state_controls::Point::ReaderBeforeCause);
        let error = self.txn_error.lock();
        // Clear or fatal publication can occur while this reader waits.
        match self.txn_error_state.load(Ordering::SeqCst) & TXN_ERROR_KIND_MASK {
            TXN_ERROR_NONE => Ok(()),
            TXN_ERROR_ABORT_PENDING => Err(Error::protocol("transaction in error state")),
            TXN_ERROR_FATAL_PENDING => Err(Error::protocol(
                "transactional producer in fatal error state",
            )),
            _ => match error.as_ref() {
                Some(error) => Err(error.clone()),
                None => Err(Error::protocol("transaction in error state")),
            },
        }
    }

    /// Abort is allowed while abort-required, but not when fatal.
    fn fail_on_txn_fatal(&self) -> Result<()> {
        match self.txn_error_state.load(Ordering::SeqCst) & TXN_ERROR_KIND_MASK {
            TXN_ERROR_FATAL_PENDING => Err(Error::protocol(
                "transactional producer in fatal error state",
            )),
            TXN_ERROR_FATAL_COMMITTED => match self.txn_error.lock().as_ref() {
                Some(error) => Err(error.clone()),
                None => Err(Error::protocol("transactional producer fenced")),
            },
            _ => Ok(()),
        }
    }

    /// Claim a fatal transition before waiting for the cause lock. A fatal
    /// cause replaces an earlier abortable cause; the first fatal wins.
    fn set_txn_fatal(&self, err: Error) {
        #[cfg(test)]
        txn_error_state_controls::mark(self, txn_error_state_controls::Point::FatalEntry);
        let mut state = self.txn_error_state.load(Ordering::SeqCst);
        loop {
            if state & TXN_ERROR_KIND_MASK >= TXN_ERROR_FATAL_PENDING {
                return;
            }
            let pending = (state & !TXN_ERROR_KIND_MASK) | TXN_ERROR_FATAL_PENDING;
            match self.txn_error_state.compare_exchange_weak(
                state,
                pending,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    self.commit_txn_fatal(pending, err);
                    return;
                }
                Err(observed) => state = observed,
            }
        }
    }

    fn commit_txn_fatal(&self, pending: u64, err: Error) {
        let mut error = self.txn_error.lock();
        *error = Some(err);
        self.txn_error_state.store(
            (pending & !TXN_ERROR_KIND_MASK) | TXN_ERROR_FATAL_COMMITTED,
            Ordering::SeqCst,
        );
    }

    /// Publish an abortable claim before waiting for its cause lock. A new
    /// ticket prevents a cleared old claim from overwriting a later error.
    fn set_txn_abortable(&self, err: Error) {
        #[cfg(test)]
        txn_error_state_controls::mark(self, txn_error_state_controls::Point::AbortEntry);
        let mut state = self.txn_error_state.load(Ordering::SeqCst);
        let pending = loop {
            if state & TXN_ERROR_KIND_MASK != TXN_ERROR_NONE {
                return;
            }
            let Some(next) = state.checked_add(TXN_ERROR_TICKET_STEP) else {
                #[cfg(test)]
                txn_error_state_controls::pause(
                    self,
                    txn_error_state_controls::Point::TicketBeforeClaim,
                );
                let pending = (state & !TXN_ERROR_KIND_MASK) | TXN_ERROR_FATAL_PENDING;
                match self.txn_error_state.compare_exchange(
                    state,
                    pending,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => {
                        #[cfg(test)]
                        txn_error_state_controls::pause(
                            self,
                            txn_error_state_controls::Point::TicketAfterClaim,
                        );
                        self.commit_txn_fatal(
                            pending,
                            Error::protocol("transactional error ticket exhausted"),
                        );
                        return;
                    }
                    Err(observed) => {
                        state = observed;
                        continue;
                    }
                }
            };
            let pending = next | TXN_ERROR_ABORT_PENDING;
            match self.txn_error_state.compare_exchange_weak(
                state,
                pending,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break pending,
                Err(observed) => state = observed,
            }
        };
        #[cfg(test)]
        txn_error_state_controls::pause(self, txn_error_state_controls::Point::AbortClaimed);
        let mut error = self.txn_error.lock();
        if self.txn_error_state.load(Ordering::SeqCst) != pending {
            return;
        }
        #[cfg(test)]
        txn_error_state_controls::pause(self, txn_error_state_controls::Point::AbortBeforeCause);
        *error = Some(err);
        // A fatal setter can claim PENDING while this lock is held.
        let _published = self.txn_error_state.compare_exchange(
            pending,
            (pending & !TXN_ERROR_KIND_MASK) | TXN_ERROR_ABORTABLE,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
    }

    /// A completed abort clears its current abortable claim or cause, but
    /// cannot clear a fatal transition.
    fn clear_txn_abortable(&self) {
        #[cfg(test)]
        txn_error_state_controls::mark(self, txn_error_state_controls::Point::ClearEntry);
        let mut error = self.txn_error.lock();
        let state = self.txn_error_state.load(Ordering::SeqCst);
        if matches!(
            state & TXN_ERROR_KIND_MASK,
            TXN_ERROR_ABORT_PENDING | TXN_ERROR_ABORTABLE
        ) {
            #[cfg(test)]
            txn_error_state_controls::pause(
                self,
                txn_error_state_controls::Point::ClearBeforeCause,
            );
            if self
                .txn_error_state
                .compare_exchange(
                    state,
                    state & !TXN_ERROR_KIND_MASK,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
            {
                *error = None;
            }
        }
    }

    #[cfg(test)]
    fn txn_error_test_snapshot(&self) -> (bool, bool) {
        let state = self.txn_error_state.load(Ordering::SeqCst) & TXN_ERROR_KIND_MASK;
        (
            state >= TXN_ERROR_FATAL_PENDING,
            matches!(state, TXN_ERROR_ABORT_PENDING | TXN_ERROR_ABORTABLE),
        )
    }

    #[cfg(test)]
    fn txn_error_test_force_ticket_exhaustion(&self) {
        self.txn_error_state
            .store(!TXN_ERROR_KIND_MASK, Ordering::SeqCst);
    }

    #[cfg(test)]
    fn txn_error_test_force_ticket_before_exhaustion(&self) {
        self.txn_error_state.store(
            (!TXN_ERROR_KIND_MASK) - TXN_ERROR_TICKET_STEP,
            Ordering::SeqCst,
        );
    }

    /// Java `TransactionManager.canHandleAbortableError` for the negotiated
    /// coordinator versions.
    fn txn_can_handle_abortable(&self) -> bool {
        can_handle_abortable_error(self.init_producer_id_version, self.end_txn_version)
    }

    /// Record a terminal [`TxnErrorDisposition`]. A retriable code only
    /// reaches here with an exhausted retry budget, which degrades to
    /// abortable (Java turns exhausted retries into `abortable` on the
    /// Produce path; aborting and retrying the whole transaction is safe
    /// for every transactional RPC).
    fn apply_txn_disposition(&self, disposition: TxnErrorDisposition, err: Error) {
        match disposition {
            TxnErrorDisposition::Fatal => self.set_txn_fatal(err),
            TxnErrorDisposition::Abortable | TxnErrorDisposition::Retriable => {
                self.set_txn_abortable(err);
            }
        }
    }

    fn note_queued_n(&self, topic: &Arc<str>, n: u64, bytes: u64) {
        self.note_queued_totals(n, bytes);
        self.topic_tracker(topic).note_queued(n, bytes);
    }

    /// True when two topic handles name the same metrics row.
    fn same_tracked_topic(cached: &Arc<str>, topic: &Arc<str>) -> bool {
        Arc::ptr_eq(cached, topic) || cached.as_ref() == topic.as_ref()
    }

    fn topic_tracker_cached(
        &self,
        cache: &mut Option<(Arc<str>, Arc<crate::metrics::ProduceTopicTracker>)>,
        topic: &Arc<str>,
    ) -> Arc<crate::metrics::ProduceTopicTracker> {
        if let Some((cached, tracker)) = cache.as_ref() {
            if Self::same_tracked_topic(cached, topic) {
                return Arc::clone(tracker);
            }
        }
        let tracker = self.topic_tracker(topic);
        *cache = Some((Arc::clone(topic), Arc::clone(&tracker)));
        tracker
    }

    fn note_acked_on(&self, tracker: &crate::metrics::ProduceTopicTracker, n: u64) {
        let _ = self.m_acked.fetch_add(n, Ordering::Relaxed);
        tracker.note_acked(n);
    }

    /// Batch ack-latency accounting for a tracker already resolved.
    /// No-op for empty batches. One sample is recorded per call.
    fn note_ack_latency_on(
        &self,
        tracker: &crate::metrics::ProduceTopicTracker,
        b: crate::metrics::BatchLatency,
    ) {
        if b.n == 0 {
            return;
        }
        self.ack_latency.record_batch(b);
        tracker.note_ack_latency_batch(b);
    }

    fn note_errors(&self, topic: &Arc<str>, n: u64) {
        let _ = self.m_errors.fetch_add(n, Ordering::Relaxed);
        self.topic_tracker(topic).note_errors(n);
    }

    fn try_reserve_buffer(&self, bytes: u64) -> bool {
        let cap = self.cfg.buffer_memory;
        if cap == 0 {
            // Unlimited capacity still owns a counted reservation: failed
            // admission, cancellation and delivery each release it once.
            let _ = self.buffered_bytes.fetch_add(bytes, Ordering::Relaxed);
            return true;
        }
        let cap = u64::try_from(cap).unwrap_or(u64::MAX);
        if bytes == 0 {
            return self.buffered_bytes.load(Ordering::Relaxed) < cap;
        }
        let prev = self.buffered_bytes.fetch_add(bytes, Ordering::Relaxed);
        if prev.saturating_add(bytes) > cap {
            let _ = self.buffered_bytes.fetch_sub(bytes, Ordering::Relaxed);
            false
        } else {
            true
        }
    }

    fn release_buffer(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let _ = self.buffered_bytes.fetch_sub(bytes, Ordering::Relaxed);
        self.buffer_nudge.notify_waiters();
    }
}

fn rec_bytes(rec: &ProduceRecord) -> u64 {
    let k = rec
        .key
        .as_ref()
        .map(|b| u64::try_from(b.len()).unwrap_or(u64::MAX))
        .unwrap_or(0);
    let v = rec
        .value
        .as_ref()
        .map(|b| u64::try_from(b.len()).unwrap_or(u64::MAX))
        .unwrap_or(0);
    let h: u64 = rec
        .headers
        .iter()
        .map(|h| {
            let k_len = u64::try_from(h.key.len()).unwrap_or(u64::MAX);
            let v_len = h
                .value
                .as_ref()
                .map(|b| u64::try_from(b.len()).unwrap_or(u64::MAX))
                .unwrap_or(0);
            k_len.saturating_add(v_len)
        })
        .fold(0, u64::saturating_add);
    k.saturating_add(v).saturating_add(h)
}

// Admission owns buffers sized to the visible payload. Converting through Vec
// exposes the whole allocation, including a prefix hidden by Bytes::slice.
// Shared or custom owners copy; an exact, unique allocation can be reused.
fn compact_payload(bytes: Bytes) -> Bytes {
    let visible: Vec<u8> = bytes.into();
    Bytes::from(visible.into_boxed_slice())
}

fn compact_record_backing(rec: &mut ProduceRecord) {
    rec.key = rec.key.take().map(compact_payload);
    rec.value = rec.value.take().map(compact_payload);
    let headers = std::mem::take(&mut rec.headers);
    rec.headers = headers.into_boxed_slice().into_vec();
    for header in &mut rec.headers {
        if header.key.capacity() != header.key.len() {
            header.key = std::mem::take(&mut header.key)
                .into_boxed_str()
                .into_string();
        }
        header.value = header.value.take().map(compact_payload);
    }
}

fn reject_java_producer_record(rec: &ProduceRecord) -> Result<()> {
    if let Some(timestamp) = rec.timestamp {
        if timestamp < 0 {
            return Err(Error::protocol(format!(
                "Invalid timestamp: {timestamp}. Timestamp should always be non-negative or null."
            )));
        }
    }
    if let Some(partition) = rec.partition {
        if partition < 0 {
            return Err(Error::protocol(format!(
                "Invalid partition: {partition}. Partition number should always be non-negative or null."
            )));
        }
    }
    Topic::validate(&rec.topic)?;
    Ok(())
}

/// Java `KafkaProducer.throwIfInvalidGroupMetadata`.
fn reject_java_group_metadata(group: &crate::ConsumerGroupMetadata) -> Result<()> {
    if group.generation_id > 0 && group.member_id == crate::ConsumerGroupMetadata::UNKNOWN_MEMBER_ID
    {
        return Err(Error::protocol(format!(
            "Passed in group metadata {group} has generationId > 0 but the member.id is unknown"
        )));
    }
    Ok(())
}

/// Java `KafkaProducer.throwIfNoTransactionManager`.
fn reject_java_no_transaction_manager() -> Error {
    Error::protocol(
        "Cannot use transactional methods without enabling transactions by setting the transactional.id configuration property",
    )
}

fn reject_oversized(cfg: &ProducerConfig, rec: &ProduceRecord) -> Result<u64> {
    reject_java_producer_record(rec)?;
    let bytes = rec_bytes(rec);
    let max_request = if cfg.max_request_size == 0 {
        None
    } else {
        Some(u64::try_from(cfg.max_request_size).unwrap_or(u64::MAX))
    };
    let buffer_memory = if cfg.buffer_memory == 0 {
        None
    } else {
        Some(u64::try_from(cfg.buffer_memory).unwrap_or(u64::MAX))
    };
    if max_request.is_none() && buffer_memory.is_none() {
        return Ok(bytes);
    }
    let serialized = Records::estimate_size_in_bytes_upper_bound(
        rec.key.as_deref(),
        rec.value.as_deref(),
        &rec.headers,
    )?;
    let size = u64::try_from(serialized).unwrap_or(u64::MAX);
    // Java `KafkaProducer.ensureValidRecordSize`: max.request.size first.
    if let Some(cap) = max_request {
        if size > cap {
            return Err(Error::record_too_large_max_request_size(size, cap));
        }
    }
    if let Some(cap) = buffer_memory {
        if size > cap {
            return Err(Error::record_too_large_buffer_memory(size, cap));
        }
    }
    Ok(bytes)
}

fn pendings_bytes(pendings: &[Pending]) -> u64 {
    pendings
        .iter()
        .map(|p| rec_bytes(&p.rec))
        .fold(0, u64::saturating_add)
}

impl Producer {
    /// Connect with default config to one bootstrap server.
    pub async fn connect(bootstrap: impl Into<String>) -> Result<Self> {
        Self::new(ProducerConfig::bootstrap([bootstrap.into()])).await
    }

    /// Connect using `cfg`. Negotiates ApiVersions, optional SASL/TLS, and
    /// `InitProducerId` when idempotent or transactional.
    /// FindCoordinator is required only when a transactional id is configured.
    ///
    /// Several bootstraps race the handshake. The first one to finish is
    /// kept, so a peer that accepts TCP and then stalls cannot hold a
    /// reachable broker for the whole connect timeout.
    pub async fn new(cfg: ProducerConfig) -> Result<Self> {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        match crate::net::Deadline::from_std(deadline)
            .run(Self::new_until(cfg, deadline))
            .await
        {
            Ok(producer) => Ok(producer),
            Err(err) => {
                crate::net::settle_closed_socket().await;
                Err(err)
            }
        }
    }

    /// Cancel handshakes that lost the bootstrap race and wait until they stop.
    ///
    /// Abort only schedules cancellation. On a current-thread runtime a read
    /// stays inside the broker until this caller yields.
    async fn finish_aborted_handshakes<T: 'static>(mut set: tokio::task::JoinSet<T>) {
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
        // The aborted task drops its socket when it is polled. The idle watch
        // then has to run before the broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    async fn finish_aborted_bootstrap_handshakes(
        mut set: tokio::task::JoinSet<Result<(BrokerConn, ApiVersionsResponse)>>,
    ) {
        set.abort_all();
        let mut extra = 0u32;
        while !set.is_empty() {
            tokio::select! {
                biased;
                joined = set.join_next() => {
                    let Some(joined) = joined else {
                        break;
                    };
                    if let Ok(Ok((mut conn, _))) = joined {
                        retire_produce_conn(&mut conn).await;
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
        // A cancelled handshake drops its socket when the task is polled. The
        // idle watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    async fn finish_aborted_coord_handshakes(
        mut set: tokio::task::JoinSet<(usize, Result<ProducerHandshake>)>,
    ) {
        set.abort_all();
        let mut extra = 0u32;
        while !set.is_empty() {
            tokio::select! {
                biased;
                joined = set.join_next() => {
                    let Some(joined) = joined else {
                        break;
                    };
                    if let Ok((_, Ok((mut conn, _)))) = joined {
                        retire_produce_conn(&mut conn).await;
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
        // A cancelled coordinator handshake drops its socket when the task is
        // polled. The idle watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    /// TCP, ApiVersions, and SASL on one bootstrap, bounded by `deadline`.
    async fn open_one_bootstrap(
        cfg: &ProducerConfig,
        addr: &str,
        deadline: Instant,
    ) -> Result<(BrokerConn, ApiVersionsResponse)> {
        let opened = async {
            let remaining = timeout_remaining(deadline)?;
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
            let step = async {
                let remaining = timeout_remaining(deadline)?;
                let resp = tokio::time::timeout(
                    remaining,
                    crate::protocol::api::negotiate_api_versions(&mut conn, remaining),
                )
                .await
                .map_err(|_| Error::Timeout)??;
                crate::protocol::sasl::apply_api_keys(&mut conn, &resp.api_keys);
                let remaining = timeout_remaining(deadline)?;
                tokio::time::timeout(
                    remaining,
                    crate::protocol::sasl::authenticate(
                        &mut conn,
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
                Ok::<_, Error>(resp)
            }
            .await;
            match step {
                Ok(resp) => Ok((conn, resp)),
                Err(error) => {
                    retire_produce_conn(&mut conn).await;
                    Err(error)
                }
            }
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

    /// Race transaction-coordinator handshakes and return once the losers have stopped.
    ///
    /// `Producer::new` continues with initialization after this race, and those
    /// later awaits hide a handshake that was only aborted.
    #[doc(hidden)]
    pub async fn test_race_transaction_coordinator(cfg: ProducerConfig) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        let _found =
            discover_typed_coord(&cfg, "txn-race", COORDINATOR_TRANSACTION, 1, deadline, None)
                .await?;
        Ok(())
    }

    /// Look up one group coordinator and return once that dial has stopped.
    ///
    /// `send_offsets_to_transaction` continues after this lookup. A coordinator
    /// that accepts and then stalls would stay open across those later steps.
    #[doc(hidden)]
    pub async fn test_discover_group_coordinator(&self, group_id: &str) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(self.inner.shared.cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        let version = required_find_coordinator(self.inner.shared.find_coord_version)?;
        let found =
            discover_group_coordinator(&self.inner.shared, group_id, version, deadline).await?;
        drop(found);
        Ok(())
    }

    /// Race bootstrap handshakes and return as soon as the losers have stopped.
    ///
    /// `Producer::new` continues with metadata after this race, and those later
    /// awaits hide a handshake that was only aborted.
    #[doc(hidden)]
    pub async fn test_race_bootstrap(cfg: ProducerConfig) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        let _opened = Self::open_bootstrap(&cfg, deadline).await?;
        Ok(())
    }

    /// Handshake every bootstrap together and keep the first full success.
    ///
    /// Completed sibling handshakes contribute learned ranges; their sockets
    /// are retired. A later Produce socket performs its own negotiation.
    async fn open_bootstrap(
        cfg: &ProducerConfig,
        deadline: Instant,
    ) -> Result<(
        BrokerConn,
        ApiVersionsResponse,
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
                .spawn(async move { Producer::open_one_bootstrap(&cfg, &addr, deadline).await });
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
        Self::finish_aborted_bootstrap_handshakes(inflight).await;
        let mut rest = finished.into_iter();
        let Some((conn, resp)) = rest.next() else {
            return Err(last);
        };
        let mut learned = Vec::new();
        for (mut spare, versions) in rest {
            if !versions.api_keys.is_empty() {
                learned.push((spare.addr().to_string(), versions.api_keys));
            }
            retire_produce_conn(&mut spare).await;
        }
        Ok((conn, resp, learned))
    }

    async fn new_until(cfg: ProducerConfig, deadline: Instant) -> Result<Self> {
        if cfg.bootstrap.len() > 16 || cfg.client_id.len() > i16::MAX as usize {
            return Err(Error::protocol(
                "bootstrap/client ID exceeds discovery limit",
            ));
        }
        let mut cfg = cfg;
        if !matches!(cfg.acks, -1..=1) {
            return Err(Error::protocol("acks must be -1, 0, or 1"));
        }
        cfg.bootstrap = crate::net::parse_and_validate_addresses(&cfg.bootstrap)?;
        let (mut meta, resp, siblings) = Self::open_bootstrap(&cfg, deadline).await?;
        let mut versions = HashMap::new();
        for api in &resp.api_keys {
            let _prev = versions.insert(api.api_key, api.clone());
        }
        let mut cfg = cfg;
        if cfg.transactional_id.is_some() {
            cfg.enable_idempotence = true;
        }
        if cfg.enable_idempotence {
            cfg.acks = -1;
            cfg.max_in_flight = cfg.max_in_flight.min(5);
        }
        let find_coord_version = pick(&versions, FIND_COORDINATOR, 0, 6);
        if cfg.transactional_id.is_some() {
            let _version = required_find_coordinator(find_coord_version)?;
        }
        if let Some(pv) = pick(&versions, PRODUCE, 3, 13) {
            meta.set_produce_version(pv);
        }
        let metadata_version = pick(&versions, METADATA, 0, 13)
            .ok_or_else(|| Error::Unsupported("broker does not support Metadata".into()))?;
        let transaction_v2 =
            resp.finalized_features.iter().any(|feature| {
                feature.name == "transaction.version" && feature.max_version_level >= 2
            }) && pick(&versions, END_TXN, 0, 5) == Some(5);
        let transaction_max = if transaction_v2 { 5 } else { 4 };
        let (add_partitions_version, add_offsets_version, end_txn_version, txn_offset_version) =
            if cfg.transactional_id.is_some() {
                let add_p = pick(&versions, ADD_PARTITIONS_TO_TXN, 0, 3).ok_or_else(|| {
                    Error::Unsupported("broker does not support AddPartitionsToTxn".into())
                })?;
                let add_o = pick(&versions, ADD_OFFSETS_TO_TXN, 0, 4).ok_or_else(|| {
                    Error::Unsupported("broker does not support AddOffsetsToTxn".into())
                })?;
                let end = pick(&versions, END_TXN, 0, transaction_max)
                    .ok_or_else(|| Error::Unsupported("broker does not support EndTxn".into()))?;
                let toc =
                    pick(&versions, TXN_OFFSET_COMMIT, 0, transaction_max).ok_or_else(|| {
                        Error::Unsupported("broker does not support TxnOffsetCommit".into())
                    })?;
                (add_p, add_o, end, toc)
            } else {
                (0, 0, 0, 0)
            };

        let mut producer_id = RecordBatch::NO_PRODUCER_ID;
        let mut producer_epoch = RecordBatch::NO_PRODUCER_EPOCH;
        let mut init_producer_id_version = 0i16;
        // Coordinator discovery and producer-ID allocation continue the
        // startup deadline. Rediscovery and backoff cannot renew it.
        let mut txn = if let Some(tid) = cfg.transactional_id.as_deref() {
            let version = required_find_coordinator(find_coord_version)?;
            Some(if cfg.bootstrap.len() == 1 {
                // The bootstrap socket is already negotiated. FindCoordinator
                // runs there, then a dedicated coordinator socket is opened.
                discover_from_bootstrap(
                    &cfg,
                    &mut meta,
                    tid,
                    COORDINATOR_TRANSACTION,
                    version,
                    deadline,
                    &resp.api_keys,
                )
                .await?
            } else {
                let mut known_by_addr = HashMap::new();
                for (addr, keys) in &siblings {
                    if !keys.is_empty() {
                        let _stored = known_by_addr.insert(addr.clone(), keys.clone());
                    }
                }
                let meta_addr = meta.addr().to_string();
                discover_typed_coord(
                    &cfg,
                    tid,
                    COORDINATOR_TRANSACTION,
                    version,
                    deadline,
                    Some(&RediscoverProducer {
                        previous: &meta_addr,
                        previous_keys: &resp.api_keys,
                        bootstrap_keys: &resp.api_keys,
                        known_by_addr: &known_by_addr,
                    }),
                )
                .await?
            })
        } else {
            None
        };
        if cfg.enable_idempotence {
            let ipid_version = pick(&versions, INIT_PRODUCER_ID, 0, 6).ok_or_else(|| {
                Error::Unsupported("broker does not support InitProducerId".into())
            })?;
            let known_brokers = HashMap::new();
            let (body, ipid_version) = init_producer_id_roundtrip(
                &cfg,
                &mut txn,
                Some(&mut meta),
                ipid_version,
                find_coord_version,
                (RecordBatch::NO_PRODUCER_ID, RecordBatch::NO_PRODUCER_EPOCH),
                &resp.api_keys,
                &known_brokers,
                deadline,
            )
            .await?;
            init_producer_id_version = ipid_version;
            let (err, pid, epoch, ..) =
                decode_init_producer_id_response(&mut body.clone(), ipid_version)?;
            if err != 0 {
                return Err(Error::broker(err, "InitProducerId"));
            }
            if pid < 0 {
                return Err(Error::protocol("InitProducerId returned producer_id=-1"));
            }
            producer_id = pid;
            producer_epoch = epoch;
        }

        let n_conn = cfg.connections.max(1);
        let cap = (100_000 / n_conn).max(4_096);
        let (meta_tx, meta_rx) = mpsc::channel(8);
        let (connect_tx, connect_rx) = mpsc::channel(16);
        let (retry_tx, retry_rx) = mpsc::channel(cap.max(1024));
        let sticky_policy = cfg.partitioner.arc().unkeyed_batching_policy();
        let mut seeded_keys = HashMap::new();
        if let Some(coord) = txn.as_ref() {
            if coord.conn.addr() != meta.addr() && !coord.keys.is_empty() {
                let _stored = seeded_keys.insert(coord.conn.addr().to_string(), coord.keys.clone());
            }
        }
        for (addr, keys) in siblings {
            if addr != meta.addr() && !keys.is_empty() && !seeded_keys.contains_key(&addr) {
                let _stored = seeded_keys.insert(addr, keys);
            }
        }
        let shared = Arc::new(Shared {
            cfg: cfg.clone(),
            cluster: parking_lot::Mutex::new(Cluster::default()),
            meta: Mutex::new(meta),
            txn: Mutex::new(txn),
            metadata_version: AtomicI16::new(metadata_version),
            api_keys: resp.api_keys.clone(),
            produce_keys: parking_lot::Mutex::new(seeded_keys),
            metadata_image: parking_lot::Mutex::new(MetadataResponse::blank()),
            transaction_v2,
            add_partitions_version,
            add_offsets_version,
            end_txn_version,
            txn_offset_version,
            find_coord_version,
            init_producer_id_version,
            telemetry_version: AtomicI16::new(
                pick(&versions, GET_TELEMETRY_SUBSCRIPTIONS, 0, 0).unwrap_or(-1),
            ),
            client_instance_id: parking_lot::Mutex::new(None),
            partitioner: cfg.partitioner.arc(),
            sticky: sticky_policy.map(|policy| {
                parking_lot::Mutex::new(StickyState::new(
                    policy,
                    cfg.produce_batch_bytes(),
                    cfg.batch_records,
                ))
            }),
            sticky_records: sticky_policy
                .map(|policy| Arc::new(StickyRecordBudget::new(policy.max_pending_records))),
            producer_id: AtomicI64::new(producer_id),
            producer_epoch: AtomicI16::new(producer_epoch),
            epoch_gen: AtomicU64::new(0),
            epoch_bump_required: AtomicBool::new(false),
            txn_error_state: AtomicU64::new(0),
            txn_error: parking_lot::Mutex::new(None),
            seqs: parking_lot::Mutex::new(HashMap::new()),
            cache_nudge: Notify::new(),
            buffer_nudge: Notify::new(),
            meta_tx,
            connect_tx,
            retry_tx,
            retry_admission: WorkerAdmission::new(),
            meta_task: parking_lot::Mutex::new(None),
            connect_task: parking_lot::Mutex::new(None),
            retry_task: parking_lot::Mutex::new(None),
            last_meta_err: parking_lot::Mutex::new(None),
            meta_err_set: AtomicBool::new(false),
            nodes: parking_lot::Mutex::new(HashMap::new()),
            broker_throttles: parking_lot::Mutex::new(HashMap::new()),
            throttle_metrics: crate::metrics::ThrottleTracker::default(),
            reconnect_fails: parking_lot::Mutex::new(HashMap::new()),
            reconnect_busy: parking_lot::Mutex::new(HashSet::new()),
            reconnect_tasks: parking_lot::Mutex::new(Vec::new()),
            live_workers: AtomicUsize::new(0),
            live_metadata_refreshes: AtomicUsize::new(0),
            metadata_refreshes: parking_lot::Mutex::new(Vec::new()),
            retries_out: AtomicUsize::new(0),
            in_txn: AtomicBool::new(false),
            txn_partitions: parking_lot::Mutex::new(HashMap::new()),
            txn_added: parking_lot::Mutex::new(HashMap::new()),
            fast: parking_lot::RwLock::new(FastRoutes::default()),
            m_queued: AtomicU64::new(0),
            m_acked: AtomicU64::new(0),
            m_errors: AtomicU64::new(0),
            m_bytes: AtomicU64::new(0),
            buffered_bytes: AtomicU64::new(0),
            closed: Arc::new(AtomicBool::new(false)),
            ack_latency: crate::metrics::LatencyTracker::new(),
            interceptors: cfg.interceptors.clone(),
            topics: parking_lot::Mutex::new(HashMap::new()),
            pre_send_fault: parking_lot::Mutex::new(cfg.pre_send_fault),
        });
        let weak = Arc::downgrade(&shared);
        let meta_handle = tokio::spawn(async move {
            let mut meta_rx = meta_rx;
            let mut queued = Vec::new();
            loop {
                let Some(shared) = weak.upgrade() else {
                    break;
                };
                if shared.closed.load(Ordering::SeqCst) {
                    break;
                }
                tokio::select! {
                    biased;
                    topic = meta_rx.recv() => {
                        let Some(topic) = topic else {
                            break;
                        };
                        queued.clear();
                        queued.push(topic);
                        while let Ok(topic) = meta_rx.try_recv() {
                            queued.push(topic);
                        }
                        match refresh_queued_topics(
                            &shared,
                            &queued,
                            shared.cfg.request_timeout,
                        )
                        .await
                        {
                            None => {}
                            Some(Ok(())) => publish_meta_err(&shared, None),
                            Some(Err(error)) => {
                                publish_meta_err(&shared, Some(clone_err(&error)));
                            }
                        }
                        shared.cache_nudge.notify_waiters();
                    }
                    () = watch_idle_metadata_socket(&shared) => {}
                    () = watch_idle_txn_socket(&shared) => {}
                }
            }
        });
        let weak = Arc::downgrade(&shared);
        let connect_handle = tokio::spawn(async move {
            connect_loop(weak, connect_rx, cap).await;
        });
        let weak = Arc::downgrade(&shared);
        let retry_handle = tokio::spawn(retry_loop(weak, retry_rx));

        *shared.meta_task.lock() = Some(Arc::new(meta_handle));
        *shared.connect_task.lock() = Some(Arc::new(connect_handle));
        *shared.retry_task.lock() = Some(Arc::new(retry_handle));

        Ok(Self {
            inner: Arc::new(Inner { shared }),
        })
    }

    fn apply_cached_partition(&self, rec: &mut ProduceRecord) -> bool {
        if rec.partition.is_some() {
            return true;
        }
        let Some(np) = self
            .inner
            .shared
            .cluster
            .lock()
            .partition_count(rec.topic.as_ref())
        else {
            return false;
        };
        rec.partition = Some(pick_part(rec, np, self.inner.shared.partitioner.as_ref()));
        true
    }

    fn worker_for(&self, rec: &ProduceRecord) -> Option<WorkerHandle> {
        let p = rec.partition?;
        let cluster = self.inner.shared.cluster.lock();
        let node = cluster.leader_id(rec.topic.as_ref(), p).ok()?;
        drop(cluster);
        let n_conn = self.inner.shared.cfg.connections.max(1);
        let slot = usize::try_from(p).unwrap_or(0) % n_conn;
        try_nudge_slot(&self.inner.shared.connect_tx, node, slot);
        let nodes = self.inner.shared.nodes.lock();
        let slots = nodes.get(&node)?;
        slots.get(slot).cloned().flatten()
    }

    fn nudge_topic(&self, rec: &ProduceRecord) {
        drop(self.inner.shared.meta_tx.try_send(rec.topic.clone()));
        if let Some(p) = rec.partition {
            if let Ok(node) = self
                .inner
                .shared
                .cluster
                .lock()
                .leader_id(rec.topic.as_ref(), p)
            {
                let n_conn = self.inner.shared.cfg.connections.max(1);
                let slot = usize::try_from(p).unwrap_or(0) % n_conn;
                try_nudge_slot(&self.inner.shared.connect_tx, node, slot);
            }
        }
    }

    async fn ensure_ready(&self, rec: &mut ProduceRecord, deadline: Instant) -> Result<()> {
        loop {
            if self.inner.shared.closed.load(Ordering::SeqCst) {
                return Err(Error::Closed);
            }
            if let Some(e) = peek_meta_err(&self.inner.shared) {
                return Err(e);
            }
            let fresh = self
                .inner
                .shared
                .cluster
                .lock()
                .topic_fresh(rec.topic.as_ref(), self.inner.shared.cfg.metadata_max_age);
            if !fresh {
                let rest = deadline.saturating_duration_since(Instant::now());
                if rest.is_zero() {
                    return Err(Error::Timeout);
                }
                self.reconnect_cached_leaders(std::iter::once(&*rec)).await;
                let timeout = self.inner.shared.cfg.request_timeout.min(rest);
                let _ = partitions_for_timeout(&self.inner.shared, &rec.topic, timeout).await?;
            }
            let _ = self.apply_cached_partition(rec);
            if self.worker_for(rec).is_some() {
                return Ok(());
            }
            self.nudge_topic(rec);
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let rest = deadline.saturating_duration_since(Instant::now());
            let notified = self.inner.shared.cache_nudge.notified();
            tokio::pin!(notified);
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(rest.min(Duration::from_millis(5))) => {}
            }
        }
    }

    async fn wait_buffer(&self, bytes: u64, deadline: Instant) -> Result<()> {
        loop {
            if self.inner.shared.closed.load(Ordering::SeqCst) {
                return Err(Error::Closed);
            }
            if self.inner.shared.try_reserve_buffer(bytes) {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let rest = deadline.saturating_duration_since(Instant::now());
            let notified = self.inner.shared.buffer_nudge.notified();
            tokio::pin!(notified);
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(rest.min(Duration::from_millis(5))) => {}
            }
        }
    }

    /// Queue one record and wait for its delivery result.
    ///
    /// With `acks=1` or `all`, this waits for the Produce response of *this*
    /// record or a terminal error. With `acks=0`, it completes after the local
    /// write and returns an offset of `-1`; no broker acknowledgement is
    /// available. A loop of `send().await` therefore cannot pipeline. For many
    /// records use [`Self::send_all`] (offsets) or [`Self::try_send`] plus
    /// [`Self::flush`] (throughput).
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(skip(self, rec), fields(topic = %rec.topic))
    )]
    /// Return one record's [`RecordMetadata`] or a terminal error.
    ///
    /// **Cancellation:** dropping this future does **not** dequeue or guarantee the
    /// record was never written. Once accepted into `buffer_memory`, delivery may
    /// continue, and its outcome is **ambiguous** to the caller. `flush` and
    /// `close` do not return a per-record result. See `docs/guide.md` (Produce
    /// cancellation).
    pub async fn send(&self, rec: ProduceRecord) -> Result<RecordMetadata> {
        self.ensure_send_open()?;
        let rx = self.enqueue_one(rec).await?;
        rx.await.map_err(|_| Error::Closed)?
    }

    /// Queue each send with the place it had in the input.
    ///
    /// Queuing 4,000,000 sends held the caller for 356 milliseconds. Order
    /// stays the same.
    async fn queue_pending_sends(
        recs: impl IntoIterator<Item = ProduceRecord>,
    ) -> VecDeque<(usize, ProduceRecord)> {
        let iter = recs.into_iter();
        let (lower, upper) = iter.size_hint();
        let mut pending = VecDeque::with_capacity(upper.unwrap_or(lower));
        let mut walked = 0usize;
        for (index, rec) in iter.enumerate() {
            pending.push_back((index, rec));
            walked = walked.saturating_add(1);
            if walked == 8 * 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        pending
    }

    /// Split later sends into ones that still need metadata and ones that do not.
    ///
    /// Splitting 4,000,000 unready sends held the caller for 1.019 seconds.
    /// A topic that needs metadata is recorded once. Each side keeps its order.
    async fn split_unready_sends(
        pending: &mut VecDeque<(usize, ProduceRecord)>,
        topics: &mut Vec<Arc<str>>,
        seen: &mut HashSet<Arc<str>>,
        mut needs_metadata: impl FnMut(&ProduceRecord) -> bool,
    ) -> Vec<(usize, ProduceRecord)> {
        let mut ready = Vec::new();
        let mut rest = VecDeque::with_capacity(pending.len());
        let mut walked = 0usize;
        while let Some(later) = pending.pop_front() {
            if needs_metadata(&later.1) {
                remember_unready_topic(topics, seen, &later.1.topic);
                rest.push_back(later);
            } else {
                ready.push(later);
            }
            walked = walked.saturating_add(1);
            if walked == 8 * 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        *pending = rest;
        ready
    }

    /// Queue records and wait for their delivery results.
    ///
    /// Records that already have metadata are handed to workers while a
    /// stale topic is resolved, so those batches fill during the lookup.
    /// Topics that still need metadata share one request. Empty input
    /// returns an empty vec. A successful result contains every record's
    /// metadata. On error, other accepted records may still be delivered.
    /// With `acks=0`, returned offsets are `-1` because the broker sends no
    /// acknowledgement. Queuing the records pauses every 8,192.
    pub async fn send_all(
        &self,
        recs: impl IntoIterator<Item = ProduceRecord>,
    ) -> Result<Vec<RecordMetadata>> {
        self.ensure_send_open()?;
        let mut pending = Self::queue_pending_sends(recs).await;
        if pending.is_empty() {
            return Ok(Vec::new());
        }
        let mut slots = Vec::new();
        slots.resize_with(pending.len(), || None);
        let mut failed: HashMap<Arc<str>, Error> = HashMap::new();
        while let Some((index, rec)) = pending.pop_front() {
            if let Some(error) = prepared_topic_error(&failed, &rec.topic) {
                return Err(error);
            }
            if topic_needs_metadata(&self.inner.shared, &rec.topic) {
                let mut topics = Vec::new();
                let mut seen_topics = HashSet::new();
                remember_unready_topic(&mut topics, &mut seen_topics, &rec.topic);
                let ready = Self::split_unready_sends(
                    &mut pending,
                    &mut topics,
                    &mut seen_topics,
                    |record| topic_needs_metadata(&self.inner.shared, &record.topic),
                )
                .await;
                let refresh_now = !ready.is_empty() || topics.len() > 1;
                if refresh_now {
                    let budget = self.inner.shared.cfg.max_block;
                    if budget.is_zero() {
                        return Err(Error::Timeout);
                    }
                    let timeout = self.inner.shared.cfg.request_timeout.min(budget);
                    self.reconnect_cached_leaders(
                        std::iter::once(&rec)
                            .chain(ready.iter().map(|(_, rec)| rec))
                            .chain(pending.iter().map(|(_, rec)| rec)),
                    )
                    .await;
                    let requested = if ready.is_empty() {
                        refresh_topics_within(&self.inner.shared, &topics, timeout).await?
                    } else {
                        self.nudge_known_leaders(ready.iter().map(|(_, rec)| rec))
                            .await;
                        let shared = Arc::clone(&self.inner.shared);
                        let refresh_topics = topics.clone();
                        let task = tokio::spawn(async move {
                            struct ExitRefresh(Arc<Shared>);
                            impl ExitRefresh {
                                fn enter(shared: Arc<Shared>) -> Self {
                                    let _started = shared
                                        .live_metadata_refreshes
                                        .fetch_add(1, Ordering::SeqCst);
                                    Self(shared)
                                }
                            }
                            impl Drop for ExitRefresh {
                                fn drop(&mut self) {
                                    let _left = self
                                        .0
                                        .live_metadata_refreshes
                                        .fetch_sub(1, Ordering::SeqCst);
                                }
                            }
                            let _exit = ExitRefresh::enter(Arc::clone(&shared));
                            refresh_topics_within(&shared, &refresh_topics, timeout).await
                        });
                        {
                            let mut refreshes = self.inner.shared.metadata_refreshes.lock();
                            refreshes.retain(|handle| !handle.is_finished());
                            refreshes.push(task.abort_handle());
                        }
                        let refresh = AbortOnDrop::new(task);
                        for (ready_index, ready_rec) in ready {
                            let rx = match self.enqueue_one(ready_rec).await {
                                Ok(rx) => rx,
                                Err(error) => {
                                    drop(refresh);
                                    self.finish_metadata_refreshes(Some(Instant::now())).await;
                                    return Err(error);
                                }
                            };
                            if let Some(slot) = slots.get_mut(ready_index) {
                                *slot = Some(rx);
                            }
                        }
                        match refresh.await {
                            Ok(Ok(requested)) => requested,
                            Ok(Err(error)) => return Err(error),
                            Err(_) => return Err(Error::Closed),
                        }
                    };
                    record_unfresh_topics(&self.inner.shared, &requested, &mut failed).await;
                    if let Some(error) = prepared_topic_error(&failed, &rec.topic) {
                        return Err(error);
                    }
                }
            }
            // Start every known leader handshake before this record waits
            // for its own worker, so a later leader is already dialing.
            self.nudge_known_leaders(
                std::iter::once(&rec).chain(pending.iter().map(|(_, rec)| rec)),
            )
            .await;
            let rx = self.enqueue_one(rec).await?;
            if let Some(slot) = slots.get_mut(index) {
                *slot = Some(rx);
            }
        }
        let mut out = Vec::with_capacity(slots.len());
        for slot in slots {
            let Some(rx) = slot else {
                return Err(Error::protocol("missing produce result"));
            };
            out.push(rx.await.map_err(|_| Error::Closed)??);
        }
        Ok(out)
    }

    /// Redial idle leader sockets while a metadata refresh is still running.
    async fn reconnect_cached_leaders<'a>(&self, recs: impl Iterator<Item = &'a ProduceRecord>) {
        if self.inner.shared.sticky.is_some() {
            return;
        }
        let shared = &self.inner.shared;
        let n_conn = shared.cfg.connections.max(1);
        let mut slots = HashSet::new();
        let mut chunk = Vec::new();
        for rec in recs {
            chunk.push(rec);
            if chunk.len() == leader_scan_chunk() {
                remember_reconnect_slots(shared, &chunk, n_conn, &mut slots);
                chunk.clear();
                tokio::task::yield_now().await;
            }
        }
        if !chunk.is_empty() {
            remember_reconnect_slots(shared, &chunk, n_conn, &mut slots);
        }
        let nodes = shared.nodes.lock();
        for (node, slot) in slots {
            let Some(handle) = nodes
                .get(&node)
                .and_then(|slots| slots.get(slot))
                .and_then(|handle| handle.as_ref())
            else {
                continue;
            };
            handle.ctrl.try_send(Ctrl::Reconnect).unwrap_or(());
        }
    }

    /// Nudge a connection for every record whose leader is already known.
    async fn nudge_known_leaders<'a>(&self, recs: impl Iterator<Item = &'a ProduceRecord>) {
        if self.inner.shared.sticky.is_some() {
            return;
        }
        let shared = &self.inner.shared;
        let n_conn = shared.cfg.connections.max(1);
        let max_age = shared.cfg.metadata_max_age;
        let mut slots = HashSet::new();
        let mut chunk = Vec::new();
        for rec in recs {
            chunk.push(rec);
            if chunk.len() == leader_scan_chunk() {
                remember_known_leader_slots(shared, &chunk, n_conn, max_age, &mut slots);
                chunk.clear();
                tokio::task::yield_now().await;
            }
        }
        if !chunk.is_empty() {
            remember_known_leader_slots(shared, &chunk, n_conn, max_age, &mut slots);
        }
        for (node, slot) in slots {
            try_nudge_slot(&shared.connect_tx, node, slot);
        }
    }

    fn ensure_send_open(&self) -> Result<()> {
        if self.inner.shared.closed.load(Ordering::SeqCst) {
            return Err(Error::Closed);
        }
        // A fenced producer fails sends immediately instead of emitting
        // records the broker must reject. Abort-required does *not* block
        // sends: the failed send already reported its error, and later sends
        // in the still-open broker transaction stay legal (they cannot commit
        // until the abort-required state clears via `abort_transaction`).
        // This differs from Java `maybeAddPartition`, which also blocks sends
        // while abort-required; the pinned buffer-ownership contract requires
        // a one-time `AddPartitionsToTxn` failure to not poison later sends.
        if self.inner.shared.cfg.transactional_id.is_some() {
            self.inner.shared.fail_on_txn_fatal()?;
        }
        Ok(())
    }

    async fn enqueue_one(
        &self,
        rec: ProduceRecord,
    ) -> Result<oneshot::Receiver<Result<RecordMetadata>>> {
        let (tx, rx) = oneshot::channel();
        let mut rec = self.inner.shared.interceptors.on_send(rec);
        let bytes = reject_oversized(&self.inner.shared.cfg, &rec)?;
        let block_deadline = Instant::now() + self.inner.shared.cfg.max_block;
        if self.inner.shared.sticky.is_some() {
            self.enqueue_sticky(rec, Some(tx), bytes, block_deadline)
                .await?;
            return Ok(rx);
        }
        let fast = self.fresh_fast_route(&rec);
        let (w, tracker) = if let Some((partition, handle, tracker)) = fast {
            rec.partition = Some(partition);
            (handle, Some(tracker))
        } else {
            self.ensure_ready(&mut rec, block_deadline).await?;
            let handle = self.worker_for(&rec).ok_or(Error::Closed)?;
            self.remember_fast(&rec);
            (Arc::new(handle), None)
        };
        self.wait_buffer(bytes, block_deadline).await?;
        let mut reservation = BufferReservation {
            shared: &self.inner.shared,
            bytes,
            active: true,
        };
        if self.inner.shared.closed.load(Ordering::SeqCst) {
            return Err(Error::Closed);
        }
        compact_record_backing(&mut rec);
        let now = Instant::now();
        let deadline = now + self.inner.shared.cfg.delivery_timeout;
        let topic = tracker.is_none().then(|| Arc::clone(&rec.topic));
        let mut pending = Pending {
            sticky_record: None,
            sticky: None,
            rec,
            tx: Some(tx),
            seq: None,
            batch_base_seq: None,
            batch_len: 1,
            epoch_gen: self.inner.shared.epoch_gen.load(Ordering::SeqCst),
            deadline,
            queued_at: now,
            retry: 0,
            skip_meta_refresh: false,
            retry_after: now,
        };
        let mut worker = w;
        loop {
            let rest_block = block_deadline.saturating_duration_since(Instant::now());
            if rest_block.is_zero() {
                return Err(Error::Timeout);
            }
            match tokio::time::timeout(rest_block, worker.send(pending)).await {
                Ok(Ok(())) => {
                    reservation.active = false;
                    break;
                }
                Ok(Err(mpsc::error::SendError(returned))) => {
                    pending = returned;
                    if self.inner.shared.closed.load(Ordering::SeqCst) {
                        return Err(Error::Closed);
                    }
                    retire_observed_worker(&self.inner.shared, &worker.id);
                    self.ensure_ready(&mut pending.rec, block_deadline).await?;
                    worker = Arc::new(self.worker_for(&pending.rec).ok_or(Error::Closed)?);
                    self.remember_fast(&pending.rec);
                }
                Err(_) => return Err(Error::Timeout),
            }
        }
        if let Some(tracker) = tracker {
            self.inner.shared.note_queued_totals(1, bytes);
            tracker.note_queued(1, bytes);
        } else if let Some(topic) = topic {
            self.inner.shared.note_queued_n(&topic, 1, bytes);
        }
        Ok(rx)
    }

    fn new_pending(
        &self,
        rec: ProduceRecord,
        tx: Option<oneshot::Sender<Result<RecordMetadata>>>,
        now: Instant,
    ) -> Pending {
        Pending {
            sticky_record: None,
            sticky: None,
            rec,
            tx,
            seq: None,
            batch_base_seq: None,
            batch_len: 1,
            epoch_gen: self.inner.shared.epoch_gen.load(Ordering::SeqCst),
            deadline: now + self.inner.shared.cfg.delivery_timeout,
            queued_at: now,
            retry: 0,
            skip_meta_refresh: false,
            retry_after: now,
        }
    }

    /// The one accounting linearization point. Both route and plan are pure until
    /// the actual try_send succeeds. No callback, network operation, or await is
    /// performed while metadata/policy locks are held.
    fn sticky_enqueue(
        &self,
        pending_slot: &mut Option<Pending>,
        unkeyed: bool,
        block_deadline: Option<Instant>,
    ) -> Result<()> {
        let Some(pending) = pending_slot.as_mut() else {
            return Err(Error::Closed);
        };
        let shared = &self.inner.shared;
        let Some(policy) = &shared.sticky else {
            return Err(Error::Closed);
        };
        let cluster = shared.cluster.lock();
        let mut policy = policy.lock();
        if shared.closed.load(Ordering::SeqCst) {
            return Err(Error::Closed);
        }
        let Some(np) = cluster.partition_count(&pending.rec.topic) else {
            return Err(Error::QueueFull);
        };
        let route = if unkeyed {
            let Some(route) = policy.route(&pending.rec.topic, &cluster) else {
                return Err(Error::QueueFull);
            };
            debug_assert!(policy.route_current(&pending.rec.topic, route, &cluster));
            Some(route)
        } else {
            None
        };
        let partition = route.map_or_else(
            || {
                pending.rec.partition.unwrap_or_else(|| {
                    partition_for_key(pending.rec.key.as_deref().unwrap_or_default(), np)
                })
            },
            |route| route.partition,
        );
        pending.rec.partition = Some(partition);
        let Ok(node) = cluster.leader_id(&pending.rec.topic, partition) else {
            return Err(Error::QueueFull);
        };
        let slot = usize::try_from(partition).unwrap_or(0) % shared.cfg.connections.max(1);
        let worker = shared
            .nodes
            .lock()
            .get(&node)
            .and_then(|slots| slots.get(slot))
            .cloned()
            .flatten();
        let Some(worker) = worker else {
            return Err(Error::QueueFull);
        };
        let topic = Arc::clone(&pending.rec.topic);
        let mut plan = policy.plan(&topic, partition, &worker.id, estimate(pending), &cluster);
        plan.next_rng = route.and_then(|route| route.rng);
        let now = Instant::now();
        if block_deadline.is_some_and(|deadline| now >= deadline) {
            return Err(Error::Timeout);
        }
        pending.queued_at = now;
        pending.retry_after = now;
        pending.deadline = now + shared.cfg.delivery_timeout;
        pending.sticky = Some(plan.tag);
        let Some(pending) = pending_slot.take() else {
            return Err(Error::Closed);
        };
        match worker.try_send(pending) {
            Ok(()) => {
                policy.commit(&topic, partition, &worker.id, unkeyed, plan, &cluster);
                Ok(())
            }
            Err(mpsc::error::TrySendError::Full(mut pending)) => {
                pending.sticky = None;
                *pending_slot = Some(pending);
                Err(Error::QueueFull)
            }
            Err(mpsc::error::TrySendError::Closed(mut pending)) => {
                pending.sticky = None;
                *pending_slot = Some(pending);
                if shared.closed.load(Ordering::SeqCst) {
                    Err(Error::Closed)
                } else {
                    retire_closed_worker(shared, node, slot, &worker.id);
                    Err(Error::QueueFull)
                }
            }
        }
    }

    async fn wait_sticky_record(&self, deadline: Instant) -> Result<StickyRecordPermit> {
        let shared = &self.inner.shared;
        let records = shared.sticky_records.as_ref().ok_or(Error::Closed)?;
        loop {
            if shared.closed.load(Ordering::SeqCst) {
                return Err(Error::Closed);
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::Timeout);
            }
            if let Some(permit) = records.acquire() {
                return Ok(permit);
            }
            let notified = records.nudge.notified();
            tokio::pin!(notified);
            tokio::select! { _ = notified => {}, _ = tokio::time::sleep(deadline.saturating_duration_since(now).min(Duration::from_millis(5))) => {} }
        }
    }

    async fn enqueue_sticky(
        &self,
        rec: ProduceRecord,
        tx: Option<oneshot::Sender<Result<RecordMetadata>>>,
        bytes: u64,
        deadline: Instant,
    ) -> Result<()> {
        let shared = &self.inner.shared;
        let unkeyed = rec.partition.is_none() && rec.key.is_none();
        let topic = Arc::clone(&rec.topic);
        let mut pending = Some(self.new_pending(rec, tx, Instant::now()));
        // Metadata waits consume the same absolute max_block budget as admission.
        if !shared
            .cluster
            .lock()
            .topic_fresh(&topic, shared.cfg.metadata_max_age)
        {
            let rest = deadline.saturating_duration_since(Instant::now());
            if rest.is_zero() {
                return Err(Error::Timeout);
            }
            let _ = partitions_for_timeout(shared, &topic, shared.cfg.request_timeout.min(rest))
                .await?;
        }
        let record_permit = self.wait_sticky_record(deadline).await?;
        pending.as_mut().ok_or(Error::Closed)?.sticky_record = Some(record_permit);
        self.wait_buffer(bytes, deadline).await?;
        let mut reservation = BufferReservation {
            shared,
            bytes,
            active: true,
        };
        compact_record_backing(&mut pending.as_mut().ok_or(Error::Closed)?.rec);
        loop {
            if shared.closed.load(Ordering::SeqCst) {
                return Err(Error::Closed);
            }
            if let Some(err) = peek_meta_err(shared) {
                return Err(err);
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::Timeout);
            }
            let current = pending.as_mut().ok_or(Error::Closed)?;
            current.queued_at = now;
            current.retry_after = now;
            current.deadline = now + shared.cfg.delivery_timeout;
            match self.sticky_enqueue(&mut pending, unkeyed, Some(deadline)) {
                Ok(()) => {
                    reservation.active = false;
                    shared.note_queued_n(&topic, 1, bytes);
                    return Ok(());
                }
                Err(Error::QueueFull) => {
                    if let Some(current) = &pending {
                        self.nudge_topic(&current.rec);
                    }
                }
                Err(err) => return Err(err),
            }
            // Capacity/readiness notifications and the bounded fallback wake are
            // outside the policy lock. Cancellation drops the reserved budget.
            let notified = shared.cache_nudge.notified();
            tokio::pin!(notified);
            let rest = deadline.saturating_duration_since(Instant::now());
            tokio::select! { _ = notified => {}, _ = tokio::time::sleep(rest.min(Duration::from_millis(5))) => {} }
        }
    }

    /// Test hook: bounded topic/cohort/text state, pressure admissions, and total
    /// admitted unkeyed conservative packed bytes (including new-cohort overhead).
    #[doc(hidden)]
    pub fn __test_sticky_state(&self) -> Option<(usize, usize, usize, u64, u64)> {
        self.inner
            .shared
            .sticky
            .as_ref()
            .map(|state| state.lock().counts())
    }

    /// Test hook: currently reserved initial-admission slots plus accepted
    /// records, and the hard normalized record capacity. Includes byte-empty
    /// records and slots held by a pre-enqueue future; retries do not reacquire.
    #[doc(hidden)]
    pub fn __test_sticky_records(&self) -> Option<(usize, usize)> {
        self.inner
            .shared
            .sticky_records
            .as_ref()
            .map(|records| (records.used.load(Ordering::Acquire), records.limit))
    }

    fn fast_route(
        &self,
        rec: &ProduceRecord,
    ) -> Option<(
        i32,
        Arc<WorkerHandle>,
        Arc<crate::metrics::ProduceTopicTracker>,
    )> {
        let fast = self.inner.shared.fast.read();
        let f = fast.routes.get(rec.topic.as_ref())?;
        if f.handles.is_empty() || f.np <= 0 {
            return None;
        }
        let p = match rec.partition {
            Some(p) => p,
            None => pick_part(rec, f.np, self.inner.shared.partitioner.as_ref()),
        };
        if p < 0 || p >= f.np {
            return None;
        }
        let i = usize::try_from(p).ok()?;
        let w = f.handles.get(i)?;
        if !w.admission.is_accepting() {
            return None;
        }
        Some((p, Arc::clone(w), Arc::clone(&f.tracker)))
    }

    /// A cached route whose metadata is still inside `metadata_max_age`.
    ///
    /// A recorded metadata error still goes through the slow path so the
    /// caller sees it before another record is queued.
    fn fresh_fast_route(
        &self,
        rec: &ProduceRecord,
    ) -> Option<(
        i32,
        Arc<WorkerHandle>,
        Arc<crate::metrics::ProduceTopicTracker>,
    )> {
        if peek_meta_err(&self.inner.shared).is_some() {
            return None;
        }
        let max_age = self.inner.shared.cfg.metadata_max_age;
        if max_age.is_zero() {
            return None;
        }
        let fast = self.inner.shared.fast.read();
        let f = fast.routes.get(rec.topic.as_ref())?;
        let fresh = f
            .fetched_at
            .is_some_and(|at| Instant::now().saturating_duration_since(at) < max_age);
        if !fresh || f.handles.is_empty() || f.np <= 0 {
            return None;
        }
        let p = match rec.partition {
            Some(p) => p,
            None => pick_part(rec, f.np, self.inner.shared.partitioner.as_ref()),
        };
        if p < 0 || p >= f.np {
            return None;
        }
        let i = usize::try_from(p).ok()?;
        let w = f.handles.get(i)?;
        if !w.admission.is_accepting() {
            return None;
        }
        Some((p, Arc::clone(w), Arc::clone(&f.tracker)))
    }

    fn remember_fast(&self, rec: &ProduceRecord) {
        let (np, fetched_at, leader_nodes, complete) = {
            let cluster = self.inner.shared.cluster.lock();
            let Some(np) = cluster.partition_count(rec.topic.as_ref()) else {
                return;
            };
            if np <= 0 {
                return;
            }
            let Ok(n) = usize::try_from(np) else {
                return;
            };
            let leaders = cluster.leader_ids(rec.topic.as_ref());
            let mut leader_nodes = Vec::with_capacity(n);
            for partition in 0..np {
                let Some(idx) = usize::try_from(partition).ok() else {
                    break;
                };
                let Some(node) = leaders.get(idx).copied().filter(|id| *id >= 0) else {
                    break;
                };
                if !cluster.brokers.contains_key(&node) {
                    break;
                }
                leader_nodes.push(node);
            }
            let complete = leader_nodes.len() == n;
            (
                np,
                cluster.topic_fetched_at(rec.topic.as_ref()),
                leader_nodes,
                complete,
            )
        };
        let n_conn = self.inner.shared.cfg.connections.max(1);
        let mut handles = Vec::with_capacity(leader_nodes.len());
        {
            let nodes = self.inner.shared.nodes.lock();
            for (partition, node) in leader_nodes.into_iter().enumerate() {
                let slot = partition % n_conn;
                try_nudge_slot(&self.inner.shared.connect_tx, node, slot);
                let Some(handle) = nodes
                    .get(&node)
                    .and_then(|slots| slots.get(slot))
                    .cloned()
                    .flatten()
                else {
                    return;
                };
                handles.push(Arc::new(handle));
            }
        }
        if !complete {
            return;
        }
        let tracker = self.inner.shared.topic_tracker(&rec.topic);
        let route = FastRoute {
            np,
            handles,
            tracker,
            fetched_at,
        };
        let mut fast = self.inner.shared.fast.write();
        if fast.routes.contains_key(rec.topic.as_ref()) {
            if let Some(slot) = fast.routes.get_mut(rec.topic.as_ref()) {
                *slot = route;
            }
            return;
        }
        while fast.order.len() >= FAST_ROUTE_TOPICS {
            let Some(old) = fast.order.pop_front() else {
                break;
            };
            let _ = fast.routes.remove(old.as_ref());
        }
        fast.order.push_back(Arc::clone(&rec.topic));
        let _ = fast.routes.insert(Arc::clone(&rec.topic), route);
    }

    /// Enqueue without a per-record future.
    ///
    /// [`Self::flush`] can return before some retries finish or miss delivery
    /// timeouts. Use [`Self::send`] for an individual delivery result.
    ///
    /// Returns [`Error::QueueFull`] until metadata and a connection to the
    /// partition leader are ready, or when [`ProducerConfig::buffer_memory`]
    /// is full. Call again; [`Self::send`] waits up to
    /// [`ProducerConfig::max_block`].
    /// A record whose Java `estimateSizeInBytesUpperBound` is larger than
    /// [`ProducerConfig::max_request_size`] or [`ProducerConfig::buffer_memory`]
    /// returns [`Error::RecordTooLarge`] without waiting (Java
    /// `RecordTooLargeException` / `ensureValidRecordSize`).
    /// Records are never queued without a partition, so each partition is
    /// pinned to one TCP connection on its current leader.
    pub fn try_send(&self, rec: ProduceRecord) -> Result<()> {
        if self.inner.shared.closed.load(Ordering::SeqCst) {
            return Err(Error::Closed);
        }
        // Same fencing rule as [`Self::send_all`]: fatal blocks, abortable
        // does not (see the comment there).
        if self.inner.shared.cfg.transactional_id.is_some() {
            self.inner.shared.fail_on_txn_fatal()?;
        }
        let mut rec = self.inner.shared.interceptors.on_send(rec);
        let bytes = reject_oversized(&self.inner.shared.cfg, &rec)?;
        if self.inner.shared.sticky.is_some() {
            let record_permit = self
                .inner
                .shared
                .sticky_records
                .as_ref()
                .and_then(StickyRecordBudget::acquire)
                .ok_or(Error::QueueFull)?;
            if !self.inner.shared.try_reserve_buffer(bytes) {
                return Err(Error::QueueFull);
            }
            let mut reservation = BufferReservation {
                shared: &self.inner.shared,
                bytes,
                active: true,
            };
            compact_record_backing(&mut rec);
            let unkeyed = rec.partition.is_none() && rec.key.is_none();
            let now = Instant::now();
            let topic = Arc::clone(&rec.topic);
            let mut current = self.new_pending(rec, None, now);
            current.sticky_record = Some(record_permit);
            let mut pending = Some(current);
            match self.sticky_enqueue(&mut pending, unkeyed, None) {
                Ok(()) => {
                    reservation.active = false;
                    self.inner.shared.note_queued_n(&topic, 1, bytes);
                    return Ok(());
                }
                Err(err) => {
                    if matches!(err, Error::QueueFull) {
                        if let Some(current) = &pending {
                            self.nudge_topic(&current.rec);
                        }
                    }
                    return Err(err);
                }
            }
        }
        let (w, tracker) = if let Some((p, w, tracker)) = self.fast_route(&rec) {
            rec.partition = Some(p);
            (w, Some(tracker))
        } else {
            let _ = self.apply_cached_partition(&mut rec);
            let Some(w) = self.worker_for(&rec) else {
                self.nudge_topic(&rec);
                return Err(Error::QueueFull);
            };
            self.remember_fast(&rec);
            (Arc::new(w), None)
        };
        let now = Instant::now();
        let deadline = now + self.inner.shared.cfg.delivery_timeout;
        let topic = tracker.is_none().then(|| Arc::clone(&rec.topic));
        if !self.inner.shared.try_reserve_buffer(bytes) {
            return Err(Error::QueueFull);
        }
        let mut reservation = BufferReservation {
            shared: &self.inner.shared,
            bytes,
            active: true,
        };
        compact_record_backing(&mut rec);
        if let Err(e) = w.try_send(Pending {
            sticky_record: None,
            sticky: None,
            rec,
            tx: None,
            seq: None,
            batch_base_seq: None,
            batch_len: 1,
            epoch_gen: self.inner.shared.epoch_gen.load(Ordering::SeqCst),
            deadline,
            queued_at: now,
            retry: 0,
            skip_meta_refresh: false,
            retry_after: now,
        }) {
            return Err(match e {
                mpsc::error::TrySendError::Full(_) => Error::QueueFull,
                mpsc::error::TrySendError::Closed(_) => {
                    if self.inner.shared.closed.load(Ordering::SeqCst) {
                        Error::Closed
                    } else {
                        retire_observed_worker(&self.inner.shared, &w.id);
                        Error::QueueFull
                    }
                }
            });
        }
        reservation.active = false;
        if let Some(tracker) = tracker {
            self.inner.shared.note_queued_totals(1, bytes);
            tracker.note_queued(1, bytes);
        } else if let Some(topic) = topic {
            self.inner.shared.note_queued_n(&topic, 1, bytes);
        }
        Ok(())
    }

    /// Test hook: inject a pre-send fault for the next drained batch.
    #[doc(hidden)]
    pub fn inject_pre_send_fault(&self, fault: PreSendFault) {
        *self.inner.shared.pre_send_fault.lock() = Some((fault, Some(1)));
    }

    /// Test hook: inject a pre-send fault for the next `n` drained batches.
    #[doc(hidden)]
    pub fn inject_pre_send_fault_times(&self, fault: PreSendFault, n: u32) {
        *self.inner.shared.pre_send_fault.lock() = Some((fault, Some(n)));
    }

    /// Count of retries currently in flight.
    #[must_use]
    pub fn retries_in_flight(&self) -> usize {
        self.inner.shared.retries_out.load(Ordering::SeqCst)
    }

    /// Test hook: read the current idempotent producer id (KL03-09).
    #[doc(hidden)]
    pub fn __test_producer_id(&self) -> i64 {
        self.inner.shared.producer_id.load(Ordering::SeqCst)
    }

    /// Test hook: read the current idempotent producer epoch (KL03-09).
    #[doc(hidden)]
    pub fn __test_producer_epoch(&self) -> i16 {
        self.inner.shared.producer_epoch.load(Ordering::SeqCst)
    }

    /// Test hook: force the idempotent producer epoch, e.g. to `i16::MAX`
    /// to exercise epoch-exhaustion renewal (KL03-09).
    #[doc(hidden)]
    pub fn __test_set_producer_epoch(&self, epoch: i16) {
        self.inner
            .shared
            .producer_epoch
            .store(epoch, Ordering::SeqCst);
    }

    /// Test hook: sleeping reconnect timers.
    #[doc(hidden)]
    pub fn test_reconnect_tasks(&self) -> Vec<Arc<tokio::task::JoinHandle<()>>> {
        self.inner.shared.reconnect_tasks.lock().clone()
    }

    /// Test hook: background control tasks started with this producer.
    #[doc(hidden)]
    pub fn test_control_tasks(&self) -> Vec<Arc<tokio::task::JoinHandle<()>>> {
        [
            self.inner.shared.meta_task.lock().clone(),
            self.inner.shared.connect_task.lock().clone(),
            self.inner.shared.retry_task.lock().clone(),
        ]
        .into_iter()
        .flatten()
        .collect()
    }

    /// Test hook: metadata refreshes `send_all` started and has not finished.
    #[doc(hidden)]
    #[must_use]
    pub fn test_live_metadata_refreshes(&self) -> usize {
        self.inner
            .shared
            .live_metadata_refreshes
            .load(Ordering::SeqCst)
    }

    /// Point `node` at `addr` and ask the connect loop to dial slot 0.
    #[doc(hidden)]
    pub fn test_nudge_dial(&self, node: i32, addr: String) {
        let _prev = self.inner.shared.cluster.lock().brokers.insert(node, addr);
        try_nudge_slot(&self.inner.shared.connect_tx, node, 0);
    }

    /// Mark the producer closed and wait until the connect loop leaves.
    ///
    /// Does not abort that loop. A dial still blocked in a broker read has to
    /// stop inside the loop, before this returns.
    #[doc(hidden)]
    pub async fn test_finish_connect_loop(&self) {
        self.inner.shared.closed.store(true, Ordering::SeqCst);
        self.inner.shared.cache_nudge.notify_waiters();
        let task = self.inner.shared.connect_task.lock().clone();
        if let Some(task) = task {
            while !task.is_finished() {
                tokio::task::yield_now().await;
            }
        }
        crate::net::settle_closed_socket().await;
    }

    /// Test hook: inspect worker task handles to verify task termination.
    #[doc(hidden)]
    pub fn test_worker_tasks(&self) -> Vec<Arc<tokio::task::JoinHandle<()>>> {
        self.inner
            .shared
            .nodes
            .lock()
            .values()
            .flatten()
            .flatten()
            .map(|w| Arc::clone(&w.task.handle))
            .collect()
    }

    /// Produce counters and ack latency since connect (min/mean/max and p50/p99).
    ///
    /// [`crate::ProducerMetrics::topics`] is one row per topic that queued, acked, or
    /// failed at least one record.
    #[must_use]
    pub fn metrics(&self) -> crate::ProducerMetrics {
        crate::ProducerMetrics {
            records_queued: self.inner.shared.m_queued.load(Ordering::Relaxed),
            records_acked: self.inner.shared.m_acked.load(Ordering::Relaxed),
            produce_errors: self.inner.shared.m_errors.load(Ordering::Relaxed),
            bytes_queued: self.inner.shared.m_bytes.load(Ordering::Relaxed),
            bytes_buffered: self.inner.shared.buffered_bytes.load(Ordering::Relaxed),
            ack_latency: self.inner.shared.ack_latency.snapshot(),
            throttle: self.inner.shared.throttle_metrics.snapshot(),
            topics: crate::metrics::snapshot_produce_topics(&self.inner.shared.topics.lock()),
        }
    }

    /// [`Self::metrics`], pausing while topic rows are copied.
    ///
    /// Snapshotting 200,000 produce topics held the caller for 223 milliseconds.
    /// Rows stay sorted by topic name.
    #[must_use]
    pub async fn metrics_async(&self) -> crate::ProducerMetrics {
        crate::ProducerMetrics {
            records_queued: self.inner.shared.m_queued.load(Ordering::Relaxed),
            records_acked: self.inner.shared.m_acked.load(Ordering::Relaxed),
            produce_errors: self.inner.shared.m_errors.load(Ordering::Relaxed),
            bytes_queued: self.inner.shared.m_bytes.load(Ordering::Relaxed),
            bytes_buffered: self.inner.shared.buffered_bytes.load(Ordering::Relaxed),
            ack_latency: self.inner.shared.ack_latency.snapshot(),
            throttle: self.inner.shared.throttle_metrics.snapshot(),
            topics: crate::metrics::snapshot_produce_topics_cooperative(&self.inner.shared.topics)
                .await,
        }
    }

    /// Java `clientInstanceId` (KIP-714 GetTelemetrySubscriptions).
    ///
    /// Returns [`crate::Uuid`] (Java `Uuid`). The first call sends a zero
    /// UUID; the broker assigns one. Later calls return the cached id
    /// without another round-trip. Waits up to
    /// [`ProducerConfig::request_timeout`]. For a one-shot timeout, use
    /// [`Self::client_instance_id_timeout`].
    pub async fn client_instance_id(&self) -> Result<crate::Uuid> {
        let timeout = self.inner.shared.cfg.request_timeout;
        self.client_instance_id_timeout(timeout).await
    }

    /// [`Self::client_instance_id`] with a one-shot timeout (Java
    /// `clientInstanceId(Duration)`).
    ///
    /// `timeout` is the GetTelemetrySubscriptions RPC deadline. Cached after
    /// the first successful call; later calls ignore `timeout`.
    pub async fn client_instance_id_timeout(&self, timeout: Duration) -> Result<crate::Uuid> {
        if let Some(id) = *self.inner.shared.client_instance_id.lock() {
            return Ok(crate::Uuid::from_bytes(id));
        }
        let deadline = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        let mut meta = self.inner.shared.meta.lock().await;
        reopen_meta_if_idle(&self.inner.shared, &mut meta, deadline).await?;
        let version = self.inner.shared.telemetry_version.load(Ordering::Relaxed);
        if version < 0 {
            return Err(Error::Unsupported(
                "broker does not support GetTelemetrySubscriptions".into(),
            ));
        }
        let id = crate::admin::fetch_client_instance_id(
            &mut meta,
            version,
            timeout_remaining(deadline)?,
            [0; 16],
        )
        .await?;
        drop(meta);
        *self.inner.shared.client_instance_id.lock() = Some(id);
        Ok(crate::Uuid::from_bytes(id))
    }

    async fn flush_workers(&self, deadline: Instant) -> Result<()> {
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        let workers: Vec<WorkerHandle> = self
            .inner
            .shared
            .nodes
            .lock()
            .values()
            .flatten()
            .flatten()
            .cloned()
            .collect();
        if workers.is_empty() {
            return Ok(());
        }
        let mut rxs = Vec::with_capacity(workers.len());
        for w in &workers {
            let rest = deadline.saturating_duration_since(Instant::now());
            if rest.is_zero() {
                return Err(Error::Timeout);
            }
            let (tx, rx) = oneshot::channel();
            match tokio::time::timeout(rest, w.ctrl.send(Ctrl::Flush(tx))).await {
                Ok(Ok(())) => rxs.push(rx),
                Ok(Err(_)) => return Err(Error::Closed),
                Err(_) => return Err(Error::Timeout),
            }
        }
        for rx in rxs {
            let rest = deadline.saturating_duration_since(Instant::now());
            if rest.is_zero() {
                return Err(Error::Timeout);
            }
            match tokio::time::timeout(rest, rx).await {
                Ok(Ok(result)) => result?,
                Ok(Err(_)) => return Err(Error::Closed),
                Err(_) => return Err(Error::Timeout),
            }
        }
        Ok(())
    }

    /// Java `initTransactions`. [`Self::new`] already runs `InitProducerId`
    /// when [`ProducerConfig::transactional_id`] is set. Safe to call again.
    ///
    /// Missing `transactional.id` is Java `IllegalStateException`
    /// (`Cannot use transactional methods without enabling transactions`).
    #[cfg_attr(feature = "tracing", tracing::instrument(skip(self)))]
    pub async fn init_transactions(&self) -> Result<()> {
        if self.inner.shared.cfg.transactional_id.is_none() {
            return Err(reject_java_no_transaction_manager());
        }
        if self.inner.shared.producer_id.load(Ordering::SeqCst) < 0 {
            return Err(Error::protocol("InitProducerId did not run"));
        }
        Ok(())
    }

    /// Start a transaction. Requires [`ProducerConfig::transactional_id`].
    ///
    /// Missing `transactional.id` is the same Java message as
    /// [`Self::init_transactions`].
    ///
    /// Fails with the remembered error while the producer is fenced (fatal)
    /// or the previous transaction still needs an abort (Java
    /// `maybeFailWithError`): abort first, then begin again. A fenced
    /// producer never recovers; close it and create a replacement with the
    /// same `transactional.id`.
    ///
    /// Exactly-once scope: one transaction atomically commits its produced
    /// records together with the consumed input offsets sent via
    /// [`Self::send_offsets_to_transaction`]. Both land in a single broker
    /// outcome (commit or abort) and can never be split across outcomes.
    /// External side effects (database writes, RPCs, files) are *not* part
    /// of the transaction: this client cannot roll back anything outside the
    /// broker, so perform side effects only after
    /// [`Self::commit_transaction`] succeeds, and design them to tolerate
    /// duplicates when a commit outcome is ambiguous (timeout) and the
    /// application retries.
    #[cfg_attr(feature = "tracing", tracing::instrument(skip(self)))]
    pub async fn begin_transaction(&self) -> Result<()> {
        if self.inner.shared.cfg.transactional_id.is_none() {
            return Err(reject_java_no_transaction_manager());
        }
        self.inner.shared.fail_on_txn_error()?;
        self.inner.shared.in_txn.store(true, Ordering::SeqCst);
        self.inner.shared.txn_partitions.lock().clear();
        self.inner.shared.txn_added.lock().clear();
        Ok(())
    }

    /// Flush, then commit the current transaction (`EndTxn`
    /// [`TransactionResult::Commit`]).
    ///
    /// Fails without sending `EndTxn` when there is no open transaction, when
    /// the producer is fenced, or when the transaction is abort-required
    /// (Java `maybeFailWithError`): a failed commit never invents a partial
    /// outcome, so produced records and consumed offsets stay in one broker
    /// transaction until [`Self::abort_transaction`] runs.
    ///
    /// A transport timeout here is ambiguous: the broker may still have
    /// committed. The transaction stays open and `EndTxn` is idempotent, so
    /// retrying the commit is safe and can never commit the same records and
    /// offsets twice in different outcomes. See [`Self::begin_transaction`]
    /// for the external-side-effect limits this implies.
    #[cfg_attr(feature = "tracing", tracing::instrument(skip(self)))]
    pub async fn commit_transaction(&self) -> Result<()> {
        if self.inner.shared.cfg.transactional_id.is_none() {
            return Err(reject_java_no_transaction_manager());
        }
        self.inner.shared.fail_on_txn_error()?;
        if !self.inner.shared.in_txn.load(Ordering::SeqCst) {
            return Err(Error::protocol("no transaction in progress"));
        }
        self.flush().await?;
        self.end_txn(TransactionResult::Commit.id()).await
    }

    /// Drain in-flight Produce, then abort (`EndTxn`
    /// [`TransactionResult::Abort`]).
    ///
    /// Abort is the recovery path out of every abort-required error, so it is
    /// allowed while abort-required but still refused once the producer is
    /// fenced (Java `beginAbort`). Aborting with no open transaction is a
    /// programming error and fails without sending `EndTxn`.
    ///
    /// After an abortable transactional failure, classic coordinators
    /// (`EndTxn` below v5) re-init with the last producer id and epoch
    /// (KIP-360); the replacement identity always comes from that broker
    /// response, never from a local bump. `EndTxn` v5 already returns the
    /// bumped identity, so no re-init follows. `INVALID_PRODUCER_ID_MAPPING`
    /// on Produce is fatal (pinned Java `maybeTransitionToErrorState`), not
    /// bump-recoverable.
    ///
    /// A Produce that already completed [`Self::send`] with a broker error
    /// does not fail abort: Java still EndTxn-aborts, then optionally re-inits.
    /// [`Self::commit_transaction`] still fails on that error without
    /// sending `EndTxn`.
    #[cfg_attr(feature = "tracing", tracing::instrument(skip(self)))]
    pub async fn abort_transaction(&self) -> Result<()> {
        if self.inner.shared.cfg.transactional_id.is_none() {
            return Err(reject_java_no_transaction_manager());
        }
        self.inner.shared.fail_on_txn_fatal()?;
        if !self.inner.shared.in_txn.load(Ordering::SeqCst) {
            return Err(Error::protocol("no transaction in progress"));
        }
        self.drain_before_abort().await?;
        self.end_txn(TransactionResult::Abort.id()).await?;
        self.inner.shared.clear_txn_abortable();
        if let Err(e) = self.maybe_bump_epoch_after_abort().await {
            // The transaction aborted, but the producer identity cannot be
            // renewed: without a broker-authorized replacement identity the
            // producer must not transact again (Java effectively fences here:
            // the bump `InitProducerId` fails out of `INITIALIZING`).
            self.inner.shared.set_txn_fatal(clone_err(&e));
            return Err(e);
        }
        Ok(())
    }

    /// Wait for in-flight Produce the same way [`Self::flush`] does. Delivery
    /// errors already completed the caller's `send()` and must not block
    /// EndTxn. Closed / timeout still fail so abort does not race inflight.
    async fn drain_before_abort(&self) -> Result<()> {
        match self.flush().await {
            Ok(()) => Ok(()),
            Err(e) if matches!(e, Error::Closed | Error::Timeout) => Err(e),
            Err(_) => Ok(()),
        }
    }

    async fn maybe_bump_epoch_after_abort(&self) -> Result<()> {
        if !self
            .inner
            .shared
            .epoch_bump_required
            .swap(false, Ordering::SeqCst)
        {
            return Ok(());
        }
        bump_producer_epoch(&self.inner.shared).await
    }

    /// Send these offsets to the transaction coordinator (`AddOffsetsToTxn`
    /// then `TxnOffsetCommit`).
    ///
    /// Each item is a [`crate::TopicPartition`] (or anything that converts
    /// to one) and the next fetch offset. For epoch plus a metadata string,
    /// use [`Self::send_offsets_with_metadata`].
    pub async fn send_offsets_to_transaction(
        &self,
        group_id: &str,
        offsets: impl IntoIterator<Item = (impl Into<crate::TopicPartition>, i64)>,
    ) -> Result<()> {
        let items: Vec<(crate::TopicPartition, crate::OffsetAndMetadata)> = offsets
            .into_iter()
            .map(|(tp, o)| (tp.into(), crate::OffsetAndMetadata::new(o)))
            .collect();
        self.send_offsets_with_metadata(group_id, items).await
    }

    /// [`Self::send_offsets_to_transaction`] with leader epoch and metadata.
    pub async fn send_offsets_with_metadata(
        &self,
        group_id: &str,
        offsets: impl IntoIterator<
            Item = (
                impl Into<crate::TopicPartition>,
                impl Into<crate::OffsetAndMetadata>,
            ),
        >,
    ) -> Result<()> {
        let offsets: Vec<(crate::TopicPartition, crate::OffsetAndMetadata)> = offsets
            .into_iter()
            .map(|(tp, md)| (tp.into(), md.into()))
            .collect();
        self.send_offsets_inner(group_id, &TxnOffsetCommitMember::unknown(), offsets)
            .await
    }

    /// [`Self::send_offsets_with_metadata`] using a group's identity.
    ///
    /// Java `sendOffsetsToTransaction` calls `throwIfInvalidGroupMetadata`
    /// (`generationId` greater than 0 with unknown `member.id`).
    /// TxnOffsetCommit v3+ sends `generation.id`, `member.id`, and
    /// `group.instance.id` from [`crate::ConsumerGroupMetadata`].
    /// Brokers below request v3 return [`crate::Error::Unsupported`] when that
    /// identity is set (Java `TxnOffsetCommitRequest.Builder.groupMetadataSet`).
    pub async fn send_offsets_for_group(
        &self,
        group: &crate::ConsumerGroupMetadata,
        offsets: impl IntoIterator<
            Item = (
                impl Into<crate::TopicPartition>,
                impl Into<crate::OffsetAndMetadata>,
            ),
        >,
    ) -> Result<()> {
        reject_java_group_metadata(group)?;
        let offsets: Vec<(crate::TopicPartition, crate::OffsetAndMetadata)> = offsets
            .into_iter()
            .map(|(tp, md)| (tp.into(), md.into()))
            .collect();
        let member = TxnOffsetCommitMember {
            generation_id: group.generation_id,
            member_id: group.member_id.clone(),
            group_instance_id: group.group_instance_id.clone(),
        };
        self.send_offsets_inner(&group.group_id, &member, offsets)
            .await
    }

    async fn send_offsets_inner(
        &self,
        group_id: &str,
        member: &TxnOffsetCommitMember,
        offsets: Vec<(crate::TopicPartition, crate::OffsetAndMetadata)>,
    ) -> Result<()> {
        let Some(tid) = self.inner.shared.cfg.transactional_id.clone() else {
            return Err(reject_java_no_transaction_manager());
        };
        // Java `sendOffsetsToTransaction`: fail while fenced or
        // abort-required, then require an open transaction, so consumed
        // offsets can only join the single outcome of the current broker
        // transaction and never leak into another one.
        self.inner.shared.fail_on_txn_error()?;
        if !self.inner.shared.in_txn.load(Ordering::SeqCst) {
            return Err(Error::protocol("no transaction in progress"));
        }
        let timeout = self.inner.shared.cfg.request_timeout;
        let deadline = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        let pid = self.inner.shared.producer_id.load(Ordering::SeqCst);
        let epoch = self.inner.shared.producer_epoch.load(Ordering::SeqCst);
        let version = self.inner.shared.txn_offset_version;
        // TxnOffsetCommit v5 is transaction V2 (KIP-890 Part 2): the
        // group coordinator also performs AddOffsetsToTxn. Skip that
        // RPC when the broker advertised v5 (Java `isTransactionV2Enabled`).
        let load_topics = async {
            let topics = unique_offset_topics(&offsets).await;
            if topics.len() > 1 {
                let names: Vec<Arc<str>> = topics.iter().copied().map(Arc::<str>::from).collect();
                let requested =
                    refresh_topics_within(&self.inner.shared, &names, timeout_remaining(deadline)?)
                        .await?;
                let known = requested_topic_set(&requested);
                for topic in topics {
                    let n = if known.contains(topic) {
                        partition_count_from_image(&self.inner.shared, topic)?
                    } else if let Some(n) = fresh_partition_count(&self.inner.shared, topic) {
                        n
                    } else {
                        let name = Arc::<str>::from(topic);
                        partitions_for_timeout(
                            &self.inner.shared,
                            &name,
                            timeout_remaining(deadline)?,
                        )
                        .await?
                    };
                    if n <= 0 {
                        return Err(Error::UnknownTopic(topic.to_owned()));
                    }
                }
            } else {
                for topic in topics {
                    let name = Arc::<str>::from(topic);
                    if partitions_for_timeout(
                        &self.inner.shared,
                        &name,
                        timeout_remaining(deadline)?,
                    )
                    .await?
                        <= 0
                    {
                        return Err(Error::UnknownTopic(topic.to_owned()));
                    }
                }
            }
            Ok(())
        };
        if version <= TxnOffsetCommitRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2 {
            // AddOffsetsToTxn uses the transaction coordinator. Topic metadata
            // uses the metadata socket, so both fit in this deadline.
            let added = async {
                let add_offsets_version = self.inner.shared.add_offsets_version;
                let mut attempt = 0u32;
                loop {
                    let body = txn_roundtrip(
                        &self.inner.shared,
                        ADD_OFFSETS_TO_TXN,
                        add_offsets_version,
                        |buf| {
                            encode_add_offsets_to_txn_request(
                                buf,
                                add_offsets_version,
                                &tid,
                                pid,
                                epoch,
                                group_id,
                            )
                        },
                        timeout_remaining(deadline)?,
                        |body| {
                            Box::pin(async move {
                                Ok(decode_add_offsets_to_txn_response(
                                    &mut { body },
                                    add_offsets_version,
                                )?
                                .0)
                            })
                        },
                    )
                    .await?;
                    let (err, ..) =
                        decode_add_offsets_to_txn_response(&mut body.clone(), add_offsets_version)?;
                    if err == 0 {
                        break;
                    }
                    // Java `AddOffsetsToTxnHandler`: retry retriable codes (the
                    // RPC is idempotent), otherwise fence or require an abort.
                    // An exhausted retry budget degrades to abortable: aborting
                    // and retrying the whole transaction is always safe.
                    let can_handle = self.inner.shared.txn_can_handle_abortable();
                    if classify_add_offsets_error(err, can_handle) == TxnErrorDisposition::Retriable
                        && Instant::now() < deadline
                    {
                        attempt += 1;
                        txn_retry_sleep(&self.inner.shared, attempt, deadline).await;
                        if Instant::now() < deadline {
                            continue;
                        }
                    }
                    let e = Error::broker(err, "AddOffsetsToTxn");
                    self.inner.shared.apply_txn_disposition(
                        classify_add_offsets_error(err, can_handle),
                        clone_err(&e),
                    );
                    return Err(e);
                }
                Ok(())
            };
            let (added, loaded) = tokio::join!(added, load_topics);
            added?;
            loaded?;
        } else {
            load_topics.await?;
        }
        let grouped = group_txn_offsets(&offsets, &self.inner.shared.cluster).await;
        let mut attempt = 0u32;
        loop {
            let mut payload = BytesMut::new();
            encode_txn_offset_commit_borrowed_cooperative(
                &mut payload,
                version,
                &tid,
                group_id,
                pid,
                epoch,
                member,
                &grouped,
            )
            .await?;
            let body = group_coord_roundtrip(
                &self.inner.shared,
                group_id,
                TXN_OFFSET_COMMIT,
                version,
                |buf| {
                    buf.extend_from_slice(&payload);
                    Ok(())
                },
                timeout_remaining(deadline)?,
                |body| {
                    Box::pin(async move {
                        decode_txn_offset_commit_response_cooperative(&mut { body }, version).await
                    })
                },
            )
            .await?;
            let err =
                decode_txn_offset_commit_response_cooperative(&mut body.clone(), version).await?;
            if err == 0 {
                break;
            }
            // Java `TxnOffsetCommitHandler`: retry retriable codes, otherwise
            // fence or require an abort (see the `AddOffsetsToTxn` loop above
            // for the exhausted-budget rule).
            if classify_txn_offset_commit_error(err) == TxnErrorDisposition::Retriable
                && Instant::now() < deadline
            {
                attempt += 1;
                txn_retry_sleep(&self.inner.shared, attempt, deadline).await;
                if Instant::now() < deadline {
                    continue;
                }
            }
            let e = Error::broker(err, "TxnOffsetCommit");
            self.inner
                .shared
                .apply_txn_disposition(classify_txn_offset_commit_error(err), clone_err(&e));
            return Err(e);
        }
        Ok(())
    }

    async fn end_txn(&self, committed: bool) -> Result<()> {
        let Some(tid) = self.inner.shared.cfg.transactional_id.clone() else {
            return Err(reject_java_no_transaction_manager());
        };
        let timeout = self.inner.shared.cfg.request_timeout;
        let pid = self.inner.shared.producer_id.load(Ordering::SeqCst);
        let epoch = self.inner.shared.producer_epoch.load(Ordering::SeqCst);
        let end_txn_version = self.inner.shared.end_txn_version;
        let is_abort = !committed;
        let deadline = Instant::now() + timeout;
        let mut attempt = 0u32;
        let (new_pid, new_epoch) = loop {
            // A transport error here is ambiguous (the broker may have
            // applied `EndTxn` anyway). It sets no sticky state: the
            // transaction stays open and the caller retries the same
            // idempotent `EndTxn`, which can never split one transaction
            // into two outcomes.
            let body = txn_roundtrip(
                &self.inner.shared,
                END_TXN,
                end_txn_version,
                |buf| encode_end_txn_request(buf, end_txn_version, &tid, pid, epoch, committed),
                timeout_remaining(deadline)?,
                |body| {
                    Box::pin(async move {
                        Ok(decode_end_txn_response(&mut { body }, end_txn_version)?.0)
                    })
                },
            )
            .await?;
            let (err, new_pid, new_epoch, ..) =
                decode_end_txn_response(&mut body.clone(), end_txn_version)?;
            if err == 0 {
                break (new_pid, new_epoch);
            }
            // Java `EndTxnHandler`: retry retriable codes (an `EndTxn`
            // commit is idempotent), otherwise fence or require an abort
            // (see the `AddOffsetsToTxn` loop for the exhausted-budget rule).
            let can_handle = self.inner.shared.txn_can_handle_abortable();
            if classify_end_txn_error(err, is_abort, can_handle) == TxnErrorDisposition::Retriable
                && Instant::now() < deadline
            {
                attempt += 1;
                txn_retry_sleep(&self.inner.shared, attempt, deadline).await;
                if Instant::now() < deadline {
                    continue;
                }
            }
            let e = Error::broker(err, "EndTxn");
            self.inner.shared.apply_txn_disposition(
                classify_end_txn_error(err, is_abort, can_handle),
                clone_err(&e),
            );
            return Err(e);
        };
        self.inner
            .shared
            .apply_end_txn_identity(end_txn_version, new_pid, new_epoch);
        self.inner.shared.in_txn.store(false, Ordering::SeqCst);
        self.inner.shared.txn_partitions.lock().clear();
        self.inner.shared.txn_added.lock().clear();
        Ok(())
    }

    /// Attempt to drain queued work and report recorded worker errors.
    ///
    /// A retiring worker can leave a retry outside the flush barrier, and some
    /// delivery timeouts are not recorded for `flush`. Use [`Self::send`] for
    /// an individual delivery result. With `acks=0`, completion is a local
    /// write, not a broker acknowledgement. A successful [`Self::try_send`]
    /// only means queued.
    pub async fn flush(&self) -> Result<()> {
        self.flush_until(Instant::now() + self.inner.shared.cfg.request_timeout)
            .await
    }

    /// [`Self::flush`] with a caller-chosen deadline (Java `flush` + timeout).
    pub async fn flush_timeout(&self, timeout: Duration) -> Result<()> {
        self.flush_until(Instant::now() + timeout).await
    }

    async fn flush_until(&self, deadline: Instant) -> Result<()> {
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            self.flush_workers(deadline).await?;
            if self.inner.shared.retries_out.load(Ordering::SeqCst) == 0 {
                self.flush_workers(deadline).await?;
                if self.inner.shared.retries_out.load(Ordering::SeqCst) == 0 {
                    return Ok(());
                }
            }
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let notified = self.inner.shared.cache_nudge.notified();
            tokio::pin!(notified);
            let rest = deadline.saturating_duration_since(Instant::now());
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(rest.min(Duration::from_millis(5))) => {}
            }
        }
    }

    /// Flush, then stop workers. Further sends on **any** clone return [`Error::Closed`].
    ///
    /// Returns the initial flush result after attempting worker shutdown.
    /// Errors already consumed by an earlier flush and errors arising only
    /// during shutdown are not returned. A successful close does not establish
    /// delivery of every record; see [`Self::flush`].
    ///
    /// Prefer an explicit `close` over dropping the last handle: drop alone does
    /// not wait for in-flight produce outcomes (see the guide cancellation table).
    pub async fn close(self) -> Result<()> {
        let timeout = self
            .inner
            .shared
            .cfg
            .delivery_timeout
            .max(self.inner.shared.cfg.request_timeout);
        let deadline = Instant::now() + timeout;
        let flush = self.flush_until(deadline).await;
        self.shutdown_workers(Some(deadline)).await;
        self.inner.shared.interceptors.close();
        // The metadata socket drops with this handle. Yield so the broker
        // observes that close before the result returns.
        drop(self);
        crate::net::settle_closed_socket().await;
        flush
    }

    /// Flush for up to `timeout`, then stop workers (Java `close(Duration)`).
    ///
    /// Returns the initial flush result after attempting worker shutdown.
    /// Errors already consumed by an earlier flush and errors arising only
    /// during shutdown are not returned. A successful close does not establish
    /// delivery of every record; see [`Self::flush`]. A synchronous interceptor
    /// callback can delay shutdown beyond the deadline.
    pub async fn close_timeout(self, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        let flush = self.flush_until(deadline).await;
        self.shutdown_workers(Some(deadline)).await;
        self.inner.shared.interceptors.close();
        // The metadata socket drops with this handle. Yield so the broker
        // observes that close before the result returns.
        drop(self);
        crate::net::settle_closed_socket().await;
        flush
    }

    /// Abort `send_all` metadata refreshes and wait until they leave the runtime.
    ///
    /// Abort only schedules cancellation. On a current-thread runtime a refresh
    /// blocked in a broker read stays alive until this caller yields. Broker
    /// waits stop at `deadline`. A few extra turns let a task already at an
    /// await notice the abort.
    async fn finish_metadata_refreshes(&self, deadline: Option<Instant>) {
        let tasks = std::mem::take(&mut *self.inner.shared.metadata_refreshes.lock());
        let live = &self.inner.shared.live_metadata_refreshes;
        if tasks.is_empty() && live.load(Ordering::SeqCst) == 0 {
            return;
        }
        for task in &tasks {
            task.abort();
        }
        let mut extra = 0u32;
        while live.load(Ordering::SeqCst) > 0 {
            let open = deadline.is_none_or(|deadline| Instant::now() < deadline);
            if !open {
                if extra >= 8 {
                    break;
                }
                extra = extra.saturating_add(1);
            }
            tokio::task::yield_now().await;
        }
        // The aborted refresh marks the socket closed when its task is polled.
        // The idle watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    async fn shutdown_workers(&self, deadline: Option<Instant>) {
        // Refuse new enqueue before workers drain so clones observe Closed.
        self.inner.shared.closed.store(true, Ordering::SeqCst);
        self.inner.shared.buffer_nudge.notify_waiters();
        self.inner.shared.cache_nudge.notify_waiters();
        // A send_all refresh keeps the metadata socket. Abort it before the
        // control tasks so shutdown does not return while that read is open.
        self.finish_metadata_refreshes(deadline).await;

        let workers: Vec<WorkerHandle> = self
            .inner
            .shared
            .nodes
            .lock()
            .values()
            .flatten()
            .flatten()
            .cloned()
            .collect();
        let mut rxs = Vec::with_capacity(workers.len());
        for w in &workers {
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                break;
            }
            let (tx, rx) = oneshot::channel();
            let send = w.ctrl.send(Ctrl::Close(tx));
            let sent = if let Some(deadline) = deadline {
                let rest = deadline.saturating_duration_since(Instant::now());
                if rest.is_zero() {
                    break;
                }
                tokio::time::timeout(rest, send).await.ok()
            } else {
                Some(send.await)
            };
            if sent.is_some() {
                rxs.push(rx);
            }
        }

        for rx in rxs {
            if let Some(deadline) = deadline {
                let rest = deadline.saturating_duration_since(Instant::now());
                if rest.is_zero() {
                    break;
                }
                drop(tokio::time::timeout(rest, rx).await);
            } else {
                drop(rx.await);
            }
        }

        let control_tasks = {
            let mut tasks = Vec::new();
            if let Some(task) = self.inner.shared.meta_task.lock().take() {
                tasks.push(task);
            }
            if let Some(task) = self.inner.shared.connect_task.lock().take() {
                tasks.push(task);
            }
            if let Some(task) = self.inner.shared.retry_task.lock().take() {
                tasks.push(task);
            }
            tasks
        };
        abort_and_wait(control_tasks.iter().map(Arc::as_ref), deadline).await;
        // Connect can publish a worker until it has actually stopped. Snapshot
        // after that so a handle inserted during shutdown is aborted too.
        let published: Vec<WorkerHandle> = self
            .inner
            .shared
            .nodes
            .lock()
            .values()
            .flatten()
            .flatten()
            .cloned()
            .collect();
        self.inner.shared.nodes.lock().clear();
        self.inner.shared.fast.write().clear();
        let reconnect_tasks = std::mem::take(&mut *self.inner.shared.reconnect_tasks.lock());
        abort_and_wait(
            reconnect_tasks
                .iter()
                .map(Arc::as_ref)
                .chain(published.iter().map(|w| w.task.handle.as_ref())),
            deadline,
        )
        .await;
        let mut extra = 0u32;
        while self.inner.shared.live_workers.load(Ordering::SeqCst) > 0 {
            let open = deadline.is_none_or(|deadline| Instant::now() < deadline);
            if !open {
                if extra >= 8 {
                    break;
                }
                extra = extra.saturating_add(1);
            }
            tokio::task::yield_now().await;
        }
        self.inner.shared.clear_sticky();
    }

    /// Partition metadata for `topic` (Java `partitionsFor`: leader, replicas, ISR, offline replicas, leader epoch).
    ///
    /// Waits up to [`ProducerConfig::request_timeout`]. For a one-shot
    /// timeout, use [`Self::partitions_for_timeout`].
    pub async fn partitions_for(
        &self,
        topic: impl Into<String>,
    ) -> Result<Vec<crate::PartitionInfo>> {
        let timeout = self.inner.shared.cfg.request_timeout;
        self.partitions_for_timeout(topic, timeout).await
    }

    /// [`Self::partitions_for`] with a one-shot timeout (Java `partitionsFor(String, Duration)`).
    pub async fn partitions_for_timeout(
        &self,
        topic: impl Into<String>,
        timeout: Duration,
    ) -> Result<Vec<crate::PartitionInfo>> {
        let topic = topic.into();
        let deadline = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        let mut conn = self.inner.shared.meta.lock().await;
        reopen_meta_if_idle(&self.inner.shared, &mut conn, deadline).await?;
        let version = self.inner.shared.metadata_version.load(Ordering::Relaxed);
        let allow = self.inner.shared.cfg.allow_auto_topic_creation;
        let body = conn
            .roundtrip(
                METADATA,
                version,
                |buf| {
                    encode_metadata_request(buf, version, Some(std::slice::from_ref(&topic)), allow)
                },
                timeout_remaining(deadline)?,
            )
            .await?;
        drop(conn);
        let mut body = body;
        decode_shared_metadata(&self.inner.shared, &mut body, version).await?;
        let mut snap = MetadataResponse::blank();
        snap.topics = crate::consumer::snapshot_named_topics(
            &self.inner.shared.metadata_image,
            topic.as_str(),
        )
        .await;
        let infos =
            crate::consumer::partition_infos_from_cooperative(&snap, Some(topic.as_str())).await?;
        if infos.is_empty() {
            return Err(Error::UnknownTopic(topic));
        }
        Ok(infos)
    }
}

fn pick(
    versions: &HashMap<i16, ApiVersion>,
    api_key: i16,
    client_min: i16,
    client_max: i16,
) -> Option<i16> {
    versions
        .get(&api_key)
        .and_then(|v| pick_version(v.min_version, v.max_version, client_min, client_max))
}

#[cfg(test)]
fn known_api_versions(keys: &[ApiVersion]) -> ApiVersionsResponse {
    ApiVersionsResponse {
        error_code: 0,
        api_keys: keys.to_vec(),
        throttle_time_ms: 0,
        supported_features: Vec::new(),
        finalized_features_epoch: None,
        finalized_features: Vec::new(),
        zk_migration_ready: false,
    }
}

fn configure_produce_conn(
    conn: &mut BrokerConn,
    versions_resp: &ApiVersionsResponse,
    cfg: &ProducerConfig,
    transaction_v2: bool,
) {
    // Topic identity requires Metadata10+, and transactionV1 must retain the
    // v11 ceiling: v12/13 imply transactionV2 on the partition leader.
    // A supported EndTxn range alone does not enable the finalized feature.
    let mut produce_max = if versions_resp
        .api_version(METADATA)
        .is_some_and(|v| v.max_version >= 10)
    {
        13
    } else {
        12
    };
    if cfg.transactional_id.is_some()
        && (!transaction_v2
            || versions_resp
                .api_version(END_TXN)
                .is_none_or(|v| v.max_version < 5))
    {
        produce_max = ProduceRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2;
    }
    if let Some(pv) = versions_resp
        .api_version(PRODUCE)
        .and_then(|v| pick_version(v.min_version, v.max_version, 3, produce_max))
    {
        conn.set_produce_version(pv);
    }
    crate::protocol::sasl::apply_api_keys(conn, &versions_resp.api_keys);
}

/// Replace a closed or idle metadata socket before the next RPC.
///
/// Each replacement negotiates its own API ranges. `deadline` bounds the
/// connect, negotiation and SASL steps.
async fn reopen_meta_if_idle(
    shared: &Shared,
    conn: &mut BrokerConn,
    deadline: Instant,
) -> Result<()> {
    if !conn.idle_expired(shared.cfg.connections_max_idle) {
        return Ok(());
    }
    let addr = conn.addr().to_string();
    retire_produce_conn(conn).await;
    let (mut replacement, versions) = open_idle_replacement(
        &addr,
        &shared.cfg,
        &shared.api_keys,
        shared.transaction_v2,
        deadline,
    )
    .await?;
    let Some(metadata_version) = versions
        .api_version(METADATA)
        .and_then(|v| pick_version(v.min_version, v.max_version, 0, 13))
    else {
        retire_produce_conn(&mut replacement).await;
        return Err(Error::Unsupported(
            "broker does not support Metadata".into(),
        ));
    };
    shared
        .metadata_version
        .store(metadata_version, Ordering::Relaxed);
    let telemetry_version = versions
        .api_version(GET_TELEMETRY_SUBSCRIPTIONS)
        .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0))
        .unwrap_or(-1);
    shared
        .telemetry_version
        .store(telemetry_version, Ordering::Relaxed);
    *conn = replacement;
    Ok(())
}

async fn open_idle_replacement(
    addr: &str,
    cfg: &ProducerConfig,
    _keys: &[ApiVersion],
    transaction_v2: bool,
    deadline: Instant,
) -> Result<(BrokerConn, ApiVersionsResponse)> {
    let opened = async {
        let remaining = timeout_remaining(deadline)?;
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
        let remaining = timeout_remaining(deadline)?;
        let versions_resp = tokio::time::timeout(
            remaining,
            crate::protocol::api::negotiate_api_versions(&mut conn, remaining),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        configure_produce_conn(&mut conn, &versions_resp, cfg, transaction_v2);
        let remaining = timeout_remaining(deadline)?;
        tokio::time::timeout(
            remaining,
            crate::protocol::sasl::authenticate(
                &mut conn,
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
        Ok((conn, versions_resp))
    }
    .await;
    // A failed replacement drops its socket in this call. Yield so the broker
    // observes that close before the error returns.
    if opened.is_err() {
        crate::net::settle_closed_socket().await;
    }
    opened
}

async fn open_conn_with_known_versions(
    addr: &str,
    cfg: &ProducerConfig,
    transaction_v2: bool,
    _keys: &[ApiVersion],
) -> Result<(BrokerConn, ApiVersionsResponse)> {
    // A broker can be upgraded or replaced at the same address. Cached API
    // ranges describe the old connection and cannot qualify this new socket.
    open_conn_with_versions(addr, cfg, transaction_v2).await
}

async fn open_produce_socket(shared: &Shared, addr: &str) -> Result<BrokerConn> {
    let (conn, versions) =
        open_conn_with_versions(addr, &shared.cfg, shared.transaction_v2).await?;
    let _stored = shared
        .produce_keys
        .lock()
        .insert(addr.to_string(), versions.api_keys);
    Ok(conn)
}

async fn open_conn_with_versions(
    addr: &str,
    cfg: &ProducerConfig,
    transaction_v2: bool,
) -> Result<(BrokerConn, ApiVersionsResponse)> {
    let opened = async {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        let remaining = timeout_remaining(deadline)?;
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
        let remaining = timeout_remaining(deadline)?;
        let versions_resp = tokio::time::timeout(
            remaining,
            crate::protocol::api::negotiate_api_versions(&mut conn, remaining),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        configure_produce_conn(&mut conn, &versions_resp, cfg, transaction_v2);
        let remaining = timeout_remaining(deadline)?;
        tokio::time::timeout(
            remaining,
            crate::protocol::sasl::authenticate(
                &mut conn,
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

async fn discover_typed_coord(
    cfg: &ProducerConfig,
    key: &str,
    key_type: i8,
    version: i16,
    deadline: Instant,
    known: Option<&RediscoverProducer<'_>>,
) -> Result<CoordinatorConnection> {
    let discovered = async {
        let mut attempt = 0u32;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let result =
                discover_typed_coord_once(cfg, key, key_type, version, deadline, known).await;
            match result {
                Err(error)
                    if error
                        .broker_code()
                        .is_some_and(error::coordinator_retriable) =>
                {
                    crate::config::sleep_retry_backoff(
                        cfg.retry_backoff.max(Duration::from_millis(1)),
                        cfg.retry_backoff_max.max(Duration::from_millis(1)),
                        attempt,
                        deadline,
                    )
                    .await;
                    attempt = attempt.saturating_add(1);
                }
                result => return result,
            }
        }
    }
    .await;
    crate::net::settle_closed_socket().await;
    discovered
}

async fn discover_typed_coord_once(
    cfg: &ProducerConfig,
    key: &str,
    key_type: i8,
    version: i16,
    deadline: Instant,
    known: Option<&RediscoverProducer<'_>>,
) -> Result<CoordinatorConnection> {
    if cfg.bootstrap.len() > 1 {
        return discover_typed_coord_raced(cfg, key, key_type, version, deadline, known).await;
    }
    let mut last = Error::protocol("find coordinator failed");
    for addr in &cfg.bootstrap {
        let bounded = bounded_producer_config(cfg, deadline)?;
        let (hop, hop_versions) = match open_conn_with_versions(addr, &bounded, false).await {
            Ok(c) => c,
            Err(e) => {
                last = e;
                continue;
            }
        };
        match find_producer_coordinator(
            cfg,
            hop,
            hop_versions,
            key,
            key_type,
            version,
            deadline,
            None,
            None,
        )
        .await
        {
            HopFind::Found(found) => return Ok(*found),
            HopFind::Continue(error) => last = error,
            HopFind::Stop(error) => return Err(error),
        }
    }
    Err(last)
}

type ProducerHandshake = (BrokerConn, ApiVersionsResponse);

enum HopFind {
    Found(Box<CoordinatorConnection>),
    Continue(Error),
    Stop(Error),
}

enum ProducerCoordAsk {
    Found(Box<CoordinatorConnection>),
    Fatal(Error),
    Retry(Error),
}

async fn discover_typed_coord_raced(
    cfg: &ProducerConfig,
    key: &str,
    key_type: i8,
    version: i16,
    deadline: Instant,
    known: Option<&RediscoverProducer<'_>>,
) -> Result<CoordinatorConnection> {
    let mut inflight = tokio::task::JoinSet::<(usize, Result<ProducerHandshake>)>::new();
    for (index, addr) in cfg.bootstrap.iter().enumerate() {
        let cfg_task = cfg.clone();
        let addr_task = addr.clone();
        let known_keys =
            known.and_then(|known| keys_for_rediscover(known, cfg, addr).map(|keys| keys.to_vec()));
        let _ = inflight.spawn(async move {
            let result = match bounded_producer_config(&cfg_task, deadline) {
                Ok(bounded) => match known_keys.as_deref() {
                    Some(keys) if !keys.is_empty() => {
                        open_conn_with_known_versions(&addr_task, &bounded, false, keys).await
                    }
                    _ => open_conn_with_versions(&addr_task, &bounded, false).await,
                },
                Err(error) => Err(error),
            };
            (index, result)
        });
    }
    let mut ready: Vec<Option<Result<ProducerHandshake>>> = Vec::new();
    ready.resize_with(inflight.len(), || None);
    let mut last = Error::protocol("find coordinator failed");
    while !inflight.is_empty() {
        if Instant::now() >= deadline {
            retire_ready_handshakes(&mut ready).await;
            Producer::finish_aborted_coord_handshakes(inflight).await;
            return Err(Error::Timeout);
        }
        let rest = timeout_remaining(deadline).unwrap_or(Duration::ZERO);
        let joined = tokio::select! {
            joined = inflight.join_next() => joined,
            () = tokio::time::sleep(rest) => {
                retire_ready_handshakes(&mut ready).await;
                Producer::finish_aborted_coord_handshakes(inflight).await;
                return Err(Error::Timeout);
            }
        };
        let Some(Ok((index, result))) = joined else {
            break;
        };
        if let Some(slot) = ready.get_mut(index) {
            *slot = Some(result);
        }
        // Handshakes that finish together are gathered so an earlier
        // terminal FindCoordinator error is seen before a later broker
        // is asked. A handshake that is still running does not block a
        // later broker that is already up.
        let gather = timeout_remaining(deadline)
            .unwrap_or(Duration::ZERO)
            .min(Duration::from_millis(5));
        let gather_done = tokio::time::sleep(gather);
        tokio::pin!(gather_done);
        loop {
            tokio::select! {
                biased;
                joined = inflight.join_next(), if !inflight.is_empty() => {
                    if let Some(Ok((index, result))) = joined {
                        if let Some(slot) = ready.get_mut(index) {
                            *slot = Some(result);
                        }
                    }
                }
                () = &mut gather_done => break,
            }
        }
        let mut cursor = 0usize;
        while cursor < ready.len() {
            match ready.get(cursor).and_then(|slot| slot.as_ref()) {
                None => {
                    let later =
                        ready
                            .iter()
                            .enumerate()
                            .skip(cursor + 1)
                            .find_map(|(index, slot)| match slot {
                                Some(Ok(_)) => Some(index),
                                _ => None,
                            });
                    let Some(index) = later else {
                        break;
                    };
                    match ask_ready_producer_coordinator(
                        cfg, key, key_type, version, deadline, &mut ready, index, known,
                    )
                    .await
                    {
                        ProducerCoordAsk::Found(found) => {
                            retire_ready_handshakes(&mut ready).await;
                            Producer::finish_aborted_coord_handshakes(inflight).await;
                            return Ok(*found);
                        }
                        ProducerCoordAsk::Fatal(error) => {
                            retire_ready_handshakes(&mut ready).await;
                            Producer::finish_aborted_coord_handshakes(inflight).await;
                            return Err(error);
                        }
                        ProducerCoordAsk::Retry(error) => last = error,
                    }
                    break;
                }
                Some(_) => {
                    match ask_ready_producer_coordinator(
                        cfg, key, key_type, version, deadline, &mut ready, cursor, known,
                    )
                    .await
                    {
                        ProducerCoordAsk::Found(found) => {
                            retire_ready_handshakes(&mut ready).await;
                            Producer::finish_aborted_coord_handshakes(inflight).await;
                            return Ok(*found);
                        }
                        ProducerCoordAsk::Fatal(error) => {
                            retire_ready_handshakes(&mut ready).await;
                            Producer::finish_aborted_coord_handshakes(inflight).await;
                            return Err(error);
                        }
                        ProducerCoordAsk::Retry(error) => {
                            last = error;
                            cursor = cursor.saturating_add(1);
                        }
                    }
                }
            }
        }
    }
    retire_ready_handshakes(&mut ready).await;
    Producer::finish_aborted_coord_handshakes(inflight).await;
    if Instant::now() >= deadline {
        return Err(Error::Timeout);
    }
    Err(last)
}

#[expect(
    clippy::too_many_arguments,
    reason = "a rediscovery can reuse versions already learned for each bootstrap"
)]
async fn ask_ready_producer_coordinator(
    cfg: &ProducerConfig,
    key: &str,
    key_type: i8,
    version: i16,
    deadline: Instant,
    ready: &mut [Option<Result<ProducerHandshake>>],
    index: usize,
    known: Option<&RediscoverProducer<'_>>,
) -> ProducerCoordAsk {
    let Some(slot) = ready.get_mut(index).and_then(Option::take) else {
        return ProducerCoordAsk::Retry(Error::protocol("missing coordinator handshake"));
    };
    let (hop, versions) = match slot {
        Ok(handshake) => handshake,
        Err(error) => return ProducerCoordAsk::Retry(error),
    };
    match find_producer_coordinator(
        cfg,
        hop,
        versions,
        key,
        key_type,
        version,
        deadline,
        Some(ready),
        known,
    )
    .await
    {
        HopFind::Found(found) => ProducerCoordAsk::Found(found),
        HopFind::Stop(error) => ProducerCoordAsk::Fatal(error),
        HopFind::Continue(error) => ProducerCoordAsk::Retry(error),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "coordinator lookup can reuse a bootstrap handshake that is already open"
)]
async fn find_producer_coordinator(
    cfg: &ProducerConfig,
    mut hop: BrokerConn,
    hop_versions: ApiVersionsResponse,
    key: &str,
    key_type: i8,
    _version: i16,
    deadline: Instant,
    ready: Option<&mut [Option<Result<ProducerHandshake>>]>,
    known: Option<&RediscoverProducer<'_>>,
) -> HopFind {
    let rest = match timeout_remaining(deadline) {
        Ok(rest) => rest,
        Err(error) => {
            retire_owned_conn(hop).await;
            return HopFind::Stop(error);
        }
    };
    let version = match find_version_for_peer(&hop_versions) {
        Ok(version) => version,
        Err(error) => {
            retire_owned_conn(hop).await;
            return HopFind::Stop(error);
        }
    };
    let body = match hop
        .roundtrip(
            FIND_COORDINATOR,
            version,
            |buf| encode_find_coordinator_request_typed(buf, version, key, key_type),
            rest,
        )
        .await
    {
        Ok(body) => body,
        Err(error) => {
            retire_owned_conn(hop).await;
            return HopFind::Continue(error);
        }
    };
    let (err, _node, host, port) =
        match decode_find_coordinator_response(&mut body.clone(), version) {
            Ok(decoded) => decoded,
            Err(error) => {
                retire_owned_conn(hop).await;
                return HopFind::Stop(error);
            }
        };
    if err != 0 {
        let error = Error::broker(err, "FindCoordinator");
        retire_owned_conn(hop).await;
        if error::coordinator_retriable(err) {
            return HopFind::Continue(error);
        }
        return HopFind::Stop(error);
    }
    let coord_addr = crate::net::format_address(&host, port);
    if coord_addr == hop.addr() {
        return HopFind::Found(Box::new(coordinator_connection(hop, &hop_versions)));
    }
    if let Some(ready) = ready {
        if let Some((conn, versions)) = take_ready_producer_handshake(ready, &coord_addr) {
            retire_owned_conn(hop).await;
            return HopFind::Found(Box::new(coordinator_connection(conn, &versions)));
        }
    }
    let bounded = match bounded_producer_config(cfg, deadline) {
        Ok(bounded) => bounded,
        Err(error) => {
            retire_owned_conn(hop).await;
            return HopFind::Stop(error);
        }
    };
    let opened =
        if let Some(keys) = known.and_then(|known| keys_for_rediscover(known, cfg, &coord_addr)) {
            open_conn_with_known_versions(&coord_addr, &bounded, false, keys).await
        } else {
            open_conn_with_versions(&coord_addr, &bounded, false).await
        };
    retire_owned_conn(hop).await;
    match opened {
        Ok((conn, versions)) => HopFind::Found(Box::new(coordinator_connection(conn, &versions))),
        Err(error) => HopFind::Stop(error),
    }
}

/// Take a bootstrap handshake whose address is already the coordinator.
fn take_ready_producer_handshake(
    ready: &mut [Option<Result<ProducerHandshake>>],
    addr: &str,
) -> Option<ProducerHandshake> {
    let index = ready.iter().position(|slot| {
        slot.as_ref()
            .and_then(|result| result.as_ref().ok())
            .is_some_and(|(conn, _)| conn.addr() == addr)
    })?;
    ready.get_mut(index)?.take()?.ok()
}

async fn open_producer_peer(
    addr: &str,
    cfg: &ProducerConfig,
    keys: &[ApiVersion],
) -> Result<(BrokerConn, ApiVersionsResponse)> {
    if keys.is_empty() {
        open_conn_with_versions(addr, cfg, false).await
    } else {
        open_conn_with_known_versions(addr, cfg, false, keys).await
    }
}

struct RediscoverProducer<'a> {
    previous: &'a str,
    previous_keys: &'a [ApiVersion],
    bootstrap_keys: &'a [ApiVersion],
    /// Versions already learned for other broker addresses.
    known_by_addr: &'a HashMap<String, Vec<ApiVersion>>,
}

async fn open_recorded_peer(
    addr: &str,
    cfg: &ProducerConfig,
    known: &HashMap<String, Vec<ApiVersion>>,
    bootstrap_keys: &[ApiVersion],
) -> Result<(BrokerConn, ApiVersionsResponse)> {
    if let Some(keys) = known.get(addr).filter(|keys| !keys.is_empty()) {
        return open_conn_with_known_versions(addr, cfg, false, keys).await;
    }
    if cfg
        .bootstrap
        .first()
        .is_some_and(|bootstrap| bootstrap == addr)
        && !bootstrap_keys.is_empty()
    {
        return open_conn_with_known_versions(addr, cfg, false, bootstrap_keys).await;
    }
    open_conn_with_versions(addr, cfg, false).await
}

/// Versions already learned for `addr` during this producer session.
fn keys_for_rediscover<'a>(
    known: &'a RediscoverProducer<'a>,
    cfg: &ProducerConfig,
    addr: &str,
) -> Option<&'a [ApiVersion]> {
    if addr == known.previous && !known.previous_keys.is_empty() {
        return Some(known.previous_keys);
    }
    if let Some(keys) = known
        .known_by_addr
        .get(addr)
        .filter(|keys| !keys.is_empty())
    {
        return Some(keys.as_slice());
    }
    if cfg
        .bootstrap
        .first()
        .is_some_and(|bootstrap| bootstrap == addr)
        && !known.bootstrap_keys.is_empty()
    {
        return Some(known.bootstrap_keys);
    }
    None
}

async fn rediscover_producer_coordinator(
    cfg: &ProducerConfig,
    key: &str,
    key_type: i8,
    version: i16,
    known: RediscoverProducer<'_>,
    deadline: Instant,
) -> Result<CoordinatorConnection> {
    if cfg.bootstrap.len() != 1 {
        return discover_typed_coord_raced(cfg, key, key_type, version, deadline, Some(&known))
            .await;
    }
    let bounded = bounded_producer_config(cfg, deadline)?;
    // The lookup and the previous coordinator are dialed together. A lookup
    // error has to finish that dial before this returns.
    let discovered = async {
        let speculative = open_producer_peer(known.previous, &bounded, known.previous_keys);
        let located = locate_producer_coordinator(cfg, key, key_type, version, &known, deadline);
        tokio::pin!(speculative);
        tokio::pin!(located);
        let addr = tokio::select! {
            biased;
            addr = &mut located => addr?,
            opened = &mut speculative => {
                let addr = located.await?;
                if addr == known.previous {
                    let (conn, versions) = opened?;
                    return Ok(coordinator_connection(conn, &versions));
                }
                let recorded = open_recorded_peer(
                    &addr,
                    &bounded,
                    known.known_by_addr,
                    known.bootstrap_keys,
                )
                .await;
                if let Ok((conn, _)) = opened {
                    retire_owned_conn(conn).await;
                }
                let (conn, versions) = recorded?;
                return Ok(coordinator_connection(conn, &versions));
            }
        };
        if addr == known.previous {
            let (conn, versions) = speculative.await?;
            return Ok(coordinator_connection(conn, &versions));
        }
        let (conn, versions) =
            open_recorded_peer(&addr, &bounded, known.known_by_addr, known.bootstrap_keys).await?;
        Ok(coordinator_connection(conn, &versions))
    }
    .await;
    crate::net::settle_closed_socket().await;
    discovered
}

async fn locate_producer_coordinator(
    cfg: &ProducerConfig,
    key: &str,
    key_type: i8,
    _version: i16,
    known: &RediscoverProducer<'_>,
    deadline: Instant,
) -> Result<String> {
    let Some(addr) = cfg.bootstrap.first() else {
        return Err(Error::protocol("find coordinator failed"));
    };
    let bounded = bounded_producer_config(cfg, deadline)?;
    let keys = if addr == known.previous {
        known.previous_keys
    } else {
        known.bootstrap_keys
    };
    let (mut hop, versions) = open_producer_peer(addr, &bounded, keys).await?;
    let version = match find_version_for_peer(&versions) {
        Ok(version) => version,
        Err(error) => {
            retire_owned_conn(hop).await;
            return Err(error);
        }
    };
    let body = hop
        .roundtrip(
            FIND_COORDINATOR,
            version,
            |buf| encode_find_coordinator_request_typed(buf, version, key, key_type),
            timeout_remaining(deadline)?,
        )
        .await?;
    let (err, _node, host, port) = decode_find_coordinator_response(&mut body.clone(), version)?;
    if err != 0 {
        let error = Err(Error::broker(err, "FindCoordinator"));
        retire_owned_conn(hop).await;
        return error;
    }
    let address = crate::net::format_address(&host, port);
    retire_owned_conn(hop).await;
    Ok(address)
}

fn coordinator_connection(
    conn: BrokerConn,
    versions: &ApiVersionsResponse,
) -> CoordinatorConnection {
    let init_producer_id_version = versions
        .api_version(INIT_PRODUCER_ID)
        .and_then(|v| pick_version(v.min_version, v.max_version, 0, 6));
    CoordinatorConnection {
        conn,
        init_producer_id_version,
        keys: versions.api_keys.clone(),
    }
}

fn require_coord_version(coord: &CoordinatorConnection, api_key: i16, version: i16) -> Result<()> {
    if coord.keys.iter().any(|api| {
        api.api_key == api_key && api.min_version <= version && version <= api.max_version
    }) {
        Ok(())
    } else {
        Err(Error::Unsupported(format!(
            "coordinator does not support API {api_key} version {version}"
        )))
    }
}

fn required_find_coordinator(version: Option<i16>) -> Result<i16> {
    version.filter(|version| *version >= 1).ok_or_else(|| {
        Error::Unsupported("transaction discovery requires FindCoordinator v1-6".into())
    })
}

fn find_version_for_peer(versions: &ApiVersionsResponse) -> Result<i16> {
    required_find_coordinator(
        versions
            .api_version(FIND_COORDINATOR)
            .and_then(|api| pick_version(api.min_version, api.max_version, 0, 6)),
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "InitProducerId carries the startup deadline and the learned bootstrap versions"
)]
async fn init_producer_id_roundtrip(
    cfg: &ProducerConfig,
    txn: &mut Option<CoordinatorConnection>,
    mut meta: Option<&mut BrokerConn>,
    version: i16,
    find_coord_version: Option<i16>,
    identity: (i64, i16),
    bootstrap_keys: &[ApiVersion],
    known_by_addr: &HashMap<String, Vec<ApiVersion>>,
    deadline: Instant,
) -> Result<(Bytes, i16)> {
    let txn_id = cfg.transactional_id.clone();
    let txn_timeout_ms = i32::try_from(cfg.transaction_timeout.as_millis())
        .unwrap_or(i32::MAX)
        .max(0);
    let (producer_id, producer_epoch) = identity;
    let mut attempt = 0u32;
    let mut rediscover = false;
    let mut transport_retry_used = false;
    loop {
        if txn_id.is_some() && txn.as_ref().is_none_or(|coord| coord.conn.is_closed()) {
            rediscover = true;
        }
        if rediscover {
            let tid = txn_id
                .as_deref()
                .ok_or_else(|| Error::protocol("no transactional id"))?;
            let find_version = required_find_coordinator(find_coord_version)?;
            let previous_addr = txn.as_ref().map(|coord| coord.conn.addr().to_string());
            let previous_keys = txn
                .as_ref()
                .map(|coord| coord.keys.clone())
                .unwrap_or_default();
            let new = if let Some(previous) = previous_addr.as_deref() {
                rediscover_producer_coordinator(
                    cfg,
                    tid,
                    COORDINATOR_TRANSACTION,
                    find_version,
                    RediscoverProducer {
                        previous,
                        previous_keys: &previous_keys,
                        bootstrap_keys,
                        known_by_addr,
                    },
                    deadline,
                )
                .await?
            } else {
                discover_within(cfg, tid, COORDINATOR_TRANSACTION, find_version, deadline).await?
            };
            if let Some(previous) = txn.as_mut() {
                retire_produce_conn(&mut previous.conn).await;
            }
            *txn = Some(new);
        }
        let timeout = timeout_remaining(deadline)?;
        let (conn, version) = match txn.as_mut() {
            Some(coord) => (
                &mut coord.conn,
                coord.init_producer_id_version.ok_or_else(|| {
                    Error::Unsupported("coordinator does not support InitProducerId v0-6".into())
                })?,
            ),
            None => (
                meta.as_deref_mut()
                    .ok_or_else(|| Error::protocol("missing initialization connection"))?,
                version,
            ),
        };
        if txn_id.is_some() && producer_id >= 0 && version < 3 {
            return Err(Error::Unsupported(
                "coordinator does not support InitProducerId epoch recovery v3+".into(),
            ));
        }
        let result = conn
            .roundtrip(
                INIT_PRODUCER_ID,
                version,
                |buf| {
                    encode_init_producer_id_request(
                        buf,
                        version,
                        txn_id.as_deref(),
                        txn_timeout_ms,
                        producer_id,
                        producer_epoch,
                    )
                },
                timeout,
            )
            .await;
        match result {
            Ok(body) => {
                let err = decode_init_producer_id_response(&mut body.clone(), version)?.0;
                if !error::coordinator_retriable(err) {
                    return Ok((body, version));
                }
                // Loading can recover on the current connection. Missing/moved
                // transactional coordinators require rediscovery before retry.
                rediscover = txn_id.is_some() && err != error::COORDINATOR_LOAD_IN_PROGRESS;
            }
            // Preserve the existing one transport retry for transactions. Typed
            // startup retries do not replay application Produce requests.
            Err(e)
                if txn_id.is_some()
                    && !transport_retry_used
                    && (e.is_retriable() || matches!(e, Error::Closed)) =>
            {
                transport_retry_used = true;
                rediscover = true;
            }
            Err(e) => return Err(e),
        }
        let left = match txn.as_mut() {
            Some(coord) => watch_init_retry(cfg, &mut coord.conn, attempt, deadline).await,
            None => match meta.as_deref_mut() {
                Some(conn) => watch_init_retry(cfg, conn, attempt, deadline).await,
                None => {
                    crate::config::sleep_retry_backoff(
                        cfg.retry_backoff.max(Duration::from_millis(1)),
                        cfg.retry_backoff_max.max(Duration::from_millis(1)),
                        attempt,
                        deadline,
                    )
                    .await;
                    false
                }
            },
        };
        if left && txn.is_some() {
            // The coordinator left during the backoff. The next attempt
            // must dial again instead of writing to the socket just closed.
            rediscover = true;
        }
        attempt = attempt.saturating_add(1);
    }
}

/// Wait out an InitProducerId retry and drop the socket if the broker leaves.
///
/// Returns true when that socket was shut down. A broker that stays up is
/// left connected for the next attempt.
async fn watch_init_retry(
    cfg: &ProducerConfig,
    conn: &mut BrokerConn,
    attempt: u32,
    deadline: Instant,
) -> bool {
    let delay = crate::config::retry_backoff_delay(
        cfg.retry_backoff.max(Duration::from_millis(1)),
        cfg.retry_backoff_max.max(Duration::from_millis(1)),
        attempt,
    );
    if delay.is_zero() || Instant::now() >= deadline {
        return false;
    }
    let rest = delay.min(deadline.saturating_duration_since(Instant::now()));
    let sleep = tokio::time::sleep(rest);
    tokio::pin!(sleep);
    if conn.is_closed() {
        conn.release_if_closed().await;
        return true;
    }
    tokio::select! {
        biased;
        // A queued response must not finish this wait. The broker is still
        // up, and the next attempt reuses this socket after the backoff.
        _ = conn.peer_left() => true,
        () = &mut sleep => false,
    }
}

/// KIP-360 epoch bump: InitProducerId with the last producer id and epoch.
/// Skipped when InitProducerId is below v3 or EndTxn v5 already bumped.
async fn bump_producer_epoch(shared: &Shared) -> Result<()> {
    let version = shared.init_producer_id_version;
    if version < 3
        || shared.end_txn_version > EndTxnRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2
    {
        return Ok(());
    }
    let pid = shared.producer_id.load(Ordering::SeqCst);
    let epoch = shared.producer_epoch.load(Ordering::SeqCst);
    if pid < 0 {
        return Ok(());
    }
    let deadline = Instant::now()
        .checked_add(shared.cfg.request_timeout)
        .ok_or(Error::Timeout)?;
    let recorded = shared.produce_keys.lock().clone();
    let mut txn = shared.txn.lock().await;
    let (body, version) = init_producer_id_roundtrip(
        &shared.cfg,
        &mut txn,
        None,
        version,
        shared.find_coord_version,
        (pid, epoch),
        &shared.api_keys,
        &recorded,
        deadline,
    )
    .await?;
    let (err, new_pid, new_epoch, ..) =
        decode_init_producer_id_response(&mut body.clone(), version)?;
    if err != 0 {
        return Err(Error::broker(err, "InitProducerId"));
    }
    if new_pid < 0 {
        return Err(Error::protocol("InitProducerId returned producer_id=-1"));
    }
    if new_pid != pid || new_epoch != epoch {
        shared.seqs.lock().clear();
        let _ = shared.epoch_gen.fetch_add(1, Ordering::SeqCst);
    }
    shared.producer_id.store(new_pid, Ordering::SeqCst);
    shared.producer_epoch.store(new_epoch, Ordering::SeqCst);
    Ok(())
}

/// Nontransactional epoch-exhaustion recovery (KL03-09): at `i16::MAX` no
/// local epoch bump is possible, so request a brand-new producer identity
/// with `InitProducerId(-1, -1)` and restart sequences at zero under it.
/// This mirrors the pinned Java `TransactionManager` producer-ID reset rule;
/// the transactional KIP-360 bump above is a separate path and is untouched.
async fn renew_nontransactional_identity(shared: &Shared) -> Result<()> {
    let version = shared.init_producer_id_version;
    let deadline = Instant::now()
        .checked_add(shared.cfg.request_timeout)
        .ok_or(Error::Timeout)?;
    let recorded = shared.produce_keys.lock().clone();
    let mut txn: Option<CoordinatorConnection> = None;
    let mut meta = shared.meta.lock().await;
    reopen_meta_if_idle(shared, &mut meta, deadline).await?;
    let (body, version) = init_producer_id_roundtrip(
        &shared.cfg,
        &mut txn,
        Some(&mut meta),
        version,
        shared.find_coord_version,
        (RecordBatch::NO_PRODUCER_ID, RecordBatch::NO_PRODUCER_EPOCH),
        &shared.api_keys,
        &recorded,
        deadline,
    )
    .await?;
    let (err, new_pid, new_epoch, ..) =
        decode_init_producer_id_response(&mut body.clone(), version)?;
    if err != 0 {
        return Err(Error::broker(err, "InitProducerId"));
    }
    if new_pid < 0 {
        return Err(Error::protocol("InitProducerId returned producer_id=-1"));
    }
    shared.seqs.lock().clear();
    shared.producer_id.store(new_pid, Ordering::SeqCst);
    shared.producer_epoch.store(new_epoch, Ordering::SeqCst);
    let _ = shared.epoch_gen.fetch_add(1, Ordering::SeqCst);
    Ok(())
}

/// Bounded Java `reenqueue` for transactional RPCs: backoff between retries
/// of a retriable broker code. Retries never invent identities: every
/// attempt reuses the broker-authorized producer id and epoch.
async fn txn_retry_sleep(shared: &Shared, attempt: u32, deadline: Instant) {
    let delay = crate::config::retry_backoff_delay(
        shared.cfg.retry_backoff,
        shared.cfg.retry_backoff_max,
        attempt,
    );
    if delay.is_zero() || Instant::now() >= deadline {
        return;
    }
    let rest = delay.min(deadline.saturating_duration_since(Instant::now()));
    let sleep = tokio::time::sleep(rest);
    tokio::pin!(sleep);
    let mut guard = shared.txn.lock().await;
    let Some(coord) = guard.as_mut() else {
        drop(guard);
        sleep.await;
        return;
    };
    if coord.conn.is_closed() {
        coord.conn.release_if_closed().await;
        return;
    }
    tokio::select! {
        biased;
        // A queued response must not finish this wait. The coordinator is
        // still up, and the next attempt reuses this socket after the backoff.
        _ = coord.conn.peer_left() => {}
        () = &mut sleep => {}
    }
}

fn timeout_remaining(deadline: Instant) -> Result<Duration> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        Err(Error::Timeout)
    } else {
        Ok(remaining)
    }
}

fn bounded_producer_config(cfg: &ProducerConfig, deadline: Instant) -> Result<ProducerConfig> {
    let remaining = timeout_remaining(deadline)?;
    let mut bounded = cfg.clone();
    bounded.request_timeout = remaining;
    bounded.connect_timeout = cfg.connect_timeout.min(remaining);
    Ok(bounded)
}

async fn discover_from_bootstrap(
    cfg: &ProducerConfig,
    bootstrap: &mut BrokerConn,
    key: &str,
    key_type: i8,
    version: i16,
    deadline: Instant,
    keys: &[ApiVersion],
) -> Result<CoordinatorConnection> {
    let mut attempt = 0u32;
    loop {
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        let body = bootstrap
            .roundtrip(
                FIND_COORDINATOR,
                version,
                |buf| encode_find_coordinator_request_typed(buf, version, key, key_type),
                timeout_remaining(deadline)?,
            )
            .await?;
        let (err, _node, host, port) =
            decode_find_coordinator_response(&mut body.clone(), version)?;
        if err == 0 {
            let addr = crate::net::format_address(&host, port);
            let bounded = bounded_producer_config(cfg, deadline)?;
            if addr == bootstrap.addr() && !keys.is_empty() {
                let (conn, versions) =
                    open_conn_with_known_versions(&addr, &bounded, false, keys).await?;
                return Ok(coordinator_connection(conn, &versions));
            }
            let (conn, versions) = open_conn_with_versions(&addr, &bounded, false).await?;
            return Ok(coordinator_connection(conn, &versions));
        }
        if !error::coordinator_retriable(err) {
            return Err(Error::broker(err, "FindCoordinator"));
        }
        // The bootstrap socket stays open across these retries. A broker
        // that leaves during the backoff must not stay unread until it ends.
        if watch_init_retry(cfg, bootstrap, attempt, deadline).await {
            return Err(Error::Closed);
        }
        attempt = attempt.saturating_add(1);
    }
}

fn remembered_produce_keys(shared: &Shared, addr: &str) -> Option<Vec<ApiVersion>> {
    shared.produce_keys.lock().get(addr).cloned()
}

fn remember_produce_keys(shared: &Shared, addr: &str, keys: &[ApiVersion]) {
    if keys.is_empty() {
        return;
    }
    let mut known = shared.produce_keys.lock();
    let _stored = known.insert(addr.to_string(), keys.to_vec());
}

#[cfg(test)]
async fn read_producer_find(
    mut hop: BrokerConn,
    version: i16,
    key: &str,
    key_type: i8,
    timeout: Duration,
) -> Result<(BrokerConn, i16, i32, String, i32)> {
    let body = match hop
        .roundtrip(
            FIND_COORDINATOR,
            version,
            |buf| encode_find_coordinator_request_typed(buf, version, key, key_type),
            timeout,
        )
        .await
    {
        Ok(body) => body,
        Err(error) => {
            retire_owned_conn(hop).await;
            return Err(error);
        }
    };
    match decode_find_coordinator_response(&mut body.clone(), version) {
        Ok((err, node, host, port)) => Ok((hop, err, node, host, port)),
        Err(error) => {
            retire_owned_conn(hop).await;
            Err(error)
        }
    }
}

async fn discover_group_coordinator(
    shared: &Shared,
    group_id: &str,
    version: i16,
    deadline: Instant,
) -> Result<CoordinatorConnection> {
    if shared.cfg.bootstrap.len() != 1 {
        let recorded = shared.produce_keys.lock().clone();
        let found = discover_typed_coord(
            &shared.cfg,
            group_id,
            COORDINATOR_GROUP,
            version,
            deadline,
            Some(&RediscoverProducer {
                previous: "",
                previous_keys: &[],
                bootstrap_keys: &shared.api_keys,
                known_by_addr: &recorded,
            }),
        )
        .await?;
        remember_produce_keys(shared, found.conn.addr(), &found.keys);
        return Ok(found);
    }
    if shared.cfg.bootstrap.is_empty() {
        return Err(Error::protocol("find coordinator failed"));
    }
    let find_body = {
        let remaining = timeout_remaining(deadline)?;
        let mut meta = tokio::time::timeout(remaining, shared.meta.lock())
            .await
            .map_err(|_| Error::Timeout)?;
        reopen_meta_if_idle(shared, &mut meta, deadline).await?;
        meta.roundtrip(
            FIND_COORDINATOR,
            version,
            |buf| encode_find_coordinator_request_typed(buf, version, group_id, COORDINATOR_GROUP),
            timeout_remaining(deadline)?,
        )
        .await?
    };
    let (err, _node, host, port) =
        decode_find_coordinator_response(&mut find_body.clone(), version)?;
    if err != 0 {
        return Err(Error::broker(err, "FindCoordinator"));
    }
    let coord_addr = crate::net::format_address(&host, port);
    let bounded = bounded_producer_config(&shared.cfg, deadline)?;
    if let Some(keys) = remembered_produce_keys(shared, &coord_addr) {
        let (conn, versions) =
            open_conn_with_known_versions(&coord_addr, &bounded, false, &keys).await?;
        remember_produce_keys(shared, &coord_addr, &versions.api_keys);
        return Ok(coordinator_connection(conn, &versions));
    }
    let (conn, opened) = open_conn_with_versions(&coord_addr, &bounded, false).await?;
    remember_produce_keys(shared, &coord_addr, &opened.api_keys);
    Ok(coordinator_connection(conn, &opened))
}

async fn discover_within(
    cfg: &ProducerConfig,
    key: &str,
    key_type: i8,
    version: i16,
    deadline: Instant,
) -> Result<CoordinatorConnection> {
    discover_typed_coord(cfg, key, key_type, version, deadline, None).await
}

async fn txn_roundtrip(
    shared: &Shared,
    api_key: i16,
    api_version: i16,
    encode_body: impl Fn(&mut BytesMut) -> Result<()>,
    request_timeout: Duration,
    error_of: impl for<'a> Fn(&'a [u8]) -> Pin<Box<dyn Future<Output = Result<i16>> + Send + 'a>>,
) -> Result<Bytes> {
    let deadline = Instant::now() + request_timeout;
    let tid = shared
        .cfg
        .transactional_id
        .clone()
        .ok_or_else(reject_java_no_transaction_manager)?;
    let first = {
        let mut guard = tokio::time::timeout(timeout_remaining(deadline)?, shared.txn.lock())
            .await
            .map_err(|_| Error::Timeout)?;
        let _remaining = timeout_remaining(deadline)?;
        match guard.as_mut() {
            Some(conn) if !conn.conn.is_closed() => {
                require_coord_version(conn, api_key, api_version)?;
                let _remaining = timeout_remaining(deadline)?;
                conn.conn
                    .roundtrip_deadline(
                        api_key,
                        api_version,
                        |buf| encode_body(buf),
                        crate::net::Deadline::from_std(deadline),
                    )
                    .await
            }
            _ => Err(Error::Closed),
        }
    };
    match first {
        Ok(body) if !error::coordinator_retriable(error_of(&body).await?) => return Ok(body),
        Ok(_) => {}
        // `Closed` is a dead socket, not a dead producer: rediscover and
        // retry once like any other transport failure (KL03-10). Without
        // this, one broker-side close bricks the coordinator channel.
        Err(e) if e.is_retriable() || matches!(e, Error::Closed) => {}
        Err(e) => return Err(e),
    }
    let find_version = required_find_coordinator(shared.find_coord_version)?;
    let found = {
        let guard = tokio::time::timeout(timeout_remaining(deadline)?, shared.txn.lock())
            .await
            .map_err(|_| Error::Timeout)?;
        let _remaining = timeout_remaining(deadline)?;
        guard
            .as_ref()
            .map(|coord| (coord.conn.addr().to_string(), coord.keys.clone()))
    };
    let recorded = shared.produce_keys.lock().clone();
    let new = if let Some((previous_addr, previous_keys)) = found {
        rediscover_producer_coordinator(
            &shared.cfg,
            &tid,
            COORDINATOR_TRANSACTION,
            find_version,
            RediscoverProducer {
                previous: &previous_addr,
                previous_keys: &previous_keys,
                bootstrap_keys: &shared.api_keys,
                known_by_addr: &recorded,
            },
            deadline,
        )
        .await?
    } else {
        discover_within(
            &shared.cfg,
            &tid,
            COORDINATOR_TRANSACTION,
            find_version,
            deadline,
        )
        .await?
    };
    remember_produce_keys(shared, new.conn.addr(), &new.keys);
    require_coord_version(&new, api_key, api_version)?;
    let mut guard = replace_txn_coordinator(shared, new, deadline).await?;
    let conn = guard
        .as_mut()
        .ok_or_else(|| Error::protocol("no transaction coordinator"))?;
    conn.conn
        .roundtrip_deadline(
            api_key,
            api_version,
            |buf| encode_body(buf),
            crate::net::Deadline::from_std(deadline),
        )
        .await
}

/// Keep the old coordinator owned until its terminal shutdown completes.
/// Cancellation leaves it closed in the slot, allowing a later rediscovery.
async fn replace_txn_coordinator(
    shared: &Shared,
    new: CoordinatorConnection,
    deadline: Instant,
) -> Result<tokio::sync::MutexGuard<'_, Option<CoordinatorConnection>>> {
    let limit = tokio::time::Instant::from_std(deadline);
    let mut guard = tokio::time::timeout_at(limit, shared.txn.lock())
        .await
        .map_err(|_| Error::Timeout)?;
    let _remaining = timeout_remaining(deadline)?;
    if let Some(previous) = guard.as_mut() {
        previous.conn.close();
        tokio::time::timeout_at(limit, previous.conn.release_if_closed())
            .await
            .map_err(|_| Error::Timeout)?;
    }
    let _remaining = timeout_remaining(deadline)?;
    *guard = Some(new);
    Ok(guard)
}

async fn group_coord_roundtrip(
    shared: &Shared,
    group_id: &str,
    api_key: i16,
    api_version: i16,
    encode_body: impl Fn(&mut BytesMut) -> Result<()>,
    request_timeout: Duration,
    error_of: impl for<'a> Fn(&'a [u8]) -> Pin<Box<dyn Future<Output = Result<i16>> + Send + 'a>>,
) -> Result<Bytes> {
    let deadline = Instant::now() + request_timeout;
    let find_coord_version = required_find_coordinator(shared.find_coord_version)?;
    let mut coord =
        discover_group_coordinator(shared, group_id, find_coord_version, deadline).await?;
    require_coord_version(&coord, api_key, api_version)?;
    let body = coord
        .conn
        .roundtrip(
            api_key,
            api_version,
            |buf| encode_body(buf),
            timeout_remaining(deadline)?,
        )
        .await?;
    if !error::coordinator_retriable(error_of(&body).await?) {
        retire_owned_conn(coord.conn).await;
        return Ok(body);
    }
    let previous = coord.conn.addr().to_string();
    let recorded = shared.produce_keys.lock().clone();
    let mut replacement = rediscover_producer_coordinator(
        &shared.cfg,
        group_id,
        COORDINATOR_GROUP,
        find_coord_version,
        RediscoverProducer {
            previous: &previous,
            previous_keys: &coord.keys,
            bootstrap_keys: &shared.api_keys,
            known_by_addr: &recorded,
        },
        deadline,
    )
    .await?;
    retire_owned_conn(coord.conn).await;
    if let Err(err) = require_coord_version(&replacement, api_key, api_version) {
        retire_owned_conn(replacement.conn).await;
        return Err(err);
    }
    let result = replacement
        .conn
        .roundtrip(
            api_key,
            api_version,
            |buf| encode_body(buf),
            timeout_remaining(deadline)?,
        )
        .await;
    retire_owned_conn(replacement.conn).await;
    result
}

async fn decode_shared_metadata(
    shared: &Shared,
    body: &mut bytes::Bytes,
    version: i16,
) -> Result<()> {
    let mut image = MetadataResponse::blank();
    decode_metadata_response_into_cooperative(body, version, &mut image).await?;
    image.check()?;
    let mut cluster = shared.cluster.lock().clone();
    cluster.apply_image(&image, version).await;
    *shared.cluster.lock() = cluster;
    let mut stored = shared.metadata_image.lock();
    *stored = image;
    Ok(())
}

/// Record `topic` once, in the order it first appears.
fn remember_unready_topic(
    topics: &mut Vec<Arc<str>>,
    seen: &mut HashSet<Arc<str>>,
    topic: &Arc<str>,
) {
    if seen.contains(topic) {
        return;
    }
    let owned = Arc::clone(topic);
    let _ = seen.insert(Arc::clone(&owned));
    topics.push(owned);
}

fn topic_needs_metadata(shared: &Shared, topic: &Arc<str>) -> bool {
    if shared.cfg.metadata_max_age.is_zero() || peek_meta_err(shared).is_some() {
        return false;
    }
    let cluster = shared.cluster.lock();
    !(cluster.partition_count(topic.as_ref()).is_some()
        && cluster.topic_fresh(topic.as_ref(), shared.cfg.metadata_max_age))
}

fn metadata_topic<'a>(
    topics: &'a [crate::protocol::api::TopicMetadata],
    name: &str,
) -> Option<&'a crate::protocol::api::TopicMetadata> {
    topics
        .iter()
        .find(|item| item.name.as_deref() == Some(name))
}

/// First topic slot for each name. A later copy of the same name is ignored.
///
/// Indexing 2,000,000 topics held the caller for 2637ms. A topic name is still stored.
async fn index_metadata_image_cooperative(
    image: &parking_lot::Mutex<MetadataResponse>,
) -> HashMap<String, (i16, bool)> {
    let mut slots = HashMap::new();
    let mut start = 0usize;
    loop {
        let more = {
            let stored = image.lock();
            let topics = &stored.topics;
            if start >= topics.len() {
                false
            } else {
                let end = start.saturating_add(8 * 1024).min(topics.len());
                if let Some(slice) = topics.get(start..end) {
                    for topic in slice {
                        let Some(name) = topic.name.as_deref() else {
                            continue;
                        };
                        if !slots.contains_key(name) {
                            let _ = slots.insert(
                                name.to_string(),
                                (topic.error_code, !topic.partitions.is_empty()),
                            );
                        }
                    }
                }
                start = end;
                start < topics.len()
            }
        };
        if !more {
            break;
        }
        tokio::task::yield_now().await;
    }
    slots
}

/// First topic slot for each name. A later copy of the same name is ignored.
#[cfg(test)]
fn index_metadata_topics(topics: &[crate::protocol::api::TopicMetadata]) -> HashMap<&str, usize> {
    let mut slots = HashMap::with_capacity(topics.len());
    for (index, topic) in topics.iter().enumerate() {
        let Some(name) = topic.name.as_deref() else {
            continue;
        };
        if slots.contains_key(name) {
            continue;
        }
        let _ = slots.insert(name, index);
    }
    slots
}

#[cfg(test)]
fn metadata_topic_at<'a>(
    topics: &'a [crate::protocol::api::TopicMetadata],
    slots: &HashMap<&str, usize>,
    name: &str,
) -> Option<&'a crate::protocol::api::TopicMetadata> {
    slots.get(name).and_then(|index| topics.get(*index))
}

fn prepared_topic_error(failed: &HashMap<Arc<str>, Error>, topic: &Arc<str>) -> Option<Error> {
    failed.get(topic.as_ref()).map(clone_err)
}

/// Broker errors for topics that a shared metadata response did not make fresh.
///
/// The image is indexed once. A topic that already has an error keeps it.
async fn record_unfresh_topics(
    shared: &Shared,
    requested: &[Arc<str>],
    failed: &mut HashMap<Arc<str>, Error>,
) {
    let mut pending = Vec::new();
    let mut walked = 0usize;
    for topic in requested {
        if !failed.contains_key(topic.as_ref()) {
            let ready = {
                let cluster = shared.cluster.lock();
                cluster.partition_count(topic.as_ref()).is_some()
                    && cluster.topic_fresh(topic.as_ref(), shared.cfg.metadata_max_age)
            };
            if !ready {
                pending.push(topic);
            }
        }
        pause_stale_topic(&mut walked).await;
    }
    if pending.is_empty() {
        return;
    }
    let slots = index_metadata_image_cooperative(&shared.metadata_image).await;
    let mut noted = 0usize;
    for topic in pending {
        let error = match slots.get(topic.as_ref()) {
            Some((code, _)) if *code != 0 => Error::broker(*code, topic.to_string()),
            Some((_, true)) => {
                pause_metadata_result(&mut noted).await;
                continue;
            }
            _ => Error::UnknownTopic(topic.to_string()),
        };
        let _ = failed.insert(Arc::clone(topic), error);
        pause_metadata_result(&mut noted).await;
    }
}

/// Refresh every stale topic that was already waiting.
///
/// `None` means each topic was still fresh, so a previous metadata error
/// stays published. A later topic's broker error replaces an earlier one,
/// matching a queue that refreshed those topics one after another.
async fn refresh_queued_topics(
    shared: &Shared,
    topics: &[Arc<str>],
    timeout: Duration,
) -> Option<Result<()>> {
    let requested = match refresh_topics_within(shared, topics, timeout).await {
        Ok(names) if names.is_empty() => return None,
        Ok(names) => names,
        Err(error) => return Some(Err(error)),
    };
    let slots = index_metadata_image_cooperative(&shared.metadata_image).await;
    Some(last_metadata_topic_result(&slots, &requested).await)
}

/// One idle poll. A queued response leaves the socket connected.
///
/// Returns true when the caller should wait before looking again. A close
/// shuts the socket down. The poll does not wait: the metadata lock has to
/// be free for a refresh.
async fn idle_socket_quiet(conn: &mut BrokerConn) -> bool {
    if conn.is_closed() {
        conn.release_if_closed().await;
        return false;
    }
    let left = tokio::select! {
        biased;
        result = conn.inbound_ready() => result.is_err() || conn.is_closed(),
        () = std::future::ready(()) => false,
    };
    if !left {
        return true;
    }
    if !conn.is_closed() {
        conn.close();
    }
    conn.release_if_closed().await;
    false
}

/// Watch a produce socket during linger.
///
/// With requests in flight, the next response byte should be read. With
/// nothing in flight, only a close ends the wait. A queued response must
/// not replace a live broker before the batch is due.
async fn linger_socket_left(conn: &mut BrokerConn, in_flight: bool) -> Result<()> {
    if in_flight {
        conn.inbound_ready().await
    } else {
        conn.peer_left().await
    }
}

/// Shut a produce socket down before another connection replaces it.
///
/// Assignment drops the previous connection. The idle watch is aborted with
/// that drop, so the broker stays in its read until the watch is scheduled.
async fn retire_produce_conn(current: &mut BrokerConn) {
    current.close();
    current.release_if_closed().await;
}

/// Shut a coordinator socket down before another connection replaces it.
///
/// Dropping the connection aborts its idle watch, so the broker stays in its
/// read until that watch is scheduled.
async fn retire_owned_conn(mut conn: BrokerConn) {
    retire_produce_conn(&mut conn).await;
}

async fn retire_ready_handshakes(ready: &mut [Option<Result<ProducerHandshake>>]) {
    for slot in ready {
        if let Some(Ok((conn, _))) = slot.take() {
            retire_owned_conn(conn).await;
        }
    }
}

/// Notice a broker that stops writing on the idle metadata socket.
///
/// The lock is held only for one poll. A quiet socket waits outside the
/// lock so a metadata refresh can still take it. A closed socket is shut
/// down, then this wait yields so the task does not spin.
async fn watch_idle_metadata_socket(shared: &Shared) {
    let mut conn = shared.meta.lock().await;
    let _quiet = idle_socket_quiet(&mut conn).await;
    drop(conn);
    tokio::time::sleep(Duration::from_millis(20)).await;
}

/// Notice a broker that stops writing on the idle transaction coordinator.
///
/// No coordinator waits outside the lock. A closed coordinator is shut
/// down, then this wait yields so the task does not spin.
async fn watch_idle_txn_socket(shared: &Shared) {
    let mut guard = shared.txn.lock().await;
    let Some(coord) = guard.as_mut() else {
        drop(guard);
        tokio::time::sleep(Duration::from_millis(20)).await;
        return;
    };
    let _quiet = idle_socket_quiet(&mut coord.conn).await;
    drop(guard);
    tokio::time::sleep(Duration::from_millis(20)).await;
}

/// Stale names in first-seen order.
///
/// Collecting 2,000,000 stale topics held the caller for 2350ms. A topic name is still stored.
async fn collect_stale_metadata_topics(
    cluster: &parking_lot::Mutex<Cluster>,
    topics: &[Arc<str>],
    max_age: Duration,
) -> Vec<Arc<str>> {
    let mut requested = Vec::new();
    let mut seen = HashSet::new();
    let mut walked = 0usize;
    for topic in topics {
        let fresh = {
            let stored = cluster.lock();
            stored.partition_count(topic.as_ref()).is_some()
                && stored.topic_fresh(topic.as_ref(), max_age)
        };
        if !fresh {
            let _ = remember_unique_arc(&mut requested, &mut seen, topic);
        }
        pause_stale_topic(&mut walked).await;
    }
    requested
}

/// The last requested topic decides the result. An earlier error is replaced.
///
/// Noting 4,000,000 metadata results held the caller for 269ms. A topic name is still stored.
async fn last_metadata_topic_result(
    slots: &HashMap<String, (i16, bool)>,
    requested: &[Arc<str>],
) -> Result<()> {
    let mut last = Ok(());
    let mut walked = 0usize;
    for topic in requested {
        last = match slots.get(topic.as_ref()) {
            None => Err(Error::UnknownTopic(topic.to_string())),
            Some((code, _)) if *code != 0 => Err(Error::broker(*code, topic.to_string())),
            Some((_, false)) => Err(Error::UnknownTopic(topic.to_string())),
            Some((_, true)) => Ok(()),
        };
        pause_metadata_result(&mut walked).await;
    }
    last
}

async fn pause_metadata_result(walked: &mut usize) {
    *walked = walked.saturating_add(1);
    if *walked == 8 * 1024 {
        *walked = 0;
        tokio::task::yield_now().await;
    }
}

async fn pause_stale_topic(walked: &mut usize) {
    *walked = walked.saturating_add(1);
    if *walked == 8 * 1024 {
        *walked = 0;
        tokio::task::yield_now().await;
    }
}

fn remember_unique_arc(
    out: &mut Vec<Arc<str>>,
    seen: &mut HashSet<Arc<str>>,
    topic: &Arc<str>,
) -> bool {
    if seen.contains(topic.as_ref()) {
        return false;
    }
    let _ = seen.insert(Arc::clone(topic));
    out.push(Arc::clone(topic));
    true
}

/// Fetch every stale name in `topics` with one Metadata request.
///
/// The returned names are the topics that were requested. An empty vector
/// means each topic was already fresh. Per-topic broker errors stay in the
/// metadata image; only timeout, transport, and decode failures return `Err`.
async fn refresh_topics_within(
    shared: &Shared,
    topics: &[Arc<str>],
    timeout: Duration,
) -> Result<Vec<Arc<str>>> {
    let requested =
        collect_stale_metadata_topics(&shared.cluster, topics, shared.cfg.metadata_max_age).await;
    if requested.is_empty() {
        return Ok(requested);
    }
    if timeout.is_zero() {
        return Err(Error::Timeout);
    }
    let deadline = crate::net::Deadline::from_timeout(timeout);
    let mut conn = match tokio::time::timeout(timeout, shared.meta.lock()).await {
        Ok(guard) => guard,
        Err(_) => return Err(Error::Timeout),
    };
    reopen_meta_if_idle(shared, &mut conn, deadline.target().into_std()).await?;
    let version = shared.metadata_version.load(Ordering::Relaxed);
    let allow = shared.cfg.allow_auto_topic_creation;
    let names: Vec<&str> = requested.iter().map(|topic| topic.as_ref()).collect();
    let mut encoded = bytes::BytesMut::new();
    encode_metadata_request_ref_cooperative(&mut encoded, version, Some(&names), allow).await?;
    let body = conn
        .roundtrip_deadline(
            METADATA,
            version,
            |buf| {
                buf.extend_from_slice(&encoded);
                Ok(())
            },
            deadline,
        )
        .await?;
    drop(conn);
    let mut body = body;
    decode_shared_metadata(shared, &mut body, version).await?;
    let slots = index_metadata_image_cooperative(&shared.metadata_image).await;
    let mut succeeded = Vec::new();
    for topic in &requested {
        let Some((code, has_partitions)) = slots.get(topic.as_ref()) else {
            continue;
        };
        if *code != 0 || !*has_partitions {
            continue;
        }
        succeeded.push(topic.as_ref());
    }
    for topic in succeeded {
        drop_fast_topic(shared, topic);
    }
    Ok(requested)
}

async fn partitions_for_timeout(
    shared: &Shared,
    topic: &Arc<str>,
    timeout: Duration,
) -> Result<i32> {
    if let Some(n) = fresh_partition_count(shared, topic) {
        return Ok(n);
    }
    if timeout.is_zero() {
        return Err(Error::Timeout);
    }
    let deadline = crate::net::Deadline::from_timeout(timeout);
    let mut conn = match tokio::time::timeout(timeout, shared.meta.lock()).await {
        Ok(guard) => guard,
        Err(_) => return Err(Error::Timeout),
    };
    // A send ahead of us may have populated this topic while we waited.
    // Respect invalidation, metadata.max.age and the original admission budget.
    deadline.check_expired()?;
    if let Some(n) = fresh_partition_count(shared, topic) {
        return Ok(n);
    }
    reopen_meta_if_idle(shared, &mut conn, deadline.target().into_std()).await?;
    let version = shared.metadata_version.load(Ordering::Relaxed);
    let allow = shared.cfg.allow_auto_topic_creation;
    let names = [topic.as_ref()];
    let mut encoded = bytes::BytesMut::new();
    encode_metadata_request_ref_cooperative(&mut encoded, version, Some(&names), allow).await?;
    let body = conn
        .roundtrip_deadline(
            METADATA,
            version,
            |buf| {
                buf.extend_from_slice(&encoded);
                Ok(())
            },
            deadline,
        )
        .await?;
    // Publish before releasing the async metadata socket. Decoding a large
    // response can yield, letting the next sender see a still-cold cache.
    let mut body = body;
    decode_shared_metadata(shared, &mut body, version).await?;
    let n = partition_count_from_image(shared, topic.as_ref())?;
    drop(conn);
    drop_fast_topic(shared, topic);
    Ok(n)
}

fn fresh_partition_count(shared: &Shared, topic: &str) -> Option<i32> {
    let cluster = shared.cluster.lock();
    match cluster.partition_count(topic) {
        Some(n) if cluster.topic_fresh(topic, shared.cfg.metadata_max_age) => Some(n),
        _ => None,
    }
}

fn partition_count_from_image(shared: &Shared, topic: &str) -> Result<i32> {
    let image = shared.metadata_image.lock();
    let found = metadata_topic(&image.topics, topic)
        .ok_or_else(|| Error::UnknownTopic(topic.to_string()))?;
    if found.error_code != 0 {
        return Err(Error::broker(found.error_code, topic.to_string()));
    }
    let n = crate::protocol::buf::i32_from_usize(found.partitions.len())?;
    if n <= 0 {
        return Err(Error::UnknownTopic(topic.to_string()));
    }
    Ok(n)
}

fn drop_fast_topic(shared: &Shared, topic: &str) {
    let mut fast = shared.fast.write();
    if let Some(pos) = fast.order.iter().position(|name| name.as_ref() == topic) {
        let _ = fast.order.remove(pos);
    }
    let _ = fast.routes.remove(topic);
}

fn invalidate_cached_topic(shared: &Shared, topic: &str) {
    shared.cluster.lock().invalidate_topic(topic);
    drop_fast_topic(shared, topic);
}

fn try_nudge_slot(tx: &mpsc::Sender<(i32, usize)>, node: i32, slot: usize) {
    tx.try_send((node, slot)).unwrap_or(());
}

fn retire_worker_nudge(shared: &Shared, node: i32, id: &Arc<()>) -> Option<WorkerHandle> {
    let (slot, retired) = {
        let mut nodes = shared.nodes.lock();
        let slots = nodes.get_mut(&node)?;
        let slot = slots.iter().position(|entry| {
            entry
                .as_ref()
                .is_some_and(|worker| Arc::ptr_eq(&worker.id, id))
        })?;
        let retired = slots.get_mut(slot)?.take();
        if let Some(worker) = &retired {
            worker.admission.close();
        }
        (slot, retired)
    };
    try_nudge_slot(&shared.connect_tx, node, slot);
    retired
}

fn retire_closed_worker(shared: &Shared, node: i32, slot: usize, id: &Arc<()>) {
    let removed = {
        let mut nodes = shared.nodes.lock();
        let current = nodes.get_mut(&node).and_then(|slots| slots.get_mut(slot));
        match current {
            Some(current)
                if current
                    .as_ref()
                    .is_some_and(|worker| Arc::ptr_eq(&worker.id, id)) =>
            {
                let retired = current.take();
                if let Some(worker) = &retired {
                    worker.admission.close();
                }
                retired
            }
            _ => None,
        }
    };
    drop(removed);
    try_nudge_slot(&shared.connect_tx, node, slot);
    shared.cache_nudge.notify_waiters();
}

fn retire_observed_worker(shared: &Shared, id: &Arc<()>) {
    let found = {
        let nodes = shared.nodes.lock();
        nodes.iter().find_map(|(&node, slots)| {
            slots
                .iter()
                .position(|entry| {
                    entry
                        .as_ref()
                        .is_some_and(|worker| Arc::ptr_eq(&worker.id, id))
                })
                .map(|slot| (node, slot))
        })
    };
    if let Some((node, slot)) = found {
        retire_closed_worker(shared, node, slot, id);
    }
}

async fn connect_loop(
    weak: std::sync::Weak<Shared>,
    mut rx: mpsc::Receiver<(i32, usize)>,
    cap: usize,
) {
    let mut inflight = tokio::task::JoinSet::<(i32, usize, Result<WorkerHandle>)>::new();
    let mut rx_open = true;
    loop {
        if !rx_open && inflight.is_empty() {
            break;
        }
        let Some(shared) = weak.upgrade() else {
            Producer::finish_aborted_handshakes(inflight).await;
            break;
        };
        if shared.closed.load(Ordering::SeqCst) {
            drop(shared);
            Producer::finish_aborted_handshakes(inflight).await;
            break;
        }
        let closed = {
            let wake = shared.cache_nudge.notified();
            tokio::pin!(wake);
            let stop = shared.closed.load(Ordering::SeqCst);
            if !stop {
                tokio::select! {
                    biased;
                    joined = inflight.join_next(), if !inflight.is_empty() => {
                        let Some(joined) = joined else {
                            continue;
                        };
                        let Ok((node, slot, result)) = joined else {
                            continue;
                        };
                        finish_slot_connect(&shared, &weak, node, slot, result);
                    }
                    _ = &mut wake => {}
                    incoming = rx.recv(), if rx_open && inflight.len() < 8 => {
                        let Some((node, slot)) = incoming else {
                            rx_open = false;
                            continue;
                        };
                        if !shared.closed.load(Ordering::SeqCst) {
                            if let Some(addr) = prepare_slot_dial(&shared, node, slot) {
                                let shared = Arc::clone(&shared);
                                let _ = inflight.spawn(async move {
                                    let result = spawn_slot_worker(&shared, node, &addr, cap).await;
                                    (node, slot, result)
                                });
                            }
                        }
                    }
                }
            }
            stop || shared.closed.load(Ordering::SeqCst)
        };
        drop(shared);
        if closed {
            Producer::finish_aborted_handshakes(inflight).await;
            break;
        }
    }
}

fn prepare_slot_dial(shared: &Shared, node: i32, slot: usize) -> Option<String> {
    let n_conn = shared.cfg.connections.max(1);
    if slot >= n_conn {
        return None;
    }
    if shared
        .nodes
        .lock()
        .get(&node)
        .and_then(|slots| slots.get(slot))
        .is_some_and(|slot| slot.is_some())
    {
        shared.cache_nudge.notify_waiters();
        return None;
    }
    let addr = shared.cluster.lock().brokers.get(&node).cloned()?;
    {
        let mut busy = shared.reconnect_busy.lock();
        if !busy.insert((node, slot)) {
            return None;
        }
    }
    {
        let mut nodes = shared.nodes.lock();
        let _ = nodes.entry(node).or_insert_with(|| vec![None; n_conn]);
    }
    Some(addr)
}

fn finish_slot_connect(
    shared: &Shared,
    weak: &std::sync::Weak<Shared>,
    node: i32,
    slot: usize,
    result: Result<WorkerHandle>,
) {
    match result {
        Ok(handle) => {
            let _ = shared.reconnect_busy.lock().remove(&(node, slot));
            let _ = shared.reconnect_fails.lock().remove(&node);
            if let Some(slots) = shared.nodes.lock().get_mut(&node) {
                if let Some(s) = slots.get_mut(slot) {
                    *s = Some(handle);
                }
            }
            publish_meta_err(shared, None);
            shared.cache_nudge.notify_waiters();
        }
        Err(e) => {
            // KL09-25: the entry stays (other slots may be live); only
            // this slot remains vacant until the backoff re-nudge.
            let fails =
                crate::config::bump_reconnect_fails(&mut shared.reconnect_fails.lock(), node);
            if e.is_retriable() {
                let delay = crate::config::reconnect_backoff_delay(
                    shared.cfg.reconnect_backoff,
                    shared.cfg.reconnect_backoff_max,
                    fails,
                );
                let weak = weak.clone();
                let task = Arc::new(tokio::spawn(async move {
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    if let Some(shared) = weak.upgrade() {
                        if shared.closed.load(Ordering::SeqCst) {
                            return;
                        }
                        let _ = shared.reconnect_busy.lock().remove(&(node, slot));
                        try_nudge_slot(&shared.connect_tx, node, slot);
                    }
                }));
                let mut tasks = shared.reconnect_tasks.lock();
                tasks.retain(|task| !task.is_finished());
                tasks.push(task);
            } else {
                let _ = shared.reconnect_busy.lock().remove(&(node, slot));
                publish_meta_err(shared, Some(clone_err(&e)));
                shared.cache_nudge.notify_waiters();
            }
        }
    }
}

/// KL09-25: open one connection slot on demand instead of all `n_conn`
/// workers up front, so a 1-partition producer holds 1 worker socket.
#[cfg(test)]
fn test_shared(cfg: ProducerConfig, meta: BrokerConn) -> Arc<Shared> {
    let (meta_tx, _meta_rx) = mpsc::channel(1);
    let (connect_tx, _connect_rx) = mpsc::channel(1);
    let (retry_tx, _retry_rx) = mpsc::channel(1);
    let sticky_policy = cfg.partitioner.arc().unkeyed_batching_policy();
    Arc::new(Shared {
        cfg: cfg.clone(),
        cluster: parking_lot::Mutex::new(Cluster::default()),
        meta: Mutex::new(meta),
        txn: Mutex::new(None),
        metadata_version: AtomicI16::new(0),
        api_keys: Vec::new(),
        produce_keys: parking_lot::Mutex::new(HashMap::new()),
        metadata_image: parking_lot::Mutex::new(MetadataResponse::blank()),
        transaction_v2: false,
        add_partitions_version: 0,
        add_offsets_version: 0,
        end_txn_version: 0,
        txn_offset_version: 0,
        find_coord_version: None,
        init_producer_id_version: 0,
        telemetry_version: AtomicI16::new(-1),
        client_instance_id: parking_lot::Mutex::new(None),
        partitioner: cfg.partitioner.arc(),
        sticky: sticky_policy.map(|policy| {
            parking_lot::Mutex::new(StickyState::new(
                policy,
                cfg.produce_batch_bytes(),
                cfg.batch_records,
            ))
        }),
        sticky_records: sticky_policy
            .map(|policy| Arc::new(StickyRecordBudget::new(policy.max_pending_records))),
        producer_id: AtomicI64::new(RecordBatch::NO_PRODUCER_ID),
        producer_epoch: AtomicI16::new(RecordBatch::NO_PRODUCER_EPOCH),
        epoch_gen: AtomicU64::new(0),
        epoch_bump_required: AtomicBool::new(false),
        txn_error_state: AtomicU64::new(0),
        txn_error: parking_lot::Mutex::new(None),
        seqs: parking_lot::Mutex::new(HashMap::new()),
        cache_nudge: Notify::new(),
        buffer_nudge: Notify::new(),
        meta_tx,
        connect_tx,
        retry_tx,
        retry_admission: WorkerAdmission::new(),
        meta_task: parking_lot::Mutex::new(None),
        connect_task: parking_lot::Mutex::new(None),
        retry_task: parking_lot::Mutex::new(None),
        last_meta_err: parking_lot::Mutex::new(None),
        meta_err_set: AtomicBool::new(false),
        nodes: parking_lot::Mutex::new(HashMap::new()),
        broker_throttles: parking_lot::Mutex::new(HashMap::new()),
        throttle_metrics: crate::metrics::ThrottleTracker::default(),
        reconnect_fails: parking_lot::Mutex::new(HashMap::new()),
        reconnect_busy: parking_lot::Mutex::new(HashSet::new()),
        reconnect_tasks: parking_lot::Mutex::new(Vec::new()),
        live_workers: AtomicUsize::new(0),
        live_metadata_refreshes: AtomicUsize::new(0),
        metadata_refreshes: parking_lot::Mutex::new(Vec::new()),
        retries_out: AtomicUsize::new(0),
        in_txn: AtomicBool::new(false),
        txn_partitions: parking_lot::Mutex::new(HashMap::new()),
        txn_added: parking_lot::Mutex::new(HashMap::new()),
        fast: parking_lot::RwLock::new(FastRoutes::default()),
        m_queued: AtomicU64::new(0),
        m_acked: AtomicU64::new(0),
        m_errors: AtomicU64::new(0),
        m_bytes: AtomicU64::new(0),
        buffered_bytes: AtomicU64::new(0),
        closed: Arc::new(AtomicBool::new(false)),
        ack_latency: crate::metrics::LatencyTracker::new(),
        interceptors: cfg.interceptors.clone(),
        topics: parking_lot::Mutex::new(HashMap::new()),
        pre_send_fault: parking_lot::Mutex::new(None),
    })
}

async fn spawn_slot_worker(
    shared: &Arc<Shared>,
    node: i32,
    addr: &str,
    cap: usize,
) -> Result<WorkerHandle> {
    if shared.closed.load(Ordering::SeqCst) {
        return Err(Error::Closed);
    }
    let mut conn = open_produce_socket(shared, addr).await?;
    if conn.produce_version() < 0 {
        retire_produce_conn(&mut conn).await;
        return Err(Error::Unsupported(format!(
            "broker at {addr} does not support usable Produce v3-13"
        )));
    }
    if shared.closed.load(Ordering::SeqCst) {
        retire_produce_conn(&mut conn).await;
        return Err(Error::Closed);
    }
    let (data_tx, data_rx) = mpsc::channel(cap);
    let (ctrl_tx, ctrl_rx) = mpsc::channel(16);
    // KL09-33: compress scratch caps track the effective batch byte cap so
    // retained buffers stay proportional to the batches being encoded.
    let batch_cap = shared.cfg.produce_batch_bytes();
    let batch_cap = if batch_cap == 0 {
        1024 * 1024
    } else {
        batch_cap
    };
    let id = Arc::new(());
    let admission = Arc::new(WorkerAdmission::for_producer(Arc::clone(&shared.closed)));
    let worker = Worker {
        id: Arc::clone(&id),
        admission: Arc::clone(&admission),
        node_id: node,
        throttle: shared.broker_throttle(node),
        conn,
        data: data_rx,
        ctrl: ctrl_rx,
        shared: shared.clone(),
        write_buf: BytesMut::with_capacity(2 * 1024 * 1024),
        pending: Vec::with_capacity(shared.cfg.batch_records.min(8192)),
        spare_batch: Vec::new(),
        pending_estimate: 0,
        earliest_deadline: None,
        in_flight: VecDeque::new(),
        fail: None,
        compress_scratch: CompressScratch::with_caps(batch_cap, batch_cap),
        group_scratch: ProduceGroupScratch::default(),
        ack_index: AckIndex::default(),
        ack_slots: Vec::new(),
        spare_acks: Vec::new(),
        ack_requested: HashMap::new(),
        ack_seen: HashMap::new(),
        ack_tracker: None,
        _live: WorkerLease::register(shared),
    };
    let handle = tokio::spawn(worker.run());
    Ok(WorkerHandle::new(
        id,
        admission,
        data_tx,
        ctrl_tx,
        Arc::new(handle),
    ))
}

struct RetryReceiver {
    weak: std::sync::Weak<Shared>,
    rx: mpsc::Receiver<Pending>,
}

impl Drop for RetryReceiver {
    fn drop(&mut self) {
        if let Some(shared) = self.weak.upgrade() {
            shared.retry_admission.close();
            self.rx.close();
            while let Ok(p) = self.rx.try_recv() {
                let _count = RetryCountGuard {
                    shared: &shared,
                    count: 1,
                };
                fail_pendings(&shared, vec![p], Error::Timeout);
            }
        }
    }
}

fn retry_loop(
    weak: std::sync::Weak<Shared>,
    rx: mpsc::Receiver<Pending>,
) -> impl std::future::Future<Output = ()> + Send {
    // Capture the whole owner before the future can be dropped or spawned.
    // Its weak Shared reference adds no cycle through Shared::retry_task.
    let drainer = RetryReceiver { weak, rx };
    async move {
        let mut drainer = drainer;
        while let Some(p) = drainer.rx.recv().await {
            let Some(shared) = drainer.weak.upgrade() else {
                break;
            };
            let mut drained = vec![p];
            while let Ok(next) = drainer.rx.try_recv() {
                drained.push(next);
            }
            let mut batch = RetryBatchGuard {
                shared: &shared,
                remaining: drained.into_iter(),
            };
            if shared.closed.load(Ordering::SeqCst) {
                drop(batch);
                continue;
            }
            let mut topics = Vec::new();
            let mut seen = HashSet::new();
            for pending in batch.remaining.as_slice() {
                if pending.skip_meta_refresh {
                    continue;
                }
                let _ = remember_unique_arc(&mut topics, &mut seen, &pending.rec.topic);
            }
            let refreshed = if topics.is_empty() {
                true
            } else {
                for topic in &topics {
                    invalidate_cached_topic(&shared, topic);
                }
                let now = Instant::now();
                let mut meta_timeout = shared.cfg.request_timeout;
                for pending in batch.remaining.as_slice() {
                    let rest = pending.deadline.saturating_duration_since(now);
                    if rest < meta_timeout {
                        meta_timeout = rest;
                    }
                }
                match refresh_queued_topics(&shared, &topics, meta_timeout).await {
                    None | Some(Ok(())) => true,
                    Some(Err(error)) => {
                        publish_meta_err(&shared, Some(clone_err(&error)));
                        false
                    }
                }
            };
            if refreshed {
                for pending in batch.remaining.as_mut_slice() {
                    pending.skip_meta_refresh = true;
                }
                // The sockets start while each record still waits for retry_after.
                // Nothing is sent until that per-record deadline.
                nudge_retry_leaders(&shared, batch.remaining.as_slice()).await;
            }
            for pending in batch.remaining.by_ref() {
                let _count = RetryCountGuard {
                    shared: &shared,
                    count: 1,
                };
                retry_one(&shared, pending).await;
            }
        }
    }
}

/// Owns retry-actor accounting until a transfer or terminal disposition finishes.
struct RetryCountGuard<'a> {
    shared: &'a Shared,
    count: usize,
}

impl Drop for RetryCountGuard<'_> {
    fn drop(&mut self) {
        if self.count != 0 {
            let _ = self
                .shared
                .retries_out
                .fetch_sub(self.count, Ordering::SeqCst);
            self.shared.cache_nudge.notify_waiters();
        }
    }
}

/// Records drained from the retry channel remain owned across metadata waits.
struct RetryBatchGuard<'a> {
    shared: &'a Shared,
    remaining: std::vec::IntoIter<Pending>,
}

impl Drop for RetryBatchGuard<'_> {
    fn drop(&mut self) {
        if self.remaining.as_slice().is_empty() {
            return;
        }
        // Retire counts after releasing payload ownership and callbacks. A
        // separate ticket owns the item currently awaited in retry_one.
        let _counts = RetryCountGuard {
            shared: self.shared,
            count: self.remaining.len(),
        };
        // A local iterator drops before the count ticket even if a callback
        // panics; fields would otherwise drop after this Drop body's locals.
        let mut remaining = std::mem::take(&mut self.remaining);
        let pending = remaining.as_slice();
        self.shared.retire_sticky(pending, true);
        self.shared.release_buffer(pendings_bytes(pending));
        let one_topic = one_failure_topic(pending);
        if one_topic {
            if let Some(first) = pending.first() {
                let count = u64::try_from(pending.len()).unwrap_or(u64::MAX);
                self.shared.note_errors(&first.rec.topic, count);
            }
        }
        for pending in remaining.by_ref() {
            fail_one_pending(self.shared, pending, &Error::Timeout, one_topic);
        }
    }
}

struct RetryGuard<'a> {
    shared: &'a Arc<Shared>,
    p: Option<Pending>,
}

impl Drop for RetryGuard<'_> {
    fn drop(&mut self) {
        if let Some(p) = self.p.take() {
            fail_pendings(self.shared, vec![p], Error::Timeout);
        }
    }
}

/// Open a leader socket for every retried partition whose leader is known.
async fn nudge_retry_leaders(shared: &Shared, batch: &[Pending]) {
    if shared.sticky.is_some() {
        return;
    }
    let n_conn = shared.cfg.connections.max(1);
    let slots = collect_retry_leader_slots(&shared.cluster, batch, n_conn).await;
    for (node, slot) in slots {
        try_nudge_slot(&shared.connect_tx, node, slot);
    }
}

fn leader_scan_chunk() -> usize {
    8 * 1024
}

/// Looking up 2,000,000 missing leaders held the caller for 231ms.
/// A missing topic is still skipped.
async fn collect_retry_leader_slots(
    cluster: &parking_lot::Mutex<Cluster>,
    batch: &[Pending],
    n_conn: usize,
) -> HashSet<(i32, usize)> {
    let mut slots = HashSet::new();
    let mut start = 0usize;
    let n_conn = n_conn.max(1);
    while start < batch.len() {
        let end = start.saturating_add(leader_scan_chunk()).min(batch.len());
        if let Some(slice) = batch.get(start..end) {
            let stored = cluster.lock();
            for pending in slice {
                let Some(part) = pending.rec.partition else {
                    continue;
                };
                let Ok(node) = stored.leader_id(pending.rec.topic.as_ref(), part) else {
                    continue;
                };
                let slot = usize::try_from(part).unwrap_or(0) % n_conn;
                let _ = slots.insert((node, slot));
            }
        }
        start = end;
        if start < batch.len() {
            tokio::task::yield_now().await;
        }
    }
    slots
}

fn remember_reconnect_slots(
    shared: &Shared,
    chunk: &[&ProduceRecord],
    n_conn: usize,
    slots: &mut HashSet<(i32, usize)>,
) {
    let cluster = shared.cluster.lock();
    let n_conn = n_conn.max(1);
    for rec in chunk {
        let Some(np) = cluster.partition_count(rec.topic.as_ref()) else {
            continue;
        };
        if np <= 0 {
            continue;
        }
        let partition = match rec.partition {
            Some(partition) => partition,
            None => pick_part(rec, np, shared.partitioner.as_ref()),
        };
        let Ok(node) = cluster.leader_id(rec.topic.as_ref(), partition) else {
            continue;
        };
        let slot = usize::try_from(partition).unwrap_or(0) % n_conn;
        let _ = slots.insert((node, slot));
    }
}

fn remember_known_leader_slots(
    shared: &Shared,
    chunk: &[&ProduceRecord],
    n_conn: usize,
    max_age: Duration,
    slots: &mut HashSet<(i32, usize)>,
) {
    let cluster = shared.cluster.lock();
    let n_conn = n_conn.max(1);
    for rec in chunk {
        if !cluster.topic_fresh(rec.topic.as_ref(), max_age) {
            continue;
        }
        let Some(np) = cluster.partition_count(rec.topic.as_ref()) else {
            continue;
        };
        if np <= 0 {
            continue;
        }
        let partition = match rec.partition {
            Some(partition) => partition,
            None => pick_part(rec, np, shared.partitioner.as_ref()),
        };
        let Ok(node) = cluster.leader_id(rec.topic.as_ref(), partition) else {
            continue;
        };
        let slot = usize::try_from(partition).unwrap_or(0) % n_conn;
        let _ = slots.insert((node, slot));
    }
}

async fn retry_one(shared: &Arc<Shared>, p: Pending) {
    let mut guard = RetryGuard { shared, p: Some(p) };
    let Some(p) = guard.p.as_mut() else {
        return;
    };
    if shared.closed.load(Ordering::SeqCst) || Instant::now() >= p.deadline {
        return;
    }
    let now = Instant::now();
    if now < p.retry_after {
        let wait = p.retry_after.saturating_duration_since(now);
        let rest = p.deadline.saturating_duration_since(now);
        tokio::time::sleep(wait.min(rest)).await;
    }
    if shared.closed.load(Ordering::SeqCst) || Instant::now() >= p.deadline {
        return;
    }
    let skip_meta = p.skip_meta_refresh;
    p.skip_meta_refresh = false;
    let cached_node = if skip_meta {
        match p.rec.partition {
            Some(part) => shared
                .cluster
                .lock()
                .leader_id(p.rec.topic.as_ref(), part)
                .ok(),
            None => None,
        }
    } else {
        None
    };
    let need_meta = cached_node.is_none();
    if need_meta {
        invalidate_cached_topic(shared, p.rec.topic.as_ref());
        let rest = p.deadline.saturating_duration_since(Instant::now());
        if rest.is_zero() {
            return;
        }
        let meta_timeout = shared.cfg.request_timeout.min(rest);
        if partitions_for_timeout(shared, &p.rec.topic, meta_timeout)
            .await
            .is_err()
        {
            return;
        }
        if shared.closed.load(Ordering::SeqCst) {
            return;
        }
    }
    if shared.sticky.is_some() {
        retry_sticky_one(shared, &mut guard).await;
        return;
    }
    if p.rec.partition.is_none() {
        if let Some(np) = shared.cluster.lock().partition_count(p.rec.topic.as_ref()) {
            p.rec.partition = Some(pick_part(&p.rec, np, shared.partitioner.as_ref()));
        }
    }
    let Some(part) = p.rec.partition else {
        return;
    };
    let node = if let Some(node) = cached_node {
        node
    } else {
        let Ok(node) = shared.cluster.lock().leader_id(p.rec.topic.as_ref(), part) else {
            return;
        };
        node
    };
    let n_conn = shared.cfg.connections.max(1);
    let slot = usize::try_from(part).unwrap_or(0) % n_conn;
    try_nudge_slot(&shared.connect_tx, node, slot);
    let deadline = p.deadline;
    loop {
        if shared.closed.load(Ordering::SeqCst) || Instant::now() >= deadline {
            return;
        }
        let handle = {
            let nodes = shared.nodes.lock();
            nodes
                .get(&node)
                .and_then(|s| s.get(slot).cloned().flatten())
        };
        if let Some(w) = handle {
            let rest = deadline.saturating_duration_since(Instant::now());
            if rest.is_zero() {
                return;
            }
            match tokio::time::timeout(rest, w.reserve()).await {
                Ok(Ok(permit)) => {
                    if let Some(p) = guard.p.take() {
                        if let Err(p) = permit.send(p) {
                            guard.p = Some(p);
                            retire_closed_worker(shared, node, slot, &w.id);
                            continue;
                        }
                    }
                    return;
                }
                Ok(Err(_)) => {
                    // A worker can exit after its handle was read. Keep the
                    // original pending record and reservation through redial.
                    retire_closed_worker(shared, node, slot, &w.id);
                }
                Err(_) => {
                    return;
                }
            }
        }
        let notified = shared.cache_nudge.notified();
        tokio::pin!(notified);
        let rest = deadline.saturating_duration_since(Instant::now());
        tokio::select! {
            _ = notified => {}
            _ = tokio::time::sleep(rest.min(Duration::from_millis(10))) => {
                if Instant::now() >= deadline || shared.closed.load(Ordering::SeqCst) {
                    return;
                }
            }
        }
    }
}

/// Retry records stay pinned to their admitted partition and never enter the
/// accounting path again. Rebinding a cohort wakes displaced workers so a
/// metadata change between member transfers cannot strand half of a cohort.
async fn retry_sticky_one(shared: &Arc<Shared>, guard: &mut RetryGuard<'_>) {
    loop {
        let Some(pending) = guard.p.as_ref() else {
            return;
        };
        let deadline = pending.deadline;
        if shared.closed.load(Ordering::SeqCst) || Instant::now() >= deadline {
            return;
        }
        let Some(partition) = pending.rec.partition else {
            return;
        };
        let topic = Arc::clone(&pending.rec.topic);
        let outcome = {
            let cluster = shared.cluster.lock();
            let Some(policy) = &shared.sticky else {
                return;
            };
            let mut policy = policy.lock();
            if guard
                .p
                .as_ref()
                .and_then(|p| p.sticky)
                .is_some_and(|tag| policy.cancelled(tag))
            {
                return;
            }
            if let Ok(node) = cluster.leader_id(&topic, partition) {
                let slot = usize::try_from(partition).unwrap_or(0) % shared.cfg.connections.max(1);
                try_nudge_slot(&shared.connect_tx, node, slot);
                let worker = shared
                    .nodes
                    .lock()
                    .get(&node)
                    .and_then(|slots| slots.get(slot))
                    .cloned()
                    .flatten();
                if let Some(worker) = worker {
                    if let Some(pending) = guard.p.take() {
                        let tag = pending.sticky;
                        match worker.try_send(pending) {
                            Ok(()) => {
                                if let Some(tag) = tag {
                                    policy.rebind(tag, &worker.id);
                                }
                                Some(Ok(()))
                            }
                            Err(mpsc::error::TrySendError::Full(pending)) => {
                                guard.p = Some(pending);
                                None
                            }
                            Err(mpsc::error::TrySendError::Closed(pending)) => {
                                guard.p = Some(pending);
                                Some(Err((node, slot, Arc::clone(&worker.id))))
                            }
                        }
                    } else {
                        Some(Ok(()))
                    }
                } else {
                    None
                }
            } else {
                None
            }
        };
        match outcome {
            Some(Ok(())) => {
                shared.cache_nudge.notify_waiters();
                return;
            }
            Some(Err((node, slot, id))) => {
                retire_closed_worker(shared, node, slot, &id);
            }
            None => {}
        }
        let notified = shared.cache_nudge.notified();
        tokio::pin!(notified);
        let rest = deadline.saturating_duration_since(Instant::now());
        tokio::select! { _ = notified => {}, _ = tokio::time::sleep(rest.min(Duration::from_millis(10))) => {} }
    }
}

/// Registers owned worker resources before its future can be published.
struct WorkerLease(Arc<Shared>);

impl WorkerLease {
    fn register(shared: &Arc<Shared>) -> Self {
        let _previous = shared.live_workers.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(shared))
    }
}

impl Drop for WorkerLease {
    fn drop(&mut self) {
        let _remaining = self.0.live_workers.fetch_sub(1, Ordering::SeqCst);
    }
}

struct Worker {
    id: Arc<()>,
    admission: Arc<WorkerAdmission>,
    node_id: i32,
    throttle: Arc<BrokerThrottle>,
    conn: BrokerConn,
    data: mpsc::Receiver<Pending>,
    ctrl: mpsc::Receiver<Ctrl>,
    shared: Arc<Shared>,
    write_buf: BytesMut,
    pending: Vec<Pending>,
    /// Empty record batch returned after an acknowledgement. The next drain refills it.
    spare_batch: Vec<Pending>,
    /// Sum of [`estimate`] for `pending`. Steady-state batching reads this
    /// instead of scanning the queue.
    pending_estimate: usize,
    /// Soonest delivery deadline in `pending`.
    earliest_deadline: Option<Instant>,
    in_flight: VecDeque<InFlight>,
    fail: Option<Error>,
    compress_scratch: CompressScratch,
    /// Reused partition map and topic index for the next Produce body.
    group_scratch: ProduceGroupScratch,
    /// Reused partition index for the next Produce acknowledgement.
    ack_index: AckIndex,
    /// Reused response-slot list for the next Produce acknowledgement.
    ack_slots: Vec<Option<usize>>,
    /// Reused Produce acknowledgement rows.
    spare_acks: Vec<crate::protocol::api::ProduceAck>,
    /// Partitions requested by the in-flight Produce. Inner sets are cleared per acknowledgement.
    ack_requested: HashMap<Arc<str>, HashSet<i32>>,
    /// Partitions already accepted in that acknowledgement.
    ack_seen: HashMap<Arc<str>, HashSet<i32>>,
    /// Topic metrics from the previous acknowledgement on this connection.
    ack_tracker: Option<(Arc<str>, Arc<crate::metrics::ProduceTopicTracker>)>,
    // Keep last: struct fields drop in declaration order after the Drop body.
    // Shutdown must observe all other worker resources released before zero.
    _live: WorkerLease,
}

#[derive(Default)]
struct ProduceGroupScratch {
    /// Accepted records remain in these collections, or in `buckets`,
    /// whenever the grouping future yields.
    grouping_input: VecDeque<Pending>,
    grouping_output: Vec<(Arc<str>, i32, Vec<Pending>)>,
    grouping_topic: VecDeque<(i32, Vec<Pending>)>,
    buckets: ProduceBuckets,
    /// First group index of each topic, in first-seen order.
    topics: Vec<usize>,
    /// Group indexes for each topic, parallel to `topics`.
    parts: Vec<Vec<usize>>,
    /// Partition slots for a one-topic batch. Cleared on each use.
    partition_slots: HashMap<i32, usize>,
    /// First-seen partitions for a one-topic batch. Cleared on each use.
    partition_order: Vec<i32>,
    /// Emptied partition lists from a previous split batch.
    spare_parts: Vec<Vec<Pending>>,
    /// Group list from the previous split batch.
    spare_groups: Vec<(Arc<str>, i32, Vec<Pending>)>,
    /// Partition-slot maps from the previous mixed batch.
    spare_slots: Vec<HashMap<i32, usize>>,
    /// Per-topic partition orders from the previous mixed batch.
    spare_orders: Vec<Vec<(i32, Vec<Pending>)>>,
    /// Topic order from the previous mixed batch.
    spare_topic_order: Vec<Arc<str>>,
    /// Topic name to the group-list slot. Cleared on each mixed batch.
    topic_slots: HashMap<Arc<str>, usize>,
    /// First topic id for each name. Cleared when a multi-topic v13 body is encoded.
    topic_ids: HashMap<Arc<str>, [u8; 16]>,
    /// Sequence base already packed for each topic partition. Cleared per take.
    batch_bases: HashMap<Arc<str>, HashMap<i32, Option<i32>>>,
}

struct PendingParts {
    order: Vec<(i32, Vec<Pending>)>,
    slots: HashMap<i32, usize>,
}

type ProduceBuckets = HashMap<Arc<str>, PendingParts>;

impl ProduceGroupScratch {
    fn take_interrupted_batch(&mut self) -> Vec<Pending> {
        if self.grouping_input.is_empty()
            && self.grouping_output.is_empty()
            && self.grouping_topic.is_empty()
            && self.buckets.is_empty()
        {
            return Vec::new();
        }

        // Each partition's moved records precede its remaining input. A
        // partition's moved list has exactly one owner: the output, the topic
        // being assembled, or its bucket.
        let mut pending = Vec::from(std::mem::take(&mut self.grouping_input));
        let ungrouped = pending.len();
        for (_, _, records) in self.grouping_output.drain(..) {
            pending.extend(records);
        }
        for (_, records) in self.grouping_topic.drain(..) {
            pending.extend(records);
        }
        for (_, parts) in self.buckets.drain() {
            for (_, records) in parts.order {
                pending.extend(records);
            }
        }
        pending.rotate_left(ungrouped);
        pending
    }
}

#[derive(Default)]
struct AckIndex {
    topics: HashMap<Arc<str>, HashMap<i32, (usize, u64)>>,
    generation: u64,
    /// Topic id to the first sent name. Cleared when a multi-topic v13 response is matched.
    by_uuid: HashMap<[u8; 16], Arc<str>>,
}

impl AckIndex {
    async fn fill(&mut self, groups: &[(Arc<str>, i32, Vec<Pending>)]) {
        self.generation = self.generation.wrapping_add(1);
        let generation = self.generation;
        let one_topic = match groups.first() {
            Some((topic, _, _)) => {
                let mut same = true;
                let mut walked = 0usize;
                for (name, _, _) in groups {
                    if !Arc::ptr_eq(name, topic) {
                        same = false;
                        break;
                    }
                    walked = walked.saturating_add(1);
                    if walked == 2 * 1024 {
                        walked = 0;
                        tokio::task::yield_now().await;
                    }
                }
                same
            }
            None => false,
        };
        if one_topic {
            if let Some(topic) = groups.first().map(|(topic, _, _)| Arc::clone(topic)) {
                if !self.topics.contains_key(topic.as_ref()) {
                    let _ = self.topics.insert(Arc::clone(&topic), HashMap::new());
                }
                for chunk_start in (0..groups.len()).step_by(2 * 1024) {
                    let chunk_end = chunk_start.saturating_add(2 * 1024).min(groups.len());
                    if let (Some(chunk), Some(parts)) = (
                        groups.get(chunk_start..chunk_end),
                        self.topics.get_mut(topic.as_ref()),
                    ) {
                        for (offset, (_, part, _)) in chunk.iter().enumerate() {
                            let slot = chunk_start.saturating_add(offset);
                            match parts.get_mut(part) {
                                Some(entry) if entry.1 == generation => {}
                                Some(entry) => *entry = (slot, generation),
                                None => {
                                    let _ = parts.insert(*part, (slot, generation));
                                }
                            }
                        }
                    }
                    if chunk_end < groups.len() {
                        tokio::task::yield_now().await;
                    }
                }
            }
        } else {
            let mut walked = 0usize;
            for (slot, (topic, part, _)) in groups.iter().enumerate() {
                if let Some(parts) = self.topics.get_mut(topic.as_ref()) {
                    match parts.get_mut(part) {
                        Some(entry) if entry.1 == generation => {}
                        Some(entry) => *entry = (slot, generation),
                        None => {
                            let _ = parts.insert(*part, (slot, generation));
                        }
                    }
                } else {
                    let mut parts = HashMap::new();
                    let _ = parts.insert(*part, (slot, generation));
                    let _ = self.topics.insert(Arc::clone(topic), parts);
                }
                walked = walked.saturating_add(1);
                if walked == 2 * 1024 {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
            }
        }
        self.drop_previous_generation(generation).await;
    }

    /// Drop acknowledgement slots from the previous batch.
    ///
    /// Dropping 100,000 topics held the caller for 167 milliseconds. One
    /// partition per topic never reached the partition pause. The walk now
    /// pauses every 8,192 partitions across topics. A topic left empty is
    /// still removed. The current batch stays.
    async fn drop_previous_generation(&mut self, generation: u64) {
        let mut previous = std::mem::take(&mut self.topics);
        let mut walked = 0usize;
        for (name, mut parts) in previous.drain() {
            if parts.len() <= 2 * 1024 {
                parts.retain(|_, entry| {
                    walked = walked.saturating_add(1);
                    entry.1 == generation
                });
            } else {
                let mut kept = HashMap::new();
                for (partition, entry) in parts.drain() {
                    if entry.1 == generation {
                        let _ = kept.insert(partition, entry);
                    }
                    walked = walked.saturating_add(1);
                    if walked >= 2 * 1024 {
                        walked = 0;
                        tokio::task::yield_now().await;
                    }
                }
                parts = kept;
            }
            if !parts.is_empty() {
                let _ = self.topics.insert(name, parts);
            }
            walked = walked.saturating_add(1);
            if walked >= 2 * 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
    }

    fn get(&self, topic: &str, partition: i32) -> Option<usize> {
        let (slot, generation) = self.topics.get(topic)?.get(&partition)?;
        (*generation == self.generation).then_some(*slot)
    }
}

struct InFlight {
    correlation: i32,
    version: i16,
    // Snapshot of identities actually sent; latest metadata may describe a
    // recreated topic when an older response arrives.
    topic_ids: ProduceTopicIds,
    groups: ProduceGroups,
}

/// Topic ids carried with one Produce request.
///
/// One topic stays inline. Several topics own a vector.
enum ProduceTopicIds {
    Empty,
    One((Arc<str>, [u8; 16])),
    Many(Vec<(Arc<str>, [u8; 16])>),
}

impl ProduceTopicIds {
    fn as_slice(&self) -> &[(Arc<str>, [u8; 16])] {
        match self {
            Self::Empty => &[],
            Self::One(id) => std::slice::from_ref(id),
            Self::Many(ids) => ids,
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(_) => 1,
            Self::Many(ids) => ids.len(),
        }
    }

    fn first(&self) -> Option<&(Arc<str>, [u8; 16])> {
        self.as_slice().first()
    }

    fn from_vec(ids: Vec<(Arc<str>, [u8; 16])>) -> Self {
        match ids.len() {
            0 => Self::Empty,
            1 => match ids.into_iter().next() {
                Some(id) => Self::One(id),
                None => Self::Empty,
            },
            _ => Self::Many(ids),
        }
    }
}

struct InFlightGuard {
    shared: Arc<Shared>,
    inf: Option<InFlight>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if let Some(inf) = self.inf.take() {
            fail_groups(&self.shared, inf.groups, Error::Timeout);
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.admission.close();
        self.data.close();
        let interrupted = self.group_scratch.take_interrupted_batch();
        if !interrupted.is_empty() {
            let queued = self.pending.len();
            self.pending.extend(interrupted);
            self.pending.rotate_left(queued);
        }
        while let Ok(p) = self.data.try_recv() {
            self.pending.push(p);
        }
        if let Some(policy) = &self.shared.sticky {
            let mut policy = policy.lock();
            for p in &self.pending {
                if let Some(tag) = p.sticky {
                    policy.seal(tag);
                }
            }
        }
        if !self.shared.closed.load(Ordering::SeqCst) {
            while let Some(inf) = self.in_flight.pop_front() {
                self.requeue_sync(inf.groups);
            }
            if !self.pending.is_empty() {
                let pendings = std::mem::take(&mut self.pending);
                self.requeue_pendings_sync(pendings);
            }
        } else {
            while let Some(inflight) = self.in_flight.pop_front() {
                fail_groups(&self.shared, inflight.groups, Error::Timeout);
            }
            if !self.pending.is_empty() {
                let pendings = std::mem::take(&mut self.pending);
                for p in pendings {
                    let err = if p.retry > 0 {
                        Error::Timeout
                    } else {
                        Error::Closed
                    };
                    fail_pendings(&self.shared, vec![p], err);
                }
            }
        }
        while let Ok(c) = self.ctrl.try_recv() {
            match c {
                Ctrl::Flush(tx) | Ctrl::Close(tx) => {
                    drop(tx.send(self.take_fail()));
                }
                Ctrl::Reconnect => {}
            }
        }
    }
}

impl Worker {
    fn note_fail(&mut self, err: Error) {
        if self.fail.is_none() {
            self.fail = Some(err);
        }
    }

    fn take_fail(&mut self) -> Result<()> {
        match self.fail.take() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn pull_ready(&mut self) {
        while let Ok(p) = self.data.try_recv() {
            self.push_pending(p);
        }
    }

    fn note_deadline(&mut self, deadline: Instant) {
        self.earliest_deadline = Some(match self.earliest_deadline {
            Some(current) if current <= deadline => current,
            _ => deadline,
        });
    }

    fn push_pending(&mut self, pending: Pending) {
        self.pending_estimate = self.pending_estimate.saturating_add(estimate(&pending));
        self.note_deadline(pending.deadline);
        self.pending.push(pending);
    }

    async fn account_pending_from(&mut self, from: usize) {
        let Some(added) = self.pending.get(from..) else {
            return;
        };
        let (extra, earliest) = fold_pending_estimates(added, self.earliest_deadline).await;
        self.pending_estimate = self.pending_estimate.saturating_add(extra);
        self.earliest_deadline = earliest;
    }

    fn take_all_pending(&mut self) -> Vec<Pending> {
        self.pending_estimate = 0;
        self.earliest_deadline = None;
        std::mem::take(&mut self.pending)
    }

    async fn queued_batch_ready(&self) -> bool {
        if let Some(first) = self.pending.first() {
            if let Some(base) = first.batch_base_seq {
                let need = first.batch_len;
                let count = count_leading_sequence(&self.pending, base).await;
                return count >= need;
            }
        }
        self.pending.len() >= self.shared.cfg.batch_records
            || self.pending_estimate >= self.shared.cfg.produce_batch_bytes()
    }

    async fn refresh_earliest_deadline(&mut self, removed: Instant) {
        if self.earliest_deadline == Some(removed) {
            self.earliest_deadline = earliest_queued_deadline(&self.pending).await;
        }
    }

    async fn drain_pending(&mut self, n: usize) -> Vec<Pending> {
        // Keep the records and accounting in the worker across both scans so
        // dropping this future leaves them available to the worker's cleanup.
        let (selected, retained) = self.pending.split_at(n);
        let mut pending_estimate = self.pending_estimate;
        let mut earliest_deadline = self.earliest_deadline;
        let mut refresh_deadline = false;
        let mut walked = 0usize;
        for pending in selected {
            pending_estimate = pending_estimate.saturating_sub(estimate(pending));
            if earliest_deadline == Some(pending.deadline) {
                refresh_deadline = true;
            }
            walked = walked.saturating_add(1);
            if walked == 8 * 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        if refresh_deadline {
            earliest_deadline = earliest_queued_deadline(retained).await;
        }

        let batch = fill_spare(&mut self.spare_batch, &mut self.pending, n);
        self.pending_estimate = pending_estimate;
        self.earliest_deadline = earliest_deadline;
        batch
    }

    async fn recompute_pending_estimate(&mut self) {
        let (total, earliest) = fold_pending_estimates(&self.pending, None).await;
        self.pending_estimate = total;
        self.earliest_deadline = earliest;
    }

    fn sticky_complete(&self) -> bool {
        let Some(policy) = &self.shared.sticky else {
            return true;
        };
        let Some(tag) = self.pending.first().and_then(|p| p.sticky) else {
            return true;
        };
        if tag.id == 0 {
            return true;
        }
        let policy = policy.lock();
        policy.cancelled(tag)
            || (policy.owned_by(tag, &self.id)
                && self
                    .pending
                    .iter()
                    .filter(|p| p.sticky.is_some_and(|member| member.id == tag.id))
                    .count()
                    >= policy.members(tag))
    }

    async fn requeue_displaced_sticky(&mut self) {
        let shared = Arc::clone(&self.shared);
        let Some(policy) = &shared.sticky else {
            return;
        };
        let pending = std::mem::take(&mut self.pending);
        let (retained, displaced) = partition_pending(pending, |record| {
            record.sticky.is_some_and(|tag| {
                let policy = policy.lock();
                !policy.cancelled(tag) && !policy.owned_by(tag, &self.id)
            })
        })
        .await;
        self.pending = retained;
        self.recompute_pending_estimate().await;
        if !displaced.is_empty() {
            self.requeue_pendings(displaced).await;
        }
    }

    async fn take_sticky_batch(&mut self) -> Vec<Pending> {
        let shared = Arc::clone(&self.shared);
        loop {
            self.pull_ready();
            self.purge_expired_pending().await;
            self.requeue_displaced_sticky().await;
            if self.pending.is_empty() {
                return Vec::new();
            }
            let mut sealed: Option<(bool, u128, Vec<Pending>)> = None;
            let mut singleton: Option<Pending> = None;
            let counted = {
                let cluster = shared.cluster.lock();
                let Some(policy) = &shared.sticky else {
                    return Vec::new();
                };
                let mut policy = policy.lock();
                // Every committed admission is now visible. Holding the policy
                // lock prevents extending a tail while its actual drain seals it.
                self.pull_ready();
                let Some(tag) = self.pending.first().and_then(|p| p.sticky) else {
                    return Vec::new();
                };
                if tag.id == 0 {
                    if policy.cancelled(tag)
                        || (policy.owned_by(tag, &self.id) && policy.members(tag) <= 1)
                    {
                        let _cancelled = policy.cancelled(tag);
                        policy.drain(tag, &cluster);
                        let Some(pending) = self.pending.drain(..1).next() else {
                            return Vec::new();
                        };
                        self.pending_estimate =
                            self.pending_estimate.saturating_sub(estimate(&pending));
                        singleton = Some(pending);
                    }
                    None
                } else {
                    Some((
                        tag,
                        policy.members(tag),
                        policy.cancelled(tag),
                        policy.owned_by(tag, &self.id),
                    ))
                }
            };
            if let Some(pending) = singleton {
                let deadline = pending.deadline;
                self.refresh_earliest_deadline(deadline).await;
                return vec![pending];
            }
            if let Some((tag, members, cancelled, owned)) = counted {
                let count = count_sticky_id(&self.pending, tag.id).await;
                if cancelled || (owned && count >= members) {
                    let cluster = shared.cluster.lock();
                    let Some(policy) = &shared.sticky else {
                        return Vec::new();
                    };
                    let mut policy = policy.lock();
                    let still = self.pending.first().and_then(|p| p.sticky) == Some(tag)
                        && (policy.cancelled(tag)
                            || (policy.owned_by(tag, &self.id) && count >= policy.members(tag)));
                    if still {
                        let cancelled = policy.cancelled(tag);
                        policy.drain(tag, &cluster);
                        let pending = std::mem::take(&mut self.pending);
                        sealed = Some((cancelled, tag.id, pending));
                    }
                }
            }
            if let Some((cancelled, tag_id, pending)) = sealed {
                let (retained, mut batch) = partition_pending(pending, |record| {
                    record.sticky.is_some_and(|member| member.id == tag_id)
                })
                .await;
                self.pending = retained;
                self.recompute_pending_estimate().await;
                if cancelled {
                    self.fail_kept_batch(batch, Error::Timeout).await;
                    continue;
                }
                batch.sort_by_key(|p| p.sticky.map_or(0, |tag| tag.index));
                return batch;
            }
            // A retry may be in transit or expire in another actor. Its terminal
            // callback shrinks membership and wakes this wait. No busy linger loop.
            let notified = shared.cache_nudge.notified();
            tokio::pin!(notified);
            let rest = self
                .earliest_pending_deadline()
                .map_or(Duration::from_millis(10), |deadline| {
                    deadline.saturating_duration_since(Instant::now())
                });
            tokio::select! {
                n = self.data.recv_many(&mut self.pending, shared.cfg.batch_records.max(1)) => {
                    if n == 0 { return Vec::new(); }
                    self.account_pending_from(self.pending.len().saturating_sub(n))
                        .await;
                }
                _ = notified => {}
                _ = tokio::time::sleep(rest.min(Duration::from_millis(10))) => {}
            }
        }
    }

    fn record_expired(&self, pending: &Pending, now: Instant) -> bool {
        now >= pending.deadline
            || pending.sticky.is_some_and(|tag| {
                self.shared
                    .sticky
                    .as_ref()
                    .is_some_and(|policy| policy.lock().cancelled(tag))
            })
    }

    async fn purge_expired_pending(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let now = Instant::now();
        let Some(first) = self.first_expired_pending(now).await else {
            return;
        };
        // One pass from the first expired record. Survivors stay in order.
        let mut expired = Vec::new();
        let mut walked = 0usize;
        for pending in self.pending.split_off(first) {
            if self.record_expired(&pending, now) {
                expired.push(pending);
            } else {
                self.pending.push(pending);
            }
            walked = walked.saturating_add(1);
            if walked == 8 * 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        if !expired.is_empty() {
            self.recompute_pending_estimate().await;
            self.fail_kept_batch(expired, Error::Timeout).await;
        }
    }

    async fn first_expired_pending(&self, now: Instant) -> Option<usize> {
        let mut index = 0usize;
        let mut walked = 0usize;
        while index < self.pending.len() {
            if self
                .pending
                .get(index)
                .is_some_and(|pending| self.record_expired(pending, now))
            {
                return Some(index);
            }
            index = index.saturating_add(1);
            walked = walked.saturating_add(1);
            if walked == 8 * 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        None
    }

    fn earliest_pending_deadline(&self) -> Option<Instant> {
        self.earliest_deadline
    }

    /// Delay until the worker should wake for linger or a delivery deadline.
    ///
    /// An elapsed linger on a partial batch used to report zero. That sleep is
    /// ready immediately, so the biased worker select never yields and a later
    /// record cannot arrive.
    fn worker_wake_delay(
        linger: Duration,
        linger_start: Option<Instant>,
        deadline: Option<Instant>,
        now: Instant,
    ) -> Option<Duration> {
        let linger_left = linger_start.map(|start| {
            let elapsed = now.saturating_duration_since(start);
            linger.saturating_sub(elapsed)
        });
        let until_deadline = deadline.map(|deadline| deadline.saturating_duration_since(now));
        let delay = match (linger_left, until_deadline) {
            (Some(left), Some(until)) if left.is_zero() => until,
            (Some(left), Some(until)) => left.min(until),
            (Some(left), None) => left,
            (None, Some(until)) => until,
            (None, None) => return None,
        };
        if delay.is_zero() {
            None
        } else {
            Some(delay)
        }
    }

    fn new_linger_start(&self) -> Option<Instant> {
        self.pending.first().map(|first| {
            // retry_one already waited for the retry backoff. A new worker
            // must not charge the same record another full linger interval.
            if first.retry > 0 {
                first.queued_at
            } else {
                Instant::now()
            }
        })
    }

    fn linger_expired(&self, start: Option<Instant>) -> bool {
        let linger = self.shared.cfg.linger;
        if self.pending.is_empty() {
            return false;
        }
        if linger.is_zero() {
            return true;
        }
        start.map(|s| s.elapsed() >= linger).unwrap_or(false)
    }

    async fn can_fire(&self, linger_start: Option<Instant>) -> bool {
        if self.pending.is_empty() {
            return false;
        }
        if self.in_flight.len() >= self.shared.cfg.max_in_flight
            || self.throttle.remaining().is_some()
        {
            return false;
        }
        if !self.sticky_complete() {
            return false;
        }
        if let Some(first) = self
            .pending
            .first()
            .filter(|_| self.shared.sticky.is_none())
        {
            if let Some(base) = first.batch_base_seq {
                let need = first.batch_len;
                let count = count_leading_sequence(&self.pending, base).await;
                return count >= need;
            }
        }
        // Zero linger is ready as soon as a record is queued. Checking it
        // first skips a size scan of the whole pending queue.
        self.linger_expired(linger_start) || self.queued_batch_ready().await
    }

    async fn run(mut self) {
        let admission = Arc::clone(&self.admission);
        let retired = admission.closed.notified();
        tokio::pin!(retired);
        let _registered = retired.as_mut().enable();
        let mut linger_start: Option<Instant> = None;
        // One timer for linger and delivery deadlines. Resetting it avoids a
        // new sleep registration on every wait.
        let mut linger_timer = std::pin::pin!(tokio::time::sleep(Duration::ZERO));
        loop {
            if !admission.accepting.load(Ordering::Acquire) {
                break;
            }
            if self.shared.closed.load(Ordering::SeqCst)
                && self.pending.is_empty()
                && self.in_flight.is_empty()
            {
                break;
            }
            if self.conn.is_closed() && self.pending.is_empty() && self.in_flight.is_empty() {
                break;
            }
            self.pull_ready();
            self.purge_expired_pending().await;
            self.requeue_displaced_sticky().await;
            if self.pending.is_empty() || linger_start.is_none() {
                linger_start = self.new_linger_start();
            }
            if self.can_fire(linger_start).await {
                if let Err(e) = self.fire().await {
                    self.note_fail(e);
                }
                self.purge_expired_pending().await;
                linger_start = self.new_linger_start();
                continue;
            }

            if self.in_flight.len() >= self.shared.cfg.max_in_flight
                || (!self.in_flight.is_empty()
                    && (self.pending.is_empty() || self.throttle.remaining().is_some()))
            {
                if let Err(e) = self.wait_one().await {
                    self.fail_kept_inflight(clone_err(&e)).await;
                    self.note_fail(e);
                }
                continue;
            }

            let rec_limit = self.shared.cfg.batch_records;
            let room = rec_limit.saturating_sub(self.pending.len()).max(1);
            let linger = self.shared.cfg.linger;
            let wait_linger =
                linger_start.filter(|_| !linger.is_zero() && !self.pending.is_empty());

            let now = Instant::now();
            // A completed linger must not spin while a broker is muted. The
            // original delivery deadline still wakes us to expire queued work.
            // A zero delay is not a timer: an immediately ready sleep wins the
            // biased select every poll and never yields, so a later record
            // cannot arrive and a deadline cannot move.
            let next_wake = if !self.sticky_complete() {
                Worker::worker_wake_delay(
                    Duration::ZERO,
                    None,
                    self.earliest_pending_deadline(),
                    now,
                )
            } else if let Some(rest) = self.throttle.remaining() {
                let until_quota = now + rest;
                let until = self
                    .earliest_pending_deadline()
                    .map(|deadline| deadline.min(until_quota))
                    .unwrap_or(until_quota);
                Worker::worker_wake_delay(Duration::ZERO, None, Some(until), now)
            } else {
                Worker::worker_wake_delay(
                    linger,
                    wait_linger,
                    self.earliest_pending_deadline(),
                    now,
                )
            };

            let wake_shared = Arc::clone(&self.shared);
            if let Some(delay) = next_wake {
                linger_timer
                    .as_mut()
                    .reset(tokio::time::Instant::now() + delay);
            }
            tokio::select! {
                biased;
                () = retired.as_mut() => break,
                _ = wake_shared.cache_nudge.notified(), if wake_shared.sticky.is_some() => {}
                n = self.data.recv_many(&mut self.pending, room) => {
                    self.account_pending_from(self.pending.len().saturating_sub(n))
                        .await;
                    if n == 0 {
                        self.pull_ready();
                        self.drain_inflight().await;
                        break;
                    }
                    self.purge_expired_pending().await;
                    if linger_start.is_none() {
                        linger_start = self.new_linger_start();
                    }
                }
                c = self.ctrl.recv() => {
                    match c {
                        None => {
                            self.pull_ready();
                            self.drain_inflight().await;
                            break;
                        }
                        Some(Ctrl::Reconnect) => {
                            self.reconnect_if_idle().await;
                        }
                        Some(c) => {
                            let close = matches!(&c, Ctrl::Close(_));
                            self.pull_ready();
                            self.drain_inflight().await;
                            match c {
                                Ctrl::Flush(tx) | Ctrl::Close(tx) => {
                                    drop(tx.send(self.take_fail()));
                                }
                                Ctrl::Reconnect => {}
                            }
                            linger_start = None;
                            if close {
                                break;
                            }
                        }
                    }
                }
                _ = linger_timer.as_mut(), if next_wake.is_some() => {
                    self.purge_expired_pending().await;
                }
                ready = linger_socket_left(&mut self.conn, !self.in_flight.is_empty()), if !self.conn.is_closed() => {
                    if self.in_flight.is_empty() {
                        // Linger has not sent yet. A broker that closes cannot
                        // take the next Produce. A queued response is not that
                        // close; replacing the socket would drop a live broker.
                        drop(ready);
                        self.conn.close();
                        let addr = self.conn.addr().to_string();
                        if let Ok(mut conn) = open_produce_socket(&self.shared, &addr).await {
                            if conn.produce_version() >= 0 {
                                self.conn = conn;
                            } else {
                                retire_produce_conn(&mut conn).await;
                            }
                        }
                    } else {
                        let read = match ready {
                            Ok(()) => self.wait_one().await,
                            Err(error) => Err(error),
                        };
                        if let Err(error) = read {
                            self.fail_kept_inflight(clone_err(&error)).await;
                            self.note_fail(error);
                        }
                    }
                }
            }
        }
    }

    async fn reconnect_if_idle(&mut self) {
        if !self.in_flight.is_empty()
            || self.conn.is_closed()
            || !self.conn.idle_expired(self.shared.cfg.connections_max_idle)
        {
            return;
        }
        let addr = self.conn.addr().to_string();
        if let Ok(mut conn) = open_produce_socket(&self.shared, &addr).await {
            if conn.produce_version() >= 0 {
                retire_produce_conn(&mut self.conn).await;
                self.conn = conn;
            } else {
                retire_produce_conn(&mut conn).await;
            }
        }
    }

    async fn fire(&mut self) -> Result<()> {
        // Flush/close call fire directly, so they must also respect the quota.
        // Existing responses remain readable while new sends are muted. Sleep
        // is cancellation-safe: shutdown aborts workers at its original budget.
        loop {
            self.purge_expired_pending().await;
            if self.pending.is_empty() {
                return Ok(());
            }
            let Some(rest) = self.throttle.remaining() else {
                break;
            };
            if !self.in_flight.is_empty() {
                if let Err(e) = self.wait_one().await {
                    self.fail_kept_inflight(clone_err(&e)).await;
                    return Err(e);
                }
                continue;
            }
            let rest = self.earliest_pending_deadline().map_or(rest, |dl| {
                rest.min(dl.saturating_duration_since(Instant::now()))
            });
            // Flush waits out the quota here, off the worker select. A broker
            // that leaves during that wait must be replaced before the quota ends.
            tokio::select! {
                biased;
                // A queued response must not complete this arm. Polling it
                // again would spin and never yield, so a later close could
                // not replace the socket before the quota ends.
                _ = self.conn.peer_left(), if !self.conn.is_closed() => {
                    self.conn.close();
                    let addr = self.conn.addr().to_string();
                    if let Ok(mut conn) = open_produce_socket(&self.shared, &addr).await {
                        if conn.produce_version() >= 0 {
                            self.conn = conn;
                        } else {
                            retire_produce_conn(&mut conn).await;
                        }
                    }
                }
                _ = tokio::time::sleep(rest) => {}
            }
        }
        self.purge_expired_pending().await;
        if self.pending.is_empty() {
            return Ok(());
        }
        if self.conn.is_closed() {
            let _retired = retire_worker_nudge(&self.shared, self.node_id, &self.id);
            let pending = self.take_all_pending();
            self.requeue_pendings(pending).await;
            while let Some(remaining) = self.in_flight.pop_front() {
                self.requeue(remaining.groups).await;
            }
            return Ok(());
        }
        if self.in_flight.is_empty() && self.conn.idle_expired(self.shared.cfg.connections_max_idle)
        {
            let addr = self.conn.addr().to_string();
            match open_produce_socket(&self.shared, &addr).await {
                Ok(c) if c.produce_version() >= 0 => {
                    retire_produce_conn(&mut self.conn).await;
                    self.conn = c;
                }
                Ok(mut c) => {
                    retire_produce_conn(&mut c).await;
                    let e = Error::Unsupported(format!(
                        "broker at {addr} does not support usable Produce v3-13"
                    ));
                    let pending = self.take_all_pending();
                    self.fail_kept_batch(pending, clone_err(&e)).await;
                    self.note_fail(e.clone());
                    return Err(e);
                }
                Err(e) => {
                    let pending = self.take_all_pending();
                    if e.is_retriable() {
                        let _retired = retire_worker_nudge(&self.shared, self.node_id, &self.id);
                        self.requeue_pendings(pending).await;
                        return Ok(());
                    }
                    self.fail_kept_batch(pending, clone_err(&e)).await;
                    self.note_fail(e.clone());
                    return Err(e);
                }
            }
        }
        let batch: Vec<Pending> = if self.shared.sticky.is_some() {
            self.take_sticky_batch().await
        } else {
            let n = take_count_in(
                &self.pending,
                self.shared.cfg.batch_records,
                self.shared.cfg.produce_batch_bytes(),
                &mut self.group_scratch.batch_bases,
            )
            .await;
            self.drain_pending(n).await
        };
        if let Some(p) = batch.iter().find(|p| p.rec.partition.is_none()) {
            let e = Error::protocol(format!("produce without partition topic={}", p.rec.topic));
            self.fail_kept_batch(batch, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }
        let batch_deadline = batch
            .iter()
            .map(|p| p.deadline)
            .min()
            .unwrap_or_else(|| Instant::now() + self.shared.cfg.delivery_timeout);
        let now = now_ms();
        let (mut groups, shell) = group_pending(batch, &mut self.group_scratch).await;
        self.park_batch(shell);
        if groups.is_empty() {
            return Ok(());
        }
        let version = self.conn.produce_version();
        let topic_ids = if version >= 13 {
            let identities = {
                let shared_topic = groups.first().and_then(|(topic, _, _)| {
                    let shared = groups.iter().all(|(name, _, _)| Arc::ptr_eq(name, topic));
                    shared.then(|| Arc::clone(topic))
                });
                if let Some(topic) = shared_topic {
                    let admitted_id = groups
                        .first()
                        .and_then(|(_, _, pendings)| pendings.first())
                        .and_then(|pending| pending.sticky)
                        .and_then(|tag| tag.identity);
                    let id = admitted_id.or_else(|| {
                        self.shared
                            .cluster
                            .lock()
                            .topic_ids
                            .get(topic.as_ref())
                            .copied()
                            .filter(|id| *id != [0; 16])
                    });
                    match id {
                        Some(id) => Ok(ProduceTopicIds::One((topic, id))),
                        None => Err(Error::Unsupported(format!(
                            "Produce v13 missing nonzero Metadata topic ID for {topic}"
                        ))),
                    }
                } else {
                    let cluster = self.shared.cluster.lock();
                    let resolved = groups.iter().map(|(topic, _, pendings)| {
                        let admitted_id = pendings
                            .first()
                            .and_then(|pending| pending.sticky)
                            .and_then(|tag| tag.identity);
                        let id = admitted_id.or_else(|| {
                            cluster
                                .topic_ids
                                .get(topic.as_ref())
                                .copied()
                                .filter(|id| *id != [0; 16])
                        });
                        (topic, id)
                    });
                    collect_produce_topic_ids(resolved)
                        .map(ProduceTopicIds::from_vec)
                        .map_err(|topic| {
                            Error::Unsupported(format!(
                                "Produce v13 missing nonzero Metadata topic ID for {topic}"
                            ))
                        })
                }
            };
            match identities {
                Ok(ids) => ids,
                Err(error) => {
                    self.fail_kept_groups(groups, clone_err(&error)).await;
                    self.note_fail(error.clone());
                    return Err(error);
                }
            }
        } else {
            ProduceTopicIds::Empty
        };
        let producer_id = self.shared.producer_id.load(Ordering::SeqCst);
        let producer_epoch = self.shared.producer_epoch.load(Ordering::SeqCst);
        let epoch_gen = self.shared.epoch_gen.load(Ordering::SeqCst);
        assign_sequences(&mut groups, producer_id, &self.shared.seqs, epoch_gen).await;

        let fault = {
            let mut g = self.shared.pre_send_fault.lock();
            match *g {
                None => None,
                Some((f, None)) => {
                    *g = None;
                    Some(f)
                }
                Some((f, Some(1))) => {
                    *g = None;
                    Some(f)
                }
                Some((f, Some(count))) => {
                    *g = Some((f, Some(count - 1)));
                    Some(f)
                }
            }
        };
        if fault == Some(PreSendFault::TxnPartition) {
            let e = Error::broker(
                crate::error::OPERATION_NOT_ATTEMPTED,
                "injected transaction partition failure",
            );
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }
        if let Err(e) = self.add_txn_partitions(&groups).await {
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }
        let transactional_id = if self.shared.in_txn.load(Ordering::SeqCst) {
            self.shared.cfg.transactional_id.as_deref()
        } else {
            None
        };

        let version = self.conn.produce_version();
        let acks = self.shared.cfg.acks;
        let timeout_ms =
            i32::try_from(self.shared.cfg.request_timeout.as_millis()).unwrap_or(i32::MAX);
        let compression = self.shared.cfg.compression;
        #[cfg(feature = "zstd")]
        self.compress_scratch
            .set_zstd_level(self.shared.cfg.zstd_level);
        #[cfg(feature = "zstd")]
        self.compress_scratch
            .set_zstd_max_batch_bytes(self.shared.cfg.max_request_size);
        self.write_buf.clear();
        self.write_buf.put_i32(0);
        let correlation = self.conn.next_correlation();

        if fault == Some(PreSendFault::Encode) {
            let e = Error::protocol("injected produce encode failure");
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }
        if let Err(e) = encode_request_header_fields(
            &mut self.write_buf,
            PRODUCE,
            version,
            correlation,
            Some(self.conn.client_id()),
        ) {
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }
        if let Err(e) = encode_produce_body_async(
            &mut self.write_buf,
            version,
            acks,
            timeout_ms,
            &mut groups,
            topic_ids.as_slice(),
            compression,
            now,
            producer_id,
            producer_epoch,
            transactional_id,
            &mut self.compress_scratch,
            &mut self.group_scratch,
        )
        .await
        {
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }
        let size =
            match crate::protocol::buf::i32_from_usize(self.write_buf.len().saturating_sub(4)) {
                Ok(s) => s,
                Err(e) => {
                    rollback_sequences(&groups, producer_id, &self.shared.seqs);
                    self.fail_kept_groups(groups, clone_err(&e)).await;
                    self.note_fail(e.clone());
                    return Err(e);
                }
            };
        if let Err(e) = crate::protocol::buf::patch_i32(&mut self.write_buf, 0, size) {
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }

        if fault == Some(PreSendFault::Write) {
            let e = Error::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "injected socket write failure",
            ));
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }
        if fault == Some(PreSendFault::WriteRetriable) {
            let _retired = retire_worker_nudge(&self.shared, self.node_id, &self.id);
            self.requeue(groups).await;
            return Ok(());
        }
        let now_inst = Instant::now();
        if now_inst >= batch_deadline {
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, Error::Timeout).await;
            return Ok(());
        }
        let write_timeout = self
            .shared
            .cfg
            .request_timeout
            .min(batch_deadline.saturating_duration_since(now_inst));
        if let Err(e) = self
            .conn
            .write_all_timeout(&self.write_buf, write_timeout)
            .await
        {
            if e.is_retriable() {
                let _retired = retire_worker_nudge(&self.shared, self.node_id, &self.id);
                self.requeue(groups).await;
                while let Some(remaining) = self.in_flight.pop_front() {
                    self.requeue(remaining.groups).await;
                }
                let pending = self.take_all_pending();
                self.requeue_pendings(pending).await;
                return Ok(());
            }
            rollback_sequences(&groups, producer_id, &self.shared.seqs);
            self.fail_kept_groups(groups, clone_err(&e)).await;
            self.note_fail(e.clone());
            return Err(e);
        }

        if acks == 0 {
            complete_acks0(&self.shared, groups, &mut self.ack_tracker).await;
            return Ok(());
        }
        self.in_flight.push_back(InFlight {
            correlation,
            version,
            topic_ids,
            groups,
        });
        Ok(())
    }

    async fn wait_one(&mut self) -> Result<()> {
        let Some(inf) = self.in_flight.pop_front() else {
            return Ok(());
        };
        let mut guard = InFlightGuard {
            shared: Arc::clone(&self.shared),
            inf: Some(inf),
        };
        let (correlation, version, batch_deadline) = match guard.inf.as_ref() {
            Some(inf) => {
                let dl = inf
                    .groups
                    .iter()
                    .flat_map(|(_, _, ps)| ps.iter())
                    .map(|p| p.deadline)
                    .min()
                    .unwrap_or_else(|| Instant::now() + self.shared.cfg.delivery_timeout);
                (inf.correlation, inf.version, dl)
            }
            None => (
                0,
                self.conn.produce_version(),
                Instant::now() + self.shared.cfg.delivery_timeout,
            ),
        };
        let now = Instant::now();
        let timeout = if now >= batch_deadline {
            Duration::ZERO
        } else {
            self.shared
                .cfg
                .request_timeout
                .min(batch_deadline.saturating_duration_since(now))
        };
        let body = match self
            .conn
            .read_response(PRODUCE, version, correlation, timeout)
            .await
        {
            Ok(b) => b,
            Err(e) => {
                if let Some(inf) = guard.inf.take() {
                    if e.is_retriable() {
                        let _retired = retire_worker_nudge(&self.shared, self.node_id, &self.id);
                        self.requeue(inf.groups).await;
                        while let Some(remaining) = self.in_flight.pop_front() {
                            self.requeue(remaining.groups).await;
                        }
                        let pending = self.take_all_pending();
                        self.requeue_pendings(pending).await;
                        return Ok(());
                    }
                    self.fail_kept_groups(inf.groups, clone_err(&e)).await;
                }
                return Err(e);
            }
        };
        let mut body = body;
        if version >= 13 {
            if let Some(inf) = guard.inf.as_ref() {
                if inf.topic_ids.len() > 1 {
                    fill_ids_by_uuid(inf.topic_ids.as_slice(), &mut self.ack_index.by_uuid).await;
                }
            }
        }
        let by_uuid = &self.ack_index.by_uuid;
        let requested = &mut self.ack_requested;
        let seen = &mut self.ack_seen;
        let mut acks = std::mem::take(&mut self.spare_acks);
        let decoded = async {
            let (endpoints, throttle) =
                decode_produce_acks_into_cooperative(&mut body, version, &mut acks).await?;
            if version >= 13 {
                let inf = guard
                    .inf
                    .as_ref()
                    .ok_or_else(|| Error::protocol("missing Produce request identity snapshot"))?;
                if let Some((name, sent)) =
                    inf.topic_ids.first().filter(|_| inf.topic_ids.len() == 1)
                {
                    if let [(topic, partition, _)] = inf.groups.as_slice() {
                        if Arc::ptr_eq(topic, name) || topic.as_ref() == name.as_ref() {
                            sole_partition_acks(*partition, sent, &acks)?;
                        } else if !acks.is_empty() {
                            Err(Error::protocol(
                                "Produce v13 unsolicited or duplicate partition response",
                            ))?;
                        }
                    } else {
                        fill_ack_topics(&inf.groups, Some(name), requested).await;
                        clear_ack_parts(seen);
                        let mut walked = 0usize;
                        for ack in &acks {
                            if *sent == [0; 16] || ack.topic_id == [0; 16] || ack.topic_id != *sent
                            {
                                Err(Error::protocol(
                                    "Produce v13 response UUID is absent from sent snapshot",
                                ))?;
                            }
                            let known = requested
                                .get(name.as_ref())
                                .is_some_and(|parts| parts.contains(&ack.partition));
                            if !known || !ack_partition_is_new(seen, name, ack.partition) {
                                Err(Error::protocol(
                                    "Produce v13 unsolicited or duplicate partition response",
                                ))?;
                            }
                            walked = walked.saturating_add(1);
                            if walked == 8 * 1024 {
                                walked = 0;
                                tokio::task::yield_now().await;
                            }
                        }
                    }
                } else {
                    solicited_v13_acks(&inf.groups, &acks, by_uuid, requested, seen).await?;
                }
            }
            Ok((endpoints, throttle))
        }
        .await;
        let (endpoints, throttle_ms) = match decoded {
            Ok(r) => r,
            Err(e) => {
                self.spare_acks = acks;
                if let Some(inf) = guard.inf.take() {
                    self.fail_kept_groups(inf.groups, clone_err(&e)).await;
                }
                return Err(e);
            }
        };
        let responses = acks;
        // Apache ProduceResponse.shouldClientThrottle: older versions already
        // wait at the server. Publish the quota before any delivery completes.
        if version >= 6 {
            self.shared.throttle_metrics.observe(throttle_ms);
            self.throttle.observe(throttle_ms);
        }
        let Some(inf) = guard.inf.take() else {
            return Ok(());
        };
        if !endpoints.is_empty() {
            let mut start = 0usize;
            while start < endpoints.len() {
                let end = start.saturating_add(8 * 1024).min(endpoints.len());
                if let Some(slice) = endpoints.get(start..end) {
                    self.shared.cluster.lock().apply_node_endpoints(slice);
                }
                start = end;
                if start < endpoints.len() {
                    tokio::task::yield_now().await;
                }
            }
        }
        let mut slots = std::mem::take(&mut self.ack_slots);
        slots.clear();
        if inf.groups.len() == 1 {
            let found = if let Some((topic, part, _)) = inf.groups.first() {
                match first_matching_ack(
                    version,
                    &responses,
                    topic,
                    *part,
                    inf.topic_ids.as_slice(),
                    &self.ack_index.by_uuid,
                ) {
                    Ok(found) => found,
                    Err(error) => {
                        self.ack_slots = slots;
                        self.spare_acks = responses;
                        self.fail_kept_groups(inf.groups, clone_err(&error)).await;
                        return Err(error);
                    }
                }
            } else {
                None
            };
            slots.push(found);
        } else {
            self.ack_index.fill(&inf.groups).await;
            slots.resize_with(inf.groups.len(), || None);
            let ack_ids =
                (version >= 13 && inf.topic_ids.len() > 1).then_some(&self.ack_index.by_uuid);
            if let Err(error) = place_produce_ack_slots(
                &self.ack_index,
                &responses,
                &mut slots,
                version,
                inf.topic_ids.as_slice(),
                ack_ids,
            )
            .await
            {
                self.ack_slots = slots;
                self.spare_acks = responses;
                self.fail_kept_groups(inf.groups, clone_err(&error)).await;
                return Err(error);
            }
        }
        let mut first_err: Option<Error> = None;
        let OpenedProduceGroups { one, mut shell } = inf.groups.into_one_many();
        {
            let mut grouped = one.into_iter().chain(shell.drain(..));
            for (found_at, (topic, part, pendings)) in slots.drain(..).zip(&mut grouped) {
                let found = found_at.and_then(|at| responses.get(at));
                match found {
                    None => {
                        let e = Error::protocol("missing produce response");
                        self.fail_kept_batch(pendings, clone_err(&e)).await;
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                    Some(r) if r.error_code != 0 => {
                        let e = Error::broker(r.error_code, format!("{topic}-{part}"));
                        // UNKNOWN_TOPIC_ID refresh is producer-private; it does
                        // not change the public Error retry category contract.
                        if e.is_retriable() || r.error_code == error::UNKNOWN_TOPIC_ID {
                            let applied = r.error_code != error::UNKNOWN_TOPIC_ID
                                && r.current_leader_id >= 0
                                && self.shared.cluster.lock().apply_current_leader(
                                    topic.as_ref(),
                                    part,
                                    r.current_leader_id,
                                    r.current_leader_epoch,
                                );
                            let mut pendings = pendings;
                            if applied {
                                drop_fast_topic(&self.shared, topic.as_ref());
                                let n_conn = self.shared.cfg.connections.max(1);
                                let slot = usize::try_from(part).unwrap_or(0) % n_conn;
                                try_nudge_slot(&self.shared.connect_tx, r.current_leader_id, slot);
                                for p in &mut pendings {
                                    p.skip_meta_refresh = true;
                                }
                            } else {
                                invalidate_cached_topic(&self.shared, topic.as_ref());
                                // No meta_tx nudge: the requeued batch's
                                // first pending owns the refresh (KL09-28),
                                // so a nudge here would be a duplicate RPC
                                // per faulted batch.
                            }
                            self.requeue_pendings(pendings).await;
                        } else if r.error_code == error::UNKNOWN_PRODUCER_ID
                            && self.shared.cfg.transactional_id.is_none()
                            && self.shared.producer_id.load(Ordering::SeqCst) >= 0
                        {
                            // Nontransactional idempotent recovery (KL03-09):
                            // a local epoch bump while the epoch can advance,
                            // a brand-new producer identity once it is
                            // exhausted. The transactional fencing path below
                            // is untouched: this never serves as fencing
                            // recovery.
                            if self.shared.producer_epoch.load(Ordering::SeqCst) == i16::MAX {
                                match renew_nontransactional_identity(&self.shared).await {
                                    Ok(()) => {
                                        let mut pendings = pendings;
                                        for p in &mut pendings {
                                            p.skip_meta_refresh = true;
                                        }
                                        self.requeue_pendings(pendings).await;
                                    }
                                    Err(renew_err) => {
                                        self.fail_kept_batch(pendings, clone_err(&renew_err)).await;
                                        if first_err.is_none() {
                                            first_err = Some(renew_err);
                                        }
                                    }
                                }
                            } else {
                                self.shared.bump_idempotent_epoch();
                                let mut pendings = pendings;
                                for p in &mut pendings {
                                    p.skip_meta_refresh = true;
                                }
                                self.requeue_pendings(pendings).await;
                            }
                        } else if self.shared.cfg.transactional_id.is_some() {
                            // Java `maybeTransitionToErrorState` (KL03-10):
                            // fencing/authorization/identity errors fence the
                            // producer (fatal); every other failed batch makes
                            // the open transaction abort-required. Retriable
                            // codes were requeued above. The epoch-bump flag is
                            // Java `clientSideEpochBumpRequired`: only when the
                            // client bump path exists (classic coordinators);
                            // transaction V2 bumps server-side in `EndTxn`.
                            match classify_produce_error(r.error_code) {
                                TxnErrorDisposition::Fatal => {
                                    self.shared.set_txn_fatal(clone_err(&e));
                                }
                                TxnErrorDisposition::Abortable | TxnErrorDisposition::Retriable => {
                                    self.shared.set_txn_abortable(clone_err(&e));
                                    if client_epoch_bump_capable(
                                        self.shared.init_producer_id_version,
                                        self.shared.end_txn_version,
                                    ) {
                                        self.shared
                                            .epoch_bump_required
                                            .store(true, Ordering::SeqCst);
                                    }
                                }
                            }
                            self.fail_kept_batch(pendings, clone_err(&e)).await;
                            if first_err.is_none() {
                                first_err = Some(e);
                            }
                        } else {
                            self.fail_kept_batch(pendings, clone_err(&e)).await;
                            if first_err.is_none() {
                                first_err = Some(e);
                            }
                        }
                    }
                    Some(r) => {
                        let mut pendings = pendings;
                        let n = u64::try_from(pendings.len()).unwrap_or(u64::MAX);
                        self.shared.retire_sticky(&pendings, false);
                        self.shared
                            .release_buffer(sum_pending_bytes(&pendings).await);
                        let tracker = self
                            .shared
                            .topic_tracker_cached(&mut self.ack_tracker, &topic);
                        self.shared.note_acked_on(&tracker, n);
                        // KL09-18: one clock read per batch; per-record
                        // latencies fold locally (no atomics, no lookups).
                        let ack = Instant::now();
                        let sample_ns = pendings
                            .first()
                            .map(|p| ack_latency_ns(ack, p.queued_at))
                            .unwrap_or(0);
                        let (lat_n, lat_sum, lat_min, lat_max) =
                            fold_queued_latency(&pendings, ack).await;
                        let mut stamped = None;
                        let chunks = detach_pending_chunks(&mut pendings).await;
                        let mut index = 0usize;
                        let mut walked = 0usize;
                        for chunk in chunks {
                            for p in chunk {
                                // KL09-16: build ack metadata only when a
                                // caller oneshot or an interceptor consumes it.
                                if p.tx.is_some() || !self.shared.interceptors.is_empty() {
                                    let batch_index = i32::try_from(index).unwrap_or(i32::MAX);
                                    let now = *stamped.get_or_insert_with(now_ms);
                                    let md = record_metadata(
                                        &topic,
                                        part,
                                        r.base_offset,
                                        batch_index,
                                        &p.rec,
                                        r.log_append_time_ms,
                                        now,
                                    );
                                    self.shared.interceptors.on_ack(&md);
                                    if let Some(tx) = p.tx {
                                        drop(tx.send(Ok(md)));
                                    }
                                }
                                index = index.saturating_add(1);
                                walked = walked.saturating_add(1);
                                if walked == 8 * 1024 {
                                    walked = 0;
                                    tokio::task::yield_now().await;
                                }
                            }
                        }
                        self.shared.note_ack_latency_on(
                            &tracker,
                            crate::metrics::BatchLatency {
                                n: lat_n,
                                sum_nanos: lat_sum,
                                min_nanos: lat_min,
                                max_nanos: lat_max,
                                sample_ns,
                            },
                        );
                        self.park_batch(pendings);
                    }
                }
            }
        }
        self.ack_slots = slots;
        self.spare_acks = responses;
        self.stash_group_shell(shell);
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn requeue_sync(&mut self, groups: ProduceGroups) {
        let OpenedProduceGroups { one, mut shell } = groups.into_one_many();
        if let Some((_, _, pendings)) = one {
            self.requeue_pendings_sync(pendings);
        }
        for (_, _, pendings) in shell.drain(..) {
            self.requeue_pendings_sync(pendings);
        }
        self.stash_group_shell(shell);
    }

    async fn requeue(&mut self, groups: ProduceGroups) {
        let OpenedProduceGroups { one, mut shell } = groups.into_one_many();
        if let Some((_, _, pendings)) = one {
            self.requeue_pendings(pendings).await;
        }
        for (_, _, pendings) in shell.drain(..) {
            self.requeue_pendings(pendings).await;
        }
        self.stash_group_shell(shell);
    }

    async fn add_txn_partitions(&self, groups: &[(Arc<str>, i32, Vec<Pending>)]) -> Result<()> {
        let Some(tid) = self.shared.cfg.transactional_id.clone() else {
            return Ok(());
        };
        if !self.shared.in_txn.load(Ordering::SeqCst) {
            return Err(Error::protocol("produce outside a transaction"));
        }
        remember_grouped_txn_parts(&self.shared.txn_partitions, groups).await;
        // Produce v12 is transaction V2 (KIP-890 Part 2): Produce also
        // performs AddPartitionsToTxn. Skip that RPC only for this leader.
        // Do not record the skip in the shared set: a later v3–v11 leader
        // must still send AddPartitionsToTxn after leader movement.
        if ProduceRequest::is_transaction_v2_requested(self.conn.produce_version()) {
            return Ok(());
        }
        let timeout = self.shared.cfg.request_timeout;
        let pid = self.shared.producer_id.load(Ordering::SeqCst);
        let epoch = self.shared.producer_epoch.load(Ordering::SeqCst);
        let version = self.shared.add_partitions_version;
        let added =
            unsent_txn_partitions(&self.shared.txn_partitions, &self.shared.txn_added).await;
        if added.is_empty() {
            return Ok(());
        }
        let topics = group_txn_partitions(&added).await;
        let deadline = Instant::now() + timeout;
        let mut attempt = 0u32;
        loop {
            // A transport error sets no sticky state: adding partitions is
            // idempotent, so the failed send is simply retried by the caller
            // (or the transaction is aborted).
            let remaining = match timeout_remaining(deadline) {
                Ok(remaining) => remaining,
                Err(error) => {
                    forget_added_txn_parts(&self.shared.txn_partitions, &added).await;
                    return Err(error);
                }
            };
            let mut payload = BytesMut::new();
            encode_add_partitions_to_txn_borrowed_cooperative(
                &mut payload,
                version,
                &tid,
                pid,
                epoch,
                &topics,
            )
            .await?;
            let body = match txn_roundtrip(
                &self.shared,
                ADD_PARTITIONS_TO_TXN,
                version,
                |buf| {
                    buf.extend_from_slice(&payload);
                    Ok(())
                },
                remaining,
                |body| {
                    Box::pin(async move {
                        decode_add_partitions_to_txn_response_cooperative(&mut { body }, version)
                            .await
                    })
                },
            )
            .await
            {
                Ok(b) => b,
                Err(e) => {
                    forget_added_txn_parts(&self.shared.txn_partitions, &added).await;
                    return Err(e);
                }
            };
            let err =
                match decode_add_partitions_to_txn_response_cooperative(&mut body.clone(), version)
                    .await
                {
                    Ok(e) => e,
                    Err(e) => {
                        forget_added_txn_parts(&self.shared.txn_partitions, &added).await;
                        return Err(e);
                    }
                };
            if err == 0 {
                break;
            }
            // Java `AddPartitionsToTxnHandler`: retry `CONCURRENT_TRANSACTIONS`
            // and other retriable codes, otherwise fence or require an abort
            // (see the `AddOffsetsToTxn` loop for the exhausted-budget rule).
            let can_handle = self.shared.txn_can_handle_abortable();
            if classify_add_partitions_error(err, can_handle) == TxnErrorDisposition::Retriable
                && Instant::now() < deadline
            {
                attempt += 1;
                txn_retry_sleep(&self.shared, attempt, deadline).await;
                if Instant::now() < deadline {
                    continue;
                }
            }
            forget_added_txn_parts(&self.shared.txn_partitions, &added).await;
            let e = Error::broker(err, "AddPartitionsToTxn");
            self.shared.apply_txn_disposition(
                classify_add_partitions_error(err, can_handle),
                clone_err(&e),
            );
            return Err(e);
        }
        remember_added_txn_parts(&self.shared.txn_added, &added).await;
        Ok(())
    }

    fn park_batch(&mut self, mut batch: Vec<Pending>) {
        batch.clear();
        if batch.capacity() == 0 {
            return;
        }
        if batch.capacity() > self.spare_batch.capacity() {
            let previous = std::mem::replace(&mut self.spare_batch, batch);
            self.stash_part_list(previous);
            return;
        }
        self.stash_part_list(batch);
    }

    fn stash_group_shell(&mut self, mut groups: Vec<(Arc<str>, i32, Vec<Pending>)>) {
        groups.clear();
        if groups.capacity() > self.group_scratch.spare_groups.capacity() {
            self.group_scratch.spare_groups = groups;
        }
    }

    fn stash_part_list(&mut self, batch: Vec<Pending>) {
        if batch.capacity() == 0 || self.group_scratch.spare_parts.len() >= 64 {
            return;
        }
        self.group_scratch.spare_parts.push(batch);
    }

    /// Fail every record and keep the batch allocation for the next send.
    async fn fail_kept_batch(&mut self, batch: Vec<Pending>, err: Error) {
        let empty = fail_kept_pendings(&self.shared, batch, err).await;
        self.park_batch(empty);
    }

    /// Fail grouped records and keep the largest emptied batch list.
    async fn fail_kept_groups(&mut self, groups: ProduceGroups, err: Error) {
        let OpenedProduceGroups { one, mut shell } = groups.into_one_many();
        let mut best = Vec::new();
        if let Some((_, _, pendings)) = one {
            best = fail_kept_pendings(&self.shared, pendings, clone_err(&err)).await;
        }
        for (_, _, pendings) in shell.drain(..) {
            let empty = fail_kept_pendings(&self.shared, pendings, clone_err(&err)).await;
            if empty.capacity() > best.capacity() {
                best = empty;
            }
        }
        self.park_batch(best);
        self.stash_group_shell(shell);
    }

    /// Fail every in-flight batch and keep the largest emptied list.
    async fn fail_kept_inflight(&mut self, err: Error) {
        let mut best = Vec::new();
        let mut best_shell = Vec::new();
        while let Some(inflight) = self.in_flight.pop_front() {
            let OpenedProduceGroups { one, mut shell } = inflight.groups.into_one_many();
            if let Some((_, _, pendings)) = one {
                let empty = fail_kept_pendings(&self.shared, pendings, clone_err(&err)).await;
                if empty.capacity() > best.capacity() {
                    best = empty;
                }
            }
            for (_, _, pendings) in shell.drain(..) {
                let empty = fail_kept_pendings(&self.shared, pendings, clone_err(&err)).await;
                if empty.capacity() > best.capacity() {
                    best = empty;
                }
            }
            if shell.capacity() > best_shell.capacity() {
                best_shell = shell;
            }
        }
        self.park_batch(best);
        self.stash_group_shell(best_shell);
    }

    fn requeue_pendings_sync(&mut self, mut pendings: Vec<Pending>) {
        if let Some(policy) = &self.shared.sticky {
            let mut policy = policy.lock();
            for p in &pendings {
                if let Some(tag) = p.sticky {
                    policy.seal(tag);
                }
            }
        }
        let now = Instant::now();
        // KL09-28: coalesce per topic — one backoff deadline and one
        // metadata refresh per retained topic-batch, not per record.
        // The retry loop drains sequentially, so the first pending's
        // refresh lands before the followers check the cached leader;
        // a follower that still finds no leader refreshes as a
        // fallback (e.g. the first's refresh failed).
        let (group_of, groups) = retry_topic_groups(&pendings);
        let mut firsts = vec![usize::MAX; groups.len()];
        for (i, &gi) in group_of.iter().enumerate() {
            if let Some(first) = firsts.get_mut(gi) {
                *first = (*first).min(i);
            }
        }
        for (i, (mut p, gi)) in pendings.drain(..).zip(group_of).enumerate() {
            p.retry = p.retry.saturating_add(1);
            if now >= p.deadline {
                fail_pendings(&self.shared, vec![p], Error::Timeout);
                continue;
            }
            // Group slots exist by construction; the fallback treats a
            // missing slot as its own group (refresh, own backoff).
            let (max_retry, first) = match (groups.get(gi), firsts.get(gi)) {
                (Some((_, max_retry)), Some(first)) => (*max_retry, *first),
                _ => (p.retry, i),
            };
            if i != first {
                p.skip_meta_refresh = true;
            }
            // Shared deadline from the group's max retry count: at
            // least as patient as any member's own backoff.
            let delay = crate::config::retry_backoff_delay(
                self.shared.cfg.retry_backoff,
                self.shared.cfg.retry_backoff_max,
                max_retry.saturating_sub(1),
            );
            p.retry_after = now + delay;
            let _ = self.shared.retries_out.fetch_add(1, Ordering::SeqCst);
            match self.shared.try_retry(p) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(p)) => {
                    let _ = self.shared.retries_out.fetch_sub(1, Ordering::SeqCst);
                    fail_pendings(&self.shared, vec![p], Error::QueueFull);
                    self.note_fail(Error::QueueFull);
                }
                Err(mpsc::error::TrySendError::Closed(p)) => {
                    let _ = self.shared.retries_out.fetch_sub(1, Ordering::SeqCst);
                    fail_pendings(&self.shared, vec![p], Error::Closed);
                    self.note_fail(Error::Closed);
                }
            }
        }
        self.park_batch(pendings);
    }

    async fn requeue_pendings(&mut self, mut pendings: Vec<Pending>) {
        if let Some(policy) = &self.shared.sticky {
            seal_queued_sticky(policy, &pendings).await;
        }
        let now = Instant::now();
        let (group_of, groups) = retry_topic_groups_cooperative(&pendings).await;
        let mut firsts = vec![usize::MAX; groups.len()];
        for (i, &gi) in group_of.iter().enumerate() {
            if let Some(first) = firsts.get_mut(gi) {
                *first = (*first).min(i);
            }
        }
        let chunks = detach_pending_chunks(&mut pendings).await;
        let mut index = 0usize;
        let mut walked = 0usize;
        for chunk in chunks {
            for mut pending in chunk {
                let group_index = group_of.get(index).copied().unwrap_or(index);
                pending.retry = pending.retry.saturating_add(1);
                if now >= pending.deadline {
                    fail_pendings(&self.shared, vec![pending], Error::Timeout);
                    index = index.saturating_add(1);
                    continue;
                }
                let (max_retry, first) = match (groups.get(group_index), firsts.get(group_index)) {
                    (Some((_, max_retry)), Some(first)) => (*max_retry, *first),
                    _ => (pending.retry, index),
                };
                if index != first {
                    pending.skip_meta_refresh = true;
                }
                let delay = crate::config::retry_backoff_delay(
                    self.shared.cfg.retry_backoff,
                    self.shared.cfg.retry_backoff_max,
                    max_retry.saturating_sub(1),
                );
                pending.retry_after = now + delay;
                let _ = self.shared.retries_out.fetch_add(1, Ordering::SeqCst);
                match self.shared.try_retry(pending) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(pending)) => {
                        let _ = self.shared.retries_out.fetch_sub(1, Ordering::SeqCst);
                        fail_pendings(&self.shared, vec![pending], Error::QueueFull);
                        self.note_fail(Error::QueueFull);
                    }
                    Err(mpsc::error::TrySendError::Closed(pending)) => {
                        let _ = self.shared.retries_out.fetch_sub(1, Ordering::SeqCst);
                        fail_pendings(&self.shared, vec![pending], Error::Closed);
                        self.note_fail(Error::Closed);
                    }
                }
                index = index.saturating_add(1);
                walked = walked.saturating_add(1);
                if walked == 8 * 1024 {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
            }
        }
        self.park_batch(pendings);
    }

    async fn drain_inflight(&mut self) {
        while !self.pending.is_empty() || !self.in_flight.is_empty() {
            self.purge_expired_pending().await;
            if !self.pending.is_empty() {
                while self.in_flight.len() >= self.shared.cfg.max_in_flight {
                    if let Err(e) = self.wait_one().await {
                        self.fail_kept_inflight(clone_err(&e)).await;
                        self.note_fail(e);
                    }
                }
                if let Err(e) = self.fire().await {
                    self.note_fail(e);
                }
            } else if let Err(e) = self.wait_one().await {
                self.fail_kept_inflight(clone_err(&e)).await;
                self.note_fail(e);
            }
        }
    }
}

type TxnPartSet = HashMap<Arc<str>, HashSet<i32>>;

fn remember_txn_part(map: &mut TxnPartSet, topic: &Arc<str>, partition: i32) {
    if let Some(parts) = map.get_mut(topic.as_ref()) {
        let _ = parts.insert(partition);
        return;
    }
    let mut parts = HashSet::new();
    let _ = parts.insert(partition);
    let _ = map.insert(Arc::clone(topic), parts);
}

/// Record partitions that AddPartitionsToTxn accepted.
///
/// Remembering 2,000,000 transaction partitions held the caller for 1278ms.
/// A partition is still stored.
/// Record every produced partition before AddPartitionsToTxn.
///
/// Remembering 2,000,000 grouped partitions held the caller for 1252ms.
/// A partition is still stored.
async fn remember_grouped_txn_parts(
    set: &parking_lot::Mutex<TxnPartSet>,
    groups: &[(Arc<str>, i32, Vec<Pending>)],
) {
    let mut start = 0usize;
    while start < groups.len() {
        let end = start.saturating_add(8 * 1024).min(groups.len());
        if let Some(slice) = groups.get(start..end) {
            let mut guard = set.lock();
            for (topic, part, _) in slice {
                remember_txn_part(&mut guard, topic, *part);
            }
        }
        start = end;
        if start < groups.len() {
            tokio::task::yield_now().await;
        }
    }
}

async fn remember_added_txn_parts(
    sent: &parking_lot::Mutex<TxnPartSet>,
    added: &[(Arc<str>, i32)],
) {
    let mut start = 0usize;
    while start < added.len() {
        let end = start.saturating_add(1024).min(added.len());
        if let Some(slice) = added.get(start..end) {
            let mut guard = sent.lock();
            for (topic, part) in slice {
                remember_txn_part(&mut guard, topic, *part);
            }
        }
        start = end;
        if start < added.len() {
            tokio::task::yield_now().await;
        }
    }
}

#[cfg(test)]
fn remember_txn_part_owned(map: &mut TxnPartSet, topic: Arc<str>, partition: i32) {
    if let Some(parts) = map.get_mut(topic.as_ref()) {
        let _ = parts.insert(partition);
        return;
    }
    let mut parts = HashSet::new();
    let _ = parts.insert(partition);
    let _ = map.insert(topic, parts);
}

/// Partitions in `wanted` that are not yet in `sent`.
///
/// Listing 5,000,000 unsent transaction partitions held the caller for 283ms.
/// A partition is still collected.
async fn unsent_txn_partitions(
    wanted: &parking_lot::Mutex<TxnPartSet>,
    sent: &parking_lot::Mutex<TxnPartSet>,
) -> Vec<(Arc<str>, i32)> {
    let mut pending = {
        let mut guard = wanted.lock();
        std::mem::take(&mut *guard)
    };
    let mut added = Vec::new();
    let mut restored: TxnPartSet = HashMap::new();
    while let Some(topic) = pending.keys().next().cloned() {
        let Some(parts) = pending.remove(&topic) else {
            continue;
        };
        let mut batch = Vec::new();
        for part in &parts {
            batch.push(*part);
            if batch.len() == 1024 {
                push_unsent_txn_partitions(&mut added, &topic, &batch, sent);
                batch.clear();
                tokio::task::yield_now().await;
            }
        }
        if !batch.is_empty() {
            push_unsent_txn_partitions(&mut added, &topic, &batch, sent);
        }
        let _ = restored.insert(topic, parts);
    }
    {
        let mut guard = wanted.lock();
        for (topic, parts) in restored {
            if let Some(existing) = guard.get_mut(topic.as_ref()) {
                existing.extend(parts);
            } else {
                let _ = guard.insert(topic, parts);
            }
        }
    }
    added
}

fn push_unsent_txn_partitions(
    added: &mut Vec<(Arc<str>, i32)>,
    topic: &Arc<str>,
    batch: &[i32],
    sent: &parking_lot::Mutex<TxnPartSet>,
) {
    let sent = sent.lock();
    for part in batch {
        if !txn_part_present(&sent, topic, *part) {
            added.push((Arc::clone(topic), *part));
        }
    }
}

fn txn_part_present(map: &TxnPartSet, topic: &Arc<str>, partition: i32) -> bool {
    map.get(topic.as_ref())
        .is_some_and(|parts| parts.contains(&partition))
}

/// Drop partitions that AddPartitionsToTxn did not accept.
///
/// Forgetting 2,000,000 transaction partitions held the caller for 945ms.
/// A partition is still removed.
async fn forget_added_txn_parts(set: &parking_lot::Mutex<TxnPartSet>, added: &[(Arc<str>, i32)]) {
    let mut start = 0usize;
    while start < added.len() {
        let end = start.saturating_add(8 * 1024).min(added.len());
        if let Some(slice) = added.get(start..end) {
            let mut guard = set.lock();
            for (topic, part) in slice {
                forget_txn_part(&mut guard, topic, *part);
            }
        }
        start = end;
        if start < added.len() {
            tokio::task::yield_now().await;
        }
    }
}

fn forget_txn_part(map: &mut TxnPartSet, topic: &Arc<str>, partition: i32) {
    let empty = if let Some(parts) = map.get_mut(topic.as_ref()) {
        let _ = parts.remove(&partition);
        parts.is_empty()
    } else {
        return;
    };
    if empty {
        let _ = map.remove(topic.as_ref());
    }
}

async fn retry_topic_groups_cooperative(
    pendings: &[Pending],
) -> (Vec<usize>, Vec<(Arc<str>, u32)>) {
    let mut group_of = Vec::with_capacity(pendings.len());
    let mut groups: Vec<(Arc<str>, u32)> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    let mut walked = 0usize;
    for pending in pendings {
        let incremented = pending.retry.saturating_add(1);
        if let Some(&group) = slots.get(pending.rec.topic.as_ref()) {
            if let Some(slot) = groups.get_mut(group) {
                slot.1 = slot.1.max(incremented);
            }
            group_of.push(group);
        } else {
            let group = groups.len();
            let _ = slots.insert(pending.rec.topic.as_ref(), group);
            group_of.push(group);
            groups.push((Arc::clone(&pending.rec.topic), incremented));
        }
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    (group_of, groups)
}

fn retry_topic_groups(pendings: &[Pending]) -> (Vec<usize>, Vec<(Arc<str>, u32)>) {
    let mut group_of = Vec::with_capacity(pendings.len());
    let mut groups: Vec<(Arc<str>, u32)> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    for pending in pendings {
        let incremented = pending.retry.saturating_add(1);
        if let Some(&group) = slots.get(pending.rec.topic.as_ref()) {
            if let Some(slot) = groups.get_mut(group) {
                slot.1 = slot.1.max(incremented);
            }
            group_of.push(group);
            continue;
        }
        let group = groups.len();
        let _ = slots.insert(pending.rec.topic.as_ref(), group);
        group_of.push(group);
        groups.push((Arc::clone(&pending.rec.topic), incremented));
    }
    (group_of, groups)
}

async fn group_txn_partitions(parts: &[(Arc<str>, i32)]) -> Vec<BorrowedTxnTopic<'_>> {
    let mut topics: Vec<BorrowedTxnTopic<'_>> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    let mut walked = 0usize;
    for (topic, part) in parts {
        let placed = if let Some(&slot) = slots.get(topic.as_ref()) {
            if let Some(group) = topics.get_mut(slot) {
                group.partitions.push(*part);
                true
            } else {
                false
            }
        } else {
            false
        };
        if !placed {
            let slot = topics.len();
            let _ = slots.insert(topic.as_ref(), slot);
            topics.push(BorrowedTxnTopic {
                topic: topic.as_ref(),
                partitions: vec![*part],
            });
        }
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    topics
}

fn requested_topic_set(requested: &[Arc<str>]) -> HashSet<&str> {
    requested.iter().map(|name| name.as_ref()).collect()
}

async fn unique_offset_topics(
    offsets: &[(crate::TopicPartition, crate::OffsetAndMetadata)],
) -> Vec<&str> {
    let mut seen: HashSet<&str> = HashSet::new();
    let mut topics = Vec::new();
    let mut walked = 0usize;
    for (tp, _) in offsets {
        if seen.insert(tp.topic.as_str()) {
            topics.push(tp.topic.as_str());
        }
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    topics
}

async fn group_txn_offsets<'a>(
    offsets: &'a [(crate::TopicPartition, crate::OffsetAndMetadata)],
    cluster: &parking_lot::Mutex<crate::cluster::Cluster>,
) -> Vec<BorrowedTxnOffsetTopic<'a>> {
    let mut topics: Vec<BorrowedTxnOffsetTopic<'a>> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    let mut epochs = crate::cluster::EpochList::new();
    let mut next = 0usize;
    while next < offsets.len() {
        let end = next.saturating_add(8 * 1024).min(offsets.len());
        {
            let guard = cluster.lock();
            let Some(chunk) = offsets.get(next..end) else {
                break;
            };
            for (tp, md) in chunk {
                let leader_epoch = md
                    .leader_epoch
                    .unwrap_or_else(|| epochs.epoch(&guard, &tp.topic, tp.partition));
                let partition = BorrowedTxnOffsetPartition {
                    partition: tp.partition,
                    offset: md.offset,
                    leader_epoch,
                    metadata: md.metadata.as_str(),
                };
                if let Some(&slot) = slots.get(tp.topic.as_str()) {
                    if let Some(group) = topics.get_mut(slot) {
                        group.partitions.push(partition);
                        continue;
                    }
                }
                let slot = topics.len();
                let _ = slots.insert(tp.topic.as_str(), slot);
                topics.push(BorrowedTxnOffsetTopic {
                    topic: tp.topic.as_str(),
                    partitions: vec![partition],
                });
            }
        }
        next = end;
        if next < offsets.len() {
            tokio::task::yield_now().await;
        }
    }
    topics
}

fn fill_spare(spare: &mut Vec<Pending>, pending: &mut Vec<Pending>, n: usize) -> Vec<Pending> {
    spare.clear();
    // Reserve before creating the drain, whose destructor removes the prefix.
    spare.reserve(n);
    spare.extend(pending.drain(..n));
    std::mem::take(spare)
}

#[cfg(test)]
fn park_spare(spare: &mut Vec<Pending>, mut batch: Vec<Pending>) {
    batch.clear();
    if batch.capacity() > spare.capacity() {
        *spare = batch;
    }
}

fn take_group_shell(scratch: &mut ProduceGroupScratch) -> Vec<(Arc<str>, i32, Vec<Pending>)> {
    let mut groups = std::mem::take(&mut scratch.spare_groups);
    groups.clear();
    groups
}

/// Open one list per partition, then index those lists.
///
/// Shelling 2,000,000 partitions held the caller for 2098ms. A partition list is still reserved.
async fn shell_one_topic_groups(
    topic: &Arc<str>,
    scratch: &mut ProduceGroupScratch,
    mut groups: Vec<(Arc<str>, i32, Vec<Pending>)>,
) -> Vec<(Arc<str>, i32, Vec<Pending>)> {
    let partitions = scratch.partition_order.len();
    reserve_len(&mut groups, partitions.min(2048));
    let mut walked = 0usize;
    for index in 0..partitions {
        let Some(partition) = scratch.partition_order.get(index).copied() else {
            continue;
        };
        let count = scratch
            .partition_slots
            .get(&partition)
            .copied()
            .unwrap_or(0);
        let mut part = take_part_list(scratch);
        reserve_additional(&mut part, count).await;
        if groups.len() == groups.capacity() {
            let target = groups.len().saturating_add(2048).min(partitions);
            reserve_len(&mut groups, target);
        }
        groups.push((Arc::clone(topic), partition, part));
        pause_shell_partition(&mut walked).await;
    }
    scratch.partition_order.clear();
    scratch.partition_slots.clear();
    for (index, (_, partition, _)) in groups.iter().enumerate() {
        let _inserted = scratch.partition_slots.insert(*partition, index);
        pause_shell_partition(&mut walked).await;
    }
    groups
}

async fn pause_shell_partition(walked: &mut usize) {
    *walked = walked.saturating_add(1);
    if *walked == 1024 {
        *walked = 0;
        tokio::task::yield_now().await;
    }
}

fn take_part_list(scratch: &mut ProduceGroupScratch) -> Vec<Pending> {
    let mut part = scratch.spare_parts.pop().unwrap_or_default();
    part.clear();
    part
}

/// Reserve each partition list and replace its count with its slot.
async fn reserve_grouped_topic_counts(order: &[Arc<str>], buckets: &mut ProduceBuckets) {
    let mut walked = 0usize;
    for topic in order {
        let Some(groups) = buckets.get_mut(topic.as_ref()) else {
            pause_walk(&mut walked).await;
            continue;
        };
        let mut partitions = groups.order.as_mut_slice();
        let mut index = 0;
        loop {
            let len = (PRODUCE_GROUP_WALK_CHUNK - walked).min(partitions.len());
            let (chunk, rest) = partitions.split_at_mut(len);
            for (partition, records) in chunk {
                // The count pass adds each partition to its topic's order once.
                let count = groups.slots.insert(*partition, index).unwrap_or_default();
                reserve_len(records, count);
                index += 1;
            }
            walked += len.max(1);
            if walked == PRODUCE_GROUP_WALK_CHUNK {
                walked = 0;
                tokio::task::yield_now().await;
            }
            if rest.is_empty() {
                break;
            }
            partitions = rest;
        }
    }
}

const PRODUCE_GROUP_WALK_CHUNK: usize = 8 * 1024;

async fn pause_walk(walked: &mut usize) {
    *walked = walked.saturating_add(1);
    if *walked == PRODUCE_GROUP_WALK_CHUNK {
        *walked = 0;
        tokio::task::yield_now().await;
    }
}

async fn reserve_additional<T>(items: &mut Vec<T>, count: usize) {
    while items.capacity() < count {
        let step = count.saturating_sub(items.capacity()).min(8 * 1024);
        // The target cannot exceed count; Vec reserves relative to its length.
        let target = items.capacity() + step;
        items.reserve_exact(target - items.len());
        if items.capacity() < count {
            tokio::task::yield_now().await;
        }
    }
}

async fn group_pending(
    batch: Vec<Pending>,
    scratch: &mut ProduceGroupScratch,
) -> (ProduceGroups, Vec<Pending>) {
    // The worker either awaits this operation to completion or drops and
    // settles the unfinished grouping alongside its pending queue.
    debug_assert!(scratch.grouping_input.is_empty());
    debug_assert!(scratch.grouping_output.is_empty());
    debug_assert!(scratch.grouping_topic.is_empty());
    debug_assert!(scratch.buckets.is_empty());
    let (topic0, part0) = {
        let Some(first) = batch.first() else {
            return (ProduceGroups::Empty, batch);
        };
        let topic0 = Arc::clone(&first.rec.topic);
        let part0 = first
            .rec
            .partition
            .unwrap_or(RecordMetadata::UNKNOWN_PARTITION);
        (topic0, part0)
    };
    let same_topic = |pending: &Pending, one_partition: &mut bool| {
        *one_partition &= pending.rec.partition == Some(part0);
        let topic = &pending.rec.topic;
        Arc::ptr_eq(topic, &topic0) || topic.as_ref() == topic0.as_ref()
    };
    // Classify the first bounded slice with the original allocation. A second
    // topic stops the walk, and a small homogeneous batch returns directly.
    let mut one_partition = true;
    let mut one_topic = batch
        .iter()
        .skip(1)
        .take(PRODUCE_GROUP_WALK_CHUNK)
        .all(|pending| same_topic(pending, &mut one_partition));
    let needs_pause = batch.len() > PRODUCE_GROUP_WALK_CHUNK;
    if !needs_pause && one_topic && one_partition {
        return (ProduceGroups::One((topic0, part0, batch)), Vec::new());
    }

    scratch.grouping_input = batch.into();
    if needs_pause && one_topic {
        tokio::task::yield_now().await;
        let mut walked = 0usize;
        for pending in scratch
            .grouping_input
            .iter()
            .skip(PRODUCE_GROUP_WALK_CHUNK + 1)
        {
            if !same_topic(pending, &mut one_partition) {
                one_topic = false;
                break;
            }
            pause_walk(&mut walked).await;
        }
    }
    if one_partition && one_topic {
        let batch = std::mem::take(&mut scratch.grouping_input).into();
        return (ProduceGroups::One((topic0, part0, batch)), Vec::new());
    }
    if one_topic {
        let groups = take_group_shell(scratch);
        scratch.partition_slots.clear();
        scratch.partition_order.clear();
        let mut walked = 0usize;
        for pending in &scratch.grouping_input {
            let partition = pending
                .rec
                .partition
                .unwrap_or(RecordMetadata::UNKNOWN_PARTITION);
            if let Some(count) = scratch.partition_slots.get_mut(&partition) {
                *count = count.saturating_add(1);
            } else {
                scratch.partition_order.push(partition);
                let _inserted = scratch.partition_slots.insert(partition, 1);
            }
            pause_walk(&mut walked).await;
        }
        scratch.grouping_output = shell_one_topic_groups(&topic0, scratch, groups).await;
        let mut walked = 0usize;
        while let Some(pending) = scratch.grouping_input.pop_front() {
            let partition = pending
                .rec
                .partition
                .unwrap_or(RecordMetadata::UNKNOWN_PARTITION);
            let slot = scratch.partition_slots.get(&partition).copied();
            if let Some((_, _, records)) =
                slot.and_then(|slot| scratch.grouping_output.get_mut(slot))
            {
                records.push(pending);
            } else {
                let slot = scratch.grouping_output.len();
                let _inserted = scratch.partition_slots.insert(partition, slot);
                let mut part = take_part_list(scratch);
                part.push(pending);
                scratch
                    .grouping_output
                    .push((Arc::clone(&topic0), partition, part));
            }
            pause_walk(&mut walked).await;
        }
        let groups = std::mem::take(&mut scratch.grouping_output);
        let batch = std::mem::take(&mut scratch.grouping_input).into();
        return (ProduceGroups::Many(groups), batch);
    }
    let mut spare_parts = std::mem::take(&mut scratch.spare_parts);
    let mut spare_slots = std::mem::take(&mut scratch.spare_slots);
    let mut spare_orders = std::mem::take(&mut scratch.spare_orders);
    let mut order = std::mem::take(&mut scratch.spare_topic_order);
    order.clear();
    {
        let buckets = &mut scratch.buckets;
        let mut walked = 0usize;
        for pending in &scratch.grouping_input {
            pause_walk(&mut walked).await;
            let partition = pending
                .rec
                .partition
                .unwrap_or(RecordMetadata::UNKNOWN_PARTITION);
            if let Some(groups) = buckets.get_mut(pending.rec.topic.as_ref()) {
                if let Some(count) = groups.slots.get_mut(&partition) {
                    *count = count.saturating_add(1);
                    continue;
                }
                let _inserted = groups.slots.insert(partition, 1);
                let mut part = spare_parts.pop().unwrap_or_default();
                part.clear();
                groups.order.push((partition, part));
                continue;
            }
            let topic = Arc::clone(&pending.rec.topic);
            order.push(Arc::clone(&topic));
            let mut slots = spare_slots.pop().unwrap_or_default();
            slots.clear();
            let _inserted = slots.insert(partition, 1);
            let mut part = spare_parts.pop().unwrap_or_default();
            part.clear();
            let mut topic_order = spare_orders.pop().unwrap_or_default();
            topic_order.clear();
            topic_order.push((partition, part));
            let _inserted = buckets.insert(
                topic,
                PendingParts {
                    order: topic_order,
                    slots,
                },
            );
        }
        reserve_grouped_topic_counts(&order, buckets).await;
        let mut walked = 0usize;
        while !scratch.grouping_input.is_empty() {
            pause_walk(&mut walked).await;
            let Some(pending) = scratch.grouping_input.pop_front() else {
                break;
            };
            let partition = pending
                .rec
                .partition
                .unwrap_or(RecordMetadata::UNKNOWN_PARTITION);
            if let Some(groups) = buckets.get_mut(pending.rec.topic.as_ref()) {
                if let Some(&slot) = groups.slots.get(&partition) {
                    if let Some((_, records)) = groups.order.get_mut(slot) {
                        records.push(pending);
                        continue;
                    }
                }
                let _inserted = groups.slots.insert(partition, groups.order.len());
                let mut part = spare_parts.pop().unwrap_or_default();
                part.clear();
                part.push(pending);
                groups.order.push((partition, part));
                continue;
            }
            let topic = Arc::clone(&pending.rec.topic);
            order.push(Arc::clone(&topic));
            let mut slots = spare_slots.pop().unwrap_or_default();
            slots.clear();
            let _inserted = slots.insert(partition, 0);
            let mut part = spare_parts.pop().unwrap_or_default();
            part.clear();
            part.push(pending);
            let mut topic_order = spare_orders.pop().unwrap_or_default();
            topic_order.clear();
            topic_order.push((partition, part));
            let _inserted = buckets.insert(
                topic,
                PendingParts {
                    order: topic_order,
                    slots,
                },
            );
        }
    }
    scratch.spare_parts = spare_parts;
    scratch.spare_slots = spare_slots;
    scratch.spare_orders = spare_orders;
    let out = assemble_mixed_groups(scratch, order).await;
    let batch = std::mem::take(&mut scratch.grouping_input).into();
    (ProduceGroups::from_vec(out), batch)
}

/// Build produce groups after a mixed batch has been counted.
///
/// Draining 200,000 topics held the caller for 119 milliseconds. The walk
/// pauses every 8,192 partitions. Topic order and partition order stay the
/// same. Empty partition lists are kept for the next batch, up to the spare
/// cap.
async fn assemble_mixed_groups(
    scratch: &mut ProduceGroupScratch,
    mut order: Vec<Arc<str>>,
) -> Vec<(Arc<str>, i32, Vec<Pending>)> {
    let spare_parts = std::mem::take(&mut scratch.spare_parts);
    let mut spare_slots = std::mem::take(&mut scratch.spare_slots);
    let mut spare_orders = std::mem::take(&mut scratch.spare_orders);
    let mut total = 0usize;
    let mut walked = 0usize;
    for topic in &order {
        total = total.saturating_add(
            scratch
                .buckets
                .get(topic.as_ref())
                .map(|groups| groups.order.len())
                .unwrap_or(0),
        );
        walked = walked.saturating_add(1);
        if walked == 2 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    scratch.grouping_output = take_group_shell(scratch);
    reserve_len(&mut scratch.grouping_output, total);
    walked = 0;
    for topic in order.drain(..) {
        let Some(PendingParts {
            order: partitions,
            mut slots,
        }) = scratch.buckets.remove(topic.as_ref())
        else {
            continue;
        };
        // Keep the unassembled partitions of this topic in worker storage
        // across yields, along with the groups already moved to the output.
        scratch.grouping_topic = partitions.into();
        while let Some((partition, pending)) = scratch.grouping_topic.pop_front() {
            scratch
                .grouping_output
                .push((Arc::clone(&topic), partition, pending));
            walked = walked.saturating_add(1);
            if walked == 2 * 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        slots.clear();
        if spare_slots.len() < 64 {
            spare_slots.push(slots);
        }
        let partitions = std::mem::take(&mut scratch.grouping_topic);
        if spare_orders.len() < 64 {
            spare_orders.push(partitions.into());
        }
    }
    scratch.spare_parts = spare_parts;
    scratch.spare_slots = spare_slots;
    scratch.spare_orders = spare_orders;
    scratch.spare_topic_order = order;
    std::mem::take(&mut scratch.grouping_output)
}

/// Partition groups for one Produce request.
///
/// One partition stays inline. Several partitions own a vector.
enum ProduceGroups {
    Empty,
    One((Arc<str>, i32, Vec<Pending>)),
    Many(Vec<(Arc<str>, i32, Vec<Pending>)>),
}

/// A produce group list opened for acknowledgement or failure.
///
/// One partition does not allocate the shell.
struct OpenedProduceGroups {
    one: Option<(Arc<str>, i32, Vec<Pending>)>,
    shell: Vec<(Arc<str>, i32, Vec<Pending>)>,
}

impl ProduceGroups {
    fn as_slice(&self) -> &[(Arc<str>, i32, Vec<Pending>)] {
        match self {
            Self::Empty => &[],
            Self::One(group) => std::slice::from_ref(group),
            Self::Many(groups) => groups,
        }
    }

    fn as_mut_slice(&mut self) -> &mut [(Arc<str>, i32, Vec<Pending>)] {
        match self {
            Self::Empty => &mut [],
            Self::One(group) => std::slice::from_mut(group),
            Self::Many(groups) => groups,
        }
    }

    /// One group stays beside an empty shell. Several groups keep their vector.
    fn into_one_many(self) -> OpenedProduceGroups {
        match self {
            Self::Empty => OpenedProduceGroups {
                one: None,
                shell: Vec::new(),
            },
            Self::One(group) => OpenedProduceGroups {
                one: Some(group),
                shell: Vec::new(),
            },
            Self::Many(groups) => OpenedProduceGroups {
                one: None,
                shell: groups,
            },
        }
    }

    fn from_vec(groups: Vec<(Arc<str>, i32, Vec<Pending>)>) -> Self {
        match groups.len() {
            0 => Self::Empty,
            1 => match groups.into_iter().next() {
                Some(group) => Self::One(group),
                None => Self::Empty,
            },
            _ => Self::Many(groups),
        }
    }
}

impl std::ops::Deref for ProduceGroups {
    type Target = [(Arc<str>, i32, Vec<Pending>)];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl std::ops::DerefMut for ProduceGroups {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice()
    }
}

impl IntoIterator for ProduceGroups {
    type Item = (Arc<str>, i32, Vec<Pending>);
    type IntoIter = ProduceGroupsIntoIter;

    fn into_iter(self) -> Self::IntoIter {
        match self {
            Self::Empty => ProduceGroupsIntoIter {
                one: None,
                many: Vec::new().into_iter(),
            },
            Self::One(group) => ProduceGroupsIntoIter {
                one: Some(group),
                many: Vec::new().into_iter(),
            },
            Self::Many(groups) => ProduceGroupsIntoIter {
                one: None,
                many: groups.into_iter(),
            },
        }
    }
}

struct ProduceGroupsIntoIter {
    one: Option<(Arc<str>, i32, Vec<Pending>)>,
    many: std::vec::IntoIter<(Arc<str>, i32, Vec<Pending>)>,
}

impl Iterator for ProduceGroupsIntoIter {
    type Item = (Arc<str>, i32, Vec<Pending>);

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(group) = self.one.take() {
            return Some(group);
        }
        self.many.next()
    }
}

/// Mark sticky cohorts sealed, pausing between slices.
///
/// The policy lock covers one slice. A long queue can still reach a deadline.
async fn seal_queued_sticky(policy: &parking_lot::Mutex<StickyState>, pendings: &[Pending]) {
    let mut start = 0usize;
    while start < pendings.len() {
        let end = start.saturating_add(8 * 1024).min(pendings.len());
        if let Some(slice) = pendings.get(start..end) {
            let mut guard = policy.lock();
            for record in slice {
                if let Some(tag) = record.sticky {
                    guard.seal(tag);
                }
            }
        }
        start = end;
        tokio::task::yield_now().await;
    }
}

/// Earliest delivery deadline still queued.
///
/// A long queue pauses between slices.
async fn earliest_queued_deadline(pending: &[Pending]) -> Option<Instant> {
    let mut earliest = None;
    let mut walked = 0usize;
    for record in pending {
        earliest = Some(match earliest {
            Some(current) if current <= record.deadline => current,
            _ => record.deadline,
        });
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    earliest
}

/// How many leading records share `base`.
///
/// A long queue pauses between slices so a readiness check can still reach a
/// deadline.
async fn count_leading_sequence(pending: &[Pending], base: i32) -> usize {
    let mut count = 0usize;
    let mut walked = 0usize;
    for record in pending {
        if record.batch_base_seq != Some(base) {
            break;
        }
        count = count.saturating_add(1);
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    count
}

/// How many queued records carry this sticky cohort id.
///
/// A long queue pauses between slices.
async fn count_sticky_id(pending: &[Pending], id: u128) -> usize {
    let mut count = 0usize;
    let mut walked = 0usize;
    for record in pending {
        if record.sticky.is_some_and(|member| member.id == id) {
            count = count.saturating_add(1);
        }
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    count
}

#[cfg(test)]
fn take_count(pending: &[Pending], rec_limit: usize, byte_limit: usize) -> usize {
    let mut bases = HashMap::new();
    block_on_take(take_count_in(pending, rec_limit, byte_limit, &mut bases))
}

#[cfg(test)]
fn block_on_take<T>(future: impl std::future::Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|error| panic!("{error}"));
    runtime.block_on(future)
}

async fn take_count_in(
    pending: &[Pending],
    rec_limit: usize,
    byte_limit: usize,
    bases: &mut HashMap<Arc<str>, HashMap<i32, Option<i32>>>,
) -> usize {
    let group_overhead = usize::try_from(RecordBatch::RECORD_BATCH_OVERHEAD).unwrap_or(0);
    if let Some(first) = pending.first() {
        let topic = first.rec.topic.as_ref();
        let part = first.rec.partition.unwrap_or(0);
        let base = first.batch_base_seq;
        let mut n = 0usize;
        let mut bytes = 0usize;
        let mut one_group = true;
        let mut walked = 0usize;
        for p in pending.iter().take(rec_limit) {
            if p.rec.partition.unwrap_or(0) != part || p.rec.topic.as_ref() != topic {
                one_group = false;
                break;
            }
            if p.batch_base_seq != base {
                break;
            }
            let add = estimate(p).saturating_add(if n == 0 { group_overhead } else { 0 });
            if n > 0 && bytes.saturating_add(add) > byte_limit {
                break;
            }
            bytes = bytes.saturating_add(add);
            n += 1;
            walked = walked.saturating_add(1);
            if walked == 8 * 1024 {
                walked = 0;
                tokio::task::yield_now().await;
            }
            if bytes >= byte_limit {
                break;
            }
        }
        if one_group {
            return n.max(1).min(pending.len());
        }
    }
    let mut n = 0;
    let mut bytes = 0usize;
    let mut walked = 0usize;
    for parts in bases.values_mut() {
        parts.clear();
    }
    for p in pending.iter().take(rec_limit) {
        let partition = p.rec.partition.unwrap_or(0);
        let new_group = if let Some(parts) = bases.get(p.rec.topic.as_ref()) {
            match parts.get(&partition) {
                Some(&expected_base) => {
                    if p.batch_base_seq != expected_base {
                        break;
                    }
                    false
                }
                None => true,
            }
        } else {
            true
        };
        // KL09-14: strict bound — stop before the record that would cross
        // it, counting one batch overhead per partition group. The take
        // still advances by at least one record: an unsplittable single
        // keeps Java parity by exceeding `batch_bytes` alone.
        let add = estimate(p).saturating_add(if new_group { group_overhead } else { 0 });
        if n > 0 && bytes.saturating_add(add) > byte_limit {
            break;
        }
        if new_group {
            if let Some(parts) = bases.get_mut(p.rec.topic.as_ref()) {
                let _ = parts.insert(partition, p.batch_base_seq);
            } else {
                let mut parts = HashMap::new();
                let _ = parts.insert(partition, p.batch_base_seq);
                let _ = bases.insert(Arc::clone(&p.rec.topic), parts);
            }
        }
        bytes = bytes.saturating_add(add);
        n += 1;
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
        if bytes >= byte_limit {
            break;
        }
    }
    bases.retain(|_, parts| !parts.is_empty());
    n.max(1).min(pending.len())
}

/// Upper-bound wire size of one queued record for batch packing (KL09-14).
///
/// Uses the same [`record_size_upper_bound`] (key, value, headers,
/// `MAX_RECORD_OVERHEAD`) as the queue-time oversize check, so packing
/// sees what the encoder will write. `take_count` adds one
/// [`RecordBatch::RECORD_BATCH_OVERHEAD`] per partition group. The running
/// queue total used for readiness omits that overhead; firing early is
/// harmless because the take enforces the bound. Overflow fails closed to `usize::MAX`
/// (record travels alone); queue-time rejection makes it unreachable.
/// Sum record-size estimates and the earliest delivery deadline.
///
/// A long queue pauses between slices so admission accounting can still reach
/// a deadline.
async fn fold_pending_estimates(
    pendings: &[Pending],
    mut earliest: Option<Instant>,
) -> (usize, Option<Instant>) {
    let mut total = 0usize;
    let mut walked = 0usize;
    for pending in pendings {
        total = total.saturating_add(estimate(pending));
        earliest = Some(match earliest {
            Some(current) if current <= pending.deadline => current,
            _ => pending.deadline,
        });
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    (total, earliest)
}

/// Split `pending` into `(kept, taken)`, preserving order in each side.
///
/// `take` selects the second list. A long queue pauses between slices so the
/// split can still reach a deadline. The predicate runs without a yield inside
/// one slice, so a lock it takes must be dropped before it returns.
async fn partition_pending<F>(pending: Vec<Pending>, mut take: F) -> (Vec<Pending>, Vec<Pending>)
where
    F: FnMut(&Pending) -> bool,
{
    let Some(first) = pending.first() else {
        return (pending, Vec::new());
    };
    let first_taken = take(first);
    let mut prefix = 1usize;
    for record in pending.iter().skip(1) {
        if take(record) != first_taken {
            break;
        }
        prefix += 1;
        if prefix.is_multiple_of(1024) {
            tokio::task::yield_now().await;
        }
    }
    // Sticky ownership often leaves the entire queue on one side. Return its
    // allocation directly. A mixed queue still evaluates the predicate once
    // per record, in the same order, even if the policy changes at a yield.
    if prefix == pending.len() {
        return if first_taken {
            (Vec::new(), pending)
        } else {
            (pending, Vec::new())
        };
    }
    let mut records = pending.into_iter();
    let mut same = Vec::with_capacity(prefix);
    for (index, record) in records.by_ref().take(prefix).enumerate() {
        same.push(record);
        if (index + 1).is_multiple_of(1024) {
            tokio::task::yield_now().await;
        }
    }
    let other: Vec<_> = records.next().into_iter().collect();
    let (mut kept, mut taken) = if first_taken {
        (other, same)
    } else {
        (same, other)
    };
    for (index, record) in records.enumerate() {
        if take(&record) {
            taken.push(record);
        } else {
            kept.push(record);
        }
        if (index + 1).is_multiple_of(1024) {
            tokio::task::yield_now().await;
        }
    }
    (kept, taken)
}

fn estimate(p: &Pending) -> usize {
    let key = p.rec.key.as_deref();
    let value = p.rec.value.as_deref();
    record_size_upper_bound(key, value, &p.rec.headers)
        .ok()
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(usize::MAX)
}

/// Drop sequences assigned under a superseded producer epoch.
///
/// A retained batch whose sequence was assigned under a superseded epoch
/// (shared epoch bump or identity renewal while it was pending, in flight, or
/// queued for retry) must drop the stale assignment and re-take a sequence
/// under the current epoch. Sending the old base sequence with the new epoch
/// would fail with `OUT_OF_ORDER_SEQUENCE_NUMBER`; reusing seq zero twice on
/// one partition would silently dedup away a record. A long batch pauses
/// between slices.
async fn refresh_sequence_epoch(pendings: &mut [Pending], epoch_gen: u64) {
    let mut index = 0usize;
    let mut walked = 0usize;
    while index < pendings.len() {
        if let Some(pending) = pendings.get_mut(index) {
            if pending.epoch_gen != epoch_gen {
                pending.seq = None;
                pending.batch_base_seq = None;
                pending.batch_len = 1;
                pending.epoch_gen = epoch_gen;
            }
        }
        index = index.saturating_add(1);
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
}

/// True when every record already has a sequence.
///
/// A long batch pauses between slices. The first missing sequence returns
/// immediately.
async fn sequences_already_assigned(pendings: &[Pending]) -> bool {
    let mut walked = 0usize;
    for pending in pendings {
        if pending.seq.is_none() {
            return false;
        }
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    true
}

async fn stamp_sequences(pendings: &mut [Pending], base: i32) {
    let count = pendings.len();
    let mut index = 0usize;
    let mut walked = 0usize;
    while index < pendings.len() {
        if let Some(pending) = pendings.get_mut(index) {
            if pending.seq.is_none() {
                pending.seq = Some(base.saturating_add(i32::try_from(index).unwrap_or(0)));
                pending.batch_base_seq = Some(base);
                pending.batch_len = count;
            }
        }
        index = index.saturating_add(1);
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
}

async fn assign_sequences(
    groups: &mut [(Arc<str>, i32, Vec<Pending>)],
    producer_id: i64,
    seqs: &parking_lot::Mutex<SequenceMap>,
    epoch_gen: u64,
) {
    if producer_id <= RecordBatch::NO_PRODUCER_ID {
        return;
    }
    let one_topic = groups
        .first()
        .is_some_and(|(topic, _, _)| groups.iter().all(|(name, _, _)| Arc::ptr_eq(name, topic)));
    if one_topic {
        let Some(topic) = groups.first().map(|(topic, _, _)| Arc::clone(topic)) else {
            return;
        };
        {
            let mut map = seqs.lock();
            if !map.contains_key(topic.as_ref()) {
                let _ = map.insert(Arc::clone(&topic), HashMap::new());
            }
        }
        for (_, partition, pendings) in groups.iter_mut() {
            refresh_sequence_epoch(pendings, epoch_gen).await;
            if sequences_already_assigned(pendings).await {
                continue;
            }
            let base = {
                let mut map = seqs.lock();
                let Some(parts) = map.get_mut(topic.as_ref()) else {
                    return;
                };
                sequence_in(parts, *partition, pendings.len())
            };
            stamp_sequences(pendings, base).await;
        }
        return;
    }
    for (topic, partition, pendings) in groups.iter_mut() {
        refresh_sequence_epoch(pendings, epoch_gen).await;
        if sequences_already_assigned(pendings).await {
            continue;
        }
        let base = {
            let mut map = seqs.lock();
            sequence_of(&mut map, topic, *partition, pendings.len())
        };
        stamp_sequences(pendings, base).await;
    }
}

fn rewind_sequence(parts: &mut HashMap<i32, i32>, partition: i32, pendings: &[Pending]) {
    let Some(first) = pendings.first() else {
        return;
    };
    let Some(base) = first.seq else {
        return;
    };
    let count = i32::try_from(pendings.len()).unwrap_or(0);
    if let Some(curr) = parts.get_mut(&partition) {
        if *curr == base.saturating_add(count) {
            *curr = base;
        }
    }
}

fn rollback_sequences(
    groups: &[(Arc<str>, i32, Vec<Pending>)],
    producer_id: i64,
    seqs: &parking_lot::Mutex<SequenceMap>,
) {
    if producer_id <= RecordBatch::NO_PRODUCER_ID {
        return;
    }
    let mut g = seqs.lock();
    // A produce batch is one topic. Load that partition map once.
    let one_topic = groups
        .first()
        .is_some_and(|(topic, _, _)| groups.iter().all(|(name, _, _)| Arc::ptr_eq(name, topic)));
    if one_topic {
        let Some(topic) = groups.first().map(|(topic, _, _)| topic.as_ref()) else {
            return;
        };
        let Some(parts) = g.get_mut(topic) else {
            return;
        };
        for (_, partition, pendings) in groups {
            rewind_sequence(parts, *partition, pendings);
        }
        return;
    }
    for (topic, partition, pendings) in groups {
        let Some(parts) = g.get_mut(topic.as_ref()) else {
            continue;
        };
        rewind_sequence(parts, *partition, pendings);
    }
}

type ProduceTopicId = (Arc<str>, [u8; 16]);

/// First id for each topic name. A repeated name keeps that first id. A
/// later topic that reuses an id already kept is an ambiguous UUID. `None`
/// is a missing id and stops the walk. A provided all-zero id is kept: only
/// the metadata lookup treats zero as absent.
fn collect_produce_topic_ids<'a, I>(topics: I) -> std::result::Result<Vec<ProduceTopicId>, String>
where
    I: IntoIterator<Item = (&'a Arc<str>, Option<[u8; 16]>)>,
{
    let mut identities: Vec<ProduceTopicId> = Vec::new();
    let mut seen_names: HashSet<&str> = HashSet::new();
    let mut seen_ids: HashSet<[u8; 16]> = HashSet::new();
    for (topic, id) in topics {
        if !seen_names.insert(topic.as_ref()) {
            continue;
        }
        let Some(id) = id else {
            return Err(topic.to_string());
        };
        if !seen_ids.insert(id) {
            return Err(format!("{topic} (ambiguous UUID)"));
        }
        identities.push((Arc::clone(topic), id));
    }
    Ok(identities)
}

/// First topic id for each name. A later copy of the same name is ignored,
/// including when the first id is all zeros.
async fn fill_topic_ids(ids: &[(Arc<str>, [u8; 16])], index: &mut HashMap<Arc<str>, [u8; 16]>) {
    index.clear();
    let mut walked = 0usize;
    for (name, id) in ids {
        if !index.contains_key(name.as_ref()) {
            let _ = index.insert(Arc::clone(name), *id);
        }
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
}

fn topic_id_for<'a>(
    ids: &'a [(Arc<str>, [u8; 16])],
    index: Option<&'a HashMap<Arc<str>, [u8; 16]>>,
    topic: &Arc<str>,
) -> Option<&'a [u8; 16]> {
    let id = if ids.len() == 1 {
        ids.first().map(|(_, id)| id)
    } else {
        index?.get(topic.as_ref())
    };
    id.filter(|id| **id != [0; 16])
}

/// First name for each non-zero topic id.
async fn fill_ids_by_uuid(ids: &[(Arc<str>, [u8; 16])], index: &mut HashMap<[u8; 16], Arc<str>>) {
    index.clear();
    let mut walked = 0usize;
    for (name, id) in ids {
        if *id != [0; 16] && !index.contains_key(id) {
            let _ = index.insert(*id, Arc::clone(name));
        }
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
}

/// First acknowledgement for one sent partition.
///
/// A name-based response with a non-UTF-8 topic is an error. A later copy of
/// the same partition is ignored, matching the indexed acknowledgement path.
async fn place_produce_ack_slots(
    index: &AckIndex,
    acks: &[crate::protocol::api::ProduceAck],
    slots: &mut [Option<usize>],
    version: i16,
    topic_ids: &[(Arc<str>, [u8; 16])],
    by_uuid: Option<&HashMap<[u8; 16], Arc<str>>>,
) -> Result<()> {
    let mut walked = 0usize;
    for (ack_at, ack) in acks.iter().enumerate() {
        let topic = if version >= 13 {
            name_for_topic_id(topic_ids, by_uuid, ack.topic_id)
        } else {
            Some(
                std::str::from_utf8(&ack.topic)
                    .map_err(|_| Error::protocol("produce response topic is not utf-8"))?,
            )
        };
        if let Some(topic) = topic {
            if let Some(slot) = index.get(topic, ack.partition) {
                if let Some(entry) = slots.get_mut(slot) {
                    if entry.is_none() {
                        *entry = Some(ack_at);
                    }
                }
            }
        }
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    Ok(())
}

fn first_matching_ack(
    version: i16,
    acks: &[ProduceAck],
    topic: &Arc<str>,
    partition: i32,
    topic_ids: &[(Arc<str>, [u8; 16])],
    by_uuid: &HashMap<[u8; 16], Arc<str>>,
) -> Result<Option<usize>> {
    for (ack_at, ack) in acks.iter().enumerate() {
        let name = if version >= 13 {
            let index = (topic_ids.len() > 1).then_some(by_uuid);
            name_for_topic_id(topic_ids, index, ack.topic_id)
        } else {
            Some(
                std::str::from_utf8(&ack.topic)
                    .map_err(|_| Error::protocol("produce response topic is not utf-8"))?,
            )
        };
        if ack.partition == partition && name.is_some_and(|name| name == topic.as_ref()) {
            return Ok(Some(ack_at));
        }
    }
    Ok(None)
}

fn name_for_topic_id<'a>(
    ids: &'a [(Arc<str>, [u8; 16])],
    index: Option<&'a HashMap<[u8; 16], Arc<str>>>,
    id: [u8; 16],
) -> Option<&'a str> {
    if id == [0; 16] {
        return None;
    }
    if ids.len() == 1 {
        return ids
            .first()
            .and_then(|(name, sent)| (*sent == id).then_some(name.as_ref()));
    }
    index?.get(&id).map(|name| name.as_ref())
}

fn sole_partition_acks(partition: i32, sent: &[u8; 16], acks: &[ProduceAck]) -> Result<()> {
    let mut matched = false;
    for ack in acks {
        if *sent == [0; 16] || ack.topic_id == [0; 16] || ack.topic_id != *sent {
            return Err(Error::protocol(
                "Produce v13 response UUID is absent from sent snapshot",
            ));
        }
        if ack.partition != partition || matched {
            return Err(Error::protocol(
                "Produce v13 unsolicited or duplicate partition response",
            ));
        }
        matched = true;
    }
    Ok(())
}

fn clear_ack_parts(parts: &mut HashMap<Arc<str>, HashSet<i32>>) {
    for partitions in parts.values_mut() {
        partitions.clear();
    }
}

async fn fill_ack_topics(
    groups: &[(Arc<str>, i32, Vec<Pending>)],
    name: Option<&Arc<str>>,
    requested: &mut HashMap<Arc<str>, HashSet<i32>>,
) {
    clear_ack_parts(requested);
    let mut walked = 0usize;
    for (topic, partition, _) in groups {
        let skip =
            name.is_some_and(|name| !Arc::ptr_eq(topic, name) && topic.as_ref() != name.as_ref());
        if !skip {
            if let Some(parts) = requested.get_mut(topic.as_ref()) {
                let _ = parts.insert(*partition);
            } else {
                let mut parts = HashSet::new();
                let _ = parts.insert(*partition);
                let _ = requested.insert(Arc::clone(topic), parts);
            }
        }
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
}

fn ack_partition_is_new(
    seen: &mut HashMap<Arc<str>, HashSet<i32>>,
    topic: &Arc<str>,
    partition: i32,
) -> bool {
    if let Some(parts) = seen.get_mut(topic.as_ref()) {
        return parts.insert(partition);
    }
    let mut parts = HashSet::new();
    let _ = parts.insert(partition);
    let _ = seen.insert(Arc::clone(topic), parts);
    true
}

async fn solicited_v13_acks(
    groups: &[(Arc<str>, i32, Vec<Pending>)],
    acks: &[ProduceAck],
    by_id: &HashMap<[u8; 16], Arc<str>>,
    requested: &mut HashMap<Arc<str>, HashSet<i32>>,
    seen: &mut HashMap<Arc<str>, HashSet<i32>>,
) -> Result<()> {
    fill_ack_topics(groups, None, requested).await;
    clear_ack_parts(seen);
    accept_solicited_acks(acks, by_id, requested, seen).await
}

async fn accept_solicited_acks(
    acks: &[ProduceAck],
    by_id: &HashMap<[u8; 16], Arc<str>>,
    requested: &HashMap<Arc<str>, HashSet<i32>>,
    seen: &mut HashMap<Arc<str>, HashSet<i32>>,
) -> Result<()> {
    let mut walked = 0usize;
    for ack in acks {
        let Some(name) = by_id.get(&ack.topic_id) else {
            return Err(Error::protocol(
                "Produce v13 response UUID is absent from sent snapshot",
            ));
        };
        let known = requested
            .get(name.as_ref())
            .is_some_and(|parts| parts.contains(&ack.partition));
        if !known || !ack_partition_is_new(seen, name, ack.partition) {
            return Err(Error::protocol(
                "Produce v13 unsolicited or duplicate partition response",
            ));
        }
        walked = walked.saturating_add(1);
        if walked == 2 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    Ok(())
}

fn reserve_len<T>(items: &mut Vec<T>, count: usize) {
    if items.capacity() < count {
        items.reserve(count - items.len());
    }
}

/// Index groups for a Produce body.
///
/// Filling 12,000,000 partitions of one topic held the caller for 190
/// milliseconds. That fill pauses every 8,192 partitions. A second topic
/// still starts a fresh index.
async fn index_produce_groups(
    groups: &[(Arc<str>, i32, Vec<Pending>)],
    scratch: &mut ProduceGroupScratch,
) {
    scratch.topics.clear();
    for parts in &mut scratch.parts {
        parts.clear();
    }
    // Steady-state batches share one topic allocation, so the name map is unused.
    // The pointer check and the index fill are the same walk.
    if let Some((first, _, _)) = groups.first() {
        if scratch.parts.is_empty() {
            scratch.parts.push(Vec::new());
        }
        let mut same = true;
        if let Some(parts) = scratch.parts.first_mut() {
            let mut walked = 0usize;
            for (index, (topic, _, _)) in groups.iter().enumerate() {
                if !Arc::ptr_eq(topic, first) {
                    same = false;
                    break;
                }
                if parts.len() == parts.capacity() {
                    let next_cap = groups.len().min(parts.len().saturating_add(64 * 1024));
                    reserve_len(parts, next_cap);
                }
                parts.push(index);
                walked = walked.saturating_add(1);
                if walked == 2 * 1024 {
                    walked = 0;
                    tokio::task::yield_now().await;
                }
            }
            if !same {
                parts.clear();
            }
        }
        if same {
            scratch.topics.push(0);
            return;
        }
    }
    scratch.topic_slots.clear();
    let mut walked = 0usize;
    for (index, (topic, _, _)) in groups.iter().enumerate() {
        if let Some(&slot) = scratch.topic_slots.get(topic.as_ref()) {
            if let Some(parts) = scratch.parts.get_mut(slot) {
                parts.push(index);
            }
        } else {
            let slot = scratch.topics.len();
            if scratch.topics.len() == scratch.topics.capacity() {
                let next_cap = groups
                    .len()
                    .min(scratch.topics.len().saturating_add(64 * 1024));
                reserve_len(&mut scratch.topics, next_cap);
            }
            scratch.topics.push(index);
            if scratch.parts.len() == slot {
                scratch.parts.push(Vec::new());
            }
            if let Some(parts) = scratch.parts.get_mut(slot) {
                parts.push(index);
            }
            let _ = scratch.topic_slots.insert(Arc::clone(topic), slot);
        }
        walked = walked.saturating_add(1);
        if walked == 2 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
}

#[cfg(test)]
#[expect(
    clippy::too_many_arguments,
    reason = "produce body needs pid, epoch, seq, and batch knobs together"
)]
fn encode_produce_body(
    buf: &mut BytesMut,
    version: i16,
    acks: i16,
    timeout_ms: i32,
    groups: &mut [(Arc<str>, i32, Vec<Pending>)],
    topic_ids: &[(Arc<str>, [u8; 16])],
    compression: Compression,
    now: i64,
    producer_id: i64,
    producer_epoch: i16,
    transactional_id: Option<&str>,
    scratch: &mut CompressScratch,
    groups_scratch: &mut ProduceGroupScratch,
) -> Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| Error::protocol("produce encode runtime"))?
        .block_on(encode_produce_body_async(
            buf,
            version,
            acks,
            timeout_ms,
            groups,
            topic_ids,
            compression,
            now,
            producer_id,
            producer_epoch,
            transactional_id,
            scratch,
            groups_scratch,
        ))
}

#[expect(
    clippy::too_many_arguments,
    reason = "produce body needs pid, epoch, seq, and batch knobs together"
)]
async fn encode_produce_body_async(
    buf: &mut BytesMut,
    version: i16,
    acks: i16,
    timeout_ms: i32,
    groups: &mut [(Arc<str>, i32, Vec<Pending>)],
    topic_ids: &[(Arc<str>, [u8; 16])],
    compression: Compression,
    now: i64,
    producer_id: i64,
    producer_epoch: i16,
    transactional_id: Option<&str>,
    scratch: &mut CompressScratch,
    groups_scratch: &mut ProduceGroupScratch,
) -> Result<()> {
    if version < 7 && compression.id() == 4 {
        return Err(Error::Unsupported(
            "zstd produce requires Produce v7 or newer".into(),
        ));
    }
    // v9–v12 share this compact request layout (v10+ CurrentLeader is
    // response-only; v12 transaction V2 is Produce-does-AddPartitionsToTxn).
    // v13 substitutes the retained UUID for each compact topic name.
    // Must stay in sync with the identity-aware and name-based protocol helpers.
    let flexible = version >= 9;
    let transactional = transactional_id.is_some();
    if version >= 3 {
        crate::protocol::buf::put_string(buf, flexible, transactional_id)?;
    }
    buf.put_i16(acks);
    buf.put_i32(timeout_ms);
    index_produce_groups(groups, groups_scratch).await;
    crate::protocol::buf::put_array_len(buf, flexible, Some(groups_scratch.topics.len()))?;
    if version >= 13 && topic_ids.len() > 1 {
        fill_topic_ids(topic_ids, &mut groups_scratch.topic_ids).await;
    }
    write_indexed_produce_topics(
        buf,
        version,
        groups,
        topic_ids,
        compression,
        now,
        producer_id,
        producer_epoch,
        transactional,
        scratch,
        groups_scratch,
    )
    .await?;
    if flexible {
        crate::protocol::buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Write one indexed produce topic after another.
///
/// Encoding 80,000 topics of one record each held the caller for 180
/// milliseconds. The pause counts partitions across topics, every 8,192.
/// Partitions already written stay in the buffer. A topic with no
/// partitions still counts once.
#[expect(
    clippy::too_many_arguments,
    reason = "produce body needs pid, epoch, seq, and batch knobs together"
)]
async fn write_indexed_produce_topics(
    buf: &mut BytesMut,
    version: i16,
    groups: &mut [(Arc<str>, i32, Vec<Pending>)],
    topic_ids: &[(Arc<str>, [u8; 16])],
    compression: Compression,
    now: i64,
    producer_id: i64,
    producer_epoch: i16,
    transactional: bool,
    scratch: &mut CompressScratch,
    groups_scratch: &ProduceGroupScratch,
) -> Result<()> {
    let flexible = version >= 9;
    let topic_count = groups_scratch.topics.len();
    let mut walked = 0usize;
    for topic_slot in 0..topic_count {
        let Some(group_at) = groups_scratch.topics.get(topic_slot).copied() else {
            continue;
        };
        let Some((topic, _, _)) = groups.get(group_at) else {
            continue;
        };
        if version >= 13 {
            let indexed = (topic_ids.len() > 1).then_some(&groups_scratch.topic_ids);
            let id = topic_id_for(topic_ids, indexed, topic).ok_or_else(|| {
                Error::Unsupported(format!("Produce v13 missing topic ID for {topic}"))
            })?;
            buf.extend_from_slice(id);
        } else {
            crate::protocol::buf::put_string(buf, flexible, Some(topic.as_ref()))?;
        }
        let part_count = groups_scratch
            .parts
            .get(topic_slot)
            .map(Vec::len)
            .unwrap_or(0);
        crate::protocol::buf::put_array_len(buf, flexible, Some(part_count))?;
        if part_count == 0 {
            walked = walked.saturating_add(1);
            if walked == 512 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        for part_slot in 0..part_count {
            let Some(i) = groups_scratch
                .parts
                .get(topic_slot)
                .and_then(|parts| parts.get(part_slot))
                .copied()
            else {
                continue;
            };
            let Some((_, partition, pendings)) = groups.get_mut(i) else {
                continue;
            };
            buf.put_i32(*partition);
            let base_sequence = pendings.first().and_then(|p| p.seq).unwrap_or(
                if producer_id <= RecordBatch::NO_PRODUCER_ID {
                    RecordBatch::NO_SEQUENCE
                } else {
                    0
                },
            );
            if flexible {
                let mark = buf.len();
                if let Err(error) = encode_flexible_partition_async(
                    buf,
                    pendings,
                    compression,
                    now,
                    producer_id,
                    producer_epoch,
                    base_sequence,
                    transactional,
                    scratch,
                )
                .await
                {
                    buf.truncate(mark);
                    return Err(error);
                }
                crate::protocol::buf::put_empty_tagged_fields(buf);
            } else {
                let mark = buf.len();
                if let Err(error) = encode_classic_partition_async(
                    buf,
                    pendings,
                    compression,
                    now,
                    producer_id,
                    producer_epoch,
                    base_sequence,
                    transactional,
                    scratch,
                )
                .await
                {
                    buf.truncate(mark);
                    return Err(error);
                }
            }
            walked = walked.saturating_add(1);
            if walked == 512 {
                walked = 0;
                tokio::task::yield_now().await;
            }
        }
        if flexible {
            crate::protocol::buf::put_empty_tagged_fields(buf);
        }
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "flexible partition encode shares the produce batch knobs"
)]
async fn encode_flexible_partition_async(
    buf: &mut BytesMut,
    pendings: &mut [Pending],
    compression: Compression,
    now: i64,
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    transactional: bool,
    scratch: &mut CompressScratch,
) -> Result<()> {
    let (header, size) = measure_pending_batch(
        pendings,
        compression,
        now,
        producer_id,
        producer_epoch,
        base_sequence,
        transactional,
    )
    .await?;
    if compression == Compression::None {
        let compact = crate::protocol::buf::u32_from_usize(size)?
            .checked_add(1)
            .ok_or_else(|| Error::protocol("compact bytes overflow"))?;
        reserve_produce_tail(
            buf,
            crate::protocol::buf::unsigned_varint_size(compact).saturating_add(size),
        );
        crate::protocol::buf::put_unsigned_varint(buf, compact);
        let start = buf.len();
        write_uncompressed_pendings(buf, &header, pendings, now, scratch).await?;
        if buf.len().saturating_sub(start) != size {
            return Err(Error::protocol("uncompressed batch length mismatch"));
        }
        return Ok(());
    }
    scratch.reserve_section(size);
    let batch_len = pack_compressed_pendings(&header, pendings, now, scratch).await?;
    let compact = crate::protocol::buf::u32_from_usize(batch_len)?
        .checked_add(1)
        .ok_or_else(|| Error::protocol("compact bytes overflow"))?;
    reserve_produce_tail(
        buf,
        crate::protocol::buf::unsigned_varint_size(compact).saturating_add(batch_len),
    );
    crate::protocol::buf::put_unsigned_varint(buf, compact);
    let start = buf.len();
    crate::protocol::records::write_packed_batch(buf, &header, scratch)?;
    if buf.len().saturating_sub(start) != batch_len {
        return Err(Error::protocol("compressed batch length mismatch"));
    }
    scratch.shrink_to_caps();
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "classic partition encode shares the produce batch knobs"
)]
async fn encode_classic_partition_async(
    buf: &mut BytesMut,
    pendings: &mut [Pending],
    compression: Compression,
    now: i64,
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    transactional: bool,
    scratch: &mut CompressScratch,
) -> Result<()> {
    let (header, size) = measure_pending_batch(
        pendings,
        compression,
        now,
        producer_id,
        producer_epoch,
        base_sequence,
        transactional,
    )
    .await?;
    let batch_len = if compression == Compression::None {
        size
    } else {
        scratch.reserve_section(size);
        pack_compressed_pendings(&header, pendings, now, scratch).await?
    };
    let wire_len = crate::protocol::buf::i32_from_usize(batch_len)?;
    reserve_produce_tail(buf, 4usize.saturating_add(batch_len));
    buf.put_i32(wire_len);
    let start = buf.len();
    if compression == Compression::None {
        write_uncompressed_pendings(buf, &header, pendings, now, scratch).await?;
    } else {
        crate::protocol::records::write_packed_batch(buf, &header, scratch)?;
        scratch.shrink_to_caps();
    }
    if buf.len().saturating_sub(start) != batch_len {
        return Err(Error::protocol("classic batch length mismatch"));
    }
    Ok(())
}

// Measure the wire batch for no compression, or the unpacked section for a codec.
async fn measure_pending_batch(
    pendings: &[Pending],
    compression: Compression,
    now: i64,
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    transactional: bool,
) -> Result<(BatchHeader, usize)> {
    let base_timestamp = pendings
        .first()
        .and_then(|pending| pending.rec.timestamp)
        .unwrap_or(now);
    let mut header = BatchHeader {
        attributes: (compression as i16)
            | if transactional {
                crate::protocol::records::ATTR_TRANSACTIONAL
            } else {
                0
            },
        base_timestamp,
        max_timestamp: base_timestamp,
        count: crate::protocol::buf::i32_from_usize(pendings.len())?,
        producer_id,
        producer_epoch,
        base_sequence,
        ..BatchHeader::default()
    };
    let mut size = if compression == Compression::None {
        crate::protocol::buf::usize_from_i32(RecordBatch::RECORD_BATCH_OVERHEAD)?
    } else {
        0
    };
    let mut max_timestamp = base_timestamp;
    let mut walked = 0usize;
    for (index, pending) in pendings.iter().enumerate() {
        let record = EncodeRecord {
            timestamp: pending.rec.timestamp.unwrap_or(now),
            key: pending.rec.key.as_deref(),
            value: pending.rec.value.as_deref(),
            headers: &pending.rec.headers,
        };
        size = size
            .checked_add(crate::protocol::records::encoded_record_wire(
                &header, index, &record,
            )?)
            .ok_or_else(|| Error::protocol("batch size overflow"))?;
        max_timestamp = max_timestamp.max(record.timestamp);
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    header.max_timestamp = max_timestamp;
    Ok((header, size))
}

fn sequence_in(parts: &mut HashMap<i32, i32>, partition: i32, count: usize) -> i32 {
    let added = i32::try_from(count).unwrap_or(i32::MAX);
    if let Some(slot) = parts.get_mut(&partition) {
        let base = *slot;
        *slot = slot.saturating_add(added);
        return base;
    }
    let _ = parts.insert(partition, added);
    0
}

fn sequence_of(map: &mut SequenceMap, topic: &Arc<str>, partition: i32, count: usize) -> i32 {
    if let Some(parts) = map.get_mut(topic.as_ref()) {
        return sequence_in(parts, partition, count);
    }
    let added = i32::try_from(count).unwrap_or(i32::MAX);
    let mut parts = HashMap::new();
    let _ = parts.insert(partition, added);
    let _ = map.insert(Arc::clone(topic), parts);
    0
}

fn reserve_produce_tail(buf: &mut BytesMut, extra: usize) {
    let needed = buf.len().saturating_add(extra);
    if buf.capacity() < needed {
        buf.reserve(needed - buf.len());
    }
}

async fn pack_compressed_pendings(
    header: &BatchHeader,
    pendings: &mut [Pending],
    now: i64,
    scratch: &mut CompressScratch,
) -> Result<usize> {
    let compression = Compression::from_attributes(header.attributes)?;
    crate::protocol::records::begin_packed_section(scratch);
    let mut written = 0usize;
    let mut walked = 0usize;
    let mut encode_error = None;
    for (index, pending) in pendings.iter_mut().enumerate() {
        let appended = {
            let rec = EncodeRecord {
                timestamp: *pending.rec.timestamp.get_or_insert(now),
                key: pending.rec.key.as_deref(),
                value: pending.rec.value.as_deref(),
                headers: &pending.rec.headers,
            };
            crate::protocol::records::append_packed_record(
                scratch,
                header,
                index,
                &rec,
                compression,
            )
        };
        if let Err(error) = appended {
            encode_error = Some(error);
            break;
        }
        written = index.saturating_add(1);
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    if let Some(error) = encode_error {
        crate::protocol::records::abandon_packed(scratch);
        return Err(error);
    }
    crate::protocol::records::finish_packed_section_cooperative(
        scratch,
        header,
        written,
        compression,
    )
    .await
}

async fn write_uncompressed_pendings(
    buf: &mut BytesMut,
    header: &BatchHeader,
    pendings: &mut [Pending],
    now: i64,
    scratch: &mut CompressScratch,
) -> Result<()> {
    let original = buf.len();
    let (batch_start, batch_len_pos, crc_pos, crc_start) =
        crate::protocol::records::start_record_batch(buf, header);
    let mut header_wires = std::mem::take(&mut scratch.header_wires);
    let mut written = 0usize;
    let mut walked = 0usize;
    let mut encode_error = None;
    for (index, pending) in pendings.iter_mut().enumerate() {
        let rec = EncodeRecord {
            timestamp: *pending.rec.timestamp.get_or_insert(now),
            key: pending.rec.key.as_deref(),
            value: pending.rec.value.as_deref(),
            headers: &pending.rec.headers,
        };
        if let Err(error) = crate::protocol::records::encode_record(
            buf,
            &rec,
            crate::protocol::records::absolute_offset_delta(header.base_offset, index)?,
            crate::protocol::records::timestamp_delta(header.base_timestamp, rec.timestamp)?,
            &mut header_wires,
        ) {
            encode_error = Some(error);
            break;
        }
        written = index.saturating_add(1);
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    scratch.header_wires = header_wires;
    if let Some(error) = encode_error {
        buf.truncate(original);
        return Err(error);
    }
    if header.count != crate::protocol::buf::i32_from_usize(written)? {
        buf.truncate(original);
        return Err(Error::protocol("record count differs from header"));
    }
    if let Err(error) = crate::protocol::records::finish_record_batch(
        buf,
        batch_start,
        batch_len_pos,
        crc_pos,
        crc_start,
    ) {
        buf.truncate(original);
        return Err(error);
    }
    Ok(())
}

async fn complete_acks0(
    shared: &Shared,
    groups: impl IntoIterator<Item = (Arc<str>, i32, Vec<Pending>)>,
    ack_tracker: &mut Option<(Arc<str>, Arc<crate::metrics::ProduceTopicTracker>)>,
) {
    for (topic, part, mut pendings) in groups {
        shared.retire_sticky(&pendings, false);
        shared.release_buffer(sum_pending_bytes(&pendings).await);
        let n = u64::try_from(pendings.len()).unwrap_or(u64::MAX);
        let tracker = shared.topic_tracker_cached(ack_tracker, &topic);
        shared.note_acked_on(&tracker, n);
        // KL09-18: one clock read per batch; per-record latencies
        // fold locally (no atomics, no lookups).
        let ack = Instant::now();
        let sample_ns = pendings
            .first()
            .map(|p| ack_latency_ns(ack, p.queued_at))
            .unwrap_or(0);
        let (lat_n, lat_sum, lat_min, lat_max) = fold_queued_latency(&pendings, ack).await;
        let mut stamped = None;
        let chunks = detach_pending_chunks(&mut pendings).await;
        for chunk in chunks {
            for p in chunk {
                // KL09-16: build ack metadata only when a caller oneshot
                // or an interceptor consumes it.
                if p.tx.is_none() && shared.interceptors.is_empty() {
                    continue;
                }
                let now = *stamped.get_or_insert_with(now_ms);
                let md = record_metadata(
                    &topic,
                    part,
                    RecordMetadata::INVALID_OFFSET,
                    0,
                    &p.rec,
                    RecordBatch::NO_TIMESTAMP,
                    now,
                );
                shared.interceptors.on_ack(&md);
                if let Some(tx) = p.tx {
                    drop(tx.send(Ok(md)));
                }
            }
        }
        shared.note_ack_latency_on(
            &tracker,
            crate::metrics::BatchLatency {
                n: lat_n,
                sum_nanos: lat_sum,
                min_nanos: lat_min,
                max_nanos: lat_max,
                sample_ns,
            },
        );
    }
}

/// Fold per-record ack latency without touching atomics.
///
/// A long batch pauses between slices.
async fn fold_queued_latency(pendings: &[Pending], ack: Instant) -> (u64, u64, u64, u64) {
    let mut lat_n = 0u64;
    let mut lat_sum = 0u64;
    let mut lat_min = u64::MAX;
    let mut lat_max = 0u64;
    let mut walked = 0usize;
    for pending in pendings {
        let ns = ack_latency_ns(ack, pending.queued_at);
        lat_n += 1;
        lat_sum = lat_sum.saturating_add(ns);
        lat_min = lat_min.min(ns);
        lat_max = lat_max.max(ns);
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    (lat_n, lat_sum, lat_min, lat_max)
}

fn fail_groups(
    shared: &Shared,
    groups: impl IntoIterator<Item = (Arc<str>, i32, Vec<Pending>)>,
    err: Error,
) {
    for (_, _, pendings) in groups {
        fail_pendings(shared, pendings, clone_err(&err));
    }
}

fn fail_pendings(shared: &Shared, pendings: Vec<Pending>, err: Error) {
    let _empty = fail_kept_pendings_sync(shared, pendings, err);
}

fn fail_one_pending(shared: &Shared, pending: Pending, err: &Error, one_topic: bool) {
    if !one_topic {
        shared.note_errors(&pending.rec.topic, 1);
    }
    shared.interceptors.on_error(err);
    if let Some(tx) = pending.tx {
        drop(tx.send(Err(clone_err(err))));
    }
}

fn one_failure_topic(pendings: &[Pending]) -> bool {
    pendings.first().is_some_and(|first| {
        pendings
            .iter()
            .all(|pending| Arc::ptr_eq(&pending.rec.topic, &first.rec.topic))
    })
}

/// Fail every record and return the emptied batch so its allocation can be reused.
///
/// Drop paths use this synchronous form. The worker uses
/// [`fail_kept_pendings`], which pauses while a long batch is still being released.
fn fail_kept_pendings_sync(
    shared: &Shared,
    mut pendings: Vec<Pending>,
    err: Error,
) -> Vec<Pending> {
    shared.retire_sticky(&pendings, true);
    shared.release_buffer(pendings_bytes(&pendings));
    let one_topic = one_failure_topic(&pendings);
    if one_topic {
        if let Some(first) = pendings.first() {
            let n = u64::try_from(pendings.len()).unwrap_or(u64::MAX);
            shared.note_errors(&first.rec.topic, n);
        }
    }
    for pending in pendings.drain(..) {
        fail_one_pending(shared, pending, &err, one_topic);
    }
    pendings
}

/// [`fail_kept_pendings_sync`], pausing while record sizes and callbacks are still running.
async fn fail_kept_pendings(
    shared: &Shared,
    mut pendings: Vec<Pending>,
    err: Error,
) -> Vec<Pending> {
    shared.retire_sticky(&pendings, true);
    let bytes = sum_pending_bytes(&pendings).await;
    shared.release_buffer(bytes);
    let one_topic = one_failure_topic(&pendings);
    if one_topic {
        if let Some(first) = pendings.first() {
            let n = u64::try_from(pendings.len()).unwrap_or(u64::MAX);
            shared.note_errors(&first.rec.topic, n);
        }
    }
    let chunks = detach_pending_chunks(&mut pendings).await;
    for mut chunk in chunks {
        for pending in chunk.drain(..) {
            fail_one_pending(shared, pending, &err, one_topic);
        }
        tokio::task::yield_now().await;
    }
    pendings
}

/// Move records off `pendings` in order, leaving its allocation in place.
///
/// Each slice is taken from the tail and the slices are restored to front-to-back
/// order. A long batch pauses between slices.
async fn detach_pending_chunks(pendings: &mut Vec<Pending>) -> Vec<Vec<Pending>> {
    let mut chunks = Vec::new();
    while !pendings.is_empty() {
        let start = pendings.len().saturating_sub(512);
        chunks.push(pendings.split_off(start));
        if !pendings.is_empty() {
            tokio::task::yield_now().await;
        }
    }
    chunks.reverse();
    chunks
}

async fn sum_pending_bytes(pendings: &[Pending]) -> u64 {
    let mut total = 0u64;
    let mut walked = 0usize;
    for pending in pendings {
        total = total.saturating_add(rec_bytes(&pending.rec));
        walked = walked.saturating_add(1);
        if walked == 8 * 1024 {
            walked = 0;
            tokio::task::yield_now().await;
        }
    }
    if walked != 0 {
        tokio::task::yield_now().await;
    }
    total
}

fn clone_err(err: &Error) -> Error {
    err.clone()
}

fn pick_part(rec: &ProduceRecord, np: i32, partitioner: &dyn Partitioner) -> i32 {
    if let Some(p) = rec.partition {
        return p;
    }
    if np <= 0 {
        return 0;
    }
    let p = partitioner.partition(rec.topic.as_ref(), rec.key.as_deref(), np);
    if (0..np).contains(&p) {
        p
    } else {
        to_positive(p) % np
    }
}

fn publish_meta_err(shared: &Shared, err: Option<Error>) {
    let mut slot = shared.last_meta_err.lock();
    let present = err.is_some();
    *slot = err;
    shared.meta_err_set.store(present, Ordering::Release);
}

fn peek_meta_err(shared: &Shared) -> Option<Error> {
    if !shared.meta_err_set.load(Ordering::Acquire) {
        return None;
    }
    shared.last_meta_err.lock().as_ref().map(clone_err)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn serialized_bytes_size(bytes: Option<&Bytes>) -> i32 {
    bytes
        .map(|b| i32::try_from(b.len()).unwrap_or(i32::MAX))
        .unwrap_or(-1)
}

fn record_metadata(
    topic: &Arc<str>,
    partition: i32,
    base_offset: i64,
    batch_index: i32,
    rec: &ProduceRecord,
    log_append_time_ms: i64,
    now_ms: i64,
) -> RecordMetadata {
    let timestamp = if log_append_time_ms >= 0 {
        log_append_time_ms
    } else {
        rec.timestamp.unwrap_or(now_ms)
    };
    let offset = if base_offset == RecordMetadata::INVALID_OFFSET {
        base_offset
    } else {
        base_offset + i64::from(batch_index)
    };
    RecordMetadata {
        topic: Arc::clone(topic),
        partition,
        offset,
        timestamp,
        serialized_key_size: serialized_bytes_size(rec.key.as_ref()),
        serialized_value_size: serialized_bytes_size(rec.value.as_ref()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct ThirdLockFixture {
        shared: Arc<Shared>,
        listener: tokio::net::TcpListener,
        meta_peer: tokio::net::TcpStream,
        old_peer: tokio::net::TcpStream,
        new_peer: tokio::net::TcpStream,
        new: CoordinatorConnection,
        release: oneshot::Sender<()>,
        holder: tokio::task::JoinHandle<()>,
    }

    async fn third_lock_coordinator(
        listener: &tokio::net::TcpListener,
        name: &str,
    ) -> (CoordinatorConnection, tokio::net::TcpStream) {
        let addr = listener.local_addr().unwrap().to_string();
        let conn = BrokerConn::connect(&addr, name, Duration::from_secs(2))
            .await
            .unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        (
            CoordinatorConnection {
                conn,
                init_producer_id_version: Some(3),
                keys: vec![ApiVersion {
                    api_key: ADD_PARTITIONS_TO_TXN,
                    min_version: 0,
                    max_version: 0,
                }],
            },
            peer,
        )
    }

    async fn third_lock_fixture() -> ThirdLockFixture {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let meta = BrokerConn::connect(&addr, "third-meta", Duration::from_secs(2))
            .await
            .unwrap();
        let (meta_peer, _) = listener.accept().await.unwrap();
        let (old, old_peer) = third_lock_coordinator(&listener, "third-old").await;
        let (new, new_peer) = third_lock_coordinator(&listener, "third-new").await;
        let (acquired_tx, acquired_rx) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        let holder = tokio::spawn(old.conn.test_hold_stream(acquired_tx, release_rx));
        acquired_rx.await.unwrap();
        let shared = test_shared(ProducerConfig::default().transactional_id("third"), meta);
        *shared.txn.lock().await = Some(old);
        ThirdLockFixture {
            shared,
            listener,
            meta_peer,
            old_peer,
            new_peer,
            new,
            release,
            holder,
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn replacement_cancel_retains_closed_coordinator() {
        use std::task::Poll;

        let fixture = third_lock_fixture().await;
        let ThirdLockFixture {
            shared,
            listener: _listener,
            meta_peer: _meta_peer,
            old_peer: _old_peer,
            new_peer: _new_peer,
            new,
            release,
            holder,
        } = fixture;
        let mut call = Box::pin(replace_txn_coordinator(
            &shared,
            new,
            Instant::now() + Duration::from_secs(5),
        ));
        let pending = std::future::poll_fn(|cx| {
            Poll::Ready(std::future::Future::poll(call.as_mut(), cx).is_pending())
        })
        .await;
        assert!(pending);
        assert!(shared.txn.try_lock().is_err());
        println!("PL_REPLACEMENT_RETIREMENT_HELD");
        drop(call);
        let guard = shared.txn.lock().await;
        assert!(
            guard.as_ref().is_some_and(|coord| coord.conn.is_closed()),
            "PL_REPLACEMENT_CANCEL_EMPTIED_COORDINATOR"
        );
        drop(guard);
        assert!(release.send(()).is_ok());
        holder.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn replacement_timeout_retains_coordinator_and_recovers() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let fixture = third_lock_fixture().await;
        let ThirdLockFixture {
            shared,
            listener,
            meta_peer: _meta_peer,
            old_peer: _old_peer,
            new_peer: _new_peer,
            new,
            release,
            holder,
        } = fixture;
        println!("PL_REPLACEMENT_STREAM_HELD");
        let result = tokio::time::timeout(
            Duration::from_secs(4),
            replace_txn_coordinator(&shared, new, Instant::now() + Duration::from_millis(200)),
        )
        .await;
        assert!(
            matches!(result, Ok(Err(Error::Timeout))),
            "PL_REPLACEMENT_TIMEOUT_BROKEN"
        );
        let guard = shared.txn.lock().await;
        assert!(
            guard.as_ref().is_some_and(|coord| coord.conn.is_closed()),
            "PL_REPLACEMENT_TIMEOUT_EMPTIED_COORDINATOR"
        );
        drop(guard);
        assert!(release.send(()).is_ok());
        holder.await.unwrap();

        let (next, mut peer) = third_lock_coordinator(&listener, "third-recovered").await;
        let guard = replace_txn_coordinator(&shared, next, Instant::now() + Duration::from_secs(3))
            .await
            .unwrap();
        assert!(guard.as_ref().is_some_and(|coord| !coord.conn.is_closed()));
        drop(guard);
        let server_stop = Arc::new(Notify::new());
        let server_done = Arc::clone(&server_stop);
        let server = tokio::spawn(async move {
            let len = peer.read_i32().await.unwrap();
            assert!((8..=4096).contains(&len));
            let mut request = vec![0; usize::try_from(len).unwrap()];
            let _read = peer.read_exact(&mut request).await.unwrap();
            peer.write_i32(4).await.unwrap();
            peer.write_all(&request[4..8]).await.unwrap();
            server_done.notified().await;
        });
        let body = txn_roundtrip(
            &shared,
            ADD_PARTITIONS_TO_TXN,
            0,
            |_| Ok(()),
            Duration::from_secs(3),
            |_| Box::pin(async { Ok(0) }),
        )
        .await
        .unwrap();
        assert!(body.is_empty());
        server_stop.notify_one();
        server.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn replacement_wait_for_slot_obeys_deadline() {
        let fixture = third_lock_fixture().await;
        let ThirdLockFixture {
            shared,
            listener: _listener,
            meta_peer: _meta_peer,
            old_peer: _old_peer,
            new_peer: _new_peer,
            new,
            release,
            holder,
        } = fixture;
        let guard = shared.txn.lock().await;
        println!("PL_REPLACEMENT_SLOT_HELD");
        let result = tokio::time::timeout(
            Duration::from_secs(4),
            replace_txn_coordinator(&shared, new, Instant::now() + Duration::from_millis(200)),
        )
        .await;
        assert!(
            matches!(result, Ok(Err(Error::Timeout))),
            "PL_REPLACEMENT_SLOT_DEADLINE_BROKEN"
        );
        assert!(guard.as_ref().is_some_and(|coord| !coord.conn.is_closed()));
        drop(guard);
        assert!(release.send(()).is_ok());
        holder.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn closed_transaction_coordinator_does_not_use_stale_api_versions() {
        let fixture = third_lock_fixture().await;
        let ThirdLockFixture {
            shared,
            listener: _listener,
            meta_peer: _meta_peer,
            old_peer: _old_peer,
            new_peer: _new_peer,
            new: _new,
            release,
            holder,
        } = fixture;
        {
            let mut guard = shared.txn.lock().await;
            let old = guard.as_mut().unwrap();
            old.keys.clear();
            old.conn.close();
        }
        let result = txn_roundtrip(
            &shared,
            ADD_PARTITIONS_TO_TXN,
            0,
            |_| Ok(()),
            Duration::from_secs(2),
            |_| Box::pin(async { Ok(0) }),
        )
        .await;
        assert!(
            matches!(result, Err(Error::Unsupported(message)) if message.contains("transaction discovery requires")),
            "closed coordinator reused stale API versions"
        );
        assert!(release.send(()).is_ok());
        holder.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn closed_transaction_coordinator_rediscovers_for_epoch_bump() {
        let fixture = third_lock_fixture().await;
        let ThirdLockFixture {
            shared,
            listener: _listener,
            meta_peer: _meta_peer,
            old_peer: _old_peer,
            new_peer: _new_peer,
            new: _new,
            release,
            holder,
        } = fixture;
        let mut guard = shared.txn.lock().await;
        let old = guard.as_mut().unwrap();
        old.init_producer_id_version = None;
        old.conn.close();
        let result = init_producer_id_roundtrip(
            &shared.cfg,
            &mut guard,
            None,
            3,
            None,
            (7, 0),
            &[],
            &HashMap::new(),
            Instant::now() + Duration::from_secs(2),
        )
        .await;
        assert!(
            matches!(result, Err(Error::Unsupported(message)) if message.contains("transaction discovery requires")),
            "closed coordinator reused stale InitProducerId versions"
        );
        drop(guard);
        assert!(release.send(()).is_ok());
        holder.await.unwrap();
    }

    struct ThirdDiscoveryMock {
        addr: String,
        finds: Arc<AtomicUsize>,
        adds: Arc<AtomicUsize>,
        inits: Arc<AtomicUsize>,
        old_closed: Arc<Notify>,
        stop: oneshot::Sender<()>,
        server: tokio::task::JoinHandle<()>,
    }

    async fn third_discovery_mock(retry_first_add: bool) -> ThirdDiscoveryMock {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let finds = Arc::new(AtomicUsize::new(0));
        let adds = Arc::new(AtomicUsize::new(0));
        let inits = Arc::new(AtomicUsize::new(0));
        let old_closed = Arc::new(Notify::new());
        let finds_task = Arc::clone(&finds);
        let adds_task = Arc::clone(&adds);
        let inits_task = Arc::clone(&inits);
        let closed_task = Arc::clone(&old_closed);
        let (stop, mut stop_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let mut clients = tokio::task::JoinSet::new();
            let mut accepted = 0_usize;
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    accepted_socket = listener.accept() => {
                        let (mut socket, _) = accepted_socket.unwrap();
                        let initial = accepted == 0;
                        accepted += 1;
                        let finds = Arc::clone(&finds_task);
                        let adds = Arc::clone(&adds_task);
                        let inits = Arc::clone(&inits_task);
                        let closed = Arc::clone(&closed_task);
                        let _handler = clients.spawn(async move {
                            while let Ok(len) = socket.read_i32().await {
                                assert!((8..=65_536).contains(&len));
                                let mut frame = vec![0; usize::try_from(len).unwrap()];
                                if socket.read_exact(&mut frame).await.is_err() {
                                    break;
                                }
                                let mut input = frame.as_slice();
                                let header = crate::protocol::header::decode_request_header(&mut input).unwrap();
                                let mut body = BytesMut::new();
                                match header.api_key {
                                    crate::protocol::api_keys::API_VERSIONS => {
                                        use crate::protocol::api::{encode_api_versions_response, ApiVersionsResponse};
                                        let versions = ApiVersionsResponse {
                                            error_code: 0,
                                            api_keys: vec![
                                                ApiVersion { api_key: FIND_COORDINATOR, min_version: 1, max_version: 1 },
                                                ApiVersion { api_key: ADD_PARTITIONS_TO_TXN, min_version: 0, max_version: 0 },
                                                ApiVersion { api_key: INIT_PRODUCER_ID, min_version: 3, max_version: 3 },
                                            ],
                                            throttle_time_ms: 0,
                                            supported_features: Vec::new(),
                                            finalized_features_epoch: None,
                                            finalized_features: Vec::new(),
                                            zk_migration_ready: false,
                                        };
                                        encode_api_versions_response(&mut body, header.api_version, &versions).unwrap();
                                    }
                                    FIND_COORDINATOR => {
                                        let _old = finds.fetch_add(1, Ordering::SeqCst);
                                        crate::protocol::group::encode_find_coordinator_response(
                                            &mut body,
                                            header.api_version,
                                            1,
                                            "127.0.0.1",
                                            i32::from(address.port()),
                                            "third",
                                        ).unwrap();
                                    }
                                    ADD_PARTITIONS_TO_TXN => {
                                        use crate::protocol::txn::{decode_add_partitions_to_txn_request, encode_add_partitions_to_txn_response};
                                        let (tid, pid, epoch, topics) =
                                            decode_add_partitions_to_txn_request(&mut input, header.api_version).unwrap();
                                        assert_eq!((tid.as_str(), pid, epoch), ("third", 7, 1));
                                        assert_eq!(topics.len(), 1);
                                        assert_eq!(topics[0].topic, "events");
                                        assert_eq!(topics[0].partitions, vec![0]);
                                        let call = adds.fetch_add(1, Ordering::SeqCst);
                                        let error = if retry_first_add && call == 0 {
                                            error::NOT_COORDINATOR
                                        } else {
                                            0
                                        };
                                        encode_add_partitions_to_txn_response(&mut body, header.api_version, &topics, error).unwrap();
                                    }
                                    INIT_PRODUCER_ID => {
                                        use crate::protocol::idem::{decode_init_producer_id_request, encode_init_producer_id_response};
                                        let (tid, _timeout, pid, epoch) =
                                            decode_init_producer_id_request(&mut input, header.api_version).unwrap();
                                        assert_eq!(tid.as_deref(), Some("third"));
                                        assert_eq!((pid, epoch), (7, 1));
                                        let _old = inits.fetch_add(1, Ordering::SeqCst);
                                        encode_init_producer_id_response(&mut body, header.api_version, 0, 7, 2).unwrap();
                                    }
                                    other => panic!("unexpected mock API {other}"),
                                }
                                let mut response = Vec::new();
                                response.extend_from_slice(&header.correlation_id.to_be_bytes());
                                if crate::protocol::header::response_header_version(header.api_key, header.api_version) >= 1 {
                                    response.push(0);
                                }
                                response.extend_from_slice(&body);
                                if socket.write_i32(i32::try_from(response.len()).unwrap()).await.is_err()
                                    || socket.write_all(&response).await.is_err()
                                {
                                    break;
                                }
                            }
                            if initial {
                                closed.notify_one();
                            }
                        });
                    }
                }
            }
            clients.abort_all();
            while let Some(result) = clients.join_next().await {
                if let Err(error) = result {
                    assert!(error.is_cancelled(), "mock broker handler failed: {error}");
                }
            }
        });
        ThirdDiscoveryMock {
            addr: address.to_string(),
            finds,
            adds,
            inits,
            old_closed,
            stop,
            server,
        }
    }

    async fn third_discovery_shared(addr: &str) -> (Arc<Shared>, tokio::net::TcpStream) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let meta_addr = listener.local_addr().unwrap().to_string();
        let meta = BrokerConn::connect(&meta_addr, "third-meta", Duration::from_secs(2))
            .await
            .unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        let config = ProducerConfig::bootstrap([addr.to_owned()]).transactional_id("third");
        let mut shared = test_shared(config, meta);
        Arc::get_mut(&mut shared).unwrap().find_coord_version = Some(1);
        (shared, peer)
    }

    async fn third_discovery_add(shared: &Shared) -> Result<Bytes> {
        use crate::protocol::txn::{encode_add_partitions_to_txn_request, TxnPartitionsTopic};

        let topics = vec![TxnPartitionsTopic {
            topic: "events".into(),
            partitions: vec![0],
        }];
        txn_roundtrip(
            shared,
            ADD_PARTITIONS_TO_TXN,
            0,
            |buf| encode_add_partitions_to_txn_request(buf, 0, "third", 7, 1, &topics),
            Duration::from_secs(5),
            |body| {
                Box::pin(async move {
                    decode_add_partitions_to_txn_response_cooperative(&mut { body }, 0).await
                })
            },
        )
        .await
    }

    #[tokio::test(flavor = "current_thread")]
    async fn replacement_rediscovery_retries_real_coordinator_rpc() {
        let mock = third_discovery_mock(true).await;
        let (shared, _meta_peer) = third_discovery_shared(&mock.addr).await;
        let old = BrokerConn::connect(&mock.addr, "third-old", Duration::from_secs(2))
            .await
            .unwrap();
        *shared.txn.lock().await = Some(CoordinatorConnection {
            conn: old,
            init_producer_id_version: Some(3),
            keys: vec![ApiVersion {
                api_key: ADD_PARTITIONS_TO_TXN,
                min_version: 0,
                max_version: 0,
            }],
        });
        let body = third_discovery_add(&shared).await.unwrap();
        let mut input = body.as_ref();
        assert_eq!(
            crate::protocol::txn::decode_add_partitions_to_txn_response(&mut input, 0).unwrap(),
            0
        );
        assert_eq!(mock.adds.load(Ordering::SeqCst), 2);
        assert!(mock.finds.load(Ordering::SeqCst) >= 1);
        tokio::time::timeout(Duration::from_secs(3), mock.old_closed.notified())
            .await
            .unwrap();
        assert!(mock.stop.send(()).is_ok());
        mock.server.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn missing_transaction_coordinator_rediscovers_before_rpc() {
        let mock = third_discovery_mock(false).await;
        let (shared, _meta_peer) = third_discovery_shared(&mock.addr).await;
        assert!(shared.txn.lock().await.is_none());
        let body = third_discovery_add(&shared).await.unwrap();
        let mut input = body.as_ref();
        assert_eq!(
            crate::protocol::txn::decode_add_partitions_to_txn_response(&mut input, 0).unwrap(),
            0
        );
        assert_eq!(mock.adds.load(Ordering::SeqCst), 1);
        assert!(mock.finds.load(Ordering::SeqCst) >= 1);
        assert!(shared.txn.lock().await.is_some());
        assert!(mock.stop.send(()).is_ok());
        mock.server.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn closed_transaction_coordinator_rediscovers_and_bumps_epoch() {
        let mock = third_discovery_mock(false).await;
        let (shared, _meta_peer) = third_discovery_shared(&mock.addr).await;
        let mut old = BrokerConn::connect(&mock.addr, "third-old", Duration::from_secs(2))
            .await
            .unwrap();
        old.close();
        *shared.txn.lock().await = Some(CoordinatorConnection {
            conn: old,
            init_producer_id_version: None,
            keys: Vec::new(),
        });
        let mut guard = shared.txn.lock().await;
        let (body, version) = init_producer_id_roundtrip(
            &shared.cfg,
            &mut guard,
            None,
            3,
            Some(1),
            (7, 1),
            &[],
            &HashMap::new(),
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert_eq!(version, 3);
        let mut input = body.as_ref();
        let (error, pid, epoch, ..) =
            crate::protocol::idem::decode_init_producer_id_response(&mut input, version).unwrap();
        assert_eq!((error, pid, epoch), (0, 7, 2));
        assert_eq!(mock.inits.load(Ordering::SeqCst), 1);
        assert!(mock.finds.load(Ordering::SeqCst) >= 1);
        assert!(guard.as_ref().is_some_and(|coord| !coord.conn.is_closed()));
        drop(guard);
        assert!(mock.stop.send(()).is_ok());
        mock.server.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn txn_roundtrip_times_out_waiting_for_initial_lock() {
        use std::task::Poll;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let meta = BrokerConn::connect(&addr, "lock-test", Duration::from_secs(1))
            .await
            .unwrap();
        let (_peer, _) = listener.accept().await.unwrap();
        let shared = test_shared(
            ProducerConfig::default().transactional_id("lock-test"),
            meta,
        );
        let guard = shared.txn.lock().await;
        let encodes = AtomicUsize::new(0);
        let mut call = Box::pin(txn_roundtrip(
            &shared,
            ADD_PARTITIONS_TO_TXN,
            0,
            |_| {
                let _old = encodes.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
            Duration::from_secs(2),
            |_| Box::pin(async { Ok(0) }),
        ));
        let pending = std::future::poll_fn(|cx| {
            Poll::Ready(std::future::Future::poll(call.as_mut(), cx).is_pending())
        })
        .await;
        assert!(pending, "first roundtrip did not reach its lock wait");
        println!("PL_FIRST_LOCK_HELD");

        let result = tokio::time::timeout(Duration::from_secs(8), call.as_mut()).await;
        assert!(
            matches!(result, Ok(Err(Error::Timeout))),
            "PL_FIRST_DEADLINE_BROKEN"
        );
        assert_eq!(encodes.load(Ordering::SeqCst), 0);
        drop(call);
        drop(guard);
        let unlocked = tokio::time::timeout(Duration::from_secs(5), shared.txn.lock())
            .await
            .unwrap();
        assert!(unlocked.is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn txn_roundtrip_times_out_waiting_for_rediscovery_snapshot_lock() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let meta = BrokerConn::connect(&addr, "meta", Duration::from_secs(1))
            .await
            .unwrap();
        let (_meta_peer, _) = listener.accept().await.unwrap();
        let coord = BrokerConn::connect(&addr, "coord", Duration::from_secs(1))
            .await
            .unwrap();
        let (mut coord_peer, _) = listener.accept().await.unwrap();
        let mut shared = test_shared(
            ProducerConfig::default().transactional_id("lock-test"),
            meta,
        );
        Arc::get_mut(&mut shared).unwrap().find_coord_version = Some(1);
        *shared.txn.lock().await = Some(CoordinatorConnection {
            conn: coord,
            init_producer_id_version: None,
            keys: vec![ApiVersion {
                api_key: ADD_PARTITIONS_TO_TXN,
                min_version: 0,
                max_version: 0,
            }],
        });

        let server_stop = Arc::new(Notify::new());
        let server_done = Arc::clone(&server_stop);
        let server = tokio::spawn(async move {
            let len = coord_peer.read_i32().await.unwrap();
            assert!((8..=4096).contains(&len));
            let mut request = vec![0; usize::try_from(len).unwrap()];
            let _read = coord_peer.read_exact(&mut request).await.unwrap();
            coord_peer.write_i32(4).await.unwrap();
            coord_peer.write_all(&request[4..8]).await.unwrap();
            server_done.notified().await;
        });
        let started = Arc::new(Notify::new());
        let ready = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let acquired = Arc::new(AtomicBool::new(false));
        let holder_shared = Arc::clone(&shared);
        let holder_started = Arc::clone(&started);
        let holder_ready = Arc::clone(&ready);
        let holder_release = Arc::clone(&release);
        let holder_acquired = Arc::clone(&acquired);
        let holder = tokio::spawn(async move {
            holder_started.notified().await;
            let _guard = holder_shared.txn.lock().await;
            holder_acquired.store(true, Ordering::SeqCst);
            holder_ready.notify_one();
            holder_release.notified().await;
        });

        let callback_started = Arc::clone(&started);
        let callback_ready = Arc::clone(&ready);
        let encodes = AtomicUsize::new(0);
        let result = tokio::time::timeout(
            Duration::from_secs(8),
            txn_roundtrip(
                &shared,
                ADD_PARTITIONS_TO_TXN,
                0,
                |_| {
                    let _old = encodes.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
                Duration::from_secs(2),
                move |_| {
                    let started = Arc::clone(&callback_started);
                    let ready = Arc::clone(&callback_ready);
                    Box::pin(async move {
                        started.notify_one();
                        ready.notified().await;
                        println!("PL_SNAPSHOT_LOCK_HELD");
                        Ok(error::NOT_COORDINATOR)
                    })
                },
            ),
        )
        .await;
        assert!(
            matches!(result, Ok(Err(Error::Timeout))),
            "PL_SNAPSHOT_DEADLINE_BROKEN"
        );
        assert!(
            acquired.load(Ordering::SeqCst),
            "fixture never held rediscovery lock"
        );
        assert_eq!(encodes.load(Ordering::SeqCst), 1);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err(),
            "unexpected rediscovery dial"
        );
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), holder)
            .await
            .unwrap()
            .unwrap();
        server_stop.notify_one();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn txn_roundtrip_contended_after_canceled_waiter() {
        use std::task::Poll;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let meta = BrokerConn::connect(&addr, "meta", Duration::from_secs(1))
            .await
            .unwrap();
        let (_meta_peer, _) = listener.accept().await.unwrap();
        let coord = BrokerConn::connect(&addr, "coord", Duration::from_secs(1))
            .await
            .unwrap();
        let (mut coord_peer, _) = listener.accept().await.unwrap();
        let shared = test_shared(
            ProducerConfig::default().transactional_id("lock-test"),
            meta,
        );
        *shared.txn.lock().await = Some(CoordinatorConnection {
            conn: coord,
            init_producer_id_version: None,
            keys: vec![ApiVersion {
                api_key: ADD_PARTITIONS_TO_TXN,
                min_version: 0,
                max_version: 0,
            }],
        });

        let server_stop = Arc::new(Notify::new());
        let server_done = Arc::clone(&server_stop);
        let server = tokio::spawn(async move {
            let len = coord_peer.read_i32().await.unwrap();
            assert!((8..=4096).contains(&len));
            let mut request = vec![0; usize::try_from(len).unwrap()];
            let _read = coord_peer.read_exact(&mut request).await.unwrap();
            coord_peer.write_i32(4).await.unwrap();
            coord_peer.write_all(&request[4..8]).await.unwrap();
            server_done.notified().await;
        });

        let guard = shared.txn.lock().await;
        let encodes = AtomicUsize::new(0);
        let mut canceled = Box::pin(txn_roundtrip(
            &shared,
            ADD_PARTITIONS_TO_TXN,
            0,
            |_| {
                let _old = encodes.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
            Duration::from_secs(10),
            |_| Box::pin(async { Ok(0) }),
        ));
        let pending = std::future::poll_fn(|cx| {
            Poll::Ready(std::future::Future::poll(canceled.as_mut(), cx).is_pending())
        })
        .await;
        assert!(pending, "canceled caller never waited for the lock");

        let mut call = Box::pin(txn_roundtrip(
            &shared,
            ADD_PARTITIONS_TO_TXN,
            0,
            |_| {
                let _old = encodes.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
            Duration::from_secs(10),
            |_| Box::pin(async { Ok(0) }),
        ));
        let pending = std::future::poll_fn(|cx| {
            Poll::Ready(std::future::Future::poll(call.as_mut(), cx).is_pending())
        })
        .await;
        assert!(pending, "replacement caller never waited for the lock");
        drop(canceled);
        assert_eq!(encodes.load(Ordering::SeqCst), 0);
        drop(guard);

        let result = tokio::time::timeout(Duration::from_secs(5), call.as_mut())
            .await
            .unwrap()
            .unwrap();
        drop(call);
        assert!(result.is_empty());
        assert_eq!(encodes.load(Ordering::SeqCst), 1);
        server_stop.notify_one();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unpolled_retired_worker_is_counted_until_its_resources_drop() {
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let meta = BrokerConn::connect(&addr, "unpolled-meta", Duration::from_secs(1))
            .await
            .unwrap();
        let (_meta_peer, _) = listener.accept().await.unwrap();
        let conn = BrokerConn::connect(&addr, "unpolled-worker", Duration::from_secs(1))
            .await
            .unwrap();
        let (mut worker_peer, _) = listener.accept().await.unwrap();
        let shared = test_shared(ProducerConfig::default(), meta);
        let (data, data_rx) = mpsc::channel(1);
        let (ctrl, ctrl_rx) = mpsc::channel(1);
        let id = Arc::new(());
        let admission = Arc::new(WorkerAdmission::for_producer(Arc::clone(&shared.closed)));
        let worker = Worker {
            id: Arc::clone(&id),
            admission: Arc::clone(&admission),
            node_id: 1,
            throttle: shared.broker_throttle(1),
            conn,
            data: data_rx,
            ctrl: ctrl_rx,
            shared: Arc::clone(&shared),
            write_buf: BytesMut::new(),
            pending: Vec::new(),
            spare_batch: Vec::new(),
            pending_estimate: 0,
            earliest_deadline: None,
            in_flight: VecDeque::new(),
            fail: None,
            compress_scratch: CompressScratch::default(),
            group_scratch: ProduceGroupScratch::default(),
            ack_index: AckIndex::default(),
            ack_slots: Vec::new(),
            spare_acks: Vec::new(),
            ack_requested: HashMap::new(),
            ack_seen: HashMap::new(),
            ack_tracker: None,
            _live: WorkerLease::register(&shared),
        };
        let handle = WorkerHandle::new(
            Arc::clone(&id),
            admission,
            data,
            ctrl,
            Arc::new(tokio::spawn(worker.run())),
        );
        let cached = Arc::new(handle.clone());
        let _previous = shared.nodes.lock().insert(1, vec![Some(handle)]);
        let (result, outcome) = oneshot::channel();
        let mut pending = queued("t", Some(0));
        pending.rec.value = Some(Bytes::from_static(b"value"));
        pending.tx = Some(result);
        shared.buffered_bytes.store(5, Ordering::SeqCst);
        assert!(cached.try_send(pending).is_ok());
        let retired = retire_worker_nudge(&shared, 1, &id).unwrap();
        // No await has run since spawn on this current-thread runtime. The
        // owned Worker must already be counted even before its first poll.
        assert!(!cached.task.is_finished());
        assert_eq!(
            shared.live_workers.load(Ordering::SeqCst),
            1,
            "an unpolled retired worker was invisible to shutdown"
        );
        shared.closed.store(true, Ordering::SeqCst);
        cached.task.abort();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !cached.task.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("unpolled worker cancellation did not finish");
        assert_eq!(shared.live_workers.load(Ordering::SeqCst), 0);
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
        assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
        assert_eq!(shared.m_errors.load(Ordering::SeqCst), 1);
        assert!(cached.data.is_closed());
        assert!(matches!(outcome.await, Ok(Err(Error::Closed))));
        let mut byte = [0_u8; 1];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), worker_peer.read(&mut byte))
                .await
                .expect("unpolled worker socket stayed open")
                .unwrap(),
            0
        );
        drop(retired);
        drop(cached);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retired_worker_live_count_and_shutdown_wait_for_drop_callbacks() {
        use tokio::io::AsyncReadExt;

        type ReleaseLatch = Arc<(parking_lot::Mutex<bool>, parking_lot::Condvar)>;
        struct BlockCleanup {
            entered: Arc<Notify>,
            release: ReleaseLatch,
        }
        impl crate::interceptor::ProducerInterceptor for BlockCleanup {
            fn on_error(&self, _error: &Error) {
                self.entered.notify_one();
                let (released, changed) = &*self.release;
                let mut released = released.lock();
                while !*released {
                    changed.wait(&mut released);
                }
            }
        }
        struct ReleaseOnDrop(ReleaseLatch);
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) {
                let (released, changed) = &*self.0;
                *released.lock() = true;
                let _notified = changed.notify_all();
            }
        }
        let entered = Arc::new(Notify::new());
        let release = Arc::new((parking_lot::Mutex::new(false), parking_lot::Condvar::new()));
        // An expected baseline assertion failure must still release the runtime thread.
        let release_on_drop = ReleaseOnDrop(Arc::clone(&release));
        let cfg = ProducerConfig::default()
            .linger(Duration::from_secs(30))
            .interceptor(BlockCleanup {
                entered: Arc::clone(&entered),
                release,
            });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let meta = BrokerConn::connect(&addr, "retired-drop-meta", Duration::from_secs(1))
            .await
            .unwrap();
        let (_meta_peer, _) = listener.accept().await.unwrap();
        let conn = BrokerConn::connect(&addr, "retired-drop-worker", Duration::from_secs(1))
            .await
            .unwrap();
        let (mut worker_peer, _) = listener.accept().await.unwrap();
        let shared = test_shared(cfg, meta);
        let (data, data_rx) = mpsc::channel(1);
        let (ctrl, ctrl_rx) = mpsc::channel(1);
        let id = Arc::new(());
        let admission = Arc::new(WorkerAdmission::for_producer(Arc::clone(&shared.closed)));
        let worker = Worker {
            id: Arc::clone(&id),
            admission: Arc::clone(&admission),
            node_id: 1,
            throttle: shared.broker_throttle(1),
            conn,
            data: data_rx,
            ctrl: ctrl_rx,
            shared: Arc::clone(&shared),
            write_buf: BytesMut::new(),
            pending: Vec::new(),
            spare_batch: Vec::new(),
            pending_estimate: 0,
            earliest_deadline: None,
            in_flight: VecDeque::new(),
            fail: None,
            compress_scratch: CompressScratch::default(),
            group_scratch: ProduceGroupScratch::default(),
            ack_index: AckIndex::default(),
            ack_slots: Vec::new(),
            spare_acks: Vec::new(),
            ack_requested: HashMap::new(),
            ack_seen: HashMap::new(),
            ack_tracker: None,
            _live: WorkerLease::register(&shared),
        };
        let handle = WorkerHandle::new(
            Arc::clone(&id),
            admission,
            data,
            ctrl,
            Arc::new(tokio::spawn(worker.run())),
        );
        let cached = Arc::new(handle.clone());
        let _previous = shared.nodes.lock().insert(1, vec![Some(handle)]);
        tokio::time::timeout(Duration::from_secs(1), async {
            while shared.live_workers.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("worker did not start");
        let (result, mut outcome) = oneshot::channel();
        let mut pending = queued("t", Some(0));
        pending.rec.value = Some(Bytes::from_static(b"value"));
        pending.tx = Some(result);
        pending.deadline = Instant::now() + Duration::from_secs(60);
        shared.buffered_bytes.store(5, Ordering::SeqCst);
        assert!(cached.try_send(pending).is_ok());
        let retired = retire_worker_nudge(&shared, 1, &id).unwrap();
        tokio::time::timeout(Duration::from_secs(1), entered.notified())
            .await
            .expect("retired worker did not enter its Drop callback");
        assert!(!cached.task.is_finished());
        assert_eq!(
            shared.live_workers.load(Ordering::SeqCst),
            1,
            "live count reached zero before retired-worker cleanup finished"
        );
        assert!(cached.data.is_closed());
        assert!(matches!(
            outcome.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        let producer = Producer {
            inner: Arc::new(Inner {
                shared: Arc::clone(&shared),
            }),
        };
        let closing = tokio::spawn(async move {
            producer
                .shutdown_workers(Some(Instant::now() + Duration::from_secs(5)))
                .await;
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while !shared.closed.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("shutdown did not start");
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
        assert!(
            !closing.is_finished(),
            "shutdown passed the outstanding callback"
        );
        drop(release_on_drop);
        tokio::time::timeout(Duration::from_secs(1), closing)
            .await
            .expect("shutdown did not finish after callback release")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !cached.task.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("retired task did not publish completion");
        assert_eq!(shared.live_workers.load(Ordering::SeqCst), 0);
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
        assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
        assert!(matches!(outcome.await, Ok(Err(Error::Closed))));
        let mut byte = [0_u8; 1];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), worker_peer.read(&mut byte))
                .await
                .expect("worker socket did not close")
                .unwrap(),
            0
        );
        drop(retired);
        drop(cached);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retry_actor_cancellation_during_metadata_releases_the_drained_batch() {
        struct ObserveRetryCount {
            shared: Arc<parking_lot::Mutex<std::sync::Weak<Shared>>>,
            counts: Arc<parking_lot::Mutex<Vec<usize>>>,
        }
        impl crate::interceptor::ProducerInterceptor for ObserveRetryCount {
            fn on_error(&self, _error: &Error) {
                let shared = self.shared.lock().upgrade();
                if let Some(shared) = shared {
                    self.counts
                        .lock()
                        .push(shared.retries_out.load(Ordering::SeqCst));
                }
            }
        }
        let observed_shared = Arc::new(parking_lot::Mutex::new(std::sync::Weak::new()));
        let observed_counts = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let meta = BrokerConn::connect(&addr, "retry-metadata-cancel", Duration::from_secs(1))
            .await
            .unwrap();
        let (_peer, _) = listener.accept().await.unwrap();
        let cfg = ProducerConfig::default().interceptor(ObserveRetryCount {
            shared: Arc::clone(&observed_shared),
            counts: Arc::clone(&observed_counts),
        });
        let mut shared = test_shared(cfg, meta);
        let (tx, rx) = mpsc::channel(4);
        Arc::get_mut(&mut shared).unwrap().retry_tx = tx.clone();
        *observed_shared.lock() = Arc::downgrade(&shared);
        let metadata_lock = shared.meta.lock().await;
        let mut outcomes = Vec::new();
        for partition in 0..3 {
            let (result, outcome) = oneshot::channel();
            let mut pending = queued("t", Some(partition));
            pending.rec.value = Some(Bytes::from_static(b"value"));
            pending.tx = Some(result);
            pending.deadline = Instant::now() + Duration::from_secs(30);
            outcomes.push(outcome);
            assert!(shared.try_retry(pending).is_ok());
        }
        shared.buffered_bytes.store(15, Ordering::SeqCst);
        shared.retries_out.store(3, Ordering::SeqCst);
        let retry = tokio::spawn(retry_loop(Arc::downgrade(&shared), rx));
        tokio::time::timeout(Duration::from_secs(1), async {
            while tx.capacity() != 4 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the actor did not drain the retry batch");
        assert!(!retry.is_finished());
        assert!(outcomes
            .iter_mut()
            .all(|outcome| matches!(outcome.try_recv(), Err(oneshot::error::TryRecvError::Empty))));
        retry.abort();
        assert!(retry.await.unwrap_err().is_cancelled());
        drop(metadata_lock);
        for outcome in outcomes {
            assert!(matches!(outcome.await, Ok(Err(Error::Timeout))));
        }
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
        assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
        assert_eq!(shared.m_errors.load(Ordering::SeqCst), 3);
        let observed_counts = observed_counts.lock();
        assert_eq!(observed_counts.len(), 3);
        assert!(observed_counts.iter().all(|count| *count > 0));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retry_actor_cancellation_during_transfer_releases_current_and_remaining_records() {
        struct ObserveRetryCount {
            shared: Arc<parking_lot::Mutex<std::sync::Weak<Shared>>>,
            counts: Arc<parking_lot::Mutex<Vec<usize>>>,
        }
        impl crate::interceptor::ProducerInterceptor for ObserveRetryCount {
            fn on_error(&self, _error: &Error) {
                if let Some(shared) = self.shared.lock().upgrade() {
                    self.counts
                        .lock()
                        .push(shared.retries_out.load(Ordering::SeqCst));
                }
            }
        }
        for sticky in [false, true] {
            for count in [1_usize, 3] {
                let observed_shared = Arc::new(parking_lot::Mutex::new(std::sync::Weak::new()));
                let observed_counts = Arc::new(parking_lot::Mutex::new(Vec::new()));
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap().to_string();
                let meta =
                    BrokerConn::connect(&addr, "retry-transfer-cancel", Duration::from_secs(1))
                        .await
                        .unwrap();
                let (_peer, _) = listener.accept().await.unwrap();
                let mut cfg = ProducerConfig::default().interceptor(ObserveRetryCount {
                    shared: Arc::clone(&observed_shared),
                    counts: Arc::clone(&observed_counts),
                });
                if sticky {
                    cfg = cfg.partitioner(crate::partitioner::StickyPartitioner::new());
                }
                let mut shared = test_shared(cfg, meta);
                let (tx, rx) = mpsc::channel(4);
                Arc::get_mut(&mut shared).unwrap().retry_tx = tx.clone();
                *observed_shared.lock() = Arc::downgrade(&shared);
                let _previous = shared.cluster.lock().brokers.insert(1, addr.clone());
                let _previous = shared
                    .cluster
                    .lock()
                    .leaders
                    .insert(Arc::from("t"), vec![1]);
                let (worker, mut worker_rx) = admission_worker(1);
                assert!(worker.try_send(queued("occupier", Some(0))).is_ok());
                let _previous = shared.nodes.lock().insert(1, vec![Some(worker)]);
                let mut outcomes = Vec::new();
                for _ in 0..count {
                    let (result, outcome) = oneshot::channel();
                    let mut pending = queued("t", Some(0));
                    pending.rec.value = Some(Bytes::from_static(b"value"));
                    pending.tx = Some(result);
                    pending.skip_meta_refresh = true;
                    pending.deadline = Instant::now() + Duration::from_secs(30);
                    pending.sticky_record = shared.sticky_records.as_ref().map(|records| {
                        records
                            .acquire()
                            .expect("the test record budget is available")
                    });
                    outcomes.push(outcome);
                    assert!(shared.try_retry(pending).is_ok());
                }
                shared
                    .buffered_bytes
                    .store(5 * u64::try_from(count).unwrap(), Ordering::SeqCst);
                shared.retries_out.store(count, Ordering::SeqCst);
                let retry = tokio::spawn(retry_loop(Arc::downgrade(&shared), rx));
                tokio::time::timeout(Duration::from_secs(1), async {
                    while tx.capacity() != 4 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("the actor did not drain the retry batch");
                assert!(!retry.is_finished());
                assert!(outcomes.iter_mut().all(|outcome| matches!(
                    outcome.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                )));
                retry.abort();
                assert!(retry.await.unwrap_err().is_cancelled());
                for outcome in outcomes {
                    assert!(matches!(outcome.await, Ok(Err(Error::Timeout))));
                }
                assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
                assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
                assert_eq!(
                    shared.m_errors.load(Ordering::SeqCst),
                    u64::try_from(count).unwrap()
                );
                assert_eq!(observed_counts.lock().len(), count);
                assert!(observed_counts
                    .lock()
                    .iter()
                    .all(|outstanding| *outstanding > 0));
                if let Some(records) = &shared.sticky_records {
                    assert_eq!(records.used.load(Ordering::Acquire), 0);
                }
                assert_eq!(worker_rx.try_recv().unwrap().rec.topic.as_ref(), "occupier");
                assert!(worker_rx.try_recv().is_err());
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retry_actor_cancellation_preserves_records_already_transferred_to_a_worker() {
        for sticky in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let meta =
                BrokerConn::connect(&addr, "retry-transferred-cancel", Duration::from_secs(1))
                    .await
                    .unwrap();
            let (_peer, _) = listener.accept().await.unwrap();
            let mut cfg = ProducerConfig::default();
            if sticky {
                cfg = cfg.partitioner(crate::partitioner::StickyPartitioner::new());
            }
            let mut shared = test_shared(cfg, meta);
            let (tx, rx) = mpsc::channel(4);
            Arc::get_mut(&mut shared).unwrap().retry_tx = tx.clone();
            let _previous = shared.cluster.lock().brokers.insert(1, addr.clone());
            let _previous = shared
                .cluster
                .lock()
                .leaders
                .insert(Arc::from("t"), vec![1]);
            let (worker, mut worker_rx) = admission_worker(1);
            let _previous = shared.nodes.lock().insert(1, vec![Some(worker)]);
            let (result, mut outcome) = oneshot::channel();
            let mut pending = queued("t", Some(0));
            pending.rec.value = Some(Bytes::from_static(b"value"));
            pending.tx = Some(result);
            pending.skip_meta_refresh = true;
            pending.deadline = Instant::now() + Duration::from_secs(30);
            pending.sticky_record = shared.sticky_records.as_ref().map(|records| {
                records
                    .acquire()
                    .expect("the test record budget is available")
            });
            assert!(shared.try_retry(pending).is_ok());
            shared.buffered_bytes.store(5, Ordering::SeqCst);
            shared.retries_out.store(1, Ordering::SeqCst);
            let retry = tokio::spawn(retry_loop(Arc::downgrade(&shared), rx));
            tokio::time::timeout(Duration::from_secs(1), async {
                while worker_rx.is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the worker never received the retry");
            let transferred = worker_rx.try_recv().expect("the worker received the retry");
            assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
            retry.abort();
            assert!(retry.await.unwrap_err().is_cancelled());
            assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 5);
            assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
            assert_eq!(shared.m_errors.load(Ordering::SeqCst), 0);
            assert!(matches!(
                outcome.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            if let Some(records) = &shared.sticky_records {
                assert_eq!(records.used.load(Ordering::Acquire), 1);
            }
            fail_pendings(&shared, vec![transferred], Error::Timeout);
            assert!(matches!(outcome.await, Ok(Err(Error::Timeout))));
            assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
            assert_eq!(shared.m_errors.load(Ordering::SeqCst), 1);
            if let Some(records) = &shared.sticky_records {
                assert_eq!(records.used.load(Ordering::Acquire), 0);
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retry_actor_final_channel_drain_keeps_counts_until_callbacks_finish() {
        struct ObserveRetryCount {
            shared: Arc<parking_lot::Mutex<std::sync::Weak<Shared>>>,
            counts: Arc<parking_lot::Mutex<Vec<usize>>>,
        }
        impl crate::interceptor::ProducerInterceptor for ObserveRetryCount {
            fn on_error(&self, _error: &Error) {
                if let Some(shared) = self.shared.lock().upgrade() {
                    self.counts
                        .lock()
                        .push(shared.retries_out.load(Ordering::SeqCst));
                }
            }
        }
        let observed_shared = Arc::new(parking_lot::Mutex::new(std::sync::Weak::new()));
        let observed_counts = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let meta = BrokerConn::connect(&addr, "retry-final-drain", Duration::from_secs(1))
            .await
            .unwrap();
        let (_peer, _) = listener.accept().await.unwrap();
        let cfg = ProducerConfig::default().interceptor(ObserveRetryCount {
            shared: Arc::clone(&observed_shared),
            counts: Arc::clone(&observed_counts),
        });
        let mut shared = test_shared(cfg, meta);
        let (tx, rx) = mpsc::channel(4);
        Arc::get_mut(&mut shared).unwrap().retry_tx = tx.clone();
        *observed_shared.lock() = Arc::downgrade(&shared);
        let _previous = shared.cluster.lock().brokers.insert(1, addr.clone());
        let _previous = shared
            .cluster
            .lock()
            .leaders
            .insert(Arc::from("t"), vec![1]);
        let (worker, mut worker_rx) = admission_worker(1);
        let _previous = shared.nodes.lock().insert(1, vec![Some(worker)]);
        let (result, mut seed_outcome) = oneshot::channel();
        let mut seed = queued("t", Some(0));
        seed.rec.value = Some(Bytes::from_static(b"value"));
        seed.tx = Some(result);
        seed.skip_meta_refresh = true;
        seed.deadline = Instant::now() + Duration::from_secs(30);
        shared.buffered_bytes.store(5, Ordering::SeqCst);
        shared.retries_out.store(1, Ordering::SeqCst);
        assert!(shared.try_retry(seed).is_ok());
        let retry = tokio::spawn(retry_loop(Arc::downgrade(&shared), rx));
        let transferred = tokio::time::timeout(Duration::from_secs(1), worker_rx.recv())
            .await
            .expect("the seed retry was not transferred")
            .unwrap();
        assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
        // On this current-thread runtime, the actor completed its seed transfer
        // and suspended in recv. Enqueue and abort without yielding so these
        // three records belong to RxDrain rather than the actor's local batch.
        let mut outcomes = Vec::new();
        shared.buffered_bytes.store(20, Ordering::SeqCst);
        shared.retries_out.store(3, Ordering::SeqCst);
        for partition in 0..3 {
            let (result, outcome) = oneshot::channel();
            let mut pending = queued("t", Some(partition));
            pending.rec.value = Some(Bytes::from_static(b"value"));
            pending.tx = Some(result);
            pending.deadline = Instant::now() + Duration::from_secs(30);
            outcomes.push(outcome);
            assert!(shared.try_retry(pending).is_ok());
        }
        assert_eq!(tx.capacity(), 1);
        retry.abort();
        assert!(retry.await.unwrap_err().is_cancelled());
        for outcome in outcomes {
            assert!(matches!(outcome.await, Ok(Err(Error::Timeout))));
        }
        assert_eq!(observed_counts.lock().as_slice(), &[3, 2, 1]);
        assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 5);
        assert_eq!(shared.m_errors.load(Ordering::SeqCst), 3);
        assert!(matches!(
            seed_outcome.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        fail_pendings(&shared, vec![transferred], Error::Timeout);
        assert!(matches!(seed_outcome.await, Ok(Err(Error::Timeout))));
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ready_reservation_does_not_bypass_an_earlier_capacity_waiter() {
        let (worker, mut rx) = admission_worker(1);
        assert!(worker.try_send(queued("t", Some(0))).is_ok());
        let first = worker.reserve();
        tokio::pin!(first);
        assert!(
            std::future::poll_fn(|context| {
                std::task::Poll::Ready(
                    std::future::Future::poll(first.as_mut(), context).is_pending(),
                )
            })
            .await
        );
        assert_eq!(rx.try_recv().unwrap().rec.partition, Some(0));

        // The released channel slot belongs to the already registered waiter.
        // A later try_reserve fast path must respect the semaphore's FIFO queue.
        let second = worker.reserve();
        tokio::pin!(second);
        assert!(
            std::future::poll_fn(|context| {
                std::task::Poll::Ready(
                    std::future::Future::poll(second.as_mut(), context).is_pending(),
                )
            })
            .await
        );
        let first = tokio::time::timeout(Duration::from_secs(1), first.as_mut())
            .await
            .expect("the first capacity waiter did not wake")
            .unwrap();
        assert!(first.send(queued("t", Some(1))).is_ok());
        assert_eq!(rx.try_recv().unwrap().rec.partition, Some(1));
        let second = tokio::time::timeout(Duration::from_secs(1), second.as_mut())
            .await
            .expect("the second capacity waiter did not wake")
            .unwrap();
        assert!(second.send(queued("t", Some(2))).is_ok());
        assert_eq!(rx.try_recv().unwrap().rec.partition, Some(2));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn concurrent_last_worker_handle_drops_cancel_the_task_with_observers() {
        struct MarkDropped(Arc<AtomicBool>);
        impl Drop for MarkDropped {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        struct AbortOnDrop(tokio::task::AbortHandle);
        impl Drop for AbortOnDrop {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let dropped = Arc::new(AtomicBool::new(false));
        let mark = MarkDropped(Arc::clone(&dropped));
        // A raw task observer, like test_worker_tasks(), must not extend the
        // lifetime of the worker owner. Keeping it also makes the old sampled
        // strong-count failure deterministic for either thread schedule.
        let task = Arc::new(tokio::spawn(async move {
            let _mark = mark;
            std::future::pending::<()>().await;
        }));
        let watch = task.abort_handle();
        let _cleanup = AbortOnDrop(watch.clone());
        let admission = Arc::new(WorkerAdmission::new());
        let (data, _data_rx) = mpsc::channel(1);
        let (ctrl, _ctrl_rx) = mpsc::channel(1);
        let first = WorkerHandle::new(
            Arc::new(()),
            Arc::clone(&admission),
            data,
            ctrl,
            Arc::clone(&task),
        );
        let second = first.clone();
        let transient = first.clone();
        drop(transient);
        assert!(admission.is_accepting());
        assert!(
            !watch.is_finished(),
            "dropping one clone stopped the worker"
        );
        let start = Arc::new(std::sync::Barrier::new(3));
        std::thread::scope(|scope| {
            let first_start = Arc::clone(&start);
            let first = scope.spawn(move || {
                let _arrival = first_start.wait();
                drop(first);
            });
            let second_start = Arc::clone(&start);
            let second = scope.spawn(move || {
                let _arrival = second_start.wait();
                drop(second);
            });
            let _arrival = start.wait();
            first.join().unwrap();
            second.join().unwrap();
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while !watch.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("last worker owners detached the task while an observer remained");
        assert!(dropped.load(Ordering::Acquire));
        assert!(!admission.is_accepting());
        assert!(task.is_finished());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unpolled_retry_actor_releases_queued_records_and_closes_admission() {
        struct ObserveRetryCount {
            shared: Arc<parking_lot::Mutex<std::sync::Weak<Shared>>>,
            counts: Arc<parking_lot::Mutex<Vec<usize>>>,
        }
        impl crate::interceptor::ProducerInterceptor for ObserveRetryCount {
            fn on_error(&self, _error: &Error) {
                if let Some(shared) = self.shared.lock().upgrade() {
                    self.counts
                        .lock()
                        .push(shared.retries_out.load(Ordering::SeqCst));
                }
            }
        }
        for sticky in [false, true] {
            for spawned in [false, true] {
                let observed_shared = Arc::new(parking_lot::Mutex::new(std::sync::Weak::new()));
                let observed_counts = Arc::new(parking_lot::Mutex::new(Vec::new()));
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap().to_string();
                let meta = BrokerConn::connect(&addr, "unpolled-retry", Duration::from_secs(1))
                    .await
                    .unwrap();
                let (_peer, _) = listener.accept().await.unwrap();
                let mut cfg = ProducerConfig::default().interceptor(ObserveRetryCount {
                    shared: Arc::clone(&observed_shared),
                    counts: Arc::clone(&observed_counts),
                });
                if sticky {
                    cfg = cfg.partitioner(crate::partitioner::StickyPartitioner::new());
                }
                let mut shared = test_shared(cfg, meta);
                let (tx, rx) = mpsc::channel(4);
                Arc::get_mut(&mut shared).unwrap().retry_tx = tx.clone();
                *observed_shared.lock() = Arc::downgrade(&shared);
                let mut outcomes = Vec::new();
                for partition in 0..3 {
                    let (result, outcome) = oneshot::channel();
                    let mut pending = queued("t", Some(partition));
                    pending.rec.value = Some(Bytes::from_static(b"value"));
                    pending.tx = Some(result);
                    pending.deadline = Instant::now() + Duration::from_secs(30);
                    pending.sticky_record = shared.sticky_records.as_ref().map(|records| {
                        records
                            .acquire()
                            .expect("the test record budget is available")
                    });
                    outcomes.push(outcome);
                    assert!(shared.try_retry(pending).is_ok());
                }
                shared.buffered_bytes.store(15, Ordering::SeqCst);
                shared.retries_out.store(3, Ordering::SeqCst);
                let actor = retry_loop(Arc::downgrade(&shared), rx);
                if spawned {
                    let task = tokio::spawn(actor);
                    // No await since spawn on this current-thread runtime.
                    task.abort();
                    assert!(task.await.unwrap_err().is_cancelled());
                } else {
                    drop(actor);
                }
                for outcome in outcomes {
                    assert!(matches!(outcome.await, Ok(Err(Error::Timeout))));
                }
                assert_eq!(observed_counts.lock().as_slice(), &[3, 2, 1]);
                assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
                assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
                assert_eq!(shared.m_errors.load(Ordering::SeqCst), 3);
                assert!(tx.is_closed());
                assert!(matches!(
                    shared.try_retry(queued("later", Some(0))),
                    Err(mpsc::error::TrySendError::Closed(_))
                ));
                if let Some(records) = &shared.sticky_records {
                    assert_eq!(records.used.load(Ordering::Acquire), 0);
                }
            }
        }
    }

    fn admission_worker(capacity: usize) -> (WorkerHandle, mpsc::Receiver<Pending>) {
        let (data, rx) = mpsc::channel(capacity);
        let (ctrl, _ctrl_rx) = mpsc::channel(1);
        (
            WorkerHandle::new(
                Arc::new(()),
                Arc::new(WorkerAdmission::new()),
                data,
                ctrl,
                Arc::new(tokio::spawn(std::future::pending())),
            ),
            rx,
        )
    }

    #[tokio::test(flavor = "current_thread")]
    async fn incremental_reservation_completes_for_empty_and_cleared_vectors() {
        let mut timed_out = Vec::new();
        for capacity in [0, 8 * 1024] {
            let mut items = Vec::<usize>::with_capacity(capacity);
            if capacity != 0 {
                items.extend(0..64);
                items.clear();
            }
            let before_capacity = items.capacity();
            let target = before_capacity.max(8 * 1024) + 2 * 8 * 1024 + 37;
            let result = tokio::time::timeout(
                Duration::from_secs(1),
                reserve_additional(&mut items, target),
            )
            .await;
            assert!(items.is_empty(), "reservation changed the vector length");
            if result.is_err() {
                timed_out.push((before_capacity, items.capacity(), target));
                continue;
            }
            assert!(items.capacity() >= target);
            let reserved = items.capacity();
            items.extend(0..target);
            assert_eq!(items.capacity(), reserved);
            assert!(items.iter().copied().eq(0..target));
        }
        assert!(
            timed_out.is_empty(),
            "incremental reservation did not finish: {timed_out:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn incremental_reservation_preserves_partially_filled_vectors() {
        let mut items = Vec::with_capacity(8 * 1024);
        items.extend(0_usize..64);
        let before = items.clone();
        let target = items.capacity() + 2 * 8 * 1024 + 37;
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            reserve_additional(&mut items, target),
        )
        .await;
        assert_eq!(items, before, "reservation changed existing contents");
        assert!(
            result.is_ok(),
            "partially filled reservation did not finish"
        );
        assert!(items.capacity() >= target);
        let reserved = items.capacity();
        items.extend(64..target);
        assert_eq!(items.capacity(), reserved);
        assert!(items.iter().copied().eq(0..target));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn incremental_reservation_handles_zero_sized_elements() {
        let mut items = vec![(); 7];
        tokio::time::timeout(
            Duration::from_secs(1),
            reserve_additional(&mut items, usize::MAX),
        )
        .await
        .expect("zero-sized reservation did not finish");
        assert_eq!(items, [(); 7]);
        assert_eq!(items.capacity(), usize::MAX);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouping_large_partitions_completes_with_reused_record_lists() {
        let topic = Arc::<str>::from("orders");
        let mut scratch = ProduceGroupScratch::default();
        for _ in 0..2 {
            let mut records = Vec::with_capacity(8 * 1024);
            records.push(queued("old", Some(0)));
            records.clear();
            scratch.spare_parts.push(records);
        }
        for per_partition in [2 * 8 * 1024 + 37, 4 * 8 * 1024 + 74] {
            let mut batch = Vec::with_capacity(2 * per_partition);
            for index in 0..per_partition {
                for partition in [1, 0] {
                    let mut pending = queued("orders", Some(partition));
                    pending.rec.topic = Arc::clone(&topic);
                    pending.rec.timestamp = Some(i64::try_from(index).unwrap());
                    batch.push(pending);
                }
            }
            let (groups, shell) =
                tokio::time::timeout(Duration::from_secs(2), group_pending(batch, &mut scratch))
                    .await
                    .expect("grouping large partitions did not finish");
            assert!(shell.is_empty());
            let ProduceGroups::Many(groups) = groups else {
                panic!("expected two partition groups");
            };
            assert_eq!(groups.len(), 2);
            for (index, (name, partition, mut records)) in groups.into_iter().enumerate() {
                assert!(Arc::ptr_eq(&name, &topic));
                assert_eq!(partition, if index == 0 { 1 } else { 0 });
                assert_eq!(records.len(), per_partition);
                assert!(records.iter().enumerate().all(|(offset, pending)| {
                    pending.rec.partition == Some(partition)
                        && pending.rec.timestamp == Some(i64::try_from(offset).unwrap())
                }));
                records.clear();
                scratch.spare_parts.push(records);
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retiring_worker_rejects_a_previously_reserved_permit() {
        let (worker, mut rx) = admission_worker(1);
        let permit = worker.reserve().await.unwrap();
        worker.admission.close();
        rx.close();
        let record = permit.send(queued("t", Some(0))).err().unwrap();
        assert_eq!(record.rec.partition, Some(0));
        assert!(rx.try_recv().is_err());
        assert!(matches!(
            worker.try_send(record),
            Err(mpsc::error::TrySendError::Closed(_))
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retiring_worker_drains_every_send_committed_before_close() {
        let (worker, mut rx) = admission_worker(2);
        let committed = worker.reserve().await.unwrap();
        let held = worker.reserve().await.unwrap();
        assert!(committed.send(queued("t", Some(3))).is_ok());
        worker.admission.close();
        rx.close();
        assert!(held.send(queued("t", Some(4))).is_err());
        let received = rx.try_recv().unwrap();
        assert_eq!(received.rec.partition, Some(3));
        assert!(rx.try_recv().is_err());
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retiring_worker_returns_an_unaccepted_blocked_send() {
        let (worker, mut rx) = admission_worker(1);
        assert!(worker.try_send(queued("t", Some(0))).is_ok());
        let sending = worker.clone();
        let task = tokio::spawn(async move { sending.send(queued("t", Some(1))).await });
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        worker.admission.close();
        rx.close();
        let failed = task.await.unwrap().err().unwrap();
        assert_eq!(failed.0.rec.partition, Some(1));
        assert_eq!(rx.try_recv().unwrap().rec.partition, Some(0));
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn closing_admission_wakes_capacity_waiters_while_receiver_stays_live() {
        let (worker, mut rx) = admission_worker(1);
        assert!(worker.try_send(queued("t", Some(0))).is_ok());
        let waiting_worker = worker.clone();
        let task = tokio::spawn(async move { waiting_worker.send(queued("t", Some(1))).await });
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        worker.admission.close();
        let returned = tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("retired channel waiter did not wake")
            .unwrap()
            .err()
            .unwrap();
        assert_eq!(returned.0.rec.partition, Some(1));
        // There has been no receiver close or receive to release capacity.
        assert_eq!(worker.data.capacity(), 0);
        assert_eq!(rx.try_recv().unwrap().rec.partition, Some(0));
        assert!(rx.try_recv().is_err());
        assert!(worker.reserve().await.is_err());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retired_idle_worker_exits_while_cached_handles_remain() {
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let meta = BrokerConn::connect(&addr, "retired-idle-meta", Duration::from_secs(1))
            .await
            .unwrap();
        let (_meta_peer, _) = listener.accept().await.unwrap();
        let conn = BrokerConn::connect(&addr, "retired-idle-worker", Duration::from_secs(1))
            .await
            .unwrap();
        let (mut worker_peer, _) = listener.accept().await.unwrap();
        let shared = test_shared(ProducerConfig::default(), meta);
        let (data, data_rx) = mpsc::channel(1);
        let (ctrl, ctrl_rx) = mpsc::channel(1);
        let id = Arc::new(());
        let admission = Arc::new(WorkerAdmission::for_producer(Arc::clone(&shared.closed)));
        let worker = Worker {
            id: Arc::clone(&id),
            admission: Arc::clone(&admission),
            node_id: 1,
            throttle: shared.broker_throttle(1),
            conn,
            data: data_rx,
            ctrl: ctrl_rx,
            shared: Arc::clone(&shared),
            write_buf: BytesMut::new(),
            pending: Vec::new(),
            spare_batch: Vec::new(),
            pending_estimate: 0,
            earliest_deadline: None,
            in_flight: VecDeque::new(),
            fail: None,
            compress_scratch: CompressScratch::default(),
            group_scratch: ProduceGroupScratch::default(),
            ack_index: AckIndex::default(),
            ack_slots: Vec::new(),
            spare_acks: Vec::new(),
            ack_requested: HashMap::new(),
            ack_seen: HashMap::new(),
            ack_tracker: None,
            _live: WorkerLease::register(&shared),
        };
        let handle = WorkerHandle::new(
            Arc::clone(&id),
            admission,
            data,
            ctrl,
            Arc::new(tokio::spawn(worker.run())),
        );
        // FastRoutes retains an Arc<WorkerHandle> after the nodes entry leaves.
        let cached = Arc::new(handle.clone());
        let _previous = shared.nodes.lock().insert(1, vec![Some(handle)]);
        tokio::task::yield_now().await;
        assert_eq!(shared.live_workers.load(Ordering::SeqCst), 1);
        let retired = retire_worker_nudge(&shared, 1, &id).unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !cached.task.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a cached handle kept the retired worker alive");
        assert_eq!(shared.live_workers.load(Ordering::SeqCst), 0);
        assert!(cached.data.is_closed());
        let mut byte = [0_u8; 1];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), worker_peer.read(&mut byte))
                .await
                .expect("retired worker socket stayed open")
                .unwrap(),
            0
        );
        drop(retired);
        drop(cached);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retired_fast_route_falls_back_to_the_live_worker() {
        for asynchronous in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let meta =
                BrokerConn::connect(&addr.to_string(), "admission-cache", Duration::from_secs(1))
                    .await
                    .unwrap();
            let (peer, _) = listener.accept().await.unwrap();
            let shared = test_shared(ProducerConfig::default(), meta);
            let mut image = MetadataResponse::blank();
            image.brokers = vec![crate::protocol::api::Broker::new(
                1,
                "127.0.0.1",
                i32::from(addr.port()),
                None,
            )];
            image.topics = vec![crate::protocol::api::TopicMetadata::new(
                0,
                "t",
                false,
                vec![crate::protocol::api::PartitionMetadata {
                    error_code: 0,
                    partition_index: 0,
                    leader_id: 1,
                    leader_epoch: 1,
                    replica_nodes: Vec::new(),
                    isr_nodes: Vec::new(),
                    offline_replicas: Vec::new(),
                }],
            )];
            let mut cluster = Cluster::default();
            cluster.apply_image(&image, 7).await;
            *shared.cluster.lock() = cluster;
            let producer = Producer {
                inner: Arc::new(Inner {
                    shared: Arc::clone(&shared),
                }),
            };
            let (old, mut old_rx) = admission_worker(1);
            let old_id = Arc::clone(&old.id);
            let _previous = shared.nodes.lock().insert(1, vec![Some(old)]);
            let rec = ProduceRecord::to("t").partition(0).value("value");
            producer.remember_fast(&rec);
            assert!(producer.fast_route(&rec).is_some());
            let retired = retire_worker_nudge(&shared, 1, &old_id).unwrap();
            let (replacement, mut replacement_rx) = admission_worker(1);
            let _previous = shared.nodes.lock().insert(1, vec![Some(replacement)]);
            assert!(producer.fast_route(&rec).is_none());
            assert!(producer.fresh_fast_route(&rec).is_none());
            let rx = if asynchronous {
                Some(producer.enqueue_one(rec).await.unwrap())
            } else {
                producer.try_send(rec).unwrap();
                None
            };
            assert!(old_rx.try_recv().is_err());
            let accepted = replacement_rx
                .try_recv()
                .expect("replacement never received the record");
            assert_eq!(accepted.rec.partition, Some(0));
            assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 5);
            fail_pendings(&shared, vec![accepted], Error::Timeout);
            assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
            if let Some(rx) = rx {
                assert!(matches!(rx.await.unwrap(), Err(Error::Timeout)));
            }
            drop(retired);
            drop(peer);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn closed_retry_admission_rejects_after_the_final_drain() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let meta =
            BrokerConn::connect(&addr.to_string(), "retry-admission", Duration::from_secs(1))
                .await
                .unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        let mut shared = test_shared(ProducerConfig::default(), meta);
        let (tx, mut rx) = mpsc::channel(2);
        Arc::get_mut(&mut shared).unwrap().retry_tx = tx;
        assert!(shared.try_retry(queued("t", Some(0))).is_ok());
        shared.retry_admission.close();
        rx.close();
        assert_eq!(rx.try_recv().unwrap().rec.partition, Some(0));
        assert!(rx.try_recv().is_err());
        assert!(matches!(
            shared.try_retry(queued("t", Some(1))),
            Err(mpsc::error::TrySendError::Closed(_))
        ));
        assert!(rx.recv().await.is_none());
        drop(peer);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn closed_worker_retries_keep_pending_and_do_not_remove_replacement() {
        for sticky in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let meta = BrokerConn::connect(&addr, "retry-closed-worker", Duration::from_secs(1))
                .await
                .unwrap();
            let (peer, _) = listener.accept().await.unwrap();
            let mut cfg = ProducerConfig::bootstrap([addr.clone()]).connections(1);
            if sticky {
                cfg = cfg.partitioner(crate::partitioner::StickyPartitioner::new());
            }
            let shared = test_shared(cfg, meta);
            {
                let mut cluster = shared.cluster.lock();
                let _previous = cluster.brokers.insert(1, addr);
                let _previous = cluster.leaders.insert(Arc::from("t"), vec![1]);
            }
            let (old_tx, old_rx) = mpsc::channel(1);
            drop(old_rx);
            let (old_ctrl, _old_ctrl_rx) = mpsc::channel(1);
            let old_id = Arc::new(());
            let old = WorkerHandle::new(
                Arc::clone(&old_id),
                Arc::new(WorkerAdmission::new()),
                old_tx,
                old_ctrl,
                Arc::new(tokio::spawn(std::future::pending())),
            );
            let _previous = shared.nodes.lock().insert(1, vec![Some(old)]);
            let now = Instant::now();
            let deadline = now + Duration::from_secs(2);
            let (result_tx, mut result_rx) = oneshot::channel();
            let pending = Pending {
                sticky_record: None,
                sticky: None,
                rec: ProduceRecord::to("t").partition(0).value("value"),
                tx: Some(result_tx),
                seq: Some(7),
                batch_base_seq: Some(7),
                batch_len: 1,
                epoch_gen: 3,
                deadline,
                queued_at: now,
                retry: 2,
                skip_meta_refresh: true,
                retry_after: now,
            };
            shared.buffered_bytes.store(5, Ordering::SeqCst);
            let task_shared = Arc::clone(&shared);
            let retry = tokio::spawn(async move { retry_one(&task_shared, pending).await });
            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    let removed = shared
                        .nodes
                        .lock()
                        .get(&1)
                        .and_then(|slots| slots.first())
                        .is_some_and(Option::is_none);
                    if removed {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("retry did not retire the closed worker");
            assert!(matches!(
                result_rx.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 5);

            let (new_tx, mut new_rx) = mpsc::channel(1);
            let (new_ctrl, _new_ctrl_rx) = mpsc::channel(1);
            let new_id = Arc::new(());
            let replacement = WorkerHandle::new(
                Arc::clone(&new_id),
                Arc::new(WorkerAdmission::new()),
                new_tx,
                new_ctrl,
                Arc::new(tokio::spawn(std::future::pending())),
            );
            let _previous = shared.nodes.lock().insert(1, vec![Some(replacement)]);
            // A delayed observation of the old worker must not evict the new one.
            retire_closed_worker(&shared, 1, 0, &old_id);
            assert!(shared.nodes.lock().get(&1).unwrap()[0]
                .as_ref()
                .is_some_and(|worker| Arc::ptr_eq(&worker.id, &new_id)));
            let retried = tokio::time::timeout(Duration::from_secs(1), new_rx.recv())
                .await
                .unwrap()
                .expect("retry failed to transfer the pending record");
            retry.await.unwrap();
            assert_eq!(retried.seq, Some(7));
            assert_eq!(retried.batch_base_seq, Some(7));
            assert_eq!(retried.epoch_gen, 3);
            assert_eq!(retried.deadline, deadline);
            assert_eq!(retried.retry, 2);
            assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 5);
            assert!(matches!(
                result_rx.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            drop(retried);
            drop(peer);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retired_worker_handle_keeps_transfer_alive_and_preserves_other_slots() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let meta = BrokerConn::connect(&addr, "worker-retire", Duration::from_secs(1))
            .await
            .unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        let shared = test_shared(ProducerConfig::bootstrap([addr]).connections(2), meta);
        let (first_tx, _first_rx) = mpsc::channel(1);
        let (first_ctrl, _first_ctrl_rx) = mpsc::channel(1);
        let first_task = tokio::spawn(std::future::pending());
        let first_abort = first_task.abort_handle();
        let first_id = Arc::new(());
        let first = WorkerHandle::new(
            Arc::clone(&first_id),
            Arc::new(WorkerAdmission::new()),
            first_tx,
            first_ctrl,
            Arc::new(first_task),
        );
        let (second_tx, _second_rx) = mpsc::channel(1);
        let (second_ctrl, _second_ctrl_rx) = mpsc::channel(1);
        let second_task = tokio::spawn(std::future::pending());
        let second_abort = second_task.abort_handle();
        let second_id = Arc::new(());
        let second = WorkerHandle::new(
            Arc::clone(&second_id),
            Arc::new(WorkerAdmission::new()),
            second_tx,
            second_ctrl,
            Arc::new(second_task),
        );
        let _previous = shared
            .nodes
            .lock()
            .insert(1, vec![Some(first), Some(second)]);
        let retired = retire_worker_nudge(&shared, 1, &first_id).unwrap();
        tokio::task::yield_now().await;
        assert!(
            !first_abort.is_finished(),
            "retry transfer lost its task owner"
        );
        assert!(!second_abort.is_finished(), "another live slot was aborted");
        assert!(shared.nodes.lock().get(&1).unwrap()[1]
            .as_ref()
            .is_some_and(|worker| Arc::ptr_eq(&worker.id, &second_id)));
        drop(retired);
        tokio::time::timeout(Duration::from_secs(1), async {
            while !first_abort.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("retired worker remained alive after its owner was dropped");
        assert!(!second_abort.is_finished());
        drop(peer);
    }

    // A fresh connection must negotiate before SASL. Answer that handshake,
    // then leave the SASL request unanswered until the client closes.
    async fn stall_after_producer_api_versions(
        mut socket: tokio::net::TcpStream,
        saw_sasl: Arc<std::sync::atomic::AtomicBool>,
    ) {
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
        let keys = [
            ApiVersion {
                api_key: crate::protocol::api_keys::SASL_HANDSHAKE,
                min_version: 0,
                max_version: 1,
            },
            ApiVersion {
                api_key: crate::protocol::api_keys::SASL_AUTHENTICATE,
                min_version: 0,
                max_version: 2,
            },
        ];
        let mut body = BytesMut::new();
        crate::protocol::api::encode_api_versions_response(
            &mut body,
            4,
            &known_api_versions(&keys),
        )
        .unwrap();
        socket
            .write_i32(i32::try_from(4 + body.len()).unwrap())
            .await
            .unwrap();
        socket.write_all(&request[4..8]).await.unwrap();
        socket.write_all(&body).await.unwrap();
        let request = frame(&mut socket).await;
        assert_eq!(i16::from_be_bytes(request[0..2].try_into().unwrap()), 17);
        saw_sasl.store(true, Ordering::SeqCst);
        let mut buf = [0u8; 64];
        while matches!(socket.read(&mut buf).await, Ok(n) if n > 0) {}
    }

    #[tokio::test(flavor = "current_thread")]
    async fn collecting_many_sends_does_not_hold_the_caller() {
        let topic: Arc<str> = Arc::from("orders");
        let value = Bytes::from_static(b"x");
        let recs: Vec<ProduceRecord> = (0..4_000_000)
            .map(|_| ProduceRecord {
                topic: Arc::clone(&topic),
                partition: Some(0),
                key: None,
                value: Some(value.clone()),
                timestamp: None,
                headers: Vec::new(),
            })
            .collect();
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move { Producer::queue_pending_sends(recs).await });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        worker.abort();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "collecting sends held the caller for {elapsed:?}"
        );
        let mut first = ProduceRecord::to("orders");
        first.partition = Some(1);
        let mut second = ProduceRecord::to("payments");
        second.partition = Some(2);
        let queued = Producer::queue_pending_sends([first, second]).await;
        assert_eq!(
            queued.front().map(|(index, rec)| (*index, rec.partition)),
            Some((0, Some(1)))
        );
        assert_eq!(
            queued.back().map(|(index, rec)| (*index, rec.partition)),
            Some((1, Some(2)))
        );
        assert!(Producer::queue_pending_sends(Vec::<ProduceRecord>::new())
            .await
            .is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn splitting_many_unready_sends_does_not_hold_the_caller() {
        let topic: Arc<str> = Arc::from("orders");
        let value = Bytes::from_static(b"x");
        let recs: Vec<ProduceRecord> = (0..4_000_000)
            .map(|_| ProduceRecord {
                topic: Arc::clone(&topic),
                partition: Some(0),
                key: None,
                value: Some(value.clone()),
                timestamp: None,
                headers: Vec::new(),
            })
            .collect();
        let mut pending = Producer::queue_pending_sends(recs).await;
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move {
            let mut topics = Vec::new();
            let mut seen = HashSet::new();
            Producer::split_unready_sends(&mut pending, &mut topics, &mut seen, |_| true).await
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        worker.abort();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "splitting unready sends held the caller for {elapsed:?}"
        );
        let mut orders = ProduceRecord::to("orders");
        orders.partition = Some(0);
        let mut payments = ProduceRecord::to("payments");
        payments.partition = Some(1);
        let mut orders_again = ProduceRecord::to("orders");
        orders_again.partition = Some(2);
        let mut pending = Producer::queue_pending_sends([orders, payments, orders_again]).await;
        let mut topics = Vec::new();
        let mut seen = HashSet::new();
        let first = pending.pop_front().expect("first send");
        remember_unready_topic(&mut topics, &mut seen, &first.1.topic);
        let ready = Producer::split_unready_sends(&mut pending, &mut topics, &mut seen, |record| {
            record.topic.as_ref() == "orders"
        })
        .await;
        assert_eq!(topics.len(), 1);
        assert_eq!(
            ready.first().map(|(index, rec)| (*index, rec.partition)),
            Some((1, Some(1)))
        );
        assert_eq!(
            pending.front().map(|(index, rec)| (*index, rec.partition)),
            Some((2, Some(2)))
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn decoding_many_added_partitions_does_not_hold_the_caller() {
        let topics: Vec<crate::protocol::txn::TxnPartitionsTopic> = (0..200_000)
            .map(|index| crate::protocol::txn::TxnPartitionsTopic {
                topic: format!("topic-{index}"),
                partitions: vec![index],
            })
            .collect();
        let mut body = bytes::BytesMut::new();
        crate::protocol::txn::encode_add_partitions_to_txn_response(&mut body, 3, &topics, 0)
            .unwrap_or_else(|error| panic!("{error}"));
        let started = std::time::Instant::now();
        tokio::select! {
            decoded = decode_add_partitions_to_txn_response_cooperative(&mut body, 3) => {
                let decoded = decoded.unwrap_or_else(|error| panic!("{error}"));
                assert_eq!(decoded, 0);
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "decoding added partitions held the caller for {elapsed:?}"
        );
        let sample = [crate::protocol::txn::TxnPartitionsTopic {
            topic: "orders".to_string(),
            partitions: vec![4],
        }];
        let mut encoded = bytes::BytesMut::new();
        crate::protocol::txn::encode_add_partitions_to_txn_response(&mut encoded, 3, &sample, 6)
            .unwrap_or_else(|error| panic!("{error}"));
        let mut once = encoded.clone();
        let mut paced = encoded;
        let sync = crate::protocol::txn::decode_add_partitions_to_txn_topics_response(&mut once, 3)
            .unwrap_or_else(|error| panic!("{error}"));
        let coop = crate::protocol::txn::decode_add_partitions_to_txn_topics_response_cooperative(
            &mut paced, 3,
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(sync, coop);
        assert_eq!(
            coop.0.first().map(|item| item.topic.as_str()),
            Some("orders")
        );
        assert_eq!(
            coop.0
                .first()
                .and_then(|item| item.partitions.first())
                .map(|item| item.error_code),
            Some(6)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn decoding_many_txn_offsets_does_not_hold_the_caller() {
        let topics: Vec<crate::protocol::txn::TxnOffsetCommitResponseTopic> = (0..200_000)
            .map(|index| crate::protocol::txn::TxnOffsetCommitResponseTopic {
                topic: format!("topic-{index}"),
                partitions: vec![crate::protocol::txn::TxnOffsetCommitResponsePartition {
                    partition: index,
                    error_code: 0,
                }],
            })
            .collect();
        let mut body = bytes::BytesMut::new();
        crate::protocol::txn::encode_txn_offset_commit_topics_response(&mut body, 3, &topics)
            .unwrap_or_else(|error| panic!("{error}"));
        let started = std::time::Instant::now();
        tokio::select! {
            decoded = decode_txn_offset_commit_response_cooperative(&mut body, 3) => {
                let decoded = decoded.unwrap_or_else(|error| panic!("{error}"));
                assert_eq!(decoded, 0);
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "decoding txn offsets held the caller for {elapsed:?}"
        );
        let sample = [crate::protocol::txn::TxnOffsetCommitResponseTopic {
            topic: "orders".to_string(),
            partitions: vec![crate::protocol::txn::TxnOffsetCommitResponsePartition {
                partition: 4,
                error_code: 6,
            }],
        }];
        let mut encoded = bytes::BytesMut::new();
        crate::protocol::txn::encode_txn_offset_commit_topics_response(&mut encoded, 3, &sample)
            .unwrap_or_else(|error| panic!("{error}"));
        let mut once = encoded.clone();
        let mut paced = encoded;
        let sync = crate::protocol::txn::decode_txn_offset_commit_topics_response(&mut once, 3)
            .unwrap_or_else(|error| panic!("{error}"));
        let coop = crate::protocol::txn::decode_txn_offset_commit_topics_response_cooperative(
            &mut paced, 3,
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(sync, coop);
        assert_eq!(
            coop.0.first().map(|item| item.topic.as_str()),
            Some("orders")
        );
        assert_eq!(
            coop.0
                .first()
                .and_then(|item| item.partitions.first())
                .map(|item| item.error_code),
            Some(6)
        );
    }

    fn group_pending_now(
        batch: Vec<Pending>,
        scratch: &mut ProduceGroupScratch,
    ) -> (ProduceGroups, Vec<Pending>) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap_or_else(|error| panic!("{error}"));
        runtime.block_on(group_pending(batch, scratch))
    }

    fn index_produce_groups_now(
        groups: &[(Arc<str>, i32, Vec<Pending>)],
        scratch: &mut ProduceGroupScratch,
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap_or_else(|error| panic!("{error}"));
        runtime.block_on(index_produce_groups(groups, scratch));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn noting_many_metadata_results_does_not_hold_the_caller() {
        let requested: Vec<Arc<str>> = (0..4_000_000)
            .map(|index| Arc::from(format!("topic-{index}")))
            .collect();
        let slots = HashMap::new();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = last_metadata_topic_result(&slots, &requested) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        assert!(
            started.elapsed() < std::time::Duration::from_millis(80),
            "noting metadata results held the caller for {:?}",
            started.elapsed()
        );
        let orders: Arc<str> = Arc::from("orders");
        let payments: Arc<str> = Arc::from("payments");
        let kept: Arc<str> = Arc::from("kept");
        let mut sample_slots = HashMap::new();
        let _ = sample_slots.insert("payments".to_string(), (7i16, false));
        let _ = sample_slots.insert("kept".to_string(), (0, true));
        let noted = last_metadata_topic_result(
            &sample_slots,
            &[
                Arc::clone(&orders),
                Arc::clone(&payments),
                Arc::clone(&kept),
            ],
        )
        .await;
        assert!(noted.is_ok());
        let replaced = last_metadata_topic_result(
            &sample_slots,
            &[
                Arc::clone(&kept),
                Arc::clone(&payments),
                Arc::clone(&orders),
            ],
        )
        .await;
        assert!(matches!(replaced, Err(Error::UnknownTopic(name)) if name == "orders"));
        let broker = last_metadata_topic_result(&sample_slots, &[Arc::clone(&payments)])
            .await
            .expect_err("payments");
        assert_eq!(broker.broker_code(), Some(7));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn collecting_many_stale_topics_does_not_hold_the_caller() {
        let topics: Vec<Arc<str>> = (0..2_000_000)
            .map(|index| Arc::from(format!("topic-{index}")))
            .collect();
        let cluster = parking_lot::Mutex::new(Cluster::default());
        let started = std::time::Instant::now();
        tokio::select! {
            _ = collect_stale_metadata_topics(&cluster, &topics, Duration::from_secs(30)) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        assert!(
            started.elapsed() < std::time::Duration::from_millis(80),
            "collecting stale topics held the caller for {:?}",
            started.elapsed()
        );
        let orders: Arc<str> = Arc::from("orders");
        let payments: Arc<str> = Arc::from("payments");
        let sample = [
            Arc::clone(&orders),
            Arc::clone(&orders),
            Arc::clone(&payments),
        ];
        let mut fresh = Cluster::default();
        let mut image = MetadataResponse::blank();
        image.topics = vec![crate::protocol::api::TopicMetadata::new(
            0,
            "orders",
            false,
            vec![crate::protocol::api::PartitionMetadata {
                error_code: 0,
                partition_index: 0,
                leader_id: 1,
                leader_epoch: 1,
                replica_nodes: Vec::new(),
                isr_nodes: Vec::new(),
                offline_replicas: Vec::new(),
            }],
        )];
        fresh.apply_image(&image, 1).await;
        let stored = parking_lot::Mutex::new(fresh);
        let stale = collect_stale_metadata_topics(&stored, &sample, Duration::from_secs(30)).await;
        assert_eq!(stale.len(), 1);
        assert_eq!(stale.first().map(Arc::as_ref), Some("payments"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn indexing_many_metadata_topics_does_not_hold_the_caller() {
        let topics: Vec<crate::protocol::api::TopicMetadata> = (0..2_000_000)
            .map(|index| {
                crate::protocol::api::TopicMetadata::new(
                    0,
                    format!("topic-{index}"),
                    false,
                    Vec::new(),
                )
            })
            .collect();
        let mut image = MetadataResponse::blank();
        image.topics = topics;
        let stored = parking_lot::Mutex::new(image);
        let started = std::time::Instant::now();
        tokio::select! {
            _ = index_metadata_image_cooperative(&stored) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        assert!(
            started.elapsed() < std::time::Duration::from_millis(80),
            "indexing metadata topics held the caller for {:?}",
            started.elapsed()
        );
        let mut sample = MetadataResponse::blank();
        sample.topics = vec![
            crate::protocol::api::TopicMetadata::new(0, "orders", false, Vec::new()),
            crate::protocol::api::TopicMetadata::new(5, "orders", false, Vec::new()),
            crate::protocol::api::TopicMetadata::new(7, "payments", false, Vec::new()),
        ];
        let paced = index_metadata_image_cooperative(&parking_lot::Mutex::new(sample)).await;
        assert_eq!(paced.get("orders").copied(), Some((0, false)));
        assert_eq!(paced.get("payments").copied(), Some((7, false)));
    }

    #[test]
    fn matching_many_metadata_topics_does_not_hold_the_caller() {
        // 20_000 names: scanning the image for each name held the caller 1.70s.
        let topics: Vec<crate::protocol::api::TopicMetadata> = (0..20_000)
            .map(|index| {
                crate::protocol::api::TopicMetadata::new(0, format!("t{index}"), false, Vec::new())
            })
            .collect();
        let names: Vec<String> = (0..20_000).map(|index| format!("t{index}")).collect();
        let started = std::time::Instant::now();
        let slots = index_metadata_topics(&topics);
        let mut hits = 0usize;
        for name in &names {
            if metadata_topic_at(&topics, &slots, name).is_some() {
                hits = hits.saturating_add(1);
            }
        }
        let elapsed = started.elapsed();
        assert_eq!(hits, 20_000);
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "matching metadata topics held the caller for {elapsed:?}"
        );
        let mut duplicated = topics;
        duplicated.push(crate::protocol::api::TopicMetadata::new(
            5,
            "t0",
            false,
            Vec::new(),
        ));
        let slots = index_metadata_topics(&duplicated);
        assert_eq!(
            metadata_topic_at(&duplicated, &slots, "t0").map(|topic| topic.error_code),
            Some(0)
        );
        assert!(metadata_topic_at(&duplicated, &slots, "other").is_none());
    }

    #[test]
    fn finding_many_failed_topics_does_not_hold_the_caller() {
        // 20_000 names: scanning earlier failures held the caller 1.37s.
        let names: Vec<Arc<str>> = (0..20_000)
            .map(|index| Arc::from(format!("t{index}")))
            .collect();
        let mut failed = HashMap::new();
        let started = std::time::Instant::now();
        for name in &names {
            if prepared_topic_error(&failed, name).is_some() {
                continue;
            }
            let _ = failed.insert(Arc::clone(name), Error::UnknownTopic(name.to_string()));
        }
        let elapsed = started.elapsed();
        assert_eq!(failed.len(), 20_000);
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "finding failed topics held the caller for {elapsed:?}"
        );
        assert!(matches!(
            prepared_topic_error(&failed, &names[0]),
            Some(Error::UnknownTopic(name)) if name == "t0"
        ));
        assert!(prepared_topic_error(&failed, &Arc::from("other")).is_none());
    }

    #[test]
    fn remembering_many_unready_topics_does_not_hold_the_caller() {
        // 20_000 names: scanning earlier topics held the caller 1.52s.
        let names: Vec<Arc<str>> = (0..20_000)
            .map(|index| Arc::from(format!("t{index}")))
            .collect();
        let first = Arc::clone(&names[0]);
        let started = std::time::Instant::now();
        let mut topics = Vec::new();
        let mut seen = HashSet::new();
        for name in &names {
            remember_unready_topic(&mut topics, &mut seen, name);
        }
        let elapsed = started.elapsed();
        assert_eq!(topics.len(), 20_000);
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "remembering unready topics held the caller for {elapsed:?}"
        );
        let Some(stored) = topics.first() else {
            panic!("missing topic");
        };
        assert!(Arc::ptr_eq(stored, &first));
        remember_unready_topic(&mut topics, &mut seen, &first);
        assert_eq!(topics.len(), 20_000);
        assert_eq!(topics.get(1).map(Arc::as_ref), Some("t1"));
    }

    #[test]
    fn finding_many_requested_topics_does_not_hold_the_caller() {
        // 20_000 names: scanning earlier requests held the caller 1.43s.
        let requested: Vec<Arc<str>> = (0..20_000)
            .map(|index| Arc::from(format!("t{index}")))
            .collect();
        let topics: Vec<&str> = requested.iter().map(|name| name.as_ref()).collect();
        let started = std::time::Instant::now();
        let known = requested_topic_set(&requested);
        let mut hits = 0usize;
        for topic in &topics {
            if known.contains(*topic) {
                hits = hits.saturating_add(1);
            }
        }
        let elapsed = started.elapsed();
        assert_eq!(hits, 20_000);
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "finding requested topics held the caller for {elapsed:?}"
        );
        assert!(known.contains("t0"));
        assert!(!known.contains("other"));
    }

    #[test]
    fn remembering_many_requested_topics_does_not_hold_the_caller() {
        // 20_000 names: scanning earlier requests held the caller 1.43s.
        let names: Vec<Arc<str>> = (0..20_000)
            .map(|index| Arc::from(format!("t{index}")))
            .collect();
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        let started = std::time::Instant::now();
        for topic in &names {
            let _ = remember_unique_arc(&mut out, &mut seen, topic);
        }
        let elapsed = started.elapsed();
        assert_eq!(out.len(), 20_000);
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "remembering requested topics held the caller for {elapsed:?}"
        );
        let first = names.first().expect("first topic");
        assert!(!remember_unique_arc(&mut out, &mut seen, first));
        assert_eq!(out.len(), 20_000);
        assert_eq!(out.first().map(Arc::as_ref), Some("t0"));
        assert_eq!(out.get(1).map(Arc::as_ref), Some("t1"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_raced_coordinator_lookup_lets_the_other_broker_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::AsyncReadExt;

        let first = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let second = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let first_addr = first.local_addr().unwrap().to_string();
        let second_addr = second.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let first_flag = Arc::clone(&open);
        let second_flag = Arc::clone(&open);
        let first_peer = tokio::spawn(async move {
            use tokio::io::AsyncWriteExt;
            let Ok((mut socket, _)) = first.accept().await else {
                return;
            };
            let _started = first_flag.fetch_add(1, Ordering::SeqCst);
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
                        let mut response = Vec::with_capacity(8);
                        response.extend_from_slice(&4i32.to_be_bytes());
                        response.extend_from_slice(&correlation.to_be_bytes());
                        let _wrote = socket.write_all(&response).await;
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
            let _left = first_flag.fetch_sub(1, Ordering::SeqCst);
        });
        let second_peer = tokio::spawn(async move {
            let Ok((mut socket, _)) = second.accept().await else {
                return;
            };
            let _started = second_flag.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 8];
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
            let _left = second_flag.fetch_sub(1, Ordering::SeqCst);
        });
        let cfg = ProducerConfig::bootstrap([first_addr.clone(), second_addr.clone()]);
        let keys = vec![ApiVersion {
            api_key: crate::protocol::api_keys::FIND_COORDINATOR,
            min_version: 1,
            max_version: 1,
        }];
        let mut known_by_addr = HashMap::new();
        let _stored = known_by_addr.insert(first_addr, keys.clone());
        let _stored = known_by_addr.insert(second_addr, keys.clone());
        let known = RediscoverProducer {
            previous: "",
            previous_keys: &[],
            bootstrap_keys: &keys,
            known_by_addr: &known_by_addr,
        };
        let _found = discover_typed_coord_raced(
            &cfg,
            "group",
            crate::protocol::group::COORDINATOR_GROUP,
            1,
            Instant::now() + Duration::from_secs(2),
            Some(&known),
        )
        .await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "a raced coordinator lookup left a broker blocked in a read"
        );
        first_peer.abort();
        second_peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_bad_producer_lookup_lets_the_broker_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&open);
        let peer = tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let _started = flag.fetch_add(1, Ordering::SeqCst);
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
                        let mut response = Vec::with_capacity(8);
                        response.extend_from_slice(&4i32.to_be_bytes());
                        response.extend_from_slice(&correlation.to_be_bytes());
                        let _wrote = socket.write_all(&response).await;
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
            let _left = flag.fetch_sub(1, Ordering::SeqCst);
        });
        let conn = BrokerConn::connect(&addr, "bad-produce-lookup", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let _found = read_producer_find(
            conn,
            1,
            "group",
            crate::protocol::group::COORDINATOR_GROUP,
            Duration::from_secs(2),
        )
        .await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "a bad producer lookup left the broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn replacing_an_idle_metadata_socket_lets_the_broker_leave() {
        use crate::protocol::api::{encode_api_versions_response, ApiVersion, ApiVersionsResponse};
        use crate::protocol::api_keys::METADATA;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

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
                                            api_keys: vec![ApiVersion {
                                                api_key: METADATA,
                                                min_version: 0,
                                                max_version: 0,
                                            }],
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
                        let _left = flag.fetch_sub(1, Ordering::SeqCst);
                    });
                } else {
                    let _reader = tokio::spawn(async move {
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
                                    let mut response = Vec::new();
                                    response.extend_from_slice(&4i32.to_be_bytes());
                                    response.extend_from_slice(&correlation.to_be_bytes());
                                    let _wrote = socket.write_all(&response).await;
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
                    });
                }
            }
        });
        let cfg = ProducerConfig::bootstrap([addr])
            .connections_max_idle(Duration::from_nanos(1))
            .request_timeout(Duration::from_secs(2));
        let producer = Producer::new(cfg).await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
        let _parts = producer
            .partitions_for_timeout("topic", Duration::from_secs(2))
            .await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "replacing an idle metadata socket left the previous broker blocked in a read"
        );
        drop(producer.close().await);
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_producer_bootstrap_race_lets_the_other_broker_leave() {
        use crate::protocol::api::{encode_api_versions_response, ApiVersionsResponse};
        use std::sync::atomic::{AtomicUsize, Ordering};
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
        let cfg = ProducerConfig::bootstrap([first_addr, second_addr]);
        let opened = Producer::open_bootstrap(&cfg, Instant::now() + Duration::from_secs(2)).await;
        assert!(opened.is_ok(), "the producer bootstrap race did not finish");
        assert_eq!(
            accepted.load(Ordering::SeqCst),
            2,
            "a bootstrap was not dialed"
        );
        assert_eq!(
            open.load(Ordering::SeqCst),
            1,
            "a producer bootstrap race left the unused broker blocked in a read"
        );
        drop(opened);
        first_peer.abort();
        second_peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_producer_coordinator_lookup_lets_the_broker_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&open);
        let peer = tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let _started = flag.fetch_add(1, Ordering::SeqCst);
            let mut size_buf = [0u8; 4];
            if socket.read_exact(&mut size_buf).await.is_err() {
                return;
            }
            let size = usize::try_from(i32::from_be_bytes(size_buf).max(0))
                .expect("nonnegative test frame size fits usize");
            let mut request = vec![0u8; size];
            if socket.read_exact(&mut request).await.is_err() {
                return;
            }
            let correlation = request.get(4..8).map(|bytes| {
                i32::from_be_bytes([
                    bytes.first().copied().unwrap_or(0),
                    bytes.get(1).copied().unwrap_or(0),
                    bytes.get(2).copied().unwrap_or(0),
                    bytes.get(3).copied().unwrap_or(0),
                ])
            });
            if let Some(correlation) = correlation {
                let mut response = Vec::with_capacity(8);
                response.extend_from_slice(&4i32.to_be_bytes());
                response.extend_from_slice(&correlation.to_be_bytes());
                if socket.write_all(&response).await.is_err() {
                    return;
                }
            }
            let mut buf = [0u8; 8];
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
            let _left = flag.fetch_sub(1, Ordering::SeqCst);
        });
        let conn = BrokerConn::connect(&addr, "producer-lookup", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let cfg = ProducerConfig::bootstrap(["127.0.0.1:9"]);
        let _found = find_producer_coordinator(
            &cfg,
            conn,
            known_api_versions(&[ApiVersion {
                api_key: FIND_COORDINATOR,
                min_version: 1,
                max_version: 1,
            }]),
            "group",
            crate::protocol::group::COORDINATOR_GROUP,
            1,
            Instant::now() + Duration::from_secs(2),
            None,
            None,
        )
        .await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "a producer coordinator lookup left the broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn replacing_a_coordinator_socket_lets_the_broker_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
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
        let conn = BrokerConn::connect(&addr, "coord-replace", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        retire_owned_conn(conn).await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "replacing a coordinator socket left the broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn replacing_a_produce_socket_lets_the_broker_leave() {
        use std::sync::atomic::{AtomicUsize, Ordering};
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
        let mut conn = BrokerConn::connect(&addr, "produce-replace", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        retire_produce_conn(&mut conn).await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "replacing a produce socket left the broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn queued_byte_does_not_replace_a_linger_socket() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
        let accepted = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let (mut reader, mut writer) = socket.into_split();
            writer.write_all(&[0x01]).await.unwrap();
            gate_rx.await.unwrap();
            writer.shutdown().await.unwrap();
            let mut buf = [0u8; 8];
            tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
        });
        let mut conn =
            BrokerConn::connect(&addr.to_string(), "linger-byte", Duration::from_secs(2))
                .await
                .unwrap();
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
        {
            let mut waiting = std::pin::pin!(linger_socket_left(&mut conn, false));
            tokio::select! {
                biased;
                result = &mut waiting => panic!("a queued byte ended the linger watch: {result:?}"),
                _ = tokio::time::sleep(Duration::from_millis(30)) => {}
            }
            gate_tx.send(()).unwrap();
            let noticed = tokio::time::timeout(Duration::from_millis(300), waiting).await;
            assert!(
                noticed.is_ok(),
                "a close after a queued byte was not noticed during linger"
            );
        }
        let saw = accepted.await.unwrap();
        assert!(
            matches!(saw, Ok(Ok(0))),
            "peer stayed in the read after it closed a linger socket that already had a queued byte: {saw:?}"
        );
        drop(conn);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn queued_byte_does_not_drop_an_idle_metadata_socket() {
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
        let mut conn = BrokerConn::connect(&addr.to_string(), "idle-meta", Duration::from_secs(2))
            .await
            .unwrap();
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
        let quiet = idle_socket_quiet(&mut conn).await;
        assert!(quiet, "a queued byte was treated as a lost metadata socket");
        let saw = accepted.await.unwrap();
        assert!(
            saw.is_err(),
            "a queued byte shut the metadata socket down: {saw:?}"
        );
        drop(conn);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn queued_byte_does_not_skip_the_init_producer_id_backoff() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
        let accepted = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let (mut reader, mut writer) = socket.into_split();
            writer.write_all(&[0x01]).await.unwrap();
            gate_rx.await.unwrap();
            let mut buf = [0u8; 8];
            tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
        });
        let mut conn =
            BrokerConn::connect(&addr.to_string(), "init-backoff", Duration::from_secs(2))
                .await
                .unwrap();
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
        let mut cfg = ProducerConfig::bootstrap([addr.to_string()]);
        cfg.retry_backoff = Duration::from_millis(800);
        cfg.retry_backoff_max = Duration::from_millis(800);
        cfg.request_timeout = Duration::from_secs(2);
        gate_tx.send(()).unwrap();
        {
            let mut waiting = std::pin::pin!(watch_init_retry(
                &cfg,
                &mut conn,
                0,
                Instant::now() + Duration::from_secs(2),
            ));
            tokio::select! {
                biased;
                left = &mut waiting => panic!("a queued byte ended the InitProducerId backoff: {left}"),
                saw = accepted => {
                    let saw = saw.unwrap();
                    assert!(
                        saw.is_err(),
                        "a queued byte shut the coordinator socket down before the backoff: {saw:?}"
                    );
                }
            }
        }
        drop(conn);
    }

    #[test]
    fn an_elapsed_linger_does_not_arm_an_immediate_timer() {
        let now = Instant::now();
        let started = now - Duration::from_millis(50);
        assert_eq!(
            Worker::worker_wake_delay(Duration::from_millis(10), Some(started), None, now),
            None,
            "an elapsed linger armed a zero sleep"
        );
        assert_eq!(
            Worker::worker_wake_delay(
                Duration::from_millis(10),
                Some(started),
                Some(now + Duration::from_millis(500)),
                now
            ),
            Some(Duration::from_millis(500))
        );
        assert_eq!(
            Worker::worker_wake_delay(
                Duration::from_millis(100),
                Some(now - Duration::from_millis(20)),
                Some(now + Duration::from_secs(5)),
                now
            ),
            Some(Duration::from_millis(80))
        );
        assert_eq!(
            Worker::worker_wake_delay(Duration::ZERO, None, Some(now), now),
            None
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn remembered_sasl_timeout_closes_the_socket() {
        use crate::protocol::api::ApiVersion;
        use crate::protocol::api_keys::{SASL_AUTHENTICATE, SASL_HANDSHAKE};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let open_flag = Arc::clone(&open);
        let saw_sasl = Arc::new(AtomicBool::new(false));
        let peer_saw_sasl = Arc::clone(&saw_sasl);
        let peer = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let _started = open_flag.fetch_add(1, Ordering::SeqCst);
            stall_after_producer_api_versions(sock, peer_saw_sasl).await;
            let _left = open_flag.fetch_sub(1, Ordering::SeqCst);
        });
        let mut cfg = ProducerConfig::bootstrap([addr.clone()]);
        cfg.request_timeout = Duration::from_millis(200);
        cfg.connect_timeout = Duration::from_millis(200);
        cfg.sasl_plain = Some(("user".into(), "pass".into()));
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
        let result = open_conn_with_known_versions(&addr, &cfg, false, &keys).await;
        assert!(matches!(result, Err(Error::Timeout)));
        assert!(saw_sasl.load(Ordering::SeqCst));
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "produce sasl left the socket open"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn idle_replacement_timeout_closes_the_socket() {
        use crate::protocol::api::ApiVersion;
        use crate::protocol::api_keys::{SASL_AUTHENTICATE, SASL_HANDSHAKE};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let open_flag = Arc::clone(&open);
        let saw_sasl = Arc::new(AtomicBool::new(false));
        let peer_saw_sasl = Arc::clone(&saw_sasl);
        let peer = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let _started = open_flag.fetch_add(1, Ordering::SeqCst);
            stall_after_producer_api_versions(sock, peer_saw_sasl).await;
            let _left = open_flag.fetch_sub(1, Ordering::SeqCst);
        });
        let mut cfg = ProducerConfig::bootstrap([addr.clone()]);
        cfg.request_timeout = Duration::from_millis(200);
        cfg.connect_timeout = Duration::from_millis(200);
        cfg.sasl_plain = Some(("user".into(), "pass".into()));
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
        let result = open_idle_replacement(
            &addr,
            &cfg,
            &keys,
            false,
            Instant::now() + Duration::from_millis(200),
        )
        .await;
        assert!(matches!(result, Err(Error::Timeout)));
        assert!(saw_sasl.load(Ordering::SeqCst));
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "idle replacement left the socket open"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn bootstrap_handshake_timeout_closes_the_socket() {
        use std::sync::atomic::{AtomicUsize, Ordering};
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
        let mut cfg = ProducerConfig::bootstrap([addr.clone()]);
        cfg.request_timeout = Duration::from_millis(200);
        cfg.connect_timeout = Duration::from_millis(200);
        let result =
            Producer::open_one_bootstrap(&cfg, &addr, Instant::now() + Duration::from_millis(200))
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

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_the_last_worker_handle_stops_the_task() {
        let task = Arc::new(tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(30)).await;
        }));
        let watch = task.abort_handle();
        let handle = WorkerHandle::new(
            Arc::new(()),
            Arc::new(WorkerAdmission::new()),
            mpsc::channel(1).0,
            mpsc::channel(1).0,
            task,
        );
        assert!(!watch.is_finished(), "the worker should still be sleeping");
        drop(handle);
        let started = Instant::now();
        let mut turns = 0u32;
        while !watch.is_finished() && turns < 8 {
            turns = turns.saturating_add(1);
            tokio::task::yield_now().await;
        }
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "drop waited for the worker: {:?}",
            started.elapsed()
        );
        assert!(
            watch.is_finished(),
            "dropping the last handle left the worker running"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn sealing_many_sticky_records_does_not_hold_the_caller() {
        // 4_000_000 records: sealing one sticky cohort held the caller 710ms.
        let topic: Arc<str> = Arc::from("orders");
        let mut batch = Vec::with_capacity(4_000_000);
        for index in 0..4_000_000 {
            let mut pending = queued("orders", Some(0));
            pending.rec.topic = Arc::clone(&topic);
            pending.sticky = Some(crate::partitioner::StickyTag {
                id: 1,
                index,
                identity: None,
            });
            batch.push(pending);
        }
        let mut state = StickyState::new(
            crate::partitioner::StickyPartitionerConfig::default(),
            1_000,
            1_000,
        );
        state.install_seal_target(1);
        let policy = parking_lot::Mutex::new(state);
        let mut one = queued("orders", Some(0));
        one.sticky = Some(crate::partitioner::StickyTag {
            id: 1,
            index: 0,
            identity: None,
        });
        seal_queued_sticky(&policy, &[one]).await;
        assert!(policy.lock().cohort_is_sealed(1));
        let started = std::time::Instant::now();
        tokio::select! {
            () = seal_queued_sticky(&policy, &batch) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "sealing sticky records held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn finding_the_earliest_deadline_does_not_hold_the_caller() {
        // 4_000_000 records: finding the earliest deadline held the caller 152ms.
        let topic: Arc<str> = Arc::from("orders");
        let now = Instant::now();
        let mut batch = Vec::with_capacity(4_000_000);
        for _ in 0..4_000_000 {
            let mut pending = queued("orders", Some(0));
            pending.rec.topic = Arc::clone(&topic);
            pending.deadline = now;
            batch.push(pending);
        }
        let started = std::time::Instant::now();
        tokio::select! {
            earliest = earliest_queued_deadline(&batch) => {
                assert!(earliest.is_some());
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "finding the earliest deadline held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn counting_many_queued_sequences_does_not_hold_the_caller() {
        // 4_000_000 records: counting one sequence base held the caller 191ms.
        // Counting one sticky cohort held the caller 188ms.
        let topic: Arc<str> = Arc::from("orders");
        let mut batch = Vec::with_capacity(4_000_000);
        for index in 0..4_000_000 {
            let mut pending = queued("orders", Some(0));
            pending.rec.topic = Arc::clone(&topic);
            pending.batch_base_seq = Some(7);
            pending.batch_len = 4_000_000;
            pending.sticky = Some(crate::partitioner::StickyTag {
                id: 1,
                index,
                identity: None,
            });
            batch.push(pending);
        }
        let started = std::time::Instant::now();
        tokio::select! {
            count = count_leading_sequence(&batch, 7) => {
                assert_eq!(count, 4_000_000);
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let sequence_elapsed = started.elapsed();
        assert!(
            sequence_elapsed < std::time::Duration::from_millis(80),
            "counting queued sequences held the caller for {sequence_elapsed:?}"
        );
        let started = std::time::Instant::now();
        tokio::select! {
            count = count_sticky_id(&batch, 1) => {
                assert_eq!(count, 4_000_000);
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let sticky_elapsed = started.elapsed();
        assert!(
            sticky_elapsed < std::time::Duration::from_millis(80),
            "counting sticky records held the caller for {sticky_elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn sizing_many_produce_records_does_not_hold_the_caller() {
        // 4_000_000 records: choosing a produce batch held the caller 385ms.
        let topic: Arc<str> = Arc::from("orders");
        let mut batch = Vec::with_capacity(4_000_000);
        for _ in 0..4_000_000 {
            let mut pending = queued("orders", Some(0));
            pending.rec.topic = Arc::clone(&topic);
            pending.batch_base_seq = Some(1);
            batch.push(pending);
        }
        let mut bases = HashMap::new();
        let started = std::time::Instant::now();
        tokio::select! {
            n = take_count_in(&batch, usize::MAX, usize::MAX, &mut bases) => {
                assert_eq!(n, 4_000_000);
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "choosing a produce batch held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn folding_many_ack_latencies_does_not_hold_the_caller() {
        // 4_000_000 records: folding ack latency held the caller 228ms.
        let topic: Arc<str> = Arc::from("orders");
        let queued_at = Instant::now();
        let mut batch = Vec::with_capacity(4_000_000);
        for _ in 0..4_000_000 {
            let mut pending = queued("orders", Some(0));
            pending.rec.topic = Arc::clone(&topic);
            pending.queued_at = queued_at;
            batch.push(pending);
        }
        let started = std::time::Instant::now();
        tokio::select! {
            (n, _, _, _) = fold_queued_latency(&batch, queued_at) => {
                assert_eq!(n, 4_000_000);
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "folding ack latency held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouping_many_retries_does_not_hold_the_caller() {
        // 4_000_000 records: grouping a retry held the caller 750ms.
        let topic: Arc<str> = Arc::from("orders");
        let mut batch = Vec::with_capacity(4_000_000);
        for _ in 0..4_000_000 {
            let mut pending = queued("orders", Some(0));
            pending.rec.topic = Arc::clone(&topic);
            batch.push(pending);
        }
        let started = std::time::Instant::now();
        tokio::select! {
            (group_of, groups) = retry_topic_groups_cooperative(&batch) => {
                assert_eq!(groups.len(), 1);
                assert_eq!(group_of.len(), 4_000_000);
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "grouping retries held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn releasing_many_failed_records_does_not_hold_the_caller() {
        // 4_000_000 records: summing failed record sizes held the caller 166ms.
        let topic: Arc<str> = Arc::from("orders");
        let mut batch = Vec::with_capacity(4_000_000);
        for _ in 0..4_000_000 {
            let mut pending = queued("orders", Some(0));
            pending.rec.topic = Arc::clone(&topic);
            batch.push(pending);
        }
        let started = std::time::Instant::now();
        tokio::select! {
            bytes = sum_pending_bytes(&batch) => {
                assert_eq!(bytes, 0);
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "summing failed record sizes held the caller for {elapsed:?}"
        );
        let mut small = vec![
            queued("orders", Some(0)),
            queued("orders", Some(1)),
            queued("payments", Some(2)),
        ];
        let small_ptr = small.as_ptr();
        let small_cap = small.capacity();
        let chunks = detach_pending_chunks(&mut small).await;
        assert!(small.is_empty());
        assert!(small.capacity() >= small_cap);
        assert_eq!(small.as_ptr(), small_ptr);
        assert_eq!(chunks.len(), 1);
        assert_eq!(
            chunks
                .first()
                .and_then(|chunk| chunk.get(1))
                .and_then(|pending| pending.rec.partition),
            Some(1)
        );

        // 4_000_000 records: detaching the failed batch held the caller 926ms.
        {
            let mut held_chunks = Vec::new();
            let detaching = detach_pending_chunks(&mut batch);
            tokio::pin!(detaching);
            let started = std::time::Instant::now();
            tokio::select! {
                chunks = &mut detaching => {
                    held_chunks = chunks;
                }
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
            }
            let elapsed = started.elapsed();
            assert!(
                elapsed < std::time::Duration::from_millis(80),
                "releasing failed records held the caller for {elapsed:?}"
            );
            let _ = held_chunks.len();
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn splitting_many_queued_records_does_not_hold_the_caller() {
        let mut small = vec![
            queued("orders", Some(0)),
            queued("orders", Some(1)),
            queued("payments", Some(0)),
        ];
        small[1].seq = Some(4);
        let (kept, taken) = partition_pending(small, |record| record.seq.is_some()).await;
        assert_eq!(kept.len(), 2);
        assert_eq!(taken.len(), 1);
        assert_eq!(taken.first().and_then(|record| record.seq), Some(4));
        assert_eq!(
            kept.first().map(|record| record.rec.topic.as_ref()),
            Some("orders")
        );
        assert_eq!(
            kept.get(1).map(|record| record.rec.topic.as_ref()),
            Some("payments")
        );

        for selected in [false, true] {
            let homogeneous = vec![queued("orders", Some(0)), queued("orders", Some(1))];
            let allocation = homogeneous.as_ptr();
            let mut visited = Vec::new();
            let (kept, taken) = partition_pending(homogeneous, |record| {
                visited.push(record.rec.partition);
                selected
            })
            .await;
            let (whole, empty) = if selected {
                (taken, kept)
            } else {
                (kept, taken)
            };
            assert!(empty.is_empty());
            assert_eq!(whole.as_ptr(), allocation);
            assert_eq!(visited, [Some(0), Some(1)]);
        }
        // The first change at index one must not evaluate a stateful predicate twice.
        let mixed: Vec<_> = (0..6)
            .map(|partition| queued("orders", Some(partition)))
            .collect();
        let mut visited = Vec::new();
        let (kept, taken) = partition_pending(mixed, |record| {
            visited.push(record.rec.partition);
            matches!(record.rec.partition, Some(0 | 2 | 5))
        })
        .await;
        let partitions = |records: Vec<Pending>| {
            records
                .into_iter()
                .map(|r| r.rec.partition)
                .collect::<Vec<_>>()
        };
        assert_eq!(visited, (0..6).map(Some).collect::<Vec<_>>());
        assert_eq!(partitions(kept), [Some(1), Some(3), Some(4)]);
        assert_eq!(partitions(taken), [Some(0), Some(2), Some(5)]);

        // A consistently matching predicate still yields before the final
        // record. This catches an uninterrupted scan on a fast host.
        let probe: Vec<_> = (0..1025)
            .map(|partition| queued("orders", Some(partition)))
            .collect();
        let mut visits = 0;
        tokio::select! {
            biased;
            _ = partition_pending(probe, |_| { visits += 1; false }) => {
                panic!("queue split completed before yielding");
            }
            () = std::future::ready(()) => {}
        }
        assert_eq!(visits, 1024);

        // 4_000_000 records: moving the queue held the caller 1.32s.
        let topic: Arc<str> = Arc::from("orders");
        let mut batch = Vec::with_capacity(4_000_000);
        for _ in 0..4_000_000 {
            let mut pending = queued("orders", Some(0));
            pending.rec.topic = Arc::clone(&topic);
            batch.push(pending);
        }
        let started = std::time::Instant::now();
        // The worker keeps its queue after selection. Returning the vector
        // also keeps its destructors outside the timer when the scan is fast.
        let worker = tokio::spawn(partition_pending(batch, |_| false));
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let elapsed = started.elapsed();
        let (kept, taken) = worker.await.unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(kept.len(), 4_000_000);
        assert!(taken.is_empty());
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "splitting queued records held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn estimating_many_queued_records_does_not_hold_the_caller() {
        // 4_000_000 records: summing queued record sizes held the caller 356ms.
        let topic: Arc<str> = Arc::from("orders");
        let mut batch = Vec::with_capacity(4_000_000);
        for _ in 0..4_000_000 {
            let mut pending = queued("orders", Some(0));
            pending.rec.topic = Arc::clone(&topic);
            batch.push(pending);
        }
        let started = std::time::Instant::now();
        tokio::select! {
            (total, _) = fold_pending_estimates(&batch, None) => {
                assert_eq!(total, 96_000_000);
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "estimating queued records held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn refreshing_many_produce_epochs_does_not_hold_the_caller() {
        // 4_000_000 records: clearing a superseded epoch held the caller 149ms.
        // Checking that every sequence was already assigned held the caller 148ms.
        let topic: Arc<str> = Arc::from("orders");
        let mut batch = Vec::with_capacity(4_000_000);
        for _ in 0..4_000_000 {
            let mut pending = queued("orders", Some(0));
            pending.rec.topic = Arc::clone(&topic);
            pending.seq = Some(1);
            pending.epoch_gen = 0;
            batch.push(pending);
        }
        let started = std::time::Instant::now();
        tokio::select! {
            ready = sequences_already_assigned(&batch) => {
                assert!(ready);
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let read_elapsed = started.elapsed();
        assert!(
            read_elapsed < std::time::Duration::from_millis(80),
            "checking produce sequences held the caller for {read_elapsed:?}"
        );
        let started = std::time::Instant::now();
        tokio::select! {
            () = refresh_sequence_epoch(&mut batch, 1) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let write_elapsed = started.elapsed();
        assert!(
            write_elapsed < std::time::Duration::from_millis(80),
            "refreshing produce epochs held the caller for {write_elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stamping_many_produce_sequences_does_not_hold_the_caller() {
        let mut small = vec![
            queued("orders", Some(0)),
            queued("orders", Some(0)),
            queued("orders", Some(1)),
        ];
        stamp_sequences(&mut small, 7).await;
        assert_eq!(small.first().and_then(|pending| pending.seq), Some(7));
        assert_eq!(small.get(1).and_then(|pending| pending.seq), Some(8));
        assert_eq!(small.get(2).and_then(|pending| pending.seq), Some(9));
        assert_eq!(
            small.first().and_then(|pending| pending.batch_base_seq),
            Some(7)
        );
        assert_eq!(small.first().map(|pending| pending.batch_len), Some(3));
        stamp_sequences(&mut small, 100).await;
        assert_eq!(small.first().and_then(|pending| pending.seq), Some(7));

        // 4_000_000 records: assigning produce sequences held the caller 202ms.
        let topic: Arc<str> = Arc::from("orders");
        let mut batch = Vec::with_capacity(4_000_000);
        for _ in 0..4_000_000 {
            let mut pending = queued("orders", Some(0));
            pending.rec.topic = Arc::clone(&topic);
            batch.push(pending);
        }
        let started = std::time::Instant::now();
        tokio::select! {
            () = stamp_sequences(&mut batch, 7) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "stamping produce sequences held the caller for {elapsed:?}"
        );
    }

    fn queued(topic: &str, partition: Option<i32>) -> Pending {
        let now = Instant::now();
        let mut rec = ProduceRecord::to(topic);
        if let Some(partition) = partition {
            rec = rec.partition(partition);
        }
        Pending {
            sticky_record: None,
            sticky: None,
            rec,
            tx: None,
            seq: None,
            batch_base_seq: None,
            batch_len: 1,
            epoch_gen: 0,
            deadline: now,
            queued_at: now,
            retry: 0,
            skip_meta_refresh: false,
            retry_after: now,
        }
    }

    type DrainReceipts = Vec<oneshot::Receiver<Result<RecordMetadata>>>;

    async fn drain_pending_fixture(n: usize) -> (Worker, DrainReceipts) {
        pending_worker_fixture(n, None).await
    }

    async fn pending_worker_fixture(
        n: usize,
        retry_tx: Option<mpsc::Sender<Pending>>,
    ) -> (Worker, DrainReceipts) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let meta = BrokerConn::connect(&addr, "drain-meta", Duration::from_secs(1))
            .await
            .unwrap();
        let (_meta_peer, _) = listener.accept().await.unwrap();
        let conn = BrokerConn::connect(&addr, "drain-worker", Duration::from_secs(1))
            .await
            .unwrap();
        let (_worker_peer, _) = listener.accept().await.unwrap();
        let mut shared = test_shared(ProducerConfig::default(), meta);
        if let Some(retry_tx) = retry_tx {
            Arc::get_mut(&mut shared).unwrap().retry_tx = retry_tx;
        }
        let (_data, data_rx) = mpsc::channel(1);
        let (_ctrl, ctrl_rx) = mpsc::channel(1);
        let id = Arc::new(());
        let admission = Arc::new(WorkerAdmission::for_producer(Arc::clone(&shared.closed)));
        let mut pending = Vec::with_capacity(n);
        let mut receivers = Vec::with_capacity(n);
        let deadline = Instant::now() + Duration::from_secs(60);
        for index in 0..n {
            let (tx, rx) = oneshot::channel();
            let partition = i32::try_from(index).unwrap();
            let mut record = queued("drain-fixture", Some(partition));
            record.rec.value = Some(Bytes::from_static(b"x"));
            record.deadline = if index == 0 {
                deadline
            } else {
                deadline + Duration::from_secs(1)
            };
            record.tx = Some(tx);
            pending.push(record);
            receivers.push(rx);
        }
        let pending_estimate = pending.iter().map(estimate).sum();
        shared
            .buffered_bytes
            .store(u64::try_from(n).unwrap_or(u64::MAX), Ordering::SeqCst);
        shared.closed.store(true, Ordering::SeqCst);
        let live = WorkerLease::register(&shared);
        let worker = Worker {
            id,
            admission,
            node_id: 1,
            throttle: shared.broker_throttle(1),
            conn,
            data: data_rx,
            ctrl: ctrl_rx,
            shared,
            write_buf: BytesMut::new(),
            pending,
            spare_batch: Vec::new(),
            pending_estimate,
            earliest_deadline: Some(deadline),
            in_flight: VecDeque::new(),
            fail: None,
            compress_scratch: CompressScratch::default(),
            group_scratch: ProduceGroupScratch::default(),
            ack_index: AckIndex::default(),
            ack_slots: Vec::new(),
            spare_acks: Vec::new(),
            ack_requested: HashMap::new(),
            ack_seen: HashMap::new(),
            ack_tracker: None,
            _live: live,
        };
        (worker, receivers)
    }

    #[tokio::test]
    async fn retry_linger_uses_the_original_enqueue_time() {
        let (mut worker, _receipts) = drain_pending_fixture(1).await;
        let now = Instant::now();
        let queued = now - worker.shared.cfg.linger;
        worker.pending[0].queued_at = queued;
        // A fresh record still starts its usual worker-local linger.
        let fresh = worker.new_linger_start();
        assert!(fresh.is_some_and(|start| start >= now));

        worker.pending[0].retry = 1;
        assert_eq!(worker.new_linger_start(), Some(queued));
        assert!(worker.can_fire(worker.new_linger_start()).await);

        // An early retry only consumes the time already spent in the queue.
        let recent = Instant::now();
        worker.pending[0].queued_at = recent;
        assert_eq!(worker.new_linger_start(), Some(recent));
    }

    async fn check_cancelled_drain(count: usize, total: usize) {
        use std::task::Poll;

        let (mut worker, mut receivers) = drain_pending_fixture(total).await;
        let expected_estimate = worker.pending_estimate;
        let expected_deadline = worker.earliest_deadline;
        let charge = worker.shared.buffered_bytes.load(Ordering::SeqCst);

        let mut draining = Box::pin(worker.drain_pending(count));
        let state = std::future::poll_fn(|cx| Poll::Ready(draining.as_mut().poll(cx))).await;
        assert!(state.is_pending(), "drain did not reach its first yield");
        drop(draining);

        for receiver in &mut receivers {
            assert!(
                matches!(
                    receiver.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                ),
                "dropping drain closed a pending receipt"
            );
        }
        assert_eq!(worker.pending.len(), total);
        assert_eq!(worker.pending_estimate, expected_estimate);
        assert_eq!(worker.earliest_deadline, expected_deadline);
        assert_eq!(worker.shared.buffered_bytes.load(Ordering::SeqCst), charge);
        for (index, pending) in worker.pending.iter().enumerate() {
            assert_eq!(pending.rec.partition, Some(i32::try_from(index).unwrap()));
        }

        let retained = &worker.pending[count..];
        let retained_estimate: usize = retained.iter().map(estimate).sum();
        let retained_deadline = retained.iter().map(|pending| pending.deadline).min();
        let batch = worker.drain_pending(count).await;
        assert_eq!(batch.len(), count);
        assert_eq!(worker.pending.len(), total - count);
        assert_eq!(worker.pending_estimate, retained_estimate);
        assert_eq!(worker.earliest_deadline, retained_deadline);
        for (index, pending) in batch.iter().chain(&worker.pending).enumerate() {
            assert_eq!(pending.rec.partition, Some(i32::try_from(index).unwrap()));
        }

        let shared = Arc::clone(&worker.shared);
        fail_pendings(&shared, batch, Error::Closed);
        drop(worker);
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
        assert!(receivers
            .iter_mut()
            .all(|rx| matches!(rx.try_recv(), Ok(Err(Error::Closed)))));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn drain_pending_cancellation_during_prefix_scan() {
        check_cancelled_drain(8_193, 8_193).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn drain_pending_cancellation_during_suffix_scan() {
        // Removing only the earliest record makes the retained suffix the
        // first scan that can yield.
        check_cancelled_drain(1, 8_193).await;
    }

    #[derive(Clone, Copy)]
    enum GroupingCancellation {
        Classification,
        SingleTopicScatter,
        Reservation,
        MixedScatter,
        Assembly,
    }

    async fn cancel_pending_grouping(worker: &mut Worker, stage: GroupingCancellation) {
        use std::task::Poll;

        let topic: Arc<str> = Arc::from("grouping-fixture");
        let other: Arc<str> = Arc::from("grouping-other");
        let (selected, polls) = match stage {
            GroupingCancellation::Classification => (8_193, 1),
            GroupingCancellation::SingleTopicScatter => (8_193, 3),
            GroupingCancellation::Reservation => (8_194, 2),
            GroupingCancellation::MixedScatter => (8_193, 2),
            GroupingCancellation::Assembly => (2_051, 1),
        };
        for (i, pending) in worker.pending.iter_mut().enumerate() {
            let (other_topic, partition) = match stage {
                GroupingCancellation::Classification => (false, 0),
                GroupingCancellation::SingleTopicScatter => (false, i % 2),
                GroupingCancellation::MixedScatter => (!i.is_multiple_of(2), i % 3),
                // A wide first topic and one partition in the second topic.
                GroupingCancellation::Reservation | GroupingCancellation::Assembly => (i == 1, i),
            };
            pending.rec.topic = if other_topic {
                Arc::clone(&other)
            } else {
                Arc::clone(&topic)
            };
            pending.rec.partition = Some(i32::try_from(partition).unwrap());
            pending.rec.timestamp = Some(i64::try_from(i).unwrap());
        }
        worker.pending_estimate = worker.pending.iter().map(estimate).sum();
        let batch = worker.drain_pending(selected).await;
        let mut grouping = Box::pin(group_pending(batch, &mut worker.group_scratch));
        for _ in 0..polls {
            let state = std::future::poll_fn(|cx| Poll::Ready(grouping.as_mut().poll(cx))).await;
            assert!(
                state.is_pending(),
                "grouping did not reach the chosen yield"
            );
        }
        drop(grouping);
        if matches!(stage, GroupingCancellation::Reservation) {
            // The pause was during reservation, before scatter moved any records.
            assert_eq!(worker.group_scratch.grouping_input.len(), selected);
        }
    }

    fn assert_grouping_receipts_pending(
        receivers: &mut [oneshot::Receiver<Result<RecordMetadata>>],
    ) {
        for receiver in receivers {
            assert!(
                matches!(
                    receiver.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                ),
                "dropping grouping closed a pending receipt"
            );
        }
    }

    async fn check_grouping_cancellation(stage: GroupingCancellation) {
        let total = match stage {
            GroupingCancellation::Assembly => 2_055,
            _ => 8_197,
        };
        let (mut worker, mut receivers) = drain_pending_fixture(total).await;
        let shared = Arc::clone(&worker.shared);
        let budget = Arc::new(StickyRecordBudget::new(total));
        for (i, record) in worker.pending.iter_mut().enumerate() {
            record.sticky_record = Some(budget.acquire().unwrap());
            record.retry = u32::from(i.is_multiple_of(3));
        }
        let charge = shared.buffered_bytes.load(Ordering::SeqCst);

        cancel_pending_grouping(&mut worker, stage).await;
        assert_grouping_receipts_pending(&mut receivers);
        assert_eq!(budget.used.load(Ordering::SeqCst), total);
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), charge);
        drop(worker);

        for (i, receiver) in receivers.iter_mut().enumerate() {
            let result = receiver.try_recv();
            if i.is_multiple_of(3) {
                assert!(matches!(result, Ok(Err(Error::Timeout))));
            } else {
                assert!(matches!(result, Ok(Err(Error::Closed))));
            }
        }
        assert_eq!(budget.used.load(Ordering::SeqCst), 0);
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
        assert_eq!(shared.m_errors.load(Ordering::SeqCst), charge);
        assert_eq!(shared.live_workers.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouping_cancellation_classification() {
        check_grouping_cancellation(GroupingCancellation::Classification).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouping_cancellation_single_topic_scatter() {
        check_grouping_cancellation(GroupingCancellation::SingleTopicScatter).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouping_cancellation_wide_reservation() {
        check_grouping_cancellation(GroupingCancellation::Reservation).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouping_cancellation_mixed_scatter() {
        check_grouping_cancellation(GroupingCancellation::MixedScatter).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouping_cancellation_assembly() {
        check_grouping_cancellation(GroupingCancellation::Assembly).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouping_cancellation_retry_fifo() {
        let total = 8_197;
        let (retry_tx, mut retry_rx) = mpsc::channel(total);
        let (mut worker, mut receivers) = pending_worker_fixture(total, Some(retry_tx)).await;
        let shared = Arc::clone(&worker.shared);
        shared.closed.store(false, Ordering::SeqCst);
        let charge = shared.buffered_bytes.load(Ordering::SeqCst);

        cancel_pending_grouping(&mut worker, GroupingCancellation::MixedScatter).await;
        assert_grouping_receipts_pending(&mut receivers);
        drop(worker);
        assert_grouping_receipts_pending(&mut receivers);
        assert_eq!(shared.retries_out.load(Ordering::SeqCst), total);
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), charge);

        let mut seen = vec![false; total];
        let mut last = HashMap::new();
        let mut recovered = Vec::with_capacity(total);
        for _ in 0..total {
            let pending = retry_rx.try_recv().unwrap();
            let index = usize::try_from(pending.rec.timestamp.unwrap()).unwrap();
            assert!(!std::mem::replace(&mut seen[index], true));
            let key = (
                Arc::clone(&pending.rec.topic),
                pending.rec.partition.unwrap(),
            );
            if let Some(previous) = last.insert(key, index) {
                assert!(previous < index, "records reordered inside a partition");
            }
            assert_eq!(pending.retry, 1);
            recovered.push(pending);
        }
        assert!(retry_rx.try_recv().is_err());
        assert!(seen.into_iter().all(|seen| seen));
        shared.retries_out.store(0, Ordering::SeqCst);
        fail_pendings(&shared, recovered, Error::Closed);
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
        assert!(receivers
            .iter_mut()
            .all(|rx| matches!(rx.try_recv(), Ok(Err(Error::Closed)))));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn timestamp_freezing_at_existing_encode_yields() {
        use std::task::Poll;

        for compression in [Compression::None, Compression::Gzip] {
            let topic = Arc::<str>::from("t");
            let mut groups = vec![(
                Arc::clone(&topic),
                0,
                (0..8193).map(|_| queued("t", Some(0))).collect(),
            )];
            let mut buf = BytesMut::new();
            let mut scratch = CompressScratch::default();
            let mut group_scratch = ProduceGroupScratch::default();
            let mut first = Box::pin(encode_produce_body_async(
                &mut buf,
                9,
                1,
                1000,
                &mut groups,
                &[],
                compression,
                1000,
                -1,
                -1,
                None,
                &mut scratch,
                &mut group_scratch,
            ));
            let state = std::future::poll_fn(|cx| Poll::Ready(first.as_mut().poll(cx))).await;
            assert!(
                state.is_pending(),
                "first yield should happen during sizing"
            );
            drop(first);
            let records = &groups.first().unwrap().2;
            assert!(records.iter().all(|record| record.rec.timestamp.is_none()));

            buf.clear();
            let mut second = Box::pin(encode_produce_body_async(
                &mut buf,
                9,
                1,
                1000,
                &mut groups,
                &[],
                compression,
                1000,
                -1,
                -1,
                None,
                &mut scratch,
                &mut group_scratch,
            ));
            let state = std::future::poll_fn(|cx| Poll::Ready(second.as_mut().poll(cx))).await;
            assert!(state.is_pending(), "sizing must yield");
            let state = std::future::poll_fn(|cx| Poll::Ready(second.as_mut().poll(cx))).await;
            assert!(state.is_pending(), "encoding must yield after 8192 records");
            drop(second);
            let records = &groups.first().unwrap().2;
            assert_eq!(records.first().unwrap().rec.timestamp, Some(1000));
            assert_eq!(records.get(8191).unwrap().rec.timestamp, Some(1000));
            assert_eq!(records.get(8192).unwrap().rec.timestamp, None);

            // This fixture retains the group itself; the current worker does
            // not retain it when its enclosing future is canceled.
            buf.clear();
            encode_produce_body_async(
                &mut buf,
                9,
                1,
                1000,
                &mut groups,
                &[],
                compression,
                2000,
                -1,
                -1,
                None,
                &mut scratch,
                &mut group_scratch,
            )
            .await
            .unwrap();
            let records = &groups.first().unwrap().2;
            assert_eq!(records.first().unwrap().rec.timestamp, Some(1000));
            assert_eq!(records.get(8191).unwrap().rec.timestamp, Some(1000));
            let tail = records.get(8192).unwrap().rec.timestamp;
            assert!(tail.is_some());
            println!(
                "TIMESTAMP_CANCEL compression={compression:?} preencode=unset partial=8192 resumed_tail={tail:?}"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ordinary_produce_keeps_timestamp_bounds_on_reencode() {
        use crate::protocol::api::{decode_produce_request, decode_produce_request_with_topic_ids};

        let codecs = [
            Compression::None,
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            #[cfg(feature = "zstd")]
            Compression::Zstd,
        ];
        let topic = Arc::<str>::from("orders");
        let topic_ids = [(Arc::clone(&topic), 1u128.to_be_bytes())];
        for version in [3, 9, 13] {
            for compression in codecs {
                if version < 7 && compression.id() == 4 {
                    continue;
                }
                let pendings = [Some(8_000), None, Some(20_000), Some(-50)]
                    .into_iter()
                    .map(|timestamp| {
                        let mut pending = queued("orders", Some(0));
                        pending.rec.timestamp = timestamp;
                        pending
                    })
                    .collect();
                let mut groups = [(Arc::clone(&topic), 0, pendings)];
                let mut buf = BytesMut::new();
                let mut scratch = CompressScratch::default();
                let mut grouped = ProduceGroupScratch::default();
                let mut prior = None;
                for now in [12_000, 90_000] {
                    buf.clear();
                    encode_produce_body_async(
                        &mut buf,
                        version,
                        -1,
                        1_000,
                        &mut groups,
                        &topic_ids,
                        compression,
                        now,
                        57,
                        3,
                        Some("writer"),
                        &mut scratch,
                        &mut grouped,
                    )
                    .await
                    .unwrap();
                    let mut wire = buf.as_ref();
                    let topics = if version == 13 {
                        let (.., topics, decoded_ids) =
                            decode_produce_request_with_topic_ids(&mut wire).unwrap();
                        assert_eq!(decoded_ids, [topic_ids[0].1]);
                        topics
                    } else {
                        decode_produce_request(&mut wire, version).unwrap().3
                    };
                    assert!(wire.is_empty());
                    let records = &topics[0].partitions[0].records;
                    assert_eq!(records.base_timestamp, 8_000);
                    assert_eq!(records.max_timestamp, 20_000);
                    assert_eq!(
                        records
                            .records
                            .iter()
                            .map(|record| record.timestamp)
                            .collect::<Vec<_>>(),
                        [8_000, 12_000, 20_000, -50],
                    );
                    if let Some(previous) = prior.replace(buf.to_vec()) {
                        assert_eq!(previous, &buf[..]);
                    }
                }
            }
        }
    }

    #[test]
    fn an_uncompressed_produce_sizes_its_batch_once() {
        let topic = Arc::<str>::from("orders");
        let pendings: Vec<_> = (0..32)
            .map(|_| {
                let mut pending = queued("orders", Some(0));
                pending.rec.topic = Arc::clone(&topic);
                pending.rec.key = Some(Bytes::from_static(b"key"));
                pending.rec.value = Some(Bytes::from(vec![b'v'; 64]));
                pending
            })
            .collect();
        let mut groups = [(Arc::clone(&topic), 0, pendings)];
        let mut scratch = CompressScratch::default();
        let mut grouped = ProduceGroupScratch::default();
        for version in [3_i16, 9] {
            let mut buf = BytesMut::new();
            encode_produce_body(
                &mut buf,
                version,
                1,
                1_000,
                &mut groups,
                &[],
                Compression::None,
                5,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                None,
                &mut scratch,
                &mut grouped,
            )
            .unwrap();
            let len = buf.len();
            let capacity = buf.capacity();
            assert!(capacity >= len);
            assert!(capacity < 64 * 1024);
            buf.clear();
            encode_produce_body(
                &mut buf,
                version,
                1,
                1_000,
                &mut groups,
                &[],
                Compression::None,
                5,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                None,
                &mut scratch,
                &mut grouped,
            )
            .unwrap();
            assert_eq!(buf.len(), len);
            assert_eq!(buf.capacity(), capacity);
        }
    }

    #[test]
    fn a_classic_gzip_produce_sizes_its_batch_once() {
        let topic = Arc::<str>::from("orders");
        let pendings: Vec<_> = (0..8)
            .map(|_| {
                let mut pending = queued("orders", Some(0));
                pending.rec.topic = Arc::clone(&topic);
                pending.rec.value = Some(Bytes::from(vec![b'v'; 32]));
                pending
            })
            .collect();
        let mut groups = [(topic, 0, pendings)];
        let mut scratch = CompressScratch::default();
        let mut grouped = ProduceGroupScratch::default();
        let mut buf = BytesMut::new();
        encode_produce_body(
            &mut buf,
            3,
            1,
            1_000,
            &mut groups,
            &[],
            Compression::Gzip,
            5,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            None,
            &mut scratch,
            &mut grouped,
        )
        .unwrap();
        let len = buf.len();
        let capacity = buf.capacity();
        assert!(capacity >= len);
        assert!(capacity < 64 * 1024);
        buf.clear();
        encode_produce_body(
            &mut buf,
            3,
            1,
            1_000,
            &mut groups,
            &[],
            Compression::Gzip,
            5,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            None,
            &mut scratch,
            &mut grouped,
        )
        .unwrap();
        assert_eq!(buf.len(), len);
        assert_eq!(buf.capacity(), capacity);
    }

    #[test]
    fn uncompressed_produce_writes_the_sized_batch_header() {
        let pending = queued("orders", Some(0));
        let mut groups = [(Arc::clone(&pending.rec.topic), 0, vec![pending])];
        let mut scratch = CompressScratch::default();
        let mut grouped = ProduceGroupScratch::default();
        for version in [3_i16, 9] {
            let mut buf = BytesMut::new();
            encode_produce_body(
                &mut buf,
                version,
                1,
                1_000,
                &mut groups,
                &[],
                Compression::None,
                5,
                RecordBatch::NO_PRODUCER_ID,
                RecordBatch::NO_PRODUCER_EPOCH,
                None,
                &mut scratch,
                &mut grouped,
            )
            .unwrap();
            assert!(buf.len() > 12, "v{version} produce body");
        }
    }

    #[test]
    fn retry_groups_share_a_topic_and_keep_the_larger_attempt() {
        let mut orders = queued("orders", Some(0));
        let mut payments = queued("payments", Some(1));
        let mut orders_again = queued("orders", Some(2));
        orders.retry = 0;
        payments.retry = 2;
        orders_again.retry = 5;
        let (group_of, groups) = retry_topic_groups(&[orders, payments, orders_again]);
        assert_eq!(group_of, vec![0, 1, 0]);
        assert_eq!(groups.len(), 2);
        assert_eq!(
            groups
                .first()
                .map(|(topic, retry)| (topic.as_ref(), *retry)),
            Some(("orders", 6))
        );
        assert_eq!(
            groups.get(1).map(|(topic, retry)| (topic.as_ref(), *retry)),
            Some(("payments", 3))
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouping_many_txn_offsets_does_not_hold_the_caller() {
        // 2_000_000 offsets: grouping held the caller 405ms.
        let offsets: Vec<_> = (0..2_000_000)
            .map(|index| {
                (
                    crate::TopicPartition::new("orders", index),
                    crate::OffsetAndMetadata::new(0),
                )
            })
            .collect();
        let cluster = parking_lot::Mutex::new(crate::cluster::Cluster::default());
        let started = std::time::Instant::now();
        tokio::select! {
            grouped = group_txn_offsets(&offsets, &cluster) => {
                assert_eq!(
                    grouped.first().map(|topic| topic.partitions.len()),
                    Some(2_000_000)
                );
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "grouping txn offsets held the caller for {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn transactional_offsets_group_by_first_seen_topic() {
        let offsets = [
            (
                crate::TopicPartition::new("orders", 1),
                crate::OffsetAndMetadata::from_wire(4, 7, "a".into()),
            ),
            (
                crate::TopicPartition::new("payments", 0),
                crate::OffsetAndMetadata::from_wire(1, 2, String::new()),
            ),
            (
                crate::TopicPartition::new("orders", 0),
                crate::OffsetAndMetadata::from_wire(9, 7, "b".into()),
            ),
        ];
        let names = unique_offset_topics(&offsets).await;
        assert_eq!(names.first().copied(), Some("orders"));
        assert_eq!(names.get(1).copied(), Some("payments"));
        assert_eq!(names.len(), 2);
        let cluster = parking_lot::Mutex::new(crate::cluster::Cluster::default());
        let grouped = group_txn_offsets(&offsets, &cluster).await;
        assert_eq!(grouped.first().map(|topic| topic.topic), Some("orders"));
        assert_eq!(
            grouped.first().map(|topic| {
                topic
                    .partitions
                    .iter()
                    .map(|partition| {
                        (
                            partition.partition,
                            partition.offset,
                            partition.leader_epoch,
                        )
                    })
                    .collect::<Vec<_>>()
            }),
            Some(vec![(1, 4, 7), (0, 9, 7)])
        );
        assert_eq!(grouped.get(1).map(|topic| topic.topic), Some("payments"));
        assert_eq!(
            grouped
                .get(1)
                .and_then(|topic| topic.partitions.first())
                .map(|partition| { (partition.partition, partition.offset, partition.metadata,) }),
            Some((0, 1, ""))
        );
    }

    #[test]
    fn produce_topic_ids_keep_the_first_name_and_reject_a_shared_uuid() {
        let orders = Arc::<str>::from("orders");
        let orders_again = Arc::<str>::from("orders");
        let payments = Arc::<str>::from("payments");
        let id_a = [1u8; 16];
        let id_b = [2u8; 16];
        let kept = collect_produce_topic_ids([
            (&orders, Some(id_a)),
            (&orders_again, Some(id_b)),
            (&payments, Some(id_b)),
        ]);
        assert_eq!(kept.as_ref().map(Vec::len), Ok(2));
        assert_eq!(
            kept.as_ref()
                .ok()
                .and_then(|ids| ids.first())
                .map(|(topic, id)| (topic.as_ref(), *id)),
            Some(("orders", id_a))
        );
        assert_eq!(
            kept.as_ref()
                .ok()
                .and_then(|ids| ids.get(1))
                .map(|(topic, id)| (topic.as_ref(), *id)),
            Some(("payments", id_b))
        );
        assert_eq!(
            collect_produce_topic_ids([(&orders, Some(id_a)), (&payments, Some(id_a))])
                .as_ref()
                .map_err(String::as_str),
            Err("payments (ambiguous UUID)")
        );
        assert_eq!(
            collect_produce_topic_ids([(&payments, None)])
                .as_ref()
                .map_err(String::as_str),
            Err("payments")
        );
        assert_eq!(
            collect_produce_topic_ids([(&orders, Some([0; 16]))])
                .as_ref()
                .map(Vec::len),
            Ok(1)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn looking_up_many_missing_leaders_does_not_hold_the_caller() {
        let batch: Vec<Pending> = (0..2_000_000)
            .map(|index| queued("orders", Some(index)))
            .collect();
        let cluster = parking_lot::Mutex::new(Cluster::default());
        let started = std::time::Instant::now();
        tokio::select! {
            _ = collect_retry_leader_slots(&cluster, &batch, 1) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        assert!(
            started.elapsed() < std::time::Duration::from_millis(80),
            "looking up missing leaders held the caller for {:?}",
            started.elapsed()
        );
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
        let found = collect_retry_leader_slots(
            &parking_lot::Mutex::new(known),
            &[queued("orders", Some(0)), queued("orders", None)],
            1,
        )
        .await;
        assert!(found.contains(&(4, 0)));
        assert_eq!(found.len(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn remembering_many_grouped_txn_partitions_does_not_hold_the_caller() {
        let topic: Arc<str> = Arc::from("orders");
        let groups: Vec<(Arc<str>, i32, Vec<Pending>)> = (0..2_000_000)
            .map(|index| (Arc::clone(&topic), index, Vec::new()))
            .collect();
        let set = parking_lot::Mutex::new(TxnPartSet::new());
        let started = std::time::Instant::now();
        tokio::select! {
            () = remember_grouped_txn_parts(&set, &groups) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        assert!(
            started.elapsed() < std::time::Duration::from_millis(80),
            "remembering grouped transaction partitions held the caller for {:?}",
            started.elapsed()
        );
        let orders: Arc<str> = Arc::from("orders");
        let payments: Arc<str> = Arc::from("payments");
        let sample = [
            (Arc::clone(&orders), 0, Vec::new()),
            (Arc::clone(&orders), 0, Vec::new()),
            (Arc::clone(&payments), 4, Vec::new()),
        ];
        let stored = parking_lot::Mutex::new(TxnPartSet::new());
        remember_grouped_txn_parts(&stored, &sample).await;
        let guard = stored.lock();
        assert!(txn_part_present(&guard, &orders, 0));
        assert!(txn_part_present(&guard, &payments, 4));
        assert_eq!(guard.get(orders.as_ref()).map(HashSet::len), Some(1));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn forgetting_many_txn_partitions_does_not_hold_the_caller() {
        let topic: Arc<str> = Arc::from("orders");
        let added: Vec<(Arc<str>, i32)> = (0..2_000_000)
            .map(|index| (Arc::clone(&topic), index))
            .collect();
        let mut set: TxnPartSet = HashMap::new();
        let mut parts = HashSet::new();
        for index in 0..2_000_000 {
            let _ = parts.insert(index);
        }
        let _ = set.insert(Arc::clone(&topic), parts);
        let stored = parking_lot::Mutex::new(set);
        let started = std::time::Instant::now();
        tokio::select! {
            () = forget_added_txn_parts(&stored, &added) => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        assert!(
            started.elapsed() < std::time::Duration::from_millis(80),
            "forgetting transaction partitions held the caller for {:?}",
            started.elapsed()
        );
        let orders: Arc<str> = Arc::from("orders");
        let payments: Arc<str> = Arc::from("payments");
        let mut sample: TxnPartSet = HashMap::new();
        remember_txn_part(&mut sample, &orders, 0);
        remember_txn_part(&mut sample, &orders, 1);
        remember_txn_part(&mut sample, &payments, 4);
        let sample_set = parking_lot::Mutex::new(sample);
        forget_added_txn_parts(&sample_set, &[(Arc::clone(&orders), 0)]).await;
        let guard = sample_set.lock();
        assert!(!txn_part_present(&guard, &orders, 0));
        assert!(txn_part_present(&guard, &orders, 1));
        assert!(txn_part_present(&guard, &payments, 4));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn remembering_many_txn_partitions_does_not_hold_the_caller() {
        let topic: Arc<str> = Arc::from("orders");
        let added: Vec<(Arc<str>, i32)> = (0..2_000_000)
            .map(|index| (Arc::clone(&topic), index))
            .collect();
        let sent = parking_lot::Mutex::new(TxnPartSet::new());
        {
            let mut work = std::pin::pin!(remember_added_txn_parts(&sent, &added));
            let started = std::time::Instant::now();
            tokio::select! {
                () = &mut work => {}
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
            }
            assert!(
                started.elapsed() < std::time::Duration::from_millis(80),
                "remembering transaction partitions held the caller for {:?}",
                started.elapsed()
            );
        }
        let orders: Arc<str> = Arc::from("orders");
        let payments: Arc<str> = Arc::from("payments");
        let sample = [
            (Arc::clone(&orders), 0),
            (Arc::clone(&orders), 0),
            (Arc::clone(&payments), 4),
        ];
        let stored = parking_lot::Mutex::new(TxnPartSet::new());
        remember_added_txn_parts(&stored, &sample).await;
        let guard = stored.lock();
        assert!(txn_part_present(&guard, &orders, 0));
        assert!(txn_part_present(&guard, &payments, 4));
        assert_eq!(guard.get(orders.as_ref()).map(HashSet::len), Some(1));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn listing_many_unsent_txn_partitions_does_not_hold_the_caller() {
        let topic: Arc<str> = Arc::from("orders");
        let mut wanted: TxnPartSet = HashMap::new();
        let mut parts = HashSet::new();
        for index in 0..5_000_000 {
            let _ = parts.insert(index);
        }
        let _ = wanted.insert(Arc::clone(&topic), parts);
        let wanted = parking_lot::Mutex::new(wanted);
        let sent = parking_lot::Mutex::new(TxnPartSet::new());
        {
            let mut held = Vec::new();
            let mut work = std::pin::pin!(unsent_txn_partitions(&wanted, &sent));
            let started = std::time::Instant::now();
            tokio::select! {
                listed = &mut work => {
                    held = listed;
                }
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
            }
            assert!(
                started.elapsed() < std::time::Duration::from_millis(80),
                "listing unsent transaction partitions held the caller for {:?}",
                started.elapsed()
            );
            let _ = held.len();
        }
        let orders: Arc<str> = Arc::from("orders");
        let mut sample_wanted: TxnPartSet = HashMap::new();
        let mut sample_parts = HashSet::new();
        let _ = sample_parts.insert(0);
        let _ = sample_parts.insert(1);
        let _ = sample_wanted.insert(Arc::clone(&orders), sample_parts);
        let mut sample_sent: TxnPartSet = HashMap::new();
        let mut sent_parts = HashSet::new();
        let _ = sent_parts.insert(0);
        let _ = sample_sent.insert(Arc::clone(&orders), sent_parts);
        let stored_wanted = parking_lot::Mutex::new(sample_wanted);
        let stored_sent = parking_lot::Mutex::new(sample_sent);
        let listed = unsent_txn_partitions(&stored_wanted, &stored_sent).await;
        assert_eq!(listed.len(), 1);
        assert_eq!(listed.first().map(|(_, part)| *part), Some(1));
        assert!(stored_wanted
            .lock()
            .get(orders.as_ref())
            .is_some_and(|parts| parts.contains(&0) && parts.contains(&1)));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouping_many_txn_partitions_does_not_hold_the_caller() {
        // 2_000_000 partitions: grouping held the caller 345ms.
        let topic: Arc<str> = Arc::from("orders");
        let parts: Vec<(Arc<str>, i32)> = (0..2_000_000)
            .map(|index| (Arc::clone(&topic), index))
            .collect();
        let started = std::time::Instant::now();
        tokio::select! {
            grouped = group_txn_partitions(&parts) => {
                assert_eq!(
                    grouped.first().map(|topic| topic.partitions.len()),
                    Some(2_000_000)
                );
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "grouping txn partitions held the caller for {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn listing_many_offset_topics_does_not_hold_the_caller() {
        // 2_000_000 offsets: listing topic names held the caller 330ms.
        let offsets: Vec<_> = (0..2_000_000)
            .map(|index| {
                (
                    crate::TopicPartition::new("orders", index),
                    crate::OffsetAndMetadata::new(0),
                )
            })
            .collect();
        let started = std::time::Instant::now();
        tokio::select! {
            topics = unique_offset_topics(&offsets) => {
                assert_eq!(topics.len(), 1);
            }
            () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "listing offset topics held the caller for {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn transactional_partitions_share_one_topic_entry() {
        let mut set = TxnPartSet::new();
        let orders = Arc::<str>::from("orders");
        let orders_again = Arc::<str>::from("orders");
        remember_txn_part(&mut set, &orders, 0);
        remember_txn_part(&mut set, &orders_again, 1);
        remember_txn_part(&mut set, &orders, 0);
        assert_eq!(set.len(), 1);
        assert!(txn_part_present(&set, &orders_again, 0));
        assert!(txn_part_present(&set, &orders, 1));
        assert!(!txn_part_present(&set, &orders, 2));
        let payments = Arc::<str>::from("payments");
        remember_txn_part_owned(&mut set, Arc::clone(&payments), 3);
        assert_eq!(set.len(), 2);
        assert!(txn_part_present(&set, &payments, 3));
        forget_txn_part(&mut set, &orders, 0);
        assert!(!txn_part_present(&set, &orders, 0));
        assert!(txn_part_present(&set, &orders, 1));
        forget_txn_part(&mut set, &orders_again, 1);
        assert!(!set.contains_key("orders"));
        assert!(txn_part_present(&set, &payments, 3));
        let parts = [
            (Arc::clone(&orders), 1),
            (Arc::clone(&payments), 0),
            (Arc::clone(&orders), 0),
        ];
        let grouped = group_txn_partitions(&parts).await;
        assert_eq!(grouped.first().map(|topic| topic.topic), Some("orders"));
        assert_eq!(
            grouped.first().map(|topic| topic.partitions.as_slice()),
            Some(&[1, 0][..])
        );
        assert_eq!(grouped.get(1).map(|topic| topic.topic), Some("payments"));
        assert_eq!(
            grouped.get(1).map(|topic| topic.partitions.as_slice()),
            Some(&[0][..])
        );
    }

    #[test]
    fn take_count_charges_one_group_overhead_for_one_partition() {
        let same = vec![queued("t", Some(0)), queued("t", Some(0))];
        let mixed = vec![queued("t", Some(0)), queued("t", Some(1))];
        let overhead = usize::try_from(RecordBatch::RECORD_BATCH_OVERHEAD).unwrap_or(0);
        let first = estimate(&same[0]);
        let second = estimate(&same[1]);
        let one = first.saturating_add(overhead);
        let two_same = one.saturating_add(second);
        let two_groups = two_same.saturating_add(overhead);
        assert_eq!(take_count(&same, 10, one), 1);
        assert_eq!(take_count(&same, 10, two_same), 2);
        assert_eq!(take_count(&mixed, 10, two_same), 1);
        assert_eq!(take_count(&mixed, 10, two_groups), 2);
        let mut split = same;
        split[0].batch_base_seq = Some(1);
        split[1].batch_base_seq = Some(2);
        assert_eq!(take_count(&split, 10, usize::MAX), 1);
        assert_eq!(take_count(&[], 10, usize::MAX), 0);
        let mut bases = HashMap::new();
        let mixed_topics = vec![
            queued("t", Some(0)),
            queued("t", Some(1)),
            queued("u", Some(0)),
        ];
        assert_eq!(
            block_on_take(take_count_in(&mixed_topics, 10, usize::MAX, &mut bases)),
            3
        );
        assert_eq!(bases.len(), 2);
        assert_eq!(
            block_on_take(take_count_in(&mixed_topics, 10, usize::MAX, &mut bases)),
            3
        );
        let mut same_base = vec![queued("t", Some(0)), queued("t", Some(0))];
        same_base[0].batch_base_seq = Some(4);
        same_base[1].batch_base_seq = Some(4);
        assert_eq!(
            block_on_take(take_count_in(&same_base, 10, usize::MAX, &mut bases)),
            2
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn remembering_many_produce_ids_by_uuid_does_not_hold_the_caller() {
        // 500_000 ids: recording each name held the caller 470ms.
        let ids: Vec<(Arc<str>, [u8; 16])> = (0..500_000u32)
            .map(|index| {
                let mut id = [0u8; 16];
                id[..4].copy_from_slice(&index.to_be_bytes());
                if id == [0; 16] {
                    id[15] = 1;
                }
                (Arc::<str>::from(format!("topic-{index}")), id)
            })
            .collect();
        let mut index = HashMap::new();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = fill_ids_by_uuid(&ids, &mut index) => {
                assert_eq!(index.len(), 500_000);
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "remembering produce ids by uuid held the caller for {elapsed:?}"
        );
        let orders: Arc<str> = Arc::from("orders");
        let payments: Arc<str> = Arc::from("payments");
        let repeated = vec![
            (Arc::clone(&orders), [0; 16]),
            (Arc::clone(&orders), [1; 16]),
            (Arc::clone(&payments), [1; 16]),
        ];
        let mut index = HashMap::new();
        fill_ids_by_uuid(&repeated, &mut index).await;
        assert!(!index.contains_key(&[0; 16]));
        assert_eq!(index.get(&[1; 16]).map(Arc::as_ref), Some("orders"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn remembering_many_produce_topic_ids_does_not_hold_the_caller() {
        // 500_000 topics: recording each id held the caller 419ms.
        let ids: Vec<(Arc<str>, [u8; 16])> = (0..500_000u32)
            .map(|index| {
                let mut id = [0u8; 16];
                id[..4].copy_from_slice(&index.to_be_bytes());
                (Arc::<str>::from(format!("topic-{index}")), id)
            })
            .collect();
        let mut index = HashMap::new();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = fill_topic_ids(&ids, &mut index) => {
                assert_eq!(index.len(), 500_000);
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "remembering produce topic ids held the caller for {elapsed:?}"
        );
        let orders: Arc<str> = Arc::from("orders");
        let repeated = vec![
            (Arc::clone(&orders), [0; 16]),
            (Arc::clone(&orders), [1; 16]),
        ];
        let mut index = HashMap::new();
        fill_topic_ids(&repeated, &mut index).await;
        assert_eq!(index.get(orders.as_ref()).copied(), Some([0; 16]));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn encoding_many_produce_partitions_does_not_hold_the_caller() {
        // 200_000 partitions: encoding each one-record batch held the caller 394ms.
        let topic: Arc<str> = Arc::from("orders");
        let mut groups: Vec<(Arc<str>, i32, Vec<Pending>)> = (0..200_000)
            .map(|index| {
                let mut pending = queued("orders", Some(index));
                pending.rec.topic = Arc::clone(&topic);
                (Arc::clone(&topic), index, vec![pending])
            })
            .collect();
        let mut buf = bytes::BytesMut::new();
        let mut scratch = CompressScratch::default();
        let mut groups_scratch = ProduceGroupScratch::default();
        let started = std::time::Instant::now();
        tokio::select! {
            encoded = encode_produce_body_async(
                &mut buf,
                9,
                1,
                1_000,
                &mut groups,
                &[],
                Compression::None,
                0,
                -1,
                -1,
                None,
                &mut scratch,
                &mut groups_scratch,
            ) => {
                encoded.unwrap_or_else(|error| panic!("{error}"));
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "encoding produce partitions held the caller for {elapsed:?}"
        );
        let mut first = queued("orders", Some(0));
        first.rec.topic = Arc::clone(&topic);
        let mut second = queued("orders", Some(7));
        second.rec.topic = Arc::clone(&topic);
        let mut small = vec![
            (Arc::clone(&topic), 0, vec![first]),
            (Arc::clone(&topic), 7, vec![second]),
        ];
        let mut once = bytes::BytesMut::new();
        let mut twice = bytes::BytesMut::new();
        encode_produce_body_async(
            &mut once,
            9,
            1,
            1_000,
            &mut small,
            &[],
            Compression::None,
            0,
            -1,
            -1,
            None,
            &mut scratch,
            &mut groups_scratch,
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
        encode_produce_body_async(
            &mut twice,
            9,
            1,
            1_000,
            &mut small,
            &[],
            Compression::None,
            0,
            -1,
            -1,
            None,
            &mut scratch,
            &mut groups_scratch,
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(once, twice);
        assert!(once.windows(4).any(|bytes| bytes == 7i32.to_be_bytes()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn encoding_many_produce_topics_does_not_hold_the_caller() {
        // 80_000 topics: encoding each one-record batch held the caller 180ms.
        let mut groups: Vec<(Arc<str>, i32, Vec<Pending>)> = (0..80_000)
            .map(|index| {
                let topic: Arc<str> = Arc::from(format!("topic-{index}"));
                let mut pending = queued("orders", Some(0));
                pending.rec.topic = Arc::clone(&topic);
                (topic, 0, vec![pending])
            })
            .collect();
        let mut buf = bytes::BytesMut::new();
        let mut scratch = CompressScratch::default();
        let mut groups_scratch = ProduceGroupScratch::default();
        index_produce_groups(&groups, &mut groups_scratch).await;
        let elapsed = {
            let mut work = std::pin::pin!(write_indexed_produce_topics(
                &mut buf,
                9,
                &mut groups,
                &[],
                Compression::None,
                0,
                -1,
                -1,
                false,
                &mut scratch,
                &groups_scratch,
            ));
            let started = std::time::Instant::now();
            tokio::select! {
                encoded = &mut work => {
                    let elapsed = started.elapsed();
                    encoded.unwrap_or_else(|error| panic!("{error}"));
                    elapsed
                }
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => started.elapsed(),
            }
        };
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "encoding produce topics held the caller for {elapsed:?}"
        );
        let orders: Arc<str> = Arc::from("orders");
        let payments: Arc<str> = Arc::from("payments");
        let mut orders_record = queued("orders", Some(1));
        orders_record.rec.topic = Arc::clone(&orders);
        let mut payments_record = queued("payments", Some(4));
        payments_record.rec.topic = Arc::clone(&payments);
        let mut few = vec![
            (Arc::clone(&orders), 1, vec![orders_record]),
            (Arc::clone(&payments), 4, vec![payments_record]),
        ];
        let mut once = bytes::BytesMut::new();
        let mut twice = bytes::BytesMut::new();
        encode_produce_body_async(
            &mut once,
            9,
            1,
            1_000,
            &mut few,
            &[],
            Compression::None,
            0,
            -1,
            -1,
            None,
            &mut scratch,
            &mut groups_scratch,
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
        encode_produce_body_async(
            &mut twice,
            9,
            1,
            1_000,
            &mut few,
            &[],
            Compression::None,
            0,
            -1,
            -1,
            None,
            &mut scratch,
            &mut groups_scratch,
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(once, twice);
        assert!(once.windows(6).any(|bytes| bytes == b"orders"));
        assert!(once.windows(8).any(|bytes| bytes == b"payments"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn indexing_many_produce_groups_does_not_hold_the_caller() {
        // 500_000 topics: recording each name held the caller 482ms.
        let groups: Vec<(Arc<str>, i32, Vec<Pending>)> = (0..500_000)
            .map(|index| (Arc::<str>::from(format!("topic-{index}")), 0, Vec::new()))
            .collect();
        let mut scratch = ProduceGroupScratch::default();
        let (elapsed, finished) = {
            let mut work = std::pin::pin!(index_produce_groups(&groups, &mut scratch));
            let started = std::time::Instant::now();
            tokio::select! {
                () = &mut work => (started.elapsed(), true),
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => (started.elapsed(), false),
            }
        };
        if finished {
            assert_eq!(scratch.topics.len(), 500_000);
            assert_eq!(scratch.topics.first().copied(), Some(0));
        }
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "indexing produce topics held the caller for {elapsed:?}"
        );
        let orders: Arc<str> = Arc::from("orders");
        let alias: Arc<str> = Arc::from("orders");
        let aliased = vec![(Arc::clone(&orders), 0, Vec::new()), (alias, 3, Vec::new())];
        let mut scratch = ProduceGroupScratch::default();
        index_produce_groups(&aliased, &mut scratch).await;
        assert_eq!(scratch.topics, vec![0]);
        assert_eq!(scratch.parts.first().map(Vec::as_slice), Some(&[0, 1][..]));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn indexing_many_same_topic_groups_does_not_hold_the_caller() {
        // 12_000_000 partitions of one topic: filling the index held the caller 190ms.
        let topic: Arc<str> = Arc::from("orders");
        let groups: Vec<(Arc<str>, i32, Vec<Pending>)> = (0..12_000_000)
            .map(|index| (Arc::clone(&topic), index, Vec::new()))
            .collect();
        let mut scratch = ProduceGroupScratch::default();
        let elapsed = {
            let mut work = std::pin::pin!(index_produce_groups(&groups, &mut scratch));
            let started = std::time::Instant::now();
            tokio::select! {
                () = &mut work => started.elapsed(),
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => started.elapsed(),
            }
        };
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "indexing one produce topic held the caller for {elapsed:?}"
        );
        let orders: Arc<str> = Arc::from("orders");
        let same = vec![
            (Arc::clone(&orders), 1, Vec::new()),
            (Arc::clone(&orders), 4, Vec::new()),
        ];
        let mut scratch = ProduceGroupScratch::default();
        index_produce_groups(&same, &mut scratch).await;
        assert_eq!(scratch.topics, vec![0]);
        assert_eq!(scratch.parts.first().map(Vec::as_slice), Some(&[0, 1][..]));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn checking_many_solicited_acks_does_not_hold_the_caller() {
        // 2_000_000 acknowledgements: checking each one held the caller 2.65s.
        let topic: Arc<str> = Arc::from("orders");
        let groups: Vec<(Arc<str>, i32, Vec<Pending>)> = (0..2_000_000)
            .map(|index| (Arc::clone(&topic), index, Vec::new()))
            .collect();
        let mut requested = HashMap::new();
        fill_ack_topics(&groups, None, &mut requested).await;
        let id = [1u8; 16];
        let mut by_id = HashMap::new();
        let _ = by_id.insert(id, Arc::clone(&topic));
        let acks: Vec<ProduceAck> = (0..2_000_000)
            .map(|partition| ProduceAck {
                topic: bytes::Bytes::new(),
                topic_id: id,
                partition,
                error_code: 0,
                base_offset: 0,
                log_append_time_ms: 0,
                current_leader_id: -1,
                current_leader_epoch: -1,
            })
            .collect();
        let mut seen = HashMap::new();
        let started = std::time::Instant::now();
        tokio::select! {
            checked = accept_solicited_acks(&acks, &by_id, &requested, &mut seen) => {
                checked.unwrap_or_else(|error| panic!("{error}"));
                assert_eq!(seen.get(topic.as_ref()).map(HashSet::len), Some(2_000_000));
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "checking solicited acks held the caller for {elapsed:?}"
        );
        let duplicate = ProduceAck {
            topic: bytes::Bytes::new(),
            topic_id: id,
            partition: 0,
            error_code: 0,
            base_offset: 0,
            log_append_time_ms: 0,
            current_leader_id: -1,
            current_leader_epoch: -1,
        };
        let again = ProduceAck {
            topic: bytes::Bytes::new(),
            topic_id: id,
            partition: 0,
            error_code: 0,
            base_offset: 1,
            log_append_time_ms: 0,
            current_leader_id: -1,
            current_leader_epoch: -1,
        };
        let mut seen = HashMap::new();
        accept_solicited_acks(&[duplicate], &by_id, &requested, &mut seen)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(
            accept_solicited_acks(&[again], &by_id, &requested, &mut seen)
                .await
                .is_err()
        );
        let unknown = ProduceAck {
            topic: bytes::Bytes::new(),
            topic_id: [9; 16],
            partition: 0,
            error_code: 0,
            base_offset: 0,
            log_append_time_ms: 0,
            current_leader_id: -1,
            current_leader_epoch: -1,
        };
        assert!(
            accept_solicited_acks(&[unknown], &by_id, &requested, &mut seen)
                .await
                .is_err()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn remembering_many_requested_acks_does_not_hold_the_caller() {
        // 2_000_000 partitions: recording each requested acknowledgement held the caller 1.29s.
        let topic: Arc<str> = Arc::from("orders");
        let groups: Vec<(Arc<str>, i32, Vec<Pending>)> = (0..2_000_000)
            .map(|index| (Arc::clone(&topic), index, Vec::new()))
            .collect();
        let mut requested = HashMap::new();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = fill_ack_topics(&groups, None, &mut requested) => {
                assert_eq!(requested.get(topic.as_ref()).map(HashSet::len), Some(2_000_000));
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "remembering requested acks held the caller for {elapsed:?}"
        );
        let repeated = vec![
            (Arc::clone(&topic), 4, Vec::new()),
            (Arc::clone(&topic), 4, Vec::new()),
        ];
        let mut requested = HashMap::new();
        fill_ack_topics(&repeated, None, &mut requested).await;
        assert_eq!(requested.get(topic.as_ref()).map(HashSet::len), Some(1));
        assert!(requested
            .get(topic.as_ref())
            .is_some_and(|parts| parts.contains(&4)));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn matching_many_produce_acks_does_not_hold_the_caller() {
        let topic: Arc<str> = Arc::from("orders");
        let groups: Vec<(Arc<str>, i32, Vec<Pending>)> = (0..2_000_000)
            .map(|index| (Arc::clone(&topic), index, Vec::new()))
            .collect();
        let mut index = AckIndex::default();
        index.fill(&groups).await;
        let name = bytes::Bytes::from_static(b"orders");
        let acks: Vec<crate::protocol::api::ProduceAck> = (0..2_000_000)
            .map(|partition| crate::protocol::api::ProduceAck {
                topic: name.clone(),
                topic_id: [0; 16],
                partition,
                error_code: 0,
                base_offset: 0,
                log_append_time_ms: 0,
                current_leader_id: -1,
                current_leader_epoch: -1,
            })
            .collect();
        let mut slots = vec![None; acks.len()];
        let started = std::time::Instant::now();
        tokio::select! {
            placed = place_produce_ack_slots(&index, &acks, &mut slots, 9, &[], None) => {
                placed.unwrap_or_else(|error| panic!("{error}"));
                assert_eq!(slots.first().copied().flatten(), Some(0));
                assert_eq!(slots.last().copied().flatten(), Some(1_999_999));
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "matching produce acks held the caller for {elapsed:?}"
        );
        let mut small = AckIndex::default();
        small
            .fill(&[
                (Arc::clone(&topic), 4, Vec::new()),
                (Arc::clone(&topic), 4, Vec::new()),
            ])
            .await;
        let first = crate::protocol::api::ProduceAck {
            topic: name.clone(),
            topic_id: [0; 16],
            partition: 4,
            error_code: 0,
            base_offset: 8,
            log_append_time_ms: 0,
            current_leader_id: -1,
            current_leader_epoch: -1,
        };
        let second = crate::protocol::api::ProduceAck {
            topic: name.clone(),
            topic_id: [0; 16],
            partition: 4,
            error_code: 0,
            base_offset: 9,
            log_append_time_ms: 0,
            current_leader_id: -1,
            current_leader_epoch: -1,
        };
        let mut slots = vec![None];
        place_produce_ack_slots(&small, &[first, second], &mut slots, 9, &[], None)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(slots[0], Some(0));
        let bad = crate::protocol::api::ProduceAck {
            topic: bytes::Bytes::from_static(b"\xff"),
            topic_id: [0; 16],
            partition: 0,
            error_code: 0,
            base_offset: 0,
            log_append_time_ms: 0,
            current_leader_id: -1,
            current_leader_epoch: -1,
        };
        assert!(
            place_produce_ack_slots(&index, &[bad], &mut slots, 9, &[], None)
                .await
                .is_err()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn indexing_many_produce_acks_does_not_hold_the_caller() {
        // 2_000_000 partitions: recording each acknowledgement slot held the caller 1.50s.
        let topic: Arc<str> = Arc::from("orders");
        let groups: Vec<(Arc<str>, i32, Vec<Pending>)> = (0..2_000_000)
            .map(|index| (Arc::clone(&topic), index, Vec::new()))
            .collect();
        let mut index = AckIndex::default();
        let started = std::time::Instant::now();
        tokio::select! {
            _ = index.fill(&groups) => {
                assert_eq!(index.get("orders", 0), Some(0));
                assert_eq!(index.get("orders", 1_999_999), Some(1_999_999));
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "indexing produce acks held the caller for {elapsed:?}"
        );
        let repeated = vec![
            (Arc::clone(&topic), 4, Vec::new()),
            (Arc::clone(&topic), 4, Vec::new()),
        ];
        index.fill(&repeated).await;
        assert_eq!(index.get("orders", 4), Some(0));
        assert_eq!(index.get("orders", 0), None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_many_ack_topics_does_not_hold_the_caller() {
        // 100_000 topics: dropping the previous batch held the caller 167ms.
        let groups: Vec<(Arc<str>, i32, Vec<Pending>)> = (0..100_000)
            .map(|index| (Arc::<str>::from(format!("topic-{index}")), 0, Vec::new()))
            .collect();
        let mut index = AckIndex::default();
        index.fill(&groups).await;
        let topic: Arc<str> = Arc::from("orders");
        let again = [(Arc::clone(&topic), 0, Vec::new())];
        let started = std::time::Instant::now();
        {
            let fill = index.fill(&again);
            tokio::pin!(fill);
            tokio::select! {
                _ = &mut fill => {}
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
            }
            let elapsed = started.elapsed();
            assert!(
                elapsed < std::time::Duration::from_millis(80),
                "dropping previous ack topics held the caller for {elapsed:?}"
            );
        }
        let mut index = AckIndex::default();
        let alpha: Arc<str> = Arc::from("alpha");
        let beta: Arc<str> = Arc::from("beta");
        index
            .fill(&[
                (Arc::clone(&alpha), 1, Vec::new()),
                (Arc::clone(&beta), 2, Vec::new()),
            ])
            .await;
        index.fill(&again).await;
        assert_eq!(index.get("orders", 0), Some(0));
        assert_eq!(index.get("alpha", 1), None);
        assert_eq!(index.get("beta", 2), None);
    }

    async fn check_grouped_reservation_chunks(partitions_per_topic: &[usize]) {
        use std::task::Poll;

        let chunk = PRODUCE_GROUP_WALK_CHUNK;
        let total: usize = partitions_per_topic.iter().sum();
        let yields = total / chunk;
        for last_poll in 1..=yields + 1 {
            let mut order = Vec::with_capacity(partitions_per_topic.len());
            let mut buckets = ProduceBuckets::with_capacity(partitions_per_topic.len());
            for (topic_index, &partitions) in partitions_per_topic.iter().enumerate() {
                let topic: Arc<str> = Arc::from(format!("topic-{topic_index}"));
                let mut groups = PendingParts {
                    order: Vec::with_capacity(partitions),
                    slots: HashMap::with_capacity(partitions),
                };
                for index in 0..partitions {
                    let partition = i32::try_from(partitions - index).unwrap();
                    let count = index % 3 + 1;
                    groups.order.push((partition, Vec::new()));
                    let _ = groups.slots.insert(partition, count);
                }
                order.push(Arc::clone(&topic));
                let _ = buckets.insert(topic, groups);
            }
            {
                let mut work = std::pin::pin!(reserve_grouped_topic_counts(&order, &mut buckets));
                for poll in 1..=last_poll {
                    let state =
                        std::future::poll_fn(|cx| Poll::Ready(work.as_mut().poll(cx))).await;
                    assert_eq!(
                        state.is_pending(),
                        poll <= yields,
                        "unexpected grouped reservation state at poll {poll}",
                    );
                }
            }

            let completed = total.min(last_poll * chunk);
            let mut checked = 0;
            for (topic, &partitions) in order.iter().zip(partitions_per_topic) {
                let groups = buckets.get(topic.as_ref()).expect("topic");
                assert_eq!(groups.order.len(), partitions);
                assert_eq!(groups.slots.len(), partitions);
                for (index, (partition, records)) in groups.order.iter().enumerate() {
                    let count = index % 3 + 1;
                    assert_eq!(*partition, i32::try_from(partitions - index).unwrap());
                    assert!(records.is_empty());
                    if checked < completed {
                        assert_eq!(groups.slots.get(partition), Some(&index));
                        assert!(records.capacity() >= count);
                    } else {
                        assert_eq!(groups.slots.get(partition), Some(&count));
                        assert_eq!(records.capacity(), 0);
                    }
                    checked += 1;
                }
            }
            assert_eq!(checked, total);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reserving_many_small_produce_topics_yields_by_partition() {
        let partitions = vec![1; 2 * PRODUCE_GROUP_WALK_CHUNK + 3];
        check_grouped_reservation_chunks(&partitions).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reserving_a_wide_produce_topic_yields_by_partition() {
        check_grouped_reservation_chunks(&[2, 2 * PRODUCE_GROUP_WALK_CHUNK + 1]).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn shelling_many_produce_partitions_does_not_hold_the_caller() {
        let mut scratch = ProduceGroupScratch::default();
        for index in 0..2_000_000 {
            scratch.partition_order.push(index);
            let _ = scratch.partition_slots.insert(index, 1usize);
        }
        let topic: Arc<str> = Arc::from("orders");
        let groups = take_group_shell(&mut scratch);
        let elapsed = {
            let mut work = std::pin::pin!(shell_one_topic_groups(&topic, &mut scratch, groups));
            let started = std::time::Instant::now();
            tokio::select! {
                _ = &mut work => started.elapsed(),
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => started.elapsed(),
            }
        };
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "shelling produce partitions held the caller for {elapsed:?}",
        );
        let mut sample = ProduceGroupScratch {
            partition_order: vec![3, 1],
            ..ProduceGroupScratch::default()
        };
        let _ = sample.partition_slots.insert(3, 2usize);
        let _ = sample.partition_slots.insert(1, 1usize);
        let opened = shell_one_topic_groups(&topic, &mut sample, Vec::new()).await;
        assert_eq!(opened.first().map(|(_, partition, _)| *partition), Some(3));
        assert_eq!(opened.get(1).map(|(_, partition, _)| *partition), Some(1));
        assert!(opened
            .first()
            .is_some_and(|(_, _, records)| records.capacity() >= 2));
        assert!(opened
            .get(1)
            .is_some_and(|(_, _, records)| records.capacity() >= 1));
        assert_eq!(sample.partition_slots.get(&3).copied(), Some(0));
        assert_eq!(sample.partition_slots.get(&1).copied(), Some(1));
        assert!(opened
            .first()
            .is_some_and(|(name, _, _)| Arc::ptr_eq(name, &topic)));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn assembling_many_produce_topics_does_not_hold_the_caller() {
        // 200_000 topics: draining each group held the caller 119ms.
        let mut scratch = ProduceGroupScratch::default();
        let mut order = Vec::with_capacity(200_000);
        for index in 0..200_000 {
            let topic: Arc<str> = Arc::from(format!("topic-{index}"));
            order.push(Arc::clone(&topic));
            let mut pending = queued("orders", Some(0));
            pending.rec.topic = Arc::clone(&topic);
            let mut slots = HashMap::new();
            let _ = slots.insert(0i32, 0usize);
            let _ = scratch.buckets.insert(
                topic,
                PendingParts {
                    order: vec![(0, vec![pending])],
                    slots,
                },
            );
        }
        let elapsed = {
            let mut work = std::pin::pin!(assemble_mixed_groups(&mut scratch, order));
            let started = std::time::Instant::now();
            tokio::select! {
                _ = &mut work => started.elapsed(),
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => started.elapsed(),
            }
        };
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "assembling produce topics held the caller for {elapsed:?}"
        );
        let orders: Arc<str> = Arc::from("orders");
        let payments: Arc<str> = Arc::from("payments");
        let mut scratch = ProduceGroupScratch::default();
        let mut order_slots = HashMap::new();
        let _ = order_slots.insert(3i32, 0usize);
        let _ = order_slots.insert(1i32, 1usize);
        let mut pay_slots = HashMap::new();
        let _ = pay_slots.insert(2i32, 0usize);
        let mut first = queued("orders", Some(3));
        first.rec.topic = Arc::clone(&orders);
        let _ = scratch.buckets.insert(
            Arc::clone(&orders),
            PendingParts {
                order: vec![(3, vec![first]), (1, Vec::new())],
                slots: order_slots,
            },
        );
        let _ = scratch.buckets.insert(
            Arc::clone(&payments),
            PendingParts {
                order: vec![(2, Vec::new())],
                slots: pay_slots,
            },
        );
        let grouped = assemble_mixed_groups(
            &mut scratch,
            vec![Arc::clone(&orders), Arc::clone(&payments)],
        )
        .await;
        assert_eq!(grouped.len(), 3);
        assert_eq!(
            grouped.first().map(|(topic, partition, records)| (
                topic.as_ref(),
                *partition,
                records.len()
            )),
            Some(("orders", 3, 1))
        );
        assert!(grouped
            .first()
            .is_some_and(|(topic, _, _)| Arc::ptr_eq(topic, &orders)));
        assert_eq!(
            grouped.get(1).map(|(topic, partition, records)| (
                topic.as_ref(),
                *partition,
                records.len()
            )),
            Some(("orders", 1, 0))
        );
        assert_eq!(
            grouped
                .get(2)
                .map(|(topic, partition, _)| (topic.as_ref(), *partition)),
            Some(("payments", 2))
        );
        assert!(scratch.buckets.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn grouping_many_produce_records_does_not_hold_the_caller() {
        // 2_000_000 records: grouping held the caller 1.18s.
        let topic: Arc<str> = Arc::from("orders");
        let mut batch = Vec::with_capacity(2_000_000);
        for index in 0..2_000_000 {
            let mut pending = queued("orders", Some(index % 2));
            pending.rec.topic = Arc::clone(&topic);
            batch.push(pending);
        }
        let started = std::time::Instant::now();
        let worker = tokio::spawn(async move {
            let mut scratch = ProduceGroupScratch::default();
            group_pending(batch, &mut scratch).await
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        worker.abort();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(80),
            "grouping produce records held the caller for {elapsed:?}"
        );
    }

    #[test]
    fn one_topic_produce_groups_share_its_allocation() {
        let mut scratch = ProduceGroupScratch::default();
        let mut batch = vec![
            queued("orders", Some(1)),
            queued("orders", Some(0)),
            queued("orders", Some(1)),
        ];
        let orders = Arc::clone(&batch[0].rec.topic);
        batch[1].rec.topic = Arc::clone(&orders);
        batch[2].rec.topic = Arc::<str>::from("orders");
        let (groups, shell) = group_pending_now(batch, &mut scratch);
        assert!(shell.is_empty());
        assert!(shell.capacity() >= 3);
        assert_eq!(groups.len(), 2);
        assert_eq!((groups[0].1, groups[0].2.len()), (1, 2));
        assert_eq!((groups[1].1, groups[1].2.len()), (0, 1));
        assert!(groups
            .iter()
            .all(|(topic, _, _)| Arc::ptr_eq(topic, &orders)));
        assert!(scratch.buckets.is_empty());

        let (one, shell) = group_pending_now(
            vec![queued("orders", Some(0)), queued("orders", Some(0))],
            &mut scratch,
        );
        assert!(shell.is_empty());
        assert_eq!(shell.capacity(), 0);
        let mut spare = Vec::new();
        let mut queued_batch = vec![queued("orders", Some(0)), queued("orders", Some(0))];
        let drained = fill_spare(&mut spare, &mut queued_batch, 2);
        assert!(queued_batch.is_empty());
        assert_eq!(drained.len(), 2);
        let batch_capacity = drained.capacity();
        assert!(batch_capacity > 0);
        park_spare(&mut spare, drained);
        assert!(spare.capacity() >= batch_capacity);
        let mut next = vec![queued("orders", Some(0)), queued("orders", Some(0))];
        let again = fill_spare(&mut spare, &mut next, 2);
        assert!(again.capacity() >= batch_capacity);
        assert!(spare.is_empty());

        assert!(matches!(one, ProduceGroups::One(_)));
        assert_eq!(one.len(), 1);
        assert_eq!(
            one.first().map(|(_, part, pending)| (*part, pending.len())),
            Some((0, 2))
        );
    }

    #[test]
    fn a_one_partition_produce_group_has_no_shell() {
        let pending = queued("topic-name-longer-than-twenty-three", Some(0));
        let topic = Arc::clone(&pending.rec.topic);
        let groups = ProduceGroups::One((topic, 0, vec![pending]));
        let OpenedProduceGroups { one, shell } = groups.into_one_many();
        assert!(one.is_some());
        assert_eq!(shell.capacity(), 0);
        let many = ProduceGroups::Many(vec![
            (Arc::from("orders"), 0, Vec::new()),
            (Arc::from("orders"), 1, Vec::new()),
        ]);
        let OpenedProduceGroups { one, shell } = many.into_one_many();
        assert!(one.is_none());
        assert!(shell.capacity() >= 2);
    }

    #[test]
    fn a_one_topic_produce_sizes_each_partition_list_once() {
        let mut scratch = ProduceGroupScratch::default();
        let batch = vec![
            queued("orders", Some(1)),
            queued("orders", Some(0)),
            queued("orders", Some(1)),
            queued("orders", Some(0)),
        ];
        let (groups, _) = group_pending_now(batch, &mut scratch);
        let ProduceGroups::Many(groups) = groups else {
            panic!("expected several partitions");
        };
        assert_eq!(groups.len(), 2);
        let first = groups
            .first()
            .map(|(_, _, records)| records.capacity())
            .unwrap_or(0);
        let second = groups
            .get(1)
            .map(|(_, _, records)| records.capacity())
            .unwrap_or(0);
        assert!(first >= 2);
        assert!(second >= 2);
        assert_eq!(
            groups
                .first()
                .map(|(_, partition, records)| (*partition, records.len())),
            Some((1, 2))
        );
        assert_eq!(
            groups
                .get(1)
                .map(|(_, partition, records)| (*partition, records.len())),
            Some((0, 2))
        );
        for (_, _, mut records) in groups {
            records.clear();
            scratch.spare_parts.push(records);
        }
        let (again, _) = group_pending_now(
            vec![
                queued("orders", Some(1)),
                queued("orders", Some(0)),
                queued("orders", Some(1)),
                queued("orders", Some(0)),
            ],
            &mut scratch,
        );
        let ProduceGroups::Many(again) = again else {
            panic!("expected several partitions");
        };
        assert_eq!(
            again.first().map(|(_, _, records)| records.capacity()),
            Some(first)
        );
        assert_eq!(
            again.get(1).map(|(_, _, records)| records.capacity()),
            Some(second)
        );
    }

    #[test]
    fn mixed_produce_groups_share_the_first_topic_name() {
        let mut scratch = ProduceGroupScratch::default();
        let mut batch = vec![
            queued("orders", Some(1)),
            queued("orders", Some(0)),
            queued("orders", Some(1)),
            queued("payments", Some(0)),
        ];
        let orders = Arc::clone(&batch[0].rec.topic);
        batch[2].rec.topic = Arc::clone(&orders);
        let payments = Arc::clone(&batch[3].rec.topic);
        let (groups, shell) = group_pending_now(batch, &mut scratch);
        assert!(shell.is_empty());
        assert!(shell.capacity() >= 4);
        assert_eq!(groups.len(), 3);
        assert_eq!(
            (groups[0].0.as_ref(), groups[0].1, groups[0].2.len()),
            ("orders", 1, 2)
        );
        assert!(Arc::ptr_eq(&groups[0].0, &orders));
        assert_eq!(
            (groups[1].0.as_ref(), groups[1].1, groups[1].2.len()),
            ("orders", 0, 1)
        );
        assert!(Arc::ptr_eq(&groups[1].0, &orders));
        assert_eq!(
            (groups[2].0.as_ref(), groups[2].1, groups[2].2.len()),
            ("payments", 0, 1)
        );
        assert!(Arc::ptr_eq(&groups[2].0, &payments));
        assert!(groups
            .first()
            .is_some_and(|(_, _, records)| records.capacity() >= 2));
        assert!(groups
            .get(1)
            .is_some_and(|(_, _, records)| records.capacity() >= 1));
        assert!(groups
            .get(2)
            .is_some_and(|(_, _, records)| records.capacity() >= 1));
        assert!(scratch.buckets.is_empty());

        let mut indexed = ProduceGroupScratch::default();
        index_produce_groups_now(&groups, &mut indexed);
        assert_eq!(indexed.topics, vec![0, 2]);
        assert!(indexed.topics.capacity() >= groups.len());
        assert_eq!(indexed.parts.first().map(Vec::as_slice), Some(&[0, 1][..]));
        assert_eq!(indexed.parts.get(1).map(Vec::as_slice), Some(&[2][..]));
        let topic_capacity = indexed.topics.capacity();
        let part_capacity = indexed.parts.first().map(Vec::capacity).unwrap_or(0);
        assert!(part_capacity >= groups.len());
        index_produce_groups_now(&groups, &mut indexed);
        assert_eq!(indexed.topics.capacity(), topic_capacity);
        assert_eq!(
            indexed.parts.first().map(Vec::capacity),
            Some(part_capacity)
        );

        let shared = vec![
            (Arc::clone(&orders), 1, Vec::new()),
            (Arc::clone(&orders), 0, Vec::new()),
            (Arc::clone(&orders), 2, Vec::new()),
        ];
        index_produce_groups_now(&shared, &mut indexed);
        assert_eq!(indexed.topics, vec![0]);
        assert_eq!(
            indexed.parts.first().map(Vec::as_slice),
            Some(&[0, 1, 2][..])
        );
        let shared_capacity = indexed.parts.first().map(Vec::capacity).unwrap_or(0);
        assert!(shared_capacity >= shared.len());
        index_produce_groups_now(&shared, &mut indexed);
        assert_eq!(
            indexed.parts.first().map(Vec::capacity),
            Some(shared_capacity)
        );

        let alias = Arc::<str>::from("orders");
        let aliased = vec![(Arc::clone(&orders), 0, Vec::new()), (alias, 3, Vec::new())];
        index_produce_groups_now(&aliased, &mut indexed);
        assert_eq!(indexed.topics, vec![0]);
        assert_eq!(indexed.parts.first().map(Vec::as_slice), Some(&[0, 1][..]));

        index_produce_groups_now(&[], &mut indexed);
        assert!(indexed.topics.is_empty());
        assert_eq!(indexed.parts.first().map(Vec::len), Some(0));

        let (again, shell) = group_pending_now(
            vec![queued("payments", Some(1)), queued("orders", Some(0))],
            &mut scratch,
        );
        assert!(shell.is_empty());
        assert!(shell.capacity() >= 2);
        assert_eq!(again.len(), 2);
        let mut reused = ProduceGroupScratch::default();
        reused.spare_parts.push(Vec::with_capacity(8));
        let (split, _) = group_pending_now(
            vec![queued("orders", Some(0)), queued("orders", Some(1))],
            &mut reused,
        );
        assert!(reused.spare_parts.is_empty());
        assert!(split
            .first()
            .is_some_and(|(_, partition, pending)| *partition == 0 && pending.capacity() >= 8));
        let mut grouped = ProduceGroupScratch::default();
        let mut shell = Vec::with_capacity(4);
        shell.push((Arc::<str>::from("old"), 0, Vec::new()));
        shell.clear();
        grouped.spare_groups = shell;
        let (groups, _) = group_pending_now(
            vec![queued("orders", Some(0)), queued("orders", Some(1))],
            &mut grouped,
        );
        assert!(grouped.spare_groups.is_empty());
        assert!(matches!(
            &groups,
            ProduceGroups::Many(items) if items.capacity() >= 4
        ));
        let mut mixed = ProduceGroupScratch::default();
        mixed.spare_slots.push(HashMap::with_capacity(8));
        mixed.spare_orders.push(Vec::with_capacity(4));
        let _ = group_pending_now(
            vec![queued("orders", Some(0)), queued("payments", Some(1))],
            &mut mixed,
        );
        assert_eq!(mixed.spare_slots.len(), 2);
        assert!(mixed.spare_slots.iter().any(|slots| slots.capacity() >= 8));
        assert_eq!(mixed.spare_orders.len(), 2);
        assert!(mixed.spare_orders.iter().any(|order| order.capacity() >= 4));
        assert!(mixed.spare_topic_order.capacity() >= 2);
        assert!(mixed.buckets.is_empty());
        assert_eq!((again[0].0.as_ref(), again[0].1), ("payments", 1));
        assert_eq!((again[1].0.as_ref(), again[1].1), ("orders", 0));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn one_produce_topic_id_stays_inline() {
        let orders = Arc::<str>::from("orders");
        let one = ProduceTopicIds::One((Arc::clone(&orders), [1; 16]));
        assert!(matches!(one, ProduceTopicIds::One(_)));
        assert_eq!(one.len(), 1);
        assert_eq!(
            one.first().map(|(topic, id)| (topic.as_ref(), *id)),
            Some(("orders", [1; 16]))
        );
        let folded = ProduceTopicIds::from_vec(vec![(orders, [1; 16])]);
        assert!(matches!(folded, ProduceTopicIds::One(_)));
        assert!(matches!(
            ProduceTopicIds::from_vec(Vec::new()),
            ProduceTopicIds::Empty
        ));
        let many = ProduceTopicIds::from_vec(vec![
            (Arc::<str>::from("orders"), [1; 16]),
            (Arc::<str>::from("payments"), [2; 16]),
        ]);
        assert!(matches!(many, ProduceTopicIds::Many(_)));
        assert_eq!(many.len(), 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn produce_topic_ids_keep_the_first_copy() {
        let orders = Arc::<str>::from("orders");
        let payments = Arc::<str>::from("payments");
        let ids = vec![
            (Arc::clone(&orders), [1; 16]),
            (Arc::clone(&payments), [2; 16]),
            (Arc::clone(&orders), [9; 16]),
            (Arc::<str>::from("zero"), [0; 16]),
        ];
        let mut by_name = HashMap::new();
        fill_topic_ids(&ids, &mut by_name).await;
        let name_capacity = by_name.capacity();
        assert!(name_capacity > 0);
        fill_topic_ids(&ids, &mut by_name).await;
        assert!(by_name.capacity() >= name_capacity);
        assert_eq!(
            topic_id_for(&ids, Some(&by_name), &orders).copied(),
            Some([1; 16])
        );
        assert_eq!(
            topic_id_for(&ids, Some(&by_name), &payments).copied(),
            Some([2; 16])
        );
        let zero = Arc::<str>::from("zero");
        assert_eq!(topic_id_for(&ids, Some(&by_name), &zero), None);
        let missing = Arc::<str>::from("missing");
        assert_eq!(topic_id_for(&ids, Some(&by_name), &missing), None);
        let one = vec![(Arc::clone(&orders), [4; 16])];
        assert_eq!(topic_id_for(&one, None, &orders).copied(), Some([4; 16]));
        let only_zero = vec![(Arc::clone(&payments), [0; 16])];
        assert_eq!(topic_id_for(&only_zero, None, &payments), None);

        let mut by_uuid = HashMap::new();
        fill_ids_by_uuid(&ids, &mut by_uuid).await;
        let uuid_capacity = by_uuid.capacity();
        assert!(uuid_capacity > 0);
        fill_ids_by_uuid(&ids, &mut by_uuid).await;
        assert!(by_uuid.capacity() >= uuid_capacity);
        assert_eq!(
            name_for_topic_id(&ids, Some(&by_uuid), [2; 16]),
            Some("payments")
        );
        assert_eq!(
            name_for_topic_id(&ids, Some(&by_uuid), [1; 16]),
            Some("orders")
        );
        assert_eq!(name_for_topic_id(&ids, Some(&by_uuid), [0; 16]), None);
        assert_eq!(
            name_for_topic_id(&ids, Some(&by_uuid), [9; 16]),
            Some("orders")
        );
        assert_eq!(name_for_topic_id(&one, None, [4; 16]), Some("orders"));
        assert_eq!(name_for_topic_id(&one, None, [1; 16]), None);
        let shared_id = vec![
            (Arc::clone(&orders), [7; 16]),
            (Arc::clone(&payments), [7; 16]),
        ];
        let mut shared = HashMap::new();
        fill_ids_by_uuid(&shared_id, &mut shared).await;
        assert_eq!(
            name_for_topic_id(&shared_id, Some(&shared), [7; 16]),
            Some("orders")
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn produce_ack_partition_sets_are_reused() {
        let orders = Arc::<str>::from("orders");
        let payments = Arc::<str>::from("payments");
        let sent = [4u8; 16];
        let ack = |partition| ProduceAck {
            topic: Bytes::new(),
            topic_id: sent,
            partition,
            error_code: 0,
            base_offset: 0,
            log_append_time_ms: -1,
            current_leader_id: -1,
            current_leader_epoch: -1,
        };
        sole_partition_acks(0, &sent, &[ack(0)]).unwrap();
        assert!(sole_partition_acks(0, &sent, &[ack(0), ack(0)]).is_err());
        assert!(sole_partition_acks(0, &sent, &[ack(1)]).is_err());

        let groups = vec![
            (Arc::clone(&orders), 0, Vec::new()),
            (Arc::clone(&orders), 1, Vec::new()),
            (Arc::clone(&payments), 0, Vec::new()),
        ];
        let mut requested = HashMap::new();
        fill_ack_topics(&groups, None, &mut requested).await;
        let orders_capacity = requested
            .get(orders.as_ref())
            .map(HashSet::capacity)
            .unwrap_or(0);
        assert!(orders_capacity > 0);
        let only_orders = vec![
            (Arc::clone(&orders), 0, Vec::new()),
            (Arc::clone(&orders), 1, Vec::new()),
        ];
        fill_ack_topics(&only_orders, Some(&orders), &mut requested).await;
        let parts = requested.get(orders.as_ref()).unwrap();
        assert!(parts.capacity() >= orders_capacity);
        assert!(parts.contains(&0) && parts.contains(&1));
        assert!(requested
            .get(payments.as_ref())
            .is_none_or(|parts| parts.is_empty()));
    }

    #[test]
    fn a_single_partition_ack_matches_without_the_topic_index() {
        let orders = Arc::<str>::from("orders");
        let ack = |partition| ProduceAck {
            topic: Bytes::from_static(b"orders"),
            topic_id: [0; 16],
            partition,
            error_code: 0,
            base_offset: 8,
            log_append_time_ms: -1,
            current_leader_id: -1,
            current_leader_epoch: -1,
        };
        let ids = HashMap::new();
        let matched = first_matching_ack(9, &[ack(4), ack(3)], &orders, 3, &[], &ids).unwrap();
        assert_eq!(matched, Some(1));
        let again = Arc::<str>::from("orders");
        assert!(Shared::same_tracked_topic(&orders, &again));
        assert!(!Arc::ptr_eq(&orders, &again));
        let missing = first_matching_ack(9, &[], &orders, 3, &[], &ids).unwrap();
        assert_eq!(missing, None);
        let bad = ProduceAck {
            topic: Bytes::from_static(b"\xff"),
            topic_id: [0; 16],
            partition: 3,
            error_code: 0,
            base_offset: 0,
            log_append_time_ms: -1,
            current_leader_id: -1,
            current_leader_epoch: -1,
        };
        assert!(first_matching_ack(9, &[bad], &orders, 3, &[], &ids).is_err());
    }

    #[test]
    fn compact_payload_preserves_bytes_and_reuses_an_exact_unique_allocation() {
        let original = Bytes::from(vec![b'v'; 64]);
        let pointer = original.as_ptr();
        let compact = compact_payload(original);
        assert_eq!(compact.as_ptr(), pointer);
        let actual: Vec<u8> = compact.into();
        assert_eq!(actual, vec![b'v'; 64]);
        assert_eq!(actual.capacity(), actual.len());
    }

    #[test]
    fn compact_payload_drops_hidden_prefix_and_excess_tail_capacity() {
        let large = Bytes::from(vec![b'v'; 4 * 1024 * 1024]);
        let tail = large.slice(large.len() - 64..);
        drop(large);
        let actual: Vec<u8> = compact_payload(tail).into();
        assert_eq!(actual, vec![b'v'; 64]);
        assert_eq!(actual.capacity(), 64);
        let mut excessive = Vec::with_capacity(4 * 1024 * 1024);
        excessive.extend_from_slice(b"small");
        let actual: Vec<u8> = compact_payload(Bytes::from(excessive)).into();
        assert_eq!(actual, b"small");
        assert_eq!(actual.capacity(), 5);
    }

    #[test]
    fn compact_record_bounds_header_string_and_vector_capacity_preserving_nulls() {
        let mut headers = Vec::with_capacity(4096);
        let mut key = String::with_capacity(4 * 1024 * 1024);
        key.push_str("世界");
        headers.push(RecordHeader { key, value: None });
        headers.push(RecordHeader::new("empty", Bytes::new()));
        let mut record = ProduceRecord::to("t").value(Bytes::new()).headers(headers);
        compact_record_backing(&mut record);
        assert!(record.key.is_none());
        assert_eq!(record.value, Some(Bytes::new()));
        assert_eq!(record.headers.capacity(), 2);
        assert_eq!(record.headers[0].key, "世界");
        assert_eq!(record.headers[0].key.capacity(), "世界".len());
        assert!(record.headers[0].value.is_none());
        assert_eq!(record.headers[1].value, Some(Bytes::new()));
    }

    #[test]
    fn broker_throttle_extends_without_zero_or_negative_unmute() {
        let throttle = BrokerThrottle::default();
        assert_eq!(throttle.remaining(), None);
        throttle.observe(10_000);
        let first = *throttle.until.lock();
        for millis in [0, -1, i32::MIN, 1] {
            throttle.observe(millis);
        }
        assert_eq!(*throttle.until.lock(), first);
        throttle.observe(i32::MAX);
        assert!(throttle.remaining().unwrap() > Duration::from_secs(24 * 86400));
        *throttle.until.lock() = Some(Instant::now());
        assert_eq!(throttle.remaining(), None);
        assert!(!throttle.active.load(Ordering::Acquire));
        assert_eq!(*throttle.until.lock(), None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ack_index_keeps_the_first_slot_and_drops_the_previous_response() {
        let topic = Arc::<str>::from("t");
        let groups = vec![
            (Arc::clone(&topic), 0, Vec::new()),
            (Arc::clone(&topic), 0, Vec::new()),
            (Arc::clone(&topic), 1, Vec::new()),
        ];
        let mut index = AckIndex::default();
        index.fill(&groups).await;
        assert_eq!(index.get("t", 0), Some(0));
        assert_eq!(index.get("t", 1), Some(2));
        let next = vec![(Arc::clone(&topic), 1, Vec::new())];
        index.fill(&next).await;
        assert_eq!(index.get("t", 1), Some(0));
        assert_eq!(index.get("t", 0), None);
        assert_eq!(index.topics.get("t").map(|parts| parts.len()), Some(1));
        assert!(Arc::ptr_eq(
            index
                .topics
                .get_key_value("t")
                .map(|(name, _)| name)
                .unwrap(),
            &topic
        ));
    }

    #[test]
    fn record_metadata_shares_the_produce_topic() {
        let rec = ProduceRecord::to("events");
        let md = record_metadata(&rec.topic, 1, 4, 2, &rec, -1, 5);
        assert!(Arc::ptr_eq(&md.topic, &rec.topic));
        assert_eq!(md.offset(), 6);
        assert_eq!(md.topic(), "events");
    }

    #[test]
    fn record_metadata_getters_match_java() {
        let md = RecordMetadata {
            topic: "events".into(),
            partition: 2,
            offset: 9,
            timestamp: 1_700_000_000_000,
            serialized_key_size: 3,
            serialized_value_size: 5,
        };
        assert_eq!(md.topic(), "events");
        assert_eq!(md.partition(), 2);
        assert_eq!(md.offset(), 9);
        assert!(md.has_offset());
        assert_eq!(md.timestamp(), 1_700_000_000_000);
        assert!(md.has_timestamp());
        assert_eq!(md.serialized_key_size(), 3);
        assert_eq!(md.serialized_value_size(), 5);
        assert_eq!(
            md.topic_partition(),
            crate::TopicPartition::new("events", 2)
        );
        assert_eq!(md.to_string(), "events-2@9");
        assert_eq!(RecordMetadata::UNKNOWN_PARTITION, -1);
        assert_eq!(RecordMetadata::INVALID_OFFSET, -1);
        assert_eq!(
            RecordMetadata::INVALID_OFFSET,
            crate::protocol::api::ProducePartitionResponse::INVALID_OFFSET
        );
        let acks0 = RecordMetadata {
            topic: "events".into(),
            partition: 0,
            offset: RecordMetadata::INVALID_OFFSET,
            timestamp: RecordBatch::NO_TIMESTAMP,
            serialized_key_size: -1,
            serialized_value_size: -1,
        };
        assert!(!acks0.has_offset());
        assert!(!acks0.has_timestamp());
        assert_eq!(acks0.to_string(), "events-0@-1");
        assert_eq!(
            ProduceRecord::to("t").to_string(),
            "ProducerRecord(topic=t, partition=null, headers=RecordHeaders(headers = [], isReadOnly = false), key=null, value=null, timestamp=null)"
        );
    }

    #[test]
    fn record_metadata_constructor_matches_java() {
        let tp = crate::TopicPartition::new("events", 2);
        let md = RecordMetadata::new(&tp, 10, 3, 1_700_000_000_000, 3, 5);
        assert_eq!(md.topic(), "events");
        assert_eq!(md.partition(), 2);
        assert_eq!(md.offset(), 13);
        assert!(md.has_offset());
        assert_eq!(md.timestamp(), 1_700_000_000_000);
        assert_eq!(md.serialized_key_size(), 3);
        assert_eq!(md.serialized_value_size(), 5);
        assert_eq!(md.to_string(), "events-2@13");

        let first = RecordMetadata::new(&tp, 10, 0, 1, -1, 4);
        assert_eq!(first.offset(), 10);
        assert_eq!(first.serialized_key_size(), -1);

        let unknown = RecordMetadata::new(
            &tp,
            RecordMetadata::INVALID_OFFSET,
            7,
            RecordBatch::NO_TIMESTAMP,
            -1,
            -1,
        );
        assert_eq!(unknown.offset(), RecordMetadata::INVALID_OFFSET);
        assert!(!unknown.has_offset());
        assert!(!unknown.has_timestamp());
        assert_eq!(unknown.to_string(), "events-2@-1");

        let subtracted = RecordMetadata::new(&tp, 10, -1, 0, 0, 0);
        assert_eq!(subtracted.offset(), 9);

        let zero_base = RecordMetadata::new(&tp, 0, 4, 0, 0, 0);
        assert_eq!(zero_base.offset(), 4);
    }

    #[test]
    fn produce_record_constructor_checks_match_java() {
        let part = reject_java_producer_record(&ProduceRecord::to("t").partition(-1))
            .unwrap_err()
            .to_string();
        assert!(
            part.contains(
                "Invalid partition: -1. Partition number should always be non-negative or null."
            ),
            "{part}"
        );
        let ts = reject_java_producer_record(&ProduceRecord::to("t").timestamp(-1))
            .unwrap_err()
            .to_string();
        assert!(
            ts.contains("Invalid timestamp: -1. Timestamp should always be non-negative or null."),
            "{ts}"
        );
        reject_java_producer_record(&ProduceRecord::to("t").partition(0).timestamp(0)).unwrap();
        reject_java_producer_record(&ProduceRecord::to("t")).unwrap();
        let empty = reject_java_producer_record(&ProduceRecord::to(""))
            .unwrap_err()
            .to_string();
        assert!(
            empty.contains("Topic name is invalid: the empty string is not allowed"),
            "{empty}"
        );
    }

    #[test]
    fn send_offsets_group_metadata_checks_match_java() {
        let bad = crate::ConsumerGroupMetadata {
            group_id: "g".into(),
            generation_id: 1,
            member_id: crate::ConsumerGroupMetadata::UNKNOWN_MEMBER_ID.into(),
            group_instance_id: None,
        };
        let err = reject_java_group_metadata(&bad).unwrap_err().to_string();
        assert!(
            err.contains(
                "Passed in group metadata GroupMetadata(groupId = g, generationId = 1, memberId = , groupInstanceId = ) has generationId > 0 but the member.id is unknown"
            ),
            "{err}"
        );
        reject_java_group_metadata(&crate::ConsumerGroupMetadata::new("g")).unwrap();
        reject_java_group_metadata(&crate::ConsumerGroupMetadata {
            group_id: "g".into(),
            generation_id: 1,
            member_id: "m".into(),
            group_instance_id: None,
        })
        .unwrap();
        reject_java_group_metadata(&crate::ConsumerGroupMetadata {
            group_id: "g".into(),
            generation_id: 0,
            member_id: crate::ConsumerGroupMetadata::UNKNOWN_MEMBER_ID.into(),
            group_instance_id: None,
        })
        .unwrap();
    }

    #[test]
    fn transactional_methods_without_transactional_id_match_java() {
        let err = reject_java_no_transaction_manager().to_string();
        assert!(
            err.contains(
                "Cannot use transactional methods without enabling transactions by setting the transactional.id configuration property"
            ),
            "{err}"
        );
    }
}

#[cfg(test)]
mod rediscover_stop_tests {
    use super::{
        discover_typed_coord, rediscover_producer_coordinator, RediscoverProducer, WorkerAdmission,
        WorkerLease,
    };
    use crate::protocol::group::COORDINATOR_TRANSACTION;
    use crate::ProducerConfig;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    #[tokio::test(flavor = "current_thread")]
    async fn failed_lookup_finishes_the_speculative_transaction_dial() {
        use tokio::io::AsyncReadExt;

        let lookup = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let lookup_addr = lookup.local_addr().unwrap().to_string();
        let lookup_peer = tokio::spawn(async move {
            let (mut sock, _) = lookup.accept().await.unwrap();
            let mut buf = [0u8; 64];
            loop {
                match sock.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow = listener.local_addr().unwrap().to_string();
        let dropped = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&dropped);
        let peer = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 64];
            loop {
                match sock.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => continue,
                }
            }
            flag.store(true, Ordering::SeqCst);
        });
        let mut cfg = ProducerConfig::bootstrap([lookup_addr]);
        cfg.request_timeout = Duration::from_millis(200);
        cfg.connect_timeout = Duration::from_millis(200);
        let addresses = HashMap::new();
        let known = RediscoverProducer {
            previous: &slow,
            previous_keys: &[],
            bootstrap_keys: &[],
            known_by_addr: &addresses,
        };
        let result = rediscover_producer_coordinator(
            &cfg,
            "txn",
            COORDINATOR_TRANSACTION,
            1,
            known,
            Instant::now() + Duration::from_millis(200),
        )
        .await;
        assert!(result.is_err(), "the stalled lookup should fail");
        assert!(
            dropped.load(Ordering::SeqCst),
            "lookup left the speculative transaction dial blocked in a broker read"
        );
        peer.abort();
        lookup_peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn transaction_discovery_timeout_closes_the_bootstrap_socket() {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let open_flag = Arc::clone(&open);
        let peer = tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let _started = open_flag.fetch_add(1, Ordering::SeqCst);
                let open_flag = Arc::clone(&open_flag);
                let _reader = tokio::spawn(async move {
                    let mut buf = [0u8; 64];
                    loop {
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => continue,
                        }
                    }
                    let _left = open_flag.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });
        let mut cfg = ProducerConfig::bootstrap([addr]);
        cfg.request_timeout = Duration::from_millis(200);
        cfg.connect_timeout = Duration::from_millis(200);
        let result = discover_typed_coord(
            &cfg,
            "txn",
            COORDINATOR_TRANSACTION,
            1,
            Instant::now() + Duration::from_millis(200),
            None,
        )
        .await;
        assert!(result.is_err(), "transaction discovery should time out");
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "discovery left the bootstrap socket blocked in a broker read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn startup_timeout_finishes_the_bootstrap_dial() {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let open_flag = Arc::clone(&open);
        let peer = tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let _started = open_flag.fetch_add(1, Ordering::SeqCst);
                let open_flag = Arc::clone(&open_flag);
                let _reader = tokio::spawn(async move {
                    let mut buf = [0u8; 64];
                    loop {
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => continue,
                        }
                    }
                    let _left = open_flag.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });
        let mut cfg = ProducerConfig::bootstrap([addr]);
        cfg.request_timeout = Duration::from_millis(200);
        cfg.connect_timeout = Duration::from_millis(200);
        let result = crate::Producer::new(cfg).await;
        assert!(result.is_err(), "startup should time out");
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "startup left the bootstrap dial blocked in a broker read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_closed_producer_lets_the_produce_socket_leave() {
        use super::{
            spawn_slot_worker, Cluster, FastRoutes, Shared, StickyRecordBudget, StickyState,
        };
        use crate::net::BrokerConn;
        use crate::protocol::api::{
            encode_api_versions_response, ApiVersion, ApiVersionsResponse, MetadataResponse,
        };
        use crate::protocol::api_keys::{METADATA, PRODUCE};
        use crate::protocol::records::RecordBatch;
        use parking_lot::Mutex as SlotMutex;
        use std::collections::HashSet;
        use std::sync::atomic::{
            AtomicBool, AtomicI16, AtomicI64, AtomicU64, AtomicUsize, Ordering,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::sync::{mpsc, Mutex, Notify};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::new(AtomicUsize::new(0));
        let slot: Arc<SlotMutex<Option<Arc<Shared>>>> = Arc::new(SlotMutex::new(None));
        let flag = Arc::clone(&open);
        let accepted_flag = Arc::clone(&accepted);
        let peer_slot = Arc::clone(&slot);
        let peer = tokio::spawn(async move {
            let mut first = true;
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let _accepted = accepted_flag.fetch_add(1, Ordering::SeqCst);
                if first {
                    first = false;
                    let _held = tokio::spawn(async move {
                        let mut buf = [0u8; 8];
                        loop {
                            match socket.read(&mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => continue,
                            }
                        }
                    });
                    continue;
                }
                let flag = Arc::clone(&flag);
                let peer_slot = Arc::clone(&peer_slot);
                let _started = flag.fetch_add(1, Ordering::SeqCst);
                let _reader = tokio::spawn(async move {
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
                                        api_keys: vec![
                                            ApiVersion {
                                                api_key: METADATA,
                                                min_version: 0,
                                                max_version: 0,
                                            },
                                            ApiVersion {
                                                api_key: PRODUCE,
                                                min_version: 3,
                                                max_version: 12,
                                            },
                                        ],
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
                    if let Some(shared) = peer_slot.lock().clone() {
                        shared.closed.store(true, Ordering::SeqCst);
                    }
                    let mut buf = [0u8; 8];
                    loop {
                        match socket.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => continue,
                        }
                    }
                    let _left = flag.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });
        let meta = BrokerConn::connect(&addr, "closed-produce", Duration::from_secs(2))
            .await
            .unwrap();
        while accepted.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let cfg = ProducerConfig::bootstrap([addr.clone()]);
        let (meta_tx, _meta_rx) = mpsc::channel(1);
        let (connect_tx, _connect_rx) = mpsc::channel(1);
        let (retry_tx, _retry_rx) = mpsc::channel(1);
        let sticky_policy = cfg.partitioner.arc().unkeyed_batching_policy();
        let shared = Arc::new(Shared {
            cfg: cfg.clone(),
            cluster: parking_lot::Mutex::new(Cluster::default()),
            meta: Mutex::new(meta),
            txn: Mutex::new(None),
            metadata_version: AtomicI16::new(0),
            api_keys: Vec::new(),
            produce_keys: parking_lot::Mutex::new(HashMap::new()),
            metadata_image: parking_lot::Mutex::new(MetadataResponse::blank()),
            transaction_v2: false,
            add_partitions_version: 0,
            add_offsets_version: 0,
            end_txn_version: 0,
            txn_offset_version: 0,
            find_coord_version: None,
            init_producer_id_version: 0,
            telemetry_version: AtomicI16::new(-1),
            client_instance_id: parking_lot::Mutex::new(None),
            partitioner: cfg.partitioner.arc(),
            sticky: sticky_policy.map(|policy| {
                parking_lot::Mutex::new(StickyState::new(
                    policy,
                    cfg.produce_batch_bytes(),
                    cfg.batch_records,
                ))
            }),
            sticky_records: sticky_policy
                .map(|policy| Arc::new(StickyRecordBudget::new(policy.max_pending_records))),
            producer_id: AtomicI64::new(RecordBatch::NO_PRODUCER_ID),
            producer_epoch: AtomicI16::new(RecordBatch::NO_PRODUCER_EPOCH),
            epoch_gen: AtomicU64::new(0),
            epoch_bump_required: AtomicBool::new(false),
            txn_error_state: AtomicU64::new(0),
            txn_error: parking_lot::Mutex::new(None),
            seqs: parking_lot::Mutex::new(HashMap::new()),
            cache_nudge: Notify::new(),
            buffer_nudge: Notify::new(),
            meta_tx,
            connect_tx,
            retry_tx,
            retry_admission: WorkerAdmission::new(),
            meta_task: parking_lot::Mutex::new(None),
            connect_task: parking_lot::Mutex::new(None),
            retry_task: parking_lot::Mutex::new(None),
            last_meta_err: parking_lot::Mutex::new(None),
            meta_err_set: AtomicBool::new(false),
            nodes: parking_lot::Mutex::new(HashMap::new()),
            broker_throttles: parking_lot::Mutex::new(HashMap::new()),
            throttle_metrics: crate::metrics::ThrottleTracker::default(),
            reconnect_fails: parking_lot::Mutex::new(HashMap::new()),
            reconnect_busy: parking_lot::Mutex::new(HashSet::new()),
            reconnect_tasks: parking_lot::Mutex::new(Vec::new()),
            live_workers: AtomicUsize::new(0),
            live_metadata_refreshes: AtomicUsize::new(0),
            metadata_refreshes: parking_lot::Mutex::new(Vec::new()),
            retries_out: AtomicUsize::new(0),
            in_txn: AtomicBool::new(false),
            txn_partitions: parking_lot::Mutex::new(HashMap::new()),
            txn_added: parking_lot::Mutex::new(HashMap::new()),
            fast: parking_lot::RwLock::new(FastRoutes::default()),
            m_queued: AtomicU64::new(0),
            m_acked: AtomicU64::new(0),
            m_errors: AtomicU64::new(0),
            m_bytes: AtomicU64::new(0),
            buffered_bytes: AtomicU64::new(0),
            closed: Arc::new(AtomicBool::new(false)),
            ack_latency: crate::metrics::LatencyTracker::new(),
            interceptors: cfg.interceptors.clone(),
            topics: parking_lot::Mutex::new(HashMap::new()),
            pre_send_fault: parking_lot::Mutex::new(None),
        });
        *slot.lock() = Some(Arc::clone(&shared));
        let opened = spawn_slot_worker(&shared, 1, &addr, 8).await;
        assert!(
            matches!(opened, Err(crate::Error::Closed)),
            "the dial should stop because the producer is closed"
        );
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "a closed producer left the produce socket blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_unusable_produce_replacement_lets_the_broker_leave() {
        use super::{test_shared, AckIndex, BrokerThrottle, ProduceGroupScratch, Worker};
        use crate::net::BrokerConn;
        use crate::protocol::api::{encode_api_versions_response, ApiVersionsResponse};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let open = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&open);
        let accepted_flag = Arc::clone(&accepted);
        let peer = tokio::spawn(async move {
            let mut seen = 0usize;
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let _accepted = accepted_flag.fetch_add(1, Ordering::SeqCst);
                seen += 1;
                if seen < 3 {
                    let _held = tokio::spawn(async move {
                        let mut buf = [0u8; 8];
                        loop {
                            match socket.read(&mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => continue,
                            }
                        }
                    });
                    continue;
                }
                let flag = Arc::clone(&flag);
                let _started = flag.fetch_add(1, Ordering::SeqCst);
                let _reader = tokio::spawn(async move {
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
                    let _left = flag.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });
        let meta = BrokerConn::connect(&addr, "replace-meta", Duration::from_secs(2))
            .await
            .unwrap();
        let conn = BrokerConn::connect(&addr, "replace-produce", Duration::from_secs(2))
            .await
            .unwrap();
        while accepted.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
        let cfg =
            ProducerConfig::bootstrap([addr.clone()]).connections_max_idle(Duration::from_nanos(1));
        let shared = test_shared(cfg, meta);
        let (_data_tx, data_rx) = tokio::sync::mpsc::channel(1);
        let (_ctrl_tx, ctrl_rx) = tokio::sync::mpsc::channel(1);
        let mut worker = Worker {
            id: Arc::new(()),
            admission: Arc::new(WorkerAdmission::new()),
            node_id: 1,
            throttle: Arc::new(BrokerThrottle {
                active: AtomicBool::new(false),
                until: parking_lot::Mutex::new(None),
            }),
            conn,
            data: data_rx,
            ctrl: ctrl_rx,
            shared: Arc::clone(&shared),
            write_buf: bytes::BytesMut::new(),
            pending: Vec::new(),
            spare_batch: Vec::new(),
            pending_estimate: 0,
            earliest_deadline: None,
            in_flight: std::collections::VecDeque::new(),
            fail: None,
            compress_scratch: crate::protocol::records::CompressScratch::default(),
            group_scratch: ProduceGroupScratch::default(),
            ack_index: AckIndex::default(),
            ack_slots: Vec::new(),
            spare_acks: Vec::new(),
            ack_requested: HashMap::new(),
            ack_seen: HashMap::new(),
            ack_tracker: None,
            _live: WorkerLease::register(&shared),
        };
        worker.reconnect_if_idle().await;
        assert_eq!(
            accepted.load(Ordering::SeqCst),
            3,
            "an unusable produce replacement was never dialed"
        );
        assert!(
            worker.conn.produce_version() < 0,
            "the unusable socket should not replace the worker"
        );
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "an unusable produce replacement left the broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stopping_a_finished_produce_handshake_lets_the_broker_leave() {
        use super::Producer;
        use crate::net::BrokerConn;
        use crate::protocol::api::ApiVersionsResponse;
        use std::sync::atomic::{AtomicUsize, Ordering};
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
        let conn = BrokerConn::connect(&addr, "produce-handshake", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let versions = ApiVersionsResponse {
            error_code: 0,
            api_keys: Vec::new(),
            throttle_time_ms: 0,
            supported_features: Vec::new(),
            finalized_features_epoch: None,
            finalized_features: Vec::new(),
            zk_migration_ready: false,
        };
        let mut set = tokio::task::JoinSet::new();
        let _ = set.spawn(async move { (0usize, Ok((conn, versions))) });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        Producer::finish_aborted_coord_handshakes(set).await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "stopping a finished produce handshake left the broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stopping_a_finished_worker_lets_the_broker_leave() {
        use super::{Ctrl, Pending, Producer, WorkerHandle};
        use crate::net::BrokerConn;
        use std::sync::atomic::{AtomicUsize, Ordering};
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
        let conn = BrokerConn::connect(&addr, "worker-hold", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let worker = tokio::spawn(async move {
            let _hold = conn;
            std::future::pending::<()>().await;
        });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let (data, _data_rx) = tokio::sync::mpsc::channel::<Pending>(1);
        let (ctrl, _ctrl_rx) = tokio::sync::mpsc::channel::<Ctrl>(1);
        let handle = WorkerHandle::new(
            Arc::new(()),
            Arc::new(WorkerAdmission::new()),
            data,
            ctrl,
            Arc::new(worker),
        );
        let mut set = tokio::task::JoinSet::new();
        let _ = set.spawn(async move { handle });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        Producer::finish_aborted_handshakes(set).await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "stopping a finished worker left the broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn waiting_for_a_stopped_worker_lets_the_broker_leave() {
        use super::abort_and_wait;
        use crate::net::BrokerConn;
        use std::sync::atomic::{AtomicUsize, Ordering};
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
        let conn = BrokerConn::connect(&addr, "wait-worker", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let task = tokio::spawn(async move {
            let _hold = conn;
            std::future::pending::<()>().await;
        });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        abort_and_wait(std::iter::once(&task), None).await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "waiting for a stopped worker left the broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_aborted_produce_handshake_lets_the_broker_leave() {
        use crate::net::BrokerConn;
        use crate::protocol::api::ApiVersionsResponse;
        use std::sync::atomic::{AtomicUsize, Ordering};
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
        let conn = BrokerConn::connect(&addr, "abort-handshake", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let mut inflight = tokio::task::JoinSet::new();
        let _spawned = inflight.spawn(async move {
            let _hold = conn;
            std::future::pending::<crate::Result<(BrokerConn, ApiVersionsResponse)>>().await
        });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        super::Producer::finish_aborted_bootstrap_handshakes(inflight).await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "an aborted produce handshake left the broker blocked in a read"
        );
        peer.abort();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_aborted_coordinator_handshake_lets_the_broker_leave() {
        use super::ProducerHandshake;
        use crate::net::BrokerConn;
        use std::sync::atomic::{AtomicUsize, Ordering};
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
        let conn = BrokerConn::connect(&addr, "abort-coord", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let mut inflight = tokio::task::JoinSet::new();
        let _spawned = inflight.spawn(async move {
            let _hold = conn;
            std::future::pending::<(usize, crate::Result<ProducerHandshake>)>().await
        });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        super::Producer::finish_aborted_coord_handshakes(inflight).await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "an aborted coordinator handshake left the broker blocked in a read"
        );
        peer.abort();
    }

    struct MetadataRefreshExit(Arc<super::Shared>);

    impl Drop for MetadataRefreshExit {
        fn drop(&mut self) {
            let _left = self
                .0
                .live_metadata_refreshes
                .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stopping_a_metadata_refresh_lets_the_broker_leave() {
        use super::{test_shared, Inner, Producer};
        use crate::net::BrokerConn;
        use std::sync::atomic::{AtomicUsize, Ordering};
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
        let conn = BrokerConn::connect(&addr, "meta-refresh", Duration::from_secs(2))
            .await
            .unwrap();
        while open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let shared = test_shared(ProducerConfig::default(), conn);
        let (ready_tx, ready_rx) = tokio::sync::watch::channel(false);
        let shared_task = Arc::clone(&shared);
        let task = tokio::spawn(async move {
            let _started = shared_task
                .live_metadata_refreshes
                .fetch_add(1, Ordering::SeqCst);
            let _exit = MetadataRefreshExit(Arc::clone(&shared_task));
            let mut guard = shared_task.meta.lock().await;
            ready_tx.send(true).unwrap_or(());
            let _unused_result = guard
                .roundtrip(0, 0, |_| Ok(()), Duration::from_secs(5))
                .await;
        });
        shared.metadata_refreshes.lock().push(task.abort_handle());
        while !*ready_rx.borrow() {
            tokio::task::yield_now().await;
        }
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let producer = Producer {
            inner: Arc::new(Inner { shared }),
        };
        producer.finish_metadata_refreshes(None).await;
        assert_eq!(
            open.load(Ordering::SeqCst),
            0,
            "stopping a metadata refresh left the broker blocked in a read"
        );
        drop(producer);
        peer.abort();
    }
}

#[cfg(test)]
#[path = "producer/txn_error_state_controls.rs"]
mod txn_error_state_controls;
