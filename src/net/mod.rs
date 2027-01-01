//! TCP and TLS broker connections.

mod address;
mod close;
mod connect;
mod correlation;
mod deadline;
mod frame;
mod idle;
mod link;
mod pipeline;
mod read;
mod request;
mod session;
#[cfg(test)]
mod test_io;
#[cfg(test)]
mod tests;
mod tls;
mod transport;
mod write;

use bytes::BytesMut;
use link::Link;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub use address::{
    format_address, get_host, get_port, parse_and_validate_addresses, valid_host_pattern,
};
pub use correlation::{
    check_parse_response_correlation, is_reserved_correlation_id, next_correlation_id,
    next_sasl_correlation_id, MAX_RESERVED_CORRELATION_ID, MIN_RESERVED_CORRELATION_ID,
};
pub use deadline::Deadline;
pub(crate) use deadline::{deadline_after, settle_closed_socket, time_left};
pub use pipeline::{BrokerPipeline, PipelineState, PipelineStatus};
pub(crate) use tls::wrap_tls;
pub use tls::{install_crypto_provider, TlsConfig};

/// Max Kafka response frame (100 MiB). Larger is treated as a protocol error.
pub const MAX_FRAME: i32 = 100 * 1024 * 1024;

/// One TCP or TLS connection to a Kafka broker.
pub struct BrokerConn {
    /// The socket, shared with the idle watch.
    link: Arc<Link>,
    /// Stops the idle watch when this connection is dropped.
    idle_watch: tokio::task::AbortHandle,
    read_buf: BytesMut,
    write_buf: BytesMut,
    next_correlation: i32,
    sasl_correlation: i32,
    client_id: String,
    addr: String,
    last_io: Instant,
    /// Admin-only. Producer and consumer sockets leave this `None` so
    /// [`Self::send`] plus [`Self::read_response`] is not double-counted.
    stats: Option<Arc<crate::metrics::AdminTracker>>,

    // API versions negotiated on this socket. `-1` means not negotiated yet.
    pub(crate) produce_version: i16,
    pub(crate) fetch_version: i16,
    pub(crate) heartbeat_version: i16,
    pub(crate) sync_group_version: i16,
    pub(crate) leave_group_version: i16,
    pub(crate) consumer_group_heartbeat_version: i16,
    pub(crate) share_group_heartbeat_version: i16,
    pub(crate) sasl_handshake_version: i16,
    pub(crate) sasl_authenticate_version: i16,
    pub(crate) find_coordinator_version: i16,
    // For these three, version 0 is never used, so `0` means not negotiated.
    pub(crate) offset_commit_version: i16,
    pub(crate) offset_fetch_version: i16,
    pub(crate) join_group_version: i16,
    /// Range the broker advertised for OffsetCommit.
    pub(crate) offset_commit_range: Option<(i16, i16)>,
    /// Range the broker advertised for OffsetFetch.
    pub(crate) offset_fetch_range: Option<(i16, i16)>,

    /// Broker session lifetime in milliseconds, if negotiated via SaslAuthenticate v1+ (KIP-368).
    pub(crate) session_lifetime_ms: Option<i64>,
    /// Instant when SASL authentication completed.
    pub(crate) authenticated_at: Option<Instant>,
    /// Absolute instant when the broker SASL session expires (`authenticated_at + session_lifetime_ms`).
    pub(crate) sasl_session_expires_at: Option<Instant>,
    /// Instant at which proactive reauthentication should start (85% of session lifetime).
    pub(crate) reauth_at: Option<Instant>,
    /// In-flight application request count on this connection.
    pub(crate) in_flight: usize,
}

impl Drop for BrokerConn {
    fn drop(&mut self) {
        // A watch that still has to drop the socket keeps running until the
        // task holding the stream lets go.
        if !self.link.is_retiring() {
            self.idle_watch.abort();
        }
    }
}

impl BrokerConn {
    /// Kafka `client.id` on this connection.
    #[must_use]
    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Negotiated Produce version on this broker connection (`-1` unset).
    #[must_use]
    pub fn produce_version(&self) -> i16 {
        self.produce_version
    }

    /// Set negotiated Produce version on this broker connection.
    pub fn set_produce_version(&mut self, version: i16) {
        self.produce_version = version;
    }

    /// Negotiated Fetch version on this broker connection (`-1` unset).
    #[must_use]
    pub fn fetch_version(&self) -> i16 {
        self.fetch_version
    }

    /// Set negotiated Fetch version on this broker connection.
    pub fn set_fetch_version(&mut self, version: i16) {
        self.fetch_version = version;
    }

    /// Next request correlation id.
    ///
    /// Java `NetworkClient.nextCorrelationId` ([`next_correlation_id`]).
    pub fn next_correlation(&mut self) -> i32 {
        next_correlation_id(&mut self.next_correlation)
    }

    /// Next SASL request correlation id.
    ///
    /// Java `SaslClientAuthenticator.nextCorrelationId`
    /// ([`next_sasl_correlation_id`]). Handshake and authenticate use this
    /// reserved range so a delayed SASL response cannot be parsed as a
    /// Kafka response.
    pub fn next_sasl_correlation(&mut self) -> i32 {
        next_sasl_correlation_id(&mut self.sasl_correlation)
    }

    /// Convert this connection into a pipelined connection manager.
    #[must_use]
    pub fn into_pipeline(self) -> BrokerPipeline {
        BrokerPipeline::new(self)
    }

    /// Convert this connection into a pipelined connection manager with custom max in-flight.
    #[must_use]
    pub fn into_pipeline_with_max_in_flight(self, max_in_flight: usize) -> BrokerPipeline {
        BrokerPipeline::with_max_in_flight(self, max_in_flight)
    }

    /// Broker `host:port` used to open this connection.
    #[must_use]
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Kafka `connections.max.idle.ms`. Zero never expires.
    #[must_use]
    pub fn idle_expired(&self, max_idle: Duration) -> bool {
        self.is_closed() || crate::config::connection_idle_expired(self.last_io.elapsed(), max_idle)
    }

    fn touch(&mut self) {
        self.last_io = Instant::now();
    }

    /// Count this socket's [`Self::roundtrip`] on an Admin tracker.
    pub(crate) fn set_stats(&mut self, stats: Arc<crate::metrics::AdminTracker>) {
        self.stats = Some(stats);
    }
}
