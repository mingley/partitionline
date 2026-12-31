//! Metadata quorum: describe it, add a voter, remove a voter.

use super::uuid::Uuid;
use super::Admin;
use crate::error::{self, Error, Result};
use crate::protocol::admin::{
    encode_describe_quorum_request, AddRaftVoterResponse, DescribeQuorumNode,
    DescribeQuorumReplicaState, DescribeQuorumRequest, DescribeQuorumTopic, RaftVoterEndpoint,
    RemoveRaftVoterResponse,
};
use std::time::{Duration, Instant};

/// Metadata quorum state returned by [`Admin::describe_quorum`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuorumInfo {
    /// Current leader id, or -1 when unknown.
    pub leader_id: i32,
    /// Current leader epoch.
    pub leader_epoch: i32,
    /// Committed metadata high watermark.
    pub high_watermark: i64,
    /// Voting replicas; unknown timestamps are -1, absent directory IDs zero.
    pub voters: Vec<DescribeQuorumReplicaState>,
    /// Observers, using the same unknown sentinels as voters.
    pub observers: Vec<DescribeQuorumReplicaState>,
    /// Controller node listeners (v2+); empty on older peers.
    pub nodes: Vec<DescribeQuorumNode>,
}

/// Expected cluster, acknowledgement policy, and total deadline for
/// [`Admin::add_raft_voter`].
///
/// [`Default`] sets `ack_when_committed` to true. That matches the Apache
/// schema default and is the only mode Java's public `AddRaftVoterOptions`
/// exposes (cluster id only). `false` is a Rust extension.
#[derive(Debug, Clone)]
pub struct AddRaftVoterOptions {
    /// Optional expected cluster identity, checked by the controller.
    pub cluster_id: Option<String>,
    /// Total deadline including discovery, authentication and retries.
    /// `None` uses [`AdminConfig::request_timeout`](crate::admin::AdminConfig::request_timeout).
    pub timeout: Option<Duration>,
    /// When true, ask the controller to respond after the new voter set is
    /// committed. When false, require AddRaftVoter v1 and treat success as a
    /// local append, not a committed or voting membership.
    pub ack_when_committed: bool,
}

impl Default for AddRaftVoterOptions {
    fn default() -> Self {
        Self {
            cluster_id: None,
            timeout: None,
            ack_when_committed: true,
        }
    }
}

/// Expected cluster and local total deadline for [`Admin::remove_raft_voter`].
#[derive(Debug, Clone, Default)]
pub struct RemoveRaftVoterOptions {
    /// Optional expected cluster identity, checked by the controller.
    pub cluster_id: Option<String>,
    /// Local total deadline, including discovery, authentication and retries.
    /// `None` uses [`AdminConfig::request_timeout`](crate::admin::AdminConfig::request_timeout). No TimeoutMs is sent.
    pub timeout: Option<Duration>,
}

impl Admin {
    /// Add a metadata-quorum voter (KIP-853), using AddRaftVoter v0 or v1.
    ///
    /// Broker-bootstrap clients send through a broker, which forwards to the
    /// active controller, matching pinned Java 4.1. Controller bootstrap is not
    /// supported. Requires a nonnegative voter ID, a nonreserved directory UUID
    /// and at least one valid endpoint with unique listener names. These checks
    /// run before I/O. The controller determines membership and feature support.
    ///
    /// The default [`AddRaftVoterOptions::ack_when_committed`] is true: negotiate
    /// the highest of v0 and v1, and a successful response is
    /// [`RaftVoterAcknowledgement::Committed`](crate::admin::RaftVoterAcknowledgement::Committed). v0 has no other mode. Kafka 4.1
    /// advertises only v0, so that fallback is the schema default, not a
    /// separately measured 4.1 Raft commit. Explicit `false` is not a Java
    /// public option. It requires v1 and is rejected with
    /// [`Error::Unsupported`] before any AddRaftVoter frame when the broker's
    /// maximum is below 1. A successful false result is
    /// [`RaftVoterAcknowledgement::LocalAppend`](crate::admin::RaftVoterAcknowledgement::LocalAppend): the leader wrote the change
    /// locally. That is not a committed or voting membership.
    ///
    /// Only NOT_CONTROLLER and transport failures are retried within one total
    /// deadline. Other broker errors preserve their code/message, including
    /// duplicate voter and server-side timeout, and are not returned as a
    /// successful acknowledgement. A lost response can leave the membership
    /// outcome ambiguous; inspect the quorum before another change. Success
    /// retains the broker's throttle time in the typed response.
    pub async fn add_raft_voter(
        &mut self,
        voter_id: i32,
        voter_directory_id: Uuid,
        endpoints: Vec<RaftVoterEndpoint>,
        options: AddRaftVoterOptions,
    ) -> Result<AddRaftVoterResponse> {
        if voter_id < 0 || Uuid::RESERVED.contains(&voter_directory_id) {
            return Err(Error::protocol(
                "voter ID must be nonnegative and directory UUID nonreserved",
            ));
        }
        if endpoints.is_empty() {
            return Err(Error::protocol("at least one voter endpoint is required"));
        }
        let mut names = std::collections::HashSet::with_capacity(endpoints.len());
        for endpoint in &endpoints {
            endpoint.validate()?;
            if !names.insert(&endpoint.listener) {
                return Err(Error::protocol("duplicate voter listener name"));
            }
        }
        if options.cluster_id.as_ref().is_some_and(String::is_empty) {
            return Err(Error::protocol("expected cluster ID must not be empty"));
        }
        let timeout = options.timeout.unwrap_or(self.cfg.request_timeout);
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::protocol("quorum timeout exceeds clock range"))?;
        let request = crate::protocol::admin::AddRaftVoterRequest {
            cluster_id: options.cluster_id,
            timeout_ms: 0,
            voter_id,
            voter_directory_id: voter_directory_id.to_bytes(),
            listeners: endpoints,
            ack_when_committed: options.ack_when_committed,
        };
        self.add_raft_voter_until(request, deadline).await
    }

    async fn add_raft_voter_until(
        &mut self,
        mut request: crate::protocol::admin::AddRaftVoterRequest,
        deadline: Instant,
    ) -> Result<AddRaftVoterResponse> {
        let mut attempt = 0;
        let mut reconnect = false;
        let mut refresh = false;
        loop {
            let result = async {
                if reconnect {
                    let addr = self.conn.addr().to_owned();
                    let opened = self.open_node_conn_until(&addr, deadline).await?;
                    self.adopt_bootstrap(opened).await?;
                    reconnect = false;
                }
                self.ensure_bootstrap(deadline).await?;
                let (want_min, want_max) = if request.ack_when_committed {
                    (0, 1)
                } else {
                    (1, 1)
                };
                let version = self
                    .negotiated(
                        crate::protocol::api_keys::ADD_RAFT_VOTER,
                        want_min,
                        want_max,
                    )
                    .ok_or_else(|| {
                        if request.ack_when_committed {
                            Error::Unsupported(
                                "broker does not support AddRaftVoter v0 or v1".into(),
                            )
                        } else {
                            Error::Unsupported(
                                "AddRaftVoter local-append acknowledgement requires v1".into(),
                            )
                        }
                    })?;
                if refresh {
                    self.refresh_broker_directory(deadline).await?;
                    refresh = false;
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(Error::Timeout);
                }
                request.timeout_ms = i32::try_from(remaining.as_millis())
                    .unwrap_or(i32::MAX)
                    .max(1);
                let mut body = self
                    .conn
                    .roundtrip(
                        crate::protocol::api_keys::ADD_RAFT_VOTER,
                        version,
                        |buf| {
                            crate::protocol::admin::encode_add_raft_voter_request(
                                buf, version, &request,
                            )
                        },
                        remaining,
                    )
                    .await?;
                let mut response =
                    crate::protocol::admin::decode_add_raft_voter_response(&mut body, version)?;
                if !body.is_empty() {
                    return Err(Error::protocol("trailing AddRaftVoter response bytes"));
                }
                if response.error_code != 0 {
                    return Err(Error::broker(
                        response.error_code,
                        response
                            .error_message
                            .unwrap_or_else(|| "AddRaftVoter".into()),
                    ));
                }
                if !request.ack_when_committed {
                    response.acknowledgement =
                        crate::protocol::admin::RaftVoterAcknowledgement::LocalAppend;
                }
                Ok(response)
            }
            .await;
            match result {
                Err(err)
                    if err.broker_code() == Some(error::NOT_CONTROLLER)
                        || matches!(err, Error::Io(_) | Error::Closed | Error::Timeout) =>
                {
                    if err.broker_code() == Some(error::NOT_CONTROLLER) {
                        self.forget_controller();
                        refresh = true;
                    } else {
                        reconnect = true;
                    }
                    self.wait_retry(&mut attempt, deadline).await?;
                }
                result => return result,
            }
        }
    }

    /// Remove one metadata-quorum voter by replica and directory identity.
    ///
    /// Matches pinned Java 4.1 RemoveRaftVoter v0 for broker-bootstrap clients:
    /// the broker forwards to the active controller. Direct controller bootstrap
    /// is not supported. Rejects negative voter IDs, reserved directory UUIDs
    /// and empty expected cluster IDs before I/O. There is no server TimeoutMs
    /// field; the total local deadline bounds discovery, authentication,
    /// capability negotiation, metadata refresh, RPC and retry waits.
    ///
    /// Only NOT_CONTROLLER and transport failures retry. Other broker errors
    /// preserve code/message, including authorization and VOTER_NOT_FOUND. A
    /// lost response may leave the membership outcome ambiguous; not-found after
    /// retry is an error, not confirmed success. Inspect the quorum before a
    /// subsequent membership change. Success retains broker throttle time.
    pub async fn remove_raft_voter(
        &mut self,
        voter_id: i32,
        voter_directory_id: Uuid,
        options: RemoveRaftVoterOptions,
    ) -> Result<RemoveRaftVoterResponse> {
        if voter_id < 0 || Uuid::RESERVED.contains(&voter_directory_id) {
            return Err(Error::protocol(
                "voter ID must be nonnegative and directory UUID nonreserved",
            ));
        }
        if options.cluster_id.as_ref().is_some_and(String::is_empty) {
            return Err(Error::protocol("expected cluster ID must not be empty"));
        }
        let timeout = options.timeout.unwrap_or(self.cfg.request_timeout);
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::protocol("quorum timeout exceeds clock range"))?;
        let request = crate::protocol::admin::RemoveRaftVoterRequest {
            cluster_id: options.cluster_id,
            voter_id,
            voter_directory_id: voter_directory_id.to_bytes(),
        };
        self.remove_raft_voter_until(request, deadline).await
    }

    async fn remove_raft_voter_until(
        &mut self,
        request: crate::protocol::admin::RemoveRaftVoterRequest,
        deadline: Instant,
    ) -> Result<RemoveRaftVoterResponse> {
        let mut attempt = 0;
        let mut reconnect = false;
        let mut refresh = false;
        loop {
            let result = async {
                if reconnect {
                    let addr = self.conn.addr().to_owned();
                    let opened = self.open_node_conn_until(&addr, deadline).await?;
                    self.adopt_bootstrap(opened).await?;
                    reconnect = false;
                }
                self.ensure_bootstrap(deadline).await?;
                let version = self
                    .negotiated(crate::protocol::api_keys::REMOVE_RAFT_VOTER, 0, 0)
                    .ok_or_else(|| {
                        Error::Unsupported("broker does not support RemoveRaftVoter v0".into())
                    })?;
                if refresh {
                    self.refresh_broker_directory(deadline).await?;
                    refresh = false;
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(Error::Timeout);
                }
                let mut body = self
                    .conn
                    .roundtrip(
                        crate::protocol::api_keys::REMOVE_RAFT_VOTER,
                        version,
                        |buf| {
                            crate::protocol::admin::encode_remove_raft_voter_request(
                                buf, version, &request,
                            )
                        },
                        remaining,
                    )
                    .await?;
                let response =
                    crate::protocol::admin::decode_remove_raft_voter_response(&mut body, version)?;
                if !body.is_empty() {
                    return Err(Error::protocol("trailing RemoveRaftVoter response bytes"));
                }
                if response.error_code != 0 {
                    return Err(Error::broker(
                        response.error_code,
                        response
                            .error_message
                            .unwrap_or_else(|| "RemoveRaftVoter".into()),
                    ));
                }
                Ok(response)
            }
            .await;
            match result {
                Err(err)
                    if err.broker_code() == Some(error::NOT_CONTROLLER)
                        || matches!(err, Error::Io(_) | Error::Closed | Error::Timeout) =>
                {
                    if err.broker_code() == Some(error::NOT_CONTROLLER) {
                        self.forget_controller();
                        refresh = true;
                    } else {
                        reconnect = true;
                    }
                    self.wait_retry(&mut attempt, deadline).await?;
                }
                result => return result,
            }
        }
    }

    /// Inspect the metadata quorum (`__cluster_metadata`, partition 0).
    ///
    /// Matches Java `describeMetadataQuorum` for broker-bootstrap clients: the
    /// connected broker forwards to the active controller. v0 has no fetch
    /// timestamps; v1 has no directory IDs or node endpoints. Their documented
    /// unknown sentinels are retained in the typed result. Top-level and partition
    /// errors retain the broker's code and message. NOT_CONTROLLER refreshes
    /// metadata; retriable broker/transport errors share one deadline and at most
    /// eight attempts. Exhaustion returns the last error. No quorum membership is
    /// changed.
    pub async fn describe_quorum(&mut self) -> Result<QuorumInfo> {
        self.describe_quorum_timeout(self.cfg.request_timeout).await
    }

    /// [`Self::describe_quorum`] with a total operation deadline, including
    /// reconnect, authentication, capability negotiation and retries.
    pub async fn describe_quorum_timeout(&mut self, timeout: Duration) -> Result<QuorumInfo> {
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::protocol("quorum timeout exceeds clock range"))?;
        self.describe_quorum_until(deadline).await
    }

    async fn describe_quorum_until(&mut self, deadline: Instant) -> Result<QuorumInfo> {
        let mut attempt = 0;
        let mut reconnect = false;
        let mut refresh = false;
        loop {
            let result = async {
                if reconnect {
                    let addr = self.conn.addr().to_owned();
                    let opened = self.open_node_conn_until(&addr, deadline).await?;
                    self.adopt_bootstrap(opened).await?;
                    reconnect = false;
                }
                self.ensure_bootstrap(deadline).await?;
                let version = self
                    .negotiated(crate::protocol::api_keys::DESCRIBE_QUORUM, 0, 2)
                    .ok_or_else(|| {
                        Error::Unsupported("broker does not support DescribeQuorum v0-2".into())
                    })?;
                if refresh {
                    self.refresh_broker_directory(deadline).await?;
                    refresh = false;
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(Error::Timeout);
                }
                let request = DescribeQuorumRequest {
                    topics: vec![DescribeQuorumTopic {
                        topic: "__cluster_metadata".into(),
                        partitions: vec![0],
                    }],
                };
                let mut body = self
                    .conn
                    .roundtrip(
                        crate::protocol::api_keys::DESCRIBE_QUORUM,
                        version,
                        |buf| encode_describe_quorum_request(buf, version, &request),
                        remaining,
                    )
                    .await?;
                let response =
                    crate::protocol::admin::decode_describe_quorum_response(&mut body, version)?;
                if !body.is_empty() {
                    return Err(Error::protocol("trailing DescribeQuorum response bytes"));
                }
                if response.error_code != 0 {
                    return Err(Error::broker(
                        response.error_code,
                        response
                            .error_message
                            .unwrap_or_else(|| "DescribeQuorum".into()),
                    ));
                }
                let mut topics = response.topics.into_iter();
                let topic = match (topics.next(), topics.next()) {
                    (Some(topic), None) if topic.topic == "__cluster_metadata" => topic,
                    _ => {
                        return Err(Error::protocol(
                            "DescribeQuorum must return only __cluster_metadata",
                        ))
                    }
                };
                let mut partitions = topic.partitions.into_iter();
                let partition = match (partitions.next(), partitions.next()) {
                    (Some(partition), None) if partition.partition_index == 0 => partition,
                    _ => {
                        return Err(Error::protocol(
                            "DescribeQuorum must return only metadata partition 0",
                        ))
                    }
                };
                if partition.error_code != 0 {
                    return Err(Error::broker(
                        partition.error_code,
                        partition
                            .error_message
                            .unwrap_or_else(|| "DescribeQuorum partition 0".into()),
                    ));
                }
                Ok(QuorumInfo {
                    leader_id: partition.leader_id,
                    leader_epoch: partition.leader_epoch,
                    high_watermark: partition.high_watermark,
                    voters: partition.current_voters,
                    observers: partition.observers,
                    nodes: response.nodes,
                })
            }
            .await;
            match result {
                Err(err) if err.is_retriable() || matches!(err, Error::Closed) => {
                    if attempt >= 7 {
                        return Err(err);
                    }
                    if err.broker_code() == Some(error::NOT_CONTROLLER) {
                        self.forget_controller();
                        refresh = true;
                    }
                    if matches!(err, Error::Io(_) | Error::Closed | Error::Timeout) {
                        reconnect = true;
                    }
                    self.wait_retry(&mut attempt, deadline).await?;
                }
                result => return result,
            }
        }
    }
}
