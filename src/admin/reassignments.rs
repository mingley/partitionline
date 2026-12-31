//! Move partition replicas between brokers.

use super::helpers::{group_by_name, write_java_int_list};
use super::Admin;
use crate::error::{self, Error, Result};
use crate::protocol::admin::{
    decode_alter_partition_reassignments_response_data,
    decode_list_partition_reassignments_response,
    encode_alter_partition_reassignments_request_fields,
    encode_list_partition_reassignments_request, ListReassignmentTopic, ReassignablePartition,
    ReassignableTopic,
};
use crate::protocol::api_keys::{ALTER_PARTITION_REASSIGNMENTS, LIST_PARTITION_REASSIGNMENTS};
use std::fmt;
use std::time::{Duration, Instant};

/// Java `NewPartitionReassignment` for
/// [`Admin::alter_partition_reassignments_for`].
///
/// [`Self::new`] rejects an empty replica list (Java throws
/// `IllegalArgumentException`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewPartitionReassignment {
    /// Target replica broker ids (Java `targetReplicas`).
    pub target_replicas: Vec<i32>,
}

impl NewPartitionReassignment {
    /// Java `NewPartitionReassignment(List)`. Empty replicas is an error.
    pub fn new(target_replicas: impl IntoIterator<Item = i32>) -> Result<Self> {
        let target_replicas: Vec<i32> = target_replicas.into_iter().collect();
        if target_replicas.is_empty() {
            return Err(Error::protocol(
                "Cannot create a new partition reassignment without any replicas",
            ));
        }
        Ok(Self { target_replicas })
    }

    /// Java `NewPartitionReassignment.targetReplicas`.
    #[must_use]
    pub fn target_replicas(&self) -> &[i32] {
        &self.target_replicas
    }
}

/// Options for [`Admin::alter_partition_reassignments_with_options`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AlterPartitionReassignmentsOptions {
    /// Permit changes to replication factor. Default `true`, matching Java.
    /// Explicit `false` requires a controller supporting API45 version1.
    pub allow_replication_factor_change: bool,
    /// One deadline for discovery, connection, negotiation and all retries.
    /// `None` uses [`AdminConfig::request_timeout`](crate::admin::AdminConfig::request_timeout).
    pub timeout: Option<Duration>,
}

impl Default for AlterPartitionReassignmentsOptions {
    fn default() -> Self {
        Self {
            allow_replication_factor_change: true,
            timeout: None,
        }
    }
}

impl AlterPartitionReassignmentsOptions {
    /// Select whether target replica lists may change replication factor.
    #[must_use]
    pub fn allow_replication_factor_change(mut self, allow: bool) -> Self {
        self.allow_replication_factor_change = allow;
        self
    }

    /// Set the overall timeout, also used for the broker-side request timeout.
    #[must_use]
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

/// One partition in `Admin::alter_partition_reassignments`.
///
/// `replicas = None` cancels a pending reassignment (KIP-455).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionReassignment {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Target replica broker ids, or `None` to cancel a pending move.
    pub replicas: Option<Vec<i32>>,
}

impl PartitionReassignment {
    /// Move `partition` onto `replicas`.
    #[must_use]
    pub fn assign(
        partition: impl Into<crate::TopicPartition>,
        replicas: impl IntoIterator<Item = i32>,
    ) -> Self {
        let tp = partition.into();
        Self {
            topic: tp.topic,
            partition: tp.partition,
            replicas: Some(replicas.into_iter().collect()),
        }
    }

    /// Cancel a pending reassignment for this partition.
    #[must_use]
    pub fn cancel(partition: impl Into<crate::TopicPartition>) -> Self {
        let tp = partition.into();
        Self {
            topic: tp.topic,
            partition: tp.partition,
            replicas: None,
        }
    }

    /// Java `alterPartitionReassignments(Map)` value: `Some` assigns,
    /// `None` cancels (Java `Optional.empty()`).
    #[must_use]
    pub fn from_new(
        partition: impl Into<crate::TopicPartition>,
        assignment: Option<NewPartitionReassignment>,
    ) -> Self {
        match assignment {
            Some(n) => Self::assign(partition, n.target_replicas),
            None => Self::cancel(partition),
        }
    }

    /// Topic name.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic.as_str()
    }

    /// Partition index.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Target replicas, or `None` to cancel.
    #[must_use]
    pub fn replicas(&self) -> Option<&[i32]> {
        self.replicas.as_deref()
    }
}

/// Flattened per-partition result of AlterPartitionReassignments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReassignmentResult {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Per-partition error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
}

impl ReassignmentResult {
    /// Topic name.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic.as_str()
    }

    /// Partition index.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Per-partition error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Broker error message, when present.
    #[must_use]
    pub fn error_message(&self) -> Option<&str> {
        self.error_message.as_deref()
    }
}

/// Flattened ongoing reassignment from ListPartitionReassignments
/// (Java `PartitionReassignment`).
///
/// [`std::fmt::Display`] is Java `PartitionReassignment.toString` (no topic or
/// partition; those are the `listPartitionReassignments` map keys).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OngoingReassignment {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Replica set after the move completes.
    pub replicas: Vec<i32>,
    /// Brokers being added.
    pub adding_replicas: Vec<i32>,
    /// Brokers being removed.
    pub removing_replicas: Vec<i32>,
}

impl OngoingReassignment {
    /// Topic name.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic.as_str()
    }

    /// Partition index.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Java `PartitionReassignment.replicas`.
    #[must_use]
    pub fn replicas(&self) -> &[i32] {
        &self.replicas
    }

    /// Java `PartitionReassignment.addingReplicas`.
    #[must_use]
    pub fn adding_replicas(&self) -> &[i32] {
        &self.adding_replicas
    }

    /// Java `PartitionReassignment.removingReplicas`.
    #[must_use]
    pub fn removing_replicas(&self) -> &[i32] {
        &self.removing_replicas
    }
}

impl fmt::Display for OngoingReassignment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PartitionReassignment(replicas=")?;
        write_java_int_list(f, &self.replicas)?;
        f.write_str(", addingReplicas=")?;
        write_java_int_list(f, &self.adding_replicas)?;
        f.write_str(", removingReplicas=")?;
        write_java_int_list(f, &self.removing_replicas)?;
        f.write_str(")")
    }
}

impl Admin {
    /// Alter partition replicas (AlterPartitionReassignments api 45).
    ///
    /// Sent to the controller. `timeout_ms` is AlterPartitionReassignments
    /// TimeoutMs.
    pub async fn alter_partition_reassignments(
        &mut self,
        assignments: &[PartitionReassignment],
        timeout_ms: i32,
    ) -> Result<Vec<ReassignmentResult>> {
        let timeout = self.cfg.request_timeout;
        self.alter_partition_reassignments_with(assignments, timeout_ms, timeout, true)
            .await
    }

    /// [`Self::alter_partition_reassignments`] with its own timeout.
    ///
    /// `timeout` is the RPC deadline and AlterPartitionReassignments TimeoutMs.
    pub async fn alter_partition_reassignments_timeout(
        &mut self,
        assignments: &[PartitionReassignment],
        timeout: Duration,
    ) -> Result<Vec<ReassignmentResult>> {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.alter_partition_reassignments_with(assignments, timeout_ms, timeout, true)
            .await
    }

    /// Java `alterPartitionReassignments(Map)` ([`NewPartitionReassignment`];
    /// `None` cancels).
    ///
    /// `timeout_ms` is AlterPartitionReassignments TimeoutMs.
    pub async fn alter_partition_reassignments_for<I, Tp>(
        &mut self,
        assignments: I,
        timeout_ms: i32,
    ) -> Result<Vec<ReassignmentResult>>
    where
        I: IntoIterator<Item = (Tp, Option<NewPartitionReassignment>)>,
        Tp: Into<crate::TopicPartition>,
    {
        let collected: Vec<PartitionReassignment> = assignments
            .into_iter()
            .take(crate::protocol::admin::MAX_REASSIGNMENT_PARTITIONS + 1)
            .map(|(tp, assignment)| PartitionReassignment::from_new(tp, assignment))
            .collect();
        self.alter_partition_reassignments(&collected, timeout_ms)
            .await
    }

    /// [`Self::alter_partition_reassignments_for`] with its own timeout.
    ///
    /// `timeout` is the RPC deadline and AlterPartitionReassignments TimeoutMs.
    pub async fn alter_partition_reassignments_for_timeout<I, Tp>(
        &mut self,
        assignments: I,
        timeout: Duration,
    ) -> Result<Vec<ReassignmentResult>>
    where
        I: IntoIterator<Item = (Tp, Option<NewPartitionReassignment>)>,
        Tp: Into<crate::TopicPartition>,
    {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        let collected: Vec<PartitionReassignment> = assignments
            .into_iter()
            .take(crate::protocol::admin::MAX_REASSIGNMENT_PARTITIONS + 1)
            .map(|(tp, assignment)| PartitionReassignment::from_new(tp, assignment))
            .collect();
        self.alter_partition_reassignments_with(&collected, timeout_ms, timeout, true)
            .await
    }

    /// Alter assignments with an explicit replication-factor policy.
    ///
    /// The controller connection negotiates API45 version0–1 on each attempt.
    /// Version0 permits only the default `true`; explicit `false` fails before
    /// any reassignment frame. Null replica lists cancel a pending move.
    /// Per-partition errors remain in the returned result tree.
    ///
    /// Requests contain at most10,000 partitions and100,000 total replica IDs;
    /// responses contain at most10,000 partition results and16MiB of wire data.
    /// Discovery, reconnects, negotiation and retries share one timeout. A lost
    /// acknowledgement may retry the same intended assignment and policy.
    pub async fn alter_partition_reassignments_with_options(
        &mut self,
        assignments: &[PartitionReassignment],
        options: AlterPartitionReassignmentsOptions,
    ) -> Result<Vec<ReassignmentResult>> {
        let timeout = options.timeout.unwrap_or(self.cfg.request_timeout);
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.alter_partition_reassignments_with(
            assignments,
            timeout_ms,
            timeout,
            options.allow_replication_factor_change,
        )
        .await
    }

    async fn alter_partition_reassignments_with(
        &mut self,
        assignments: &[PartitionReassignment],
        timeout_ms: i32,
        timeout: Duration,
        allow: bool,
    ) -> Result<Vec<ReassignmentResult>> {
        let deadline = Instant::now() + timeout;
        validate_reassignments(assignments)?;
        let topics = group_reassignments(assignments);
        self.alter_partition_reassignments_until(&topics, timeout_ms, allow, deadline)
            .await
    }

    async fn alter_partition_reassignments_until(
        &mut self,
        topics: &[ReassignableTopic],
        original_timeout_ms: i32,
        allow: bool,
        deadline: Instant,
    ) -> Result<Vec<ReassignmentResult>> {
        let mut attempt = 0;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let result = async {
                if self.cluster.controller().is_err() {
                    if self.conn.is_closed() {
                        let addr = self.conn.addr().to_owned();
                        let opened = self.open_node_conn_until(&addr, deadline).await?;
                    self.adopt_bootstrap(opened).await?;
                    }
                    self.refresh_broker_directory(deadline).await?;
                }
                let node = self.cluster.controller()?;
                if self.conns.get(&node).is_some_and(|conn| conn.is_closed()) {
                    self.discard_node_conn(node).await;
                }
                self.prepare_node_until(node, deadline).await?;
                let version = self
                    .negotiated_on(node, ALTER_PARTITION_REASSIGNMENTS, 0, 1)
                    .ok_or_else(|| {
                        Error::Unsupported(
                            "controller does not support AlterPartitionReassignments v0-1".into(),
                        )
                    })?;
                if version == 0 && !allow {
                    return Err(Error::Unsupported("AllowReplicationFactorChange=false requires AlterPartitionReassignments v1".into()));
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(Error::Timeout);
                }
                let timeout_ms =
                    original_timeout_ms.min(crate::consumer::duration_millis_i32(remaining));
                let body = self.roundtrip_known_node(
                    node,
                    deadline,
                    ALTER_PARTITION_REASSIGNMENTS,
                    version,
                    |buf| {
                        encode_alter_partition_reassignments_request_fields(
                            buf, version, timeout_ms, allow, topics,
                        )
                    },
                    remaining,
                ).await?;
                let response = decode_alter_partition_reassignments_response_data(&mut body.as_ref(), version)?.response;
                if response.error_code == error::NOT_CONTROLLER
                    || response.results.iter().any(|topic| topic.partitions.iter().any(|partition| partition.error_code == error::NOT_CONTROLLER)) {
                    return Err(Error::broker(error::NOT_CONTROLLER, "AlterPartitionReassignments"));
                }
                if response.error_code != 0 {
                    return Err(Error::broker(response.error_code, "AlterPartitionReassignments"));
                }
                Ok(flatten_reassignment_results(&response.results))
            }.await;
            match result {
                Err(error)
                    if error.is_retriable()
                        || error.broker_code() == Some(error::NOT_CONTROLLER) =>
                {
                    if let Ok(node) = self.cluster.controller() {
                        self.drop_node_conn(node).await;
                    }
                    self.forget_controller();
                    if attempt >= 8 {
                        return Err(Error::Timeout);
                    }
                    self.wait_retry(&mut attempt, deadline).await?;
                }
                other => return other,
            }
        }
    }

    /// List ongoing replica moves (ListPartitionReassignments api 46).
    ///
    /// `partitions = None` lists every ongoing reassignment. Sent to the
    /// controller. `timeout_ms` is ListPartitionReassignments TimeoutMs.
    pub async fn list_partition_reassignments(
        &mut self,
        partitions: Option<&[crate::TopicPartition]>,
        timeout_ms: i32,
    ) -> Result<Vec<OngoingReassignment>> {
        let timeout = self.cfg.request_timeout;
        self.list_partition_reassignments_with(partitions, timeout_ms, timeout)
            .await
    }

    /// [`Self::list_partition_reassignments`] with its own timeout.
    ///
    /// `timeout` is the RPC deadline and ListPartitionReassignments TimeoutMs.
    pub async fn list_partition_reassignments_timeout(
        &mut self,
        partitions: Option<&[crate::TopicPartition]>,
        timeout: Duration,
    ) -> Result<Vec<OngoingReassignment>> {
        let timeout_ms = crate::consumer::duration_millis_i32(timeout);
        self.list_partition_reassignments_with(partitions, timeout_ms, timeout)
            .await
    }

    /// List every ongoing replica move (Java
    /// `Admin.listPartitionReassignments()`).
    ///
    /// Same wire as [`Self::list_partition_reassignments`] with `topics`
    /// null. TimeoutMs is [`AdminConfig::request_timeout`](crate::admin::AdminConfig::request_timeout).
    pub async fn list_partition_reassignments_all(&mut self) -> Result<Vec<OngoingReassignment>> {
        let timeout = self.cfg.request_timeout;
        self.list_partition_reassignments_all_timeout(timeout).await
    }

    /// [`Self::list_partition_reassignments_all`] with its own timeout.
    ///
    /// `timeout` is the RPC deadline and ListPartitionReassignments TimeoutMs.
    pub async fn list_partition_reassignments_all_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Vec<OngoingReassignment>> {
        self.list_partition_reassignments_timeout(None, timeout)
            .await
    }

    /// List ongoing replica moves for `partitions` (Java
    /// `Admin.listPartitionReassignments(Set)`).
    ///
    /// TimeoutMs is [`AdminConfig::request_timeout`](crate::admin::AdminConfig::request_timeout).
    pub async fn list_partition_reassignments_for(
        &mut self,
        partitions: &[crate::TopicPartition],
    ) -> Result<Vec<OngoingReassignment>> {
        let timeout = self.cfg.request_timeout;
        self.list_partition_reassignments_timeout(Some(partitions), timeout)
            .await
    }

    async fn list_partition_reassignments_with(
        &mut self,
        partitions: Option<&[crate::TopicPartition]>,
        timeout_ms: i32,
        timeout: Duration,
    ) -> Result<Vec<OngoingReassignment>> {
        let topics = partitions.map(group_list_reassignments);
        let version = self.list_reassign_version.ok_or_else(|| {
            Error::Unsupported("broker does not support ListPartitionReassignments".into())
        })?;
        let deadline = Instant::now() + timeout;
        let resp = self
            .call_controller(
                (LIST_PARTITION_REASSIGNMENTS, version),
                deadline,
                |buf| {
                    encode_list_partition_reassignments_request(buf, timeout_ms, topics.as_deref())
                },
                decode_list_partition_reassignments_response,
                |resp| resp.error_code == error::NOT_CONTROLLER,
            )
            .await?;
        if resp.error_code != 0 {
            return Err(Error::broker(resp.error_code, "ListPartitionReassignments"));
        }
        Ok(flatten_list_reassignments(&resp.topics))
    }
}

fn validate_reassignments(assignments: &[PartitionReassignment]) -> Result<()> {
    if assignments.len() > crate::protocol::admin::MAX_REASSIGNMENT_PARTITIONS {
        return Err(Error::protocol("too many reassignment partitions"));
    }
    let mut replicas = 0usize;
    for assignment in assignments {
        if assignment.topic.len() > 249 {
            return Err(Error::protocol("reassignment topic name exceeds 249 bytes"));
        }
        replicas = replicas.saturating_add(assignment.replicas.as_ref().map_or(0, Vec::len));
        if replicas > crate::protocol::admin::MAX_REASSIGNMENT_REPLICAS {
            return Err(Error::protocol("too many reassignment replica IDs"));
        }
    }
    Ok(())
}

fn group_reassignments(assignments: &[PartitionReassignment]) -> Vec<ReassignableTopic> {
    group_by_name(assignments.iter().map(|a| {
        let partition = ReassignablePartition {
            partition_index: a.partition,
            replicas: a.replicas.clone(),
        };
        (a.topic.as_str(), partition)
    }))
    .into_iter()
    .map(|(name, partitions)| ReassignableTopic {
        name: name.into(),
        partitions,
    })
    .collect()
}

fn group_list_reassignments(partitions: &[crate::TopicPartition]) -> Vec<ListReassignmentTopic> {
    group_by_name(
        partitions
            .iter()
            .map(|tp| (tp.topic.as_str(), tp.partition)),
    )
    .into_iter()
    .map(|(name, partition_indexes)| ListReassignmentTopic {
        name: name.into(),
        partition_indexes,
    })
    .collect()
}

fn flatten_list_reassignments(
    topics: &[crate::protocol::admin::OngoingTopicReassignment],
) -> Vec<OngoingReassignment> {
    let mut out = Vec::new();
    for t in topics {
        for p in &t.partitions {
            out.push(OngoingReassignment {
                topic: t.name.clone(),
                partition: p.partition_index,
                replicas: p.replicas.clone(),
                adding_replicas: p.adding_replicas.clone(),
                removing_replicas: p.removing_replicas.clone(),
            });
        }
    }
    out
}

fn flatten_reassignment_results(
    results: &[crate::protocol::admin::ReassignmentTopicResult],
) -> Vec<ReassignmentResult> {
    let mut out = Vec::new();
    for t in results {
        for p in &t.partitions {
            out.push(ReassignmentResult {
                topic: t.name.clone(),
                partition: p.partition_index,
                error_code: p.error_code,
                error_message: p.error_message.clone(),
            });
        }
    }
    out
}

#[cfg(test)]
mod tests;
