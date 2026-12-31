//! Replica log directories.

use super::helpers::{first_seen_i32, group_by_name, write_java_nullable_str};
use super::leaders::LeaderFrame;
use super::uuid::Uuid;
use super::Admin;
use crate::error::{self, Error, Result};
use crate::protocol::admin::{
    decode_alter_replica_log_dirs_response, decode_assign_replicas_to_dirs_response,
    decode_describe_log_dirs_response, encode_alter_replica_log_dirs_request,
    encode_assign_replicas_to_dirs_request, encode_describe_log_dirs_request,
    AlterReplicaLogDirsDirectory, AlterReplicaLogDirsRequest, AlterReplicaLogDirsResponse,
    AlterReplicaLogDirsResponseTopic, AlterReplicaLogDirsTopic, AssignReplicasToDirsDirectory,
    AssignReplicasToDirsRequest, AssignReplicasToDirsResponse,
    AssignReplicasToDirsResponseDirectory, AssignReplicasToDirsResponseTopic,
    AssignReplicasToDirsTopic, DescribableLogDirTopic, DescribeLogDirsPartition,
    DescribeLogDirsRequest, DescribeLogDirsResponse, DescribeLogDirsResult,
};
use crate::protocol::api_keys::{
    ALTER_REPLICA_LOG_DIRS, ASSIGN_REPLICAS_TO_DIRS, DESCRIBE_LOG_DIRS,
};
use bytes::BytesMut;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::time::{Duration, Instant};

impl AssignReplicasToDirsTopic {
    /// Topic id (KIP-858). Wire field stays `[u8; 16]`.
    #[must_use]
    pub fn topic_id(&self) -> Uuid {
        Uuid::from_bytes(self.topic_id)
    }
}

impl AssignReplicasToDirsDirectory {
    /// Directory id (KIP-858). Wire field stays `[u8; 16]`.
    #[must_use]
    pub fn id(&self) -> Uuid {
        Uuid::from_bytes(self.id)
    }
}

impl AssignReplicasToDirsResponseTopic {
    /// Topic id (KIP-858). Wire field stays `[u8; 16]`.
    #[must_use]
    pub fn topic_id(&self) -> Uuid {
        Uuid::from_bytes(self.topic_id)
    }
}

impl AssignReplicasToDirsResponseDirectory {
    /// Directory id (KIP-858). Wire field stays `[u8; 16]`.
    #[must_use]
    pub fn id(&self) -> Uuid {
        Uuid::from_bytes(self.id)
    }
}

/// One replica: topic, partition, and broker id (Java `TopicPartitionReplica`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TopicPartitionReplica {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Broker that hosts this replica.
    pub broker_id: i32,
}

impl TopicPartitionReplica {
    /// Topic `topic`, partition `partition`, on `broker_id`.
    #[must_use]
    pub fn new(topic: impl Into<String>, partition: i32, broker_id: i32) -> Self {
        Self {
            topic: topic.into(),
            partition,
            broker_id,
        }
    }

    /// Java `TopicPartitionReplica.topic`.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic.as_str()
    }

    /// Java `TopicPartitionReplica.partition`.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Java `TopicPartitionReplica.brokerId`.
    #[must_use]
    pub fn broker_id(&self) -> i32 {
        self.broker_id
    }
}

impl fmt::Display for TopicPartitionReplica {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}-{}", self.topic, self.partition, self.broker_id)
    }
}

/// Log directory for one replica (Java `ReplicaLogDirInfo`).
///
/// Missing current or future dirs are [`None`]. Unknown lag is `-1`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaLogDirInfo {
    /// Current log directory, when the replica is online there.
    pub current_log_dir: Option<String>,
    /// Offset lag in [`Self::current_log_dir`] (`-1` when unknown).
    pub current_offset_lag: i64,
    /// Future log directory (AlterReplicaLogDirs in progress).
    pub future_log_dir: Option<String>,
    /// Offset lag in [`Self::future_log_dir`] (`-1` when unknown).
    pub future_offset_lag: i64,
}

impl ReplicaLogDirInfo {
    /// Current and future log dirs with their offset lags.
    #[must_use]
    pub fn new(
        current_log_dir: Option<String>,
        current_offset_lag: i64,
        future_log_dir: Option<String>,
        future_offset_lag: i64,
    ) -> Self {
        Self {
            current_log_dir,
            current_offset_lag,
            future_log_dir,
            future_offset_lag,
        }
    }

    /// No dirs known (Java `ReplicaLogDirInfo()`). Lags are `-1`.
    #[must_use]
    pub fn unknown() -> Self {
        Self::new(None, -1, None, -1)
    }

    /// Java `ReplicaLogDirInfo.currentLogDir`.
    #[must_use]
    pub fn current_log_dir(&self) -> Option<&str> {
        self.current_log_dir.as_deref()
    }

    /// Java `ReplicaLogDirInfo.currentOffsetLag`.
    #[must_use]
    pub fn current_offset_lag(&self) -> i64 {
        self.current_offset_lag
    }

    /// Java `ReplicaLogDirInfo.futureLogDir`.
    #[must_use]
    pub fn future_log_dir(&self) -> Option<&str> {
        self.future_log_dir.as_deref()
    }

    /// Java `ReplicaLogDirInfo.futureOffsetLag`.
    #[must_use]
    pub fn future_offset_lag(&self) -> i64 {
        self.future_offset_lag
    }
}

impl fmt::Display for ReplicaLogDirInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.future_log_dir.as_deref() {
            Some(future) => {
                f.write_str("(currentReplicaLogDir=")?;
                write_java_nullable_str(f, self.current_log_dir.as_deref())?;
                f.write_str(", futureReplicaLogDir=")?;
                f.write_str(future)?;
                write!(f, ", futureReplicaOffsetLag={})", self.future_offset_lag)
            }
            None => {
                f.write_str("ReplicaLogDirInfo(currentReplicaLogDir=")?;
                write_java_nullable_str(f, self.current_log_dir.as_deref())?;
                f.write_str(")")
            }
        }
    }
}

impl Admin {
    /// Assign replicas to log directories (AssignReplicasToDirs api 73, KIP-858).
    ///
    /// Sent to the controller.
    pub async fn assign_replicas_to_dirs(
        &mut self,
        broker_id: i32,
        broker_epoch: i64,
        directories: Vec<AssignReplicasToDirsDirectory>,
    ) -> Result<AssignReplicasToDirsResponse> {
        let timeout = self.cfg.request_timeout;
        self.assign_replicas_to_dirs_timeout(broker_id, broker_epoch, directories, timeout)
            .await
    }

    /// [`Self::assign_replicas_to_dirs`] with its own deadline.
    pub async fn assign_replicas_to_dirs_timeout(
        &mut self,
        broker_id: i32,
        broker_epoch: i64,
        directories: Vec<AssignReplicasToDirsDirectory>,
        timeout: Duration,
    ) -> Result<AssignReplicasToDirsResponse> {
        let version = self.assign_replicas_to_dirs_version.ok_or_else(|| {
            Error::Unsupported("broker does not support AssignReplicasToDirs".into())
        })?;
        let deadline = Instant::now() + timeout;
        let req = AssignReplicasToDirsRequest::new(broker_id, broker_epoch, directories);
        let resp = self
            .call_controller(
                (ASSIGN_REPLICAS_TO_DIRS, version),
                deadline,
                |buf| encode_assign_replicas_to_dirs_request(buf, &req),
                decode_assign_replicas_to_dirs_response,
                |resp| resp.error_code == error::NOT_CONTROLLER,
            )
            .await?;
        if resp.error_code != 0 {
            return Err(Error::broker(resp.error_code, "AssignReplicasToDirs"));
        }
        Ok(resp)
    }

    /// Alter replica log directories (AlterReplicaLogDirs api 34, KIP-113; v1–v2,
    /// classic at v1, flexible from v2).
    ///
    /// Any broker can answer. Java `alterReplicaLogDirs(Map)` is
    /// [`Self::alter_replica_log_dirs_for`].
    pub async fn alter_replica_log_dirs(
        &mut self,
        dirs: Vec<AlterReplicaLogDirsDirectory>,
    ) -> Result<AlterReplicaLogDirsResponse> {
        let timeout = self.cfg.request_timeout;
        self.alter_replica_log_dirs_timeout(dirs, timeout).await
    }

    /// [`Self::alter_replica_log_dirs`] with its own deadline.
    pub async fn alter_replica_log_dirs_timeout(
        &mut self,
        dirs: Vec<AlterReplicaLogDirsDirectory>,
        timeout: Duration,
    ) -> Result<AlterReplicaLogDirsResponse> {
        let version = self.alter_replica_log_dirs_version.ok_or_else(|| {
            Error::Unsupported("broker does not support AlterReplicaLogDirs".into())
        })?;
        let req = AlterReplicaLogDirsRequest::new(dirs);
        let mut payload = BytesMut::new();
        encode_alter_replica_log_dirs_request(&mut payload, version, &req)?;
        let body = self
            .roundtrip_bootstrap(
                ALTER_REPLICA_LOG_DIRS,
                version,
                |buf| {
                    buf.extend_from_slice(&payload);
                    Ok(())
                },
                timeout,
            )
            .await?;
        decode_alter_replica_log_dirs_response(&mut body.clone(), version)
    }

    /// Java `Admin.alterReplicaLogDirs(Map)`.
    ///
    /// Groups by [`TopicPartitionReplica::broker_id`] and sends AlterReplicaLogDirs
    /// (api 34) to each replica's broker. Empty input is a no-op. Per-replica error
    /// codes follow input order (`0` is success). This is not
    /// [`Self::alter_replica_log_dirs`] (bootstrap only) and not a coordinator or
    /// controller hop.
    pub async fn alter_replica_log_dirs_for<I, Dir>(
        &mut self,
        replica_assignment: I,
    ) -> Result<Vec<(TopicPartitionReplica, i16)>>
    where
        I: IntoIterator<Item = (TopicPartitionReplica, Dir)>,
        Dir: Into<String>,
    {
        let timeout = self.cfg.request_timeout;
        self.alter_replica_log_dirs_for_timeout(replica_assignment, timeout)
            .await
    }

    /// [`Self::alter_replica_log_dirs_for`] with its own deadline (Java
    /// `alterReplicaLogDirs` plus `AlterReplicaLogDirsOptions.timeoutMs`).
    ///
    /// Distinct replica brokers are queried together under `timeout`.
    pub async fn alter_replica_log_dirs_for_timeout<I, Dir>(
        &mut self,
        replica_assignment: I,
        timeout: Duration,
    ) -> Result<Vec<(TopicPartitionReplica, i16)>>
    where
        I: IntoIterator<Item = (TopicPartitionReplica, Dir)>,
        Dir: Into<String>,
    {
        let assignment: Vec<(TopicPartitionReplica, String)> = replica_assignment
            .into_iter()
            .map(|(replica, dir)| (replica, dir.into()))
            .collect();
        if assignment.is_empty() {
            return Ok(Vec::new());
        }
        let mut errors: HashMap<TopicPartitionReplica, i16> = HashMap::new();
        let grouped = group_alter_replica_log_dirs(&assignment);
        if grouped.len() <= 1 {
            for (broker_id, dirs) in grouped {
                let deadline = Instant::now()
                    .checked_add(timeout)
                    .ok_or_else(|| Error::protocol("AlterReplicaLogDirs deadline overflow"))?;
                self.ensure_broker(broker_id, deadline).await?;
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(Error::Timeout);
                }
                let resp = self
                    .alter_replica_log_dirs_on(broker_id, &dirs, remaining)
                    .await?;
                record_alter_replica_errors(&mut errors, &assignment, broker_id, &resp);
            }
        } else {
            let version = self.alter_replica_log_dirs_version.ok_or_else(|| {
                Error::Unsupported("broker does not support AlterReplicaLogDirs".into())
            })?;
            let deadline = Instant::now()
                .checked_add(timeout)
                .ok_or_else(|| Error::protocol("AlterReplicaLogDirs deadline overflow"))?;
            let ids: Vec<i32> = grouped.iter().map(|(broker_id, _)| *broker_id).collect();
            for id in &ids {
                self.ensure_broker(*id, deadline).await?;
            }
            let mut prepared = HashMap::new();
            for (broker_id, dirs) in &grouped {
                let mut payload = BytesMut::new();
                encode_alter_replica_log_dirs_request(&mut payload, version, dirs)?;
                let _previous = prepared.insert(*broker_id, payload.freeze());
            }
            let mut finished = self
                .exchange_leaders(&ids, deadline, |_admin, node, _conn, _timeout| {
                    let payload = prepared
                        .get(&node)
                        .cloned()
                        .ok_or_else(|| Error::protocol("missing alter replica log dirs request"))?;
                    Ok(LeaderFrame::ready(ALTER_REPLICA_LOG_DIRS, version, payload))
                })
                .await;
            for (broker_id, dirs) in grouped {
                let Some((spoken, body)) = finished.remove(&broker_id) else {
                    return Err(Error::Timeout);
                };
                let resp = match body {
                    Err(error) if error.is_retriable() && !matches!(error, Error::Timeout) => {
                        self.discard_node_conn(broker_id).await;
                        self.alter_replica_log_dirs_on(broker_id, &dirs, timeout)
                            .await?
                    }
                    Err(error) => return Err(error),
                    Ok(body) => decode_alter_replica_log_dirs_response(&mut body.clone(), spoken)?,
                };
                record_alter_replica_errors(&mut errors, &assignment, broker_id, &resp);
            }
        }
        let mut out = Vec::with_capacity(assignment.len());
        for (replica, _) in assignment {
            let code = errors.get(&replica).copied().unwrap_or(0);
            out.push((replica, code));
        }
        Ok(out)
    }

    /// Describe log directories (DescribeLogDirs api 35, KIP-113 / KIP-784 /
    /// KIP-827; v1–v5, classic at v1, flexible from v2, top-level ErrorCode v3+,
    /// TotalBytes / UsableBytes v4, IsCordoned v5).
    ///
    /// Any broker can answer. Auth failure writes `CLUSTER_AUTHORIZATION_FAILED`
    /// (31) onto the top-level ErrorCode (v3+; v1–v2 omit that field and decode
    /// fills `0`). Typed results include the v5 cordoned state; older versions
    /// decode the Apache default false. Each attempt refreshes the connected peer's
    /// ApiVersions within the same deadline (one extra control RPC), so a
    /// mixed-version cluster uses each broker's own v1–v5 range. Java
    /// `describeLogDirs(Collection<Integer>)` is
    /// [`Self::describe_broker_log_dirs`].
    pub async fn describe_log_dirs(
        &mut self,
        topics: Option<Vec<DescribableLogDirTopic>>,
    ) -> Result<DescribeLogDirsResponse> {
        let timeout = self.cfg.request_timeout;
        self.describe_log_dirs_timeout(topics, timeout).await
    }

    /// [`Self::describe_log_dirs`] with its own deadline.
    pub async fn describe_log_dirs_timeout(
        &mut self,
        topics: Option<Vec<DescribableLogDirTopic>>,
        timeout: Duration,
    ) -> Result<DescribeLogDirsResponse> {
        self.describe_log_dirs_at(None, topics, timeout).await
    }

    /// Replica log directories (Java `Admin.describeReplicaLogDirs`).
    ///
    /// Groups replicas by [`TopicPartitionReplica::broker_id`] and sends
    /// DescribeLogDirs (api 35) to each replica's broker. Empty input is a no-op.
    /// This is not [`Self::describe_log_dirs`] (bootstrap only) and not a
    /// controller or partition-leader hop. Replicas missing from the response get
    /// [`ReplicaLogDirInfo::unknown`].
    pub async fn describe_replica_log_dirs(
        &mut self,
        replicas: impl IntoIterator<Item = TopicPartitionReplica>,
    ) -> Result<Vec<(TopicPartitionReplica, ReplicaLogDirInfo)>> {
        let timeout = self.cfg.request_timeout;
        self.describe_replica_log_dirs_timeout(replicas, timeout)
            .await
    }

    /// [`Self::describe_replica_log_dirs`] with its own deadline (Java
    /// `describeReplicaLogDirs` plus `DescribeLogDirsOptions.timeoutMs`).
    ///
    /// Distinct replica brokers are queried together under `timeout`.
    pub async fn describe_replica_log_dirs_timeout(
        &mut self,
        replicas: impl IntoIterator<Item = TopicPartitionReplica>,
        timeout: Duration,
    ) -> Result<Vec<(TopicPartitionReplica, ReplicaLogDirInfo)>> {
        let replicas: Vec<TopicPartitionReplica> = replicas.into_iter().collect();
        if replicas.is_empty() {
            return Ok(Vec::new());
        }
        let mut infos: HashMap<String, HashMap<(i32, i32), ReplicaLogDirInfo>> = HashMap::new();
        let ids = replica_broker_ids(&replicas);
        if ids.len() <= 1 {
            for broker_id in ids {
                let topics = describable_topics_for_broker(&replicas, broker_id);
                let deadline = Instant::now()
                    .checked_add(timeout)
                    .ok_or_else(|| Error::protocol("DescribeLogDirs deadline overflow"))?;
                self.ensure_broker(broker_id, deadline).await?;
                let prepared = self.negotiated_on(broker_id, DESCRIBE_LOG_DIRS, 1, 5);
                let mut encoded = BytesMut::new();
                if let Some(version) = prepared {
                    encode_describe_log_dirs_request(&mut encoded, version, &topics)?;
                }
                let resp = self
                    .describe_log_dirs_with(Some(broker_id), timeout, |output, version| {
                        if prepared == Some(version) {
                            output.extend_from_slice(&encoded);
                            Ok(())
                        } else {
                            encode_describe_log_dirs_request(output, version, &topics)
                        }
                    })
                    .await?;
                remember_replica_dirs(&mut infos, &replicas, broker_id, &resp)?;
            }
        } else {
            let deadline = Instant::now()
                .checked_add(timeout)
                .ok_or_else(|| Error::protocol("DescribeLogDirs deadline overflow"))?;
            for id in &ids {
                self.ensure_broker(*id, deadline).await?;
            }
            let mut topics_of: HashMap<i32, DescribeLogDirsRequest> = HashMap::new();
            for id in &ids {
                let _ = topics_of.insert(*id, describable_topics_for_broker(&replicas, *id));
            }
            let mut prepared = HashMap::new();
            for id in &ids {
                let Some(version) = self.negotiated_on(*id, DESCRIBE_LOG_DIRS, 1, 5) else {
                    continue;
                };
                let Some(topics) = topics_of.get(id) else {
                    return Err(Error::protocol("missing DescribeLogDirs topics"));
                };
                let mut payload = BytesMut::new();
                encode_describe_log_dirs_request(&mut payload, version, topics)?;
                let _previous = prepared.insert(*id, (version, payload.freeze()));
            }
            let mut finished = self
                .exchange_leaders(&ids, deadline, |_admin, node, conn, _timeout| {
                    let version = conn.negotiated(DESCRIBE_LOG_DIRS, 1, 5).ok_or_else(|| {
                        Error::Unsupported("broker does not support DescribeLogDirs v1-5".into())
                    })?;
                    if let Some((prepared_version, payload)) = prepared.get(&node) {
                        if *prepared_version == version {
                            return Ok(LeaderFrame::ready(
                                DESCRIBE_LOG_DIRS,
                                version,
                                payload.clone(),
                            ));
                        }
                    }
                    let Some(topics) = topics_of.get(&node) else {
                        return Err(Error::protocol("missing DescribeLogDirs topics"));
                    };
                    let mut payload = BytesMut::new();
                    encode_describe_log_dirs_request(&mut payload, version, topics)?;
                    Ok(LeaderFrame::ready(
                        DESCRIBE_LOG_DIRS,
                        version,
                        payload.freeze(),
                    ))
                })
                .await;
            for broker_id in ids {
                let Some((version, body)) = finished.remove(&broker_id) else {
                    return Err(Error::Timeout);
                };
                let resp = match body {
                    Err(error) if error.is_retriable() && !matches!(error, Error::Timeout) => {
                        self.discard_node_conn(broker_id).await;
                        let topics = describable_topics_for_broker(&replicas, broker_id);
                        let prepared = self.negotiated_on(broker_id, DESCRIBE_LOG_DIRS, 1, 5);
                        let mut encoded = BytesMut::new();
                        if let Some(version) = prepared {
                            encode_describe_log_dirs_request(&mut encoded, version, &topics)?;
                        }
                        self.describe_log_dirs_with(Some(broker_id), timeout, |output, version| {
                            if prepared == Some(version) {
                                output.extend_from_slice(&encoded);
                                Ok(())
                            } else {
                                encode_describe_log_dirs_request(output, version, &topics)
                            }
                        })
                        .await?
                    }
                    Err(error) => return Err(error),
                    Ok(body) => {
                        let mut cursor = body.as_ref();
                        let response = decode_describe_log_dirs_response(&mut cursor, version)?;
                        if !cursor.is_empty() {
                            return Err(Error::protocol("trailing DescribeLogDirs response bytes"));
                        }
                        response
                    }
                };
                remember_replica_dirs(&mut infos, &replicas, broker_id, &resp)?;
            }
        }
        let mut out = Vec::with_capacity(replicas.len());
        for r in replicas {
            let info = infos
                .get(r.topic.as_str())
                .and_then(|parts| parts.get(&(r.partition, r.broker_id)))
                .cloned()
                .unwrap_or_else(ReplicaLogDirInfo::unknown);
            out.push((r, info));
        }
        Ok(out)
    }

    /// Log directories on these brokers (Java
    /// `Admin.describeLogDirs(Collection<Integer>)`).
    ///
    /// Sends DescribeLogDirs with a null topic array (all dirs) to each broker.
    /// Duplicate ids are sent once, in first-seen order. Empty input is a no-op.
    /// Unknown broker ids refresh Metadata then fail. This is not
    /// [`Self::describe_log_dirs`] (bootstrap, optional topic filter) and not
    /// [`Self::describe_replica_log_dirs`].
    pub async fn describe_broker_log_dirs(
        &mut self,
        brokers: impl IntoIterator<Item = i32>,
    ) -> Result<Vec<(i32, DescribeLogDirsResponse)>> {
        let timeout = self.cfg.request_timeout;
        self.describe_broker_log_dirs_timeout(brokers, timeout)
            .await
    }

    /// [`Self::describe_broker_log_dirs`] with its own deadline (Java
    /// `describeLogDirs` plus `DescribeLogDirsOptions.timeoutMs`).
    pub async fn describe_broker_log_dirs_timeout(
        &mut self,
        brokers: impl IntoIterator<Item = i32>,
        timeout: Duration,
    ) -> Result<Vec<(i32, DescribeLogDirsResponse)>> {
        let broker_ids: Vec<i32> = brokers.into_iter().collect();
        let ids = first_seen_i32(&broker_ids);
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        if ids.len() == 1 {
            let mut out = Vec::with_capacity(1);
            for broker_id in ids {
                let resp = self.describe_log_dirs_on(broker_id, None, timeout).await?;
                out.push((broker_id, resp));
            }
            return Ok(out);
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::protocol("DescribeLogDirs deadline overflow"))?;
        for id in &ids {
            self.ensure_broker(*id, deadline).await?;
        }
        let request = DescribeLogDirsRequest::new(None);
        let mut finished = self
            .exchange_leaders(&ids, deadline, |_admin, _node, conn, _timeout| {
                let version = conn.negotiated(DESCRIBE_LOG_DIRS, 1, 5).ok_or_else(|| {
                    Error::Unsupported("broker does not support DescribeLogDirs v1-5".into())
                })?;
                let mut payload = BytesMut::new();
                encode_describe_log_dirs_request(&mut payload, version, &request)?;
                Ok(LeaderFrame::ready(
                    DESCRIBE_LOG_DIRS,
                    version,
                    payload.freeze(),
                ))
            })
            .await;
        let mut out = Vec::with_capacity(ids.len());
        for broker_id in ids {
            let Some((version, body)) = finished.remove(&broker_id) else {
                return Err(Error::Timeout);
            };
            match body {
                Err(error) if error.is_retriable() && !matches!(error, Error::Timeout) => {
                    self.discard_node_conn(broker_id).await;
                    let resp = self.describe_log_dirs_on(broker_id, None, timeout).await?;
                    out.push((broker_id, resp));
                }
                Err(error) => return Err(error),
                Ok(body) => {
                    let mut cursor = body.as_ref();
                    let response = decode_describe_log_dirs_response(&mut cursor, version)?;
                    if !cursor.is_empty() {
                        return Err(Error::protocol("trailing DescribeLogDirs response bytes"));
                    }
                    out.push((broker_id, response));
                }
            }
        }
        Ok(out)
    }

    async fn describe_log_dirs_on(
        &mut self,
        node: i32,
        topics: Option<Vec<DescribableLogDirTopic>>,
        timeout: Duration,
    ) -> Result<DescribeLogDirsResponse> {
        self.describe_log_dirs_at(Some(node), topics, timeout).await
    }

    // The socket's handshake selects DescribeLogDirs. A replacement socket
    // negotiates again. Connection, auth, request, and retry waits share one budget.
    async fn describe_log_dirs_at(
        &mut self,
        node: Option<i32>,
        topics: Option<Vec<DescribableLogDirTopic>>,
        timeout: Duration,
    ) -> Result<DescribeLogDirsResponse> {
        let request = DescribeLogDirsRequest::new(topics);
        self.describe_log_dirs_with(node, timeout, |output, version| {
            encode_describe_log_dirs_request(output, version, &request)
        })
        .await
    }

    async fn describe_log_dirs_with(
        &mut self,
        node: Option<i32>,
        timeout: Duration,
        encode: impl Fn(&mut BytesMut, i16) -> Result<()>,
    ) -> Result<DescribeLogDirsResponse> {
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::protocol("DescribeLogDirs deadline overflow"))?;
        if let Some(node) = node {
            self.ensure_broker(node, deadline).await?;
        }
        let mut attempt = 0;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let result = async {
                if let Some(node) = node {
                    self.prepare_node_until(node, deadline).await?;
                } else {
                    self.ensure_bootstrap(deadline).await?;
                }
                let version = if let Some(node) = node {
                    self.negotiated_on(node, DESCRIBE_LOG_DIRS, 1, 5)
                } else {
                    self.negotiated(DESCRIBE_LOG_DIRS, 1, 5)
                }
                .ok_or_else(|| {
                    Error::Unsupported("broker does not support DescribeLogDirs v1-5".into())
                })?;
                let remaining = deadline.saturating_duration_since(Instant::now());
                let body = if let Some(node) = node {
                    self.roundtrip_known_node(
                        node,
                        deadline,
                        DESCRIBE_LOG_DIRS,
                        version,
                        |output| encode(output, version),
                        remaining,
                    )
                    .await?
                } else {
                    self.conn
                        .roundtrip(
                            DESCRIBE_LOG_DIRS,
                            version,
                            |output| encode(output, version),
                            remaining,
                        )
                        .await?
                };
                let mut cursor = body.as_ref();
                let response = decode_describe_log_dirs_response(&mut cursor, version)?;
                if !cursor.is_empty() {
                    return Err(Error::protocol("trailing DescribeLogDirs response bytes"));
                }
                Ok(response)
            }
            .await;
            match result {
                Err(error) if node.is_some() && error.is_retriable() => {
                    if let Some(node) = node {
                        self.drop_node_conn(node).await;
                    }
                    self.wait_retry(&mut attempt, deadline).await?;
                }
                other => return other,
            }
        }
    }

    async fn alter_replica_log_dirs_on(
        &mut self,
        node: i32,
        dirs: &AlterReplicaLogDirsRequest,
        timeout: Duration,
    ) -> Result<AlterReplicaLogDirsResponse> {
        let version = self.alter_replica_log_dirs_version.ok_or_else(|| {
            Error::Unsupported("broker does not support AlterReplicaLogDirs".into())
        })?;
        let deadline = Instant::now() + timeout;
        let mut attempt = 0u32;
        let mut encoded = BytesMut::new();
        encode_alter_replica_log_dirs_request(&mut encoded, version, dirs)?;
        loop {
            let body = {
                self.roundtrip_known_node(
                    node,
                    deadline,
                    ALTER_REPLICA_LOG_DIRS,
                    version,
                    |buf| {
                        buf.extend_from_slice(&encoded);
                        Ok(())
                    },
                    deadline.saturating_duration_since(Instant::now()),
                )
                .await
            };
            let body = match body {
                Ok(b) => b,
                Err(e) if e.is_retriable() => {
                    self.drop_node_conn(node).await;
                    self.wait_retry(&mut attempt, deadline).await?;
                    continue;
                }
                Err(e) => return Err(e),
            };
            return decode_alter_replica_log_dirs_response(&mut body.clone(), version);
        }
    }
}

fn replica_broker_ids(replicas: &[TopicPartitionReplica]) -> Vec<i32> {
    let mut ids = Vec::new();
    let mut seen = HashSet::new();
    for replica in replicas {
        if seen.insert(replica.broker_id) {
            ids.push(replica.broker_id);
        }
    }
    ids
}

fn group_alter_replica_log_dirs(
    assignment: &[(TopicPartitionReplica, String)],
) -> Vec<(i32, AlterReplicaLogDirsRequest)> {
    let broker_ids: Vec<i32> = assignment
        .iter()
        .map(|(replica, _)| replica.broker_id)
        .collect();
    let ids = first_seen_i32(&broker_ids);
    let mut grouped = Vec::with_capacity(ids.len());
    for broker_id in ids {
        grouped.push((
            broker_id,
            alter_replica_dirs_for_broker(assignment, broker_id),
        ));
    }
    grouped
}

fn alter_replica_dirs_for_broker(
    assignment: &[(TopicPartitionReplica, String)],
    broker_id: i32,
) -> AlterReplicaLogDirsRequest {
    let mut seen = HashSet::new();
    let rows = assignment
        .iter()
        .filter(|(replica, _)| replica.broker_id == broker_id)
        .map(|(replica, path)| (path.as_str(), (replica.topic.as_str(), replica.partition)))
        .filter(|row| seen.insert(*row));
    let dirs = group_by_name(rows)
        .into_iter()
        .map(|(path, rows)| AlterReplicaLogDirsDirectory {
            path: path.into(),
            topics: group_by_name(rows)
                .into_iter()
                .map(|(name, partitions)| AlterReplicaLogDirsTopic {
                    name: name.into(),
                    partitions,
                })
                .collect(),
        })
        .collect();
    AlterReplicaLogDirsRequest { dirs }
}

fn index_alter_replica_errors(
    results: &[AlterReplicaLogDirsResponseTopic],
) -> HashMap<(&str, i32), i16> {
    let mut index = HashMap::new();
    // The first wire row wins on duplicates. Walking backwards lets an
    // earlier success clear a later failure without storing successful rows.
    for result in results.iter().rev() {
        for part in result.partitions.iter().rev() {
            let key = (result.topic_name.as_str(), part.partition_index);
            if part.error_code != 0 {
                let _ = index.insert(key, part.error_code);
            } else if !index.is_empty() {
                let _ = index.remove(&key);
            }
        }
    }
    index
}

#[cfg(test)]
fn alter_replica_partition_error(
    results: &[AlterReplicaLogDirsResponseTopic],
    topic: &str,
    partition: i32,
) -> i16 {
    index_alter_replica_errors(results)
        .get(&(topic, partition))
        .copied()
        .unwrap_or(0)
}

fn record_alter_replica_errors(
    errors: &mut HashMap<TopicPartitionReplica, i16>,
    assignment: &[(TopicPartitionReplica, String)],
    broker_id: i32,
    resp: &AlterReplicaLogDirsResponse,
) {
    let index = index_alter_replica_errors(&resp.results);
    if index.is_empty() {
        return;
    }
    for (replica, _) in assignment {
        if replica.broker_id == broker_id {
            if let Some(&code) = index.get(&(replica.topic(), replica.partition)) {
                let _ = errors.insert(replica.clone(), code);
            }
        }
    }
}

fn describable_topics_for_broker(
    replicas: &[TopicPartitionReplica],
    broker_id: i32,
) -> DescribeLogDirsRequest {
    let mut seen = HashSet::new();
    let rows = replicas
        .iter()
        .filter(|replica| replica.broker_id == broker_id)
        .map(|replica| (replica.topic.as_str(), replica.partition))
        .filter(|row| seen.insert(*row));
    let topics = group_by_name(rows)
        .into_iter()
        .map(|(name, partitions)| DescribableLogDirTopic {
            name: name.into(),
            partitions,
        })
        .collect();
    DescribeLogDirsRequest {
        topics: Some(topics),
    }
}

fn note_log_dir(
    info: &mut ReplicaLogDirInfo,
    dir: &DescribeLogDirsResult,
    part: &DescribeLogDirsPartition,
) {
    if part.is_future_key {
        info.future_log_dir = Some(dir.log_dir.clone());
        info.future_offset_lag = part.offset_lag;
    } else {
        info.current_log_dir = Some(dir.log_dir.clone());
        info.current_offset_lag = part.offset_lag;
    }
}

fn index_log_dirs(results: &[DescribeLogDirsResult]) -> HashMap<(&str, i32), ReplicaLogDirInfo> {
    let mut index = HashMap::new();
    for dir in results {
        if dir.error_code != 0 {
            continue;
        }
        for topic in &dir.topics {
            for part in &topic.partitions {
                let info = index
                    .entry((topic.name.as_str(), part.partition_index))
                    .or_insert_with(ReplicaLogDirInfo::unknown);
                note_log_dir(info, dir, part);
            }
        }
    }
    index
}

fn store_replica_dir(
    infos: &mut HashMap<String, HashMap<(i32, i32), ReplicaLogDirInfo>>,
    replica: &TopicPartitionReplica,
    info: ReplicaLogDirInfo,
) {
    if let Some(parts) = infos.get_mut(replica.topic.as_str()) {
        let _ = parts.insert((replica.partition, replica.broker_id), info);
        return;
    }
    let mut parts = HashMap::new();
    let _ = parts.insert((replica.partition, replica.broker_id), info);
    let _ = infos.insert(replica.topic.clone(), parts);
}

fn remember_replica_dirs(
    infos: &mut HashMap<String, HashMap<(i32, i32), ReplicaLogDirInfo>>,
    replicas: &[TopicPartitionReplica],
    broker_id: i32,
    resp: &DescribeLogDirsResponse,
) -> Result<()> {
    if resp.error_code != 0 {
        return Err(Error::broker(resp.error_code, "DescribeLogDirs"));
    }
    let index = index_log_dirs(&resp.results);
    for replica in replicas {
        if replica.broker_id == broker_id {
            let info = index
                .get(&(replica.topic.as_str(), replica.partition))
                .cloned()
                .unwrap_or_else(ReplicaLogDirInfo::unknown);
            store_replica_dir(infos, replica, info);
        }
    }
    Ok(())
}

#[cfg(test)]
fn replica_log_dir_info_from(
    replica: &TopicPartitionReplica,
    results: &[DescribeLogDirsResult],
) -> ReplicaLogDirInfo {
    index_log_dirs(results)
        .get(&(replica.topic.as_str(), replica.partition))
        .cloned()
        .unwrap_or_else(ReplicaLogDirInfo::unknown)
}

#[cfg(test)]
mod tests;
