//! ListOffsets requests across leaders.

use super::metadata::{cached_epoch, collect_missing_leader_names};
use super::offset_queries::require_list_offset_target;
use super::topic_partition::TopicPartition;
use super::{duration_millis_i32, Consumer};
use crate::cluster::Cluster;
use crate::error;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api_keys::{pick_version, LIST_OFFSETS};
use crate::protocol::offsets::{
    decode_list_offsets_topics_response, encode_list_offsets_named_topics,
    encode_list_offsets_request, minimum_version_for_timestamp, ListOffsetsPartitionRequest,
};
use bytes::Bytes;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

impl Consumer {
    /// ListOffsets timestamp: [`crate::EARLIEST_TIMESTAMP`] (`-2`),
    /// [`crate::LATEST_TIMESTAMP`] (`-1`), [`crate::MAX_TIMESTAMP`] (`-3`),
    /// [`crate::EARLIEST_LOCAL_TIMESTAMP`] (`-4`),
    /// [`crate::LATEST_TIERED_TIMESTAMP`] (`-5`),
    /// [`crate::EARLIEST_PENDING_UPLOAD_TIMESTAMP`] (`-6`, requires v11), or
    /// milliseconds.
    ///
    /// Waits up to
    /// [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    /// Each attempt refreshes the selected leader's range (one ApiVersions RPC);
    /// unsupported selector/isolation combinations fail explicitly. Metadata,
    /// connection, lookup and retries share that budget.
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

    /// [`Self::list_offsets`] with its own timeout.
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

    /// [`Self::list_offset`] with its own timeout.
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
                let (topics, _) = decode_list_offsets_topics_response(&mut cursor, version)?;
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
    pub(super) async fn list_offset_queries<T: AsRef<str>>(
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
                Self::group_offset_query_leaders(&self.cluster, queries, &pending, &mut slots);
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
            });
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
        });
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
    /// A missing topic is still reported.
    fn group_offset_query_leaders<T: AsRef<str>>(
        cluster: &Cluster,
        queries: &[(T, i32, i64)],
        pending: &[usize],
        slots: &mut [OffsetSlot],
    ) -> HashMap<i32, Vec<usize>> {
        let mut by_node: HashMap<i32, Vec<usize>> = HashMap::new();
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
        }
        by_node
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
        let topics = list_offset_topic_groups(queries, indexes, &self.cluster);
        let timeout = request_deadline.remaining()?;
        let mut encoded = bytes::BytesMut::new();
        encode_list_offsets_named_topics(
            &mut encoded,
            version,
            isolation,
            &topics,
            duration_millis_i32(timeout),
        )?;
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
        let read = self.read_list_offset_body(queries, indexes, version, body, slots)?;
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
            let topics = list_offset_topic_groups(queries, &indexes, &self.cluster);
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
            if let Err(error) = encode_list_offsets_named_topics(
                &mut payload,
                version,
                isolation,
                &topics,
                duration_millis_i32(timeout),
            ) {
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
                    match self.read_list_offset_body(
                        queries,
                        &flight.indexes,
                        flight.version,
                        body,
                        slots,
                    ) {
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

    pub(super) async fn exchange_list_offsets(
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

    fn read_list_offset_body<T: AsRef<str>>(
        &mut self,
        queries: &[(T, i32, i64)],
        indexes: &[usize],
        version: i16,
        body: Bytes,
        slots: &mut [OffsetSlot],
    ) -> Result<ListOffsetRead> {
        let mut cursor = body.as_ref();
        let (response, _) = decode_list_offsets_topics_response(&mut cursor, version)?;
        if !cursor.is_empty() {
            return Err(Error::protocol("trailing ListOffsets response bytes"));
        }
        let mut by_topic = crate::admin::index_listed_offsets(response);
        let mut read = ListOffsetRead {
            fenced: Vec::new(),
            fenced_indexes: Vec::new(),
            drop_conn: false,
        };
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
        }
        Ok(read)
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

pub(super) struct PreparedListOffsets {
    pub(super) node: i32,
    pub(super) api_key: i16,
    pub(super) version: i16,
    pub(super) indexes: Vec<usize>,
    pub(super) payload: Bytes,
    pub(super) uses_bootstrap: bool,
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

pub(super) struct ListOffsetFlight {
    pub(super) node: i32,
    pub(super) version: i16,
    pub(super) indexes: Vec<usize>,
    /// None if the deadline expired before the first send.
    pub(super) body: Option<Result<Bytes>>,
}

struct ListOffsetRead {
    fenced: Vec<(Arc<str>, i32)>,
    fenced_indexes: Vec<usize>,
    drop_conn: bool,
}

pub(super) struct ListedOffsets {
    pub(super) values: Vec<(i64, i64, i32)>,
    pub(super) error: Option<Error>,
}

fn prefix_failed(slots: &[OffsetSlot]) -> bool {
    for slot in slots {
        match slot {
            Some(Ok(_)) => {}
            Some(Err(_)) => return true,
            None => return false,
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

fn list_offset_topic_groups<'a, T: AsRef<str>>(
    queries: &'a [(T, i32, i64)],
    indexes: &[usize],
    cluster: &Cluster,
) -> Vec<(&'a str, Vec<ListOffsetsPartitionRequest>)> {
    let mut groups: Vec<(&str, Vec<ListOffsetsPartitionRequest>)> = Vec::new();
    // One immutable metadata image per request. Keep the epoch slice with
    // each topic's position and reuse it across adjacent partitions.
    let mut slots = HashMap::new();
    let mut last = None;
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

/// A ListOffsets reset position. Offset `-1` means the broker has no offset.
pub(crate) fn reset_position(offset: i64) -> Option<i64> {
    (offset >= 0).then_some(offset)
}

/// Find leaders to dial during metadata refresh. The missing indexes are a
/// subsequence of pending, so skip those lookups without another set of keys.
fn known_offset_nodes(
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
    }
    nodes
}

#[cfg(test)]
mod tests;
