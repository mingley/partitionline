//! Background heartbeats.

use super::coordinator::{
    coordinator_lost, rediscover_known_coord, reopen_idle_coordinator, retire_group_conn,
    KnownCoord,
};
use super::leave::leave_coordinator;
use super::reuse::{
    clear_sent_ack, copy_member_id, reuse_topic_names_locked, reuse_topic_partitions_locked,
};
use super::topics::clone_names;
use super::versions::{spoken_consumer_group_heartbeat, spoken_heartbeat, spoken_leave_group};
use super::{ConsumerGroup, LEAVE_GROUP_REASON_POLL_TIMEOUT};
use crate::consumer::{duration_millis_i32, ConsumerConfig};
use crate::error;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api::ApiVersion;
use crate::protocol::api_keys::{CONSUMER_GROUP_HEARTBEAT, HEARTBEAT, LEAVE_GROUP};
use crate::protocol::cgheartbeat::{
    decode_consumer_group_heartbeat_response, encode_consumer_group_heartbeat_request,
    ConsumerGroupHeartbeatRequest,
};
use crate::protocol::group::{
    decode_heartbeat_response, encode_heartbeat_request, encode_leave_group_request_members,
    LeaveGroupMember, COORDINATOR_GROUP,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

impl ConsumerGroup {
    pub(super) async fn publish_hb_topics(&self) {
        *self.hb_topics.lock() = clone_names(&self.topics);
    }

    pub(super) fn reject_unsupported_heartbeat(&self) -> Result<()> {
        if !self.kip848 && self.hb_err.load(Ordering::SeqCst) == error::UNSUPPORTED_VERSION {
            return Err(Error::broker(error::UNSUPPORTED_VERSION, "Heartbeat"));
        }
        Ok(())
    }

    pub(super) fn reject_sticky_classic_heartbeat(&self) -> Result<()> {
        if self.kip848 {
            return Ok(());
        }
        let code = self.hb_err.load(Ordering::SeqCst);
        if code != 0 {
            return Err(Error::broker(code, "Heartbeat"));
        }
        Ok(())
    }

    pub(super) fn spawn_heartbeat_consumer(
        &self,
        mut stop: watch::Receiver<bool>,
    ) -> Arc<tokio::task::JoinHandle<()>> {
        let group_id = self.group_id.clone();
        let hb_member_id = self.hb_member_id.clone();
        let hb_err = self.hb_err.clone();
        let hb_generation = self.hb_generation.clone();
        let hb_assignment = self.hb_assignment.clone();
        let hb_ack = self.hb_ack.clone();
        let hb_topics = self.hb_topics.clone();
        let server_assignor = self.server_assignor.clone();
        let hb_interval_ms = self.hb_interval_ms.clone();
        let hb_deadline = self.hb_deadline.clone();
        let last_poll = self.last_poll.clone();
        let left_max_poll = self.left_max_poll.clone();
        let cfg = self.cfg.clone();
        let bootstrap_keys = self.consumer.copy_api_keys();
        let address_keys = self.consumer.copy_learned_broker_keys();
        Arc::new(tokio::spawn(async move {
            let mut conn: Option<BrokerConn> = None;
            let mut remembered: Option<KnownCoord> = None;
            let mut prior_coords = HashMap::new();
            let init_ms = hb_interval_ms.load(Ordering::SeqCst);
            let mut current_interval = if let Ok(ms_u64) = u64::try_from(init_ms) {
                if ms_u64 > 0 {
                    Duration::from_millis(ms_u64)
                } else {
                    cfg.heartbeat_interval.max(Duration::from_millis(1))
                }
            } else {
                cfg.heartbeat_interval.max(Duration::from_millis(1))
            };
            // Copy first. parking_lot mutexes are not reentrant, and this task
            // starts only after join has stored a deadline.
            let existing_deadline = *hb_deadline.lock();
            let mut next_hb_deadline = if let Some(d) = existing_deadline {
                d
            } else {
                let d = Instant::now() + current_interval;
                *hb_deadline.lock() = Some(d);
                d
            };
            let mut member_id = hb_member_id.lock().clone();
            let mut heartbeat = ConsumerGroupHeartbeatRequest {
                group_id: group_id.clone(),
                member_id: member_id.clone(),
                member_epoch: 0,
                instance_id: cfg.group_instance_id.clone(),
                rack_id: cfg.rack.clone(),
                rebalance_timeout_ms: ConsumerGroupHeartbeatRequest::UNCHANGED_REBALANCE_TIMEOUT_MS,
                subscribed_topic_names: None,
                subscribed_topic_regex: None,
                server_assignor: None,
                topic_partitions: None,
            };
            loop {
                if *stop.borrow() {
                    *hb_deadline.lock() = None;
                    break;
                }
                let now = Instant::now();
                if let Some(extern_deadline) = *hb_deadline.lock() {
                    if extern_deadline > now && extern_deadline != next_hb_deadline {
                        next_hb_deadline = extern_deadline;
                        let latest_ms = hb_interval_ms.load(Ordering::SeqCst);
                        if let Ok(ms_u64) = u64::try_from(latest_ms) {
                            if ms_u64 > 0 {
                                current_interval = Duration::from_millis(ms_u64);
                            }
                        }
                    }
                }
                let mut wake_deadline = next_hb_deadline;
                if !cfg.max_poll_interval.is_zero() {
                    if let Some(t) = *last_poll.lock() {
                        let poll_deadline = t + cfg.max_poll_interval;
                        if poll_deadline < wake_deadline {
                            wake_deadline = poll_deadline;
                        }
                    }
                }
                let sleep_duration = wake_deadline.saturating_duration_since(Instant::now());
                enum Wake {
                    Stop,
                    Again,
                    Beat,
                }
                let wake = tokio::select! {
                    res = stop.changed() => {
                        if res.is_err() || *stop.borrow() {
                            Wake::Stop
                        } else {
                            Wake::Again
                        }
                    }
                    _ = tokio::time::sleep(sleep_duration) => Wake::Beat,
                    _ = coordinator_lost(&mut conn) => {
                        retire_group_conn(&mut conn).await;
                        next_hb_deadline = Instant::now();
                        Wake::Beat
                    }
                };
                match wake {
                    Wake::Stop => {
                        *hb_deadline.lock() = None;
                        break;
                    }
                    Wake::Again => continue,
                    Wake::Beat => {}
                }
                // Re-read the shared id every tick: the broker may
                // rotate it mid-session (KL03-15). An unchanged id
                // keeps the existing string.
                copy_member_id(&mut member_id, &hb_member_id.lock());
                if leave_if_max_poll(
                    &cfg,
                    &group_id,
                    &member_id,
                    true,
                    &last_poll,
                    &left_max_poll,
                    &mut conn,
                    &bootstrap_keys,
                    &mut remembered,
                    &mut prior_coords,
                )
                .await
                {
                    *hb_deadline.lock() = None;
                    break;
                }
                if Instant::now() < next_hb_deadline {
                    continue;
                }
                let deadline = Instant::now() + cfg.request_timeout;
                if !prepare_heartbeat_coordinator(
                    &mut stop,
                    &mut conn,
                    &mut remembered,
                    &mut prior_coords,
                    &cfg,
                    &group_id,
                    deadline,
                    &bootstrap_keys,
                    &address_keys,
                )
                .await
                {
                    *hb_deadline.lock() = None;
                    break;
                }
                let Some(c) = conn.as_mut() else {
                    let retry_delay = cfg.retry_backoff.max(Duration::from_millis(50));
                    next_hb_deadline = Instant::now() + retry_delay;
                    *hb_deadline.lock() = Some(next_hb_deadline);
                    continue;
                };
                let timeout = deadline.saturating_duration_since(Instant::now());
                if timeout.is_zero() {
                    let retry_delay = cfg.retry_backoff.max(Duration::from_millis(50));
                    next_hb_deadline = Instant::now() + retry_delay;
                    *hb_deadline.lock() = Some(next_hb_deadline);
                    continue;
                }
                let epoch = hb_generation.load(Ordering::SeqCst);
                let joining = epoch == ConsumerGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH;
                let rebalance_timeout_ms = if joining {
                    if cfg.max_poll_interval.is_zero() {
                        i32::MAX
                    } else {
                        duration_millis_i32(cfg.max_poll_interval)
                    }
                } else {
                    ConsumerGroupHeartbeatRequest::UNCHANGED_REBALANCE_TIMEOUT_MS
                };
                let version = c.consumer_group_heartbeat_version;
                if spoken_consumer_group_heartbeat(version).is_err() {
                    retire_group_conn(&mut conn).await;
                    hb_err.store(error::UNSUPPORTED_VERSION, Ordering::SeqCst);
                    let retry_delay = cfg.retry_backoff.max(Duration::from_millis(50));
                    next_hb_deadline = Instant::now() + retry_delay;
                    *hb_deadline.lock() = Some(next_hb_deadline);
                    continue;
                }
                copy_member_id(&mut heartbeat.member_id, &member_id);
                heartbeat.member_epoch = epoch;
                heartbeat.rebalance_timeout_ms = rebalance_timeout_ms;
                if joining {
                    heartbeat.server_assignor.clone_from(&server_assignor);
                    reuse_topic_names_locked(&mut heartbeat.subscribed_topic_names, &hb_topics);
                    if heartbeat
                        .topic_partitions
                        .as_ref()
                        .is_none_or(|parts| !parts.is_empty())
                    {
                        heartbeat.topic_partitions = Some(Vec::new());
                    }
                } else {
                    heartbeat.server_assignor = None;
                    heartbeat.subscribed_topic_names = None;
                    reuse_topic_partitions_locked(&mut heartbeat.topic_partitions, &hb_ack);
                }
                let mut encoded = bytes::BytesMut::new();
                if encode_consumer_group_heartbeat_request(&mut encoded, version, &heartbeat)
                    .is_err()
                {
                    let retry_delay = cfg.retry_backoff.max(Duration::from_millis(50));
                    next_hb_deadline = Instant::now() + retry_delay;
                    *hb_deadline.lock() = Some(next_hb_deadline);
                    continue;
                }
                if *stop.borrow() {
                    *hb_deadline.lock() = None;
                    break;
                }
                let res = c
                    .roundtrip(
                        CONSUMER_GROUP_HEARTBEAT,
                        version,
                        |buf| {
                            buf.extend_from_slice(&encoded);
                            Ok(())
                        },
                        timeout,
                    )
                    .await;
                match res {
                    Ok(body) => {
                        if let Ok(resp) =
                            decode_consumer_group_heartbeat_response(&mut body.clone(), version)
                        {
                            if error::coordinator_retriable(resp.error_code) {
                                // A loading coordinator is still the correct broker and
                                // the successful response leaves the socket reusable.
                                if resp.error_code != error::COORDINATOR_LOAD_IN_PROGRESS {
                                    if let Some(current) = conn.as_ref() {
                                        remembered = Some(
                                            KnownCoord::capture(current)
                                                .with_bootstrap_keys(&bootstrap_keys)
                                                .with_address_keys(&address_keys),
                                        );
                                    }
                                    retire_group_conn(&mut conn).await;
                                }
                                let retry_delay = cfg.retry_backoff.max(Duration::from_millis(50));
                                next_hb_deadline = Instant::now() + retry_delay;
                                *hb_deadline.lock() = Some(next_hb_deadline);
                            } else {
                                hb_err.store(resp.error_code, Ordering::SeqCst);
                                hb_generation.store(
                                    kip848_heartbeat_epoch(
                                        resp.error_code,
                                        resp.member_epoch,
                                        hb_generation.load(Ordering::SeqCst),
                                    ),
                                    Ordering::SeqCst,
                                );
                                // The broker owns member ids; adopt a
                                // rotated id for later heartbeats and
                                // the poll path (KL03-15).
                                if let Some(id) = resp.member_id.as_deref() {
                                    if id != member_id {
                                        copy_member_id(&mut member_id, id);
                                        copy_member_id(&mut heartbeat.member_id, id);
                                        copy_member_id(&mut hb_member_id.lock(), &member_id);
                                    }
                                }
                                if resp.error_code == 0 {
                                    if let Some(assignment) = resp.assignment {
                                        *hb_assignment.lock() = Some(assignment);
                                    }
                                    if joining {
                                        *hb_ack.lock() = None;
                                    } else {
                                        clear_sent_ack(&hb_ack, &heartbeat.topic_partitions);
                                    }
                                    if resp.heartbeat_interval_ms <= 0 {
                                        hb_err.store(error::INVALID_REQUEST, Ordering::SeqCst);
                                        next_hb_deadline = Instant::now() + current_interval;
                                        *hb_deadline.lock() = Some(next_hb_deadline);
                                    } else if let Ok(ms_u64) =
                                        u64::try_from(resp.heartbeat_interval_ms)
                                    {
                                        current_interval = Duration::from_millis(ms_u64);
                                        hb_interval_ms
                                            .store(resp.heartbeat_interval_ms, Ordering::SeqCst);
                                        next_hb_deadline = Instant::now() + current_interval;
                                        *hb_deadline.lock() = Some(next_hb_deadline);
                                    } else {
                                        next_hb_deadline = Instant::now() + current_interval;
                                        *hb_deadline.lock() = Some(next_hb_deadline);
                                    }
                                } else {
                                    next_hb_deadline = Instant::now() + current_interval;
                                    *hb_deadline.lock() = Some(next_hb_deadline);
                                }
                            }
                        } else {
                            // Undecodable bytes are a broker protocol
                            // violation, not a blip: mark it so poll
                            // surfaces it instead of spinning
                            // silently. Transport failures below stay
                            // silent-retry by design (KL03-15).
                            if let Some(current) = conn.as_ref() {
                                remembered = Some(
                                    KnownCoord::capture(current)
                                        .with_bootstrap_keys(&bootstrap_keys)
                                        .with_address_keys(&address_keys),
                                );
                            }
                            hb_err.store(error::INVALID_REQUEST, Ordering::SeqCst);
                            retire_group_conn(&mut conn).await;
                            let retry_delay = cfg.retry_backoff.max(Duration::from_millis(50));
                            next_hb_deadline = Instant::now() + retry_delay;
                            *hb_deadline.lock() = Some(next_hb_deadline);
                        }
                    }
                    Err(_) => {
                        if let Some(current) = conn.as_ref() {
                            remembered = Some(
                                KnownCoord::capture(current)
                                    .with_bootstrap_keys(&bootstrap_keys)
                                    .with_address_keys(&address_keys),
                            );
                        }
                        retire_group_conn(&mut conn).await;
                        let retry_delay = cfg.retry_backoff.max(Duration::from_millis(50));
                        next_hb_deadline = Instant::now() + retry_delay;
                        *hb_deadline.lock() = Some(next_hb_deadline);
                    }
                }
            }
        }))
    }

    pub(super) fn spawn_heartbeat(
        &self,
        mut stop: watch::Receiver<bool>,
    ) -> Arc<tokio::task::JoinHandle<()>> {
        let group_id = self.group_id.clone();
        let member_id = self.member_id.clone();
        let hb_err = self.hb_err.clone();
        let hb_generation = self.hb_generation.clone();
        let last_poll = self.last_poll.clone();
        let left_max_poll = self.left_max_poll.clone();
        let cfg = self.cfg.clone();
        let bootstrap_keys = self.consumer.copy_api_keys();
        let address_keys = self.consumer.copy_learned_broker_keys();
        Arc::new(tokio::spawn(async move {
            let mut conn: Option<BrokerConn> = None;
            let mut remembered: Option<KnownCoord> = None;
            let mut prior_coords = HashMap::new();
            let mut tick =
                tokio::time::interval(cfg.heartbeat_interval.max(Duration::from_millis(1)));
            loop {
                if *stop.borrow() {
                    break;
                }
                enum Wake {
                    Stop,
                    Again,
                    Beat,
                }
                let wake = tokio::select! {
                    res = stop.changed() => {
                        if res.is_err() || *stop.borrow() {
                            Wake::Stop
                        } else {
                            Wake::Again
                        }
                    }
                    _ = tick.tick() => Wake::Beat,
                    _ = coordinator_lost(&mut conn) => {
                        retire_group_conn(&mut conn).await;
                        Wake::Beat
                    }
                };
                match wake {
                    Wake::Stop => break,
                    Wake::Again => continue,
                    Wake::Beat => {}
                }
                if leave_if_max_poll(
                    &cfg,
                    &group_id,
                    &member_id,
                    false,
                    &last_poll,
                    &left_max_poll,
                    &mut conn,
                    &bootstrap_keys,
                    &mut remembered,
                    &mut prior_coords,
                )
                .await
                {
                    break;
                }
                let deadline = Instant::now() + cfg.request_timeout;
                if !prepare_heartbeat_coordinator(
                    &mut stop,
                    &mut conn,
                    &mut remembered,
                    &mut prior_coords,
                    &cfg,
                    &group_id,
                    deadline,
                    &bootstrap_keys,
                    &address_keys,
                )
                .await
                {
                    break;
                }
                let Some(c) = conn.as_mut() else {
                    continue;
                };
                let timeout = deadline.saturating_duration_since(Instant::now());
                if timeout.is_zero() {
                    continue;
                }
                let generation = hb_generation.load(Ordering::SeqCst);
                let Ok(version) = spoken_heartbeat(c.heartbeat_version) else {
                    // A coordinator that joined us and then omits Heartbeat
                    // cannot keep the member alive. Drop the socket and
                    // surface the miss; the next successful heartbeat
                    // stores error 0 and clears it.
                    retire_group_conn(&mut conn).await;
                    hb_err.store(error::UNSUPPORTED_VERSION, Ordering::SeqCst);
                    continue;
                };
                if *stop.borrow() {
                    break;
                }
                let res = c
                    .roundtrip(
                        HEARTBEAT,
                        version,
                        |buf| {
                            encode_heartbeat_request(
                                buf,
                                version,
                                &group_id,
                                generation,
                                &member_id,
                                cfg.group_instance_id.as_deref(),
                            )
                        },
                        timeout,
                    )
                    .await;
                match res {
                    Ok(body) => {
                        if let Ok((err, ..)) = decode_heartbeat_response(&mut body.clone(), version)
                        {
                            if error::coordinator_retriable(err) {
                                // Retry a loading coordinator on its live socket.
                                // Other coordinator errors still trigger rediscovery.
                                if err != error::COORDINATOR_LOAD_IN_PROGRESS {
                                    if let Some(current) = conn.as_ref() {
                                        remembered = Some(
                                            KnownCoord::capture(current)
                                                .with_bootstrap_keys(&bootstrap_keys)
                                                .with_address_keys(&address_keys),
                                        );
                                    }
                                    retire_group_conn(&mut conn).await;
                                }
                            } else {
                                hb_err.store(err, Ordering::SeqCst);
                            }
                        }
                    }
                    Err(_) => {
                        if let Some(current) = conn.as_ref() {
                            remembered = Some(
                                KnownCoord::capture(current)
                                    .with_bootstrap_keys(&bootstrap_keys)
                                    .with_address_keys(&address_keys),
                            );
                        }
                        retire_group_conn(&mut conn).await;
                    }
                }
            }
        }))
    }
}

/// Return false if shutdown interrupts the worker's private coordinator lookup.
/// No heartbeat has been sent yet. Once sent, its response must still be handled
/// before leave so a KIP-848 member ID rotation is observed.
#[expect(
    clippy::too_many_arguments,
    reason = "group and share heartbeat loops share the same coordinator and per-address version caches"
)]
pub(crate) async fn prepare_heartbeat_coordinator(
    stop: &mut watch::Receiver<bool>,
    conn: &mut Option<BrokerConn>,
    remembered: &mut Option<KnownCoord>,
    prior: &mut HashMap<String, KnownCoord>,
    cfg: &ConsumerConfig,
    group_id: &str,
    deadline: Instant,
    bootstrap_keys: &[ApiVersion],
    address_keys: &HashMap<String, Vec<ApiVersion>>,
) -> bool {
    let lookup = async {
        if conn.is_none() {
            if let Some(known) = remembered.take() {
                *conn = Box::pin(rediscover_known_coord(
                    cfg,
                    group_id,
                    COORDINATOR_GROUP,
                    &known,
                    prior,
                ))
                .await
                .ok();
            }
        }
        reopen_idle_coordinator(
            conn,
            cfg,
            group_id,
            deadline,
            bootstrap_keys,
            address_keys,
            prior,
        )
        .await;
    };
    tokio::select! {
        biased;
        _ = stop.wait_for(|stopped| *stopped) => false,
        () = lookup => true,
    }
}

/// Stop a heartbeat task that has been signalled, then abort it if it is still running.
pub(super) async fn finish_heartbeat_task(
    task: Arc<tokio::task::JoinHandle<()>>,
    deadline: Instant,
) {
    let mut yields = 0u32;
    while !task.is_finished() && Instant::now() < deadline {
        if yields < 8 {
            yields = yields.saturating_add(1);
            tokio::task::yield_now().await;
        } else {
            let remaining = deadline.saturating_duration_since(Instant::now());
            tokio::time::sleep(remaining.min(Duration::from_millis(1))).await;
        }
    }
    if !task.is_finished() {
        task.abort();
    }
    let mut turns = 0u32;
    while !task.is_finished() && turns < 8 {
        turns = turns.saturating_add(1);
        tokio::task::yield_now().await;
    }
    // The abort drops the coordinator when the task is polled. The idle watch
    // then has to run before the broker sees that close.
    crate::net::settle_closed_socket().await;
}

#[expect(
    clippy::too_many_arguments,
    reason = "max poll leave carries the open coordinator and its learned versions"
)]
async fn leave_if_max_poll(
    cfg: &ConsumerConfig,
    group_id: &str,
    member_id: &str,
    kip848: bool,
    last_poll: &parking_lot::Mutex<Option<Instant>>,
    left: &AtomicBool,
    conn: &mut Option<BrokerConn>,
    bootstrap_keys: &[ApiVersion],
    remembered: &mut Option<KnownCoord>,
    prior: &mut HashMap<String, KnownCoord>,
) -> bool {
    if left.load(Ordering::SeqCst) {
        return true;
    }
    if cfg.max_poll_interval.is_zero() {
        return false;
    }
    let expired = last_poll
        .lock()
        .is_some_and(|t| t.elapsed() > cfg.max_poll_interval);
    if !expired {
        return false;
    }
    left.store(true, Ordering::SeqCst);
    let deadline = Instant::now() + cfg.request_timeout;
    if conn.is_none() {
        if let Some(known) = remembered.take() {
            *conn = Box::pin(rediscover_known_coord(
                cfg,
                group_id,
                COORDINATOR_GROUP,
                &known,
                prior,
            ))
            .await
            .ok();
        }
    }
    if conn.is_none() {
        *conn = leave_coordinator(cfg, group_id, deadline, bootstrap_keys, prior).await;
    }
    if let Some(c) = conn.as_mut() {
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return true;
        }
        if kip848 {
            let version = c.consumer_group_heartbeat_version;
            if spoken_consumer_group_heartbeat(version).is_ok() {
                let req = ConsumerGroupHeartbeatRequest {
                    group_id: group_id.to_string(),
                    member_id: member_id.to_string(),
                    member_epoch: ConsumerGroupHeartbeatRequest::leave_group_epoch(
                        cfg.group_instance_id.as_deref(),
                    ),
                    instance_id: cfg.group_instance_id.clone(),
                    rack_id: cfg.rack.clone(),
                    rebalance_timeout_ms:
                        ConsumerGroupHeartbeatRequest::UNCHANGED_REBALANCE_TIMEOUT_MS,
                    subscribed_topic_names: None,
                    subscribed_topic_regex: None,
                    server_assignor: None,
                    topic_partitions: None,
                };
                let mut encoded = bytes::BytesMut::new();
                if encode_consumer_group_heartbeat_request(&mut encoded, version, &req).is_ok() {
                    drop(
                        c.roundtrip(
                            CONSUMER_GROUP_HEARTBEAT,
                            version,
                            |buf| {
                                buf.extend_from_slice(&encoded);
                                Ok(())
                            },
                            timeout,
                        )
                        .await,
                    );
                }
            }
        } else if let Ok(version) = spoken_leave_group(c.leave_group_version) {
            let gid = group_id.to_string();
            let members = [LeaveGroupMember {
                member_id: member_id.to_string(),
                group_instance_id: cfg.group_instance_id.clone(),
                reason: Some(LEAVE_GROUP_REASON_POLL_TIMEOUT.into()),
            }];
            drop(
                c.roundtrip(
                    LEAVE_GROUP,
                    version,
                    |buf| encode_leave_group_request_members(buf, version, &gid, &members),
                    timeout,
                )
                .await,
            );
        }
    }
    true
}

pub(super) enum ClassicHeartbeat {
    Ready,
    Rejoin,
    Failed,
}

pub(super) fn kip848_heartbeat_epoch(code: i16, response_epoch: i32, current: i32) -> i32 {
    if matches!(code, error::FENCED_MEMBER_EPOCH | error::UNKNOWN_MEMBER_ID) {
        ConsumerGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH
    } else if code == error::STALE_MEMBER_EPOCH {
        // The coordinator's epoch, including 0. A negative response epoch
        // cannot be applied, so the next heartbeat rejoins.
        if response_epoch >= 0 {
            response_epoch
        } else {
            ConsumerGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH
        }
    } else if response_epoch > 0 {
        response_epoch
    } else {
        current
    }
}

pub(super) fn classic_heartbeat(code: i16) -> ClassicHeartbeat {
    match code {
        0 => ClassicHeartbeat::Ready,
        error::REBALANCE_IN_PROGRESS | error::ILLEGAL_GENERATION | error::UNKNOWN_MEMBER_ID => {
            ClassicHeartbeat::Rejoin
        }
        _ => ClassicHeartbeat::Failed,
    }
}

#[cfg(test)]
mod tests;
