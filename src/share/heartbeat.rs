//! Background heartbeats.

use super::connection::retire_share_conn;
use super::topics::reuse_share_subscription_locked;
use super::versions::spoken_share_group_heartbeat;
use super::ShareGroup;
use crate::error;
use crate::net::BrokerConn;
use crate::protocol::api_keys::SHARE_GROUP_HEARTBEAT;
use crate::protocol::share::{
    decode_share_group_heartbeat_response, encode_share_group_heartbeat_request,
    ShareGroupHeartbeatRequest,
};
use parking_lot::Mutex;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

impl ShareGroup {
    pub(super) fn spawn_heartbeat(
        &self,
        mut stop: watch::Receiver<bool>,
    ) -> Arc<tokio::task::JoinHandle<()>> {
        let group_id = self.group_id.clone();
        let hb_member_id = self.hb_member_id.clone();
        let hb_err = self.hb_err.clone();
        let hb_epoch = self.hb_epoch.clone();
        let hb_topics = self.hb_topics.clone();
        let hb_assignment = self.hb_assignment.clone();
        let hb_interval_ms = self.hb_interval_ms.clone();
        let hb_deadline = self.hb_deadline.clone();
        let hb_wake = self.hb_wake.clone();
        let cfg = self.cfg.clone();
        let bootstrap_keys = self.consumer.copy_api_keys();
        let address_keys = self.consumer.copy_learned_broker_keys();
        Arc::new(tokio::spawn(async move {
            if *stop.borrow() {
                return;
            }
            let mut conn: Option<BrokerConn> = None;
            let mut remembered: Option<crate::group::KnownCoord> = None;
            let mut prior_coords = std::collections::HashMap::new();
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
                if !update_share_heartbeat_deadline(&hb_deadline, &stop, d) {
                    return;
                }
                d
            };
            let mut member_id = hb_member_id.lock().clone();
            let mut load_retried = false;
            let mut heartbeat = ShareGroupHeartbeatRequest {
                group_id: group_id.clone(),
                member_id: member_id.clone(),
                member_epoch: 0,
                rack_id: cfg.rack.clone(),
                subscribed_topic_names: None,
            };
            loop {
                if *stop.borrow() {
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
                let wake_deadline = next_hb_deadline;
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
                    _ = hb_wake.notified() => Wake::Again,
                    _ = tokio::time::sleep(sleep_duration) => Wake::Beat,
                    _ = crate::group::coordinator_lost(&mut conn) => {
                        retire_share_conn(&mut conn).await;
                        next_hb_deadline = Instant::now();
                        Wake::Beat
                    }
                };
                match wake {
                    Wake::Stop => break,
                    Wake::Again => continue,
                    Wake::Beat => {}
                }
                if Instant::now() < next_hb_deadline {
                    continue;
                }
                let deadline = Instant::now() + cfg.request_timeout;
                if !crate::group::prepare_heartbeat_coordinator(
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
                    let retry_delay = cfg.retry_backoff.max(Duration::from_millis(50));
                    next_hb_deadline = Instant::now() + retry_delay;
                    if !update_share_heartbeat_deadline(&hb_deadline, &stop, next_hb_deadline) {
                        break;
                    }
                    continue;
                };
                let epoch = hb_epoch.load(Ordering::SeqCst);
                let Ok(version) = spoken_share_group_heartbeat(c.share_group_heartbeat_version)
                else {
                    retire_share_conn(&mut conn).await;
                    hb_err.store(error::UNSUPPORTED_VERSION, Ordering::SeqCst);
                    let retry_delay = cfg.retry_backoff.max(Duration::from_millis(50));
                    next_hb_deadline = Instant::now() + retry_delay;
                    if !update_share_heartbeat_deadline(&hb_deadline, &stop, next_hb_deadline) {
                        break;
                    }
                    continue;
                };
                let timeout = deadline.saturating_duration_since(Instant::now());
                if timeout.is_zero() {
                    let retry_delay = cfg.retry_backoff.max(Duration::from_millis(50));
                    next_hb_deadline = Instant::now() + retry_delay;
                    if !update_share_heartbeat_deadline(&hb_deadline, &stop, next_hb_deadline) {
                        break;
                    }
                    continue;
                }
                crate::group::copy_member_id(&mut member_id, &hb_member_id.lock());
                crate::group::copy_member_id(&mut heartbeat.member_id, &member_id);
                heartbeat.member_epoch = epoch;
                if epoch == ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH {
                    reuse_share_subscription_locked(&mut heartbeat, &hb_topics);
                } else {
                    heartbeat.subscribed_topic_names = None;
                }
                let mut encoded = bytes::BytesMut::new();
                if encode_share_group_heartbeat_request(&mut encoded, version, &heartbeat).is_err()
                {
                    let retry_delay = cfg.retry_backoff.max(Duration::from_millis(50));
                    next_hb_deadline = Instant::now() + retry_delay;
                    if !update_share_heartbeat_deadline(&hb_deadline, &stop, next_hb_deadline) {
                        break;
                    }
                    continue;
                }
                let res = c
                    .roundtrip(
                        SHARE_GROUP_HEARTBEAT,
                        version,
                        |buf| {
                            buf.extend_from_slice(&encoded);
                            Ok(())
                        },
                        timeout,
                    )
                    .await;
                if *stop.borrow() {
                    break;
                }
                match res {
                    Ok(body) => {
                        if let Ok(resp) =
                            decode_share_group_heartbeat_response(&mut body.clone(), version)
                        {
                            if resp.error_code == error::COORDINATOR_LOAD_IN_PROGRESS
                                && !load_retried
                            {
                                load_retried = true;
                                let retry_delay = cfg.retry_backoff.max(Duration::from_millis(1));
                                next_hb_deadline = Instant::now() + retry_delay;
                                if !update_share_heartbeat_deadline(
                                    &hb_deadline,
                                    &stop,
                                    next_hb_deadline,
                                ) {
                                    break;
                                }
                            } else if crate::error::coordinator_retriable(resp.error_code) {
                                load_retried = false;
                                if let Some(current) = conn.as_ref() {
                                    remembered = Some(
                                        crate::group::KnownCoord::capture(current)
                                            .with_bootstrap_keys(&bootstrap_keys)
                                            .with_address_keys(&address_keys),
                                    );
                                }
                                retire_share_conn(&mut conn).await;
                                let retry_delay = cfg.retry_backoff.max(Duration::from_millis(50));
                                next_hb_deadline = Instant::now() + retry_delay;
                                if !update_share_heartbeat_deadline(
                                    &hb_deadline,
                                    &stop,
                                    next_hb_deadline,
                                ) {
                                    break;
                                }
                            } else {
                                load_retried = false;
                                hb_err.store(resp.error_code, Ordering::SeqCst);
                                if let Some(id) = resp.member_id.as_deref() {
                                    if !id.is_empty() && id != member_id {
                                        publish_member_id(
                                            &mut member_id,
                                            &mut hb_member_id.lock(),
                                            id,
                                        );
                                        crate::group::copy_member_id(
                                            &mut heartbeat.member_id,
                                            &member_id,
                                        );
                                    }
                                }
                                hb_epoch.store(
                                    share_heartbeat_epoch(
                                        resp.error_code,
                                        resp.member_epoch,
                                        hb_epoch.load(Ordering::SeqCst),
                                    ),
                                    Ordering::SeqCst,
                                );
                                if let Some(assignment) = resp.assignment {
                                    *hb_assignment.lock() = Some(assignment);
                                }
                                if resp.error_code == 0 {
                                    if resp.heartbeat_interval_ms <= 0 {
                                        hb_err.store(error::INVALID_REQUEST, Ordering::SeqCst);
                                        next_hb_deadline = Instant::now() + current_interval;
                                        if !update_share_heartbeat_deadline(
                                            &hb_deadline,
                                            &stop,
                                            next_hb_deadline,
                                        ) {
                                            break;
                                        }
                                    } else if let Ok(ms_u64) =
                                        u64::try_from(resp.heartbeat_interval_ms)
                                    {
                                        current_interval = Duration::from_millis(ms_u64);
                                        hb_interval_ms
                                            .store(resp.heartbeat_interval_ms, Ordering::SeqCst);
                                        next_hb_deadline = Instant::now() + current_interval;
                                        if !update_share_heartbeat_deadline(
                                            &hb_deadline,
                                            &stop,
                                            next_hb_deadline,
                                        ) {
                                            break;
                                        }
                                    } else {
                                        next_hb_deadline = Instant::now() + current_interval;
                                        if !update_share_heartbeat_deadline(
                                            &hb_deadline,
                                            &stop,
                                            next_hb_deadline,
                                        ) {
                                            break;
                                        }
                                    }
                                } else {
                                    next_hb_deadline = Instant::now() + current_interval;
                                    if !update_share_heartbeat_deadline(
                                        &hb_deadline,
                                        &stop,
                                        next_hb_deadline,
                                    ) {
                                        break;
                                    }
                                }
                            }
                        } else {
                            if let Some(current) = conn.as_ref() {
                                remembered = Some(
                                    crate::group::KnownCoord::capture(current)
                                        .with_bootstrap_keys(&bootstrap_keys)
                                        .with_address_keys(&address_keys),
                                );
                            }
                            retire_share_conn(&mut conn).await;
                            let retry_delay = cfg.retry_backoff.max(Duration::from_millis(50));
                            next_hb_deadline = Instant::now() + retry_delay;
                            if !update_share_heartbeat_deadline(
                                &hb_deadline,
                                &stop,
                                next_hb_deadline,
                            ) {
                                break;
                            }
                        }
                    }
                    Err(_) => {
                        if let Some(current) = conn.as_ref() {
                            remembered = Some(
                                crate::group::KnownCoord::capture(current)
                                    .with_bootstrap_keys(&bootstrap_keys)
                                    .with_address_keys(&address_keys),
                            );
                        }
                        retire_share_conn(&mut conn).await;
                        let retry_delay = cfg.retry_backoff.max(Duration::from_millis(50));
                        next_hb_deadline = Instant::now() + retry_delay;
                        if !update_share_heartbeat_deadline(&hb_deadline, &stop, next_hb_deadline) {
                            break;
                        }
                    }
                }
            }
        }))
    }
}

/// Stop a share heartbeat task that has been signalled, then abort it if it is still running.
pub(super) async fn finish_share_heartbeat(
    task: Arc<tokio::task::JoinHandle<()>>,
    deadline: Instant,
) {
    while !task.is_finished() && Instant::now() < deadline {
        tokio::task::yield_now().await;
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

/// Copy `id` into the local member and the heartbeat task's copy.
///
/// An empty id is ignored. An unchanged id keeps both buffers.
pub(super) fn publish_member_id(local: &mut String, shared: &mut String, id: &str) {
    if id.is_empty() {
        return;
    }
    crate::group::copy_member_id(local, id);
    crate::group::copy_member_id(shared, local);
}

#[cfg(test)]
fn share_heartbeat_subscription(epoch: i32, topics: &[String]) -> Option<Vec<String>> {
    if epoch == ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH {
        Some(topics.to_vec())
    } else {
        None
    }
}

pub(super) fn share_membership_lost(code: i16) -> bool {
    matches!(code, error::FENCED_MEMBER_EPOCH | error::UNKNOWN_MEMBER_ID)
}

fn share_heartbeat_epoch(code: i16, response_epoch: i32, current: i32) -> i32 {
    if share_membership_lost(code) {
        ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH
    } else if code == error::STALE_MEMBER_EPOCH {
        // The coordinator's epoch, including 0. A negative response epoch
        // cannot be applied, so the next heartbeat rejoins.
        if response_epoch >= 0 {
            response_epoch
        } else {
            ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH
        }
    } else if response_epoch > 0 {
        response_epoch
    } else {
        current
    }
}

fn update_share_heartbeat_deadline(
    shared: &Mutex<Option<Instant>>,
    stop: &watch::Receiver<bool>,
    next: Instant,
) -> bool {
    let mut deadline = shared.lock();
    if *stop.borrow() {
        return false;
    }
    *deadline = Some(next);
    true
}

#[cfg(test)]
mod tests;
