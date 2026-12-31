//! Changing the subscription.

use super::connection::discard_share_sockets;
use super::heartbeat::finish_share_heartbeat;
use super::ShareGroup;
use crate::error::{Error, Result};
use crate::group::collect_topics;
use crate::protocol::share::ShareGroupHeartbeatRequest;
use crate::Uuid;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::watch;

impl ShareGroup {
    /// Leave the share group and drop the subscription (Java `unsubscribe`).
    ///
    /// Heartbeats stop and the assignment is cleared. [`Self::subscribe`] joins
    /// again with a new topic list. [`Self::leave`] after this is a no-op.
    pub async fn unsubscribe(&mut self) -> Result<()> {
        if self.consumer.take_wakeup() {
            return Err(Error::Wakeup);
        }
        let deadline = Instant::now() + self.cfg.request_timeout;
        self.hb_stop.send(true).unwrap_or(());
        let heartbeat = self.hb_task.take();
        if self.member_id.is_empty() {
            self.topic_match = None;
            self.topics.clear();
            self.publish_hb_topics().await;
            self.assigned.clear();
            self.topic_ids.clear();
            self.share_epochs.clear();
            discard_share_sockets(&mut self.share_conns).await;
            self.acquisitions.clear();
            self.pending_delivery.clear();
            *self.hb_assignment.lock() = None;
            *self.hb_deadline.lock() = None;
            self.hb_interval_ms.store(0, Ordering::SeqCst);
            if let Some(heartbeat) = heartbeat {
                finish_share_heartbeat(heartbeat, deadline).await;
            }
            return Ok(());
        }
        self.topic_match = None;
        *self.hb_deadline.lock() = None;
        self.hb_interval_ms.store(0, Ordering::SeqCst);
        self.finish_inflight_share_fetches(deadline).await;
        let (set, prepare_error) = self.spawn_final_share_acks(deadline).await;
        let close = Self::finish_final_share_acks(set, prepare_error);
        let leave = self.leave_coordinator(deadline);
        let (close, leave) = tokio::join!(close, leave);
        self.assigned.clear();
        self.topics.clear();
        self.publish_hb_topics().await;
        self.topic_ids.clear();
        self.share_epochs.clear();
        self.member_id.clear();
        self.hb_member_id.lock().clear();
        *self.hb_assignment.lock() = None;
        self.member_epoch = ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH;
        self.hb_epoch.store(
            ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH,
            Ordering::SeqCst,
        );
        self.hb_err.store(0, Ordering::SeqCst);
        if let Some(heartbeat) = heartbeat {
            finish_share_heartbeat(heartbeat, deadline).await;
        }
        close.and(leave)
    }

    /// Replace the subscription and (re)join (Java `subscribe`).
    ///
    /// If this member is already in the group, the coordinator is not left;
    /// a join heartbeat uses the new topic list. After [`Self::unsubscribe`],
    /// this starts a new heartbeat loop.
    pub async fn subscribe(
        &mut self,
        topics: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<()> {
        let topics = collect_topics(topics)?;
        self.topic_match = None;
        self.apply_topics(topics).await
    }

    /// [`Self::subscribe`] with a topic predicate (Java `subscribe(Pattern)`).
    ///
    /// Names starting with `__` are skipped. [`Self::poll`] re-lists Metadata
    /// when [`ConsumerConfig::metadata_max_age`](crate::ConsumerConfig::metadata_max_age) has elapsed. [`Self::subscribe`]
    /// with an explicit list drops the predicate.
    pub async fn subscribe_matching(
        &mut self,
        matches: impl Fn(&str) -> bool + Send + Sync + 'static,
    ) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(self.cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        self.topic_match = Some(Arc::new(matches));
        let topics = self.matching_topic_names_within(deadline).await?;
        self.last_match_refresh = Instant::now();
        self.apply_topics_within(topics, deadline).await
    }

    async fn apply_topics(&mut self, topics: Vec<String>) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(self.cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        self.apply_topics_within(topics, deadline).await
    }

    async fn apply_topics_within(&mut self, topics: Vec<String>, deadline: Instant) -> Result<()> {
        if self.consumer.take_wakeup() {
            return Err(Error::Wakeup);
        }
        if topics == self.topics && !self.member_id.is_empty() {
            return Ok(());
        }
        let rejoining = !self.member_id.is_empty();
        if rejoining && self.share_close_sockets_are_open() {
            // Final acknowledgements use the leader sockets. Metadata for the
            // new names uses the member socket, so both fit in one budget.
            self.finish_inflight_share_fetches(deadline).await;
            let (set, prepare_error) = self.spawn_final_share_acks(deadline).await;
            let close = Self::finish_final_share_acks(set, prepare_error);
            let refresh = Self::refresh_topic_names_within(&mut self.consumer, &topics, deadline);
            let (close, refresh) = tokio::join!(close, refresh);
            close?;
            self.assigned.clear();
            self.topic_ids.clear();
            self.topics = topics;
            self.publish_hb_topics().await;
            refresh?;
            self.heartbeat_join_within(deadline).await?;
            return Ok(());
        }
        if rejoining {
            // Idle leader sockets are dialed again before the final
            // acknowledgement. That handshake, a stale metadata load, and an
            // idle coordinator reconnect use different sockets.
            let open: Vec<i32> = self
                .share_epochs
                .iter()
                .filter(|(_, epoch)| **epoch > 0)
                .map(|(node, _)| *node)
                .collect();
            let consumer = &self.consumer;
            let metadata_stale = !crate::consumer::topics_metadata_fresh(
                topics.iter().map(String::as_str),
                |topic| consumer.topic_metadata_fresh(topic),
            );
            let coord_idle = self.coord.idle_expired(self.cfg.connections_max_idle);
            let targets = if (metadata_stale || coord_idle) && !open.is_empty() {
                self.share_dial_targets(&open).await
            } else {
                Vec::new()
            };
            if !targets.is_empty() {
                let known = coord_idle.then(|| crate::group::KnownCoord::capture(&self.coord));
                let cfg = self.cfg.clone();
                let wakeup = self.consumer.wakeup_flag();
                let wakeup_rx = self.consumer.subscribe_wakeup();
                let opened = Self::open_share_dials(
                    self.share_dial_config(),
                    targets,
                    deadline,
                    wakeup,
                    wakeup_rx,
                );
                let refreshed =
                    Self::refresh_topic_names_within(&mut self.consumer, &topics, deadline);
                let coord_opened = async move {
                    match known {
                        Some(known) => crate::group::connect_known_coord(&cfg, &known).await.ok(),
                        None => None,
                    }
                };
                let (opened, refreshed, coord_opened) =
                    tokio::join!(opened, refreshed, coord_opened);
                self.store_opened_share_dials(opened);
                if let Some(conn) = coord_opened {
                    self.coord = conn;
                }
                self.close_share_session(deadline).await?;
                self.assigned.clear();
                self.topic_ids.clear();
                self.share_epochs.clear();
                self.topics = topics;
                self.publish_hb_topics().await;
                refreshed?;
                self.heartbeat_join_within(deadline).await?;
                return Ok(());
            }
            self.close_share_session(deadline).await?;
            self.assigned.clear();
            self.topic_ids.clear();
            self.share_epochs.clear();
        }
        self.topics = topics;
        self.publish_hb_topics().await;
        if rejoining {
            self.heartbeat_join_within(deadline).await?;
            return Ok(());
        }
        self.member_id = Uuid::random_uuid().to_string();
        *self.hb_member_id.lock() = self.member_id.clone();
        let (hb_stop, hb_rx) = watch::channel(false);
        self.hb_stop = hb_stop;
        self.heartbeat_join_within(deadline).await?;
        self.hb_task = Some(self.spawn_heartbeat(hb_rx));
        Ok(())
    }

    pub(super) async fn matching_topic_names_within(
        &mut self,
        deadline: Instant,
    ) -> Result<Vec<String>> {
        let Some(pred) = self.topic_match.clone() else {
            return Ok(crate::group::clone_names(&self.topics));
        };
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let infos = self.consumer.list_topics_timeout(timeout).await?;
        Ok(crate::group::filter_matching_topics(
            infos.iter().map(|i| i.topic.as_str()),
            |n| pred(n),
        ))
    }

    pub(super) async fn maybe_refresh_matching(&mut self) -> Result<()> {
        if self.topic_match.is_none() {
            return Ok(());
        }
        let age = self.cfg.metadata_max_age;
        if !age.is_zero() && self.last_match_refresh.elapsed() < age {
            return Ok(());
        }
        let deadline = Instant::now()
            .checked_add(self.cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        let topics = self.matching_topic_names_within(deadline).await?;
        self.last_match_refresh = Instant::now();
        self.apply_topics_within(topics, deadline).await
    }
}
