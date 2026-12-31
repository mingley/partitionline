//! Changing the subscription.

use super::heartbeat::finish_heartbeat_task;
use super::topics::{clone_names, collect_topics, filter_matching_topics};
use super::{ConsumerGroup, LEAVE_GROUP_REASON_UNSUBSCRIBED};
use crate::error::{Error, Result};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

impl ConsumerGroup {
    /// Leave the group and drop the subscription (Java `unsubscribe`).
    ///
    /// Heartbeats stop, fetch sessions are retired, and the assignment is
    /// cleared. Classic LeaveGroup v5 sends
    /// [`LEAVE_GROUP_REASON_UNSUBSCRIBED`]. [`Self::subscribe`] joins again
    /// with a new topic list. [`Self::leave`] after this is a no-op.
    ///
    /// Flushes queued `commitAsync` work only — does **not** auto-commit
    /// positions when [`ConsumerConfig::enable_auto_commit`](crate::ConsumerConfig::enable_auto_commit) is on (KL-02).
    pub async fn unsubscribe(&mut self) -> Result<()> {
        if self.consumer.take_wakeup() {
            return Err(Error::Wakeup);
        }
        let deadline = Instant::now() + self.cfg.request_timeout;
        self.hb_stop.send(true).unwrap_or(());
        let heartbeat = self.hb_task.take();
        if self.member_id.is_empty() {
            self.topics.clear();
            self.publish_hb_topics().await;
            self.topic_match = None;
            self.consumer.clear_assignment();
            if let Some(heartbeat) = heartbeat {
                finish_heartbeat_task(heartbeat, deadline).await;
            }
            return Ok(());
        }
        self.flush_async_commits(deadline).await;
        // KL-02: do not auto-commit on unsubscribe — poll-interval auto-commit
        // and explicit commit* are the only OffsetCommit paths for positions.
        *self.hb_deadline.lock() = None;
        if let Some(heartbeat) = heartbeat {
            // Stop the background heartbeat task before adopting a rotated member id
            // or sending the leave request, so an in-flight heartbeat cannot race
            // past leave on the coordinator.
            let remaining = deadline.saturating_duration_since(Instant::now());
            let hb_deadline = Instant::now() + (remaining / 4).min(Duration::from_millis(250));
            finish_heartbeat_task(heartbeat, hb_deadline).await;
        }
        let revoked = self.consumer.assignment();
        if self.kip848 {
            self.adopt_kip848_member_id();
        }
        let timeout = deadline.saturating_duration_since(Instant::now());
        let kip848 = self.kip848;
        let group_id = self.group_id.clone();
        let member_id = self.member_id.clone();
        let bootstrap_keys = self.consumer.copy_api_keys();
        let address_keys = self.consumer.copy_learned_broker_keys();
        let coord = &mut self.coord;
        let cfg = &self.cfg;
        let consumer = &mut self.consumer;
        let prior = &mut self.prior_coords;
        let (left, _) = tokio::join!(
            Self::leave_joined_member(
                coord,
                cfg,
                &group_id,
                &member_id,
                kip848,
                LEAVE_GROUP_REASON_UNSUBSCRIBED,
                &bootstrap_keys,
                &address_keys,
                prior,
                deadline,
            ),
            consumer.close_fetch_sessions(timeout),
        );
        left?;
        if !revoked.is_empty() {
            self.cfg.rebalance.call(&revoked, &[]);
        }
        self.consumer.clear_assignment();
        self.topics.clear();
        self.publish_hb_topics().await;
        self.topic_match = None;
        self.member_id.clear();
        self.generation_id = 0;
        self.hb_generation.store(0, Ordering::SeqCst);
        self.hb_err.store(0, Ordering::SeqCst);
        *self.hb_assignment.lock() = None;
        *self.hb_ack.lock() = None;
        self.prev_assignment.clear();
        Ok(())
    }

    /// Replace the subscription and (re)join (Java `subscribe`).
    ///
    /// If this member is already in the group, the coordinator is not left;
    /// a rejoin uses the new topic list. After [`Self::unsubscribe`], this
    /// starts a new heartbeat loop. Drops a [`Self::subscribe_matching`]
    /// predicate, if one was set.
    pub async fn subscribe(
        &mut self,
        topics: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<()> {
        self.topic_match = None;
        let topics = collect_topics(topics)?;
        self.apply_subscription(topics).await
    }

    /// Subscribe to cluster topics for which `matches` is true
    /// (Java `subscribe(Pattern)`).
    ///
    /// Names starting with `__` are skipped (Java `exclude.internal.topics`).
    /// [`Self::poll`] re-lists Metadata when [`ConsumerConfig::metadata_max_age`](crate::ConsumerConfig::metadata_max_age)
    /// has elapsed (every poll when that age is zero). [`Self::subscribe`]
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
        self.apply_subscription_within(topics, deadline).await
    }

    async fn apply_subscription(&mut self, topics: Vec<String>) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(self.cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        self.apply_subscription_within(topics, deadline).await
    }

    async fn apply_subscription_within(
        &mut self,
        topics: Vec<String>,
        deadline: Instant,
    ) -> Result<()> {
        if self.consumer.take_wakeup() {
            return Err(Error::Wakeup);
        }
        if topics == self.topics && !self.member_id.is_empty() {
            return Ok(());
        }
        let rejoining = !self.member_id.is_empty();
        if rejoining {
            if self.cfg.enable_auto_commit {
                let to_commit = self.consumer.delivered_commit_offsets();
                if !to_commit.is_empty() {
                    let timeout = deadline.saturating_duration_since(Instant::now());
                    if timeout.is_zero() {
                        return Err(Error::Timeout);
                    }
                    let consumer = &self.consumer;
                    let stale = !crate::consumer::topics_metadata_fresh(
                        topics.iter().map(String::as_str),
                        |topic| consumer.topic_metadata_fresh(topic),
                    );
                    if stale {
                        self.commit_offsets_while_refreshing(&to_commit, &topics, timeout)
                            .await?;
                    } else {
                        self.commit_metadata_offsets(to_commit, timeout).await?;
                    }
                }
            }
            let revoked = self.consumer.assignment();
            self.consumer.clear_assignment();
            if !revoked.is_empty() {
                self.cfg.rebalance.call(&revoked, &[]);
            }
            self.prev_assignment.clear();
        }
        self.topics = topics;
        self.publish_hb_topics().await;
        self.left_max_poll.store(false, Ordering::SeqCst);
        if rejoining {
            if self.kip848 {
                self.heartbeat_join_within(deadline).await?;
            } else {
                self.rejoin_within(deadline).await?;
            }
            return Ok(());
        }
        let (hb_stop, hb_rx) = watch::channel(false);
        self.hb_stop = hb_stop;
        if self.kip848 {
            self.heartbeat_join_within(deadline).await?;
            self.hb_task = Some(self.spawn_heartbeat_consumer(hb_rx));
        } else {
            self.rejoin_within(deadline).await?;
            self.hb_task = Some(self.spawn_heartbeat(hb_rx));
        }
        Ok(())
    }

    pub(super) async fn matching_topic_names_within(
        &mut self,
        deadline: Instant,
    ) -> Result<Vec<String>> {
        let Some(pred) = self.topic_match.clone() else {
            return Ok(clone_names(&self.topics));
        };
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let infos = self.consumer.list_topics_timeout(timeout).await?;
        Ok(filter_matching_topics(
            infos.into_iter().map(|info| info.topic),
            move |n| pred(n),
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
        self.apply_subscription_within(topics, deadline).await
    }
}
