//! Polling and automatic commits.

use super::commit::{clone_delivered_positions, retain_interval_commits};
use super::heartbeat::{classic_heartbeat, ClassicHeartbeat};
use super::offset_topics::refill_shared_offset_topics;
use super::ConsumerGroup;
use crate::consumer::{ConsumerRecords, OffsetAndMetadata, TopicPartition};
use crate::error;
use crate::error::{Error, Result};
use crate::group::offsets;
use crate::protocol::group::{decode_offset_commit_response, COORDINATOR_GROUP};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

impl ConsumerGroup {
    /// Fetch the current assignment. Rejoins on a classic rebalance.
    ///
    /// Returns [`ConsumerRecords`], which indexes like a slice of
    /// [`crate::FetchedRecord`].
    ///
    /// When [`ConsumerConfig::enable_auto_commit`](crate::ConsumerConfig::enable_auto_commit) is on and the interval has
    /// elapsed, commits previously delivered records. The batch about to be
    /// returned is not committed until a subsequent poll (KL03-07). Leave/close/unsubscribe
    /// do **not** auto-commit positions (KL-02); only this poll-interval path and
    /// explicit `commit*` APIs store offsets.
    ///
    /// Returns [`Error::MaxPollInterval`] if this member did not poll within
    /// [`ConsumerConfig::max_poll_interval`](crate::ConsumerConfig::max_poll_interval). The heartbeat thread also leaves
    /// the group when that happens.
    ///
    /// Not subscribed is Java `IllegalStateException` (`Consumer is not
    /// subscribed to any topics or assigned any partitions`).
    #[cfg_attr(feature = "tracing", tracing::instrument(skip(self)))]
    pub async fn poll(&mut self) -> Result<ConsumerRecords> {
        self.poll_fetch(None).await
    }

    /// Poll with its own `fetch.max.wait.ms` (Java `poll(Duration)`).
    ///
    /// Not subscribed is the same Java `IllegalStateException` as [`Self::poll`].
    pub async fn poll_timeout(&mut self, timeout: Duration) -> Result<ConsumerRecords> {
        self.poll_fetch(Some(timeout)).await
    }

    async fn poll_fetch(&mut self, wait: Option<Duration>) -> Result<ConsumerRecords> {
        if self.consumer.take_wakeup() {
            return Err(Error::Wakeup);
        }
        if self.left_max_poll.load(Ordering::SeqCst) {
            return Err(Error::MaxPollInterval);
        }
        self.check_max_poll_interval()?;
        if self.topics.is_empty() && self.topic_match.is_none() {
            return Err(crate::consumer::reject_java_no_subscription_or_assignment());
        }
        self.maybe_refresh_matching().await?;
        self.reject_unsupported_heartbeat()?;
        let force = std::mem::replace(&mut self.rebalance_needed, false);
        if self.kip848 {
            self.check_kip848_membership().await?;
            self.apply_pending_assignment().await?;
            if force {
                self.rebalance_reason = None;
                self.heartbeat_join().await?;
            }
        } else {
            let code = self.hb_err.load(Ordering::SeqCst);
            if code == error::FENCED_INSTANCE_ID {
                return Err(Error::broker(code, "Heartbeat"));
            }
            if force || matches!(classic_heartbeat(code), ClassicHeartbeat::Rejoin) {
                self.rejoin().await?;
            } else if matches!(classic_heartbeat(code), ClassicHeartbeat::Failed) {
                return Err(Error::broker(code, "Heartbeat"));
            }
        }
        let flush_deadline = Instant::now() + self.cfg.request_timeout;
        self.flush_async_commits(flush_deadline).await;
        let recs = self.fetch_while_interval_commits(wait).await?;
        if !recs.is_empty()
            && self.cfg.enable_auto_commit
            && self.cfg.auto_commit_interval.is_zero()
        {
            if let Err(error) = self.commit().await {
                self.consumer.restore_fetched(recs);
                return Err(error);
            }
        }
        if !recs.is_empty() {
            self.snapshot_delivered_positions();
        }
        Ok(self.consumer.deliver_consumed(recs))
    }

    /// Fetch while a due interval commit is in flight.
    ///
    /// The commit uses the group coordinator. The fetch uses the leader
    /// sockets, so one slow commit does not hold the records. A failed
    /// commit puts any fetched batch back in front of the buffer.
    async fn fetch_while_interval_commits(
        &mut self,
        wait: Option<Duration>,
    ) -> Result<ConsumerRecords> {
        // Decide once. If the interval expires between two clock reads, a
        // classic commit must not slip into the serial fallback for v10 or interceptors.
        if !self.cfg.enable_auto_commit
            || self.cfg.auto_commit_interval.is_zero()
            || self.last_auto_commit.elapsed() < self.cfg.auto_commit_interval
        {
            return self.consumer.fetch_for_group(wait).await;
        }
        let Some(positions) = self.last_delivered_positions.as_deref() else {
            return self.consumer.fetch_for_group(wait).await;
        };
        let mut to_commit = clone_delivered_positions(positions);
        retain_interval_commits(
            &mut to_commit,
            &self.last_delivered_topic_ids,
            |topic, partition| self.consumer.is_assigned(topic, partition),
            |topic, partition| self.consumer.assigned_topic_id(topic, partition),
        )
        .await;
        if to_commit.is_empty() {
            return self.consumer.fetch_for_group(wait).await;
        }
        if self.coord.offset_commit_version == 10 || !self.cfg.interceptors.is_empty() {
            self.commit_interval_before_fetch(&to_commit).await?;
            self.last_auto_commit = Instant::now();
            return self.consumer.fetch_for_group(wait).await;
        }
        let timeout = self.cfg.request_timeout;
        let mut topics = std::mem::take(&mut self.classic_commit_topics);
        refill_shared_offset_topics(&mut topics, &to_commit, |topic, partition| {
            self.auto_commit_epoch(topic, partition)
        });
        if topics.is_empty() {
            self.classic_commit_topics = topics;
            return self.consumer.fetch_for_group(wait).await;
        }
        let generation_id = self.generation_id;
        let group_id = self.group_id.clone();
        let member_id = self.member_id.clone();
        let instance = self.cfg.group_instance_id.clone();
        let bootstrap_keys = self.consumer.copy_api_keys();
        let address_keys = self.consumer.copy_learned_broker_keys();
        let coord = &mut self.coord;
        let cfg = &self.cfg;
        let consumer = &mut self.consumer;
        let prior = &mut self.prior_coords;
        let request = offsets::LegacyOffsetRequest::Commit {
            group_id: &group_id,
            generation: generation_id,
            member_id: &member_id,
            instance: instance.as_deref(),
            topics: &topics,
        };
        // Both operations stay live across the join. Keep their state off the
        // caller's stack when a poll overlaps an interval commit with a fetch.
        let (committed, fetched) = tokio::join!(
            Box::pin(offsets::coord_offsets_typed(
                coord,
                cfg,
                &group_id,
                COORDINATOR_GROUP,
                &request,
                &bootstrap_keys,
                &address_keys,
                prior,
                timeout,
            )),
            Box::pin(consumer.fetch_for_group(wait)),
        );
        self.classic_commit_topics = topics;
        let (version, body) = match committed {
            Ok(committed) => committed,
            Err(error) => {
                if let Ok(recs) = fetched {
                    self.consumer.restore_fetched(recs);
                }
                return Err(error);
            }
        };
        let err = match decode_offset_commit_response(&mut body.clone(), version) {
            Ok(err) => err,
            Err(error) => {
                if let Ok(recs) = fetched {
                    self.consumer.restore_fetched(recs);
                }
                return Err(error);
            }
        };
        self.note_commit(err == 0);
        if err != 0 {
            if let Ok(recs) = fetched {
                self.consumer.restore_fetched(recs);
            }
            return Err(Error::broker(err, "OffsetCommit"));
        }
        self.last_auto_commit = Instant::now();
        fetched
    }

    async fn commit_interval_before_fetch(
        &mut self,
        positions: &[(Arc<str>, i32, i64)],
    ) -> Result<()> {
        let timeout = self.cfg.request_timeout;
        if self.cfg.interceptors.is_empty() {
            return self.commit_shared_positions(positions, timeout).await;
        }
        let mut owned = Vec::with_capacity(positions.len());
        for (topic, partition, offset) in positions {
            let epoch = self.auto_commit_epoch(topic, *partition);
            owned.push((
                TopicPartition::new(topic.as_ref(), *partition),
                OffsetAndMetadata::from_wire(*offset, epoch, String::new()),
            ));
        }
        self.commit_with_metadata_timeout(owned, timeout).await
    }

    fn check_max_poll_interval(&self) -> Result<()> {
        let interval = self.cfg.max_poll_interval;
        let mut last = self.last_poll.lock();
        if !interval.is_zero() {
            if let Some(t) = *last {
                if t.elapsed() > interval {
                    return Err(Error::MaxPollInterval);
                }
            }
        }
        *last = Some(Instant::now());
        Ok(())
    }
}
