//! Applying a ShareFetch reply.

use super::acknowledge::share_partition_set;
use super::acquisition::{acquisition_at, remember_acquisition, Acquisition};
use super::delivery::{
    park_record_buf, reserve_share_delivery, share_delivery_accounted_bytes, take_record_buf,
};
use super::fetch::DecodedShareFetch;
use super::leader_plan::{
    index_share_leader_patches, remember_share_leader_patch, share_leader_moved, share_leader_patch,
};
use super::offset_tracker::note_share_offset;
use super::record::ShareRecord;
use super::topics::{index_share_topic_ids, share_topic_name_from_index};
use super::versions::{
    share_ack_ownership_lost, share_fetch_session_reset, share_leader_retriable,
    share_session_reset,
};
use super::ShareGroup;
use crate::error::{Error, Result};
use crate::protocol::records::TimestampType;
use crate::share::acquired;
use std::time::{Duration, Instant};

impl ShareGroup {
    pub(super) async fn apply_decoded_share_fetch(
        &mut self,
        fetch: DecodedShareFetch<'_>,
    ) -> Result<()> {
        let DecodedShareFetch {
            node,
            version,
            by_id,
            fetched,
            lock_timeout,
            error_code,
            decoded_bytes,
            remaining,
        } = fetch;
        if error_code != 0 {
            let error = Error::broker(error_code, "ShareFetch");
            if share_fetch_session_reset(&error) || share_leader_retriable(&error) {
                if share_leader_retriable(&error) {
                    self.note_share_redial(node);
                }
                self.reset_node_session(node).await;
            } else {
                self.advance_node_epoch(node);
            }
            return Err(error);
        }
        // A well-formed response consumed this epoch even when a later
        // partition outcome fails. Initial sessions must also be closable.
        self.advance_node_epoch(node);
        if version >= 1 {
            self.acquisition_lock_timeout_ms = Some(lock_timeout);
        }
        let received_at = Instant::now();
        let expiry = if version >= 1 {
            if fetched
                .iter()
                .any(|t| t.partitions.iter().any(|p| !p.acquired.is_empty()))
                && lock_timeout <= 0
            {
                self.reset_node_session(node).await;
                return Err(Error::protocol(
                    "non-positive ShareFetch acquisition lock timeout",
                ));
            }
            u64::try_from(lock_timeout)
                .ok()
                .and_then(|ms| received_at.checked_add(Duration::from_millis(ms)))
        } else {
            None
        };
        let mut incoming = take_record_buf(&mut self.spare_incoming);
        self.fetch_cursors.clear();
        let topic_names = index_share_topic_ids(&self.topic_ids);
        for topic in fetched.iter_mut() {
            let requested = by_id
                .get(&topic.topic_id)
                .ok_or_else(|| Error::protocol("ShareFetch returned an unrequested topic id"))?;
            let allowed = share_partition_set(requested);
            let topic_name = share_topic_name_from_index(&topic_names, topic.topic_id)?;
            let name = topic_name.as_str();
            for part in &mut topic.partitions {
                if !allowed.contains(&part.partition) {
                    return Err(Error::protocol(
                        "ShareFetch returned an unrequested partition",
                    ));
                }
                if part.error_code != 0 {
                    let leader_moved = share_leader_moved(part.error_code);
                    let patched = leader_moved
                        && !name.is_empty()
                        && self.consumer.apply_share_leader(
                            name,
                            part.partition,
                            part.current_leader_id,
                            part.current_leader_epoch,
                        );
                    if let Some(patch) = share_leader_patch(
                        patched,
                        name,
                        part.partition,
                        part.error_code,
                        part.current_leader_id,
                        part.current_leader_epoch,
                    ) {
                        remember_share_leader_patch(
                            &mut self.leader_patches,
                            &mut self.leader_patch_slots,
                            patch,
                        );
                    } else if share_ack_ownership_lost(part.error_code) {
                        self.consumer.invalidate_topic(name);
                        self.leader_patches.retain(|patch| {
                            patch.topic != name || patch.partition != part.partition
                        });
                        self.leader_patch_slots = index_share_leader_patches(&self.leader_patches);
                    }
                    let error = Error::broker(
                        part.error_code,
                        format!("ShareFetch {name}-{}", part.partition),
                    );
                    if share_session_reset(&error) || share_leader_retriable(&error) {
                        if share_leader_retriable(&error) {
                            self.note_share_redial(node);
                        }
                        self.reset_node_session(node).await;
                    }
                    return Err(error);
                }
                if part.acknowledge_error_code != 0 {
                    return Err(Error::broker(
                        part.acknowledge_error_code,
                        format!("ShareFetch acknowledgement {name}-{}", part.partition),
                    ));
                }
                let partition_index = part.partition;
                let records = &mut part.records;
                let acquired = &mut part.acquired;
                acquired.sort_unstable_by_key(|range| range.first_offset);
                for range in acquired.iter() {
                    if range.first_offset < 0
                        || range.last_offset < range.first_offset
                        || range.delivery_count <= 0
                    {
                        return Err(Error::protocol("invalid ShareFetch acquired range"));
                    }
                }
                if acquired.windows(2).any(|pair| {
                    pair.first()
                        .zip(pair.get(1))
                        .is_some_and(|(a, b)| a.last_offset >= b.first_offset)
                }) {
                    return Err(Error::protocol("overlapping ShareFetch acquisition ranges"));
                }
                let declared = records
                    .iter()
                    .fold(0usize, |sum, batch| sum.saturating_add(batch.records.len()));
                reserve_share_delivery(&mut incoming, declared);
                {
                    let mut range_lookup = acquired::AcquisitionRanges::new(acquired);
                    for batch in records.iter_mut() {
                        let timestamp_type = batch.timestamp_type();
                        let log_append_timestamp = (timestamp_type == TimestampType::LogAppendTime)
                            .then_some(batch.max_timestamp());
                        let leader_epoch = (batch.partition_leader_epoch >= 0)
                            .then_some(batch.partition_leader_epoch);
                        for record in batch.records.drain(..) {
                            let Some(delivery_count) = range_lookup.delivery_count(record.offset)
                            else {
                                continue;
                            };
                            if !note_share_offset(
                                &mut self.fetch_cursors,
                                (topic.topic_id, partition_index),
                                record.offset,
                            ) {
                                return Err(Error::protocol("duplicate ShareFetch record offset"));
                            }
                            if let Some(previous) = acquisition_at(
                                &self.acquisitions,
                                &topic_name,
                                partition_index,
                                record.offset,
                            ) {
                                if delivery_count < previous.delivery_count {
                                    return Err(Error::protocol(
                                        "ShareFetch delivery count regressed",
                                    ));
                                }
                                if delivery_count == previous.delivery_count {
                                    continue;
                                }
                            }
                            incoming.push(ShareRecord {
                                topic: topic_name.clone(),
                                partition: partition_index,
                                offset: record.offset,
                                timestamp: log_append_timestamp.unwrap_or(record.timestamp),
                                timestamp_type,
                                key: record.key,
                                value: record.value,
                                headers: record.headers,
                                delivery_count,
                                leader_epoch,
                            });
                        }
                    }
                }
                acquired.clear();
            }
        }
        let retained_bytes = share_delivery_accounted_bytes(&incoming, &self.acquisitions);
        *remaining = match remaining.checked_sub(retained_bytes.max(decoded_bytes)) {
            Some(left) => left,
            None => {
                self.reset_node_session(node).await;
                park_record_buf(&mut self.spare_incoming, incoming);
                return Err(Error::protocol(
                    "ShareFetch retained-record budget exceeded",
                ));
            }
        };
        reserve_share_delivery(&mut self.pending_delivery, incoming.len());
        for record in incoming.drain(..) {
            remember_acquisition(
                &mut self.acquisitions,
                &record.topic,
                record.partition,
                record.offset,
                Acquisition {
                    node,
                    delivery_count: record.delivery_count,
                    expires_at: expiry,
                },
            );
            self.pending_delivery.push(record);
        }
        park_record_buf(&mut self.spare_incoming, incoming);
        Ok(())
    }
}
