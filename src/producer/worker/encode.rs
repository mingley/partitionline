//! Encoding Produce requests.

use super::super::pending::Pending;
use super::super::sequences::wire_sequence;
use super::super::worker::ProduceGroupScratch;
use super::topic_ids::{fill_topic_ids, topic_id_for};
use crate::error::{Error, Result};
use crate::protocol::buf;
use crate::protocol::records::{
    encoded_record_wire, pack_compressed_batch_yielding, write_packed_batch,
    write_record_batch_scratch, BatchHeader, CompressScratch, Compression, EncodeRecord,
    RecordBatch, ATTR_TRANSACTIONAL,
};
use bytes::{BufMut, BytesMut};
use std::sync::Arc;

/// What every partition of one Produce request shares.
pub(crate) struct ProduceEncoding<'a> {
    pub(crate) version: i16,
    pub(crate) acks: i16,
    pub(crate) timeout_ms: i32,
    pub(crate) compression: Compression,
    /// The timestamp of records that came without one.
    pub(crate) now: i64,
    pub(crate) producer_id: i64,
    pub(crate) producer_epoch: i16,
    pub(crate) epoch_gen: u64,
    pub(crate) transactional_id: Option<&'a str>,
}

impl ProduceEncoding<'_> {
    /// Write the request body for `groups`.
    ///
    /// Versions 9 to 12 share one layout. Version 13 has topic ids in place of
    /// topic names.
    pub(crate) async fn encode(
        &self,
        buf: &mut BytesMut,
        groups: &mut [(Arc<str>, i32, Vec<Pending>)],
        topic_ids: &[(Arc<str>, [u8; 16])],
        scratch: &mut CompressScratch,
        index: &mut ProduceGroupScratch,
    ) -> Result<()> {
        if self.version < 7 && self.compression.id() == 4 {
            return Err(Error::Unsupported(
                "zstd produce requires Produce v7 or newer".into(),
            ));
        }
        let flexible = self.version >= 9;
        if self.version >= 3 {
            buf::put_string(buf, flexible, self.transactional_id)?;
        }
        buf.put_i16(self.acks);
        buf.put_i32(self.timeout_ms);
        index_produce_groups(groups, index);
        if self.version >= 13 && topic_ids.len() > 1 {
            fill_topic_ids(topic_ids, &mut index.topic_ids);
        }
        buf::put_array_len(buf, flexible, Some(index.topics.len()))?;
        for (first, members) in index.topics.iter().zip(&index.parts) {
            let Some((topic, _, _)) = groups.get(*first) else {
                continue;
            };
            if self.version >= 13 {
                let indexed = (topic_ids.len() > 1).then_some(&index.topic_ids);
                let id = topic_id_for(topic_ids, indexed, topic).ok_or_else(|| {
                    Error::Unsupported(format!("Produce v13 missing topic ID for {topic}"))
                })?;
                buf.extend_from_slice(id);
            } else {
                buf::put_string(buf, flexible, Some(topic.as_ref()))?;
            }
            buf::put_array_len(buf, flexible, Some(members.len()))?;
            for member in members {
                let Some((_, partition, pendings)) = groups.get_mut(*member) else {
                    continue;
                };
                buf.put_i32(*partition);
                self.encode_batch(buf, pendings, scratch).await?;
                if flexible {
                    buf::put_empty_tagged_fields(buf);
                }
            }
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
        Ok(())
    }

    /// Write one partition's records as a length and a record batch.
    async fn encode_batch(
        &self,
        buf: &mut BytesMut,
        pendings: &mut [Pending],
        scratch: &mut CompressScratch,
    ) -> Result<()> {
        let (header, section) = self.measure_batch(pendings)?;
        let records = pendings.iter().map(|pending| as_record(pending, self.now));
        let compressed = self.compression != Compression::None;
        let size = if compressed {
            scratch.reserve_section(section);
            pack_compressed_batch_yielding(&header, records.clone(), scratch).await?
        } else {
            section
                .checked_add(buf::usize_from_i32(RecordBatch::RECORD_BATCH_OVERHEAD)?)
                .ok_or_else(|| Error::protocol("batch size overflow"))?
        };
        // Five bytes hold the length in either format.
        buf.reserve(size.saturating_add(5));
        buf::put_array_len(buf, self.version >= 9, Some(size))?;
        let start = buf.len();
        if compressed {
            write_packed_batch(buf, &header, scratch)?;
            scratch.shrink_to_caps();
        } else {
            write_record_batch_scratch(buf, &header, records, scratch)?;
        }
        if buf.len().saturating_sub(start) != size {
            return Err(Error::protocol("batch length mismatch"));
        }
        Ok(())
    }

    /// The header of a batch and the uncompressed size of its records.
    ///
    /// Records without a timestamp get theirs here, so a retry sends the same one.
    fn measure_batch(&self, pendings: &mut [Pending]) -> Result<(BatchHeader, usize)> {
        let count = buf::i32_from_usize(pendings.len())?;
        let first = pendings.first();
        let base_timestamp = first
            .and_then(|pending| pending.rec.timestamp)
            .unwrap_or(self.now);
        // A partition that restarted alone is that many epochs ahead.
        let restarts = first.map_or(0, |pending| {
            pending.epoch_gen.saturating_sub(self.epoch_gen)
        });
        let restarts = i16::try_from(restarts).unwrap_or(i16::MAX);
        let base_sequence = match first.and_then(|pending| pending.seq) {
            Some(sequence) => wire_sequence(sequence),
            None if self.producer_id <= RecordBatch::NO_PRODUCER_ID => RecordBatch::NO_SEQUENCE,
            None => 0,
        };
        let transactional = match self.transactional_id {
            Some(_) => ATTR_TRANSACTIONAL,
            None => 0,
        };
        let mut header = BatchHeader {
            attributes: (self.compression as i16) | transactional,
            base_timestamp,
            max_timestamp: base_timestamp,
            count,
            producer_id: self.producer_id,
            producer_epoch: self.producer_epoch.saturating_add(restarts),
            base_sequence,
            ..BatchHeader::default()
        };
        let mut size = 0usize;
        for (index, pending) in pendings.iter_mut().enumerate() {
            let timestamp = *pending.rec.timestamp.get_or_insert(self.now);
            header.max_timestamp = header.max_timestamp.max(timestamp);
            let wire = encoded_record_wire(&header, index, &as_record(pending, self.now))?;
            size = size
                .checked_add(wire)
                .ok_or_else(|| Error::protocol("batch size overflow"))?;
        }
        Ok((header, size))
    }
}

fn as_record(pending: &Pending, now: i64) -> EncodeRecord<'_> {
    EncodeRecord {
        timestamp: pending.rec.timestamp.unwrap_or(now),
        key: pending.rec.key.as_deref(),
        value: pending.rec.value.as_deref(),
        headers: &pending.rec.headers,
    }
}

/// List the topics of `groups` in order, each with the groups that belong to it.
fn index_produce_groups(
    groups: &[(Arc<str>, i32, Vec<Pending>)],
    scratch: &mut ProduceGroupScratch,
) {
    scratch.topics.clear();
    scratch.topic_slots.clear();
    for parts in &mut scratch.parts {
        parts.clear();
    }
    // Neighbors usually share one topic handle, which saves the name lookup.
    let mut last: Option<(&Arc<str>, usize)> = None;
    for (index, (topic, _, _)) in groups.iter().enumerate() {
        let known = match last {
            Some((name, slot)) if Arc::ptr_eq(name, topic) => Some(slot),
            Some(_) => scratch.topic_slots.get(topic.as_ref()).copied(),
            None => None,
        };
        let slot = known.unwrap_or_else(|| {
            let slot = scratch.topics.len();
            scratch.topics.push(index);
            let _ = scratch.topic_slots.insert(Arc::clone(topic), slot);
            if scratch.parts.len() == slot {
                scratch.parts.push(Vec::new());
            }
            slot
        });
        if let Some(parts) = scratch.parts.get_mut(slot) {
            parts.push(index);
        }
        last = Some((topic, slot));
    }
}

#[cfg(test)]
mod tests;
