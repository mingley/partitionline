//! Encoding Produce requests.

use super::super::pending::Pending;
use super::super::sequences::wire_sequence;
use super::super::worker::ProduceGroupScratch;
use super::topic_ids::{fill_topic_ids, topic_id_for};
use crate::error::{Error, Result};
use crate::protocol::records::{
    BatchHeader, CompressScratch, Compression, EncodeRecord, RecordBatch,
};
use bytes::{BufMut, BytesMut};
use std::sync::Arc;

fn reserve_len<T>(items: &mut Vec<T>, count: usize) {
    if items.capacity() < count {
        items.reserve(count - items.len());
    }
}

/// Index groups for a Produce body.
///
/// A second topic still starts a fresh index.
fn index_produce_groups(
    groups: &[(Arc<str>, i32, Vec<Pending>)],
    scratch: &mut ProduceGroupScratch,
) {
    scratch.topics.clear();
    for parts in &mut scratch.parts {
        parts.clear();
    }
    // Steady-state batches share one topic allocation, so the name map is unused.
    // The pointer check and the index fill are the same walk.
    if let Some((first, _, _)) = groups.first() {
        if scratch.parts.is_empty() {
            scratch.parts.push(Vec::new());
        }
        let mut same = true;
        if let Some(parts) = scratch.parts.first_mut() {
            for (index, (topic, _, _)) in groups.iter().enumerate() {
                if !Arc::ptr_eq(topic, first) {
                    same = false;
                    break;
                }
                if parts.len() == parts.capacity() {
                    let next_cap = groups.len().min(parts.len().saturating_add(64 * 1024));
                    reserve_len(parts, next_cap);
                }
                parts.push(index);
            }
            if !same {
                parts.clear();
            }
        }
        if same {
            scratch.topics.push(0);
            return;
        }
    }
    scratch.topic_slots.clear();
    for (index, (topic, _, _)) in groups.iter().enumerate() {
        if let Some(&slot) = scratch.topic_slots.get(topic.as_ref()) {
            if let Some(parts) = scratch.parts.get_mut(slot) {
                parts.push(index);
            }
        } else {
            let slot = scratch.topics.len();
            if scratch.topics.len() == scratch.topics.capacity() {
                let next_cap = groups
                    .len()
                    .min(scratch.topics.len().saturating_add(64 * 1024));
                reserve_len(&mut scratch.topics, next_cap);
            }
            scratch.topics.push(index);
            if scratch.parts.len() == slot {
                scratch.parts.push(Vec::new());
            }
            if let Some(parts) = scratch.parts.get_mut(slot) {
                parts.push(index);
            }
            let _ = scratch.topic_slots.insert(Arc::clone(topic), slot);
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "produce body needs pid, epoch, seq, and batch knobs together"
)]
pub(crate) async fn encode_produce_body_async(
    buf: &mut BytesMut,
    version: i16,
    acks: i16,
    timeout_ms: i32,
    groups: &mut [(Arc<str>, i32, Vec<Pending>)],
    topic_ids: &[(Arc<str>, [u8; 16])],
    compression: Compression,
    now: i64,
    producer_id: i64,
    producer_epoch: i16,
    epoch_gen: u64,
    transactional_id: Option<&str>,
    scratch: &mut CompressScratch,
    groups_scratch: &mut ProduceGroupScratch,
) -> Result<()> {
    if version < 7 && compression.id() == 4 {
        return Err(Error::Unsupported(
            "zstd produce requires Produce v7 or newer".into(),
        ));
    }
    // v9–v12 share this compact request layout (v10+ CurrentLeader is
    // response-only; v12 transaction V2 is Produce-does-AddPartitionsToTxn).
    // v13 substitutes the retained UUID for each compact topic name.
    // Must stay in sync with the identity-aware and name-based protocol helpers.
    let flexible = version >= 9;
    let transactional = transactional_id.is_some();
    if version >= 3 {
        crate::protocol::buf::put_string(buf, flexible, transactional_id)?;
    }
    buf.put_i16(acks);
    buf.put_i32(timeout_ms);
    index_produce_groups(groups, groups_scratch);
    crate::protocol::buf::put_array_len(buf, flexible, Some(groups_scratch.topics.len()))?;
    if version >= 13 && topic_ids.len() > 1 {
        fill_topic_ids(topic_ids, &mut groups_scratch.topic_ids);
    }
    write_indexed_produce_topics(
        buf,
        version,
        groups,
        topic_ids,
        compression,
        now,
        producer_id,
        producer_epoch,
        epoch_gen,
        transactional,
        scratch,
        groups_scratch,
    )
    .await?;
    if flexible {
        crate::protocol::buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Write one indexed produce topic after another.
///
/// Partitions already written stay in the buffer.
#[expect(
    clippy::too_many_arguments,
    reason = "produce body needs pid, epoch, seq, and batch knobs together"
)]
async fn write_indexed_produce_topics(
    buf: &mut BytesMut,
    version: i16,
    groups: &mut [(Arc<str>, i32, Vec<Pending>)],
    topic_ids: &[(Arc<str>, [u8; 16])],
    compression: Compression,
    now: i64,
    producer_id: i64,
    producer_epoch: i16,
    epoch_gen: u64,
    transactional: bool,
    scratch: &mut CompressScratch,
    groups_scratch: &ProduceGroupScratch,
) -> Result<()> {
    let flexible = version >= 9;
    let topic_count = groups_scratch.topics.len();
    for topic_slot in 0..topic_count {
        let Some(group_at) = groups_scratch.topics.get(topic_slot).copied() else {
            continue;
        };
        let Some((topic, _, _)) = groups.get(group_at) else {
            continue;
        };
        if version >= 13 {
            let indexed = (topic_ids.len() > 1).then_some(&groups_scratch.topic_ids);
            let id = topic_id_for(topic_ids, indexed, topic).ok_or_else(|| {
                Error::Unsupported(format!("Produce v13 missing topic ID for {topic}"))
            })?;
            buf.extend_from_slice(id);
        } else {
            crate::protocol::buf::put_string(buf, flexible, Some(topic.as_ref()))?;
        }
        let part_count = groups_scratch
            .parts
            .get(topic_slot)
            .map(Vec::len)
            .unwrap_or(0);
        crate::protocol::buf::put_array_len(buf, flexible, Some(part_count))?;

        for part_slot in 0..part_count {
            let Some(i) = groups_scratch
                .parts
                .get(topic_slot)
                .and_then(|parts| parts.get(part_slot))
                .copied()
            else {
                continue;
            };
            let Some((_, partition, pendings)) = groups.get_mut(i) else {
                continue;
            };
            buf.put_i32(*partition);
            // A partition that restarted alone is that many epochs ahead.
            let restarts = pendings
                .first()
                .map_or(0, |first| first.epoch_gen.saturating_sub(epoch_gen));
            let producer_epoch =
                producer_epoch.saturating_add(i16::try_from(restarts).unwrap_or(i16::MAX));
            let base_sequence = pendings
                .first()
                .and_then(|p| p.seq)
                .map(wire_sequence)
                .unwrap_or(if producer_id <= RecordBatch::NO_PRODUCER_ID {
                    RecordBatch::NO_SEQUENCE
                } else {
                    0
                });
            if flexible {
                let mark = buf.len();
                if let Err(error) = encode_flexible_partition_async(
                    buf,
                    pendings,
                    compression,
                    now,
                    producer_id,
                    producer_epoch,
                    base_sequence,
                    transactional,
                    scratch,
                )
                .await
                {
                    buf.truncate(mark);
                    return Err(error);
                }
                crate::protocol::buf::put_empty_tagged_fields(buf);
            } else {
                let mark = buf.len();
                if let Err(error) = encode_classic_partition_async(
                    buf,
                    pendings,
                    compression,
                    now,
                    producer_id,
                    producer_epoch,
                    base_sequence,
                    transactional,
                    scratch,
                )
                .await
                {
                    buf.truncate(mark);
                    return Err(error);
                }
            }
        }
        if flexible {
            crate::protocol::buf::put_empty_tagged_fields(buf);
        }
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "flexible partition encode shares the produce batch knobs"
)]
async fn encode_flexible_partition_async(
    buf: &mut BytesMut,
    pendings: &mut [Pending],
    compression: Compression,
    now: i64,
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    transactional: bool,
    scratch: &mut CompressScratch,
) -> Result<()> {
    let (header, size) = measure_pending_batch(
        pendings,
        compression,
        now,
        producer_id,
        producer_epoch,
        base_sequence,
        transactional,
    )?;
    if compression == Compression::None {
        let compact = crate::protocol::buf::u32_from_usize(size)?
            .checked_add(1)
            .ok_or_else(|| Error::protocol("compact bytes overflow"))?;
        reserve_produce_tail(
            buf,
            crate::protocol::buf::unsigned_varint_size(compact).saturating_add(size),
        );
        crate::protocol::buf::put_unsigned_varint(buf, compact);
        let start = buf.len();
        write_uncompressed_pendings(buf, &header, pendings, now, scratch)?;
        if buf.len().saturating_sub(start) != size {
            return Err(Error::protocol("uncompressed batch length mismatch"));
        }
        return Ok(());
    }
    scratch.reserve_section(size);
    let batch_len = pack_compressed_pendings(&header, pendings, now, scratch).await?;
    let compact = crate::protocol::buf::u32_from_usize(batch_len)?
        .checked_add(1)
        .ok_or_else(|| Error::protocol("compact bytes overflow"))?;
    reserve_produce_tail(
        buf,
        crate::protocol::buf::unsigned_varint_size(compact).saturating_add(batch_len),
    );
    crate::protocol::buf::put_unsigned_varint(buf, compact);
    let start = buf.len();
    crate::protocol::records::write_packed_batch(buf, &header, scratch)?;
    if buf.len().saturating_sub(start) != batch_len {
        return Err(Error::protocol("compressed batch length mismatch"));
    }
    scratch.shrink_to_caps();
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "classic partition encode shares the produce batch knobs"
)]
async fn encode_classic_partition_async(
    buf: &mut BytesMut,
    pendings: &mut [Pending],
    compression: Compression,
    now: i64,
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    transactional: bool,
    scratch: &mut CompressScratch,
) -> Result<()> {
    let (header, size) = measure_pending_batch(
        pendings,
        compression,
        now,
        producer_id,
        producer_epoch,
        base_sequence,
        transactional,
    )?;
    let batch_len = if compression == Compression::None {
        size
    } else {
        scratch.reserve_section(size);
        pack_compressed_pendings(&header, pendings, now, scratch).await?
    };
    let wire_len = crate::protocol::buf::i32_from_usize(batch_len)?;
    reserve_produce_tail(buf, 4usize.saturating_add(batch_len));
    buf.put_i32(wire_len);
    let start = buf.len();
    if compression == Compression::None {
        write_uncompressed_pendings(buf, &header, pendings, now, scratch)?;
    } else {
        crate::protocol::records::write_packed_batch(buf, &header, scratch)?;
        scratch.shrink_to_caps();
    }
    if buf.len().saturating_sub(start) != batch_len {
        return Err(Error::protocol("classic batch length mismatch"));
    }
    Ok(())
}

// Measure the wire batch for no compression, or the unpacked section for a codec.
fn measure_pending_batch(
    pendings: &[Pending],
    compression: Compression,
    now: i64,
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    transactional: bool,
) -> Result<(BatchHeader, usize)> {
    let base_timestamp = pendings
        .first()
        .and_then(|pending| pending.rec.timestamp)
        .unwrap_or(now);
    let mut header = BatchHeader {
        attributes: (compression as i16)
            | if transactional {
                crate::protocol::records::ATTR_TRANSACTIONAL
            } else {
                0
            },
        base_timestamp,
        max_timestamp: base_timestamp,
        count: crate::protocol::buf::i32_from_usize(pendings.len())?,
        producer_id,
        producer_epoch,
        base_sequence,
        ..BatchHeader::default()
    };
    let mut size = if compression == Compression::None {
        crate::protocol::buf::usize_from_i32(RecordBatch::RECORD_BATCH_OVERHEAD)?
    } else {
        0
    };
    let mut max_timestamp = base_timestamp;
    for (index, pending) in pendings.iter().enumerate() {
        let record = EncodeRecord {
            timestamp: pending.rec.timestamp.unwrap_or(now),
            key: pending.rec.key.as_deref(),
            value: pending.rec.value.as_deref(),
            headers: &pending.rec.headers,
        };
        size = size
            .checked_add(crate::protocol::records::encoded_record_wire(
                &header, index, &record,
            )?)
            .ok_or_else(|| Error::protocol("batch size overflow"))?;
        max_timestamp = max_timestamp.max(record.timestamp);
    }
    header.max_timestamp = max_timestamp;
    Ok((header, size))
}

fn reserve_produce_tail(buf: &mut BytesMut, extra: usize) {
    let needed = buf.len().saturating_add(extra);
    if buf.capacity() < needed {
        buf.reserve(needed - buf.len());
    }
}

async fn pack_compressed_pendings(
    header: &BatchHeader,
    pendings: &mut [Pending],
    now: i64,
    scratch: &mut CompressScratch,
) -> Result<usize> {
    let compression = Compression::from_attributes(header.attributes)?;
    crate::protocol::records::begin_packed_section(scratch);
    let mut written = 0usize;
    let mut encode_error = None;
    for (index, pending) in pendings.iter_mut().enumerate() {
        let appended = {
            let rec = EncodeRecord {
                timestamp: *pending.rec.timestamp.get_or_insert(now),
                key: pending.rec.key.as_deref(),
                value: pending.rec.value.as_deref(),
                headers: &pending.rec.headers,
            };
            crate::protocol::records::append_packed_record(
                scratch,
                header,
                index,
                &rec,
                compression,
            )
        };
        if let Err(error) = appended {
            encode_error = Some(error);
            break;
        }
        written = index.saturating_add(1);
    }
    if let Some(error) = encode_error {
        crate::protocol::records::abandon_packed(scratch);
        return Err(error);
    }
    crate::protocol::records::finish_packed_section_cooperative(
        scratch,
        header,
        written,
        compression,
    )
    .await
}

fn write_uncompressed_pendings(
    buf: &mut BytesMut,
    header: &BatchHeader,
    pendings: &mut [Pending],
    now: i64,
    scratch: &mut CompressScratch,
) -> Result<()> {
    let original = buf.len();
    let (batch_start, batch_len_pos, crc_pos, crc_start) =
        crate::protocol::records::start_record_batch(buf, header);
    let mut header_wires = std::mem::take(&mut scratch.header_wires);
    let mut written = 0usize;
    let mut encode_error = None;
    for (index, pending) in pendings.iter_mut().enumerate() {
        let rec = EncodeRecord {
            timestamp: *pending.rec.timestamp.get_or_insert(now),
            key: pending.rec.key.as_deref(),
            value: pending.rec.value.as_deref(),
            headers: &pending.rec.headers,
        };
        if let Err(error) = crate::protocol::records::encode_record(
            buf,
            &rec,
            crate::protocol::records::absolute_offset_delta(header.base_offset, index)?,
            crate::protocol::records::timestamp_delta(header.base_timestamp, rec.timestamp)?,
            &mut header_wires,
        ) {
            encode_error = Some(error);
            break;
        }
        written = index.saturating_add(1);
    }
    scratch.header_wires = header_wires;
    if let Some(error) = encode_error {
        buf.truncate(original);
        return Err(error);
    }
    if header.count != crate::protocol::buf::i32_from_usize(written)? {
        buf.truncate(original);
        return Err(Error::protocol("record count differs from header"));
    }
    if let Err(error) = crate::protocol::records::finish_record_batch(
        buf,
        batch_start,
        batch_len_pos,
        crc_pos,
        crc_start,
    ) {
        buf.truncate(original);
        return Err(error);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
