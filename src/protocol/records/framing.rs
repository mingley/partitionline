//! Finding and checking batches in a fetch response.

use super::batch::RecordBatch;
use super::budget::DecodeMetadataBudget;
use super::compression::Compression;
use super::encoded_batch::EncodedBatch;
use super::layout::Records;
use super::slot_list::BatchList;
use super::MAGIC_V2;
use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::{Buf, Bytes};

/// Bytes before a batch body: the base offset and the batch length.
pub(super) const BATCH_PREFIX: usize = 12;

/// Bytes walked while counting batches before other tasks get a turn.
const COUNT_SLICE: usize = 64 * 1024;

/// Split consecutive magic-v2 batches, ignoring a partial batch at the end.
///
/// Checks the framing, magic, CRC32-C and codec without decompressing. Yields
/// during a long run of batches.
pub(crate) async fn split_record_batches_cooperative_with_budget(
    mut buf: Bytes,
    metadata: &mut DecodeMetadataBudget,
) -> Result<BatchList> {
    let Some(first) = next_framed_batch(&mut buf)? else {
        return Ok(BatchList::Empty);
    };
    let more = count_framed_batches_cooperative(&buf).await?;
    if more == 0 {
        return Ok(BatchList::One(first));
    }
    let mut batches = Vec::new();
    metadata.reserve(&mut batches, more.saturating_add(1))?;
    batches.push(first);
    while let Some(batch) = next_framed_batch(&mut buf)? {
        batches.push(batch);
        if batches.len() % 64 == 0 {
            tokio::task::yield_now().await;
        }
    }
    Ok(BatchList::Many(batches))
}

/// Length of the batch that starts with `prefix`, when all of it is available.
pub(super) fn complete_batch_len(
    prefix: &[u8; BATCH_PREFIX],
    available: usize,
) -> Result<Option<usize>> {
    let [_, _, _, _, _, _, _, _, len @ ..] = *prefix;
    let len = usize::try_from(i32::from_be_bytes(len))
        .map_err(|_| Error::protocol("negative record batch length"))?;
    let total = len.saturating_add(BATCH_PREFIX);
    Ok((total <= available).then_some(total))
}

/// Take the next complete batch. A partial one leaves `buf` unchanged.
pub(super) fn next_framed_batch(buf: &mut Bytes) -> Result<Option<EncodedBatch>> {
    let Some(prefix) = buf.first_chunk() else {
        return Ok(None);
    };
    if complete_batch_len(prefix, buf.len())?.is_none() {
        return Ok(None);
    }
    take_checked_batch(buf).map(Some)
}

/// Count complete batches from `start`, stopping after about `budget` bytes.
///
/// Returns the count and the offset to resume at. A partial batch at the end
/// is not counted. A negative batch length is an error.
pub(super) fn count_framed_batches_from(
    bytes: &[u8],
    start: usize,
    budget: usize,
) -> Result<(usize, usize)> {
    let mut rest = bytes.get(start..).unwrap_or_default();
    let stop = rest.len().saturating_sub(budget.max(BATCH_PREFIX));
    let mut count = 0;
    while let Some(prefix) = rest.first_chunk() {
        if count > 0 && rest.len() <= stop {
            break;
        }
        let Some(len) = complete_batch_len(prefix, rest.len())? else {
            break;
        };
        rest = rest.get(len..).unwrap_or_default();
        count += 1;
    }
    Ok((count, bytes.len() - rest.len()))
}

/// The batch count of a short record set that holds only complete batches.
///
/// Anything else returns no hint, and the record decoder reports the error.
pub(crate) fn small_framed_batch_count(bytes: &[u8]) -> Option<usize> {
    if bytes.len() > COUNT_SLICE {
        return None;
    }
    let (count, end) = count_framed_batches_from(bytes, 0, COUNT_SLICE).ok()?;
    (end == bytes.len()).then_some(count)
}

/// How many complete magic-v2 batches `bytes` holds, yielding on a long run.
pub(crate) async fn count_framed_batches_cooperative(bytes: &[u8]) -> Result<usize> {
    let mut offset = 0;
    let mut total = 0;
    loop {
        let (count, next) = count_framed_batches_from(bytes, offset, COUNT_SLICE)?;
        total += count;
        if count == 0 || bytes.len() - next < BATCH_PREFIX {
            return Ok(total);
        }
        offset = next;
        tokio::task::yield_now().await;
    }
}

/// Take one magic-v2 batch, checking its size, magic, CRC32-C and codec
/// without decompressing it.
pub(super) fn take_checked_batch<B: Buf>(buf: &mut B) -> Result<EncodedBatch> {
    let base_offset = buf::get_i64(buf)?;
    let batch_len = buf::get_i32(buf)?;
    let size_in_bytes = Records::LOG_OVERHEAD.wrapping_add(batch_len);
    if size_in_bytes < RecordBatch::RECORD_BATCH_OVERHEAD {
        return Err(Error::protocol(format!(
            "Record batch is corrupt (the size {size_in_bytes} is smaller than the minimum allowed overhead {})",
            RecordBatch::RECORD_BATCH_OVERHEAD
        )));
    }
    let batch_len = buf::usize_from_i32(batch_len)?;
    buf::need(buf, batch_len)?;
    let body = buf.copy_to_bytes(batch_len);
    // Read through a slice: cloning a freshly copied `Bytes` would allocate.
    let mut head: &[u8] = &body;
    let _partition_leader_epoch = buf::get_i32(&mut head)?;
    let magic = buf::get_i8(&mut head)?;
    if magic != MAGIC_V2 {
        return Err(Error::protocol(format!("unsupported record magic {magic}")));
    }
    let crc = buf::get_u32(&mut head)?;
    let computed = crc32c::crc32c(head);
    if computed != crc {
        return Err(Error::protocol(format!(
            "Record is corrupt (stored crc = {crc}, computed crc = {computed})"
        )));
    }
    let attributes = buf::get_i16(&mut head)?;
    let _codec = Compression::from_attributes(attributes)?;
    Ok(EncodedBatch {
        base_offset,
        attributes,
        body,
    })
}
