//! LZ4 frames.

use super::compression::{decoded_too_large, read_bounded};
use crate::error::{Error, Result};
use crate::protocol::buf;
use lz4_flex::block::CompressTable;

const MAGIC: [u8; 4] = 0x184D_2204_u32.to_le_bytes();

/// Set in a block length when the block is not compressed.
const STORED: u32 = 1 << 31;

/// Input bytes per LZ4 block, the largest that the frame header allows.
const LZ4_BLOCK: usize = 64 * 1024;

/// Start an LZ4 frame of independent blocks of up to 64 KiB, with the content
/// size and no checksums over the data.
///
/// Kafka record batches (magic ≥ 1) use the frame format. Magic 0 used a broken
/// header checksum; we only emit and accept the correct one.
fn begin_frame(content: usize, out: &mut Vec<u8>) -> Result<()> {
    const VERSION_1_INDEPENDENT_BLOCKS_CONTENT_SIZE: u8 = 0b0110_1000;
    const MAX_64_KIB_BLOCKS: u8 = 4 << 4;
    out.clear();
    // Half the input, and room to compress the last block.
    let last_block = lz4_flex::block::get_maximum_output_size(content.min(LZ4_BLOCK));
    out.reserve((content / 2).saturating_add(last_block));
    out.extend_from_slice(&MAGIC);
    let descriptor = out.len();
    out.push(VERSION_1_INDEPENDENT_BLOCKS_CONTENT_SIZE);
    out.push(MAX_64_KIB_BLOCKS);
    out.extend_from_slice(&u64::try_from(content).unwrap_or(u64::MAX).to_le_bytes());
    let checksum = out
        .get(descriptor..)
        .and_then(header_checksum)
        .ok_or_else(|| Error::protocol("lz4 frame header"))?;
    out.push(checksum);
    Ok(())
}

/// Append one block, stored as is when compression does not shrink it.
fn append_block(block: &[u8], out: &mut Vec<u8>, table: &mut CompressTable) -> Result<()> {
    let start = out.len();
    let data = start.saturating_add(4);
    let worst = lz4_flex::block::get_maximum_output_size(block.len());
    out.resize(data.saturating_add(worst), 0);
    let target = out
        .get_mut(data..)
        .ok_or_else(|| Error::protocol("lz4 output short"))?;
    let packed = lz4_flex::block::compress_into_with_table(block, target, table)
        .map_err(|e| Error::protocol(e.to_string()))?;
    let size = if packed < block.len() {
        out.truncate(data.saturating_add(packed));
        buf::u32_from_usize(packed)?
    } else {
        out.truncate(data);
        out.extend_from_slice(block);
        buf::u32_from_usize(block.len())? | STORED
    };
    out.get_mut(start..data)
        .ok_or_else(|| Error::protocol("lz4 output short"))?
        .copy_from_slice(&size.to_le_bytes());
    Ok(())
}

fn end_frame(out: &mut Vec<u8>) {
    out.extend_from_slice(&0_u32.to_le_bytes());
}

pub(super) fn lz4_compress_into(
    src: &[u8],
    out: &mut Vec<u8>,
    table: &mut CompressTable,
) -> Result<()> {
    begin_frame(src.len(), out)?;
    for block in src.chunks(LZ4_BLOCK) {
        append_block(block, out, table)?;
    }
    end_frame(out);
    Ok(())
}

/// [`lz4_compress_into`] with the same output, yielding between blocks.
pub(super) async fn lz4_compress_yielding(
    src: &[u8],
    out: &mut Vec<u8>,
    table: &mut CompressTable,
) -> Result<()> {
    begin_frame(src.len(), out)?;
    for (index, block) in src.chunks(LZ4_BLOCK).enumerate() {
        if index > 0 {
            tokio::task::yield_now().await;
        }
        append_block(block, out, table)?;
    }
    end_frame(out);
    Ok(())
}

fn header_checksum(descriptor: &[u8]) -> Option<u8> {
    const PRIME32_1: u32 = 0x9E37_79B1;
    const PRIME32_2: u32 = 0x85EB_CA77;
    const PRIME32_3: u32 = 0xC2B2_AE3D;
    const PRIME32_4: u32 = 0x27D4_EB2F;
    const PRIME32_5: u32 = 0x1656_67B1;

    if descriptor.len() >= 16 {
        return None;
    }
    let len = u32::try_from(descriptor.len()).ok()?;
    let mut acc = PRIME32_5.wrapping_add(len);
    let mut remaining = descriptor;
    while let Some((chunk, rest)) = remaining.split_first_chunk::<4>() {
        let lane = u32::from_le_bytes(*chunk);
        acc = acc.wrapping_add(lane.wrapping_mul(PRIME32_3));
        acc = acc.rotate_left(17).wrapping_mul(PRIME32_4);
        remaining = rest;
    }
    for &byte in remaining {
        acc = acc.wrapping_add(u32::from(byte).wrapping_mul(PRIME32_5));
        acc = acc.rotate_left(11).wrapping_mul(PRIME32_1);
    }
    acc ^= acc >> 15;
    acc = acc.wrapping_mul(PRIME32_2);
    acc ^= acc >> 13;
    acc = acc.wrapping_mul(PRIME32_3);
    acc ^= acc >> 16;
    let [_, hc, _, _] = acc.to_le_bytes();
    Some(hc)
}

/// The decoded size that the frame header declares.
fn declared_size(src: &[u8]) -> Option<u64> {
    let (header, _) = src.split_first_chunk::<14>()?;
    let [_, _, _, _, flags, _, size @ ..] = header;
    (header.starts_with(&MAGIC) && flags & 0x08 != 0).then_some(u64::from_le_bytes(*size))
}

/// A frame header that [`decode_independent_blocks`] handles.
struct FrameHeader {
    len: usize,
    block_max: usize,
    content: Option<usize>,
}

/// Parse a header with independent blocks, no data checksums and no dictionary.
fn parse_header(src: &[u8]) -> Option<FrameHeader> {
    if !src.starts_with(&MAGIC) {
        return None;
    }
    let (&flags, &block) = (src.get(4)?, src.get(5)?);
    if flags & !0x08 != 0x60 || block & 0x8F != 0 {
        return None;
    }
    let block_max = match block >> 4 {
        4 => 64 * 1024,
        5 => 256 * 1024,
        6 => 1024 * 1024,
        7 => 4 * 1024 * 1024,
        _ => return None,
    };
    let content = declared_size(src);
    let len = if content.is_some() { 15 } else { 7 };
    let (&checksum, descriptor) = src.get(4..len)?.split_last()?;
    (flags & 0x08 == 0 || content.is_some()).then_some(())?;
    (header_checksum(descriptor)? == checksum).then_some(FrameHeader {
        len,
        block_max,
        content: content.map(usize::try_from).transpose().ok()?,
    })
}

/// Zero-fill `out` up to `len`, keeping what an earlier block already filled.
fn grow(out: &mut Vec<u8>, len: usize) -> Option<()> {
    if let Some(extra) = len.checked_sub(out.len()) {
        out.try_reserve(extra).ok()?;
        out.resize(len, 0);
    }
    Some(())
}

/// Decode a frame of independent blocks straight into the output.
///
/// `None` means the frame is unusual or broken. The caller then uses the
/// general decoder, which also reports the error.
fn decode_independent_blocks(src: &[u8], max_bytes: usize, reserve: usize) -> Option<Vec<u8>> {
    let header = parse_header(src)?;
    let limit = header.content.unwrap_or(max_bytes).min(max_bytes);
    let mut out = Vec::new();
    out.try_reserve(reserve.min(max_bytes)).ok()?;
    // `out` can be longer than this. Not truncating it between blocks avoids
    // zeroing the same bytes again for every small block.
    let mut filled = 0;
    let mut rest = src.get(header.len..)?;
    loop {
        let (raw, after) = rest.split_first_chunk::<4>()?;
        let raw = u32::from_le_bytes(*raw);
        if raw == 0 {
            out.truncate(filled);
            return header
                .content
                .is_none_or(|content| content == filled)
                .then_some(out);
        }
        let size = usize::try_from(raw & !STORED).ok()?;
        if size == 0 || size > header.block_max {
            return None;
        }
        let (block, after) = after.split_at_checked(size)?;
        rest = after;
        let room = header.block_max.min(limit - filled);
        filled += if raw & STORED != 0 {
            if size > room {
                return None;
            }
            out.truncate(filled);
            out.try_reserve(size).ok()?;
            out.extend_from_slice(block);
            size
        } else {
            // Without a declared size, guess first and retry with all the room.
            let guess = match header.content {
                Some(_) => room,
                None => size.saturating_mul(4).max(4096).min(room),
            };
            decode_block(block, &mut out, filled, guess)
                .or_else(|| (guess < room).then(|| decode_block(block, &mut out, filled, room))?)
                .filter(|written| *written > 0)?
        };
    }
}

fn decode_block(block: &[u8], out: &mut Vec<u8>, start: usize, room: usize) -> Option<usize> {
    let end = start.checked_add(room)?;
    grow(out, end)?;
    lz4_flex::block::decompress_into(block, out.get_mut(start..end)?).ok()
}

pub(super) fn lz4_decompress(src: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
    let declared = declared_size(src).map_or(0, |size| usize::try_from(size).unwrap_or(usize::MAX));
    if declared > max_bytes {
        return Err(decoded_too_large());
    }
    // A tiny frame must not reserve a huge claimed size.
    let reserve = declared.min(src.len().saturating_mul(64));
    if let Some(out) = decode_independent_blocks(src, max_bytes, reserve) {
        return Ok(out);
    }
    read_bounded(lz4_flex::frame::FrameDecoder::new(src), max_bytes, reserve)
}

#[cfg(test)]
mod tests;
