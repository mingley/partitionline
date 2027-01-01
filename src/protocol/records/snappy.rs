//! Snappy sections, in the framing Java clients use.

use super::compression::decoded_too_large;
use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::BytesMut;

/// snappy-java header: the magic, a version and the oldest compatible version.
/// Chunks follow, each a big-endian length and a raw Snappy block.
const HEADER: [u8; 16] = *b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01";
const MAGIC: &[u8] = b"\x82SNAPPY\0";

/// A longer section compresses on the blocking pool. Snappy packs a section in
/// one call, so it cannot yield in between.
const INLINE_LIMIT: usize = 4 * 1024 * 1024;

fn failed(error: snap::Error) -> Error {
    Error::protocol(error.to_string())
}

pub(super) fn snappy_compress_into(src: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let short = || Error::protocol("snappy framing short");
    let start = HEADER.len() + 4;
    let most = start + snap::raw::max_compress_len(src.len());
    out.clear();
    out.reserve(most);
    out.extend_from_slice(&HEADER);
    out.resize(most, 0);
    let block = out.get_mut(start..).ok_or_else(short)?;
    let size = snap::raw::Encoder::new()
        .compress(src, block)
        .map_err(failed)?;
    out.truncate(start + size);
    out.get_mut(HEADER.len()..start)
        .ok_or_else(short)?
        .copy_from_slice(&buf::u32_from_usize(size)?.to_be_bytes());
    Ok(())
}

/// [`snappy_compress_into`], moving a long section off the async threads.
pub(super) async fn snappy_compress_section(
    section: &mut BytesMut,
    out: &mut Vec<u8>,
) -> Result<()> {
    if section.len() <= INLINE_LIMIT {
        return snappy_compress_into(section, out);
    }
    let src = std::mem::take(section);
    let mut dst = std::mem::take(out);
    let result;
    (*section, *out, result) = tokio::task::spawn_blocking(move || {
        let result = snappy_compress_into(&src, &mut dst);
        (src, dst, result)
    })
    .await
    .map_err(|_| Error::protocol("snappy encode task"))?;
    result
}

/// Decode snappy-java chunks, or one raw block as librdkafka writes it.
pub(super) fn snappy_decompress(src: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    if src.len() <= HEADER.len() + 4 || !src.starts_with(MAGIC) {
        append_block(src, &mut out, max_bytes)?;
        return Ok(out);
    }
    let mut chunks = src.get(HEADER.len()..).unwrap_or_default();
    while let Some((size, rest)) = chunks.split_first_chunk::<4>() {
        let size = buf::usize_from_u32(u32::from_be_bytes(*size))?;
        let (block, rest) = rest
            .split_at_checked(size)
            .ok_or_else(|| Error::protocol("snappy-java chunk overruns buffer"))?;
        append_block(block, &mut out, max_bytes)?;
        chunks = rest;
    }
    if !chunks.is_empty() {
        return Err(Error::protocol("snappy-java short chunk"));
    }
    Ok(out)
}

fn append_block(block: &[u8], out: &mut Vec<u8>, max_bytes: usize) -> Result<()> {
    let size = snap::raw::decompress_len(block).map_err(failed)?;
    let start = out.len();
    let end = start.saturating_add(size);
    if end > max_bytes {
        return Err(decoded_too_large());
    }
    out.resize(end, 0);
    let target = out
        .get_mut(start..)
        .ok_or_else(|| Error::protocol("snappy output short"))?;
    let written = snap::raw::Decoder::new()
        .decompress(block, target)
        .map_err(failed)?;
    if written != size {
        return Err(Error::protocol("snappy decompressed length mismatch"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
