//! gzip sections.

use super::compression::{compressed_size_hint, read_bounded, Compression};
use crate::error::{Error, Result};
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use std::io::Write;

/// Input bytes compressed before other tasks get a turn.
const CHUNK: usize = 8 * 1024;

/// An encoder that writes into the capacity `out` already has.
fn encoder(src: &[u8], out: &mut Vec<u8>) -> GzEncoder<Vec<u8>> {
    out.clear();
    out.reserve(compressed_size_hint(src.len(), Compression::Gzip));
    GzEncoder::new(std::mem::take(out), flate2::Compression::default())
}

fn failed(error: std::io::Error) -> Error {
    Error::protocol(error.to_string())
}

pub(super) fn gzip_compress_into(src: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let mut encoder = encoder(src, out);
    encoder.write_all(src).map_err(failed)?;
    *out = encoder.finish().map_err(failed)?;
    Ok(())
}

/// [`gzip_compress_into`], yielding between chunks.
pub(super) async fn gzip_compress_yielding(src: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let mut encoder = encoder(src, out);
    for (index, chunk) in src.chunks(CHUNK).enumerate() {
        if index > 0 {
            tokio::task::yield_now().await;
        }
        encoder.write_all(chunk).map_err(failed)?;
    }
    *out = encoder.finish().map_err(failed)?;
    Ok(())
}

/// Decoded size claimed by the trailer, when it is believable.
fn size_hint(src: &[u8], max_bytes: usize) -> usize {
    let claimed = match src.last_chunk::<4>() {
        Some(tail) if src.len() >= 18 && src.starts_with(&[0x1f, 0x8b]) => {
            usize::try_from(u32::from_le_bytes(*tail)).unwrap_or(usize::MAX)
        }
        _ => 0,
    };
    if claimed > max_bytes {
        return 0;
    }
    claimed.min(src.len().saturating_mul(64))
}

pub(super) fn gzip_decompress(src: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
    read_bounded(GzDecoder::new(src), max_bytes, size_hint(src, max_bytes))
}

#[cfg(test)]
mod tests;
