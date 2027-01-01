//! Zstandard sections.

use super::compression::{decoded_too_large, ZstdLevel};
use super::DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES;
use crate::error::{Error, Result};

/// Decode a finite sequence of ordinary/skippable zstd frames. Header checks
/// run before backend allocation. Limits concern decoded bytes and declared
/// windows, not allocator capacity or process RSS.
pub(super) fn zstd_decompress(mut src: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
    const MAX_FRAMES: usize = 1024;
    let max_bytes = max_bytes.min(DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES);
    let max_u64 = u64::try_from(max_bytes)
        .map_err(|_| Error::protocol("zstd decode limit does not fit u64"))?;
    let window_limit = u64::try_from(DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES)
        .map_err(|_| Error::protocol("zstd window limit does not fit u64"))?;
    if src.is_empty() {
        return Err(Error::protocol("empty zstd frame sequence"));
    }
    let mut out = Vec::new();
    let mut decoder = None;
    let mut frames = 0;
    while !src.is_empty() {
        frames += 1;
        if frames > MAX_FRAMES {
            return Err(Error::protocol("zstd frame count exceeds 1024"));
        }
        let magic = u32::from_le_bytes(
            src.get(..4)
                .ok_or_else(|| Error::protocol("truncated zstd magic"))?
                .try_into()
                .map_err(|_| Error::protocol("truncated zstd magic"))?,
        );
        let consumed = if magic & 0xfffffff0 == 0x184d2a50 {
            let size = u32::from_le_bytes(
                src.get(4..8)
                    .ok_or_else(|| Error::protocol("truncated zstd skippable header"))?
                    .try_into()
                    .map_err(|_| Error::protocol("truncated zstd skippable header"))?,
            );
            8usize
                .checked_add(
                    usize::try_from(size)
                        .map_err(|_| Error::protocol("zstd skippable size overflow"))?,
                )
                .filter(|&end| end <= src.len())
                .ok_or_else(|| Error::protocol("truncated zstd skippable frame"))?
        } else {
            let header = zstd_rs::FrameHeader::parse(src)
                .map_err(|e| Error::protocol(format!("zstd frame header: {e}")))?;
            if header.window_size > window_limit {
                return Err(Error::protocol("zstd window exceeds 64 MiB"));
            }
            if header.dict_id != 0 {
                return Err(Error::Unsupported(
                    "zstd dictionaries are not supported".into(),
                ));
            }
            let used = u64::try_from(out.len())
                .map_err(|_| Error::protocol("zstd decoded size overflow"))?;
            if header
                .content_size
                .is_some_and(|size| size > max_u64.saturating_sub(used))
            {
                return Err(decoded_too_large());
            }
            decoder
                .get_or_insert_with(zstd_rs::Decompressor::new)
                .decompress_frame(src, None, max_bytes, &mut out)
                .map_err(|e| Error::protocol(format!("zstd decode: {e}")))?
        };
        if consumed == 0 || out.len() > max_bytes {
            return Err(Error::protocol("invalid zstd decoder progress or size"));
        }
        src = src
            .get(consumed..)
            .ok_or_else(|| Error::protocol("invalid zstd frame extent"))?;
    }
    Ok(out)
}

pub(super) fn zstd_compress_into(
    src: &[u8],
    out: &mut Vec<u8>,
    context: &mut Option<zstd_rs::Compressor>,
    level: ZstdLevel,
) -> Result<()> {
    if src.len() > DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES {
        return Err(Error::protocol("zstd record section exceeds 64 MiB"));
    }
    out.clear();
    if context.is_none() {
        *context = Some(
            zstd_rs::Compressor::new(zstd_rs::CompressionConfig {
                level: level.get(),
                window_log: 23,
                checksum: true,
                content_size: true,
                dict_id: false,
                format: zstd_rs::FrameFormat::Standard,
            })
            .map_err(|e| Error::protocol(format!("zstd encoder config: {e}")))?,
        );
    }
    context
        .as_mut()
        .ok_or_else(|| Error::protocol("missing zstd encoder"))?
        .compress(src, None, out)
        .map_err(|e| Error::protocol(format!("zstd encode: {e}")))?;
    if out.len() > DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES.saturating_add(64 * 1024) {
        return Err(Error::protocol(
            "zstd compressed section exceeds output limit",
        ));
    }
    Ok(())
}
