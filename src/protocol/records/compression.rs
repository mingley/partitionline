//! Compression codecs and levels.

use super::gzip::gzip_decompress;
use super::lz4::lz4_decompress;
use super::snappy::snappy_decompress;
#[cfg(feature = "zstd")]
use super::zstd::zstd_decompress;
use super::{ATTR_COMPRESSION_CODEC, DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES};
use crate::error::{Error, Result};
use bytes::Bytes;
use std::fmt;
use std::io::Read;

/// Validated zstd encoder level for the optional `zstd` feature.
///
/// Levels 1 through 19 are supported; 3 is the default. Zero, negative levels
/// and levels above 19 are rejected rather than silently mapped by a backend.
#[cfg(feature = "zstd")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ZstdLevel(i32);

#[cfg(feature = "zstd")]
impl ZstdLevel {
    /// Lowest supported compression level.
    pub const MIN: i32 = 1;
    /// Highest supported compression level.
    pub const MAX: i32 = 19;
    /// Validate an explicitly selected level.
    pub fn new(level: i32) -> Result<Self> {
        if !(Self::MIN..=Self::MAX).contains(&level) {
            return Err(Error::protocol("zstd level must be between 1 and 19"));
        }
        Ok(Self(level))
    }
    /// The selected level.
    #[must_use]
    pub const fn get(self) -> i32 {
        self.0
    }
}

#[cfg(feature = "zstd")]
impl Default for ZstdLevel {
    fn default() -> Self {
        Self(3)
    }
}

/// Kafka record-batch compression codec.
///
/// The optional `zstd` feature enables bounded decoding and encoding with
/// explicit levels 1 through 19 (default 3).
///
/// [`std::fmt::Display`] is Java `CompressionType.toString` (`gzip`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(i16)]
pub enum Compression {
    /// Uncompressed.
    #[default]
    None = 0,
    /// gzip (`flate2`; zlib-rs with the default `zlib-rs` feature, otherwise
    /// miniz_oxide). See `docs/compression.md`.
    Gzip = 1,
    /// Snappy.
    Snappy = 2,
    /// LZ4 frame.
    Lz4 = 3,
    /// Zstandard, enabled by the optional `zstd` feature.
    #[cfg(feature = "zstd")]
    Zstd = 4,
}

impl Compression {
    /// Codec from the low 3 bits of batch attributes.
    pub fn from_attributes(attr: i16) -> Result<Self> {
        match attr & ATTR_COMPRESSION_CODEC {
            0 => Ok(Self::None),
            1 => Ok(Self::Gzip),
            2 => Ok(Self::Snappy),
            3 => Ok(Self::Lz4),
            #[cfg(feature = "zstd")]
            4 => Ok(Self::Zstd),
            #[cfg(not(feature = "zstd"))]
            4 => Err(Error::Unsupported("zstd requires the zstd feature".into())),
            n => Err(Error::protocol(format!("unsupported compression {n}"))),
        }
    }

    /// Java `CompressionType.forName` (`none` / `gzip` / `snappy` / `lz4`).
    /// Empty is [`Self::None`]. `zstd` requires the optional feature.
    pub fn from_name(name: &str) -> Result<Self> {
        match name {
            "none" | "" => Ok(Self::None),
            "gzip" => Ok(Self::Gzip),
            "snappy" => Ok(Self::Snappy),
            "lz4" => Ok(Self::Lz4),
            #[cfg(feature = "zstd")]
            "zstd" => Ok(Self::Zstd),
            #[cfg(not(feature = "zstd"))]
            "zstd" => Err(Error::Unsupported("zstd requires the zstd feature".into())),
            other => Err(Error::protocol(format!(
                "Unknown compression name: {other}"
            ))),
        }
    }

    /// Java `CompressionType.id`.
    #[must_use]
    pub fn id(self) -> i8 {
        match self {
            Self::None => 0,
            Self::Gzip => 1,
            Self::Snappy => 2,
            Self::Lz4 => 3,
            #[cfg(feature = "zstd")]
            Self::Zstd => 4,
        }
    }

    /// Java `CompressionType.forId`. Unknown or disabled ids return `None`.
    #[must_use]
    pub fn from_id(id: i32) -> Option<Self> {
        match id {
            0 => Some(Self::None),
            1 => Some(Self::Gzip),
            2 => Some(Self::Snappy),
            3 => Some(Self::Lz4),
            #[cfg(feature = "zstd")]
            4 => Some(Self::Zstd),
            _ => None,
        }
    }

    /// Config name for this codec.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Gzip => "gzip",
            Self::Snappy => "snappy",
            Self::Lz4 => "lz4",
            #[cfg(feature = "zstd")]
            Self::Zstd => "zstd",
        }
    }

    /// Java `CompressionType.GZIP.MIN_LEVEL` (`Deflater.BEST_SPEED`).
    pub const GZIP_MIN_LEVEL: i32 = 1;
    /// Java `CompressionType.GZIP.MAX_LEVEL` (`Deflater.BEST_COMPRESSION`).
    pub const GZIP_MAX_LEVEL: i32 = 9;
    /// Java `CompressionType.GZIP.DEFAULT_LEVEL` (`Deflater.DEFAULT_COMPRESSION`).
    pub const GZIP_DEFAULT_LEVEL: i32 = -1;
    /// Java `CompressionType.LZ4` min (`LZ4Constants`).
    pub const LZ4_MIN_LEVEL: i32 = 1;
    /// Java `CompressionType.LZ4` max (`LZ4Constants`).
    pub const LZ4_MAX_LEVEL: i32 = 17;
    /// Java `CompressionType.LZ4` default (`LZ4Constants`).
    pub const LZ4_DEFAULT_LEVEL: i32 = 9;

    fn levels_unsupported(self) -> Error {
        Error::Unsupported(format!(
            "Compression levels are not defined for this compression type: {}",
            self.as_str()
        ))
    }

    /// Java `CompressionType.defaultLevel`.
    ///
    /// Codecs without an encoder level are [`Error::Unsupported`].
    pub fn default_level(self) -> Result<i32> {
        match self {
            Self::Gzip => Ok(Self::GZIP_DEFAULT_LEVEL),
            Self::Lz4 => Ok(Self::LZ4_DEFAULT_LEVEL),
            #[cfg(feature = "zstd")]
            Self::Zstd => Ok(ZstdLevel::default().get()),
            other => Err(other.levels_unsupported()),
        }
    }

    /// Java `CompressionType.minLevel`.
    ///
    /// [`Self::None`] / [`Self::Snappy`] are [`Error::Unsupported`].
    pub fn min_level(self) -> Result<i32> {
        match self {
            Self::Gzip => Ok(Self::GZIP_MIN_LEVEL),
            Self::Lz4 => Ok(Self::LZ4_MIN_LEVEL),
            #[cfg(feature = "zstd")]
            Self::Zstd => Ok(ZstdLevel::MIN),
            other => Err(other.levels_unsupported()),
        }
    }

    /// Java `CompressionType.maxLevel`.
    ///
    /// [`Self::None`] / [`Self::Snappy`] are [`Error::Unsupported`].
    pub fn max_level(self) -> Result<i32> {
        match self {
            Self::Gzip => Ok(Self::GZIP_MAX_LEVEL),
            Self::Lz4 => Ok(Self::LZ4_MAX_LEVEL),
            #[cfg(feature = "zstd")]
            Self::Zstd => Ok(ZstdLevel::MAX),
            other => Err(other.levels_unsupported()),
        }
    }

    /// Compress a payload the way record batches / PushTelemetry do.
    #[cfg(test)]
    pub(crate) fn codec_compress(self, src: &[u8]) -> Result<Vec<u8>> {
        use super::{gzip::*, lz4::*, snappy::*};
        let mut out = Vec::new();
        match self {
            Self::None => out.extend_from_slice(src),
            Self::Gzip => gzip_compress_into(src, &mut out)?,
            Self::Snappy => snappy_compress_into(src, &mut out)?,
            Self::Lz4 => {
                lz4_compress_into(src, &mut out, &mut lz4_flex::block::CompressTable::large())?
            }
            #[cfg(feature = "zstd")]
            Self::Zstd => {
                let mut context = None;
                super::zstd::zstd_compress_into(src, &mut out, &mut context, ZstdLevel::default())?;
            }
        }
        Ok(out)
    }

    /// Decompress a payload the way record batches / PushTelemetry do,
    /// enforcing [`DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES`].
    pub(crate) fn codec_decompress(self, src: &[u8]) -> Result<Vec<u8>> {
        self.codec_decompress_bounded(src, DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES)
    }

    /// Decompress a payload enforcing an explicit decoded-byte ceiling.
    pub(crate) fn codec_decompress_bounded(self, src: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
        match self {
            Self::None if src.len() > max_bytes => Err(decoded_too_large()),
            Self::None => Ok(src.to_vec()),
            Self::Gzip => gzip_decompress(src, max_bytes),
            Self::Snappy => snappy_decompress(src, max_bytes),
            Self::Lz4 => lz4_decompress(src, max_bytes),
            #[cfg(feature = "zstd")]
            Self::Zstd => zstd_decompress(src, max_bytes),
        }
    }

    /// Like [`Self::codec_decompress_bounded`], sharing bytes that are not compressed.
    pub(super) fn decompress_section(self, section: Bytes, max_bytes: usize) -> Result<Bytes> {
        if self == Self::None && section.len() <= max_bytes {
            return Ok(section);
        }
        self.codec_decompress_bounded(&section, max_bytes)
            .map(Bytes::from)
    }

    /// [`Self::decompress_section`], moving long work off the async threads.
    pub(super) async fn decompress_section_async(
        self,
        section: Bytes,
        max_bytes: usize,
    ) -> Result<Bytes> {
        if self == Self::None || section.len() <= INLINE_DECOMPRESS {
            return self.decompress_section(section, max_bytes);
        }
        tokio::task::spawn_blocking(move || self.decompress_section(section, max_bytes))
            .await
            .map_err(|_| Error::protocol("batch decompress task"))?
    }
}

impl fmt::Display for Compression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A longer compressed section decompresses on the blocking pool.
const INLINE_DECOMPRESS: usize = 64 * 1024;

pub(super) fn decoded_too_large() -> Error {
    Error::protocol("Decompressed batch exceeds maximum allowable size")
}

/// Read to the end, failing once the output passes `max_bytes`.
pub(super) fn read_bounded(reader: impl Read, max_bytes: usize, reserve: usize) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    out.try_reserve(reserve.min(max_bytes))
        .map_err(|_| Error::protocol("decompressed batch reserve"))?;
    let limit = u64::try_from(max_bytes).unwrap_or(u64::MAX);
    let _read = reader
        .take(limit.saturating_add(1))
        .read_to_end(&mut out)
        .map_err(|e| Error::protocol(e.to_string()))?;
    if out.len() > max_bytes {
        return Err(decoded_too_large());
    }
    Ok(out)
}

/// Bytes to reserve for the compressed form of `len` bytes.
pub(super) fn compressed_size_hint(len: usize, compression: Compression) -> usize {
    let size = i32::try_from(len).unwrap_or(i32::MAX);
    usize::try_from(estimate_compressed_size_in_bytes(size, compression)).unwrap_or(0)
}

/// Java `AbstractRecords.estimateCompressedSizeInBytes`.
pub(super) fn estimate_compressed_size_in_bytes(size: i32, compression: Compression) -> i32 {
    if compression == Compression::None {
        size
    } else {
        (size / 2).clamp(1024, 65_536)
    }
}
