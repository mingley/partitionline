//! Reusable buffers for compressed batches.

use super::batch::RecordBatch;
use super::compression::Compression;
#[cfg(feature = "zstd")]
use super::compression::ZstdLevel;
#[cfg(feature = "zstd")]
use super::encode::encoded_record_wire;
use super::encode::{BatchHeader, EncodeRecord};
use super::gzip::{gzip_compress_into, gzip_compress_yielding};
use super::lz4::{lz4_compress_into, lz4_compress_yielding};
use super::record_wire::{absolute_offset_delta, encode_record, timestamp_delta, HeaderWire};
use super::snappy::{snappy_compress_into, snappy_compress_section};
#[cfg(feature = "zstd")]
use super::zstd::zstd_compress_into;
#[cfg(feature = "zstd")]
use super::DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES;
use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::BytesMut;
use lz4_flex::block::CompressTable;

/// Buffers that compressed batches reuse instead of allocating.
///
/// A produce worker owns one. Uncompressed batches only use the header widths.
/// The caps come from `ProducerConfig::produce_batch_bytes`. After each batch,
/// a buffer more than twice its cap is replaced with one at the cap (see
/// `docs/resource-contract.md`).
pub struct CompressScratch {
    pub(super) section: BytesMut,
    pub(super) packed: Vec<u8>,
    /// Match table for LZ4 blocks. Made for the first LZ4 batch.
    lz4_table: Option<CompressTable>,
    /// Header widths for the record being encoded. Cleared per record and kept
    /// across batches.
    pub(crate) header_wires: Vec<HeaderWire>,
    section_cap: usize,
    packed_cap: usize,
    #[cfg(feature = "zstd")]
    zstd_level: ZstdLevel,
    #[cfg(feature = "zstd")]
    zstd_max_batch_bytes: usize,
    #[cfg(feature = "zstd")]
    pub(super) zstd_encoder: Option<zstd_rs::Compressor>,
}

impl CompressScratch {
    /// Scratch with 1 MiB caps (the Java default batch size).
    pub fn new() -> Self {
        Self::with_caps(1024 * 1024, 1024 * 1024)
    }

    /// Scratch with explicit caps. Caps below 1 KiB are raised to 1 KiB so
    /// the section floor below always applies.
    pub fn with_caps(section_cap: usize, packed_cap: usize) -> Self {
        Self {
            section: BytesMut::new(),
            packed: Vec::new(),
            lz4_table: None,
            header_wires: Vec::new(),
            section_cap: section_cap.max(1024),
            packed_cap: packed_cap.max(1024),
            #[cfg(feature = "zstd")]
            zstd_level: ZstdLevel::default(),
            #[cfg(feature = "zstd")]
            zstd_max_batch_bytes: 0,
            #[cfg(feature = "zstd")]
            zstd_encoder: None,
        }
    }

    /// Select a validated zstd level; changing it drops the old encoder context.
    #[cfg(feature = "zstd")]
    pub fn set_zstd_level(&mut self, level: ZstdLevel) {
        if self.zstd_level != level {
            self.zstd_encoder = None;
            self.zstd_level = level;
        }
    }

    /// Limit the complete encoded zstd batch, including its Kafka header.
    /// Zero disables this extra cap; the codec's 64 MiB input limit still applies.
    #[cfg(feature = "zstd")]
    pub fn set_zstd_max_batch_bytes(&mut self, bytes: usize) {
        self.zstd_max_batch_bytes = bytes;
    }

    pub(crate) fn reserve_section(&mut self, bytes: usize) {
        if self.section.capacity() < bytes {
            self.section.reserve(bytes - self.section.len());
        }
    }

    /// Compress the section into `packed`.
    pub(super) fn compress(&mut self, compression: Compression) -> Result<()> {
        let (section, packed) = (&self.section, &mut self.packed);
        match compression {
            Compression::Gzip => gzip_compress_into(section, packed),
            Compression::Snappy => snappy_compress_into(section, packed),
            Compression::Lz4 => {
                let table = self.lz4_table.get_or_insert_with(CompressTable::large);
                lz4_compress_into(section, packed, table)
            }
            #[cfg(feature = "zstd")]
            Compression::Zstd => {
                zstd_compress_into(section, packed, &mut self.zstd_encoder, self.zstd_level)
            }
            Compression::None => Err(Error::protocol("internal: uncompressed pack")),
        }
    }

    /// [`Self::compress`], letting other tasks run.
    async fn compress_yielding(&mut self, compression: Compression) -> Result<()> {
        let (section, packed) = (&mut self.section, &mut self.packed);
        match compression {
            Compression::Gzip => gzip_compress_yielding(section, packed).await,
            Compression::Snappy => snappy_compress_section(section, packed).await,
            Compression::Lz4 => {
                let table = self.lz4_table.get_or_insert_with(CompressTable::large);
                lz4_compress_yielding(section, packed, table).await
            }
            _ => self.compress(compression),
        }
    }

    /// Length of the batch that holds `packed`.
    fn framed_len(&self, compression: Compression) -> Result<usize> {
        let framed = self
            .packed
            .len()
            .saturating_add(buf::usize_from_i32(RecordBatch::RECORD_BATCH_OVERHEAD)?);
        #[cfg(feature = "zstd")]
        if compression == Compression::Zstd
            && self.zstd_max_batch_bytes != 0
            && framed > self.zstd_max_batch_bytes
        {
            return Err(Error::RecordTooLarge {
                size: u64::try_from(framed).unwrap_or(u64::MAX),
                max: u64::try_from(self.zstd_max_batch_bytes).unwrap_or(u64::MAX),
                config: Error::MAX_REQUEST_SIZE_CONFIG,
            });
        }
        #[cfg(not(feature = "zstd"))]
        let _ = compression;
        Ok(framed)
    }

    /// Forget a batch that could not be packed.
    fn abandon(&mut self) {
        self.section.clear();
        self.packed.clear();
        #[cfg(feature = "zstd")]
        {
            self.zstd_encoder = None;
        }
    }

    pub(crate) fn shrink_to_caps(&mut self) {
        #[cfg(feature = "zstd")]
        if self.section.capacity() > self.section_cap.saturating_mul(2)
            || self.packed.capacity() > self.packed_cap.saturating_mul(2)
        {
            self.zstd_encoder = None;
        }
        if self.section.capacity() > self.section_cap.saturating_mul(2) {
            self.section = BytesMut::with_capacity(self.section_cap);
        }
        if self.packed.capacity() > self.packed_cap.saturating_mul(2) {
            self.packed = Vec::with_capacity(self.packed_cap);
        }
    }
}

impl Default for CompressScratch {
    fn default() -> Self {
        Self::new()
    }
}

/// Compress `records` into the scratch payload and return the framed batch length.
///
/// The length is [`RecordBatch::RECORD_BATCH_OVERHEAD`] plus the packed
/// payload, matching [`write_packed_batch`](super::write_packed_batch).
pub fn pack_compressed_batch<'a, I>(
    header: &BatchHeader,
    records: I,
    scratch: &mut CompressScratch,
) -> Result<usize>
where
    I: IntoIterator<Item = EncodeRecord<'a>>,
{
    let framed = fill_section(header, records, scratch).and_then(|compression| {
        scratch.compress(compression)?;
        scratch.framed_len(compression)
    });
    if framed.is_err() {
        scratch.abandon();
    }
    framed
}

/// Like [`pack_compressed_batch`], yielding while compression takes long.
pub(crate) async fn pack_compressed_batch_yielding<'a, I>(
    header: &BatchHeader,
    records: I,
    scratch: &mut CompressScratch,
) -> Result<usize>
where
    I: IntoIterator<Item = EncodeRecord<'a>>,
{
    let framed = match fill_section(header, records, scratch) {
        Ok(compression) => scratch
            .compress_yielding(compression)
            .await
            .and_then(|()| scratch.framed_len(compression)),
        Err(error) => Err(error),
    };
    if framed.is_err() {
        scratch.abandon();
    }
    framed
}

/// Write the uncompressed records into the scratch section.
fn fill_section<'a, I>(
    header: &BatchHeader,
    records: I,
    scratch: &mut CompressScratch,
) -> Result<Compression>
where
    I: IntoIterator<Item = EncodeRecord<'a>>,
{
    let compression = Compression::from_attributes(header.attributes)?;
    scratch.section.clear();
    scratch.section.reserve(1024);
    let mut written = 0;
    for (index, record) in records.into_iter().enumerate() {
        #[cfg(feature = "zstd")]
        if compression == Compression::Zstd {
            // Check before copying the record: the decoder has the same limit.
            let size = encoded_record_wire(header, index, &record)?;
            if scratch.section.len().saturating_add(size) > DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES {
                return Err(Error::protocol("zstd record section exceeds 64 MiB"));
            }
        }
        encode_record(
            &mut scratch.section,
            &record,
            absolute_offset_delta(header.base_offset, index)?,
            timestamp_delta(header.base_timestamp, record.timestamp)?,
            &mut scratch.header_wires,
        )?;
        written = index + 1;
    }
    check_count(header, written)?;
    Ok(compression)
}

pub(super) fn check_count(header: &BatchHeader, written: usize) -> Result<()> {
    if header.count != buf::i32_from_usize(written)? {
        return Err(Error::protocol("record count differs from header"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
