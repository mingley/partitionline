//! Magic-v2 RecordBatch codec (gzip, snappy, LZ4; optional zstd).

mod batch;
mod batch_bytes;
mod budget;
mod compression;
mod control;
mod decode;
mod decode_record;
mod display;
mod encode;
mod encoded_batch;
mod framing;
mod gzip;
mod header;
mod layout;
mod lz4;
mod record;
mod record_wire;
mod scratch;
mod short_keys;
mod slot_list;
mod snappy;
#[cfg(test)]
mod tests;
mod timestamp_type;
#[cfg(feature = "zstd")]
mod zstd;

pub use batch::RecordBatch;
pub(crate) use budget::DecodeMetadataBudget;
pub use compression::Compression;
#[cfg(feature = "zstd")]
pub use compression::ZstdLevel;
pub use control::{ControlRecordType, EndTransactionMarker};
pub use decode::{
    decode_record_batch, decode_record_batch_with_limit, decode_record_batches,
    decode_record_batches_with_limit,
};
pub(crate) use decode::{decode_record_batch_reusing, decode_record_batches_with_budget};
pub(crate) use display::{
    write_java_optional, write_java_optional_bytes, write_java_record_headers,
};
pub use encode::{
    encode_record_batch, encode_record_batch_with_offsets, uncompressed_batch_len,
    write_packed_batch, write_record_batch, write_record_batch_scratch, BatchHeader, EncodeRecord,
};
#[expect(deprecated, reason = "still part of the public API")]
pub use encode::{
    encode_record_batch_cooperative, uncompressed_batch_len_cooperative,
    write_uncompressed_batch_cooperative,
};
pub(crate) use encode::{encoded_record_wire, finish_record_batch, start_record_batch};
pub(crate) use encoded_batch::EncodedBatch;
pub(crate) use framing::{small_framed_batch_count, split_record_batches_cooperative_with_budget};
pub use header::Header;
pub use layout::Records;
pub use record::Record;
pub(crate) use record_wire::{
    absolute_offset_delta, encode_record, record_size_upper_bound, timestamp_delta,
};
pub(crate) use scratch::{
    abandon_packed, append_packed_record, begin_packed_section, finish_packed_section_cooperative,
};
pub use scratch::{pack_compressed_batch, CompressScratch};
pub(crate) use slot_list::{BatchList, SlotList};
pub use timestamp_type::TimestampType;

/// Record batch magic for Kafka 0.11+ (v2).
pub const MAGIC_V2: i8 = 2;

const OFFSET_OVERFLOW: &str = "record offset overflow";

const TIMESTAMP_OVERFLOW: &str = "record timestamp overflow";

/// Default upper bound on decompressed record-batch bytes (64 MiB).
///
/// This ceiling protects against decompression bombs during gzip, snappy,
/// LZ4 and optional zstd decoding. It is set strictly above `ConsumerConfig::max_partition_fetch_bytes`
/// (16 MiB default) so that legitimate oversized first batches can still make
/// progress under Kafka's oversized-first-batch delivery rule.
pub const DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES: usize = 64 * 1024 * 1024;

/// RecordBatch attributes: low three bits, the compression codec.
///
/// Java `DefaultRecordBatch.COMPRESSION_CODEC_MASK`. Codec 0 is uncompressed.
pub const ATTR_COMPRESSION_CODEC: i16 = 0x07;

/// RecordBatch attributes: transactional.
pub const ATTR_TRANSACTIONAL: i16 = 0x10;

/// RecordBatch attributes: control batch (commit/abort marker).
pub const ATTR_CONTROL: i16 = 0x20;

/// RecordBatch attributes: delete horizon. When set,
/// [`RecordBatch::delete_horizon_ms`] is [`RecordBatch::base_timestamp`].
pub const ATTR_DELETE_HORIZON: i16 = 0x40;

/// RecordBatch attributes bit 3: [`TimestampType::LogAppendTime`] when set,
/// [`TimestampType::CreateTime`] when clear (Java `TIMESTAMP_TYPE_MASK`).
pub const ATTR_TIMESTAMP_TYPE: i16 = 0x08;
