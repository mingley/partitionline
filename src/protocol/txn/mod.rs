//! AddPartitionsToTxn, AddOffsetsToTxn, EndTxn, WriteTxnMarkers, and
//! TxnOffsetCommit (api keys 24–28).

mod add_offsets;
mod add_partitions;
mod end_txn;
mod errors;
mod markers;
mod offset_commit;
#[cfg(test)]
mod tests;

use std::collections::HashMap;

pub use add_offsets::{
    decode_add_offsets_to_txn_request, decode_add_offsets_to_txn_response,
    encode_add_offsets_to_txn_request, encode_add_offsets_to_txn_response,
    encode_add_offsets_to_txn_response_with_throttle, AddOffsetsToTxnRequest,
    AddOffsetsToTxnResponse,
};
pub use add_partitions::{
    decode_add_partitions_to_txn_request, decode_add_partitions_to_txn_response,
    decode_add_partitions_to_txn_topics_response, encode_add_partitions_to_txn_request,
    encode_add_partitions_to_txn_response, encode_add_partitions_to_txn_topics_response,
    encode_add_partitions_to_txn_topics_response_with_throttle, AddPartitionsToTxnPartitionResult,
    AddPartitionsToTxnRequest, AddPartitionsToTxnResponse, AddPartitionsToTxnTopicResult,
    TxnPartitionsTopic,
};
pub(crate) use add_partitions::{encode_add_partitions_to_txn_borrowed, BorrowedTxnTopic};
pub use end_txn::{
    decode_end_txn_request, decode_end_txn_response, encode_end_txn_request,
    encode_end_txn_response, encode_end_txn_response_with_throttle, EndTxnRequest, EndTxnResponse,
    TransactionResult,
};
pub use errors::{
    can_handle_abortable_error, classify_add_offsets_error, classify_add_partitions_error,
    classify_end_txn_error, classify_init_producer_id_error, classify_produce_error,
    classify_txn_offset_commit_error, client_epoch_bump_capable, TxnErrorDisposition,
};
pub use markers::{
    decode_write_txn_markers_request, decode_write_txn_markers_request_with_transaction_versions,
    decode_write_txn_markers_response, encode_write_txn_markers_request,
    encode_write_txn_markers_request_with_transaction_versions, encode_write_txn_markers_response,
    WritableTxnMarker, WritableTxnMarkerPartitionResult, WritableTxnMarkerResult,
    WritableTxnMarkerTopic, WritableTxnMarkerTopicResult, WritableTxnMarkerWithVersion,
    WriteTxnMarkersRequest, WriteTxnMarkersResponse,
};
pub use offset_commit::{
    decode_txn_offset_commit_request, decode_txn_offset_commit_response,
    decode_txn_offset_commit_topics_response, encode_txn_offset_commit_request,
    encode_txn_offset_commit_response, encode_txn_offset_commit_topics_response,
    encode_txn_offset_commit_topics_response_with_throttle, TxnOffsetCommitMember,
    TxnOffsetCommitRequest, TxnOffsetCommitResponse, TxnOffsetCommitResponsePartition,
    TxnOffsetCommitResponseTopic, TxnOffsetPartition, TxnOffsetTopic,
};
pub(crate) use offset_commit::{
    encode_txn_offset_commit_borrowed, BorrowedTxnOffsetPartition, BorrowedTxnOffsetTopic,
};

/// AddPartitionsToTxn (24).
pub const ADD_PARTITIONS_TO_TXN: i16 = 24;

/// AddOffsetsToTxn (25).
pub const ADD_OFFSETS_TO_TXN: i16 = 25;

/// EndTxn (26).
pub const END_TXN: i16 = 26;

/// Append `value` under `topic`. The name is copied once, into the group.
/// Later values for that name append. `slots` borrows the caller's names.
fn remember_topic<'a, T>(
    groups: &mut Vec<(String, Vec<T>)>,
    slots: &mut HashMap<&'a str, usize>,
    topic: &'a str,
    value: T,
) {
    if let Some(&slot) = slots.get(topic) {
        if let Some((_, parts)) = groups.get_mut(slot) {
            parts.push(value);
            return;
        }
    }
    let slot = groups.len();
    let _ = slots.insert(topic, slot);
    groups.push((topic.to_owned(), vec![value]));
}

/// WriteTxnMarkers (27).
pub const WRITE_TXN_MARKERS: i16 = 27;

/// TxnOffsetCommit (28).
pub const TXN_OFFSET_COMMIT: i16 = 28;
