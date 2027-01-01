use super::super::batch::RecordBatch;
use super::super::decode::decode_record_batch;
use super::super::encode::encode_record_batch;
use super::super::layout::Records;
use super::*;
use bytes::{Bytes, BytesMut};

#[test]
fn control_record_type_and_end_txn_marker_match_java() {
    assert_eq!(ControlRecordType::Abort.type_id(), 0);
    assert_eq!(ControlRecordType::Commit.type_id(), 1);
    assert_eq!(ControlRecordType::LeaderChange.type_id(), 2);
    assert_eq!(ControlRecordType::SnapshotHeader.type_id(), 3);
    assert_eq!(ControlRecordType::SnapshotFooter.type_id(), 4);
    assert_eq!(ControlRecordType::KraftVersion.type_id(), 5);
    assert_eq!(ControlRecordType::KraftVoters.type_id(), 6);
    assert_eq!(ControlRecordType::Unknown.type_id(), -1);
    assert_eq!(ControlRecordType::from_type_id(0), ControlRecordType::Abort);
    assert_eq!(
        ControlRecordType::from_type_id(1),
        ControlRecordType::Commit
    );
    assert_eq!(
        ControlRecordType::from_type_id(99),
        ControlRecordType::Unknown
    );
    assert_eq!(ControlRecordType::Abort.to_string(), "ABORT");
    assert_eq!(ControlRecordType::Commit.to_string(), "COMMIT");
    assert_eq!(ControlRecordType::LeaderChange.to_string(), "LEADER_CHANGE");
    assert_eq!(ControlRecordType::Unknown.to_string(), "UNKNOWN");
    let commit_key = ControlRecordType::Commit.record_key().unwrap();
    assert_eq!(commit_key, [0, 0, 0, 1]);
    assert_eq!(
        ControlRecordType::parse(&commit_key).unwrap(),
        ControlRecordType::Commit
    );
    assert_eq!(
        ControlRecordType::parse_type_id(&[0, 1, 0, 0]).unwrap(),
        0,
        "newer key version still reads type at offset 2"
    );
    assert!(ControlRecordType::parse_type_id(&[0, 0, 0]).is_err());
    assert!(ControlRecordType::parse_type_id(&[0xff, 0xff, 0, 1]).is_err());
    assert!(ControlRecordType::Unknown.record_key().is_err());
    assert!(EndTransactionMarker::new(ControlRecordType::LeaderChange, 1).is_err());
    let marker = EndTransactionMarker::new(ControlRecordType::Abort, 7).unwrap();
    assert_eq!(marker.control_type(), ControlRecordType::Abort);
    assert_eq!(marker.coordinator_epoch(), 7);
    assert_eq!(marker.serialize_value(), [0, 0, 0, 0, 0, 7]);
    let batch = RecordBatch::with_end_transaction_marker(10, 99, 3, 42, 1, &marker).unwrap();
    assert!(batch.is_transactional());
    assert!(batch.is_control_batch());
    assert_eq!(batch.base_offset(), 10);
    assert_eq!(batch.partition_leader_epoch(), 3);
    assert_eq!(batch.producer_id(), 42);
    assert_eq!(batch.producer_epoch(), 1);
    assert_eq!(batch.base_sequence(), RecordBatch::NO_SEQUENCE);
    assert_eq!(batch.count(), 1);
    let decoded_marker =
        EndTransactionMarker::deserialize(batch.records().first().expect("marker record")).unwrap();
    assert_eq!(decoded_marker, marker);
    let mut buf = BytesMut::new();
    encode_record_batch(&mut buf, &batch).unwrap();
    let decoded = decode_record_batch(&mut &buf[..]).unwrap();
    assert!(decoded.is_control_batch());
    assert!(decoded.is_transactional());
    assert_eq!(decoded.base_offset(), 10);
    assert_eq!(
        EndTransactionMarker::deserialize(decoded.records().first().expect("marker record"))
            .unwrap(),
        marker
    );
    let commit = EndTransactionMarker::new(ControlRecordType::Commit, 0).unwrap();
    assert_eq!(
        EndTransactionMarker::deserialize(
            &Record::from_end_transaction_marker(0, &commit).unwrap()
        )
        .unwrap(),
        commit
    );
    assert!(EndTransactionMarker::deserialize(&Record {
        offset: 0,
        timestamp: 0,
        key: Some(Bytes::copy_from_slice(
            &ControlRecordType::LeaderChange.record_key().unwrap()
        )),
        value: Some(Bytes::from_static(&[0, 0, 0, 0, 0, 0])),
        headers: vec![],
    })
    .is_err());
    assert!(EndTransactionMarker::deserialize(&Record {
        offset: 0,
        timestamp: 0,
        key: Some(Bytes::copy_from_slice(
            &ControlRecordType::Abort.record_key().unwrap()
        )),
        value: Some(Bytes::from_static(&[0, 0, 0])),
        headers: vec![],
    })
    .is_err());
    assert_eq!(Records::OFFSET_OFFSET, 0);
    assert_eq!(Records::OFFSET_LENGTH, 8);
    assert_eq!(Records::SIZE_OFFSET, 8);
    assert_eq!(Records::SIZE_LENGTH, 4);
    assert_eq!(Records::LOG_OVERHEAD, 12);
    assert_eq!(Records::MAGIC_OFFSET, 16);
    assert_eq!(Records::MAGIC_LENGTH, 1);
    assert_eq!(Records::HEADER_SIZE_UP_TO_MAGIC, 17);
    assert_eq!(RecordBatch::CRC_OFFSET, Records::HEADER_SIZE_UP_TO_MAGIC);
    assert_eq!(
        RecordBatch::RECORD_BATCH_OVERHEAD - Records::LOG_OVERHEAD,
        49
    );
}
