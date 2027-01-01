use super::*;
use bytes::Bytes;

#[test]
fn a_failed_encode_restores_the_callers_buffer() {
    let record = |offset| Record {
        offset,
        timestamp: 0,
        key: None,
        value: Some(Bytes::from_static(b"x")),
        headers: Vec::new(),
    };
    let mut batch = RecordBatch::from_records(vec![record(0), record(1)]);
    let mut header = batch_header_from(&batch).unwrap();
    header.count = 3;
    batch.records.swap(0, 1);
    for codec in [Compression::None, Compression::Lz4] {
        let mut output = BytesMut::from(&b"prefix"[..]);
        header.attributes = codec as i16;
        let records = batch.records.iter().map(EncodeRecord::from_record);
        assert!(write_record_batch(&mut output, &header, records).is_err());
        assert_eq!(output.as_ref(), b"prefix");

        let batch = batch.clone().with_compression(codec);
        assert!(encode_record_batch_with_offsets(&mut output, &batch, 1).is_err());
        assert_eq!(output.as_ref(), b"prefix");
    }
}
