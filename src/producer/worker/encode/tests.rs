use super::super::groups::{OpenedProduceGroups, ProduceGroups};
use super::*;
use crate::producer::test_support::*;
use bytes::Bytes;

#[tokio::test(flavor = "current_thread")]
async fn ordinary_produce_keeps_timestamp_bounds_on_reencode() {
    use crate::protocol::api::{decode_produce_request, decode_produce_request_with_topic_ids};

    let codecs = [
        Compression::None,
        Compression::Gzip,
        Compression::Snappy,
        Compression::Lz4,
        #[cfg(feature = "zstd")]
        Compression::Zstd,
    ];
    let topic = Arc::<str>::from("orders");
    let topic_ids = [(Arc::clone(&topic), 1u128.to_be_bytes())];
    for version in [3, 9, 13] {
        for compression in codecs {
            if version < 7 && compression.id() == 4 {
                continue;
            }
            let pendings = [Some(8_000), None, Some(20_000), Some(-50)]
                .into_iter()
                .map(|timestamp| {
                    let mut pending = queued("orders", Some(0));
                    pending.rec.timestamp = timestamp;
                    pending
                })
                .collect();
            let mut groups = [(Arc::clone(&topic), 0, pendings)];
            let mut buf = BytesMut::new();
            let mut scratch = CompressScratch::default();
            let mut grouped = ProduceGroupScratch::default();
            let mut prior = None;
            for now in [12_000, 90_000] {
                buf.clear();
                encode_produce_body_async(
                    &mut buf,
                    version,
                    -1,
                    1_000,
                    &mut groups,
                    &topic_ids,
                    compression,
                    now,
                    57,
                    3,
                    0,
                    Some("writer"),
                    &mut scratch,
                    &mut grouped,
                )
                .await
                .unwrap();
                let mut wire = buf.as_ref();
                let topics = if version == 13 {
                    let (.., topics, decoded_ids) =
                        decode_produce_request_with_topic_ids(&mut wire).unwrap();
                    assert_eq!(decoded_ids, [topic_ids[0].1]);
                    topics
                } else {
                    decode_produce_request(&mut wire, version).unwrap().3
                };
                assert!(wire.is_empty());
                let records = &topics[0].partitions[0].records;
                assert_eq!(records.base_timestamp, 8_000);
                assert_eq!(records.max_timestamp, 20_000);
                assert_eq!(
                    records
                        .records
                        .iter()
                        .map(|record| record.timestamp)
                        .collect::<Vec<_>>(),
                    [8_000, 12_000, 20_000, -50],
                );
                if let Some(previous) = prior.replace(buf.to_vec()) {
                    assert_eq!(previous, &buf[..]);
                }
            }
        }
    }
}

#[test]
fn an_uncompressed_produce_sizes_its_batch_once() {
    let topic = Arc::<str>::from("orders");
    let pendings: Vec<_> = (0..32)
        .map(|_| {
            let mut pending = queued("orders", Some(0));
            pending.rec.topic = Arc::clone(&topic);
            pending.rec.key = Some(Bytes::from_static(b"key"));
            pending.rec.value = Some(Bytes::from(vec![b'v'; 64]));
            pending.size = record_size(&pending.rec);
            pending
        })
        .collect();
    let mut groups = [(Arc::clone(&topic), 0, pendings)];
    let mut scratch = CompressScratch::default();
    let mut grouped = ProduceGroupScratch::default();
    for version in [3_i16, 9] {
        let mut buf = BytesMut::new();
        encode_produce_body(
            &mut buf,
            version,
            1,
            1_000,
            &mut groups,
            &[],
            Compression::None,
            5,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            None,
            &mut scratch,
            &mut grouped,
        )
        .unwrap();
        let len = buf.len();
        let capacity = buf.capacity();
        assert!(capacity >= len);
        assert!(capacity < 64 * 1024);
        buf.clear();
        encode_produce_body(
            &mut buf,
            version,
            1,
            1_000,
            &mut groups,
            &[],
            Compression::None,
            5,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            None,
            &mut scratch,
            &mut grouped,
        )
        .unwrap();
        assert_eq!(buf.len(), len);
        assert_eq!(buf.capacity(), capacity);
    }
}

#[test]
fn a_classic_gzip_produce_sizes_its_batch_once() {
    let topic = Arc::<str>::from("orders");
    let pendings: Vec<_> = (0..8)
        .map(|_| {
            let mut pending = queued("orders", Some(0));
            pending.rec.topic = Arc::clone(&topic);
            pending.rec.value = Some(Bytes::from(vec![b'v'; 32]));
            pending.size = record_size(&pending.rec);
            pending
        })
        .collect();
    let mut groups = [(topic, 0, pendings)];
    let mut scratch = CompressScratch::default();
    let mut grouped = ProduceGroupScratch::default();
    let mut buf = BytesMut::new();
    encode_produce_body(
        &mut buf,
        3,
        1,
        1_000,
        &mut groups,
        &[],
        Compression::Gzip,
        5,
        RecordBatch::NO_PRODUCER_ID,
        RecordBatch::NO_PRODUCER_EPOCH,
        None,
        &mut scratch,
        &mut grouped,
    )
    .unwrap();
    let len = buf.len();
    let capacity = buf.capacity();
    assert!(capacity >= len);
    assert!(capacity < 64 * 1024);
    buf.clear();
    encode_produce_body(
        &mut buf,
        3,
        1,
        1_000,
        &mut groups,
        &[],
        Compression::Gzip,
        5,
        RecordBatch::NO_PRODUCER_ID,
        RecordBatch::NO_PRODUCER_EPOCH,
        None,
        &mut scratch,
        &mut grouped,
    )
    .unwrap();
    assert_eq!(buf.len(), len);
    assert_eq!(buf.capacity(), capacity);
}

#[test]
fn uncompressed_produce_writes_the_sized_batch_header() {
    let pending = queued("orders", Some(0));
    let mut groups = [(Arc::clone(&pending.rec.topic), 0, vec![pending])];
    let mut scratch = CompressScratch::default();
    let mut grouped = ProduceGroupScratch::default();
    for version in [3_i16, 9] {
        let mut buf = BytesMut::new();
        encode_produce_body(
            &mut buf,
            version,
            1,
            1_000,
            &mut groups,
            &[],
            Compression::None,
            5,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            None,
            &mut scratch,
            &mut grouped,
        )
        .unwrap();
        assert!(buf.len() > 12, "v{version} produce body");
    }
}

#[test]
fn a_one_partition_produce_group_has_no_shell() {
    let groups = ProduceGroups::One((Arc::from("t"), 0, vec![queued("t", Some(0))]));
    let OpenedProduceGroups { one, shell } = groups.into_one_many();
    assert!(one.is_some());
    assert_eq!(shell.capacity(), 0);
}

#[test]
fn produce_topics_index_their_groups_by_name() {
    let orders = Arc::<str>::from("orders");
    let group = |topic: &Arc<str>, partition| (Arc::clone(topic), partition, Vec::new());
    let mut index = ProduceGroupScratch::default();
    let mut check = |groups: &[_], topics: &[usize], parts: &[&[usize]]| {
        index_produce_groups(groups, &mut index);
        assert_eq!(index.topics, topics);
        for (at, part) in parts.iter().enumerate() {
            assert_eq!(index.parts[at], *part);
        }
    };
    let mixed = [
        group(&orders, 1),
        group(&orders, 0),
        group(&Arc::from("pay"), 0),
    ];
    check(&mixed, &[0, 2], &[&[0, 1], &[2]]);
    check(&mixed[..2], &[0], &[&[0, 1]]);
    // Two handles for one name are one topic.
    let aliased = [group(&orders, 0), group(&Arc::from("orders"), 3)];
    check(&aliased, &[0], &[&[0, 1]]);
    check(&[], &[], &[]);
}
