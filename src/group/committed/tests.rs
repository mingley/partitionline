use super::*;

use crate::group::tests::fetched_orders;

#[tokio::test(flavor = "current_thread")]
async fn indexed_fetched_offsets_match_one_shot() {
    use crate::protocol::group::{FetchedOffset, FetchedOffsetTopic};
    let fetched = [FetchedOffsetTopic {
        topic: "orders".into(),
        partitions: vec![
            FetchedOffset {
                partition: 0,
                offset: 4,
                leader_epoch: 1,
                metadata: String::new(),
                error_code: 0,
            },
            FetchedOffset {
                partition: 0,
                offset: 9,
                leader_epoch: 2,
                metadata: String::new(),
                error_code: 0,
            },
        ],
    }];
    let index = index_fetched_offsets(&fetched);
    assert_eq!(
        index.get(&("orders", 0)).copied().map(|part| part.offset),
        fetched_committed(&fetched, "orders", 0).map(|part| part.offset)
    );
    assert!(!index.contains_key(&("orders", 3)));
}
#[tokio::test(flavor = "current_thread")]
async fn committed_pairs_keep_the_last_copy_and_move_its_metadata() {
    let mut fetched = [
        fetched_orders(3),
        FetchedOffsetTopic {
            topic: "empty".into(),
            partitions: Vec::new(),
        },
        FetchedOffsetTopic {
            topic: "orders".into(),
            partitions: vec![
                FetchedOffset::partition_data(1, 17, None, "earlier", 0),
                FetchedOffset::partition_data(1, 22, Some(0), "new metadata", 0),
            ],
        },
    ];
    let metadata_ptr = fetched[2].partitions[1].metadata.as_ptr();
    let index = committed_offset_map(&mut fetched).unwrap();
    let mut actual = committed_offset_pairs(index);
    actual.sort_by_key(|(tp, _)| tp.partition);
    let offsets: Vec<_> = actual
        .iter()
        .map(|(tp, md)| (tp.partition, md.offset))
        .collect();
    assert_eq!(offsets, vec![(0, 0), (1, 22), (2, 2)]);
    assert_eq!(actual[1].1.metadata.as_ptr(), metadata_ptr);

    // An error on an earlier occurrence still fails the whole listing.
    fetched[0].partitions[1].error_code = 3;
    let error = committed_offset_map(&mut fetched).unwrap_err();
    assert_eq!(error.broker_code(), Some(3));
}
#[test]
fn committed_offsets_reuse_a_repeated_topic() {
    let mut fetched = [
        FetchedOffsetTopic {
            topic: "orders".into(),
            partitions: vec![FetchedOffset::new(0, 4, 0)],
        },
        FetchedOffsetTopic {
            topic: "orders".into(),
            partitions: vec![FetchedOffset::new(1, 9, 0), FetchedOffset::new(0, 8, 0)],
        },
    ];
    let map = committed_offset_map(&mut fetched).unwrap();
    assert_eq!(map.len(), 1);
    assert_eq!(
        map.get("orders")
            .and_then(|parts| parts.get(&1))
            .map(|row| row.offset),
        Some(9)
    );
    assert_eq!(
        map.get("orders")
            .and_then(|parts| parts.get(&0))
            .map(|row| row.offset),
        Some(8)
    );
    assert_eq!(
        fetched_committed(&fetched, "orders", 0).map(|part| part.offset),
        Some(8)
    );
    assert_eq!(
        fetched_committed(&fetched, "orders", 1).map(|part| part.offset),
        Some(9)
    );
    let mut failed = [FetchedOffsetTopic {
        topic: "orders".into(),
        partitions: vec![FetchedOffset::new(0, 4, 1)],
    }];
    assert!(check_fetched_offsets(&failed).is_err());
    assert!(committed_offset_map(&mut failed).is_err());
}
#[test]
fn committed_starts_uses_fetched_or_zero() {
    let wanted = vec![("t".into(), 0), ("t".into(), 1)];
    let fetched = vec![FetchedOffsetTopic {
        topic: "t".into(),
        partitions: vec![FetchedOffset::new(0, 5, 0)],
    }];
    let starts = committed_starts(&[("t".into(), 0)], &fetched, AutoOffsetReset::Earliest).unwrap();
    assert_eq!(starts, vec![("t".into(), 0, 5)]);
    assert_eq!(OffsetAndMetadata::INVALID_OFFSET, -1);
    assert!(committed_starts(&wanted, &fetched, AutoOffsetReset::None).is_err());
    assert!(committed_starts(&wanted, &fetched, AutoOffsetReset::Earliest).is_err());
    assert!(committed_starts(&wanted, &fetched, AutoOffsetReset::Latest).is_err());
}
