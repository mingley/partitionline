use super::super::acknowledge::{group_share_ack_topics, share_ack_expected, share_partition_set};
use super::*;
use crate::protocol::share::{ACK_ACCEPT, ACK_REJECT};
use crate::share::tests::rec;

#[tokio::test(flavor = "current_thread")]
async fn grouped_share_ack_topics_keep_the_first_id() {
    let resolved = vec![
        ([2; 16], 0, Vec::new()),
        ([1; 16], 4, Vec::new()),
        ([2; 16], 1, Vec::new()),
    ];
    let topics = group_share_ack_topics(resolved);
    assert_eq!(topics.len(), 2);
    assert_eq!(topics.first().map(|topic| topic.topic_id), Some([2; 16]));
    assert_eq!(
        topics.first().map(|topic| topic
            .partitions
            .iter()
            .map(|(part, _)| *part)
            .collect::<Vec<_>>()),
        Some(vec![0, 1])
    );
    assert_eq!(topics.get(1).map(|topic| topic.topic_id), Some([1; 16]));
}
#[tokio::test(flavor = "current_thread")]
async fn indexed_sent_ack_batches_keep_the_first_list() {
    let first = AcknowledgementBatch {
        first_offset: 4,
        last_offset: 4,
        types: vec![ACK_ACCEPT],
    };
    let later = AcknowledgementBatch {
        first_offset: 9,
        last_offset: 9,
        types: vec![ACK_REJECT],
    };
    let topics = vec![ShareAckTopic {
        topic_id: [1; 16],
        partitions: vec![(0, vec![first.clone()]), (0, vec![later]), (1, Vec::new())],
    }];
    let indexed = index_sent_ack_batches(&topics);
    assert_eq!(indexed.len(), 2);
    assert_eq!(
        indexed.get(&([1; 16], 0)).copied(),
        Some(sent_ack_batches_by_id(&topics, [1; 16], 0))
    );
    assert_eq!(
        indexed
            .get(&([1; 16], 0))
            .and_then(|batches| batches.first())
            .map(|batch| batch.first_offset),
        Some(4)
    );
    assert!(indexed
        .get(&([1; 16], 1))
        .is_some_and(|batches| batches.is_empty()));
}
#[tokio::test(flavor = "current_thread")]
async fn indexed_ack_drops_match_one_at_a_time() {
    let batch = |offset| AcknowledgementBatch {
        first_offset: offset,
        last_offset: offset,
        types: vec![ACK_ACCEPT],
    };
    let pending = vec![
        (Arc::<str>::from("orders"), 0, vec![batch(1)]),
        (Arc::<str>::from("orders"), 0, vec![batch(3)]),
        (Arc::<str>::from("orders"), 1, vec![batch(5), batch(6)]),
        (Arc::<str>::from("payments"), 1, vec![batch(7)]),
    ];
    let mut one = pending.clone();
    drop_sent_ack_batches(&mut one, "orders", 0, &[batch(1)]);
    drop_sent_ack_batches(&mut one, "orders", 1, &[batch(5)]);
    let mut indexed = pending;
    let slots = index_ack_partition_slots(&indexed);
    let mut cleared = clear_indexed_ack_batches(&mut indexed, &slots, "orders", 0, &[batch(1)]);
    cleared |= clear_indexed_ack_batches(&mut indexed, &slots, "orders", 1, &[batch(5)]);
    drop_empty_ack_partitions(&mut indexed, cleared);
    assert_eq!(indexed, one);
}
#[tokio::test(flavor = "current_thread")]
async fn indexed_share_acks_keep_the_first_partition() {
    let topics = vec![ShareAckTopic {
        topic_id: [1; 16],
        partitions: vec![(0, Vec::new()), (0, Vec::new()), (1, Vec::new())],
    }];
    let expected = share_ack_expected(&topics);
    assert_eq!(expected.len(), 2);
    assert!(expected.contains(&([1; 16], 0)) && expected.contains(&([1; 16], 1)));
}
#[tokio::test(flavor = "current_thread")]
async fn indexed_share_partitions_match_the_request() {
    let requested = vec![2, 0, 2, 1];
    let allowed = share_partition_set(&requested);
    assert_eq!(allowed.len(), 3);
    assert!(allowed.contains(&0) && allowed.contains(&1) && allowed.contains(&2));
}
#[test]
fn acknowledgement_batches_collapses_contiguous_offsets() {
    let recs = [rec(0, 1), rec(0, 3), rec(0, 2), rec(1, 9)];
    let batches = acknowledgement_batches(&recs, ACK_ACCEPT);
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].0.as_ref(), "t");
    assert!(Arc::ptr_eq(&batches[0].0, &batches[1].0));
    assert_eq!(batches[0].1, 0);
    assert_eq!(batches[0].2.len(), 1);
    assert_eq!(batches[0].2[0].first_offset, 1);
    assert_eq!(batches[0].2[0].last_offset, 3);
    assert_eq!(batches[0].2[0].types, vec![ACK_ACCEPT]);
    assert_eq!(batches[1].0.as_ref(), "t");
    assert_eq!(batches[1].1, 1);
    assert_eq!(batches[1].2[0].first_offset, 9);
    assert_eq!(batches[1].2[0].last_offset, 9);
}
#[test]
fn one_partition_ack_offsets_keep_their_buffer() {
    let recs = [rec(0, 3), rec(0, 1), rec(0, 2), rec(0, 2)];
    let mut offsets = Vec::new();
    let mut pairs = Vec::new();
    let mut topic = None;
    let mut ack_types = Vec::new();
    let mut spare_batches = Vec::new();
    let mut first = Vec::new();
    super::acknowledgement_batches_with(
        &recs,
        ACK_ACCEPT,
        &mut offsets,
        &mut pairs,
        &mut topic,
        &mut ack_types,
        &mut first,
        &mut spare_batches,
    );
    let ptr = offsets.as_ptr();
    let list = first.as_ptr();
    let kept = first
        .first()
        .map(|part| Arc::clone(&part.0))
        .expect("partition");
    let kept_types = first
        .first()
        .and_then(|part| part.2.first())
        .map(|batch| batch.types.as_ptr())
        .expect("ack type");
    let mut kept_batches = first
        .first_mut()
        .map(|part| std::mem::take(&mut part.2))
        .expect("batches");
    let batch_ptr = kept_batches.as_ptr();
    for batch in kept_batches.drain(..) {
        ack_types.push(batch.types);
    }
    spare_batches.push(kept_batches);
    first.clear();
    super::acknowledgement_batches_with(
        &recs,
        ACK_ACCEPT,
        &mut offsets,
        &mut pairs,
        &mut topic,
        &mut ack_types,
        &mut first,
        &mut spare_batches,
    );
    assert_eq!(first.as_ptr(), list);
    assert_eq!(first.first().map(|part| part.2.as_ptr()), Some(batch_ptr));
    let again = &first;
    assert_eq!(offsets.as_ptr(), ptr);
    let again_name = again
        .first()
        .map(|part| Arc::clone(&part.0))
        .expect("partition");
    assert!(Arc::ptr_eq(&kept, &again_name));
    assert_eq!(
        again
            .first()
            .and_then(|part| part.2.first())
            .map(|batch| batch.types.as_ptr()),
        Some(kept_types)
    );
    assert_eq!(again.len(), 1);
    assert_eq!(
        again
            .first()
            .and_then(|part| part.2.first())
            .map(|batch| { (batch.first_offset, batch.last_offset) }),
        Some((1, 3))
    );
}
#[test]
fn one_topic_ack_pairs_keep_their_buffer() {
    let recs = [rec(1, 4), rec(0, 2), rec(0, 1), rec(1, 5)];
    let mut offsets = Vec::new();
    let mut pairs = Vec::new();
    let mut topic = None;
    let mut ack_types = Vec::new();
    let mut spare_batches = Vec::new();
    let mut first = Vec::new();
    super::acknowledgement_batches_with(
        &recs,
        ACK_ACCEPT,
        &mut offsets,
        &mut pairs,
        &mut topic,
        &mut ack_types,
        &mut first,
        &mut spare_batches,
    );
    let ptr = pairs.as_ptr();
    let mut again = Vec::new();
    super::acknowledgement_batches_with(
        &recs,
        ACK_ACCEPT,
        &mut offsets,
        &mut pairs,
        &mut topic,
        &mut ack_types,
        &mut again,
        &mut spare_batches,
    );
    assert_eq!(pairs.as_ptr(), ptr);
    assert_eq!(first.len(), 2);
    assert_eq!(
        first
            .first()
            .map(|part| (part.1, part.2.first().map(|batch| batch.first_offset))),
        Some((0, Some(1)))
    );
    assert_eq!(
        first
            .get(1)
            .map(|part| (part.1, part.2.first().map(|batch| batch.last_offset))),
        Some((1, Some(5)))
    );
    assert_eq!(first, again);
}
#[test]
fn acknowledgement_batches_splits_on_gap() {
    let recs = [rec(0, 1), rec(0, 4)];
    let batches = acknowledgement_batches(&recs, ACK_REJECT);
    assert_eq!(batches[0].2.len(), 2);
    assert_eq!(batches[0].2[0].first_offset, 1);
    assert_eq!(batches[0].2[0].last_offset, 1);
    assert_eq!(batches[0].2[1].first_offset, 4);
    assert_eq!(batches[0].2[1].types, vec![ACK_REJECT]);
}
#[test]
fn acknowledgements_go_to_the_broker_that_acquired_them() {
    let partitions = vec![(
        Arc::<str>::from("orders"),
        0,
        vec![AcknowledgementBatch {
            first_offset: 1,
            last_offset: 3,
            types: vec![ACK_ACCEPT],
        }],
    )];
    let grouped = group_acks_by_acquisition_node(
        |_topic, _partition, offset| match offset {
            1 | 2 => Some(4),
            3 => Some(9),
            _ => None,
        },
        |_, _, _, _| None,
        &partitions,
    );
    assert!(grouped.is_ok());
    if let Ok(grouped) = grouped {
        assert_eq!(grouped.len(), 2);
        let first = grouped.get(&4).and_then(|parts| parts.first());
        let second = grouped.get(&9).and_then(|parts| parts.first());
        assert_eq!(
            first
                .and_then(|part| part.2.first())
                .map(|batch| batch.first_offset),
            Some(1)
        );
        assert_eq!(
            first
                .and_then(|part| part.2.first())
                .map(|batch| batch.last_offset),
            Some(2)
        );
        assert_eq!(
            second
                .and_then(|part| part.2.first())
                .map(|batch| batch.first_offset),
            Some(3)
        );
        assert_eq!(
            second
                .and_then(|part| part.2.first())
                .map(|batch| batch.last_offset),
            Some(3)
        );
        assert_eq!(
            first
                .and_then(|part| part.2.first())
                .map(|batch| batch.types.as_slice()),
            Some([ACK_ACCEPT].as_slice())
        );
        assert_eq!(
            second
                .and_then(|part| part.2.first())
                .map(|batch| batch.types.as_slice()),
            Some([ACK_ACCEPT].as_slice())
        );
    }
    let missing = group_acks_by_acquisition_node(|_, _, _| None, |_, _, _, _| None, &partitions);
    assert!(missing.is_err());
    let same = vec![(
        Arc::<str>::from("orders"),
        0,
        vec![AcknowledgementBatch {
            first_offset: 1,
            last_offset: 4,
            types: vec![ACK_ACCEPT],
        }],
    )];
    let same_node = group_acks_by_acquisition_node(|_, _, _| Some(4), |_, _, _, _| None, &same);
    assert!(same_node.is_ok());
    if let Ok(same_node) = same_node {
        assert_eq!(same_node.get(&4).map(Vec::as_slice), Some(same.as_slice()));
    }
    let mixed = vec![(
        Arc::<str>::from("orders"),
        0,
        vec![AcknowledgementBatch {
            first_offset: 1,
            last_offset: 2,
            types: vec![ACK_ACCEPT, ACK_REJECT],
        }],
    )];
    let mixed = group_acks_by_acquisition_node(
        |_topic, _partition, offset| Some(if offset == 1 { 4 } else { 9 }),
        |_, _, _, _| None,
        &mixed,
    );
    assert!(mixed.is_ok());
    if let Ok(mixed) = mixed {
        assert_eq!(
            mixed
                .get(&4)
                .and_then(|parts| parts.first())
                .and_then(|part| part.2.first())
                .map(|batch| batch.types.as_slice()),
            Some([ACK_ACCEPT].as_slice())
        );
        assert_eq!(
            mixed
                .get(&9)
                .and_then(|parts| parts.first())
                .and_then(|part| part.2.first())
                .map(|batch| batch.types.as_slice()),
            Some([ACK_REJECT].as_slice())
        );
    }
    let mut pending = vec![
        (
            Arc::<str>::from("orders"),
            0,
            vec![AcknowledgementBatch {
                first_offset: 1,
                last_offset: 2,
                types: vec![ACK_ACCEPT],
            }],
        ),
        (
            Arc::<str>::from("orders"),
            0,
            vec![AcknowledgementBatch {
                first_offset: 3,
                last_offset: 3,
                types: vec![ACK_ACCEPT],
            }],
        ),
    ];
    let partition_buf = pending.as_ptr();
    let kept_batches = pending.get(1).map(|part| part.2.as_ptr());
    drop_sent_ack_batches(
        &mut pending,
        "orders",
        0,
        &[AcknowledgementBatch {
            first_offset: 1,
            last_offset: 2,
            types: vec![ACK_ACCEPT],
        }],
    );
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending
            .first()
            .and_then(|part| part.2.first())
            .map(|batch| batch.first_offset),
        Some(3)
    );
    assert_eq!(pending.as_ptr(), partition_buf);
    assert_eq!(pending.first().map(|part| part.2.as_ptr()), kept_batches);
}
