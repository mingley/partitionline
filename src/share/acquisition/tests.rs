use super::super::ack_batches::single_leader_node;
use super::*;
use crate::protocol::share::ACK_ACCEPT;
use std::sync::Arc;

#[tokio::test]
async fn an_overlapping_extend_keeps_the_earlier_acquisition() {
    let topic = crate::consumer::TopicName::from("orders");
    let mut map = AcquisitionMap::new();
    let earlier = Acquisition {
        node: 1,
        delivery_count: 2,
        expires_at: None,
    };
    let later = Acquisition {
        node: 1,
        delivery_count: 1,
        expires_at: None,
    };
    remember_acquisition(&mut map, &topic, 0, 1, earlier);
    remember_acquisition(&mut map, &topic, 0, 0, later);
    remember_acquisition(&mut map, &topic, 0, 1, later);
    assert_eq!(
        acquisition_at(&map, &topic, 0, 1).map(|found| found.delivery_count),
        Some(2)
    );
}
#[tokio::test]
async fn stacked_ack_batches_cover_a_run() {
    let mut runs = vec![AcquisitionRun {
        partition: 0,
        first: 0,
        last: 3,
        acquisition: Acquisition {
            node: 1,
            delivery_count: 1,
            expires_at: None,
        },
    }];
    let batch = AcknowledgementBatch {
        first_offset: 0,
        last_offset: 1,
        types: vec![ACK_ACCEPT],
    };
    drop_covered_runs(&mut runs, 0, &[batch.clone(), batch]);
    assert!(runs.is_empty());
}
#[tokio::test]
async fn a_partial_ack_keeps_the_acquisition_buffer() {
    let acquisition = Acquisition {
        node: 1,
        delivery_count: 1,
        expires_at: None,
    };
    let mut runs = Vec::with_capacity(8);
    runs.push(AcquisitionRun {
        partition: 0,
        first: 1,
        last: 4,
        acquisition,
    });
    let stored = runs.as_ptr();
    drop_covered_runs(
        &mut runs,
        0,
        &[AcknowledgementBatch {
            first_offset: 2,
            last_offset: 3,
            types: vec![ACK_ACCEPT],
        }],
    );
    assert_eq!(runs.as_ptr(), stored);
    assert_eq!(runs.len(), 2);
    assert_eq!(runs.first().map(|run| (run.first, run.last)), Some((1, 1)));
    assert_eq!(runs.get(1).map(|run| (run.first, run.last)), Some((4, 4)));
    let expiry = Some(std::time::Instant::now());
    let renewed = expiry.map(|at| at + std::time::Duration::from_secs(5));
    let mut live = vec![AcquisitionRun {
        partition: 0,
        first: 1,
        last: 4,
        acquisition: Acquisition {
            expires_at: expiry,
            ..acquisition
        },
    }];
    renew_covered_runs(
        &mut live,
        0,
        &[AcknowledgementBatch {
            first_offset: 2,
            last_offset: 3,
            types: vec![ACK_ACCEPT],
        }],
        renewed,
    );
    assert_eq!(
        live.iter()
            .map(|run| (run.first, run.last, run.acquisition.expires_at))
            .collect::<Vec<_>>(),
        vec![(1, 1, expiry), (2, 3, renewed), (4, 4, expiry)]
    );
}
#[tokio::test]
async fn a_share_topic_keeps_one_acquisition_entry() {
    let mut map = AcquisitionMap::new();
    let topic = crate::consumer::TopicName::from("orders");
    let again = crate::consumer::TopicName::from("orders");
    let stored = Acquisition {
        node: 2,
        delivery_count: 1,
        expires_at: None,
    };
    remember_acquisition(&mut map, &topic, 0, 1, stored);
    remember_acquisition(
        &mut map,
        &again,
        0,
        2,
        Acquisition {
            node: 2,
            delivery_count: 1,
            expires_at: None,
        },
    );
    assert_eq!(map.len(), 1);
    assert_eq!(map.get("orders").map(|runs| runs.len()), Some(1));
    assert_eq!(acquisition_count(&map), 2);
    assert_eq!(acquisition_node_for_range(&map, "orders", 0, 1, 2), Some(2));
    assert_eq!(acquisition_node_for_range(&map, "orders", 0, 1, 3), None);
    assert_eq!(
        acquisition_at(&map, &topic, 0, 1).map(|found| found.node),
        Some(2)
    );
    assert_eq!(
        acquisition_at(&map, &again, 0, 2).map(|found| found.delivery_count),
        Some(1)
    );
    let partitions = vec![(
        Arc::<str>::from("orders"),
        0,
        vec![AcknowledgementBatch {
            first_offset: 1,
            last_offset: 2,
            types: vec![ACK_ACCEPT],
        }],
    )];
    let kept = partitions
        .first()
        .and_then(|part| part.2.first())
        .map(|batch| batch.types.as_ptr())
        .expect("ack type");
    let direct = single_leader_node(&map, &partitions);
    assert_eq!(direct, Some(2));
    assert_eq!(
        partitions
            .first()
            .and_then(|part| part.2.first())
            .map(|batch| batch.types.as_ptr()),
        Some(kept)
    );
    assert!(single_leader_node(&AcquisitionMap::new(), &partitions).is_none());
}
