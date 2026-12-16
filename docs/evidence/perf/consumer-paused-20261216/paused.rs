//! Drain two partitions through the public consumer with and without backpressure.
#[path = "../tests/common/fetch_fixture.rs"]
mod fixture;
use fixture::{data_batch, FixtureBroker};
use partitionline::protocol::fetch::{FetchedPartition, FetchedTopic};
use partitionline::{Consumer, IsolationLevel};
use std::time::Instant;

const DEPTH: usize = 16_384;
const CAP: usize = 256;
const PROBES: usize = 16;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let blocked = match std::env::args().nth(1).as_deref() {
        Some("paused") => true,
        Some("drain") => false,
        _ => panic!("expected paused or drain"),
    };
    let mut broker = FixtureBroker::start_with_handler("t", 2, |_, _| {
        let partitions = (0..2)
            .map(|partition| {
                let mut part = FetchedPartition::partition_response(partition, 0);
                part.high_watermark = DEPTH as i64;
                part.last_stable_offset = DEPTH as i64;
                part.records = vec![data_batch(0, &vec![&b"v"[..]; DEPTH], None)];
                part
            })
            .collect();
        vec![FetchedTopic {
            topic: "t".into(),
            topic_id: [0; 16],
            partitions,
        }]
    })
    .await;
    let config = broker
        .config()
        .isolation(IsolationLevel::ReadUncommitted)
        .max_poll_records(CAP)
        .buffer_memory(if blocked { DEPTH } else { DEPTH * 2 });
    let mut consumer = Consumer::new(config).await.unwrap();
    consumer
        .assign_many([(("t", 0), 0), (("t", 1), 0)])
        .await
        .unwrap();
    for round in 0..12 {
        consumer.resume([("t", 0)]);
        for p in 0..2 {
            consumer.seek("t", p, 0).unwrap();
        }
        let mut stalled = 0;
        let start = Instant::now();
        for page in 0..(DEPTH * 2 / CAP) {
            if blocked && page == 1 {
                consumer.pause([("t", 0)]);
                let before = Instant::now();
                for _ in 0..PROBES {
                    assert!(consumer.fetch().await.unwrap().is_empty());
                    assert_eq!(consumer.buffered_bytes(), DEPTH - CAP);
                    assert_eq!(consumer.fetch_cursor("t", 1).unwrap(), 0);
                }
                stalled = before.elapsed().as_nanos();
                consumer.resume([("t", 0)]);
            }
            if blocked && page == DEPTH / CAP {
                consumer.pause([("t", 0)]);
            }
            let rows = consumer.fetch().await.unwrap();
            assert_eq!(rows.len(), CAP);
            for (i, row) in rows.iter().enumerate() {
                let n = page * CAP + i;
                assert_eq!(row.partition, (n / DEPTH) as i32);
                assert_eq!(row.offset, (n % DEPTH) as i64);
                assert_eq!(row.value(), Some(&b"v"[..]));
            }
        }
        let elapsed = start.elapsed().as_nanos();
        assert_eq!(broker.attempt_count(), round + 1);
        assert_eq!(consumer.buffered_bytes(), 0);
        if round >= 3 {
            println!("{stalled},{elapsed}");
        }
    }
    consumer.close().await.unwrap();
    broker.shutdown().await;
}
