//! Fixed-deadline drain of two pre-encoded batches through the public consumer.
//! CSV: round,warmup,due_ns,start_ns,first_ns,scan_ns,cpu_ns,wait_ns
//! Due and start share an origin. First and scan are elapsed from actual start.
#[path = "../tests/common/fetch_fixture.rs"]
mod fixture;
use bytes::BytesMut;
use fixture::{data_batch, FixtureBroker};
use partitionline::protocol::fetch::{encode_fetch_response, FetchedPartition, FetchedTopic};
use partitionline::{Consumer, IsolationLevel};
use std::time::{Duration, Instant};

const DEPTH: usize = 16_384;
const CAP: usize = 256;
const PERIOD: Duration = Duration::from_millis(20);
const WARMUPS: usize = 3;
const SAMPLES: usize = 9;

// Both the consumer and the loopback broker run on this thread. Scheduler
// counters may update coarsely. Missing or decreasing counters yield -1.
fn schedstat() -> Option<(i64, i64)> {
    let line = std::fs::read_to_string("/proc/thread-self/schedstat").ok()?;
    let mut fields = line.split_whitespace();
    let cpu = fields.next()?.parse().ok()?;
    let wait = fields.next()?.parse().ok()?;
    (cpu > 0 && wait >= 0).then_some((cpu, wait))
}

async fn fixture_broker() -> FixtureBroker {
    let values = vec![&b"v"[..]; DEPTH];
    let partitions = (0..2)
        .map(|p| {
            let mut part = FetchedPartition::partition_response(p, 0);
            part.high_watermark = DEPTH as i64;
            part.last_stable_offset = DEPTH as i64;
            part.log_start_offset = 0;
            part.records.push(data_batch(0, &values, None));
            part
        })
        .collect();
    let mut payload = BytesMut::new();
    encode_fetch_response(
        &mut payload,
        12,
        &[FetchedTopic {
            topic: "t".to_owned(),
            topic_id: [0; 16],
            partitions,
        }],
    )
    .unwrap();
    assert!(payload.len() <= 1_048_576);
    let mut empty = BytesMut::new();
    encode_fetch_response(&mut empty, 12, &[]).unwrap();
    FixtureBroker::start_with_handler_patch(
        "t",
        2,
        |_, _| Vec::new(),
        move |response| {
            assert!(response.ends_with(&empty));
            response.truncate(response.len() - empty.len());
            response.extend_from_slice(&payload);
        },
    )
    .await
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut broker = fixture_broker().await;
    let config = broker
        .config()
        .isolation(IsolationLevel::ReadUncommitted)
        .max_poll_records(CAP)
        .buffer_memory(DEPTH * 2);
    let mut consumer = Consumer::new(config).await.unwrap();
    consumer
        .assign_many([(("t", 0), 0), (("t", 1), 0)])
        .await
        .unwrap();
    let mut results = Vec::with_capacity(WARMUPS + SAMPLES);
    let origin = Instant::now();
    for round in 0..WARMUPS + SAMPLES {
        for p in 0..2 {
            consumer.seek("t", p, 0).unwrap();
        }
        let due = origin + PERIOD * (round as u32);
        if Instant::now() < due {
            tokio::time::sleep_until(due.into()).await;
        }
        let before = schedstat();
        let start = Instant::now();
        let mut first = 0;
        for page in 0..(DEPTH * 2 / CAP) {
            let rows = consumer.fetch().await.unwrap();
            if page == 0 {
                first = start.elapsed().as_nanos();
            }
            assert_eq!(rows.len(), CAP);
            for (i, row) in rows.iter().enumerate() {
                let n = page * CAP + i;
                assert_eq!(row.topic.as_str(), "t");
                assert_eq!(row.partition, (n / DEPTH) as i32);
                assert_eq!(row.offset, (n % DEPTH) as i64);
                assert_eq!(row.value(), Some(&b"v"[..]));
            }
        }
        let scan = start.elapsed().as_nanos();
        let (cpu, wait) = match (before, schedstat()) {
            (Some((c0, w0)), Some((c1, w1))) if c1 >= c0 && w1 >= w0 => (c1 - c0, w1 - w0),
            _ => (-1, -1),
        };
        assert_eq!(broker.last_fetch_version(), Some(12));
        assert_eq!(broker.attempt_count(), round + 1);
        assert_eq!(consumer.buffered_bytes(), 0);
        for p in 0..2 {
            assert_eq!(consumer.position("t", p).unwrap(), DEPTH as i64);
        }
        let due_ns = (due - origin).as_nanos();
        let start_ns = (start - origin).as_nanos();
        results.push((due_ns, start_ns, first, scan, cpu, wait));
    }
    consumer.close().await.unwrap();
    broker.shutdown().await;
    for (round, (due, start, first, scan, cpu, wait)) in results.into_iter().enumerate() {
        let warmup = u8::from(round < WARMUPS);
        println!("{round},{warmup},{due},{start},{first},{scan},{cpu},{wait}");
    }
}
