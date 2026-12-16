//! Run once against each fresh loopback RF1 operator in legacy and Kafka modes.
use partitionline::{Acks, Admin, Consumer, NewTopic, ProduceRecord, Producer, ProducerConfig};
use std::time::Duration;

const TOPIC: &str = "sparse-offsets";
const PARTITIONS: i32 = 2_049;
const POPULATED: [(i32, i64); 5] = [(0, 1), (1, 2), (1_024, 3), (1_025, 4), (2_048, 5)];

fn keys() -> impl Iterator<Item = (&'static str, i32)> {
    (0..PARTITIONS).rev().map(|p| (TOPIC, p))
}

fn count(p: i32) -> i64 {
    POPULATED
        .iter()
        .find(|(id, _)| *id == p)
        .map_or(0, |row| row.1)
}

fn timestamp(p: i32, offset: i64) -> i64 {
    1_700_000_000_000 + i64::from(p) * 100 + offset * 10
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let address = args.next().ok_or("usage: sparse ADDRESS")?;
    assert!(args.next().is_none());
    assert!(address.parse::<std::net::SocketAddr>()?.ip().is_loopback());
    let mut admin = Admin::connect(address.clone()).await?;
    let created = admin
        .create_topics(&[NewTopic::new(TOPIC, PARTITIONS, 1)], 30_000, false)
        .await?;
    assert_eq!(created.len(), 1);
    assert_eq!(created[0].name, TOPIC);
    assert_eq!(created[0].error_code, 0);
    admin.close().await?;

    let producer = Producer::new(
        ProducerConfig::bootstrap([address.clone()])
            .acks(Acks::All)
            .idempotent(false)
            .linger(Duration::ZERO),
    )
    .await?;
    for (p, count) in POPULATED {
        for offset in 0..count {
            let record = ProduceRecord::to(TOPIC)
                .partition(p)
                .timestamp(timestamp(p, offset))
                .value(offset.to_be_bytes().to_vec());
            let receipt = producer.send(record).await?;
            assert_eq!((receipt.partition, receipt.offset), (p, offset));
        }
    }
    producer.close().await?;

    let mut consumer = Consumer::connect(address).await?;
    let starts = consumer.beginning_offsets(keys()).await?;
    let ends = consumer.end_offsets(keys()).await?;
    let n = usize::try_from(PARTITIONS)?;
    assert_eq!((starts.len(), ends.len()), (n, n));
    for ((topic, p), ((first, start), (last, end))) in keys().zip(starts.into_iter().zip(ends)) {
        assert_eq!((first.topic.as_str(), first.partition), (topic, p));
        assert_eq!(first, last);
        assert_eq!((start, end), (0, count(p)), "partition {p}");
    }
    // Exact first and last timestamps, between records, and beyond all records.
    let mut hits = 0;
    for delta in [0, 1, 40, 41] {
        let queries = keys().map(|key| (key, timestamp(key.1, 0) + delta));
        let rows = consumer.offsets_for_times(queries).await?;
        assert_eq!(rows.len(), n);
        for ((topic, p), (tp, found)) in keys().zip(rows) {
            assert_eq!((tp.topic.as_str(), tp.partition), (topic, p));
            let expected = (0..count(p))
                .find(|&i| i * 10 >= delta)
                .map(|i| (i, timestamp(p, i)));
            let actual = found.map(|r| (r.offset, r.timestamp));
            assert_eq!(actual, expected, "partition {p}, delta {delta}");
            hits += usize::from(found.is_some());
        }
    }
    assert_eq!(hits, 10);
    consumer.close().await?;
    println!(
        "ok partitions={n} records=15 beginning={n} end={n} timestamps={} hits={hits} misses={}",
        4 * n,
        4 * n - hits
    );
    Ok(())
}
