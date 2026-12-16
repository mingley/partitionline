//! Public offset calls over loopback. One input line per sample burst.
use partitionline::{
    Admin, Consumer, NewTopic, ProduceRecord, Producer, ProducerConfig, TopicPartition,
    LATEST_TIMESTAMP,
};
use std::io::{self, BufRead, Write};
use std::time::Instant;

fn end(index: i32) -> i64 {
    if index < 64 {
        i64::from(index % 7 + 1)
    } else {
        0
    }
}

fn check(tp: &TopicPartition, offset: i64, index: i32) {
    assert_eq!(tp.topic, "bench");
    assert_eq!(tp.partition, index);
    assert_eq!(offset, end(index));
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = std::env::args().nth(1).ok_or("missing address")?;
    assert!(addr.parse::<std::net::SocketAddr>()?.ip().is_loopback());
    let mut admin = Admin::connect(addr.clone()).await?;
    if std::env::args().nth(2).as_deref() == Some("create") {
        let results = admin
            .create_topics(&[NewTopic::new("bench", 1024, 1)], 30_000, false)
            .await?;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].error_code, 0);
        admin.close().await?;
        let mut config = ProducerConfig::bootstrap([addr]).linger(std::time::Duration::ZERO);
        config.enable_idempotence = false;
        let producer = Producer::new(config).await?;
        for p in 0..64 {
            for i in 0..end(p) {
                let receipt = producer
                    .send(
                        ProduceRecord::to("bench")
                            .partition(p)
                            .value(i.to_be_bytes().to_vec()),
                    )
                    .await?;
                assert_eq!(receipt.partition, p);
                assert_eq!(receipt.offset, i);
            }
        }
        producer.close().await?;
        return Ok(());
    }
    let mut consumer = Consumer::connect(addr).await?;
    println!("ready");
    io::stdout().flush()?;
    for line in io::stdin().lock().lines() {
        let line = line?;
        let mut args = line.split_whitespace();
        let role = args.next().ok_or("role")?;
        let n = args.next().ok_or("count")?.parse::<i32>()?;
        let calls = args.next().ok_or("calls")?.parse::<usize>()?;
        assert!((1..=1024).contains(&n) && (1..=100).contains(&calls));
        let mut timings = Vec::with_capacity(calls);
        for _ in 0..calls {
            let query = (0..n).rev().map(|p| ("bench", p));
            let start = Instant::now();
            if role == "admin" {
                let rows = admin
                    .list_offsets(query.map(|tp| (tp, LATEST_TIMESTAMP)))
                    .await?;
                timings.push(start.elapsed().as_nanos());
                assert_eq!(rows.len(), n as usize);
                for ((tp, result), index) in rows.iter().zip((0..n).rev()) {
                    check(tp, result.offset, index);
                    assert_eq!(result.timestamp, -1);
                    assert_eq!(result.leader_epoch, None);
                }
            } else {
                assert_eq!(role, "consumer");
                let rows = consumer.end_offsets(query).await?;
                timings.push(start.elapsed().as_nanos());
                assert_eq!(rows.len(), n as usize);
                for ((tp, result), index) in rows.iter().zip((0..n).rev()) {
                    check(tp, *result, index);
                }
            }
        }
        println!("{timings:?}");
        io::stdout().flush()?;
    }
    admin.close().await?;
    consumer.close().await?;
    Ok(())
}
