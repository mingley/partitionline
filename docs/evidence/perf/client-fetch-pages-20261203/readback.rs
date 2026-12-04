//! Verify a fixed single-partition history through the public Rust consumer.
use partitionline::{Consumer, ConsumerConfig, IsolationLevel, TopicPartition};
use std::error::Error;
use std::io::{self, BufRead};
use std::time::{Duration, Instant};

async fn scan(
    address: &str,
    topic: &str,
    count: usize,
    page: i32,
    limit: usize,
) -> Result<(), Box<dyn Error>> {
    let config = ConsumerConfig::bootstrap([address])
        .client_id("client-readback")
        .max_wait_ms(10)
        .min_bytes(1)
        .fetch_max_bytes(page)
        .max_partition_fetch_bytes(page)
        .max_poll_records(limit)
        .auto_commit(false)
        .isolation(IsolationLevel::ReadUncommitted);
    let mut reader = Consumer::new(config).await?;
    let partition = TopicPartition::new(topic, 0);
    let expected: Vec<_> = (0..count).map(|n| n.to_string().into_bytes()).collect();
    let low = reader.beginning_offsets([partition.clone()]).await?;
    let high = reader.end_offsets([partition.clone()]).await?;
    assert_eq!(low, [(partition.clone(), 0)]);
    assert_eq!(high, [(partition, i64::try_from(count)?)]);
    let mut seen = 0;
    let mut first_ns = None;
    let mut poll_ns = Vec::with_capacity(100);
    let mut poll_records = Vec::with_capacity(100);
    let start = Instant::now();
    reader.assign(topic, 0, 0).await?;
    let assign_ns = start.elapsed().as_nanos();
    while seen < count {
        let poll = Instant::now();
        let records = reader.fetch().await?;
        poll_ns.push(poll.elapsed().as_nanos());
        poll_records.push(records.len());
        if !records.is_empty() && first_ns.is_none() {
            first_ns = Some(start.elapsed().as_nanos());
        }
        for record in records.as_ref() {
            assert_eq!(record.partition(), 0);
            assert_eq!(record.offset(), i64::try_from(seen)?);
            assert_eq!(record.value(), Some(expected[seen].as_slice()));
            seen += 1;
        }
        if start.elapsed() > Duration::from_secs(20) {
            return Err(format!("scan timed out at {seen} of {count}").into());
        }
    }
    let scan_ns = start.elapsed().as_nanos();
    reader.close().await?;
    println!("{{\"records\":{seen},\"scan_ns\":{scan_ns},\"first_ns\":{},\"assign_ns\":{assign_ns},\"poll_ns\":{poll_ns:?},\"poll_records\":{poll_records:?}}}", first_ns.ok_or("empty history")?);
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 1)]
async fn main() -> Result<(), Box<dyn Error>> {
    let address = std::env::args().nth(1).ok_or("missing bootstrap address")?;
    for line in io::stdin().lock().lines() {
        let line = line?;
        let args: Vec<_> = line.split_whitespace().collect();
        if let [topic, count, page, limit] = args.as_slice() {
            scan(
                &address,
                topic,
                count.parse()?,
                page.parse()?,
                limit.parse()?,
            )
            .await?;
        } else {
            return Err("expected topic, record count, Fetch bytes and poll limit".into());
        }
    }
    Ok(())
}
