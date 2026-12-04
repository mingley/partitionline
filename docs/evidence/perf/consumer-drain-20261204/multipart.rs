//! Checked 32-partition catch-up through the public Partitionline consumer.
use partitionline::{Consumer, ConsumerConfig, IsolationLevel, TopicPartition};
use std::error::Error;
use std::io::{self, BufRead};
use std::time::{Duration, Instant};

const PARTITIONS: usize = 32;

async fn scan(
    address: &str,
    topic: &str,
    count: usize,
    page: i32,
    limit: usize,
) -> Result<(), Box<dyn Error>> {
    assert!(count > 0 && count.is_multiple_of(PARTITIONS));
    let per_partition = count / PARTITIONS;
    let config = ConsumerConfig::bootstrap([address])
        .client_id("multipart-readback")
        .max_wait_ms(10)
        .min_bytes(1)
        .fetch_max_bytes(page)
        .max_partition_fetch_bytes(page)
        .max_poll_records(limit)
        .auto_commit(false)
        .isolation(IsolationLevel::ReadUncommitted);
    let mut reader = Consumer::new(config).await?;
    let partitions: Vec<_> = (0..PARTITIONS)
        .map(|p| TopicPartition::new(topic, p as i32))
        .collect();
    let expected: Vec<_> = (0..count).map(|n| n.to_string().into_bytes()).collect();
    let mut low = reader.beginning_offsets(partitions.clone()).await?;
    let mut high = reader.end_offsets(partitions.clone()).await?;
    low.sort_unstable_by_key(|(tp, _)| tp.partition);
    high.sort_unstable_by_key(|(tp, _)| tp.partition);
    assert_eq!(low.len(), PARTITIONS);
    assert_eq!(high.len(), PARTITIONS);
    for (p, tp) in partitions.iter().enumerate() {
        assert_eq!((&low[p].0, low[p].1), (tp, 0));
        assert_eq!((&high[p].0, high[p].1), (tp, per_partition as i64));
    }
    let positions: Vec<_> = partitions.into_iter().map(|tp| (tp, 0)).collect();
    let mut cursors = [0usize; PARTITIONS];
    let mut polls = Vec::new();
    let mut sizes = Vec::new();
    let mut first = None;
    let mut seen = 0;
    let start = Instant::now();
    reader.assign_many(positions).await?;
    let assign_ns = start.elapsed().as_nanos();
    while seen < count {
        let poll = Instant::now();
        let records = reader.fetch().await?;
        polls.push(poll.elapsed().as_nanos());
        sizes.push(records.len());
        if !records.is_empty() && first.is_none() {
            first = Some(start.elapsed().as_nanos());
        }
        for r in records.as_ref() {
            let p = usize::try_from(r.partition)?;
            assert_eq!(r.topic.as_str(), topic);
            assert!(p < PARTITIONS && cursors[p] < per_partition);
            assert_eq!(r.offset, cursors[p] as i64);
            assert_eq!(
                r.value.as_deref(),
                Some(expected[p * per_partition + cursors[p]].as_slice())
            );
            cursors[p] += 1;
            seen += 1;
        }
        if start.elapsed() > Duration::from_secs(20) {
            return Err("scan timed out".into());
        }
    }
    let scan_ns = start.elapsed().as_nanos();
    assert!(cursors.iter().all(|&at| at == per_partition));
    reader.close().await?;
    println!("{{\"records\":{seen},\"scan_ns\":{scan_ns},\"first_ns\":{},\"assign_ns\":{assign_ns},\"poll_ns\":{polls:?},\"poll_records\":{sizes:?}}}", first.unwrap());
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let address = std::env::args()
        .nth(1)
        .ok_or("expected bootstrap address")?;
    for line in io::stdin().lock().lines() {
        let line = line?;
        let fields: Vec<_> = line.split_whitespace().collect();
        assert_eq!(fields.len(), 4);
        scan(
            &address,
            fields[0],
            fields[1].parse()?,
            fields[2].parse()?,
            fields[3].parse()?,
        )
        .await?;
    }
    Ok(())
}
