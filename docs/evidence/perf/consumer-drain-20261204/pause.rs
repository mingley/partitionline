//! Check capped delivery, retained offsets and pause/resume on two real partitions.
use partitionline::{Consumer, ConsumerConfig, TopicPartition};
use std::error::Error;
use std::time::Duration;

const TOPIC: &str = "multipart-drain";
const DEPTH: usize = 1024;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let addr = std::env::args()
        .nth(1)
        .ok_or("expected bootstrap address")?;
    let mut reader = Consumer::new(
        ConsumerConfig::bootstrap([addr.as_str()])
            .auto_commit(false)
            .max_poll_records(8)
            .fetch_max_bytes(1_048_576)
            .max_partition_fetch_bytes(1_048_576)
            .max_wait_ms(10),
    )
    .await?;
    let parts = [TopicPartition::new(TOPIC, 0), TopicPartition::new(TOPIC, 1)];
    reader.assign_many(parts.clone().map(|tp| (tp, 0))).await?;
    let mut cursor = [0usize; 2];
    let mut paused = None;
    let mut checked_pause = false;
    let mut polls = 0;
    tokio::time::timeout(Duration::from_secs(20), async {
        while cursor != [DEPTH; 2] {
            let records = reader.fetch().await?;
            assert!(records.as_ref().len() <= 8);
            polls += 1;
            for record in records.as_ref() {
                let p = usize::try_from(record.partition)?;
                assert!(p < 2 && cursor[p] < DEPTH);
                assert_eq!(record.topic.as_str(), TOPIC);
                assert_ne!(paused, Some(p));
                assert_eq!(record.offset, cursor[p] as i64);
                assert_eq!(
                    record.value.as_deref(),
                    Some((p * DEPTH + cursor[p]).to_string().as_bytes())
                );
                cursor[p] += 1;
            }
            for (p, next) in cursor.iter().enumerate() {
                assert_eq!(reader.position(TOPIC, p as i32)?, *next as i64);
            }
            if let Some(p) = paused {
                if !records.as_ref().is_empty() {
                    reader.resume([parts[p].clone()]);
                    paused = None;
                    checked_pause = true;
                }
            } else if !checked_pause {
                if let Some(first) = records.as_ref().first() {
                    let p = usize::try_from(first.partition)?;
                    reader.pause([parts[p].clone()]);
                    paused = Some(p);
                }
            }
        }
        Ok::<(), Box<dyn Error>>(())
    })
    .await??;
    assert!(checked_pause);
    reader.close().await?;
    println!("verified 2048 offsets and values, {polls} capped polls, pause, resume and both public positions");
    Ok(())
}
