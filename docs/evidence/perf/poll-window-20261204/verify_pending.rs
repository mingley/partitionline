use partitionline::{Consumer, ConsumerConfig, IsolationLevel};
use std::error::Error;
use std::time::Duration;

fn payload_len(offset: usize) -> usize {
    offset.checked_ilog10().unwrap_or(0) as usize + 1
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let address = std::env::args()
        .nth(1)
        .ok_or("bootstrap address required")?;
    let isolation = match std::env::args().nth(2).as_deref() {
        Some("read_committed") => IsolationLevel::ReadCommitted,
        Some("read_uncommitted") => IsolationLevel::ReadUncommitted,
        _ => return Err("provide read_committed or read_uncommitted".into()),
    };
    let topic = "catchup-b64";
    let cfg = ConsumerConfig::bootstrap([address])
        .isolation(isolation)
        .max_poll_records(8192)
        .max_partition_fetch_bytes(1_048_576)
        .fetch_max_bytes(1_048_576)
        .min_bytes(1)
        .max_wait_ms(10)
        .auto_commit(false);
    let mut consumer = Consumer::new(cfg).await?;
    consumer.assign(topic, 0, 0).await?;
    let mut seen = 0usize;
    let mut polls = 0;
    let mut first_cursor = None;
    while seen < 262144 {
        let records = consumer.fetch().await?;
        assert!(!records.is_empty() && records.len() <= 8192);
        for record in records.as_ref() {
            assert_eq!(record.partition(), 0);
            assert_eq!(record.offset(), i64::try_from(seen)?);
            assert_eq!(record.value(), Some(seen.to_string().as_bytes()));
            seen += 1;
        }
        polls += 1;
        assert_eq!(consumer.position(topic, 0)?, i64::try_from(seen)?);
        let cursor = usize::try_from(consumer.fetch_cursor(topic, 0)?)?;
        assert!((seen..=262144).contains(&cursor));
        let buffered: usize = (seen..cursor).map(payload_len).sum();
        assert_eq!(consumer.buffered_bytes(), buffered);
        if first_cursor.is_none() {
            first_cursor = Some(cursor);
            assert_eq!(cursor, 16_384);
            consumer.pause([(topic, 0)]);
            assert!(consumer
                .fetch_timeout(Duration::from_millis(15))
                .await?
                .is_empty());
            assert_eq!(consumer.buffered_bytes(), buffered);
            assert_eq!(consumer.position(topic, 0)?, i64::try_from(seen)?);
            consumer.resume([(topic, 0)]);
        }
    }
    consumer.seek(topic, 0, 13)?;
    let again = consumer.fetch().await?;
    assert_eq!(again.first().unwrap().offset(), 13);
    assert!(consumer.buffered_bytes() > 0);
    consumer.seek(topic, 0, 262142)?;
    assert_eq!(consumer.buffered_bytes(), 0);
    let last = consumer.fetch().await?;
    assert_eq!(
        last.iter().map(|r| r.offset()).collect::<Vec<_>>(),
        [262142, 262143]
    );
    assert_eq!(consumer.position(topic, 0)?, 262144);
    let metrics = consumer.metrics();
    assert_eq!(metrics.records_fetched, 262144 + again.len() as u64 + 2);
    consumer.close().await?;
    println!("{{\"verified\":{seen},\"polls\":{polls},\"first_fetch_cursor\":{},\"paused_buffer\":true,\"seek_tail\":[262142,262143]}}", first_cursor.unwrap());
    Ok(())
}
