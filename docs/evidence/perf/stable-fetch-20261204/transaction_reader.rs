//! Verify two visibility windows on one public consumer connection.
use partitionline::{Consumer, ConsumerConfig, IsolationLevel, TopicPartition};
use std::error::Error;
use std::io::{self, BufRead, Write};
use std::time::{Duration, Instant};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().collect();
    let [_, address, topic, mode] = args.as_slice() else { return Err("expected address, topic and isolation".into()) };
    let isolation = match mode.as_str() {
        "read_committed" => IsolationLevel::ReadCommitted,
        "read_uncommitted" => IsolationLevel::ReadUncommitted,
        _ => return Err("unknown isolation".into()),
    };
    let mut reader = Consumer::new(ConsumerConfig::bootstrap([address.as_str()]).isolation(isolation)
        .max_poll_records(2).max_wait_ms(20).auto_commit(false)).await?;
    reader.assign(topic, 0, 0).await?;
    println!("READY");
    io::stdout().flush()?;
    for line in io::stdin().lock().lines() {
        let line = line?;
        let mut fields = line.split_whitespace();
        let end: i64 = fields.next().ok_or("missing visible end")?.parse()?;
        let expected: Vec<_> = fields.map(|field| -> Result<_,Box<dyn Error>> {
            let (offset, value) = field.split_once('=').ok_or("invalid expected record")?;
            Ok((offset.parse::<i64>()?, value.as_bytes()))
        }).collect::<Result<_,_>>()?;
        let tp = TopicPartition::new(topic, 0);
        let deadline = Instant::now() + Duration::from_secs(12);
        loop {
            let ends = reader.end_offsets([tp.clone()]).await?;
            if ends == [(tp.clone(), end)] { break; }
            if Instant::now() >= deadline { return Err(format!("expected visible end {end}, got {ends:?}").into()); }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mut seen = 0;
        let mut polls = 0;
        while seen < expected.len() {
            let page = reader.fetch_timeout(Duration::from_millis(250)).await?;
            assert!(page.len() <= 2);
            for record in page.as_ref() {
                assert_eq!(record.partition(), 0);
                assert_eq!((record.offset(),record.value()),(expected[seen].0,Some(expected[seen].1)));
                seen += 1;
            }
            polls += 1;
            if Instant::now() >= deadline { return Err(format!("incomplete poll at {seen}").into()); }
        }
        assert!(reader.fetch_timeout(Duration::from_millis(200)).await?.is_empty());
        assert_eq!(reader.position(topic, 0)?, end);
        assert_eq!(reader.fetch_cursor(topic, 0)?, end);
        println!("{{\"end\":{end},\"verified\":{seen},\"polls\":{polls},\"buffered_bytes\":{}}}", reader.buffered_bytes());
        io::stdout().flush()?;
    }
    reader.close().await?;
    Ok(())
}
