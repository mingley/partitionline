use partitionline::{ConsumerConfig, ShareAcquireMode, ShareGroup};
use std::io::{self, BufRead, Write};
use std::time::{Duration, Instant};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let (addr, id, topic) = (&args[1], &args[2], &args[3]);
    let stamp: i64 = args[4].parse().unwrap();
    let cfg = ConsumerConfig::bootstrap([addr])
        .max_poll_records(4096)
        .max_wait_ms(50)
        .request_timeout(Duration::from_secs(15));
    let mut group = ShareGroup::join(cfg, id, topic).await.unwrap();
    group.set_acquire_mode(ShareAcquireMode::RecordLimit);
    println!("READY");
    let (sender, mut commands) = tokio::sync::mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in io::stdin().lock().lines() {
            if sender.send(line.unwrap()).is_err() {
                break;
            }
        }
    });
    while let Some(command) = commands.recv().await {
        let mut fields = command.split_whitespace();
        let start: i64 = fields.next().unwrap().parse().unwrap();
        let count: usize = fields.next().unwrap().parse().unwrap();
        let mut seen = vec![false; count];
        let began = Instant::now();
        let mut ack_time = Duration::ZERO;
        let mut verified = 0;
        let mut batches = 0usize;
        while verified < count {
            assert!(
                began.elapsed() < Duration::from_secs(15),
                "share poll deadline"
            );
            let records = group.poll().await.unwrap();
            if records.is_empty() {
                continue;
            }
            for record in &records {
                let index = usize::try_from(record.offset - start).unwrap();
                assert!(
                    !std::mem::replace(&mut seen[index], true),
                    "duplicate offset"
                );
                assert_eq!(record.topic(), topic.as_str());
                assert_eq!(record.partition, 0);
                assert_eq!(
                    record.key.as_deref(),
                    Some(record.offset.to_be_bytes().as_slice())
                );
                let mut value = b"share-check:".to_vec();
                value.extend_from_slice(&record.offset.to_be_bytes());
                assert_eq!(record.value.as_deref(), Some(value.as_slice()));
                assert_eq!(record.timestamp, stamp + record.offset);
                assert_eq!(record.delivery_count, 1);
            }
            let ack = Instant::now();
            group.accept(&records).await.unwrap();
            ack_time += ack.elapsed();
            assert_eq!(group.acquired_record_count(), 0);
            verified += records.len();
            batches += 1;
        }
        assert!(seen.into_iter().all(|value| value));
        println!(
            "OK {verified} {batches} {} {}",
            ack_time.as_nanos(),
            began.elapsed().as_nanos()
        );
        io::stdout().flush().unwrap();
    }
    group.close_timeout(Duration::from_secs(8)).await.unwrap();
}
