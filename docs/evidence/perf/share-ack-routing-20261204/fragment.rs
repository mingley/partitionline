// Exercise a large fragmented acknowledgement using only the public client and a stock Kafka broker.
use partitionline::{ConsumerConfig, ShareAcquireMode, ShareGroup, ShareRecord};
use std::io::{self, BufRead, Write};
use std::time::{Duration, Instant};

async fn acquire(group: &mut ShareGroup, count: usize) -> (Vec<ShareRecord>, usize) {
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut result = Vec::with_capacity(count);
    let mut polls = 0;
    while result.len() < count {
        assert!(Instant::now() < deadline, "acquisition deadline");
        let records = group.poll().await.unwrap();
        if !records.is_empty() {
            result.extend(records);
            polls += 1;
        }
    }
    assert_eq!(result.len(), count);
    result.sort_by_key(|r| r.offset);
    (result, polls)
}

fn check(r: &ShareRecord, topic: &str, offset: i64, stamp: i64, delivery: i16) {
    assert_eq!(
        (r.topic(), r.partition, r.offset, r.delivery_count),
        (topic, 0, offset, delivery)
    );
    let key = offset.to_be_bytes();
    assert_eq!(r.key.as_deref(), Some(key.as_slice()));
    let mut value = b"share-check:".to_vec();
    value.extend_from_slice(&key);
    assert_eq!(r.value.as_deref(), Some(value.as_slice()));
    assert_eq!(r.timestamp, stamp + offset);
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let a: Vec<_> = std::env::args().collect();
    let (addr, group_id, topic) = (&a[1], &a[2], &a[3]);
    let stamp: i64 = a[4].parse().unwrap();
    let config = ConsumerConfig::bootstrap([addr])
        .max_poll_records(4096)
        .max_wait_ms(50)
        .request_timeout(Duration::from_secs(15));
    let mut group = ShareGroup::join(config, group_id, topic).await.unwrap();
    group.set_acquire_mode(ShareAcquireMode::RecordLimit);
    let (send, mut commands) = tokio::sync::mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in io::stdin().lock().lines() {
            if send.send(line.unwrap()).is_err() {
                break;
            }
        }
    });
    println!("READY");
    while let Some(command) = commands.recv().await {
        let mut fields = command.split_whitespace();
        let start: i64 = fields.next().unwrap().parse().unwrap();
        let count: usize = fields.next().unwrap().parse().unwrap();
        let began = Instant::now();
        let (first, polls) = acquire(&mut group, count).await;
        let mut odds = Vec::new();
        let mut evens = Vec::new();
        for (i, r) in first.into_iter().enumerate() {
            check(&r, topic, start + i as i64, stamp, 1);
            if i % 2 == 0 {
                evens.push(r)
            } else {
                odds.push(r)
            }
        }
        group.release(&evens).await.unwrap();
        assert_eq!(group.acquired_record_count(), odds.len());
        let (redelivered, repeat_polls) = acquire(&mut group, evens.len()).await;
        for (previous, new) in evens.iter().zip(&redelivered) {
            check(new, topic, previous.offset, stamp, 2);
        }
        odds.extend(redelivered);
        odds.sort_by_key(|r| r.offset);
        for (index, record) in odds.iter().enumerate() {
            check(
                record,
                topic,
                start + index as i64,
                stamp,
                if index % 2 == 0 { 2 } else { 1 },
            );
        }
        assert_eq!(group.acquired_record_count(), count);
        let ack = Instant::now();
        group.accept(&odds).await.unwrap();
        let ack_ns = ack.elapsed().as_nanos();
        assert_eq!(group.acquired_record_count(), 0);
        println!(
            "OK {count} {} {ack_ns} {}",
            polls + repeat_polls,
            began.elapsed().as_nanos()
        );
        io::stdout().flush().unwrap();
    }
    group.close_timeout(Duration::from_secs(8)).await.unwrap();
}
