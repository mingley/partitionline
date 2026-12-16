//! Public API calls against disposable one-partition topics on loopback.
use partitionline::{
    Acks, Admin, NewTopic, ProduceRecord, Producer, ProducerConfig, EARLIEST_TIMESTAMP,
    LATEST_TIMESTAMP,
};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{watch, Barrier};
use tokio::task::JoinSet;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().collect::<Vec<_>>();
    let address = &args[2];
    assert!(address.parse::<std::net::SocketAddr>()?.ip().is_loopback());
    let topic = &args[3];
    if args[1] == "create" {
        let mut admin = Admin::connect(address.clone()).await?;
        let topics = args[3..]
            .iter()
            .map(|t| NewTopic::new(t, 1, 1))
            .collect::<Vec<_>>();
        let results = admin.create_topics(&topics, 30_000, false).await?;
        assert_eq!(results.len(), topics.len());
        for result in results {
            assert_eq!(result.error_code, 0, "{}", result.name);
        }
        admin.close().await?;
        return Ok(());
    }
    if args[1] == "offsets" {
        let mut admin = Admin::connect(address.clone()).await?;
        let values = admin
            .list_offsets([
                ((topic.as_str(), 0), EARLIEST_TIMESTAMP),
                ((topic.as_str(), 0), LATEST_TIMESTAMP),
                ((topic.as_str(), 0), EARLIEST_TIMESTAMP),
            ])
            .await?;
        let offsets = values
            .iter()
            .map(|(tp, value)| {
                assert_eq!(tp.partition, 0);
                assert_eq!(&tp.topic, topic);
                value.offset
            })
            .collect::<Vec<_>>();
        let count: i64 = args[4].parse()?;
        println!("{offsets:?}");
        assert_eq!(offsets, [0, count, 0]);
        admin.close().await?;
        return Ok(());
    }
    assert_eq!(args[1], "write");
    let concurrency: usize = args[4].parse()?;
    let trials: i32 = args[5].parse()?;
    println!("trial,id,offset,start_ns,end_ns,release_ns,done_ns");
    let mut origin = Instant::now();
    let paced = trials > 12;

    for trial in 0..trials {
        // Every trial from 12 onward starts at the original scheduled time.
        // Never shift later arrivals when earlier work runs long.
        let due = if paced && trial >= 12 {
            if trial == 12 {
                origin = Instant::now();
            }
            let target = origin + Duration::from_millis(40 * u64::try_from(trial - 12)?);
            if let Some(left) = target.checked_duration_since(Instant::now()) {
                std::thread::sleep(left);
            }
            target
        } else {
            Instant::now()
        };
        let mut cfg = ProducerConfig::bootstrap([address.clone()])
            .acks(Acks::All)
            .linger(Duration::ZERO);
        cfg.batch_bytes = 16_384;
        cfg.max_block = Duration::from_secs(60);
        cfg.enable_idempotence = false;
        cfg.max_in_flight = 1;
        cfg.connections = 1;
        let producer = Producer::new(cfg).await?;
        let ready = Arc::new(Barrier::new(concurrency + 1));
        let (start, gate) = watch::channel(Instant::now());
        let mut jobs = JoinSet::new();
        for id in 0..i32::try_from(concurrency)? {
            let mut value = vec![0u8; 128];
            value[..4].copy_from_slice(&trial.to_be_bytes());
            value[4..8].copy_from_slice(&id.to_be_bytes());
            let record = ProduceRecord::to(topic.clone()).partition(0).value(value);
            let p = producer.clone();
            let ready = ready.clone();
            let mut gate = gate.clone();
            let _job = jobs.spawn(async move {
                let _ = ready.wait().await;
                gate.changed().await.unwrap();
                let origin = *gate.borrow();
                let sent = origin.elapsed().as_nanos();
                let result = p.send(record).await;
                (id, result, sent, origin.elapsed().as_nanos())
            });
        }
        let _ = ready.wait().await;
        let release = Instant::now();
        start.send(release)?;
        let mut rows = Vec::new();
        while let Some(row) = jobs.join_next().await {
            let (id, result, sent, end) = row?;
            let ack = result?;
            assert_eq!(&*ack.topic, topic);
            assert_eq!(ack.partition, 0);
            rows.push((id, ack.offset, sent, end));
        }
        let metrics = producer.metrics();
        assert_eq!(metrics.records_acked, concurrency as u64);
        assert_eq!(metrics.produce_errors, 0);
        producer.close().await?;
        let done_ns = due.elapsed().as_nanos();
        let release_ns = release.duration_since(due).as_nanos();
        rows.sort_unstable();
        for (id, offset, sent, end) in rows {
            println!("{trial},{id},{offset},{sent},{end},{release_ns},{done_ns}");
        }
    }
    Ok(())
}
