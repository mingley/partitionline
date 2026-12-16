//! Run on the disposable Apache broker seeded by Discovery.java.
use partitionline::{ConsumerConfig, ConsumerGroup, TopicPartition};
use std::time::Duration;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let address: std::net::SocketAddr =
        std::env::args().nth(1).ok_or("missing address")?.parse()?;
    assert!(address.ip().is_loopback());
    let topic = "identity-probe";
    let mut group = ConsumerGroup::join_with_assignors(
        ConsumerConfig::bootstrap([address.to_string()]).max_wait_ms(50),
        "verify-rust",
        topic,
        ["range", "cooperative-sticky"],
    )
    .await?;
    let expected = [TopicPartition::new(topic, 0)];
    let first = group.generation_id();
    assert_eq!(group.assignment(), expected);
    let records = group.poll_timeout(Duration::from_secs(5)).await?;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].value.as_deref(), Some(&[0, 1, 255, 42][..]));
    assert_eq!(records[0].offset, 0);
    group.commit().await?;
    group.enforce_rebalance();
    assert!(group.poll().await?.is_empty());
    let next = group.generation_id();
    assert!(next > first);
    assert_eq!(group.assignment(), expected);
    let committed = group.committed().await?;
    assert_eq!(committed.len(), 1);
    assert_eq!(committed[0].0, expected[0]);
    assert_eq!(committed[0].1.offset, 1);
    group.leave().await?;
    println!(
        "verified Rust classic group generation {first} -> {next}, committed offset 1 and leave"
    );
    Ok(())
}
