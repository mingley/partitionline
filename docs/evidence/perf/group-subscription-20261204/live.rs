// Exercise the same classic-group API that an application uses, on an external coordinator.
use partitionline::{AutoOffsetReset, ConsumerConfig, ConsumerGroup};
use std::{
    io::{self, BufRead, Write},
    time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn drain(group: &mut ConsumerGroup, topic: &str) -> Result<()> {
    let mut next = [0_i64; 4];
    while next.iter().any(|&n| n < 4) {
        for record in &group.poll().await? {
            let p = usize::try_from(record.partition)?;
            let offset = next.get_mut(p).ok_or("unexpected partition")?;
            let key = format!("{p}/{offset}");
            let value = format!("{topic}/{key}");
            if record.topic.as_str() != topic
                || record.offset != *offset
                || *offset >= 4
                || record.key.as_ref().map(|v| v.as_slice()) != Some(key.as_bytes())
                || record.value.as_deref() != Some(value.as_bytes())
                || !record.headers.is_empty()
            {
                return Err("record topic, partition, offset, key, value or headers differ".into());
            }
            *offset += 1;
        }
    }
    group.commit().await?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [addr, id] = args.as_slice() else {
        return Err("expected address and group".into());
    };
    let cfg = ConsumerConfig::bootstrap([addr.as_str()])
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .auto_commit(false)
        .session_timeout(Duration::from_secs(10))
        .heartbeat_interval(Duration::from_secs(1))
        .max_wait_ms(25)
        .max_poll_records(8);
    let mut group = ConsumerGroup::join_cooperative_sticky_topics(cfg, id, ["owned-a"]).await?;
    drain(&mut group, "owned-a").await?;
    let first = group.generation_id();
    group.enforce_rebalance();
    while group.generation_id() <= first {
        if !group
            .poll_timeout(Duration::from_millis(25))
            .await?
            .is_empty()
        {
            return Err("redelivery on forced group join".into());
        }
    }
    println!("OWN {first} {}", group.generation_id());
    io::stdout().flush()?;
    if io::stdin().lock().lines().next().transpose()?.as_deref() != Some("extend") {
        return Err("expected external ownership check".into());
    }
    group.subscribe(["owned-a", "owned-b"]).await?;
    drain(&mut group, "owned-b").await?;
    if group.assignment_async().await.len() != 8 {
        return Err("incomplete assignment".into());
    }
    group.close().await?;
    println!("DONE");
    Ok(())
}
