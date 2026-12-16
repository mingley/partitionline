//! Read and verify four groups of 16 committed offsets per public Admin call.

use partitionline::{Admin, AdminConfig, ListConsumerGroupOffsetsSpec};
use std::io::{self, BufRead};
use std::time::Instant;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = std::env::args().nth(1).ok_or("missing broker")?;
    let mut admin = Admin::new(AdminConfig::bootstrap([addr])).await?;
    let jobs = (0..4)
        .map(|i| (format!("bench-{i}"), ListConsumerGroupOffsetsSpec::all()))
        .collect::<Vec<_>>();
    for command in io::stdin().lock().lines() {
        assert_eq!(command?, "go");
        let start = Instant::now();
        let results = admin
            .list_consumer_group_offsets_for_groups(jobs.clone())
            .await?;
        assert_eq!(results.len(), jobs.len());
        for (i, (group, offsets)) in results.iter().enumerate() {
            assert_eq!(group, &jobs[i].0);
            let mut seen = 0u32;
            for (tp, value) in offsets {
                assert_eq!(tp.topic, "bench-offset");
                assert!((0..16).contains(&tp.partition));
                assert_eq!(seen & (1 << tp.partition), 0);
                seen |= 1 << tp.partition;
                assert_eq!(
                    value.offset,
                    1000 + 100 * i as i64 + i64::from(tp.partition)
                );
                assert_eq!(value.leader_epoch, Some(7));
                assert_eq!(value.metadata, "check");
            }
            assert_eq!(seen, 0xffff);
        }
        println!("{}", start.elapsed().as_nanos());
    }
    Ok(())
}
