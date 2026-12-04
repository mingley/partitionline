use partitionline::{Admin, AdminConfig};
use std::{
    io::{self, BufRead, Write},
    time::Instant,
};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let addr = std::env::args().nth(1).unwrap();
    let mut admin = Admin::new(AdminConfig::bootstrap([addr])).await.unwrap();
    for line in io::stdin().lock().lines() {
        let line = line.unwrap();
        let (group, expected) = line.split_once(' ').unwrap();
        let count: usize = expected.parse().unwrap();
        let started = Instant::now();
        let listed = admin.list_all_consumer_group_offsets(group).await;
        let received = started.elapsed();
        match listed {
            Ok(list) => {
                let mut seen = vec![false; count];
                for (tp, md) in list {
                    let i = usize::try_from(tp.partition).unwrap();
                    assert_eq!(tp.topic, "pl-offset-study");
                    assert!(!std::mem::replace(&mut seen[i], true));
                    assert_eq!(md.offset, 40000 + 3 * i as i64);
                    assert_eq!(md.leader_epoch, Some(2 + (i % 7) as i32));
                    assert_eq!(md.metadata, format!("meta-{i}-{}\0", "x".repeat(32)));
                }
                assert!(seen.iter().all(|s| *s));
                println!(
                    "OK {} {} {}",
                    count,
                    received.as_nanos(),
                    started.elapsed().as_nanos()
                );
            }
            Err(err) => println!("ERR {err:?}"),
        }
        io::stdout().flush().unwrap();
    }
    admin.close().await.unwrap();
}
