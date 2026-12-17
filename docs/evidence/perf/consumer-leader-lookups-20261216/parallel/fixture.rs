//! Pin this process to the reference sources for both clients.
#[path = "tests/common/mod.rs"]
mod common;
use std::io::{self, BufRead, Write};

#[tokio::main(flavor = "multi_thread", worker_threads = 1)]
async fn main() {
    let mock = common::Mock::start_three_node().await;
    mock.set_topic_partitions("lookup", 1024);
    for p in 0..1024 {
        mock.set_partition_leader("lookup", p, 2 + p % 2);
    }
    println!("{}", mock.addr);
    io::stdout().flush().unwrap();
    for line in io::stdin().lock().lines() {
        assert_eq!(line.unwrap(), "snapshot");
        let mut counts = [0usize; 4];
        for (node, n, isolation, _) in mock.list_offsets_requests() {
            assert!(node == 2 || node == 3);
            assert_eq!(isolation, 0);
            let i = (node - 2) as usize;
            counts[i] += 1;
            counts[i + 2] += n;
        }
        println!(
            "{},{},{},{},{},{}",
            counts[0],
            counts[1],
            counts[2],
            counts[3],
            mock.api_versions_versions().len(),
            mock.open_conns()
        );
        io::stdout().flush().unwrap();
    }
}
