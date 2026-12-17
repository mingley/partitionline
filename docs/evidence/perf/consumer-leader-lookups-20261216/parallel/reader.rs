//! Run the allocation census in a separate, single-threaded consumer.
mod counter;
use partitionline::Consumer;
use std::io::{self, BufRead, Write};
use std::time::Instant;

#[global_allocator]
static ALLOC: counter::CountingAlloc = counter::CountingAlloc;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = std::env::args().nth(1).ok_or("address")?;
    assert!(addr.parse::<std::net::SocketAddr>()?.ip().is_loopback());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut warm = runtime.block_on(Consumer::connect(addr.clone()))?;
    println!("ready");
    io::stdout().flush()?;
    for line in io::stdin().lock().lines() {
        let line = line?;
        let (mode, n) = line.split_once(' ').ok_or("mode and count")?;
        let n: i32 = n.parse()?;
        assert!(n == 2 || n == 1024);
        let mut fresh = match mode {
            "fresh" => Some(runtime.block_on(Consumer::connect(addr.clone()))?),
            "warm" => None,
            _ => return Err("mode".into()),
        };
        let consumer = fresh.as_mut().unwrap_or(&mut warm);
        let keys = (0..n).rev().map(|p| ("lookup", p));
        let start = Instant::now();
        let (result, calls, bytes) =
            counter::census(|| runtime.block_on(consumer.end_offsets(keys)));
        let elapsed = start.elapsed();
        let rows = result?;
        assert_eq!(rows.len(), n as usize);
        for ((tp, offset), p) in rows.into_iter().zip((0..n).rev()) {
            assert_eq!((tp.topic.as_str(), tp.partition, offset), ("lookup", p, 0));
        }
        if let Some(c) = fresh {
            runtime.block_on(c.close())?;
        }
        println!("{},{},{}", elapsed.as_nanos(), calls, bytes);
        io::stdout().flush()?;
    }
    runtime.block_on(warm.close())?;
    Ok(())
}
