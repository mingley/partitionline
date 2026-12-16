//! Time only public calls against a dedicated empty Kafka broker.
use partitionline::Admin;
use std::io::{self, BufRead, Write};
use std::time::{Duration, Instant};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = std::env::args().nth(1).ok_or("missing address")?;
    for line in io::stdin().lock().lines() {
        let line = line?;
        let (count, interval) = line.split_once(' ').ok_or("expected count interval_ns")?;
        let count = count.parse::<usize>()?;
        let interval = Duration::from_nanos(interval.parse()?);
        let mut times = Vec::with_capacity(count * 2 + 3);
        let start = Instant::now();
        let mut admin = Admin::connect(addr.clone()).await?;
        times.push(start.elapsed().as_nanos());
        let start = Instant::now();
        let first = admin.list_transactions_all().await?;
        times.push(start.elapsed().as_nanos());
        assert!(first.is_empty());
        let mut due = Instant::now();
        for _ in 0..count {
            due += interval;
            if !interval.is_zero() {
                while let Some(wait) = due.checked_duration_since(Instant::now()) {
                    std::thread::sleep(wait);
                }
            }
            let start = Instant::now();
            let rows = admin.list_transactions_all().await?;
            let service = start.elapsed();
            assert!(rows.is_empty());
            times.push(if interval.is_zero() {
                0
            } else {
                (start - due).as_nanos()
            });
            times.push(service.as_nanos());
        }
        let start = Instant::now();
        admin.close().await?;
        times.push(start.elapsed().as_nanos());
        println!("{times:?}");
        io::stdout().flush()?;
    }
    Ok(())
}
