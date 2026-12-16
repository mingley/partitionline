//! Measure the public end_offsets future with all, some, or no leaders cached.
use partitionline::{Admin, Consumer, NewTopic};
use std::future::{poll_fn, Future};
use std::io::{self, BufRead, Write};
use std::time::Instant;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let address = std::env::args().nth(1).ok_or("address")?;
    assert!(address.parse::<std::net::SocketAddr>()?.ip().is_loopback());
    if std::env::args().nth(2).as_deref() == Some("create") {
        let mut admin = Admin::connect(address).await?;
        let topics = [
            NewTopic::new("alpha", 4096, 1),
            NewTopic::new("bravo", 2048, 1),
        ];
        let response = admin.create_topics(&topics, 30_000, false).await?;
        assert_eq!(response.len(), 2);
        for result in response {
            assert_eq!(result.error_code, 0);
        }
        admin.close().await?;
        return Ok(());
    }
    println!("ready");
    io::stdout().flush()?;
    for line in io::stdin().lock().lines() {
        let line = line?;
        let (kind, n) = line.split_once(' ').ok_or("case and count")?;
        let n = n.parse::<i32>()?;
        assert!((1..=4096).contains(&n));
        let mut consumer = Consumer::connect(address.clone()).await?;
        let first = match kind {
            "cold" => None,
            "warm" => Some("alpha"),
            "mixed" => Some("bravo"),
            _ => return Err("kind".into()),
        };
        if let Some(name) = first {
            let warm = consumer.end_offsets([(name, 0)]).await?;
            assert_eq!(warm.len(), 1);
            assert_eq!(warm[0].1, 0);
        }
        let key = |partition| {
            if kind == "mixed" && partition % 2 == 1 {
                ("bravo", partition / 2)
            } else {
                ("alpha", partition)
            }
        };
        let queries = (0..n).rev().map(key).collect::<Vec<_>>();
        let mut busy = 0;
        let mut longest = 0;
        let mut calls = 0;
        let start = Instant::now();
        let rows = {
            let mut query = std::pin::pin!(consumer.end_offsets(queries));
            poll_fn(|cx| {
                let poll_start = Instant::now();
                let result = query.as_mut().poll(cx);
                let ns = poll_start.elapsed().as_nanos();
                busy += ns;
                calls += 1;
                longest = longest.max(ns);
                result
            })
            .await?
        };
        let elapsed = start.elapsed().as_nanos();
        assert_eq!(rows.len(), n as usize);
        for ((tp, value), index) in rows.into_iter().zip((0..n).rev()) {
            assert_eq!((tp.topic.as_str(), tp.partition), key(index));
            assert_eq!(value, 0);
        }
        consumer.close().await?;
        println!("{elapsed},{busy},{longest},{calls}");
        io::stdout().flush()?;
    }
    Ok(())
}
