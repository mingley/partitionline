// Time the public cooperative serializer. Check the complete Kafka blob outside the clock.
use partitionline::protocol::group::{ConsumerProtocol, ConsumerProtocolSubscription};
use std::collections::BTreeMap;
use std::io::{self, BufRead, Write};
use std::path::Path;
use std::time::Instant;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn main() -> Result<()> {
    let directory = std::env::args_os()
        .nth(1)
        .ok_or("expected fixture directory")?;
    let directory = Path::new(&directory);
    let mut cases = BTreeMap::new();
    for line in std::fs::read_to_string(directory.join("cases.tsv"))?.lines() {
        let fields: Vec<_> = line.split('\t').collect();
        let [name, shape, count, topics, _] = fields.as_slice() else {
            return Err("invalid case".into());
        };
        let count: usize = count.parse()?;
        let topics: usize = topics.parse()?;
        let per_topic = count.div_ceil(topics);
        let names: Vec<_> = (0..topics).map(|i| format!("g{i:05}")).collect();
        let mut owned = Vec::with_capacity(count);
        for i in 0..count {
            let rank = match *shape {
                "ordered" => i,
                "reverse" => count - 1 - i,
                "shuffle" | "duplicates" => (4051 * i + 11) % count,
                _ => return Err("unknown shape".into()),
            };
            let part = rank % per_topic;
            owned.push((
                names[rank / per_topic].clone(),
                i32::try_from(if *shape == "duplicates" {
                    part / 2
                } else {
                    part
                })?,
            ));
        }
        let subscription = ConsumerProtocolSubscription {
            topics: names.into_iter().rev().collect(),
            owned_partitions: owned,
            generation_id: 7,
            rack_id: Some("rack-a".into()),
        };
        let expected = std::fs::read(directory.join(format!("{name}.bin")))?;
        if ConsumerProtocol::serialize_subscription(&subscription)? != expected {
            return Err("synchronous wire mismatch".into());
        }
        cases.insert(name.to_string(), (subscription, expected));
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    println!("ready");
    io::stdout().flush()?;
    for line in io::stdin().lock().lines() {
        let line = line?;
        let (name, number) = line.split_once(' ').ok_or("expected name and count")?;
        let (sub, expected) = cases.get(name).ok_or("unknown case")?;
        let mut durations = Vec::new();
        for _ in 0..number.parse::<usize>()? {
            let start = Instant::now();
            let encoded = rt.block_on(ConsumerProtocol::serialize_subscription_cooperative(sub))?;
            let elapsed = start.elapsed().as_nanos();
            if encoded != *expected {
                return Err(format!("cooperative wire mismatch in {name}").into());
            }
            durations.push(elapsed.to_string());
        }
        println!("{}", durations.join(","));
        io::stdout().flush()?;
    }
    Ok(())
}
