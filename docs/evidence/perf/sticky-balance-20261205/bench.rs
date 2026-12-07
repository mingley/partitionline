use partitionline::group::assign_cooperative_sticky_subscribed_cooperative;
use std::collections::HashMap;
use std::error::Error;
use std::io::{self, BufRead, Write};
use std::time::Instant;

type Parts = Vec<(String, i32)>;
struct Case {
    topics: Vec<(String, Vec<i32>)>,
    members: Vec<(String, Vec<String>)>,
    previous: HashMap<String, Parts>,
    per: usize,
}
impl Case {
    fn new(name: &str) -> Result<Self, Box<dyn Error>> {
        let (count, topics, per, style) = match name {
            "one" => (16, 1, 8192, "stripe"),
            "steady" => (16, 8, 1024, "stripe"),
            "cold" => (16, 8, 1024, "empty"),
            "restricted" => (2, 2, 4096, "special"),
            "singleton" => (1, 8, 1024, "stripe"),
            _ => return Err("unknown workload".into()),
        };
        let catalog = (0..topics)
            .map(|t| (format!("t{t}"), (0..per as i32).collect()))
            .collect::<Vec<_>>();
        let members = (0..count)
            .map(|m| {
                (
                    format!("m{m:02}"),
                    (0..topics)
                        .filter(|&t| style != "special" || m == 0 || t == 0)
                        .map(|t| format!("t{t}"))
                        .collect(),
                )
            })
            .collect::<Vec<_>>();
        let mut previous: HashMap<String, Parts> = HashMap::new();
        if style != "empty" {
            for (t, (topic, _)) in catalog.iter().enumerate() {
                for p in 0..per {
                    let m = if style == "special" {
                        usize::from(t == 0)
                    } else {
                        (p + t) % count
                    };
                    previous
                        .entry(members[m].0.clone())
                        .or_default()
                        .push((topic.clone(), p as i32));
                }
            }
        }
        Ok(Self {
            topics: catalog,
            members,
            previous,
            per,
        })
    }
    async fn run(&self) -> Result<(), Box<dyn Error>> {
        let start = Instant::now();
        let output = assign_cooperative_sticky_subscribed_cooperative(
            &self.members,
            &self.topics,
            &self.previous,
        )
        .await;
        let ns = start.elapsed().as_nanos();
        let mut vector = vec![b'-'; self.topics.len() * self.per];
        if output.len() != self.members.len() {
            return Err("incorrect number of returned members".into());
        }
        for (m, (id, subs)) in self.members.iter().enumerate() {
            for (topic, p) in output.get(id).ok_or("missing member")? {
                let t = topic
                    .strip_prefix('t')
                    .ok_or("invalid topic")?
                    .parse::<usize>()?;
                let p = usize::try_from(*p)?;
                if !subs.contains(topic) || p >= self.per {
                    return Err("ineligible or invalid partition".into());
                }
                let slot = vector.get_mut(t * self.per + p).ok_or("out of range")?;
                if *slot != b'-' {
                    return Err("duplicate assignment".into());
                }
                *slot = b'A' + u8::try_from(m)?;
            }
        }
        println!("{ns}\t{}", String::from_utf8(vector)?);
        io::stdout().flush()?;
        Ok(())
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let cases = ["one", "steady", "cold", "restricted", "singleton"]
        .into_iter()
        .map(|n| Ok((n, Case::new(n)?)))
        .collect::<Result<HashMap<_, _>, Box<dyn Error>>>()?;
    println!("READY");
    io::stdout().flush()?;
    for item in io::stdin().lock().lines() {
        cases
            .get(item?.as_str())
            .ok_or("unknown input")?
            .run()
            .await?;
    }
    Ok(())
}
