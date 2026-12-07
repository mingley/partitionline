use partitionline::group::{
    assign_cooperative_sticky_subscribed, assign_cooperative_sticky_subscribed_cooperative,
};
use std::collections::{BTreeMap, HashMap};
use std::error::Error;

fn canonical(values: HashMap<String, Vec<(String, i32)>>) -> BTreeMap<String, Vec<(String, i32)>> {
    values
        .into_iter()
        .map(|(id, mut v)| {
            v.sort();
            (id, v)
        })
        .collect()
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.len() != 6 {
        return Err("expected id, topics and ownership for two members".into());
    }
    let mut members = Vec::new();
    let mut previous = HashMap::new();
    for chunk in args.chunks_exact(3) {
        let id = &chunk[0];
        members.push((id.clone(), chunk[1].split(',').map(str::to_owned).collect()));
        let mut prior = Vec::new();
        for item in chunk[2].split(',').filter(|s| !s.is_empty()) {
            let (t, p) = item.split_once(':').ok_or("invalid ownership pair")?;
            prior.push((t.to_owned(), p.parse()?));
        }
        previous.insert(id.clone(), prior);
    }
    let topics = ["owned-a", "owned-b"]
        .into_iter()
        .map(|t| (t.to_owned(), (0..4).collect()))
        .collect::<Vec<_>>();
    let a = canonical(assign_cooperative_sticky_subscribed(
        &members, &topics, &previous,
    ));
    let b = canonical(
        assign_cooperative_sticky_subscribed_cooperative(&members, &topics, &previous).await,
    );
    if a != b {
        return Err("synchronous and async assignment differ".into());
    }
    for (id, v) in b {
        let owned = v
            .iter()
            .map(|(t, p)| format!("{t}:{p}"))
            .collect::<Vec<_>>();
        println!("{id}\t{}", owned.join(","));
    }
    Ok(())
}
