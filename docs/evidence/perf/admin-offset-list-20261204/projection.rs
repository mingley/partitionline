use partitionline::{
    local_measured_committed_projection,
    protocol::group::{FetchedOffset, FetchedOffsetTopic},
};
use std::{
    future::{Future, poll_fn},
    time::{Duration, Instant},
};

fn input(n: usize, layout: &str) -> (Vec<FetchedOffsetTopic>, usize) {
    let groups = if layout == "topics" { n } else { 1 };
    let each = n / groups;
    let mut result = Vec::with_capacity(groups);
    for i in 0..groups {
        let mut parts = Vec::with_capacity(each);
        for j in 0..each {
            let k = match layout {
                "reverse" => each - j - 1,
                "duplicates" => j % 64,
                "sparse" => (each - 1 - j) * 97,
                _ => j,
            };
            parts.push(FetchedOffset {
                partition: k as i32,
                offset: 811 + (i + j) as i64,
                leader_epoch: (j % 7) as i32,
                metadata: if layout == "metadata" || layout == "duplicates" {
                    format!("meta-{i}-{j}-offset-check")
                } else {
                    String::new()
                },
                error_code: 0,
            });
        }
        result.push(FetchedOffsetTopic {
            topic: format!("offset-check-{i}"),
            partitions: parts,
        });
    }
    (
        result,
        if layout == "duplicates" {
            each.min(64)
        } else {
            n
        },
    )
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let a: Vec<_> = std::env::args().collect();
    let (mode, layout) = (&*a[1], &*a[2]);
    let n: usize = a[3].parse().unwrap();
    let rounds: usize = a[4].parse().unwrap();
    for _ in 0..rounds {
        let (mut data, expected) = input(n, layout);
        let started = Instant::now();
        let mut op = Box::pin(local_measured_committed_projection(
            &mut data,
            mode != "full",
        ));
        let mut polls = 0;
        let mut max_poll = Duration::ZERO;
        let mut measured = poll_fn(|cx| {
            let before = Instant::now();
            let ret = op.as_mut().poll(cx);
            max_poll = max_poll.max(before.elapsed());
            polls += 1;
            ret
        });
        if mode == "cancel" {
            tokio::select! {
                v=&mut measured=>{ std::hint::black_box(v.unwrap()); },
                _=tokio::time::sleep(Duration::from_millis(30))=>{},
            }
            let selected = started.elapsed();
            drop(op);
            println!(
                "CANCEL {} {} {} {}",
                polls,
                max_poll.as_nanos(),
                selected.as_nanos(),
                started.elapsed().as_nanos()
            );
        } else {
            let (len, mut rows) = measured.await.unwrap();
            let elapsed = started.elapsed();
            assert_eq!(len, expected);
            if mode == "full" {
                rows.sort_unstable_by(|x, y| {
                    x.0.topic
                        .cmp(&y.0.topic)
                        .then_with(|| x.0.partition.cmp(&y.0.partition))
                });
                let many = layout == "topics";
                let mut seen = std::collections::HashSet::new();
                for (tp, md) in rows {
                    let i = if many {
                        tp.topic
                            .strip_prefix("offset-check-")
                            .unwrap()
                            .parse()
                            .unwrap()
                    } else {
                        assert_eq!(tp.topic, "offset-check-0");
                        0usize
                    };
                    let k = usize::try_from(tp.partition).unwrap();
                    assert!(seen.insert((i, k)));
                    let j = match layout {
                        "reverse" => n - 1 - k,
                        "duplicates" => k + ((n - 1 - k) / 64) * 64,
                        "sparse" => {
                            assert_eq!(k % 97, 0);
                            n - 1 - k / 97
                        }
                        _ => k,
                    };
                    assert_eq!(md.offset, 811 + (i + j) as i64);
                    assert_eq!(md.leader_epoch, Some((j % 7) as i32));
                    if layout == "metadata" || layout == "duplicates" {
                        assert_eq!(md.metadata, format!("meta-{i}-{j}-offset-check"));
                    } else {
                        assert!(md.metadata.is_empty());
                    }
                }
            }
            println!(
                "COMPLETE {} {} {} {}",
                len,
                polls,
                max_poll.as_nanos(),
                elapsed.as_nanos()
            );
        }
    }
}
