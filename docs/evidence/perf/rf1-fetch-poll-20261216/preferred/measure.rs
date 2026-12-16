// Appended to a temporary copy of src/consumer.rs together with the previous snapshot function.
#[tokio::test(flavor = "current_thread")]
async fn measure_preferred_snapshots() {
    use std::future::{poll_fn, Future};
    use std::task::Poll;

    async fn sample<F: Future>(future: F, mode: &str, build: &str, pair: usize, item_bytes: usize) {
        let mut work = Box::pin(future);
        let mut longest = 0;
        let mut polls = 0;
        let start = Instant::now();
        let mut timer = Box::pin(tokio::time::sleep(Duration::from_millis(30)));
        poll_fn(|cx| {
            if mode == "timer" && timer.as_mut().poll(cx).is_ready() {
                return Poll::Ready(());
            }
            let now = Instant::now();
            assert!(work.as_mut().poll(cx).is_pending());
            let ns = now.elapsed().as_nanos();
            longest = longest.max(ns);
            polls += 1;
            if mode == "fixed" && polls == 64 {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        let wake = start.elapsed().as_nanos();
        drop(work);
        let total = start.elapsed().as_nanos();
        println!("ROW,{mode},{pair},{build},{item_bytes},{polls},{longest},{wake},{total}");
    }

    let mut preferred = PartitionMap::new();
    for i in 0..2_000_000 {
        let _ = preferred.insert_owned(TopicName::from(format!("topic-{i}")), 0, 1);
    }
    let cluster = Cluster::default();
    for pair in 0..14 {
        for mode in ["timer", "fixed"] {
            for turn in 0..2 {
                if (pair + turn) % 2 == 0 {
                    sample(
                        previous_snapshot(&preferred, &cluster),
                        mode,
                        "before",
                        pair,
                        std::mem::size_of::<(TopicName, Vec<(i32, i32)>)>(),
                    )
                    .await;
                } else {
                    sample(
                        snapshot_preferred_epochs(&preferred, &cluster),
                        mode,
                        "after",
                        pair,
                        std::mem::size_of::<PreferredEpochs>(),
                    )
                    .await;
                }
            }
        }
    }
}
