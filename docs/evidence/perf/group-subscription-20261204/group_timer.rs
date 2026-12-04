use partitionline::protocol::group::{ConsumerProtocol, ConsumerProtocolSubscription};
use std::{
    cell::RefCell,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
    time::{Duration, Instant},
};
struct Timed<'a, F> {
    inner: Pin<Box<F>>,
    durations: &'a RefCell<Vec<(u128, u128)>>,
    origin: Instant,
}
impl<F: Future> Future for Timed<'_, F> {
    type Output = F::Output;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let start = Instant::now();
        let result = self.inner.as_mut().poll(cx);
        self.durations.borrow_mut().push((
            start.duration_since(self.origin).as_nanos(),
            start.elapsed().as_nanos(),
        ));
        result
    }
}
fn main() {
    for repeat in -2..18 {
        for alternate in 0..2 {
            let force_driver = (repeat + alternate) % 2 == 0;
            let sub = ConsumerProtocolSubscription {
                topics: vec!["orders".into()],
                owned_partitions: (0..2_000_000).map(|i| (format!("topic-{i}"), 0)).collect(),
                generation_id: 3,
                rack_id: None,
            };
            let mut builder = tokio::runtime::Builder::new_current_thread();
            builder.enable_all();
            if force_driver {
                builder.event_interval(1);
            }
            let rt = builder.build().unwrap();
            rt.block_on(async {
                let durations = RefCell::new(Vec::new());
                let start = Instant::now();
                let mut work = Timed {
                    inner: Box::pin(ConsumerProtocol::serialize_subscription_cooperative(&sub)),
                    durations: &durations,
                    origin: start,
                };
                let timer = tokio::select! {
                   _ = &mut work => false,
                   _ = tokio::time::sleep(Duration::from_millis(30)) => true,
                };
                let at_wake = start.elapsed().as_nanos();
                drop(work);
                let at_drop = start.elapsed().as_nanos();
                let p = durations.take();
                assert!(timer && !p.is_empty());
                let times: Vec<_> = p.iter().map(|(t, d)| format!("{t}:{d}")).collect();
                println!(
                    "{repeat}\t{force_driver}\t{at_wake}\t{at_drop}\t{}",
                    times.join(",")
                );
            });
        }
    }
}
