use partitionline::protocol::group::{ConsumerProtocol, ConsumerProtocolSubscription};
use std::{
    future::Future,
    task::{Context, Waker},
    time::Instant,
};
fn main() {
    for n in [512, 8192, 262144, 2000000] {
        let sub = ConsumerProtocolSubscription {
            topics: vec!["orders".to_string()],
            owned_partitions: (0..n).map(|i| (format!("topic-{i}"), 0)).collect(),
            generation_id: 0,
            rack_id: None,
        };
        for repeat in -2..24 {
            let mut future = Box::pin(ConsumerProtocol::serialize_subscription_cooperative(&sub));
            let mut cx = Context::from_waker(Waker::noop());
            let start = Instant::now();
            let step = future.as_mut().poll(&mut cx);
            let first = start.elapsed();
            let ready = step.is_ready();
            drop(step);
            let cancel = Instant::now();
            drop(future);
            println!(
                "{n}\t{repeat}\t{}\t{}\t{ready}",
                first.as_nanos(),
                cancel.elapsed().as_nanos()
            );
        }
    }
}
