//! Read an identical pre-encoded Fetch v12 response through the public consumer.
#[path = "../tests/common/fetch_fixture.rs"]
mod fixture;
use bytes::BytesMut;
use fixture::{data_batch, FixtureBroker};
use partitionline::protocol::fetch::{encode_fetch_response, FetchedPartition, FetchedTopic};
use partitionline::{Consumer, IsolationLevel};
use std::time::Instant;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut args = std::env::args().skip(1);
    let layout: usize = args.next().unwrap().parse().unwrap();
    let cap: usize = args.next().unwrap().parse().unwrap();
    let iterations: usize = args.next().unwrap().parse().unwrap();
    let isolation = match args.next().as_deref() {
        Some("u") => IsolationLevel::ReadUncommitted,
        Some("c") => IsolationLevel::ReadCommitted,
        _ => panic!("isolation"),
    };
    let total: usize = if layout == 1 { 12_288 } else { 65_536 };
    let values: Vec<Vec<u8>> = (0..total).map(|i| i.to_string().into_bytes()).collect();
    let refs: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
    let mut part = FetchedPartition::partition_response(0, 0);
    part.high_watermark = total as i64;
    part.last_stable_offset = total as i64;
    part.log_start_offset = 0;
    for (i, chunk) in refs.chunks(layout).enumerate() {
        part.records
            .push(data_batch((i * layout) as i64, chunk, None));
    }
    let mut payload = BytesMut::new();
    encode_fetch_response(
        &mut payload,
        12,
        &[FetchedTopic {
            topic: "t".to_owned(),
            topic_id: [0; 16],
            partitions: vec![part],
        }],
    )
    .unwrap();
    let size = payload.len();
    assert!(size <= 1_048_576);
    let mut empty = BytesMut::new();
    encode_fetch_response(&mut empty, 12, &[]).unwrap();
    let mut broker = FixtureBroker::start_with_handler_patch(
        "t",
        1,
        |_, _| Vec::new(),
        move |response| {
            assert!(response.ends_with(&empty));
            response.truncate(response.len() - empty.len());
            response.extend_from_slice(&payload);
        },
    )
    .await;
    let mut cfg = broker.config();
    cfg.max_poll_records = Some(cap);
    cfg.isolation_level = isolation;
    let mut consumer = Consumer::new(cfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    for iter in 0..(iterations + 5) {
        consumer.seek("t", 0, 0).unwrap();
        let mut count = 0;
        let mut first = 0;
        let start = Instant::now();
        while count < total {
            let records = consumer.fetch().await.unwrap();
            if count == 0 {
                first = start.elapsed().as_nanos();
            }
            assert_eq!(records.len(), cap.min(total - count));
            for rec in records.iter() {
                assert_eq!(rec.partition, 0);
                assert_eq!(rec.offset, count as i64);
                assert_eq!(rec.value(), Some(refs[count]));
                count += 1;
            }
        }
        let full = start.elapsed().as_nanos();
        assert_eq!(broker.last_fetch_version(), Some(12));
        assert_eq!(broker.attempt_count(), iter + 1);
        assert_eq!(consumer.position("t", 0).unwrap(), total as i64);
        if iter >= 5 {
            println!("{layout},{cap},{isolation:?},{total},{size},{first},{full}");
        }
    }
    consumer.close().await.unwrap();
    broker.shutdown().await;
}
