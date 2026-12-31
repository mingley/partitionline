//! Produce requests overlap: a new record does not wait for an earlier ack.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use partitionline::protocol::api::{
    decode_produce_request, encode_api_versions_response, encode_metadata_response,
    encode_produce_response, ApiVersion, ApiVersionsResponse, Broker, MetadataResponse,
    PartitionMetadata, ProducePartitionResponse, TopicMetadata,
};
use partitionline::protocol::api_keys::{API_VERSIONS, METADATA, PRODUCE};
use partitionline::protocol::header::{decode_request_header, response_header_version};
use partitionline::{Error, ProduceRecord, Producer, ProducerConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

/// How the peer treats Produce requests on one connection.
#[derive(Clone, Copy)]
enum Acks {
    /// Hold responses until this many requests are outstanding.
    After(usize),
    /// Read requests and never answer.
    Never,
    /// Close the first connection that produces, then answer at once.
    AfterOneDisconnect,
}

fn api(api_key: i16, version: i16) -> ApiVersion {
    ApiVersion {
        api_key,
        min_version: version,
        max_version: version,
    }
}

/// Serve one connection. Each Produce arrival is reported on `seen`.
async fn serve(mut socket: TcpStream, port: u16, acks: Acks, seen: mpsc::UnboundedSender<Instant>) {
    let mut held = VecDeque::new();
    while let Ok(len) = socket.read_i32().await {
        let mut frame = vec![0; usize::try_from(len).unwrap()];
        if socket.read_exact(&mut frame).await.is_err() {
            return;
        }
        let mut input = frame.as_slice();
        let header = decode_request_header(&mut input).unwrap();
        let mut body = BytesMut::new();
        match header.api_key {
            API_VERSIONS => encode_api_versions_response(
                &mut body,
                header.api_version,
                &ApiVersionsResponse {
                    error_code: 0,
                    api_keys: vec![api(API_VERSIONS, 3), api(METADATA, 9), api(PRODUCE, 9)],
                    throttle_time_ms: 0,
                    supported_features: Vec::new(),
                    finalized_features_epoch: None,
                    finalized_features: Vec::new(),
                    zk_migration_ready: false,
                },
            )
            .unwrap(),
            METADATA => {
                let partition =
                    PartitionMetadata::new(0, 0, Some(1), Some(1), vec![1], vec![1], vec![]);
                let image = MetadataResponse {
                    throttle_time_ms: 0,
                    brokers: vec![Broker::new(1, "127.0.0.1", i32::from(port), None)],
                    cluster_id: None,
                    controller_id: 1,
                    topics: vec![TopicMetadata::new(0, "t", false, vec![partition])],
                    cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
                    error_code: 0,
                };
                encode_metadata_response(&mut body, header.api_version, &image).unwrap();
            }
            PRODUCE => {
                let _request = decode_produce_request(&mut input, header.api_version).unwrap();
                let _receiver = seen.send(Instant::now());
                encode_produce_response(
                    &mut body,
                    header.api_version,
                    &[ProducePartitionResponse {
                        topic: "t".into(),
                        partition: 0,
                        error_code: 0,
                        base_offset: 0,
                        log_append_time_ms: -1,
                        log_start_offset: 0,
                        record_errors: Vec::new(),
                        error_message: None,
                        current_leader_id: -1,
                        current_leader_epoch: -1,
                    }],
                )
                .unwrap();
            }
            other => panic!("unexpected request {other}"),
        }
        let mut response = header.correlation_id.to_be_bytes().to_vec();
        if response_header_version(header.api_key, header.api_version) >= 1 {
            response.push(0);
        }
        response.extend_from_slice(&body);
        let mut framed = i32::try_from(response.len())
            .unwrap()
            .to_be_bytes()
            .to_vec();
        framed.extend_from_slice(&response);
        if header.api_key != PRODUCE {
            socket.write_all(&framed).await.unwrap();
            continue;
        }
        held.push_back(framed);
        match acks {
            Acks::After(count) if held.len() < count => {}
            Acks::Never => {}
            Acks::AfterOneDisconnect | Acks::After(_) => {
                while let Some(framed) = held.pop_front() {
                    socket.write_all(&framed).await.unwrap();
                }
            }
        }
    }
}

async fn start(acks: Acks) -> (ProducerConfig, mpsc::UnboundedReceiver<Instant>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (seen, arrivals) = mpsc::unbounded_channel();
    drop(tokio::spawn(async move {
        let (first_seen, mut first_produce) = mpsc::unbounded_channel();
        let mut disconnected = !matches!(acks, Acks::AfterOneDisconnect);
        let mut open = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (socket, _) = accepted.unwrap();
                    let mode = if disconnected { acks } else { Acks::Never };
                    let seen = if disconnected { seen.clone() } else { first_seen.clone() };
                    let _task = open.spawn(serve(socket, port, mode, seen));
                }
                Some(at) = first_produce.recv() => {
                    let _receiver = seen.send(at);
                    disconnected = true;
                    open.abort_all();
                }
            }
        }
    }));
    let mut config = ProducerConfig::bootstrap([format!("127.0.0.1:{port}")]);
    config.linger = Duration::ZERO;
    // One socket, so a second request must share it.
    config.connections = 1;
    (config, arrivals)
}

fn record(value: &'static [u8]) -> ProduceRecord {
    ProduceRecord::to("t").partition(0).value(value)
}

#[tokio::test]
async fn a_second_record_is_sent_before_the_first_ack() {
    let (mut config, mut arrivals) = start(Acks::After(2)).await;
    config.request_timeout = Duration::from_secs(5);
    let producer = Producer::new(config).await.unwrap();
    let first = tokio::spawn({
        let producer = producer.clone();
        async move { producer.send(record(b"first")).await }
    });
    // The first request is on the wire and the worker has nothing queued.
    let _at = arrivals.recv().await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let second = tokio::time::timeout(Duration::from_secs(2), producer.send(record(b"second")))
        .await
        .expect("the second record waited for the first ack");
    assert_eq!(second.unwrap().partition, 0);
    assert_eq!(first.await.unwrap().unwrap().partition, 0);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn a_silent_broker_times_out_from_the_send() {
    let (mut config, _arrivals) = start(Acks::Never).await;
    config.request_timeout = Duration::from_millis(200);
    config.delivery_timeout = Duration::from_millis(500);
    let producer = Producer::new(config).await.unwrap();
    let started = Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(3), producer.send(record(b"x")))
        .await
        .expect("a silent broker held the send");
    assert!(matches!(result, Err(Error::Timeout)), "{result:?}");
    assert!(started.elapsed() >= Duration::from_millis(200));
}

#[tokio::test]
async fn a_disconnect_with_nothing_queued_retries_the_sent_record() {
    let (config, mut arrivals) = start(Acks::AfterOneDisconnect).await;
    let producer = Producer::new(config).await.unwrap();
    let sent = tokio::time::timeout(Duration::from_secs(5), producer.send(record(b"x")))
        .await
        .expect("the record was not retried");
    assert_eq!(sent.unwrap().partition, 0);
    assert!(arrivals.recv().await.is_some());
    assert!(arrivals.recv().await.is_some(), "no second Produce");
    producer.close().await.unwrap();
}
