use super::super::produce::{
    decode_produce_response, encode_produce_response, encode_produce_response_with_endpoints,
    ProducePartitionResponse,
};
use super::*;
use crate::protocol::records::RecordBatch;

#[tokio::test(flavor = "current_thread")]
async fn fetch_endpoint_budget_preserves_valid_and_rejects_excess_metadata() {
    let small = vec![NodeEndpoint::new(1, "h", 9092, Some("rack".to_owned()))];
    let dense: Vec<_> = (0..300)
        .map(|id| NodeEndpoint::new(id, "host", 9092, None))
        .collect();
    for expected in [&small, &dense] {
        let mut wire = BytesMut::new();
        encode_top_level_node_endpoints(&mut wire, true, expected).unwrap();
        let mut budget = records::DecodeMetadataBudget::for_wire_limit(1);
        let mut cursor = &wire[..];
        assert_eq!(
            decode_top_level_node_endpoints_with_budget(&mut cursor, true, &mut budget).unwrap(),
            *expected
        );
        assert!(cursor.is_empty());
        let mut budget = records::DecodeMetadataBudget::for_wire_limit(1);
        let mut cursor = &wire[..];
        assert_eq!(
            decode_top_level_node_endpoints_with_budget(&mut cursor, true, &mut budget).unwrap(),
            *expected
        );
        assert!(cursor.is_empty());
    }
    let large: Vec<_> = (0..1500)
        .map(|id| NodeEndpoint::new(id, "host-with-a-long-name", 9092, None))
        .collect();
    let mut wire = BytesMut::new();
    encode_top_level_node_endpoints(&mut wire, true, &large).unwrap();
    let mut budget = records::DecodeMetadataBudget::for_wire_limit(1);
    assert!(
        decode_top_level_node_endpoints_with_budget(&mut &wire[..], true, &mut budget).is_err()
    );
    let mut budget = records::DecodeMetadataBudget::for_wire_limit(1);
    assert!(
        decode_top_level_node_endpoints_with_budget(&mut &wire[..], true, &mut budget).is_err()
    );
}
#[tokio::test(flavor = "current_thread")]
async fn fetch_endpoint_padded_count_does_not_reserve_the_declared_array() {
    let mut payload = BytesMut::new();
    buf::put_unsigned_varint(&mut payload, 100_001);
    payload.resize(payload.len() + 100_000, 0xff);
    let mut wire = BytesMut::new();
    buf::put_unsigned_varint(&mut wire, 1);
    buf::put_unsigned_varint(&mut wire, 0);
    buf::put_unsigned_varint(&mut wire, u32::try_from(payload.len()).unwrap());
    wire.extend_from_slice(&payload);
    let mut budget = records::DecodeMetadataBudget::for_wire_limit(1);
    let initial = budget.remaining_slots::<NodeEndpoint>();
    assert!(
        decode_top_level_node_endpoints_with_budget(&mut &wire[..], true, &mut budget).is_err()
    );
    assert_eq!(budget.remaining_slots::<NodeEndpoint>(), initial);
    let mut budget = records::DecodeMetadataBudget::for_wire_limit(1);
    assert!(
        decode_top_level_node_endpoints_with_budget(&mut &wire[..], true, &mut budget).is_err()
    );
    assert_eq!(budget.remaining_slots::<NodeEndpoint>(), initial);
}
#[tokio::test(flavor = "current_thread")]
async fn fetch_endpoint_budget_handles_split_buffers_and_tag_boundaries() {
    let expected = vec![NodeEndpoint::new(
        1,
        "broker.example",
        9092,
        Some("rack".to_owned()),
    )];
    let mut wire = BytesMut::new();
    encode_top_level_node_endpoints(&mut wire, true, &expected).unwrap();
    let cut = wire.len() / 2;
    let mut budget = records::DecodeMetadataBudget::for_wire_limit(1);
    let mut split = (&wire[..cut]).chain(&wire[cut..]);
    assert_eq!(
        decode_top_level_node_endpoints_with_budget(&mut split, true, &mut budget).unwrap(),
        expected
    );
    assert!(!split.has_remaining());
    let mut budget = records::DecodeMetadataBudget::for_wire_limit(1);
    let mut split = (&wire[..cut]).chain(&wire[cut..]);
    assert_eq!(
        decode_top_level_node_endpoints_with_budget(&mut split, true, &mut budget).unwrap(),
        expected
    );
    assert!(!split.has_remaining());

    // Tag 0 says it contains one endpoint, but its one-byte payload holds
    // only the compact array count. Later tagged fields must not be read
    // as part of that endpoint.
    let truncated = [2u8, 0, 1, 2, 1, 12, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0];
    let mut budget = records::DecodeMetadataBudget::for_wire_limit(1);
    assert!(
        decode_top_level_node_endpoints_with_budget(&mut &truncated[..], true, &mut budget)
            .is_err()
    );
    let mut budget = records::DecodeMetadataBudget::for_wire_limit(1);
    assert!(
        decode_top_level_node_endpoints_with_budget(&mut &truncated[..], true, &mut budget)
            .is_err()
    );
}
#[test]
fn produce_v10_node_endpoints_tagged_reads_every_byte() {
    let parts = [ProducePartitionResponse {
        topic: "t".into(),
        partition: 0,
        error_code: 6,
        base_offset: ProducePartitionResponse::INVALID_OFFSET,
        log_append_time_ms: RecordBatch::NO_TIMESTAMP,
        log_start_offset: 0,
        current_leader_id: 3,
        current_leader_epoch: 1,
        record_errors: Vec::new(),
        error_message: None,
    }];
    let endpoints = [NodeEndpoint {
        node_id: 3,
        host: "h".into(),
        port: 1,
        rack: None,
    }];
    let mut buf = BytesMut::new();
    encode_produce_response_with_endpoints(&mut buf, 10, &parts, &endpoints).unwrap();
    let mut cur = &buf[..];
    let (got, eps, ..) = decode_produce_response(&mut cur, 10).unwrap();
    assert_eq!(got[0].current_leader_id, 3);
    assert_eq!(eps, endpoints);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut omitted = BytesMut::new();
    encode_produce_response(&mut omitted, 10, &parts).unwrap();
    assert_ne!(
        &buf[..],
        &omitted[..],
        "NodeEndpoints tagged field 0 must not equal empty tags"
    );
    let mut v9 = BytesMut::new();
    encode_produce_response_with_endpoints(&mut v9, 9, &parts, &endpoints).unwrap();
    let mut empty = BytesMut::new();
    encode_produce_response(&mut empty, 9, &parts).unwrap();
    assert_eq!(&v9[..], &empty[..], "Produce v9 must omit NodeEndpoints");
}
#[test]
fn metadata_broker_and_node_endpoint_match_java_node() {
    let broker = Broker::new(1, "127.0.0.1", 9092, Some("r".into()));
    assert_eq!(broker.id(), 1);
    assert_eq!(broker.id_string(), "1");
    assert_eq!(broker.host(), "127.0.0.1");
    assert_eq!(broker.port(), 9092);
    assert_eq!(broker.rack(), Some("r"));
    assert!(broker.has_rack());
    assert!(!broker.is_fenced());
    assert!(!broker.is_empty());
    assert_eq!(
        broker.to_string(),
        "127.0.0.1:9092 (id: 1 rack: r isFenced: false)"
    );
    let endpoint = NodeEndpoint::from(broker.clone());
    assert_eq!(endpoint.id(), 1);
    assert_eq!(endpoint.host(), "127.0.0.1");
    assert_eq!(endpoint.port(), 9092);
    assert_eq!(endpoint.rack(), Some("r"));
    assert!(endpoint.has_rack());
    assert!(!endpoint.is_fenced());
    assert_eq!(endpoint.to_string(), broker.to_string());
    assert_eq!(Broker::from(endpoint.clone()), broker);
    let empty = Broker::no_node();
    assert_eq!(empty.id(), -1);
    assert!(empty.is_empty());
    assert_eq!(empty.id_string(), "-1");
    assert_eq!(empty.to_string(), ":-1 (id: -1 rack: null isFenced: false)");
    let empty_ep = NodeEndpoint::no_node();
    assert!(empty_ep.is_empty());
    assert_eq!(empty_ep.to_string(), empty.to_string());
}
