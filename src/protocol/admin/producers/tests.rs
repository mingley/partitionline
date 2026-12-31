use super::*;
use crate::protocol::admin::cluster::{
    decode_unregister_broker_request, decode_unregister_broker_response,
    encode_unregister_broker_request, encode_unregister_broker_response, UnregisterBrokerResponse,
};
use crate::protocol::admin::transactions::{
    decode_describe_transactions_response, encode_describe_transactions_response,
    ListTransactionsResponse, TransactionListing, TransactionState, TransactionTopic,
};
use std::collections::HashMap;

fn leftover_describe_producers_add_topic(topics: &[DescribeProducersTopicRequest]) {
    let built: Vec<DescribeProducersTopicRequest> = topics
        .iter()
        .map(|topic| {
            let mut added = DescribeProducersRequest::add_topic(topic.name.clone());
            added.partition_indexes.clone_from(&topic.partition_indexes);
            added
        })
        .collect();
    assert_eq!(built, topics);
    let mut buf = BytesMut::new();
    encode_describe_producers_topics_request(&mut buf, &built).unwrap();
    let mut cur = buf.as_ref();
    let got = decode_describe_producers_topics_request(&mut cur).unwrap();
    assert_eq!(got, built);
    let empty = if topics.is_empty() { "empty " } else { "" };
    assert!(
        cur.is_empty(),
        "DescribeProducers v0 Builder.addTopic {empty}leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn describe_producers_response_error_counts_matches_java() {
    assert!(DescribeProducersResponse::new(vec![])
        .error_counts()
        .is_empty());
    let counts = DescribeProducersResponse::new(vec![
        DescribeProducersTopic::new(
            "ok",
            vec![
                DescribeProducersPartition::error(0, 0),
                DescribeProducersPartition::error(1, crate::error::NOT_LEADER_OR_FOLLOWER),
            ],
        ),
        DescribeProducersTopic::new(
            "missing",
            vec![DescribeProducersPartition::error(
                0,
                crate::error::UNKNOWN_TOPIC_OR_PARTITION,
            )],
        ),
        DescribeProducersTopic::new("ok2", vec![DescribeProducersPartition::error(0, 0)]),
    ])
    .error_counts();
    assert_eq!(
        counts,
        HashMap::from([
            (0, 2),
            (crate::error::NOT_LEADER_OR_FOLLOWER, 1),
            (crate::error::UNKNOWN_TOPIC_OR_PARTITION, 1),
        ])
    );
}

#[test]
fn producer_and_transaction_getters_match_java() {
    let active = ActiveProducer::new(1000, 1, 7, 1_700_000_000_000, 0, -1);
    assert_eq!(active.producer_id(), 1000);
    assert_eq!(active.producer_epoch(), 1);
    assert_eq!(active.last_sequence(), 7);
    assert_eq!(active.last_timestamp(), 1_700_000_000_000);
    assert_eq!(active.coordinator_epoch(), Some(0));
    assert!(active.current_txn_start_offset().is_none());
    assert_eq!(
        active.to_string(),
        "ProducerState(producerId=1000, producerEpoch=1, lastSequence=7, lastTimestamp=1700000000000, coordinatorEpoch=OptionalInt[0], currentTransactionStartOffset=OptionalLong.empty)"
    );
    let unset = ActiveProducer::new(1, 0, 0, 0, -1, 42);
    assert!(unset.coordinator_epoch().is_none());
    assert_eq!(unset.current_txn_start_offset(), Some(42));
    assert_eq!(
        unset.to_string(),
        "ProducerState(producerId=1, producerEpoch=0, lastSequence=0, lastTimestamp=0, coordinatorEpoch=OptionalInt.empty, currentTransactionStartOffset=OptionalLong[42])"
    );
    let part = DescribeProducersPartition::new(0, 0, None, vec![active.clone()]);
    assert_eq!(part.partition_index(), 0);
    assert_eq!(part.error_code(), 0);
    assert!(part.error_message().is_none());
    assert_eq!(part.active_producers(), std::slice::from_ref(&active));
    assert_eq!(
        part.to_string(),
        "PartitionProducerState(activeProducers=[ProducerState(producerId=1000, producerEpoch=1, lastSequence=7, lastTimestamp=1700000000000, coordinatorEpoch=OptionalInt[0], currentTransactionStartOffset=OptionalLong.empty)])"
    );
    assert_eq!(
        DescribeProducersPartition::new(1, 0, None, Vec::new()).to_string(),
        "PartitionProducerState(activeProducers=[])"
    );
    let topic = DescribeProducersTopic::new("t", vec![part.clone()]);
    assert_eq!(topic.name(), "t");
    assert_eq!(topic.partitions(), std::slice::from_ref(&part));
    let req = DescribeProducersTopicRequest {
        name: "t".into(),
        partition_indexes: vec![0, 3],
    };
    let err_topic = req.error_result(crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(
        err_topic,
        DescribeProducersTopic::new(
            "t",
            vec![
                DescribeProducersPartition::error(0, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
                DescribeProducersPartition::error(3, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
            ],
        )
    );
    let first = err_topic.partitions.first().expect("error partition");
    assert!(first.active_producers.is_empty());
    assert!(first.error_message.is_none());
    assert_eq!(
        first.to_string(),
        "PartitionProducerState(activeProducers=[])"
    );
    let err_resp = DescribeProducersResponse::new(vec![err_topic.clone()]);
    let mut buf = BytesMut::new();
    encode_describe_producers_response(&mut buf, &err_resp).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_producers_response(&mut cur).unwrap(),
        err_resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeProducers getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    let resp = DescribeProducersResponse::new(vec![topic.clone()]);
    assert_eq!(resp.topics(), std::slice::from_ref(&topic));
    let txn_topic = TransactionTopic {
        name: "orders".into(),
        partitions: vec![0, 1],
    };
    assert_eq!(txn_topic.name(), "orders");
    assert_eq!(txn_topic.partitions(), &[0, 1]);
    let described = TransactionState {
        error_code: 0,
        transactional_id: "tx".into(),
        transaction_state: "Ongoing".into(),
        transaction_timeout_ms: 60_000,
        transaction_start_time_ms: 1_700_000_000_000,
        producer_id: 1001,
        producer_epoch: 3,
        topics: vec![txn_topic.clone()],
    };
    assert_eq!(described.error_code(), 0);
    assert_eq!(described.transactional_id(), "tx");
    assert_eq!(described.state(), "Ongoing");
    assert_eq!(described.producer_id(), 1001);
    assert_eq!(described.producer_epoch(), 3);
    assert_eq!(described.transaction_timeout_ms(), 60_000);
    assert_eq!(
        described.transaction_start_time_ms(),
        Some(1_700_000_000_000)
    );
    assert_eq!(described.topics(), std::slice::from_ref(&txn_topic));
    let err = TransactionState::error("tx-1", crate::error::NOT_COORDINATOR);
    assert_eq!(err.error_code(), crate::error::NOT_COORDINATOR);
    assert_eq!(err.transactional_id(), "tx-1");
    assert_eq!(err.state(), "");
    assert_eq!(err.producer_id(), 0);
    assert_eq!(err.producer_epoch(), 0);
    assert_eq!(err.transaction_timeout_ms(), 0);
    assert_eq!(err.transaction_start_time_ms(), Some(0));
    assert!(err.topics().is_empty());
    let err_list = TransactionState::error_results(
        ["tx-1", "tx-2"],
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
    );
    assert_eq!(
        err_list,
        vec![
            TransactionState::error("tx-1", crate::error::CLUSTER_AUTHORIZATION_FAILED),
            TransactionState::error("tx-2", crate::error::CLUSTER_AUTHORIZATION_FAILED),
        ]
    );
    let mut buf = BytesMut::new();
    encode_describe_transactions_response(&mut buf, &err_list).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_transactions_response(&mut cur).unwrap().0,
        err_list
    );
    assert!(
        !cur.has_remaining(),
        "DescribeTransactions getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    let empty_start = TransactionState {
        transaction_start_time_ms: -1,
        ..described.clone()
    };
    assert!(empty_start.transaction_start_time_ms().is_none());
    let listing = TransactionListing {
        transactional_id: "tx".into(),
        producer_id: 1001,
        transaction_state: "Ongoing".into(),
    };
    assert_eq!(listing.transactional_id(), "tx");
    assert_eq!(listing.producer_id(), 1001);
    assert_eq!(listing.state(), "Ongoing");
    assert_eq!(
        listing.to_string(),
        "TransactionListing(transactionalId='tx', producerId=1001, transactionState=Ongoing)"
    );
    let listed = ListTransactionsResponse::new(0, vec!["Nope".into()], vec![listing.clone()]);
    assert_eq!(listed.error_code(), 0);
    assert_eq!(listed.unknown_state_filters(), &["Nope".to_string()]);
    assert_eq!(listed.transaction_states(), std::slice::from_ref(&listing));
}

#[test]
fn allocate_producer_ids_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 AllocateProducerIdsResponse.json ThrottleTimeMs is
    // versions 0+ (INT32 on spoken v0; first field). Official Java
    // AllocateProducerIdsRequest.getErrorResponse /
    // AllocateProducerIdsResponse.throttleTimeMs set / read it.
    // Encode writes AllocateProducerIdsResponse.throttle_time_ms
    // (JSON default 0; AllocateProducerIdsResponse::new fills 0).
    // Top-level ErrorCode is at bytes 4–5. Only one spoken version.
    // This crate speaks v0 only. This is not DescribeProducers
    // ThrottleTimeMs.
    let zero = AllocateProducerIdsResponse::new(0, 0, 0);
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    let mut buf = BytesMut::new();
    encode_allocate_producer_ids_response(&mut buf, &with).unwrap();
    let mut cur = buf.as_ref();
    let got = decode_allocate_producer_ids_response(&mut cur).unwrap();
    assert_eq!(got, with);
    assert_eq!(got.throttle_time_ms, 3_600_000);
    assert!(
        cur.is_empty(),
        "AllocateProducerIds v0 ThrottleTimeMs leftover-empty"
    );

    let mut with_buf = BytesMut::new();
    encode_allocate_producer_ids_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_allocate_producer_ids_response(&mut zero_buf, &zero).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "AllocateProducerIdsResponse::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn allocate_producer_ids_response_error_counts_matches_java() {
    // Java AllocateProducerIdsResponse.errorCounts:
    // Collections.singletonMap(Errors.forCode(data.errorCode()), 1),
    // including NONE. Official Java AllocateProducerIdsResponse.errorCounts.
    // Java error() is Errors.forCode only (identity on i16; not mapped).
    // ProducerIdStart / ProducerIdLen are not counted. This is not
    // InitProducerId errorCounts / DescribeCluster errorCounts.
    assert_eq!(
        AllocateProducerIdsResponse::new(0, 1000, 1000).error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    assert_eq!(
        AllocateProducerIdsResponse::new(crate::error::NOT_CONTROLLER, 0, 0).error_counts(),
        HashMap::from([(crate::error::NOT_CONTROLLER, 1)])
    );
    let mut resp = BytesMut::new();
    encode_allocate_producer_ids_response(
        &mut resp,
        &AllocateProducerIdsResponse::new(crate::error::NOT_CONTROLLER, 1000, 1000),
    )
    .unwrap();
    let mut cur = &resp[..];
    let decoded = decode_allocate_producer_ids_response(&mut cur).unwrap();
    assert_eq!(
        decoded.error_counts(),
        HashMap::from([(crate::error::NOT_CONTROLLER, 1)]),
        "AllocateProducerIds v0 errorCounts must count the decoded code"
    );
    assert!(
        cur.is_empty(),
        "AllocateProducerIds v0 errorCounts leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn allocate_producer_ids_request_error_response_matches_java() {
    // Java 4.0 AllocateProducerIdsRequest.getErrorResponse:
    // Errors.forException then setErrorCode / setThrottleTimeMs.
    // ProducerIdStart / ProducerIdLen stay the JSON default (0).
    // Request BrokerId / BrokerEpoch are not copied. Official Java
    // AllocateProducerIdsRequest.getErrorResponse. Official Java
    // sets throttleTimeMs from the argument;
    // AllocateProducerIdsResponse::new fills 0. Java error() is
    // Errors.forCode only (identity on i16; not mapped). This crate
    // speaks 0. This is not errorCounts / DescribeDelegationToken
    // getErrorResponse / UnregisterBroker getErrorResponse.
    assert_eq!(
        AllocateProducerIdsRequest::error_response(0),
        AllocateProducerIdsResponse::new(0, 0, 0)
    );
    let err =
        AllocateProducerIdsRequest::error_response(crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(
        err,
        AllocateProducerIdsResponse::new(crate::error::CLUSTER_AUTHORIZATION_FAILED, 0, 0)
    );
    assert_eq!(
        err.producer_id_start, 0,
        "getErrorResponse must not invent ProducerIdStart"
    );
    assert_eq!(
        err.producer_id_len, 0,
        "getErrorResponse must not invent ProducerIdLen"
    );
    assert_eq!(
        err.throttle_time_ms, 0,
        "AllocateProducerIdsResponse::new still fills ThrottleTimeMs 0"
    );
    let mut resp = BytesMut::new();
    encode_allocate_producer_ids_response(&mut resp, &err).unwrap();
    let mut cur = &resp[..];
    let decoded = decode_allocate_producer_ids_response(&mut cur).unwrap();
    assert_eq!(decoded, err);
    assert!(
        cur.is_empty(),
        "AllocateProducerIds v0 getErrorResponse leftover-empty; leftover {} bytes",
        cur.len()
    );
    let mut with = err.clone();
    with.throttle_time_ms = 3_600_000;
    let mut with_buf = BytesMut::new();
    encode_allocate_producer_ids_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_allocate_producer_ids_response(&mut zero_buf, &err).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_allocate_producer_ids_response(&mut conv, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero_buf[..],
        "error_response still fills ThrottleTimeMs 0"
    );
}

#[test]
fn allocate_and_unregister_broker_round_trips() {
    let mut buf = BytesMut::new();
    encode_allocate_producer_ids_request(&mut buf, 7, 42).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_allocate_producer_ids_request(&mut cur).unwrap(),
        (7, 42)
    );
    assert!(cur.is_empty());

    let allocated = AllocateProducerIdsResponse::new(0, 1000, 100);
    let mut out = BytesMut::new();
    encode_allocate_producer_ids_response(&mut out, &allocated).unwrap();
    let mut cur = &out[..];
    assert_eq!(
        decode_allocate_producer_ids_response(&mut cur).unwrap(),
        allocated
    );
    assert!(cur.is_empty());

    buf.clear();
    encode_unregister_broker_request(&mut buf, 7).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_unregister_broker_request(&mut cur).unwrap(), 7);
    assert!(cur.is_empty());

    let mut unregistered = UnregisterBrokerResponse::new(0, Some("gone".into()));
    unregistered.throttle_time_ms = 5;
    out.clear();
    encode_unregister_broker_response(&mut out, &unregistered).unwrap();
    let mut cur = &out[..];
    assert_eq!(
        decode_unregister_broker_response(&mut cur).unwrap(),
        unregistered
    );
    assert!(cur.is_empty());
}

#[test]
fn allocate_producer_ids_v0_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes the
    // request; broker encodes the response). Apache JSON api 67
    // validVersions 0, flexibleVersions 0+. This crate targets v0.
    // Not copied from AlterClientQuotas / UpdateFeatures / OffsetDelete.
    const REQ: &[u8] = &[
        0x00, 0x00, 0x00, 0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2a, 0x00,
    ];
    const RESP_41: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x29, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_allocate_producer_ids_request(&mut buf, 7, 42).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = AllocateProducerIdsResponse::new(crate::error::NOT_CONTROLLER, 0, 0);
    buf.clear();
    encode_allocate_producer_ids_response(&mut buf, &resp).unwrap();
    assert_eq!(&buf[..], RESP_41);
}

#[test]
fn allocate_producer_ids_v0_roundtrip_is_leftover_empty() {
    let mut buf = BytesMut::new();
    encode_allocate_producer_ids_request(&mut buf, 7, 42).unwrap();
    let mut cur = &buf[..];
    let (broker_id, broker_epoch) = decode_allocate_producer_ids_request(&mut cur).unwrap();
    assert_eq!(broker_id, 7);
    assert_eq!(broker_epoch, 42);
    assert!(
        !cur.has_remaining(),
        "AllocateProducerIds v0 request must be leftover-empty"
    );

    let resp = AllocateProducerIdsResponse::new(0, 1000, 1000);
    buf.clear();
    encode_allocate_producer_ids_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_allocate_producer_ids_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "AllocateProducerIds v0 response must be leftover-empty"
    );
}

#[test]
fn allocate_producer_ids_not_controller_is_at_byte_four() {
    // Official v0 body: throttle INT32, then top-level ErrorCode INT16,
    // ProducerIdStart INT64, ProducerIdLen INT32, tagged. Measured from
    // Apache AllocateProducerIdsResponse.json and an independent
    // kafka-protocol 0.18.0 broker encode. Not copied from
    // UpdateFeatures (same byte offset, different fields after 41),
    // AlterClientQuotas (41 at bytes 5-6), AlterUserScramCredentials
    // (41 after compact User), or OffsetDelete (error before throttle).
    let resp = AllocateProducerIdsResponse::new(crate::error::NOT_CONTROLLER, 0, 0);
    let mut buf = BytesMut::new();
    encode_allocate_producer_ids_response(&mut buf, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_CONTROLLER,
        "v0 throttle then top-level error must be 41 at bytes 4-5"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_allocate_producer_ids_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "AllocateProducerIds v0 NOT_CONTROLLER must be leftover-empty"
    );
}

#[test]
fn describe_producers_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 DescribeProducersResponse.json ThrottleTimeMs is
    // versions 0+ (INT32 on spoken v0; first field). Official Java
    // DescribeProducersResponse.throttleTimeMs /
    // maybeSetThrottleTimeMs set / read it.
    // DescribeProducersRequest.getErrorResponse leaves ThrottleTimeMs
    // at the JSON default (does not set the argument). Encode writes
    // DescribeProducersResponse.throttle_time_ms (JSON default 0;
    // DescribeProducersResponse::new fills 0). Empty-topics only one
    // version. There is no top-level ErrorCode. This crate speaks v0
    // only. This is not DescribeClientQuotas ThrottleTimeMs.
    let zero = DescribeProducersResponse::new(vec![]);
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    let mut buf = BytesMut::new();
    encode_describe_producers_response(&mut buf, &with).unwrap();
    let mut cur = buf.as_ref();
    let got = decode_describe_producers_response(&mut cur).unwrap();
    assert_eq!(got, with);
    assert_eq!(got.throttle_time_ms, 3_600_000);
    assert_eq!(got.throttle_time_ms(), 3_600_000);
    assert!(
        cur.is_empty(),
        "DescribeProducers v0 ThrottleTimeMs leftover-empty"
    );

    let mut with_buf = BytesMut::new();
    encode_describe_producers_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_describe_producers_response(&mut zero_buf, &zero).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "DescribeProducersResponse::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn describe_producers_request_round_trips() {
    let topics = vec![
        DescribeProducersTopicRequest {
            name: "orders".into(),
            partition_indexes: vec![0, 1],
        },
        DescribeProducersTopicRequest {
            name: "payments".into(),
            partition_indexes: vec![],
        },
    ];
    let mut buf = BytesMut::new();
    encode_describe_producers_topics_request(&mut buf, &topics).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_describe_producers_topics_request(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, topics);
}

#[test]
fn describe_producers_response_round_trips() {
    let response = DescribeProducersResponse {
        throttle_time_ms: 12,
        topics: vec![DescribeProducersTopic {
            name: "orders".into(),
            partitions: vec![
                DescribeProducersPartition {
                    partition_index: 0,
                    error_code: 0,
                    error_message: None,
                    active_producers: vec![ActiveProducer {
                        producer_id: 7,
                        producer_epoch: 1,
                        last_sequence: 3,
                        last_timestamp: 9,
                        coordinator_epoch: 2,
                        current_txn_start_offset: 4,
                    }],
                },
                DescribeProducersPartition {
                    partition_index: 1,
                    error_code: 3,
                    error_message: Some("busy".into()),
                    active_producers: Vec::new(),
                },
            ],
        }],
    };
    let mut buf = BytesMut::new();
    encode_describe_producers_response(&mut buf, &response).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_describe_producers_response(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, response);
}

#[test]
fn describe_producers_v0_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 61
    // validVersions 0, flexibleVersions 0+, listeners broker only.
    // This crate targets v0. Not copied from DescribeClientQuotas
    // (top-level ErrorCode at bytes 4-5) or DeleteRecords.
    const REQ: &[u8] = &[0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    const RESP_6: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x06, 0x00,
        0x01, 0x00, 0x00, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_describe_producers_request(&mut buf, "t", &[0]).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = DescribeProducersResponse::new(vec![DescribeProducersTopic::new(
        "t",
        vec![DescribeProducersPartition::new(
            0,
            crate::error::NOT_LEADER_OR_FOLLOWER,
            None,
            vec![],
        )],
    )]);
    buf.clear();
    encode_describe_producers_response(&mut buf, &resp).unwrap();
    assert_eq!(&buf[..], RESP_6);
}

#[test]
fn describe_producers_v0_topics_of_two_matches_independent_encode() {
    const REQ: &[u8] = &[
        0x03, 0x02, 0x61, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x62, 0x02, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00,
    ];
    let topics = [
        DescribeProducersTopicRequest {
            name: "a".into(),
            partition_indexes: vec![0],
        },
        DescribeProducersTopicRequest {
            name: "b".into(),
            partition_indexes: vec![0],
        },
    ];
    let mut buf = BytesMut::new();
    encode_describe_producers_topics_request(&mut buf, &topics).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut cur = &buf[..];
    let got = decode_describe_producers_topics_request(&mut cur).unwrap();
    assert_eq!(got, topics);
    assert!(
        !cur.has_remaining(),
        "DescribeProducers v0 Topics of 2 must be leftover-empty"
    );
}

#[test]
fn describe_producers_v0_roundtrip_is_leftover_empty() {
    let mut buf = BytesMut::new();
    encode_describe_producers_request(&mut buf, "t", &[0]).unwrap();
    let mut cur = &buf[..];
    let (topic, parts) = decode_describe_producers_request(&mut cur).unwrap();
    assert_eq!(topic, "t");
    assert_eq!(parts, vec![0]);
    assert!(
        !cur.has_remaining(),
        "DescribeProducers v0 request must be leftover-empty"
    );

    let resp = DescribeProducersResponse::new(vec![DescribeProducersTopic::new(
        "t",
        vec![DescribeProducersPartition::new(
            0,
            0,
            None,
            vec![ActiveProducer::new(1000, 1, 7, 1_700_000_000_000, 0, -1)],
        )],
    )]);
    buf.clear();
    encode_describe_producers_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_describe_producers_response(&mut cur).unwrap(), resp);
    assert!(
        !cur.has_remaining(),
        "DescribeProducers v0 response must be leftover-empty"
    );
}

#[test]
fn describe_producers_request_add_topic_matches_java() {
    // Java 4.0 DescribeProducersRequest.Builder.addTopic: new
    // TopicRequest with Name and JSON-default empty PartitionIndexes,
    // appended to Topics, returned so the caller can add indexes.
    // Official Java DescribeProducersRequest.Builder.addTopic. Encode
    // still writes independently. This crate speaks 0. This is not
    // getErrorResponse.
    let empty_name = DescribeProducersRequest::add_topic("");
    assert_eq!(empty_name.name, "");
    assert!(
        empty_name.partition_indexes.is_empty(),
        "addTopic PartitionIndexes is the JSON default empty array"
    );
    leftover_describe_producers_add_topic(std::slice::from_ref(&empty_name));

    let named = DescribeProducersRequest::add_topic("t");
    assert_eq!(named.name, "t");
    assert!(named.partition_indexes.is_empty());
    leftover_describe_producers_add_topic(std::slice::from_ref(&named));

    leftover_describe_producers_add_topic(&[]);

    let two = [
        DescribeProducersRequest::add_topic("t"),
        DescribeProducersRequest::add_topic("t2"),
    ];
    leftover_describe_producers_add_topic(&two);

    let dup = [
        DescribeProducersRequest::add_topic("t"),
        DescribeProducersRequest::add_topic("t"),
    ];
    leftover_describe_producers_add_topic(&dup);

    let mut with_parts = DescribeProducersRequest::add_topic("t");
    with_parts.partition_indexes.push(0);
    with_parts.partition_indexes.push(1);
    leftover_describe_producers_add_topic(std::slice::from_ref(&with_parts));
}

#[test]
fn describe_producers_first_partition_error_code_is_at_bytes_12_13() {
    // Official v0 body: throttle INT32, compact Topics of {Name,
    // compact Partitions of {PartitionIndex, ErrorCode, ...}}.
    // Measured independently from Apache DescribeProducersResponse.json
    // and a kafka-protocol 0.18.0 broker encode (`features =
    // ["broker"]`) on leftover-empty fixture topic "t" partition 0.
    // Do not assume bytes 4-5 from DescribeClientQuotas /
    // UnregisterBroker / ListTransactions (top-level ErrorCode).
    let resp = DescribeProducersResponse::new(vec![DescribeProducersTopic::new(
        "t",
        vec![DescribeProducersPartition::new(
            0,
            crate::error::NOT_LEADER_OR_FOLLOWER,
            None,
            vec![],
        )],
    )]);
    let mut buf = BytesMut::new();
    encode_describe_producers_response(&mut buf, &resp).unwrap();
    let b12 = buf.get(12).copied().unwrap();
    let b13 = buf.get(13).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b12, b13]),
        crate::error::NOT_LEADER_OR_FOLLOWER,
        "v0 first-partition ErrorCode must be the INT16 at bytes 12-13"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_LEADER_OR_FOLLOWER,
        "v0 ErrorCode is not a top-level field at bytes 4-5"
    );
    let mut cur = &buf[..];
    assert_eq!(decode_describe_producers_response(&mut cur).unwrap(), resp);
    assert!(
        !cur.has_remaining(),
        "DescribeProducers v0 ErrorCode body must be leftover-empty"
    );
}
