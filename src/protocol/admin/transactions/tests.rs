use super::*;
use std::collections::HashMap;

fn leftover_list_transactions_build(
    version: i16,
    state_filters: &[String],
    producer_id_filters: &[i64],
    duration_ms: i64,
) {
    ListTransactionsRequest::build(version, duration_ms).unwrap();
    let mut buf = BytesMut::new();
    encode_list_transactions_request(
        &mut buf,
        version,
        state_filters,
        producer_id_filters,
        duration_ms,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (states, pids, duration) = decode_list_transactions_request(&mut cur, version).unwrap();
    assert_eq!(states, state_filters);
    assert_eq!(pids, producer_id_filters);
    if version >= 1 {
        assert_eq!(duration, duration_ms);
    } else {
        assert_eq!(duration, -1);
    }
    let empty = if state_filters.is_empty() && producer_id_filters.is_empty() {
        "empty "
    } else {
        ""
    };
    assert!(
        cur.is_empty(),
        "ListTransactions v{version} Builder.build {empty}leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn describe_transactions_response_error_counts_matches_java() {
    assert!(DescribeTransactionsResponse::error_counts(&[]).is_empty());
    let counts = DescribeTransactionsResponse::error_counts(&[
        TransactionState::error("ok", 0),
        TransactionState::error("gone", crate::error::TRANSACTIONAL_ID_NOT_FOUND),
        TransactionState::error("ok2", 0),
    ]);
    assert_eq!(
        counts,
        HashMap::from([(0, 2), (crate::error::TRANSACTIONAL_ID_NOT_FOUND, 1),])
    );
}

#[test]
fn describe_transactions_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 DescribeTransactionsResponse.json ThrottleTimeMs is
    // versions 0+ (INT32 on spoken v0; first field). Official Java
    // DescribeTransactionsRequest.getErrorResponse /
    // DescribeTransactionsResponse.throttleTimeMs set / read it.
    // encode_describe_transactions_response still writes 0.
    // Empty-TransactionStates only one version. There is no top-level
    // ErrorCode. This crate speaks v0 only. This is not
    // AllocateProducerIds ThrottleTimeMs.
    let states: Vec<TransactionState> = vec![];
    let mut buf = BytesMut::new();
    encode_describe_transactions_response_with_throttle(&mut buf, &states, 3_600_000).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_describe_transactions_response(&mut cur).unwrap();
    assert_eq!(decoded, states);
    assert_eq!(throttle, 3_600_000);
    assert!(
        cur.is_empty(),
        "DescribeTransactions v0 ThrottleTimeMs leftover-empty"
    );

    let mut with = BytesMut::new();
    encode_describe_transactions_response_with_throttle(&mut with, &states, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_describe_transactions_response_with_throttle(&mut zero, &states, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_describe_transactions_response(&mut conv, &states).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_describe_transactions_response still writes ThrottleTimeMs 0"
    );
}

#[test]
fn describe_transactions_request_round_trips() {
    let ids = vec!["tx-a".to_string(), "tx-b".to_string()];
    let mut buf = BytesMut::new();
    encode_describe_transactions_request(&mut buf, &ids).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_describe_transactions_request(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, ids);
}

#[test]
fn describe_transactions_response_round_trips() {
    let states = vec![TransactionState {
        error_code: 0,
        transactional_id: "tx-a".into(),
        transaction_state: "Ongoing".into(),
        transaction_timeout_ms: 1_000,
        transaction_start_time_ms: 9,
        producer_id: 7,
        producer_epoch: 1,
        topics: vec![
            TransactionTopic {
                name: "orders".into(),
                partitions: vec![0, 1],
            },
            TransactionTopic {
                name: "payments".into(),
                partitions: vec![],
            },
        ],
    }];
    let mut buf = BytesMut::new();
    encode_describe_transactions_response_with_throttle(&mut buf, &states, 12).unwrap();
    let mut cur = &buf[..];
    let (decoded, throttle) = decode_describe_transactions_response(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, states);
    assert_eq!(throttle, 12);
}

#[test]
fn describe_transactions_v0_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes the
    // request; broker encodes the response). Apache JSON api 65
    // validVersions 0, flexibleVersions 0+. This crate targets v0.
    // Not copied from AllocateProducerIds / AlterClientQuotas /
    // OffsetDelete.
    const REQ: &[u8] = &[0x02, 0x05, 0x74, 0x78, 0x2d, 0x31, 0x00];
    const RESP_16: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x10, 0x05, 0x74, 0x78, 0x2d, 0x31, 0x01, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00,
    ];
    let ids = vec!["tx-1".to_string()];
    let mut buf = BytesMut::new();
    encode_describe_transactions_request(&mut buf, &ids).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = vec![TransactionState::error(
        "tx-1",
        crate::error::NOT_COORDINATOR,
    )];
    buf.clear();
    encode_describe_transactions_response(&mut buf, &resp).unwrap();
    assert_eq!(&buf[..], RESP_16);
}

#[test]
fn describe_transactions_v0_roundtrip_is_leftover_empty() {
    let ids = vec!["tx-1".to_string(), "tx-2".to_string()];
    let mut buf = BytesMut::new();
    encode_describe_transactions_request(&mut buf, &ids).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_describe_transactions_request(&mut cur).unwrap(), ids);
    assert!(
        !cur.has_remaining(),
        "DescribeTransactions v0 request must be leftover-empty"
    );

    let resp = vec![TransactionState {
        error_code: 0,
        transactional_id: "tx-1".into(),
        transaction_state: "Ongoing".into(),
        transaction_timeout_ms: 60_000,
        transaction_start_time_ms: 1_700_000_000_000,
        producer_id: 1001,
        producer_epoch: 3,
        topics: vec![TransactionTopic {
            name: "orders".into(),
            partitions: vec![0, 1],
        }],
    }];
    buf.clear();
    encode_describe_transactions_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_transactions_response(&mut cur).unwrap().0,
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeTransactions v0 response must be leftover-empty"
    );
}

#[test]
fn describe_transactions_not_coordinator_is_at_byte_five() {
    // Official v0 body: throttle INT32, compact TransactionStates[],
    // then each state starts with ErrorCode INT16. Measured from
    // Apache DescribeTransactionsResponse.json and an independent
    // kafka-protocol 0.18.0 broker encode. Not copied from
    // AllocateProducerIds (top-level 41 at bytes 4-5),
    // AlterClientQuotas (41 at bytes 5-6, different fields after),
    // or OffsetDelete (error before throttle).
    let resp = vec![TransactionState::error(
        "tx-1",
        crate::error::NOT_COORDINATOR,
    )];
    let mut buf = BytesMut::new();
    encode_describe_transactions_response(&mut buf, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_COORDINATOR,
        "v0 has no top-level error; bytes 4-5 are compact states len + high byte, not 16"
    );
    let b6 = buf.get(6).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b5, b6]),
        crate::error::NOT_COORDINATOR,
        "v0 16 is the first result ErrorCode after throttle and compact states len"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_transactions_response(&mut cur).unwrap().0,
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeTransactions v0 NOT_COORDINATOR must be leftover-empty"
    );
}

#[test]
fn list_transactions_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 ListTransactionsResponse.json ThrottleTimeMs is
    // versions 0+ (INT32 on spoken v0–v1; first field). Official
    // Java ListTransactionsRequest.getErrorResponse /
    // ListTransactionsResponse.throttleTimeMs set / read it.
    // Encode writes ListTransactionsResponse.throttle_time_ms
    // (JSON default 0; ListTransactionsResponse::new fills 0).
    // Empty-TransactionStates v0 == v1 (both flexible; same
    // response fields). Top-level ErrorCode is at bytes 4–5. This
    // crate speaks 0–1. This is not DescribeTransactions
    // ThrottleTimeMs.
    let zero = ListTransactionsResponse::new(0, Vec::new(), Vec::new());
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    let mut v0 = BytesMut::new();
    for version in [0, 1] {
        let mut buf = BytesMut::new();
        encode_list_transactions_response(&mut buf, version, &with).unwrap();
        let mut cur = buf.as_ref();
        let got = decode_list_transactions_response(&mut cur, version).unwrap();
        assert_eq!(got, with);
        assert_eq!(got.throttle_time_ms, 3_600_000);
        assert_eq!(got.throttle_time_ms(), 3_600_000);
        assert!(
            cur.is_empty(),
            "ListTransactions v{version} ThrottleTimeMs leftover-empty"
        );
        if version == 0 {
            v0.extend_from_slice(&buf);
        }
    }

    let mut v1 = BytesMut::new();
    encode_list_transactions_response(&mut v1, 1, &with).unwrap();
    assert_eq!(
        &v0[..],
        &v1[..],
        "empty-TransactionStates v0 and v1 bodies match (both flexible; same fields)"
    );
    let mut zero_v0 = BytesMut::new();
    encode_list_transactions_response(&mut zero_v0, 0, &zero).unwrap();
    assert_ne!(
        &v0[..],
        &zero_v0[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "ListTransactionsResponse::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn list_transactions_response_error_counts_matches_java() {
    // Java ListTransactionsResponse.errorCounts:
    // updateErrorCounts(map, Errors.forCode(data.errorCode())),
    // including NONE. Official Java ListTransactionsResponse.errorCounts.
    // Java ListTransactionsResponse has no error() helper. Unknown
    // state filters and listings are not counted. This is not
    // DescribeTransactions errorCounts / AllocateProducerIds
    // errorCounts.
    assert_eq!(
        ListTransactionsResponse::new(0, Vec::new(), Vec::new()).error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    let listing = TransactionListing {
        transactional_id: "tx".into(),
        producer_id: 1001,
        transaction_state: "Ongoing".into(),
    };
    assert_eq!(
        ListTransactionsResponse::new(
            crate::error::NOT_COORDINATOR,
            vec!["Nope".into()],
            vec![listing.clone()],
        )
        .error_counts(),
        HashMap::from([(crate::error::NOT_COORDINATOR, 1)])
    );
    for version in 0..=1_i16 {
        let mut resp = BytesMut::new();
        encode_list_transactions_response(
            &mut resp,
            version,
            &ListTransactionsResponse::new(
                crate::error::NOT_COORDINATOR,
                vec!["Nope".into()],
                vec![listing.clone()],
            ),
        )
        .unwrap();
        let mut cur = &resp[..];
        let decoded = decode_list_transactions_response(&mut cur, version).unwrap();
        assert_eq!(
            decoded.error_counts(),
            HashMap::from([(crate::error::NOT_COORDINATOR, 1)]),
            "ListTransactions v{version} errorCounts must count the decoded code"
        );
        assert!(
            cur.is_empty(),
            "ListTransactions v{version} errorCounts leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
}

#[test]
fn list_transactions_request_error_response_matches_java() {
    // Java 4.0 ListTransactionsRequest.getErrorResponse:
    // Errors.forException then setErrorCode / setThrottleTimeMs.
    // UnknownStateFilters and TransactionStates stay empty. Request
    // StateFilters / ProducerIdFilters / DurationFilter are not
    // copied. Official Java ListTransactionsRequest.getErrorResponse.
    // Official Java sets throttleTimeMs from the argument;
    // ListTransactionsResponse::new fills 0. Java has no error()
    // helper. This crate speaks 0-1. Empty-TransactionStates v0 ==
    // v1 (both flexible; same response fields). Top-level ErrorCode
    // is at bytes 4-5. This is not errorCounts / DescribeCluster
    // getErrorResponse / UnregisterBroker getErrorResponse.
    assert_eq!(
        ListTransactionsRequest::error_response(0),
        ListTransactionsResponse::new(0, Vec::new(), Vec::new())
    );
    let err = ListTransactionsRequest::error_response(crate::error::INVALID_REQUEST);
    assert_eq!(
        err,
        ListTransactionsResponse::new(crate::error::INVALID_REQUEST, Vec::new(), Vec::new())
    );
    assert!(
        err.unknown_state_filters.is_empty(),
        "getErrorResponse must not invent UnknownStateFilters"
    );
    assert!(
        err.transaction_states.is_empty(),
        "getErrorResponse must not invent TransactionStates"
    );
    assert_eq!(
        err.throttle_time_ms, 0,
        "ListTransactionsResponse::new still fills ThrottleTimeMs 0"
    );
    let mut v0 = BytesMut::new();
    for version in 0..=1_i16 {
        let mut buf = BytesMut::new();
        encode_list_transactions_response(&mut buf, version, &err).unwrap();
        assert_eq!(
            &buf[4..6],
            crate::error::INVALID_REQUEST.to_be_bytes(),
            "ListTransactions v{version} ErrorCode is at bytes 4-5"
        );
        let mut cur = buf.as_ref();
        let decoded = decode_list_transactions_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert!(
            cur.is_empty(),
            "ListTransactions v{version} getErrorResponse leftover-empty; leftover {} bytes",
            cur.len()
        );
        if version == 0 {
            v0.extend_from_slice(&buf);
        }
    }
    let mut v1 = BytesMut::new();
    encode_list_transactions_response(&mut v1, 1, &err).unwrap();
    assert_eq!(
        &v0[..],
        &v1[..],
        "empty-TransactionStates v0 and v1 bodies match (both flexible; same fields)"
    );
    let mut with = err.clone();
    with.throttle_time_ms = 3_600_000;
    let mut with_buf = BytesMut::new();
    encode_list_transactions_response(&mut with_buf, 0, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_list_transactions_response(&mut zero_buf, 0, &err).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_list_transactions_response(&mut conv, 0, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero_buf[..],
        "error_response still fills ThrottleTimeMs 0"
    );
}

#[test]
fn list_transactions_request_build_matches_java() {
    // Java 4.0 ListTransactionsRequest.Builder.build: a non-negative
    // DurationFilter on v0 is UnsupportedVersionException (Java
    // durationFilter() >= 0). -1 is allowed on v0. Official Java
    // ListTransactionsRequest.Builder.build. Encode still writes
    // independently after this helper. This crate speaks 0-1. This
    // is not getErrorResponse / errorCounts.
    ListTransactionsRequest::build(0, -1).unwrap();
    ListTransactionsRequest::build(0, -2).unwrap();
    ListTransactionsRequest::build(1, 0).unwrap();
    ListTransactionsRequest::build(1, 5_000).unwrap();
    ListTransactionsRequest::build(1, -1).unwrap();
    let zero = ListTransactionsRequest::build(0, 0).unwrap_err();
    assert!(
        matches!(zero, Error::Unsupported(_)),
        "DurationFilter 0 on v0 is Java UnsupportedVersionException, got {zero}"
    );
    assert!(
        zero.to_string()
            .contains("Duration filter can be set only when using API version 1 or higher."),
        "got {zero}"
    );
    let positive = ListTransactionsRequest::build(0, 5_000).unwrap_err();
    assert!(
        matches!(positive, Error::Unsupported(_)),
        "DurationFilter on v0 is Java UnsupportedVersionException, got {positive}"
    );
    leftover_list_transactions_build(0, &[], &[], -1);
    leftover_list_transactions_build(0, &["Ongoing".to_string()], &[1001], -1);
    leftover_list_transactions_build(1, &[], &[], 0);
    leftover_list_transactions_build(1, &["Ongoing".to_string()], &[1001], 5_000);
}

#[test]
fn list_transactions_request_round_trips() {
    let states = vec!["Ongoing".to_string(), "PrepareCommit".to_string()];
    let producers = vec![7_i64, 8];
    for version in [0_i16, 1, 2] {
        let duration = if version == 0 { -1 } else { 1_000 };
        let pattern = if version >= 2 { Some("tx-.*") } else { None };
        let mut buf = BytesMut::new();
        encode_list_transactions_request_with_pattern(
            &mut buf, version, &states, &producers, duration, pattern,
        )
        .unwrap();
        let mut cur = &buf[..];
        let decoded = decode_list_transactions_request_data(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded.state_filters, states);
        assert_eq!(decoded.producer_id_filters, producers);
        assert_eq!(decoded.duration_ms, duration);
        assert_eq!(decoded.transactional_id_pattern.as_deref(), pattern);
    }
}

#[test]
fn list_transactions_response_round_trips() {
    let response = ListTransactionsResponse {
        throttle_time_ms: 12,
        error_code: 0,
        unknown_state_filters: vec!["Nope".into()],
        transaction_states: vec![TransactionListing {
            transactional_id: "tx-a".into(),
            producer_id: 7,
            transaction_state: "Ongoing".into(),
        }],
    };
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        encode_list_transactions_response(&mut buf, version, &response).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_list_transactions_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, response);
    }
}

#[test]
fn list_transactions_v0_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes the
    // request; broker encodes the response). Apache Kafka 4.0 JSON
    // api 66 validVersions 0-1, flexibleVersions 0+. kafka-protocol
    // 0.18.0 advertised 0-2 (TransactionalIdPattern); this crate
    // speaks 0–1. v0 has no DurationFilter.
    // Not copied from DescribeTransactions (no top-level error;
    // 16 at bytes 5-6) or AllocateProducerIds (different fields
    // after the top-level INT16).
    const REQ: &[u8] = &[
        0x02, 0x08, 0x4f, 0x6e, 0x67, 0x6f, 0x69, 0x6e, 0x67, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x03, 0xe9, 0x00,
    ];
    const RESP_16: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x01, 0x01, 0x00];
    let states = vec!["Ongoing".to_string()];
    let pids = vec![1001_i64];
    let mut buf = BytesMut::new();
    encode_list_transactions_request(&mut buf, 0, &states, &pids, -1).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = ListTransactionsResponse::new(crate::error::NOT_COORDINATOR, Vec::new(), Vec::new());
    buf.clear();
    encode_list_transactions_response(&mut buf, 0, &resp).unwrap();
    assert_eq!(&buf[..], RESP_16);
}

#[test]
fn list_transactions_v0_roundtrip_is_leftover_empty() {
    let states = vec!["Ongoing".to_string(), "PrepareCommit".to_string()];
    let pids = vec![1001_i64, 1002];
    let mut buf = BytesMut::new();
    encode_list_transactions_request(&mut buf, 0, &states, &pids, -1).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_list_transactions_request(&mut cur, 0).unwrap(),
        (states, pids, -1)
    );
    assert!(
        !cur.has_remaining(),
        "ListTransactions v0 request must be leftover-empty"
    );

    let resp = ListTransactionsResponse::new(
        0,
        vec!["UnknownState".into()],
        vec![TransactionListing {
            transactional_id: "tx-1".into(),
            producer_id: 1001,
            transaction_state: "Ongoing".into(),
        }],
    );
    buf.clear();
    encode_list_transactions_response(&mut buf, 0, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_list_transactions_response(&mut cur, 0).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "ListTransactions v0 response must be leftover-empty"
    );
}

#[test]
fn list_transactions_v1_duration_filter_is_i64_before_tags() {
    // v0 compact body plus DurationFilter INT64 (KIP-994) before
    // tagged fields. duration -1 is Java's no-filter default.
    const V0: &[u8] = &[
        0x02, 0x08, 0x4f, 0x6e, 0x67, 0x6f, 0x69, 0x6e, 0x67, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x03, 0xe9, 0x00,
    ];
    const V1: &[u8] = &[
        0x02, 0x08, 0x4f, 0x6e, 0x67, 0x6f, 0x69, 0x6e, 0x67, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x03, 0xe9, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00,
    ];
    let states = vec!["Ongoing".to_string()];
    let pids = vec![1001_i64];
    let mut v0 = BytesMut::new();
    encode_list_transactions_request(&mut v0, 0, &states, &pids, -1).unwrap();
    assert_eq!(&v0[..], V0);
    let mut v1 = BytesMut::new();
    encode_list_transactions_request(&mut v1, 1, &states, &pids, -1).unwrap();
    assert_eq!(&v1[..], V1);
    assert_ne!(
        &v0[..],
        &v1[..],
        "ListTransactions v1 must send DurationFilter"
    );
    let mut cur = &v1[..];
    assert_eq!(
        decode_list_transactions_request(&mut cur, 1).unwrap(),
        (states.clone(), pids.clone(), -1)
    );
    assert!(
        !cur.has_remaining(),
        "ListTransactions v1 request must be leftover-empty"
    );
    assert!(
        encode_list_transactions_request(&mut BytesMut::new(), 3, &states, &pids, -1).is_err(),
        "ListTransactions versions above2 are not spoken"
    );
    let err =
        encode_list_transactions_request(&mut BytesMut::new(), 0, &states, &pids, 0).unwrap_err();
    assert!(
        matches!(err, Error::Unsupported(_)),
        "DurationFilter 0 on v0 is Java UnsupportedVersionException, got {err}"
    );
    assert!(
        err.to_string()
            .contains("Duration filter can be set only when using API version 1 or higher."),
        "got {err}"
    );
    let err = encode_list_transactions_request(&mut BytesMut::new(), 0, &states, &pids, 5000)
        .unwrap_err();
    assert!(
        matches!(err, Error::Unsupported(_)),
        "DurationFilter on v0 is Java UnsupportedVersionException, got {err}"
    );
    encode_list_transactions_request(&mut BytesMut::new(), 1, &states, &pids, 0).unwrap();

    let resp = ListTransactionsResponse::new(crate::error::NOT_COORDINATOR, Vec::new(), Vec::new());
    let mut r0 = BytesMut::new();
    encode_list_transactions_response(&mut r0, 0, &resp).unwrap();
    let mut r1 = BytesMut::new();
    encode_list_transactions_response(&mut r1, 1, &resp).unwrap();
    assert_eq!(&r0[..], &r1[..], "v1 response layout matches v0");
    let mut cur = &r1[..];
    assert_eq!(
        decode_list_transactions_response(&mut cur, 1).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "ListTransactions v1 response must be leftover-empty"
    );
    assert!(
        encode_list_transactions_response(&mut BytesMut::new(), 3, &resp).is_err(),
        "ListTransactions versions above2 are not spoken"
    );
}

#[test]
fn list_transactions_v1_roundtrip_is_leftover_empty() {
    let states = vec!["Ongoing".to_string(), "PrepareCommit".to_string()];
    let pids = vec![1001_i64, 1002];
    let mut buf = BytesMut::new();
    encode_list_transactions_request(&mut buf, 1, &states, &pids, 5000).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_list_transactions_request(&mut cur, 1).unwrap(),
        (states, pids, 5000)
    );
    assert!(
        !cur.has_remaining(),
        "ListTransactions v1 request must be leftover-empty"
    );

    let resp = ListTransactionsResponse::new(
        0,
        vec!["UnknownState".into()],
        vec![TransactionListing {
            transactional_id: "tx-1".into(),
            producer_id: 1001,
            transaction_state: "Ongoing".into(),
        }],
    );
    buf.clear();
    encode_list_transactions_response(&mut buf, 1, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_list_transactions_response(&mut cur, 1).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "ListTransactions v1 response must be leftover-empty"
    );
}

#[test]
fn list_transactions_not_coordinator_is_at_bytes_4_5() {
    // Official v0–v1 body: throttle INT32, then top-level ErrorCode
    // INT16. Measured from Apache ListTransactionsResponse.json
    // and an independent kafka-protocol 0.18.0 broker encode.
    // Not copied from DescribeTransactions (16 at bytes 5-6, first
    // result after compact TransactionStates length).
    let resp = ListTransactionsResponse::new(crate::error::NOT_COORDINATOR, Vec::new(), Vec::new());
    let mut buf = BytesMut::new();
    encode_list_transactions_response(&mut buf, 0, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_COORDINATOR,
        "v0 throttle then top-level error must be 16 at bytes 4-5"
    );
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5, b6]),
        crate::error::NOT_COORDINATOR,
        "v0 16 is not a first-result ErrorCode at bytes 5-6"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_list_transactions_response(&mut cur, 0).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "ListTransactions v0 NOT_COORDINATOR must be leftover-empty"
    );
    buf.clear();
    encode_list_transactions_response(&mut buf, 1, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_list_transactions_response(&mut cur, 1).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "ListTransactions v1 NOT_COORDINATOR must be leftover-empty"
    );
}
