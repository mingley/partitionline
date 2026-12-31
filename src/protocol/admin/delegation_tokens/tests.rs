use super::*;
use std::collections::HashMap;

#[test]
fn create_delegation_token_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 CreateDelegationTokenResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on spoken v1–v3; last field after Hmac).
    // Kafka 4.0 removed v0. Official Java
    // CreateDelegationTokenRequest.getErrorResponse /
    // CreateDelegationTokenResponse.throttleTimeMs set / read it.
    // Encode writes CreateDelegationTokenResponse.throttle_time_ms
    // (JSON default 0; CreateDelegationTokenResponse::new fills 0).
    // KIP-219 only changes shouldClientThrottle (v1+). ErrorCode is
    // first (bytes 0–1). Empty-token v1 != v2 (classic vs
    // compact+tagged); v2 != v3 (requester strings). This crate
    // speaks 1–3. This is not DescribeLogDirs ThrottleTimeMs.
    let zero = CreateDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "",
        "",
        "",
        "",
        0,
        0,
        0,
        "",
        vec![],
    );
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    for version in [1, 2, 3] {
        let mut buf = BytesMut::new();
        encode_create_delegation_token_response(&mut buf, version, &with).unwrap();
        let mut cur = buf.as_ref();
        let got = decode_create_delegation_token_response(&mut cur, version).unwrap();
        assert_eq!(got, with);
        assert_eq!(got.throttle_time_ms, 3_600_000);
        assert_eq!(got.throttle_time_ms(), 3_600_000);
        assert!(
            cur.is_empty(),
            "CreateDelegationToken v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with_v1 = BytesMut::new();
    encode_create_delegation_token_response(&mut with_v1, 1, &with).unwrap();
    let mut zero_v1 = BytesMut::new();
    encode_create_delegation_token_response(&mut zero_v1, 1, &zero).unwrap();
    assert_ne!(
        &with_v1[..],
        &zero_v1[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut with_v2 = BytesMut::new();
    encode_create_delegation_token_response(&mut with_v2, 2, &with).unwrap();
    assert_ne!(
        &with_v1[..],
        &with_v2[..],
        "v2 adds compact arrays/strings plus tagged fields"
    );
    let mut with_v3 = BytesMut::new();
    encode_create_delegation_token_response(&mut with_v3, 3, &with).unwrap();
    assert_ne!(
        &with_v2[..],
        &with_v3[..],
        "v3 adds TokenRequester principal strings"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "CreateDelegationTokenResponse::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn create_delegation_token_response_error_counts_matches_java() {
    // Java CreateDelegationTokenResponse.errorCounts:
    // errorCounts(error()), including NONE
    // (AbstractResponse.errorCounts is Collections.singletonMap).
    // Official Java CreateDelegationTokenResponse.errorCounts.
    // Java error() is Errors.forCode only (identity on i16; not
    // mapped). Crate error() stays getErrorResponse. Token fields
    // are not counted. This is not RenewDelegationToken
    // errorCounts / ExpireDelegationToken errorCounts /
    // DescribeDelegationToken errorCounts /
    // CreateDelegationTokenResponse.error.
    let none = CreateDelegationTokenResponse::new(
        0,
        "User",
        "alice",
        "User",
        "bob",
        1,
        2,
        3,
        "tid",
        vec![0xab, 0xcd],
    );
    assert_eq!(
        none.error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    let full = CreateDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_AUTHORIZATION_FAILED,
        "User",
        "alice",
        "User",
        "bob",
        1,
        2,
        3,
        "tid",
        vec![0xab, 0xcd],
    );
    assert_eq!(
        full.error_counts(),
        HashMap::from([(crate::error::DELEGATION_TOKEN_AUTHORIZATION_FAILED, 1)])
    );
    for version in 1..=3_i16 {
        let mut resp = BytesMut::new();
        encode_create_delegation_token_response(&mut resp, version, &full).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_create_delegation_token_response(&mut cur, version).unwrap();
        assert_eq!(
            decoded.error_counts(),
            HashMap::from([(crate::error::DELEGATION_TOKEN_AUTHORIZATION_FAILED, 1)]),
            "CreateDelegationToken v{version} errorCounts must count the decoded code"
        );
        assert!(
            cur.is_empty(),
            "CreateDelegationToken v{version} errorCounts leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
}

#[test]
fn create_delegation_token_response_has_error_matches_java() {
    // Java 4.0 CreateDelegationTokenResponse.hasError is
    // error() != Errors.NONE. Official Java
    // CreateDelegationTokenResponse.hasError. Java error() is
    // Errors.forCode only (identity on i16; not mapped). Crate
    // error() stays getErrorResponse. This crate speaks 1-3. This
    // is not errorCounts / prepareResponse / getErrorResponse /
    // DescribeDelegationToken hasError / RenewDelegationToken
    // hasError / ExpireDelegationToken hasError.
    let none = CreateDelegationTokenResponse::new(
        0,
        "User",
        "alice",
        "User",
        "bob",
        1,
        2,
        3,
        "tid",
        vec![0xab, 0xcd],
    );
    assert!(!none.has_error(), "NONE is not hasError");
    let full = CreateDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_NOT_FOUND,
        "User",
        "alice",
        "User",
        "bob",
        1,
        2,
        3,
        "tid",
        vec![0xab, 0xcd],
    );
    assert!(full.has_error());
    for version in 1..=3_i16 {
        let mut resp = BytesMut::new();
        encode_create_delegation_token_response(&mut resp, version, &full).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_create_delegation_token_response(&mut cur, version).unwrap();
        assert!(
            decoded.has_error(),
            "CreateDelegationToken v{version} hasError must follow the decoded ErrorCode"
        );
        assert!(
            cur.is_empty(),
            "CreateDelegationToken v{version} hasError leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
    let mut none_buf = BytesMut::new();
    encode_create_delegation_token_response(&mut none_buf, 1, &none).unwrap();
    let mut err_buf = BytesMut::new();
    encode_create_delegation_token_response(&mut err_buf, 1, &full).unwrap();
    assert_ne!(
        &none_buf[..],
        &err_buf[..],
        "v1 ErrorCode is not always NONE"
    );
}

#[test]
fn create_delegation_token_request_round_trips() {
    let request = CreateDelegationTokenRequest {
        owner_principal_type: Some("User".into()),
        owner_principal_name: Some("bob".into()),
        renewers: vec![CreatableRenewer {
            principal_type: "User".into(),
            principal_name: "alice".into(),
        }],
        max_lifetime_ms: 1_000,
    };
    for version in [1_i16, 2, 3] {
        let mut buf = BytesMut::new();
        encode_create_delegation_token_request(&mut buf, version, &request).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_create_delegation_token_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded.renewers, request.renewers);
        assert_eq!(decoded.max_lifetime_ms, 1_000);
        if version >= 3 {
            assert_eq!(decoded, request);
        }
    }
}

#[test]
fn create_delegation_token_response_round_trips() {
    let response = CreateDelegationTokenResponse {
        error_code: 0,
        principal_type: "User".into(),
        principal_name: "alice".into(),
        token_requester_principal_type: "User".into(),
        token_requester_principal_name: "bob".into(),
        issue_timestamp_ms: 1,
        expiry_timestamp_ms: 2,
        max_timestamp_ms: 3,
        token_id: "token".into(),
        hmac: vec![1, 2, 3, 4],
        throttle_time_ms: 12,
    };
    for version in [1_i16, 3] {
        let mut buf = BytesMut::new();
        encode_create_delegation_token_response(&mut buf, version, &response).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_create_delegation_token_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded.token_id, "token");
        assert_eq!(decoded.hmac, response.hmac);
        if version >= 3 {
            assert_eq!(decoded, response);
        }
    }
}

#[test]
fn create_delegation_token_v3_matches_kafka_protocol_0_18() {
    assert!(!CreateDelegationTokenResponse::should_client_throttle(0));
    assert!(CreateDelegationTokenResponse::should_client_throttle(1));
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 38
    // listeners broker + controller. This crate speaks 1–3.
    // v3 fixtures below. Not copied from DescribeLogDirs /
    // AssignReplicasToDirs / PushTelemetry /
    // GetTelemetrySubscriptions / ListConfigResources / ListGroups
    // (top-level ErrorCode at bytes 4-5),
    // DescribeTopicPartitions / ShareGroupDescribe / DescribeGroups
    // (first-topic / first-group ErrorCode at bytes 5-6),
    // DeleteGroups (after GroupId at bytes 7-8),
    // DescribeShareGroupOffsets (first-group after GroupId and
    // Topics at bytes 8-9), AlterReplicaLogDirs / DescribeProducers
    // (first-partition ErrorCode at bytes 12-13), or
    // DescribeTopicPartitions first-partition (bytes 27-28).
    // kafka-protocol Default owner is Some(""); null owner is 0x00.
    const REQ_DEFAULT: &[u8] = &[
        0x01, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    const REQ_NULL: &[u8] = &[
        0x00, 0x00, 0x01, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00,
    ];
    const REQ_ONE: &[u8] = &[
        0x00, 0x00, 0x02, 0x05, 0x55, 0x73, 0x65, 0x72, 0x02, 0x72, 0x00, 0xff, 0xff, 0xff, 0xff,
        0xff, 0xff, 0xff, 0xff, 0x00,
    ];
    // DELEGATION_TOKEN_REQUEST_NOT_ALLOWED (64). Leftover-empty
    // body is 37 bytes. Top-level ErrorCode is at bytes 0-1.
    const RESP_64: &[u8] = &[
        0x00, 0x40, 0x01, 0x01, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    const RESP_OK: &[u8] = &[
        0x00, 0x00, 0x01, 0x01, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let req_default =
        CreateDelegationTokenRequest::new(Some(String::new()), Some(String::new()), vec![], 0);
    let mut buf = BytesMut::new();
    encode_create_delegation_token_request(&mut buf, 3, &req_default).unwrap();
    assert_eq!(&buf[..], REQ_DEFAULT);
    buf.clear();
    encode_create_delegation_token_request(
        &mut buf,
        3,
        &CreateDelegationTokenRequest::new(None, None, vec![], -1),
    )
    .unwrap();
    assert_eq!(&buf[..], REQ_NULL);
    buf.clear();
    encode_create_delegation_token_request(
        &mut buf,
        3,
        &CreateDelegationTokenRequest::new(
            None,
            None,
            vec![CreatableRenewer::new("User", "r")],
            -1,
        ),
    )
    .unwrap();
    assert_eq!(&buf[..], REQ_ONE);
    let resp = CreateDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "",
        "",
        "",
        "",
        0,
        0,
        0,
        "",
        vec![],
    );
    buf.clear();
    encode_create_delegation_token_response(&mut buf, 3, &resp).unwrap();
    assert_eq!(&buf[..], RESP_64);
    buf.clear();
    encode_create_delegation_token_response(
        &mut buf,
        3,
        &CreateDelegationTokenResponse::new(0, "", "", "", "", 0, 0, 0, "", vec![]),
    )
    .unwrap();
    assert_eq!(&buf[..], RESP_OK);
}

#[test]
fn create_delegation_token_v3_roundtrip_is_leftover_empty() {
    let req = CreateDelegationTokenRequest::new(
        Some("User".into()),
        Some("alice".into()),
        vec![CreatableRenewer::new("User", "r")],
        -1,
    );
    let mut buf = BytesMut::new();
    encode_create_delegation_token_request(&mut buf, 3, &req).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_create_delegation_token_request(&mut cur, 3).unwrap(),
        req
    );
    assert!(
        !cur.has_remaining(),
        "CreateDelegationToken v3 request must be leftover-empty"
    );

    let resp =
        CreateDelegationTokenResponse::new(0, "User", "u", "User", "u", 0, 0, 0, "tid", vec![0xaa]);
    buf.clear();
    encode_create_delegation_token_response(&mut buf, 3, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_create_delegation_token_response(&mut cur, 3).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "CreateDelegationToken v3 response must be leftover-empty"
    );

    let err =
        CreateDelegationTokenResponse::error(3, crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED);
    assert_eq!(err.principal_type(), CreatableRenewer::USER_TYPE);
    assert_eq!(err.principal_name(), "ANONYMOUS");
    assert_eq!(
        err.token_requester_principal_type(),
        CreatableRenewer::USER_TYPE
    );
    assert_eq!(err.token_requester_principal_name(), "ANONYMOUS");
    assert_eq!(err.issue_timestamp(), -1);
    assert_eq!(err.expiry_timestamp(), -1);
    assert_eq!(err.max_timestamp(), -1);
    assert_eq!(err.token_id(), "");
    assert!(err.hmac().is_empty());
    assert_eq!(
        err.error_code(),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED
    );
    buf.clear();
    encode_create_delegation_token_response(&mut buf, 3, &err).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_create_delegation_token_response(&mut cur, 3).unwrap(),
        err
    );
    assert!(
        !cur.has_remaining(),
        "CreateDelegationToken v3 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );

    let owner = CreatableRenewer::new("User", "alice");
    let requester = CreatableRenewer::new("User", "bob");
    let prepared = CreateDelegationTokenResponse::prepare_response(
        3,
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        &owner,
        &requester,
    );
    assert_eq!(prepared.principal_name(), "alice");
    assert_eq!(prepared.token_requester_principal_name(), "bob");
    assert_eq!(
        prepared.error_code(),
        crate::error::CLUSTER_AUTHORIZATION_FAILED
    );
    buf.clear();
    encode_create_delegation_token_response(&mut buf, 3, &prepared).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_create_delegation_token_response(&mut cur, 3).unwrap(),
        prepared
    );
    assert!(
        !cur.has_remaining(),
        "CreateDelegationToken v3 prepareResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );

    buf.clear();
    encode_create_delegation_token_request(
        &mut buf,
        3,
        &CreateDelegationTokenRequest::new(None, None, vec![], -1),
    )
    .unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_create_delegation_token_request(&mut cur, 3).unwrap(),
        CreateDelegationTokenRequest::new(None, None, vec![], -1)
    );
    assert!(
        !cur.has_remaining(),
        "CreateDelegationToken v3 null-owner request must be leftover-empty"
    );
}

#[test]
fn create_delegation_token_top_level_error_code_is_at_bytes_0_1() {
    // Official v3 body: top-level ErrorCode INT16 first, then
    // compact principals, timestamps, compact TokenId, compact
    // Hmac, ThrottleTimeMs INT32 last. Measured independently
    // from Apache CreateDelegationTokenResponse.json and a
    // kafka-protocol 0.18.0 broker encode (`features =
    // ["broker"]`) on leftover-empty fixture throttle 0, empty
    // principals / token / hmac, error
    // DELEGATION_TOKEN_REQUEST_NOT_ALLOWED (64). Do not assume
    // bytes 4-5 from DescribeLogDirs / AssignReplicasToDirs /
    // PushTelemetry / GetTelemetrySubscriptions /
    // ListConfigResources / ListGroups, bytes 5-6 from
    // DescribeTopicPartitions / ShareGroupDescribe /
    // DescribeGroups / ConsumerGroupDescribe, bytes 7-8 from
    // DeleteGroups after GroupId, bytes 8-9 from
    // DescribeShareGroupOffsets first-group, bytes 12-13 from
    // AlterReplicaLogDirs / DescribeProducers first-partition,
    // bytes 27-28 from DescribeTopicPartitions first-partition, or
    // bytes 45-46 from AssignReplicasToDirs first-partition.
    // Official JSON lists no errorCodes; official handler writes
    // DELEGATION_TOKEN_REQUEST_NOT_ALLOWED (64) onto the
    // top-level field when allowTokenRequests fails.
    let empty = CreateDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "",
        "",
        "",
        "",
        0,
        0,
        0,
        "",
        vec![],
    );
    let mut buf = BytesMut::new();
    encode_create_delegation_token_response(&mut buf, 3, &empty).unwrap();
    assert_eq!(
        buf.len(),
        37,
        "v3 leftover-empty empty-token body is top-level INT16 + empty principals + timestamps + empty token/hmac + throttle + tagged"
    );
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v3 top-level ErrorCode must be the INT16 at bytes 0-1"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v3 ErrorCode is not after throttle at bytes 4-5"
    );
    let b5b = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5b, b6]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v3 ErrorCode is not a first-renewer / first-topic field at bytes 5-6"
    );
    let b7 = buf.get(7).copied().unwrap();
    let b8 = buf.get(8).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b7, b8]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v3 ErrorCode is not at DeleteGroups / first-directory bytes 7-8"
    );
    let b8b = buf.get(8).copied().unwrap();
    let b9 = buf.get(9).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b8b, b9]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v3 ErrorCode is not at DescribeShareGroupOffsets first-group bytes 8-9"
    );
    let b12 = buf.get(12).copied().unwrap();
    let b13 = buf.get(13).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b12, b13]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v3 ErrorCode is not a first-partition field at bytes 12-13"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 0, "i16=64 must hit only at byte 0");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "i16=64 hits only at byte 0");
    let mut cur = &buf[..];
    assert_eq!(
        decode_create_delegation_token_response(&mut cur, 3).unwrap(),
        empty
    );
    assert!(
        !cur.has_remaining(),
        "CreateDelegationToken v3 empty-token body must be leftover-empty"
    );

    let resp = CreateDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "User",
        "u",
        "User",
        "u",
        0,
        0,
        0,
        "tid",
        vec![0xaa],
    );
    buf.clear();
    encode_create_delegation_token_response(&mut buf, 3, &resp).unwrap();
    assert_eq!(
        buf.len(),
        51,
        "v3 one-token body is top-level INT16 + User/u principals + timestamps + tid + hmac + throttle + tagged"
    );
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v3 top-level ErrorCode stays at bytes 0-1 when token fields are present"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v3 ErrorCode is not after throttle at bytes 4-5"
    );
    assert!(
        buf.get(27).is_some(),
        "v3 one-token body reaches DescribeTopicPartitions first-partition bytes 27-28 as timestamp bytes, not ErrorCode"
    );
    let b27 = buf.get(27).copied().unwrap();
    let b28 = buf.get(28).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b27, b28]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v3 ErrorCode is not at DescribeTopicPartitions first-partition bytes 27-28"
    );
    assert!(
        buf.get(45).is_some(),
        "v3 one-token body reaches AssignReplicasToDirs first-partition bytes 45-46 as hmac/throttle, not ErrorCode"
    );
    let b45 = buf.get(45).copied().unwrap();
    let b46 = buf.get(46).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b45, b46]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v3 ErrorCode is not at AssignReplicasToDirs first-partition bytes 45-46"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 0, "i16=64 must hit only at byte 0");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "i16=64 hits only at byte 0");
    let mut cur = &buf[..];
    assert_eq!(
        decode_create_delegation_token_response(&mut cur, 3).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "CreateDelegationToken v3 one-token body must be leftover-empty"
    );
}

#[test]
fn create_delegation_token_v1_is_classic_v2_omits_owner() {
    const REQ_V1: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
    ];
    const REQ_V1_ONE: &[u8] = &[
        0x00, 0x00, 0x00, 0x01, 0x00, 0x04, 0x55, 0x73, 0x65, 0x72, 0x00, 0x01, 0x72, 0xff, 0xff,
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
    ];
    const REQ_V2: &[u8] = &[0x01, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00];
    const REQ_V2_ONE: &[u8] = &[
        0x02, 0x05, 0x55, 0x73, 0x65, 0x72, 0x02, 0x72, 0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        0xff, 0xff, 0x00,
    ];
    const RESP_V1_64: &[u8] = &[
        0x00, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    const RESP_V2_64: &[u8] = &[
        0x00, 0x40, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x01,
        0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let owned =
        CreateDelegationTokenRequest::new(Some("User".into()), Some("alice".into()), vec![], -1);
    let empty = CreateDelegationTokenRequest::new(None, None, vec![], -1);
    let one =
        CreateDelegationTokenRequest::new(None, None, vec![CreatableRenewer::new("User", "r")], -1);
    let mut buf = BytesMut::new();
    encode_create_delegation_token_request(&mut buf, 1, &owned).unwrap();
    assert_eq!(&buf[..], REQ_V1, "v1 omits owner");
    assert_eq!(
        buf.len(),
        12,
        "v1 leftover-empty empty-renewers is 12 bytes"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_create_delegation_token_request(&mut cur, 1).unwrap(),
        empty,
        "v1 decode fills owner None"
    );
    assert!(!cur.has_remaining(), "v1 request leftover-empty");
    buf.clear();
    encode_create_delegation_token_request(&mut buf, 1, &empty).unwrap();
    assert_eq!(&buf[..], REQ_V1);
    buf.clear();
    encode_create_delegation_token_request(&mut buf, 1, &one).unwrap();
    assert_eq!(&buf[..], REQ_V1_ONE);
    buf.clear();
    encode_create_delegation_token_request(&mut buf, 2, &owned).unwrap();
    assert_eq!(&buf[..], REQ_V2, "v2 omits owner");
    assert_eq!(
        buf.len(),
        10,
        "v2 leftover-empty empty-renewers is 10 bytes"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_create_delegation_token_request(&mut cur, 2).unwrap(),
        empty,
        "v2 decode fills owner None"
    );
    assert!(!cur.has_remaining(), "v2 request leftover-empty");
    buf.clear();
    encode_create_delegation_token_request(&mut buf, 2, &one).unwrap();
    assert_eq!(&buf[..], REQ_V2_ONE);
    let resp = CreateDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "",
        "",
        "User",
        "u",
        0,
        0,
        0,
        "",
        vec![],
    );
    buf.clear();
    encode_create_delegation_token_response(&mut buf, 1, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V1_64, "v1 omits requester");
    assert_eq!(buf.len(), 40, "v1 leftover-empty empty-token is 40 bytes");
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v1 top-level ErrorCode is the INT16 at bytes 0-1"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 0, "v1 i16=64 must hit only at byte 0");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "v1 i16=64 hits only at byte 0");
    let mut cur = &buf[..];
    let got = decode_create_delegation_token_response(&mut cur, 1).unwrap();
    assert!(!cur.has_remaining());
    assert_eq!(
        got.token_requester_principal_type, "",
        "v1 decode fills requester empty"
    );
    assert_eq!(got.token_requester_principal_name, "");
    buf.clear();
    encode_create_delegation_token_response(&mut buf, 2, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V2_64, "v2 omits requester");
    assert_eq!(buf.len(), 35, "v2 leftover-empty empty-token is 35 bytes");
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 top-level ErrorCode is the INT16 at bytes 0-1"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 0, "v2 i16=64 must hit only at byte 0");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "v2 i16=64 hits only at byte 0");
    let mut cur = &buf[..];
    let got = decode_create_delegation_token_response(&mut cur, 2).unwrap();
    assert!(!cur.has_remaining());
    assert_eq!(
        got.token_requester_principal_type, "",
        "v2 decode fills requester empty"
    );
    assert_eq!(got.token_requester_principal_name, "");

    let err_v1 =
        CreateDelegationTokenResponse::error(1, crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED);
    assert_eq!(err_v1.principal_type(), CreatableRenewer::USER_TYPE);
    assert_eq!(err_v1.principal_name(), "ANONYMOUS");
    assert_eq!(err_v1.token_requester_principal_type(), "");
    assert_eq!(err_v1.token_requester_principal_name(), "");
    assert_eq!(err_v1.issue_timestamp(), -1);
    buf.clear();
    encode_create_delegation_token_response(&mut buf, 1, &err_v1).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_create_delegation_token_response(&mut cur, 1).unwrap(),
        err_v1
    );
    assert!(
        !cur.has_remaining(),
        "CreateDelegationToken v1 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );

    let err_v2 =
        CreateDelegationTokenResponse::error(2, crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED);
    assert_eq!(err_v2.token_requester_principal_name(), "");
    buf.clear();
    encode_create_delegation_token_response(&mut buf, 2, &err_v2).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_create_delegation_token_response(&mut cur, 2).unwrap(),
        err_v2
    );
    assert!(
        !cur.has_remaining(),
        "CreateDelegationToken v2 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );

    let owner = CreatableRenewer::new("User", "alice");
    let requester = CreatableRenewer::new("User", "bob");
    let prepared_v1 = CreateDelegationTokenResponse::prepare_response(
        1,
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        &owner,
        &requester,
    );
    assert_eq!(prepared_v1.principal_name(), "alice");
    assert_eq!(prepared_v1.token_requester_principal_name(), "");
    buf.clear();
    encode_create_delegation_token_response(&mut buf, 1, &prepared_v1).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_create_delegation_token_response(&mut cur, 1).unwrap(),
        prepared_v1
    );
    assert!(
        !cur.has_remaining(),
        "CreateDelegationToken v1 prepareResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );

    assert_eq!(crate::protocol::api_keys::pick_version(1, 3, 1, 3), Some(3));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 2, 1, 3), Some(2));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 1, 1, 3), Some(1));
    assert_ne!(REQ_V1, REQ_V2, "v2 must use compact arrays");
}

#[test]
fn create_delegation_token_does_not_speak_v0() {
    // kafka-protocol 0.18.0 VERSIONS.min = 1, VERSIONS.max = 3.
    // Kafka 4.0 validVersions is 1-3. This crate speaks 1–3.
    // Official 3.9.1 lists deprecated v0; that version is not
    // encoded. Official trunk removed v0. v4+ is not spoken.
    assert_eq!(crate::protocol::api_keys::pick_version(1, 3, 1, 3), Some(3));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 2, 1, 3), Some(2));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 1, 3), None);
    assert_eq!(crate::protocol::api_keys::pick_version(4, 4, 1, 3), None);
    let req = CreateDelegationTokenRequest::new(None, None, vec![], -1);
    let mut buf = BytesMut::new();
    let err = encode_create_delegation_token_request(&mut buf, 0, &req).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v0 is not spoken, got {err}"
    );
    buf.clear();
    let err = encode_create_delegation_token_request(&mut buf, 4, &req).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v4 is not spoken, got {err}"
    );
    buf.clear();
    encode_create_delegation_token_request(&mut buf, 3, &req).unwrap();
    assert_eq!(
        buf.len(),
        12,
        "v3 leftover-empty null-owner request has no extra field after MaxLifetimeMs"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_create_delegation_token_request(&mut cur, 3).unwrap(),
        req
    );
    assert!(
        !cur.has_remaining(),
        "v3 request must be leftover-empty; a later-version field would leave leftover"
    );
}

#[test]
fn renew_delegation_token_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 RenewDelegationTokenResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on spoken v1–v2; last field after
    // ExpiryTimestampMs). Kafka 4.0 removed v0. Official Java
    // RenewDelegationTokenRequest.getErrorResponse /
    // RenewDelegationTokenResponse.throttleTimeMs set / read it.
    // Encode writes RenewDelegationTokenResponse.throttle_time_ms
    // (JSON default 0; RenewDelegationTokenResponse::new fills 0).
    // KIP-219 only changes shouldClientThrottle (v1+). ErrorCode is
    // first (bytes 0–1). Empty-expiry v1 != v2 (classic vs
    // compact+tagged). This crate speaks 1–2. This is not
    // CreateDelegationToken ThrottleTimeMs.
    let zero =
        RenewDelegationTokenResponse::new(crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED, 0);
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    for version in [1, 2] {
        let mut buf = BytesMut::new();
        encode_renew_delegation_token_response(&mut buf, version, &with).unwrap();
        let mut cur = buf.as_ref();
        let got = decode_renew_delegation_token_response(&mut cur, version).unwrap();
        assert_eq!(got, with);
        assert_eq!(got.throttle_time_ms, 3_600_000);
        assert_eq!(got.throttle_time_ms(), 3_600_000);
        assert!(
            cur.is_empty(),
            "RenewDelegationToken v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with_v1 = BytesMut::new();
    encode_renew_delegation_token_response(&mut with_v1, 1, &with).unwrap();
    let mut zero_v1 = BytesMut::new();
    encode_renew_delegation_token_response(&mut zero_v1, 1, &zero).unwrap();
    assert_ne!(
        &with_v1[..],
        &zero_v1[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut with_v2 = BytesMut::new();
    encode_renew_delegation_token_response(&mut with_v2, 2, &with).unwrap();
    assert_ne!(&with_v1[..], &with_v2[..], "v2 adds tagged fields");
    assert_eq!(
        zero.throttle_time_ms, 0,
        "RenewDelegationTokenResponse::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn renew_delegation_token_response_error_counts_matches_java() {
    // Java RenewDelegationTokenResponse.errorCounts:
    // errorCounts(error()), including NONE
    // (AbstractResponse.errorCounts is Collections.singletonMap).
    // Official Java RenewDelegationTokenResponse.errorCounts.
    // Java error() is Errors.forCode only (identity on i16; not
    // mapped). Expiry is not counted. This is not
    // CreateDelegationToken errorCounts / ExpireDelegationToken
    // errorCounts / DescribeDelegationToken errorCounts.
    assert_eq!(
        RenewDelegationTokenResponse::new(0, 1_700_000_000_000).error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    let full = RenewDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_EXPIRED,
        1_700_000_000_000,
    );
    assert_eq!(
        full.error_counts(),
        HashMap::from([(crate::error::DELEGATION_TOKEN_EXPIRED, 1)])
    );
    for version in 1..=2_i16 {
        let mut resp = BytesMut::new();
        encode_renew_delegation_token_response(&mut resp, version, &full).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_renew_delegation_token_response(&mut cur, version).unwrap();
        assert_eq!(
            decoded.error_counts(),
            HashMap::from([(crate::error::DELEGATION_TOKEN_EXPIRED, 1)]),
            "RenewDelegationToken v{version} errorCounts must count the decoded code"
        );
        assert!(
            cur.is_empty(),
            "RenewDelegationToken v{version} errorCounts leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
}

#[test]
fn renew_delegation_token_response_has_error_matches_java() {
    // Java 4.0 RenewDelegationTokenResponse.hasError is
    // error() != Errors.NONE. Official Java
    // RenewDelegationTokenResponse.hasError. Java error() is
    // Errors.forCode only (identity on i16; not mapped). This crate
    // speaks 1-2. This is not errorCounts / getErrorResponse /
    // CreateDelegationToken hasError / ExpireDelegationToken
    // hasError / DescribeDelegationToken hasError.
    assert!(
        !RenewDelegationTokenResponse::new(0, 1_700_000_000_000).has_error(),
        "NONE is not hasError"
    );
    let full = RenewDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_OWNER_MISMATCH,
        1_700_000_000_000,
    );
    assert!(full.has_error());
    for version in 1..=2_i16 {
        let mut resp = BytesMut::new();
        encode_renew_delegation_token_response(&mut resp, version, &full).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_renew_delegation_token_response(&mut cur, version).unwrap();
        assert!(
            decoded.has_error(),
            "RenewDelegationToken v{version} hasError must follow the decoded ErrorCode"
        );
        assert!(
            cur.is_empty(),
            "RenewDelegationToken v{version} hasError leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
    let mut none_buf = BytesMut::new();
    encode_renew_delegation_token_response(
        &mut none_buf,
        1,
        &RenewDelegationTokenResponse::new(0, 1_700_000_000_000),
    )
    .unwrap();
    let mut err_buf = BytesMut::new();
    encode_renew_delegation_token_response(&mut err_buf, 1, &full).unwrap();
    assert_ne!(
        &none_buf[..],
        &err_buf[..],
        "v1 ErrorCode is not always NONE"
    );
}

#[test]
fn renew_delegation_token_request_error_response_matches_java() {
    // Java 4.0 RenewDelegationTokenRequest.getErrorResponse:
    // Errors.forException then setErrorCode / setThrottleTimeMs.
    // ExpiryTimestampMs stays the JSON default (0). Request HMAC /
    // RenewPeriodMs are not copied. Official Java
    // RenewDelegationTokenRequest.getErrorResponse. Official Java
    // sets throttleTimeMs from the argument;
    // RenewDelegationTokenResponse::new fills 0. ErrorCode is first
    // (bytes 0-1); throttle is last. Java error() is Errors.forCode
    // only (identity on i16; not mapped). This crate speaks 1-2.
    // This is not errorCounts / CreateDelegationToken
    // getErrorResponse / DescribeLogDirs getErrorResponse /
    // ExpireDelegationToken getErrorResponse.
    let req = RenewDelegationTokenRequest::new(vec![0xaa], 3_600_000);
    assert!(
        !req.hmac().is_empty(),
        "fixture request must have HMAC so we can prove it is not copied"
    );
    assert_eq!(
        RenewDelegationTokenRequest::error_response(0),
        RenewDelegationTokenResponse::new(0, 0)
    );
    let err = RenewDelegationTokenRequest::error_response(
        crate::error::DELEGATION_TOKEN_AUTHORIZATION_FAILED,
    );
    assert_eq!(
        err,
        RenewDelegationTokenResponse::new(crate::error::DELEGATION_TOKEN_AUTHORIZATION_FAILED, 0)
    );
    assert_eq!(
        err.expiry_timestamp_ms, 0,
        "getErrorResponse must not invent ExpiryTimestampMs"
    );
    assert_eq!(
        err.throttle_time_ms, 0,
        "RenewDelegationTokenResponse::new still fills ThrottleTimeMs 0"
    );
    let mut v1_buf = BytesMut::new();
    encode_renew_delegation_token_response(&mut v1_buf, 1, &err).unwrap();
    let mut v2_buf = BytesMut::new();
    encode_renew_delegation_token_response(&mut v2_buf, 2, &err).unwrap();
    assert_ne!(&v1_buf[..], &v2_buf[..], "v2 adds tagged fields");
    for version in 1..=2_i16 {
        let mut resp = BytesMut::new();
        encode_renew_delegation_token_response(&mut resp, version, &err).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_renew_delegation_token_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert!(
            cur.is_empty(),
            "RenewDelegationToken v{version} getErrorResponse leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
    let mut with = err.clone();
    with.throttle_time_ms = 3_600_000;
    let mut with_buf = BytesMut::new();
    encode_renew_delegation_token_response(&mut with_buf, 1, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_renew_delegation_token_response(&mut zero_buf, 1, &err).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_renew_delegation_token_response(&mut conv, 1, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero_buf[..],
        "error_response still fills ThrottleTimeMs 0"
    );
}

#[test]
fn renew_delegation_token_round_trips() {
    let request = RenewDelegationTokenRequest {
        hmac: vec![1, 2, 3, 4, 5],
        renew_period_ms: 1_000,
    };
    let response = RenewDelegationTokenResponse {
        error_code: 0,
        expiry_timestamp_ms: 9,
        throttle_time_ms: 12,
    };
    for version in [1_i16, 2] {
        let mut buf = BytesMut::new();
        encode_renew_delegation_token_request(&mut buf, version, &request).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_renew_delegation_token_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, request);

        let mut out = BytesMut::new();
        encode_renew_delegation_token_response(&mut out, version, &response).unwrap();
        let mut cur = &out[..];
        let decoded = decode_renew_delegation_token_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, response);
    }
}

#[test]
fn delegation_token_borrowed_hmac_matches_owned_hmac() {
    let hmac = [9_u8, 8, 7, 6, 5, 4];
    let renew = RenewDelegationTokenRequest::new(hmac.to_vec(), -1);
    let expire = ExpireDelegationTokenRequest::new(hmac.to_vec(), -1);
    for version in 1..=2 {
        let mut expected = BytesMut::new();
        encode_renew_delegation_token_request(&mut expected, version, &renew).unwrap();
        let mut got = BytesMut::new();
        encode_renew_delegation_token_hmac(&mut got, version, &hmac, -1).unwrap();
        assert_eq!(got.as_ref(), expected.as_ref(), "renew version {version}");

        let mut expected = BytesMut::new();
        encode_expire_delegation_token_request(&mut expected, version, &expire).unwrap();
        let mut got = BytesMut::new();
        encode_expire_delegation_token_hmac(&mut got, version, &hmac, -1).unwrap();
        assert_eq!(got.as_ref(), expected.as_ref(), "expire version {version}");
    }
}

#[test]
fn renew_delegation_token_v2_matches_kafka_protocol_0_18() {
    assert!(!RenewDelegationTokenResponse::should_client_throttle(0));
    assert!(RenewDelegationTokenResponse::should_client_throttle(1));
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 39
    // listeners broker + controller. This crate speaks 1–2.
    // Not copied from CreateDelegationToken
    // (top-level ErrorCode at bytes 0-1 on a 37-byte empty-token
    // body), DescribeLogDirs / AssignReplicasToDirs / PushTelemetry
    // / GetTelemetrySubscriptions / ListConfigResources / ListGroups
    // (top-level ErrorCode at bytes 4-5),
    // DescribeTopicPartitions / ShareGroupDescribe / DescribeGroups
    // (first-topic / first-group ErrorCode at bytes 5-6),
    // DeleteGroups (after GroupId at bytes 7-8),
    // DescribeShareGroupOffsets (first-group after GroupId and
    // Topics at bytes 8-9), AlterReplicaLogDirs / DescribeProducers
    // (first-partition ErrorCode at bytes 12-13), or
    // DescribeTopicPartitions first-partition (bytes 27-28).
    const REQ_EMPTY: &[u8] = &[0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    const REQ_NULL_PERIOD: &[u8] = &[0x01, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00];
    const REQ_ONE: &[u8] = &[
        0x02, 0xaa, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00,
    ];
    // DELEGATION_TOKEN_REQUEST_NOT_ALLOWED (64). Leftover-empty
    // body is 15 bytes. Top-level ErrorCode is at bytes 0-1.
    const RESP_64: &[u8] = &[
        0x00, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    const RESP_OK: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_renew_delegation_token_request(
        &mut buf,
        2,
        &RenewDelegationTokenRequest::new(vec![], 0),
    )
    .unwrap();
    assert_eq!(&buf[..], REQ_EMPTY);
    buf.clear();
    encode_renew_delegation_token_request(
        &mut buf,
        2,
        &RenewDelegationTokenRequest::new(vec![], -1),
    )
    .unwrap();
    assert_eq!(&buf[..], REQ_NULL_PERIOD);
    buf.clear();
    encode_renew_delegation_token_request(
        &mut buf,
        2,
        &RenewDelegationTokenRequest::new(vec![0xaa], -1),
    )
    .unwrap();
    assert_eq!(&buf[..], REQ_ONE);
    let resp =
        RenewDelegationTokenResponse::new(crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED, 0);
    buf.clear();
    encode_renew_delegation_token_response(&mut buf, 2, &resp).unwrap();
    assert_eq!(&buf[..], RESP_64);
    buf.clear();
    encode_renew_delegation_token_response(&mut buf, 2, &RenewDelegationTokenResponse::new(0, 0))
        .unwrap();
    assert_eq!(&buf[..], RESP_OK);
}

#[test]
fn renew_delegation_token_v2_roundtrip_is_leftover_empty() {
    let req = RenewDelegationTokenRequest::new(vec![0xaa, 0xbb], -1);
    let mut buf = BytesMut::new();
    encode_renew_delegation_token_request(&mut buf, 2, &req).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_renew_delegation_token_request(&mut cur, 2).unwrap(),
        req
    );
    assert!(
        !cur.has_remaining(),
        "RenewDelegationToken v2 request must be leftover-empty"
    );

    let resp = RenewDelegationTokenResponse::new(0, 1_700_000_000_000);
    buf.clear();
    encode_renew_delegation_token_response(&mut buf, 2, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_renew_delegation_token_response(&mut cur, 2).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "RenewDelegationToken v2 response must be leftover-empty"
    );

    buf.clear();
    encode_renew_delegation_token_request(
        &mut buf,
        2,
        &RenewDelegationTokenRequest::new(vec![], -1),
    )
    .unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_renew_delegation_token_request(&mut cur, 2).unwrap(),
        RenewDelegationTokenRequest::new(vec![], -1)
    );
    assert!(
        !cur.has_remaining(),
        "RenewDelegationToken v2 empty-hmac request must be leftover-empty"
    );
}

#[test]
fn renew_delegation_token_top_level_error_code_is_at_bytes_0_1() {
    // Official v2 body: top-level ErrorCode INT16 first, then
    // ExpiryTimestampMs INT64, ThrottleTimeMs INT32 last. Measured
    // independently from Apache RenewDelegationTokenResponse.json
    // and a kafka-protocol 0.18.0 broker encode (`features =
    // ["broker"]`) on leftover-empty fixture throttle 0, expiry 0,
    // error DELEGATION_TOKEN_REQUEST_NOT_ALLOWED (64). Do not
    // assume bytes 0-1 from CreateDelegationToken (different
    // response, 37-byte empty-token body), bytes 4-5 from
    // DescribeLogDirs / AssignReplicasToDirs / PushTelemetry /
    // GetTelemetrySubscriptions / ListConfigResources / ListGroups,
    // bytes 5-6 from DescribeTopicPartitions / ShareGroupDescribe /
    // DescribeGroups / ConsumerGroupDescribe, bytes 7-8 from
    // DeleteGroups after GroupId, bytes 8-9 from
    // DescribeShareGroupOffsets first-group, bytes 12-13 from
    // AlterReplicaLogDirs / DescribeProducers first-partition,
    // bytes 27-28 from DescribeTopicPartitions first-partition, or
    // bytes 45-46 from AssignReplicasToDirs first-partition.
    // Official JSON lists no errorCodes; official handler writes
    // DELEGATION_TOKEN_REQUEST_NOT_ALLOWED (64) onto the
    // top-level field when allowTokenRequests fails.
    let empty =
        RenewDelegationTokenResponse::new(crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED, 0);
    let mut buf = BytesMut::new();
    encode_renew_delegation_token_response(&mut buf, 2, &empty).unwrap();
    assert_eq!(
        buf.len(),
        15,
        "v2 leftover-empty body is top-level INT16 + expiry INT64 + throttle INT32 + tagged"
    );
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 top-level ErrorCode must be the INT16 at bytes 0-1"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 ErrorCode is not after throttle at bytes 4-5"
    );
    let b5b = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5b, b6]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 ErrorCode is not a first-renewer / first-topic field at bytes 5-6"
    );
    let b7 = buf.get(7).copied().unwrap();
    let b8 = buf.get(8).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b7, b8]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 ErrorCode is not at DeleteGroups / first-directory bytes 7-8"
    );
    let b8b = buf.get(8).copied().unwrap();
    let b9 = buf.get(9).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b8b, b9]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 ErrorCode is not at DescribeShareGroupOffsets first-group bytes 8-9"
    );
    let b12 = buf.get(12).copied().unwrap();
    let b13 = buf.get(13).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b12, b13]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 ErrorCode is not a first-partition field at bytes 12-13"
    );
    assert!(
        buf.get(27).is_none(),
        "v2 leftover-empty body is 15 bytes and does not reach bytes 27-28"
    );
    assert!(
        buf.get(45).is_none(),
        "v2 leftover-empty body is 15 bytes and does not reach bytes 45-46"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 0, "i16=64 must hit only at byte 0");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "i16=64 hits only at byte 0");
    let mut cur = &buf[..];
    assert_eq!(
        decode_renew_delegation_token_response(&mut cur, 2).unwrap(),
        empty
    );
    assert!(
        !cur.has_remaining(),
        "RenewDelegationToken v2 empty-expiry body must be leftover-empty"
    );

    let resp = RenewDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        1_700_000_000_000,
    );
    buf.clear();
    encode_renew_delegation_token_response(&mut buf, 2, &resp).unwrap();
    assert_eq!(
        buf.len(),
        15,
        "v2 body stays 15 bytes when expiry is non-zero"
    );
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 top-level ErrorCode stays at bytes 0-1 when expiry is present"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 ErrorCode is not after throttle at bytes 4-5"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 0, "i16=64 must hit only at byte 0");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "i16=64 hits only at byte 0");
    let mut cur = &buf[..];
    assert_eq!(
        decode_renew_delegation_token_response(&mut cur, 2).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "RenewDelegationToken v2 non-zero-expiry body must be leftover-empty"
    );
}

#[test]
fn renew_delegation_token_v1_is_classic() {
    const REQ_V1: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
    ];
    const REQ_V1_ONE: &[u8] = &[
        0x00, 0x00, 0x00, 0x01, 0xaa, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
    ];
    const REQ_V2: &[u8] = &[0x01, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00];
    const RESP_V1_64: &[u8] = &[
        0x00, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let req = RenewDelegationTokenRequest::new(vec![], -1);
    let one = RenewDelegationTokenRequest::new(vec![0xaa], -1);
    let mut buf = BytesMut::new();
    encode_renew_delegation_token_request(&mut buf, 1, &req).unwrap();
    assert_eq!(&buf[..], REQ_V1);
    assert_eq!(buf.len(), 12, "v1 leftover-empty empty-hmac is 12 bytes");
    let mut cur = &buf[..];
    assert_eq!(
        decode_renew_delegation_token_request(&mut cur, 1).unwrap(),
        req
    );
    assert!(!cur.has_remaining(), "v1 request leftover-empty");
    buf.clear();
    encode_renew_delegation_token_request(&mut buf, 1, &one).unwrap();
    assert_eq!(&buf[..], REQ_V1_ONE);
    buf.clear();
    encode_renew_delegation_token_request(&mut buf, 2, &req).unwrap();
    assert_eq!(&buf[..], REQ_V2, "v2 must use compact bytes");
    assert_eq!(buf.len(), 10, "v2 leftover-empty empty-hmac is 10 bytes");
    let resp =
        RenewDelegationTokenResponse::new(crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED, 0);
    buf.clear();
    encode_renew_delegation_token_response(&mut buf, 1, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V1_64);
    assert_eq!(buf.len(), 14, "v1 leftover-empty is 14 bytes");
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v1 top-level ErrorCode is the INT16 at bytes 0-1"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 0, "v1 i16=64 must hit only at byte 0");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "v1 i16=64 hits only at byte 0");
    let mut cur = &buf[..];
    assert_eq!(
        decode_renew_delegation_token_response(&mut cur, 1).unwrap(),
        resp
    );
    assert!(!cur.has_remaining(), "v1 response leftover-empty");
    assert_eq!(crate::protocol::api_keys::pick_version(1, 2, 1, 2), Some(2));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 1, 1, 2), Some(1));
    assert_ne!(REQ_V1, REQ_V2, "v2 must use compact bytes");
}

#[test]
fn renew_delegation_token_does_not_speak_v0() {
    // kafka-protocol 0.18.0 VERSIONS.min = 1, VERSIONS.max = 2.
    // Kafka 4.0 validVersions is 1-2. This crate speaks 1–2.
    // Official 3.9.1 lists deprecated v0; that version is not
    // encoded. Official trunk removed v0. v3+ is not spoken.
    assert_eq!(crate::protocol::api_keys::pick_version(1, 2, 1, 2), Some(2));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 1, 1, 2), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 1, 2), None);
    assert_eq!(crate::protocol::api_keys::pick_version(3, 3, 1, 2), None);
    let req = RenewDelegationTokenRequest::new(vec![], -1);
    let mut buf = BytesMut::new();
    let err = encode_renew_delegation_token_request(&mut buf, 0, &req).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v0 is not spoken, got {err}"
    );
    buf.clear();
    let err = encode_renew_delegation_token_request(&mut buf, 3, &req).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v3 is not spoken, got {err}"
    );
    buf.clear();
    encode_renew_delegation_token_request(&mut buf, 2, &req).unwrap();
    assert_eq!(
        buf.len(),
        10,
        "v2 leftover-empty empty-hmac request has no extra field after RenewPeriodMs"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_renew_delegation_token_request(&mut cur, 2).unwrap(),
        req
    );
    assert!(
        !cur.has_remaining(),
        "v2 request must be leftover-empty; a later-version field would leave leftover"
    );
}

#[test]
fn expire_delegation_token_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 ExpireDelegationTokenResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on spoken v1–v2; last field after
    // ExpiryTimestampMs). Kafka 4.0 removed v0. Official Java
    // ExpireDelegationTokenRequest.getErrorResponse /
    // ExpireDelegationTokenResponse.throttleTimeMs set / read it.
    // Encode writes ExpireDelegationTokenResponse.throttle_time_ms
    // (JSON default 0; ExpireDelegationTokenResponse::new fills 0).
    // KIP-219 only changes shouldClientThrottle (v1+). ErrorCode is
    // first (bytes 0–1). Empty-expiry v1 != v2 (classic vs
    // compact+tagged). This crate speaks 1–2. This is not
    // RenewDelegationToken ThrottleTimeMs.
    let zero =
        ExpireDelegationTokenResponse::new(crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED, 0);
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    for version in [1, 2] {
        let mut buf = BytesMut::new();
        encode_expire_delegation_token_response(&mut buf, version, &with).unwrap();
        let mut cur = buf.as_ref();
        let got = decode_expire_delegation_token_response(&mut cur, version).unwrap();
        assert_eq!(got, with);
        assert_eq!(got.throttle_time_ms, 3_600_000);
        assert_eq!(got.throttle_time_ms(), 3_600_000);
        assert!(
            cur.is_empty(),
            "ExpireDelegationToken v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with_v1 = BytesMut::new();
    encode_expire_delegation_token_response(&mut with_v1, 1, &with).unwrap();
    let mut zero_v1 = BytesMut::new();
    encode_expire_delegation_token_response(&mut zero_v1, 1, &zero).unwrap();
    assert_ne!(
        &with_v1[..],
        &zero_v1[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut with_v2 = BytesMut::new();
    encode_expire_delegation_token_response(&mut with_v2, 2, &with).unwrap();
    assert_ne!(&with_v1[..], &with_v2[..], "v2 adds tagged fields");
    assert_eq!(
        zero.throttle_time_ms, 0,
        "ExpireDelegationTokenResponse::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn expire_delegation_token_response_error_counts_matches_java() {
    // Java ExpireDelegationTokenResponse.errorCounts:
    // errorCounts(error()), including NONE
    // (AbstractResponse.errorCounts is Collections.singletonMap).
    // Official Java ExpireDelegationTokenResponse.errorCounts.
    // Java error() is Errors.forCode only (identity on i16; not
    // mapped). Expiry is not counted. This is not
    // CreateDelegationToken errorCounts / RenewDelegationToken
    // errorCounts / DescribeDelegationToken errorCounts.
    assert_eq!(
        ExpireDelegationTokenResponse::new(0, 1_700_000_000_000).error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    let full = ExpireDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_NOT_FOUND,
        1_700_000_000_000,
    );
    assert_eq!(
        full.error_counts(),
        HashMap::from([(crate::error::DELEGATION_TOKEN_NOT_FOUND, 1)])
    );
    for version in 1..=2_i16 {
        let mut resp = BytesMut::new();
        encode_expire_delegation_token_response(&mut resp, version, &full).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_expire_delegation_token_response(&mut cur, version).unwrap();
        assert_eq!(
            decoded.error_counts(),
            HashMap::from([(crate::error::DELEGATION_TOKEN_NOT_FOUND, 1)]),
            "ExpireDelegationToken v{version} errorCounts must count the decoded code"
        );
        assert!(
            cur.is_empty(),
            "ExpireDelegationToken v{version} errorCounts leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
}

#[test]
fn expire_delegation_token_response_has_error_matches_java() {
    // Java 4.0 ExpireDelegationTokenResponse.hasError is
    // error() != Errors.NONE. Official Java
    // ExpireDelegationTokenResponse.hasError. Java error() is
    // Errors.forCode only (identity on i16; not mapped). This crate
    // speaks 1-2. This is not errorCounts / getErrorResponse /
    // CreateDelegationToken hasError / RenewDelegationToken
    // hasError / DescribeDelegationToken hasError.
    assert!(
        !ExpireDelegationTokenResponse::new(0, 1_700_000_000_000).has_error(),
        "NONE is not hasError"
    );
    let full = ExpireDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_EXPIRED,
        1_700_000_000_000,
    );
    assert!(full.has_error());
    for version in 1..=2_i16 {
        let mut resp = BytesMut::new();
        encode_expire_delegation_token_response(&mut resp, version, &full).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_expire_delegation_token_response(&mut cur, version).unwrap();
        assert!(
            decoded.has_error(),
            "ExpireDelegationToken v{version} hasError must follow the decoded ErrorCode"
        );
        assert!(
            cur.is_empty(),
            "ExpireDelegationToken v{version} hasError leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
    let mut none_buf = BytesMut::new();
    encode_expire_delegation_token_response(
        &mut none_buf,
        1,
        &ExpireDelegationTokenResponse::new(0, 1_700_000_000_000),
    )
    .unwrap();
    let mut err_buf = BytesMut::new();
    encode_expire_delegation_token_response(&mut err_buf, 1, &full).unwrap();
    assert_ne!(
        &none_buf[..],
        &err_buf[..],
        "v1 ErrorCode is not always NONE"
    );
}

#[test]
fn expire_delegation_token_request_error_response_matches_java() {
    // Java 4.0 ExpireDelegationTokenRequest.getErrorResponse:
    // Errors.forException then setErrorCode / setThrottleTimeMs.
    // ExpiryTimestampMs stays the JSON default (0). Request HMAC /
    // ExpiryTimePeriodMs are not copied. Official Java
    // ExpireDelegationTokenRequest.getErrorResponse. Official Java
    // sets throttleTimeMs from the argument;
    // ExpireDelegationTokenResponse::new fills 0. ErrorCode is first
    // (bytes 0-1); throttle is last. Java error() is Errors.forCode
    // only (identity on i16; not mapped). This crate speaks 1-2.
    // This is not errorCounts / RenewDelegationToken
    // getErrorResponse / CreateDelegationToken getErrorResponse /
    // DescribeDelegationToken getErrorResponse.
    let req = ExpireDelegationTokenRequest::new(vec![0xaa], -1);
    assert!(
        !req.hmac().is_empty(),
        "fixture request must have HMAC so we can prove it is not copied"
    );
    assert_eq!(
        ExpireDelegationTokenRequest::error_response(0),
        ExpireDelegationTokenResponse::new(0, 0)
    );
    let err =
        ExpireDelegationTokenRequest::error_response(crate::error::DELEGATION_TOKEN_OWNER_MISMATCH);
    assert_eq!(
        err,
        ExpireDelegationTokenResponse::new(crate::error::DELEGATION_TOKEN_OWNER_MISMATCH, 0)
    );
    assert_eq!(
        err.expiry_timestamp_ms, 0,
        "getErrorResponse must not invent ExpiryTimestampMs"
    );
    assert_eq!(
        err.throttle_time_ms, 0,
        "ExpireDelegationTokenResponse::new still fills ThrottleTimeMs 0"
    );
    let mut v1_buf = BytesMut::new();
    encode_expire_delegation_token_response(&mut v1_buf, 1, &err).unwrap();
    let mut v2_buf = BytesMut::new();
    encode_expire_delegation_token_response(&mut v2_buf, 2, &err).unwrap();
    assert_ne!(&v1_buf[..], &v2_buf[..], "v2 adds tagged fields");
    for version in 1..=2_i16 {
        let mut resp = BytesMut::new();
        encode_expire_delegation_token_response(&mut resp, version, &err).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_expire_delegation_token_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert!(
            cur.is_empty(),
            "ExpireDelegationToken v{version} getErrorResponse leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
    let mut with = err.clone();
    with.throttle_time_ms = 3_600_000;
    let mut with_buf = BytesMut::new();
    encode_expire_delegation_token_response(&mut with_buf, 1, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_expire_delegation_token_response(&mut zero_buf, 1, &err).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_expire_delegation_token_response(&mut conv, 1, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero_buf[..],
        "error_response still fills ThrottleTimeMs 0"
    );
}

#[test]
fn expire_delegation_token_round_trips() {
    let request = ExpireDelegationTokenRequest {
        hmac: vec![9, 8, 7, 6],
        expiry_time_period_ms: -1,
    };
    let response = ExpireDelegationTokenResponse {
        error_code: 0,
        expiry_timestamp_ms: 4,
        throttle_time_ms: 12,
    };
    for version in [1_i16, 2] {
        let mut buf = BytesMut::new();
        encode_expire_delegation_token_request(&mut buf, version, &request).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_expire_delegation_token_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, request);

        let mut out = BytesMut::new();
        encode_expire_delegation_token_response(&mut out, version, &response).unwrap();
        let mut cur = &out[..];
        let decoded = decode_expire_delegation_token_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, response);
    }
}

#[test]
fn expire_delegation_token_v2_matches_kafka_protocol_0_18() {
    assert!(!ExpireDelegationTokenResponse::should_client_throttle(0));
    assert!(ExpireDelegationTokenResponse::should_client_throttle(1));
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 40
    // listeners broker + controller. This crate speaks 1–2.
    // Not copied from RenewDelegationToken
    // (sibling API; independently measured leftover-empty 15-byte
    // body) or CreateDelegationToken (top-level ErrorCode at
    // bytes 0-1 on a 37-byte empty-token body), DescribeLogDirs /
    // AssignReplicasToDirs / PushTelemetry /
    // GetTelemetrySubscriptions / ListConfigResources / ListGroups
    // (top-level ErrorCode at bytes 4-5),
    // DescribeTopicPartitions / ShareGroupDescribe / DescribeGroups
    // (first-topic / first-group ErrorCode at bytes 5-6),
    // DeleteGroups (after GroupId at bytes 7-8),
    // DescribeShareGroupOffsets (first-group after GroupId and
    // Topics at bytes 8-9), AlterReplicaLogDirs / DescribeProducers
    // (first-partition ErrorCode at bytes 12-13), or
    // DescribeTopicPartitions first-partition (bytes 27-28).
    const REQ_EMPTY: &[u8] = &[0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    const REQ_NULL_PERIOD: &[u8] = &[0x01, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00];
    const REQ_ONE: &[u8] = &[
        0x02, 0xaa, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00,
    ];
    // DELEGATION_TOKEN_REQUEST_NOT_ALLOWED (64). Leftover-empty
    // body is 15 bytes. Top-level ErrorCode is at bytes 0-1.
    const RESP_64: &[u8] = &[
        0x00, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    const RESP_OK: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_expire_delegation_token_request(
        &mut buf,
        2,
        &ExpireDelegationTokenRequest::new(vec![], 0),
    )
    .unwrap();
    assert_eq!(&buf[..], REQ_EMPTY);
    buf.clear();
    encode_expire_delegation_token_request(
        &mut buf,
        2,
        &ExpireDelegationTokenRequest::new(vec![], -1),
    )
    .unwrap();
    assert_eq!(&buf[..], REQ_NULL_PERIOD);
    buf.clear();
    encode_expire_delegation_token_request(
        &mut buf,
        2,
        &ExpireDelegationTokenRequest::new(vec![0xaa], -1),
    )
    .unwrap();
    assert_eq!(&buf[..], REQ_ONE);
    let resp =
        ExpireDelegationTokenResponse::new(crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED, 0);
    buf.clear();
    encode_expire_delegation_token_response(&mut buf, 2, &resp).unwrap();
    assert_eq!(&buf[..], RESP_64);
    buf.clear();
    encode_expire_delegation_token_response(&mut buf, 2, &ExpireDelegationTokenResponse::new(0, 0))
        .unwrap();
    assert_eq!(&buf[..], RESP_OK);
}

#[test]
fn expire_delegation_token_v2_roundtrip_is_leftover_empty() {
    let req = ExpireDelegationTokenRequest::new(vec![0xaa, 0xbb], -1);
    let mut buf = BytesMut::new();
    encode_expire_delegation_token_request(&mut buf, 2, &req).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_expire_delegation_token_request(&mut cur, 2).unwrap(),
        req
    );
    assert!(
        !cur.has_remaining(),
        "ExpireDelegationToken v2 request must be leftover-empty"
    );

    let resp = ExpireDelegationTokenResponse::new(0, 1_700_000_000_000);
    buf.clear();
    encode_expire_delegation_token_response(&mut buf, 2, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_expire_delegation_token_response(&mut cur, 2).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "ExpireDelegationToken v2 response must be leftover-empty"
    );

    buf.clear();
    encode_expire_delegation_token_request(
        &mut buf,
        2,
        &ExpireDelegationTokenRequest::new(vec![], -1),
    )
    .unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_expire_delegation_token_request(&mut cur, 2).unwrap(),
        ExpireDelegationTokenRequest::new(vec![], -1)
    );
    assert!(
        !cur.has_remaining(),
        "ExpireDelegationToken v2 empty-hmac request must be leftover-empty"
    );
}

#[test]
fn expire_delegation_token_top_level_error_code_is_at_bytes_0_1() {
    // Official v2 body: top-level ErrorCode INT16 first, then
    // ExpiryTimestampMs INT64, ThrottleTimeMs INT32 last. Measured
    // independently from Apache ExpireDelegationTokenResponse.json
    // and a kafka-protocol 0.18.0 broker encode (`features =
    // ["broker"]`) on leftover-empty fixture throttle 0, expiry 0,
    // error DELEGATION_TOKEN_REQUEST_NOT_ALLOWED (64). Do not
    // assume bytes 0-1 from CreateDelegationToken (different
    // response, 37-byte empty-token body) or RenewDelegationToken
    // (sibling API, independently measured). Do not assume bytes
    // 4-5 from DescribeLogDirs / AssignReplicasToDirs /
    // PushTelemetry / GetTelemetrySubscriptions /
    // ListConfigResources / ListGroups, bytes 5-6 from
    // DescribeTopicPartitions / ShareGroupDescribe / DescribeGroups
    // / ConsumerGroupDescribe, bytes 7-8 from DeleteGroups after
    // GroupId, bytes 8-9 from DescribeShareGroupOffsets
    // first-group, bytes 12-13 from AlterReplicaLogDirs /
    // DescribeProducers first-partition, bytes 27-28 from
    // DescribeTopicPartitions first-partition, or bytes 45-46 from
    // AssignReplicasToDirs first-partition. Official JSON lists
    // no errorCodes; official handler writes
    // DELEGATION_TOKEN_REQUEST_NOT_ALLOWED (64) onto the
    // top-level field when allowTokenRequests fails.
    let empty =
        ExpireDelegationTokenResponse::new(crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED, 0);
    let mut buf = BytesMut::new();
    encode_expire_delegation_token_response(&mut buf, 2, &empty).unwrap();
    assert_eq!(
        buf.len(),
        15,
        "v2 leftover-empty body is top-level INT16 + expiry INT64 + throttle INT32 + tagged"
    );
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 top-level ErrorCode must be the INT16 at bytes 0-1"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 ErrorCode is not after throttle at bytes 4-5"
    );
    let b5b = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5b, b6]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 ErrorCode is not a first-renewer / first-topic field at bytes 5-6"
    );
    let b7 = buf.get(7).copied().unwrap();
    let b8 = buf.get(8).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b7, b8]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 ErrorCode is not at DeleteGroups / first-directory bytes 7-8"
    );
    let b8b = buf.get(8).copied().unwrap();
    let b9 = buf.get(9).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b8b, b9]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 ErrorCode is not at DescribeShareGroupOffsets first-group bytes 8-9"
    );
    let b12 = buf.get(12).copied().unwrap();
    let b13 = buf.get(13).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b12, b13]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 ErrorCode is not a first-partition field at bytes 12-13"
    );
    assert!(
        buf.get(27).is_none(),
        "v2 leftover-empty body is 15 bytes and does not reach bytes 27-28"
    );
    assert!(
        buf.get(45).is_none(),
        "v2 leftover-empty body is 15 bytes and does not reach bytes 45-46"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 0, "i16=64 must hit only at byte 0");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "i16=64 hits only at byte 0");
    let mut cur = &buf[..];
    assert_eq!(
        decode_expire_delegation_token_response(&mut cur, 2).unwrap(),
        empty
    );
    assert!(
        !cur.has_remaining(),
        "ExpireDelegationToken v2 empty-expiry body must be leftover-empty"
    );

    let resp = ExpireDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        1_700_000_000_000,
    );
    buf.clear();
    encode_expire_delegation_token_response(&mut buf, 2, &resp).unwrap();
    assert_eq!(
        buf.len(),
        15,
        "v2 body stays 15 bytes when expiry is non-zero"
    );
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 top-level ErrorCode stays at bytes 0-1 when expiry is present"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 ErrorCode is not after throttle at bytes 4-5"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 0, "i16=64 must hit only at byte 0");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "i16=64 hits only at byte 0");
    let mut cur = &buf[..];
    assert_eq!(
        decode_expire_delegation_token_response(&mut cur, 2).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "ExpireDelegationToken v2 non-zero-expiry body must be leftover-empty"
    );
}

#[test]
fn expire_delegation_token_v1_is_classic() {
    const REQ_V1: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
    ];
    const REQ_V1_ONE: &[u8] = &[
        0x00, 0x00, 0x00, 0x01, 0xaa, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
    ];
    const REQ_V2: &[u8] = &[0x01, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00];
    const RESP_V1_64: &[u8] = &[
        0x00, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let req = ExpireDelegationTokenRequest::new(vec![], -1);
    let one = ExpireDelegationTokenRequest::new(vec![0xaa], -1);
    let mut buf = BytesMut::new();
    encode_expire_delegation_token_request(&mut buf, 1, &req).unwrap();
    assert_eq!(&buf[..], REQ_V1);
    assert_eq!(buf.len(), 12, "v1 leftover-empty empty-hmac is 12 bytes");
    let mut cur = &buf[..];
    assert_eq!(
        decode_expire_delegation_token_request(&mut cur, 1).unwrap(),
        req
    );
    assert!(!cur.has_remaining(), "v1 request leftover-empty");
    buf.clear();
    encode_expire_delegation_token_request(&mut buf, 1, &one).unwrap();
    assert_eq!(&buf[..], REQ_V1_ONE);
    buf.clear();
    encode_expire_delegation_token_request(&mut buf, 2, &req).unwrap();
    assert_eq!(&buf[..], REQ_V2, "v2 must use compact bytes");
    assert_eq!(buf.len(), 10, "v2 leftover-empty empty-hmac is 10 bytes");
    let resp =
        ExpireDelegationTokenResponse::new(crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED, 0);
    buf.clear();
    encode_expire_delegation_token_response(&mut buf, 1, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V1_64);
    assert_eq!(buf.len(), 14, "v1 leftover-empty is 14 bytes");
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v1 top-level ErrorCode is the INT16 at bytes 0-1"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 0, "v1 i16=64 must hit only at byte 0");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "v1 i16=64 hits only at byte 0");
    let mut cur = &buf[..];
    assert_eq!(
        decode_expire_delegation_token_response(&mut cur, 1).unwrap(),
        resp
    );
    assert!(!cur.has_remaining(), "v1 response leftover-empty");
    assert_eq!(crate::protocol::api_keys::pick_version(1, 2, 1, 2), Some(2));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 1, 1, 2), Some(1));
    assert_ne!(REQ_V1, REQ_V2, "v2 must use compact bytes");
}

#[test]
fn expire_delegation_token_does_not_speak_v0() {
    // kafka-protocol 0.18.0 VERSIONS.min = 1, VERSIONS.max = 2.
    // Kafka 4.0 validVersions is 1-2. This crate speaks 1–2.
    // Official 3.9.1 lists deprecated v0; that version is not
    // encoded. Official trunk removed v0. v3+ is not spoken.
    assert_eq!(crate::protocol::api_keys::pick_version(1, 2, 1, 2), Some(2));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 1, 1, 2), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 1, 2), None);
    assert_eq!(crate::protocol::api_keys::pick_version(3, 3, 1, 2), None);
    let req = ExpireDelegationTokenRequest::new(vec![], -1);
    let mut buf = BytesMut::new();
    let err = encode_expire_delegation_token_request(&mut buf, 0, &req).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v0 is not spoken, got {err}"
    );
    buf.clear();
    let err = encode_expire_delegation_token_request(&mut buf, 3, &req).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v3 is not spoken, got {err}"
    );
    buf.clear();
    encode_expire_delegation_token_request(&mut buf, 2, &req).unwrap();
    assert_eq!(
        buf.len(),
        10,
        "v2 leftover-empty empty-hmac request has no extra field after ExpiryTimePeriodMs"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_expire_delegation_token_request(&mut cur, 2).unwrap(),
        req
    );
    assert!(
        !cur.has_remaining(),
        "v2 request must be leftover-empty; a later-version field would leave leftover"
    );
}

#[test]
fn describe_delegation_token_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 DescribeDelegationTokenResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on spoken v1–v3; last field after Tokens).
    // Kafka 4.0 removed v0. Official Java
    // DescribeDelegationTokenRequest.getErrorResponse /
    // DescribeDelegationTokenResponse.throttleTimeMs set / read it.
    // Encode writes DescribeDelegationTokenResponse.throttle_time_ms
    // (JSON default 0; DescribeDelegationTokenResponse::new fills 0).
    // KIP-219 only changes shouldClientThrottle (v1+). ErrorCode is
    // first (bytes 0–1). Empty-Tokens v1 != v2 (classic vs
    // compact+tagged); empty-Tokens v2 == v3 (TokenRequester is
    // per-token). This crate speaks 1–3. This is not
    // ExpireDelegationToken ThrottleTimeMs.
    let zero = DescribeDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        vec![],
    );
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    for version in [1, 2, 3] {
        let mut buf = BytesMut::new();
        encode_describe_delegation_token_response(&mut buf, version, &with).unwrap();
        let mut cur = buf.as_ref();
        let got = decode_describe_delegation_token_response(&mut cur, version).unwrap();
        assert_eq!(got, with);
        assert_eq!(got.throttle_time_ms, 3_600_000);
        assert_eq!(got.throttle_time_ms(), 3_600_000);
        assert!(
            cur.is_empty(),
            "DescribeDelegationToken v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with_v1 = BytesMut::new();
    encode_describe_delegation_token_response(&mut with_v1, 1, &with).unwrap();
    let mut zero_v1 = BytesMut::new();
    encode_describe_delegation_token_response(&mut zero_v1, 1, &zero).unwrap();
    assert_ne!(
        &with_v1[..],
        &zero_v1[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut with_v2 = BytesMut::new();
    encode_describe_delegation_token_response(&mut with_v2, 2, &with).unwrap();
    assert_ne!(
        &with_v1[..],
        &with_v2[..],
        "v2 adds compact arrays/strings plus tagged fields"
    );
    let mut with_v3 = BytesMut::new();
    encode_describe_delegation_token_response(&mut with_v3, 3, &with).unwrap();
    assert_eq!(
        &with_v2[..],
        &with_v3[..],
        "empty-Tokens ThrottleTimeMs bodies: v2 == v3"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "DescribeDelegationTokenResponse::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn describe_delegation_token_response_error_counts_matches_java() {
    // Java DescribeDelegationTokenResponse.errorCounts:
    // errorCounts(error()), including NONE
    // (AbstractResponse.errorCounts is Collections.singletonMap).
    // Official Java DescribeDelegationTokenResponse.errorCounts.
    // Java error() is Errors.forCode only (identity on i16; not
    // mapped). Tokens are not counted (no per-token errorCode).
    // This is not CreateDelegationToken errorCounts /
    // RenewDelegationToken errorCounts / ExpireDelegationToken
    // errorCounts.
    let tokens = vec![DescribedDelegationToken::new(
        "User",
        "alice",
        "User",
        "bob",
        1,
        2,
        3,
        "tid",
        vec![0xab, 0xcd],
        vec![DescribedDelegationTokenRenewer::new("User", "r")],
    )];
    assert_eq!(
        DescribeDelegationTokenResponse::new(0, tokens.clone()).error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    let full =
        DescribeDelegationTokenResponse::new(crate::error::DELEGATION_TOKEN_OWNER_MISMATCH, tokens);
    assert_eq!(
        full.error_counts(),
        HashMap::from([(crate::error::DELEGATION_TOKEN_OWNER_MISMATCH, 1)])
    );
    for version in 1..=3_i16 {
        let mut resp = BytesMut::new();
        encode_describe_delegation_token_response(&mut resp, version, &full).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_describe_delegation_token_response(&mut cur, version).unwrap();
        assert_eq!(
            decoded.error_counts(),
            HashMap::from([(crate::error::DELEGATION_TOKEN_OWNER_MISMATCH, 1)]),
            "DescribeDelegationToken v{version} errorCounts must count the decoded code"
        );
        assert!(
            cur.is_empty(),
            "DescribeDelegationToken v{version} errorCounts leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
}

#[test]
fn describe_delegation_token_response_has_error_matches_java() {
    // Java 4.0 DescribeDelegationTokenResponse.hasError is
    // error() != Errors.NONE. Official Java
    // DescribeDelegationTokenResponse.hasError. Java error() is
    // Errors.forCode only (identity on i16; not mapped). Java
    // tokens() (DelegationToken / TokenInformation / KafkaPrincipal)
    // is not mapped. This crate speaks 1-3. This is not errorCounts
    // / getErrorResponse / tokens / CreateDelegationToken hasError /
    // RenewDelegationToken hasError / ExpireDelegationToken hasError.
    assert!(
        !DescribeDelegationTokenResponse::new(0, Vec::new()).has_error(),
        "NONE is not hasError"
    );
    let full = DescribeDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_AUTHORIZATION_FAILED,
        Vec::new(),
    );
    assert!(full.has_error());
    for version in 1..=3_i16 {
        let mut resp = BytesMut::new();
        encode_describe_delegation_token_response(&mut resp, version, &full).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_describe_delegation_token_response(&mut cur, version).unwrap();
        assert!(
            decoded.has_error(),
            "DescribeDelegationToken v{version} hasError must follow the decoded ErrorCode"
        );
        assert!(
            cur.is_empty(),
            "DescribeDelegationToken v{version} hasError leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
    let mut none_buf = BytesMut::new();
    encode_describe_delegation_token_response(
        &mut none_buf,
        1,
        &DescribeDelegationTokenResponse::new(0, Vec::new()),
    )
    .unwrap();
    let mut err_buf = BytesMut::new();
    encode_describe_delegation_token_response(&mut err_buf, 1, &full).unwrap();
    assert_ne!(
        &none_buf[..],
        &err_buf[..],
        "v1 ErrorCode is not always NONE"
    );
}

#[test]
fn describe_delegation_token_request_error_response_matches_java() {
    // Java 4.0 DescribeDelegationTokenRequest.getErrorResponse:
    // new DescribeDelegationTokenResponse(version(), throttleTimeMs,
    // Errors.forException(e)) which passes an empty token list.
    // Request Owners are not copied. Official Java
    // DescribeDelegationTokenRequest.getErrorResponse. Official Java
    // sets throttleTimeMs from the argument;
    // DescribeDelegationTokenResponse::new fills 0. ErrorCode is
    // first (bytes 0-1); throttle is last. Java error() is
    // Errors.forCode only (identity on i16; not mapped). Empty
    // Tokens means v3 TokenRequester fields are not on the wire.
    // This crate speaks 1-3. This is not ownersListEmpty /
    // errorCounts / ExpireDelegationToken getErrorResponse /
    // RenewDelegationToken getErrorResponse.
    let req = DescribeDelegationTokenRequest::new(Some(vec![DescribeDelegationTokenOwner::new(
        "User", "alice",
    )]));
    assert!(
        req.owners.as_ref().is_some_and(|owners| !owners.is_empty()),
        "fixture request must have Owners so we can prove they are not copied"
    );
    assert_eq!(
        DescribeDelegationTokenRequest::error_response(0),
        DescribeDelegationTokenResponse::new(0, Vec::new())
    );
    let err = DescribeDelegationTokenRequest::error_response(
        crate::error::DELEGATION_TOKEN_AUTHORIZATION_FAILED,
    );
    assert_eq!(
        err,
        DescribeDelegationTokenResponse::new(
            crate::error::DELEGATION_TOKEN_AUTHORIZATION_FAILED,
            Vec::new()
        )
    );
    assert!(
        err.tokens.is_empty(),
        "getErrorResponse must not copy Owners into Tokens"
    );
    assert_eq!(
        err.throttle_time_ms, 0,
        "DescribeDelegationTokenResponse::new still fills ThrottleTimeMs 0"
    );
    let mut v1_buf = BytesMut::new();
    encode_describe_delegation_token_response(&mut v1_buf, 1, &err).unwrap();
    let mut v2_buf = BytesMut::new();
    encode_describe_delegation_token_response(&mut v2_buf, 2, &err).unwrap();
    let mut v3_buf = BytesMut::new();
    encode_describe_delegation_token_response(&mut v3_buf, 3, &err).unwrap();
    assert_ne!(&v1_buf[..], &v2_buf[..], "v1 classic vs v2 compact");
    assert_eq!(
        &v2_buf[..],
        &v3_buf[..],
        "empty-Tokens v2 and v3 bodies match"
    );
    for version in 1..=3_i16 {
        let mut resp = BytesMut::new();
        encode_describe_delegation_token_response(&mut resp, version, &err).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_describe_delegation_token_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert!(
            cur.is_empty(),
            "DescribeDelegationToken v{version} getErrorResponse leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
    let mut with = err.clone();
    with.throttle_time_ms = 3_600_000;
    let mut with_buf = BytesMut::new();
    encode_describe_delegation_token_response(&mut with_buf, 1, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_describe_delegation_token_response(&mut zero_buf, 1, &err).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_describe_delegation_token_response(&mut conv, 1, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero_buf[..],
        "error_response still fills ThrottleTimeMs 0"
    );
}

#[test]
fn describe_delegation_token_request_round_trips() {
    let listed = DescribeDelegationTokenRequest {
        owners: Some(vec![DescribeDelegationTokenOwner {
            principal_type: "User".into(),
            principal_name: "alice".into(),
        }]),
    };
    let all = DescribeDelegationTokenRequest { owners: None };
    for version in [1_i16, 2, 3] {
        for request in [&listed, &all] {
            let mut buf = BytesMut::new();
            encode_describe_delegation_token_request(&mut buf, version, request).unwrap();
            let mut cur = &buf[..];
            let decoded = decode_describe_delegation_token_request(&mut cur, version).unwrap();
            assert!(cur.is_empty());
            assert_eq!(decoded, *request);
        }
    }
}

#[test]
fn describe_delegation_token_response_round_trips() {
    let response = DescribeDelegationTokenResponse {
        error_code: 0,
        tokens: vec![DescribedDelegationToken {
            principal_type: "User".into(),
            principal_name: "alice".into(),
            token_requester_principal_type: "User".into(),
            token_requester_principal_name: "bob".into(),
            issue_timestamp: 1,
            expiry_timestamp: 2,
            max_timestamp: 3,
            token_id: "token".into(),
            hmac: vec![9, 8, 7],
            renewers: vec![DescribedDelegationTokenRenewer {
                principal_type: "User".into(),
                principal_name: "carol".into(),
            }],
        }],
        throttle_time_ms: 12,
    };
    for version in [1_i16, 3] {
        let mut buf = BytesMut::new();
        encode_describe_delegation_token_response(&mut buf, version, &response).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_describe_delegation_token_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded.throttle_time_ms, 12);
        assert_eq!(decoded.tokens.len(), 1);
        if version >= 3 {
            assert_eq!(decoded, response);
        }
    }
}

#[test]
fn describe_delegation_token_v3_matches_kafka_protocol_0_18() {
    assert!(!DescribeDelegationTokenResponse::should_client_throttle(0));
    assert!(DescribeDelegationTokenResponse::should_client_throttle(1));
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 41
    // listeners broker + controller. This crate speaks 1–3.
    // Not copied from ExpireDelegationToken
    // (sibling API; independently measured leftover-empty 15-byte
    // body), RenewDelegationToken, or CreateDelegationToken
    // (top-level ErrorCode at bytes 0-1 on a 37-byte empty-token
    // body), DescribeLogDirs / AssignReplicasToDirs /
    // PushTelemetry / GetTelemetrySubscriptions /
    // ListConfigResources / ListGroups (top-level ErrorCode at
    // bytes 4-5), DescribeTopicPartitions / ShareGroupDescribe /
    // DescribeGroups (first-topic / first-group ErrorCode at
    // bytes 5-6), DeleteGroups (after GroupId at bytes 7-8),
    // DescribeShareGroupOffsets (first-group after GroupId and
    // Topics at bytes 8-9), AlterReplicaLogDirs / DescribeProducers
    // (first-partition ErrorCode at bytes 12-13), or
    // DescribeTopicPartitions first-partition (bytes 27-28).
    // kafka-protocol Default owners is Some([]); null owners is 0x00.
    const REQ_DEFAULT: &[u8] = &[0x01, 0x00];
    const REQ_NULL: &[u8] = &[0x00, 0x00];
    const REQ_ONE: &[u8] = &[0x02, 0x05, 0x55, 0x73, 0x65, 0x72, 0x02, 0x72, 0x00, 0x00];
    // DELEGATION_TOKEN_REQUEST_NOT_ALLOWED (64). Leftover-empty
    // (empty Tokens) body is 8 bytes. Top-level ErrorCode is at
    // bytes 0-1.
    const RESP_64: &[u8] = &[0x00, 0x40, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00];
    const RESP_OK: &[u8] = &[0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00];
    let req_default = DescribeDelegationTokenRequest::new(Some(vec![]));
    let mut buf = BytesMut::new();
    encode_describe_delegation_token_request(&mut buf, 3, &req_default).unwrap();
    assert_eq!(&buf[..], REQ_DEFAULT);
    buf.clear();
    encode_describe_delegation_token_request(
        &mut buf,
        3,
        &DescribeDelegationTokenRequest::new(None),
    )
    .unwrap();
    assert_eq!(&buf[..], REQ_NULL);
    buf.clear();
    encode_describe_delegation_token_request(
        &mut buf,
        3,
        &DescribeDelegationTokenRequest::new(Some(vec![DescribeDelegationTokenOwner::new(
            "User", "r",
        )])),
    )
    .unwrap();
    assert_eq!(&buf[..], REQ_ONE);
    let resp = DescribeDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        vec![],
    );
    buf.clear();
    encode_describe_delegation_token_response(&mut buf, 3, &resp).unwrap();
    assert_eq!(&buf[..], RESP_64);
    buf.clear();
    encode_describe_delegation_token_response(
        &mut buf,
        3,
        &DescribeDelegationTokenResponse::new(0, vec![]),
    )
    .unwrap();
    assert_eq!(&buf[..], RESP_OK);
}

#[test]
fn describe_delegation_token_v3_roundtrip_is_leftover_empty() {
    let req = DescribeDelegationTokenRequest::new(Some(vec![DescribeDelegationTokenOwner::new(
        "User", "alice",
    )]));
    let mut buf = BytesMut::new();
    encode_describe_delegation_token_request(&mut buf, 3, &req).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_delegation_token_request(&mut cur, 3).unwrap(),
        req
    );
    assert!(
        !cur.has_remaining(),
        "DescribeDelegationToken v3 request must be leftover-empty"
    );

    let resp = DescribeDelegationTokenResponse::new(
        0,
        vec![DescribedDelegationToken::new(
            "User",
            "u",
            "User",
            "u",
            0,
            0,
            0,
            "tid",
            vec![0xaa],
            vec![DescribedDelegationTokenRenewer::new("User", "r")],
        )],
    );
    buf.clear();
    encode_describe_delegation_token_response(&mut buf, 3, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_delegation_token_response(&mut cur, 3).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeDelegationToken v3 response must be leftover-empty"
    );

    buf.clear();
    encode_describe_delegation_token_request(
        &mut buf,
        3,
        &DescribeDelegationTokenRequest::new(None),
    )
    .unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_delegation_token_request(&mut cur, 3).unwrap(),
        DescribeDelegationTokenRequest::new(None)
    );
    assert!(
        !cur.has_remaining(),
        "DescribeDelegationToken v3 null-owners request must be leftover-empty"
    );
}

#[test]
fn describe_delegation_token_owners_list_empty_leftover_empty() {
    let empty = DescribeDelegationTokenRequest::new(Some(vec![]));
    let null = DescribeDelegationTokenRequest::new(None);
    assert!(empty.owners_list_empty());
    assert!(!null.owners_list_empty());
    for version in [1i16, 2, 3] {
        let mut empty_buf = BytesMut::new();
        encode_describe_delegation_token_request(&mut empty_buf, version, &empty).unwrap();
        let mut cur = empty_buf.as_ref();
        assert_eq!(
            decode_describe_delegation_token_request(&mut cur, version).unwrap(),
            empty
        );
        assert!(
            !cur.has_remaining(),
            "DescribeDelegationToken v{version} empty-owners leftover-empty; leftover {} bytes",
            cur.remaining()
        );
        let mut null_buf = BytesMut::new();
        encode_describe_delegation_token_request(&mut null_buf, version, &null).unwrap();
        let mut cur = null_buf.as_ref();
        assert_eq!(
            decode_describe_delegation_token_request(&mut cur, version).unwrap(),
            null
        );
        assert!(
            !cur.has_remaining(),
            "DescribeDelegationToken v{version} null-owners leftover-empty; leftover {} bytes",
            cur.remaining()
        );
        assert_ne!(
            empty_buf.as_ref(),
            null_buf.as_ref(),
            "v{version} empty Owners must not encode as null Owners"
        );
    }
}

#[test]
fn describe_delegation_token_top_level_error_code_is_at_bytes_0_1() {
    // Official v3 body: top-level ErrorCode INT16 first, then
    // compact Tokens, ThrottleTimeMs INT32 last. Measured
    // independently from Apache DescribeDelegationTokenResponse.json
    // and a kafka-protocol 0.18.0 broker encode (`features =
    // ["broker"]`) on leftover-empty fixture throttle 0, empty
    // Tokens, error DELEGATION_TOKEN_REQUEST_NOT_ALLOWED (64). Do
    // not assume bytes 0-1 from CreateDelegationToken (different
    // response, 37-byte empty-token body), RenewDelegationToken,
    // or ExpireDelegationToken (sibling API, independently
    // measured 15-byte leftover-empty body). Do not assume bytes
    // 4-5 from DescribeLogDirs / AssignReplicasToDirs /
    // PushTelemetry / GetTelemetrySubscriptions /
    // ListConfigResources / ListGroups, bytes 5-6 from
    // DescribeTopicPartitions / ShareGroupDescribe / DescribeGroups
    // / ConsumerGroupDescribe, bytes 7-8 from DeleteGroups after
    // GroupId, bytes 8-9 from DescribeShareGroupOffsets
    // first-group, bytes 12-13 from AlterReplicaLogDirs /
    // DescribeProducers first-partition, bytes 27-28 from
    // DescribeTopicPartitions first-partition, or bytes 45-46 from
    // AssignReplicasToDirs first-partition. Official JSON lists
    // no errorCodes; official handler writes
    // DELEGATION_TOKEN_REQUEST_NOT_ALLOWED (64) onto the
    // top-level field when allowTokenRequests fails.
    let empty = DescribeDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        vec![],
    );
    let mut buf = BytesMut::new();
    encode_describe_delegation_token_response(&mut buf, 3, &empty).unwrap();
    assert_eq!(
        buf.len(),
        8,
        "v3 leftover-empty body is top-level INT16 + empty Tokens + throttle INT32 + tagged"
    );
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v3 top-level ErrorCode must be the INT16 at bytes 0-1"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v3 ErrorCode is not after throttle at bytes 4-5"
    );
    let b5b = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5b, b6]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v3 ErrorCode is not a first-renewer / first-topic field at bytes 5-6"
    );
    assert!(
        buf.get(8).is_none(),
        "v3 leftover-empty body is 8 bytes and does not reach DeleteGroups / first-directory bytes 7-8 as a pair, nor bytes 8-9"
    );
    assert!(
        buf.get(12).is_none(),
        "v3 leftover-empty body is 8 bytes and does not reach bytes 12-13"
    );
    assert!(
        buf.get(27).is_none(),
        "v3 leftover-empty body is 8 bytes and does not reach bytes 27-28"
    );
    assert!(
        buf.get(45).is_none(),
        "v3 leftover-empty body is 8 bytes and does not reach bytes 45-46"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 0, "i16=64 must hit only at byte 0");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "i16=64 hits only at byte 0");
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_delegation_token_response(&mut cur, 3).unwrap(),
        empty
    );
    assert!(
        !cur.has_remaining(),
        "DescribeDelegationToken v3 empty-tokens body must be leftover-empty"
    );

    let resp = DescribeDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        vec![DescribedDelegationToken::new(
            "",
            "",
            "",
            "",
            0,
            0,
            0,
            "",
            vec![],
            vec![],
        )],
    );
    buf.clear();
    encode_describe_delegation_token_response(&mut buf, 3, &resp).unwrap();
    assert_eq!(
        buf.len(),
        40,
        "v3 one-default-token body stays leftover-empty at 40 bytes"
    );
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v3 top-level ErrorCode stays at bytes 0-1 when a token is present"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v3 ErrorCode is not after throttle at bytes 4-5"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 0, "i16=64 must hit only at byte 0");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "i16=64 hits only at byte 0");
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_delegation_token_response(&mut cur, 3).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeDelegationToken v3 one-token body must be leftover-empty"
    );
}

#[test]
fn describe_delegation_token_v1_is_classic_v2_omits_requester() {
    const REQ_V1_EMPTY: &[u8] = &[0x00, 0x00, 0x00, 0x00];
    const REQ_V1_NULL: &[u8] = &[0xff, 0xff, 0xff, 0xff];
    const REQ_V1_ONE: &[u8] = &[
        0x00, 0x00, 0x00, 0x01, 0x00, 0x04, 0x55, 0x73, 0x65, 0x72, 0x00, 0x01, 0x72,
    ];
    const REQ_V2_EMPTY: &[u8] = &[0x01, 0x00];
    const REQ_V2_NULL: &[u8] = &[0x00, 0x00];
    const REQ_V2_ONE: &[u8] = &[0x02, 0x05, 0x55, 0x73, 0x65, 0x72, 0x02, 0x72, 0x00, 0x00];
    const RESP_V1_64: &[u8] = &[0x00, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    const RESP_V2_64: &[u8] = &[0x00, 0x40, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00];
    let empty = DescribeDelegationTokenRequest::new(Some(vec![]));
    let null = DescribeDelegationTokenRequest::new(None);
    let one = DescribeDelegationTokenRequest::new(Some(vec![DescribeDelegationTokenOwner::new(
        "User", "r",
    )]));
    assert!(
        empty.owners_list_empty(),
        "Java ownersListEmpty is true for present empty Owners"
    );
    assert!(
        !null.owners_list_empty(),
        "Java ownersListEmpty is false when Owners is null"
    );
    assert!(
        !one.owners_list_empty(),
        "Java ownersListEmpty is false when Owners is non-empty"
    );
    assert!(
        !DescribeDelegationTokenRequest::default().owners_list_empty(),
        "Java Options default owners null is not ownersListEmpty"
    );
    let mut buf = BytesMut::new();
    encode_describe_delegation_token_request(&mut buf, 1, &empty).unwrap();
    assert_eq!(buf.as_ref(), REQ_V1_EMPTY);
    assert_eq!(buf.len(), 4, "v1 leftover-empty empty-owners is 4 bytes");
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_delegation_token_request(&mut cur, 1).unwrap(),
        empty
    );
    assert!(!cur.has_remaining(), "v1 empty-owners leftover-empty");
    buf.clear();
    encode_describe_delegation_token_request(&mut buf, 1, &null).unwrap();
    assert_eq!(buf.as_ref(), REQ_V1_NULL);
    assert_eq!(buf.len(), 4, "v1 leftover-empty null-owners is 4 bytes");
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_delegation_token_request(&mut cur, 1).unwrap(),
        null
    );
    assert!(!cur.has_remaining(), "v1 null-owners leftover-empty");
    buf.clear();
    encode_describe_delegation_token_request(&mut buf, 1, &one).unwrap();
    assert_eq!(buf.as_ref(), REQ_V1_ONE);
    assert_eq!(buf.len(), 13, "v1 leftover-empty one-owner is 13 bytes");
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_delegation_token_request(&mut cur, 1).unwrap(),
        one
    );
    assert!(!cur.has_remaining(), "v1 one-owner leftover-empty");
    buf.clear();
    encode_describe_delegation_token_request(&mut buf, 2, &empty).unwrap();
    assert_eq!(buf.as_ref(), REQ_V2_EMPTY);
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_delegation_token_request(&mut cur, 2).unwrap(),
        empty
    );
    assert!(!cur.has_remaining(), "v2 empty-owners leftover-empty");
    buf.clear();
    encode_describe_delegation_token_request(&mut buf, 2, &null).unwrap();
    assert_eq!(buf.as_ref(), REQ_V2_NULL);
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_delegation_token_request(&mut cur, 2).unwrap(),
        null
    );
    assert!(!cur.has_remaining(), "v2 null-owners leftover-empty");
    buf.clear();
    encode_describe_delegation_token_request(&mut buf, 2, &one).unwrap();
    assert_eq!(buf.as_ref(), REQ_V2_ONE);
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_delegation_token_request(&mut cur, 2).unwrap(),
        one
    );
    assert!(!cur.has_remaining(), "v2 one-owner leftover-empty");

    let empty_resp = DescribeDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        vec![],
    );
    buf.clear();
    encode_describe_delegation_token_response(&mut buf, 1, &empty_resp).unwrap();
    assert_eq!(buf.as_ref(), RESP_V1_64);
    assert_eq!(
        buf.len(),
        10,
        "v1 leftover-empty empty-Tokens error 64 is 10 bytes"
    );
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v1 top-level ErrorCode is the INT16 at bytes 0-1"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 0, "v1 i16=64 must hit only at byte 0");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "v1 i16=64 hits only at byte 0");
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_delegation_token_response(&mut cur, 1).unwrap(),
        empty_resp
    );
    assert!(!cur.has_remaining(), "v1 empty-Tokens leftover-empty");
    buf.clear();
    encode_describe_delegation_token_response(&mut buf, 2, &empty_resp).unwrap();
    assert_eq!(buf.as_ref(), RESP_V2_64);
    assert_eq!(
        buf.len(),
        8,
        "v2 leftover-empty empty-Tokens error 64 is 8 bytes"
    );
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 top-level ErrorCode is the INT16 at bytes 0-1"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 0, "v2 i16=64 must hit only at byte 0");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "v2 i16=64 hits only at byte 0");
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_delegation_token_response(&mut cur, 2).unwrap(),
        empty_resp
    );
    assert!(!cur.has_remaining(), "v2 empty-Tokens leftover-empty");

    let token = DescribedDelegationToken::new("", "", "User", "alice", 0, 0, 0, "", vec![], vec![]);
    let resp = DescribeDelegationTokenResponse::new(
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        vec![token],
    );
    buf.clear();
    encode_describe_delegation_token_response(&mut buf, 1, &resp).unwrap();
    assert_eq!(
        buf.len(),
        48,
        "v1 leftover-empty one-default-token is 48 bytes"
    );
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v1 top-level ErrorCode stays at bytes 0-1 when a token is present"
    );
    let mut cur = buf.as_ref();
    let got = decode_describe_delegation_token_response(&mut cur, 1).unwrap();
    assert!(!cur.has_remaining(), "v1 one-token leftover-empty");
    assert_eq!(
        got.tokens[0].token_requester_principal_type, "",
        "v1 decode fills requester empty"
    );
    assert_eq!(got.tokens[0].token_requester_principal_name, "");
    buf.clear();
    encode_describe_delegation_token_response(&mut buf, 2, &resp).unwrap();
    assert_eq!(
        buf.len(),
        38,
        "v2 leftover-empty one-default-token is 38 bytes"
    );
    let b0 = buf.first().copied().unwrap();
    let b1 = buf.get(1).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b0, b1]),
        crate::error::DELEGATION_TOKEN_REQUEST_NOT_ALLOWED,
        "v2 top-level ErrorCode stays at bytes 0-1 when a token is present"
    );
    let mut cur = buf.as_ref();
    let got = decode_describe_delegation_token_response(&mut cur, 2).unwrap();
    assert!(!cur.has_remaining(), "v2 one-token leftover-empty");
    assert_eq!(
        got.tokens[0].token_requester_principal_type, "",
        "v2 decode fills requester empty"
    );
    assert_eq!(got.tokens[0].token_requester_principal_name, "");
    buf.clear();
    encode_describe_delegation_token_response(&mut buf, 3, &resp).unwrap();
    let mut cur = buf.as_ref();
    let got = decode_describe_delegation_token_response(&mut cur, 3).unwrap();
    assert!(!cur.has_remaining(), "v3 one-token leftover-empty");
    assert_eq!(got.tokens[0].token_requester_principal_type, "User");
    assert_eq!(got.tokens[0].token_requester_principal_name, "alice");
}

#[test]
fn describe_delegation_token_does_not_speak_v0() {
    // kafka-protocol 0.18.0 VERSIONS.min = 1, VERSIONS.max = 3.
    // Kafka 4.0 validVersions is 1-3. This crate speaks 1–3.
    // Official 3.9.1 lists deprecated v0; that version is not
    // encoded. Official trunk removed v0. v4+ is not spoken.
    assert_eq!(crate::protocol::api_keys::pick_version(1, 3, 1, 3), Some(3));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 2, 1, 3), Some(2));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 1, 1, 3), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 1, 3), None);
    assert_eq!(crate::protocol::api_keys::pick_version(4, 4, 1, 3), None);
    let req = DescribeDelegationTokenRequest::new(None);
    let mut buf = BytesMut::new();
    let err = encode_describe_delegation_token_request(&mut buf, 0, &req).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v0 is not spoken, got {err}"
    );
    buf.clear();
    let err = encode_describe_delegation_token_request(&mut buf, 4, &req).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v4 is not spoken, got {err}"
    );
    buf.clear();
    encode_describe_delegation_token_request(&mut buf, 3, &req).unwrap();
    assert_eq!(
        buf.len(),
        2,
        "v3 leftover-empty null-owners request has no extra field after Owners"
    );
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_delegation_token_request(&mut cur, 3).unwrap(),
        req
    );
    assert!(
        !cur.has_remaining(),
        "v3 request must be leftover-empty; a later-version field would leave leftover"
    );
}
