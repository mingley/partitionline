use super::*;
use crate::protocol::admin::groups::{encode_list_groups_filters, encode_list_groups_request};
use crate::protocol::admin::topic_partitions::{
    encode_describe_topic_partitions_names, encode_describe_topic_partitions_request,
    TopicPartitionCursor,
};
use crate::protocol::admin::transactions::{
    encode_list_transactions_request_with_pattern, encode_list_transactions_states,
};
use std::collections::HashMap;

#[test]
fn describe_user_scram_credentials_response_error_counts_matches_java() {
    let empty = DescribeUserScramCredentialsResponse::error(0, 0);
    assert!(empty.error_counts().is_empty());
    let top_only = DescribeUserScramCredentialsResponse::error(crate::error::NOT_CONTROLLER, 0);
    assert!(
        top_only.error_counts().is_empty(),
        "Java counts results only, not the top-level errorCode"
    );
    let counts = DescribeUserScramCredentialsResponse::new(
        0,
        None,
        vec![
            DescribeUserScramCredentialsResult::error(0),
            DescribeUserScramCredentialsResult::error(crate::error::RESOURCE_NOT_FOUND),
            DescribeUserScramCredentialsResult::error(0),
        ],
    )
    .error_counts();
    assert_eq!(
        counts,
        HashMap::from([(0, 2), (crate::error::RESOURCE_NOT_FOUND, 1),])
    );
    assert!(DescribeUserScramCredentialsResponse::should_client_throttle(0));
    assert!(DescribeUserScramCredentialsResponse::should_client_throttle(1));
}

#[test]
fn alter_user_scram_credentials_response_error_counts_matches_java() {
    assert!(AlterUserScramCredentialsResponse::error_counts(&[]).is_empty());
    let counts = AlterUserScramCredentialsResponse::error_counts(&[
        AlterUserScramCredentialsResult::error("ok", 0),
        AlterUserScramCredentialsResult::error("dup", crate::error::DUPLICATE_RESOURCE),
        AlterUserScramCredentialsResult::error("ok2", 0),
    ]);
    assert_eq!(
        counts,
        HashMap::from([(0, 2), (crate::error::DUPLICATE_RESOURCE, 1),])
    );
    assert!(AlterUserScramCredentialsResponse::should_client_throttle(0));
    assert!(AlterUserScramCredentialsResponse::should_client_throttle(1));
}

#[test]
fn alter_user_scram_credentials_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 AlterUserScramCredentialsResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on spoken v0; first field). Official Java
    // AlterUserScramCredentialsResponse.throttleTimeMs /
    // maybeSetThrottleTimeMs set / read it.
    // AlterUserScramCredentialsRequest.getErrorResponse leaves
    // ThrottleTimeMs at the JSON default (does not set the
    // argument). encode_alter_user_scram_credentials_response still
    // writes 0. There is no top-level ErrorCode. Empty-Results only
    // one version. This crate speaks v0 only. This is not
    // UpdateFeatures ThrottleTimeMs.
    let results: Vec<AlterUserScramCredentialsResult> = vec![];
    let mut buf = BytesMut::new();
    encode_alter_user_scram_credentials_response_with_throttle(&mut buf, &results, 3_600_000)
        .unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_alter_user_scram_credentials_response(&mut cur).unwrap();
    assert_eq!(decoded, results);
    assert_eq!(throttle, 3_600_000);
    assert!(
        cur.is_empty(),
        "AlterUserScramCredentials v0 ThrottleTimeMs leftover-empty"
    );

    let mut with = BytesMut::new();
    encode_alter_user_scram_credentials_response_with_throttle(&mut with, &results, 3_600_000)
        .unwrap();
    let mut zero = BytesMut::new();
    encode_alter_user_scram_credentials_response_with_throttle(&mut zero, &results, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_alter_user_scram_credentials_response(&mut conv, &results).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_alter_user_scram_credentials_response still writes ThrottleTimeMs 0"
    );
}

#[test]
fn alter_user_scram_credentials_request_round_trips() {
    let deletions = vec![ScramCredentialDeletion {
        name: "alice".into(),
        mechanism: 1,
    }];
    let upsertions = vec![ScramCredentialUpsertion {
        name: "bob".into(),
        mechanism: 2,
        iterations: 4096,
        salt: vec![1, 2, 3, 4],
        salted_password: vec![9, 8, 7],
    }];
    let mut buf = BytesMut::new();
    encode_alter_user_scram_credentials_request(&mut buf, &deletions, &upsertions).unwrap();
    let mut cur = &buf[..];
    let (decoded_deletions, decoded_upsertions) =
        decode_alter_user_scram_credentials_request(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded_deletions, deletions);
    assert_eq!(decoded_upsertions, upsertions);
}

#[test]
fn alter_user_scram_credentials_response_round_trips() {
    let results = vec![
        AlterUserScramCredentialsResult {
            user: "alice".into(),
            error_code: 0,
            error_message: None,
        },
        AlterUserScramCredentialsResult {
            user: "bob".into(),
            error_code: 3,
            error_message: Some("busy".into()),
        },
    ];
    let mut buf = BytesMut::new();
    encode_alter_user_scram_credentials_response_with_throttle(&mut buf, &results, 12).unwrap();
    let mut cur = &buf[..];
    let (decoded, throttle) = decode_alter_user_scram_credentials_response(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, results);
    assert_eq!(throttle, 12);
}

#[test]
fn alter_user_scram_credentials_v0_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes the
    // request; broker encodes the response). Apache JSON api 51 v0 is
    // flexible, no timeout, no top-level response error.
    const REQ: &[u8] = &[
        0x02, 0x08, 0x6f, 0x6c, 0x64, 0x75, 0x73, 0x65, 0x72, 0x02, 0x00, 0x02, 0x06, 0x61, 0x6c,
        0x69, 0x63, 0x65, 0x01, 0x00, 0x00, 0x10, 0x00, 0x0b, 0x64, 0x75, 0x6d, 0x6d, 0x79, 0x2d,
        0x73, 0x61, 0x6c, 0x74, 0x0d, 0x64, 0x75, 0x6d, 0x6d, 0x79, 0x2d, 0x73, 0x61, 0x6c, 0x74,
        0x65, 0x64, 0x00, 0x00,
    ];
    const RESP_41: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x06, 0x61, 0x6c, 0x69, 0x63, 0x65, 0x00, 0x29, 0x0f, 0x4e,
        0x6f, 0x74, 0x20, 0x63, 0x6f, 0x6e, 0x74, 0x72, 0x6f, 0x6c, 0x6c, 0x65, 0x72, 0x00, 0x00,
    ];
    let deletions = vec![ScramCredentialDeletion {
        name: "olduser".into(),
        mechanism: SCRAM_SHA_512,
    }];
    let upsertions = vec![ScramCredentialUpsertion {
        name: "alice".into(),
        mechanism: SCRAM_SHA_256,
        iterations: 4096,
        salt: b"dummy-salt".to_vec(),
        salted_password: b"dummy-salted".to_vec(),
    }];
    let mut buf = BytesMut::new();
    encode_alter_user_scram_credentials_request(&mut buf, &deletions, &upsertions).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = vec![AlterUserScramCredentialsResult {
        user: "alice".into(),
        error_code: crate::error::NOT_CONTROLLER,
        error_message: Some("Not controller".into()),
    }];
    buf.clear();
    encode_alter_user_scram_credentials_response(&mut buf, &resp).unwrap();
    assert_eq!(&buf[..], RESP_41);
}

#[test]
fn alter_user_scram_credentials_v0_roundtrip_is_leftover_empty() {
    let deletions = vec![ScramCredentialDeletion {
        name: "olduser".into(),
        mechanism: SCRAM_SHA_512,
    }];
    let upsertions = vec![ScramCredentialUpsertion {
        name: "alice".into(),
        mechanism: SCRAM_SHA_256,
        iterations: 4096,
        salt: b"dummy-salt".to_vec(),
        salted_password: b"dummy-salted".to_vec(),
    }];
    let mut buf = BytesMut::new();
    encode_alter_user_scram_credentials_request(&mut buf, &deletions, &upsertions).unwrap();
    let mut cur = &buf[..];
    let (got_del, got_up) = decode_alter_user_scram_credentials_request(&mut cur).unwrap();
    assert_eq!(got_del, deletions);
    assert_eq!(got_up, upsertions);
    assert!(
        !cur.has_remaining(),
        "AlterUserScramCredentials v0 request must be leftover-empty"
    );

    let resp = vec![
        AlterUserScramCredentialsResult {
            user: "olduser".into(),
            error_code: 0,
            error_message: None,
        },
        AlterUserScramCredentialsResult {
            user: "alice".into(),
            error_code: 0,
            error_message: None,
        },
    ];
    buf.clear();
    encode_alter_user_scram_credentials_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    let (decoded, ..) = decode_alter_user_scram_credentials_response(&mut cur).unwrap();
    assert_eq!(decoded, resp);
    assert!(
        !cur.has_remaining(),
        "AlterUserScramCredentials v0 response must be leftover-empty"
    );

    let results = AlterUserScramCredentialsResult::error_results(
        &deletions,
        &upsertions,
        crate::error::NOT_CONTROLLER,
    );
    assert_eq!(
        results,
        vec![
            AlterUserScramCredentialsResult::error("alice", crate::error::NOT_CONTROLLER),
            AlterUserScramCredentialsResult::error("olduser", crate::error::NOT_CONTROLLER),
        ]
    );
    let first = results.first().expect("error user");
    assert_eq!(first.user(), "alice");
    assert_eq!(first.error_code(), crate::error::NOT_CONTROLLER);
    assert!(first.error_message().is_none());
    let dup = AlterUserScramCredentialsResult::error_results(
        &[ScramCredentialDeletion {
            name: "z".into(),
            mechanism: SCRAM_SHA_512,
        }],
        &[
            ScramCredentialUpsertion {
                name: "alice".into(),
                mechanism: SCRAM_SHA_256,
                iterations: 4096,
                salt: Vec::new(),
                salted_password: Vec::new(),
            },
            ScramCredentialUpsertion {
                name: "alice".into(),
                mechanism: SCRAM_SHA_512,
                iterations: 4096,
                salt: Vec::new(),
                salted_password: Vec::new(),
            },
        ],
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
    );
    assert_eq!(
        dup.iter()
            .map(AlterUserScramCredentialsResult::user)
            .collect::<Vec<_>>(),
        vec!["alice", "z"]
    );
    buf.clear();
    encode_alter_user_scram_credentials_response(&mut buf, &results).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_alter_user_scram_credentials_response(&mut cur).unwrap();
    assert_eq!(decoded, results);
    assert!(
        !cur.has_remaining(),
        "AlterUserScramCredentials getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}

#[test]
fn alter_user_scram_credentials_not_controller_is_after_user() {
    // Official v0 body: throttle INT32, compact Results[], then each
    // result is compact User then ErrorCode INT16. Verified from Apache
    // AlterUserScramCredentialsResponse.json and kafka-protocol 0.18.0.
    // Not copied from UpdateFeatures (top-level 41 at bytes 4-5).
    let resp = vec![AlterUserScramCredentialsResult {
        user: "alice".into(),
        error_code: crate::error::NOT_CONTROLLER,
        error_message: Some("Not controller".into()),
    }];
    let mut buf = BytesMut::new();
    encode_alter_user_scram_credentials_response(&mut buf, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_CONTROLLER,
        "v0 has no top-level error; bytes 4-5 are compact array/user, not 41"
    );
    let b11 = buf.get(11).copied().unwrap();
    let b12 = buf.get(12).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b11, b12]),
        crate::error::NOT_CONTROLLER,
        "v0 41 is the first result ErrorCode after throttle, results len, and User"
    );
    let mut cur = &buf[..];
    let (decoded, ..) = decode_alter_user_scram_credentials_response(&mut cur).unwrap();
    assert_eq!(decoded, resp);
    assert!(
        !cur.has_remaining(),
        "AlterUserScramCredentials v0 NOT_CONTROLLER must be leftover-empty"
    );
}

#[test]
fn borrowed_filter_names_match_owned_names() {
    let owned = vec!["Stable".to_string(), "Empty".to_string()];
    let borrowed = ["Stable", "Empty"];
    let types_owned = vec!["Classic".to_string()];
    let types_borrowed = ["Classic"];
    let mut expected = BytesMut::new();
    let mut got = BytesMut::new();
    encode_describe_user_scram_credentials_request(&mut expected, Some(&owned)).unwrap();
    encode_describe_user_scram_credentials_ids(&mut got, Some(&borrowed)).unwrap();
    assert_eq!(got.as_ref(), expected.as_ref(), "scram users");
    expected.clear();
    got.clear();
    encode_describe_user_scram_credentials_request(&mut expected, None).unwrap();
    encode_describe_user_scram_credentials_ids::<&str>(&mut got, None).unwrap();
    assert_eq!(got.as_ref(), expected.as_ref(), "scram null users");
    for version in [0_i16, 1, 2] {
        expected.clear();
        got.clear();
        encode_list_transactions_request_with_pattern(
            &mut expected,
            version,
            &owned,
            &[7],
            -1,
            None,
        )
        .unwrap();
        encode_list_transactions_states(&mut got, version, &borrowed, &[7], -1, None).unwrap();
        assert_eq!(
            got.as_ref(),
            expected.as_ref(),
            "list transactions {version}"
        );
    }
    for version in [0_i16, 4, 5] {
        expected.clear();
        got.clear();
        encode_list_groups_request(&mut expected, version, &owned, &types_owned).unwrap();
        encode_list_groups_filters(&mut got, version, &borrowed, &types_borrowed).unwrap();
        assert_eq!(got.as_ref(), expected.as_ref(), "list groups {version}");
    }
    let cursor = TopicPartitionCursor {
        topic_name: "orders".into(),
        partition_index: 1,
    };
    expected.clear();
    got.clear();
    encode_describe_topic_partitions_request(&mut expected, &owned, 2000, Some(&cursor)).unwrap();
    encode_describe_topic_partitions_names(&mut got, &borrowed, 2000, Some(&cursor)).unwrap();
    assert_eq!(got.as_ref(), expected.as_ref(), "describe topic partitions");
}

#[test]
fn describe_user_scram_credentials_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 DescribeUserScramCredentialsResponse.json
    // ThrottleTimeMs is versions 0+ (INT32 on spoken v0; first
    // field). Official Java
    // DescribeUserScramCredentialsRequest.getErrorResponse /
    // DescribeUserScramCredentialsResponse.throttleTimeMs set / read
    // it. Encode writes
    // DescribeUserScramCredentialsResponse.throttle_time_ms (JSON
    // default 0; DescribeUserScramCredentialsResponse::new /
    // DescribeUserScramCredentialsResponse::error fill 0).
    // shouldClientThrottle is always true. Empty-Results only one
    // version. Top-level ErrorCode is at bytes 4–5. This crate
    // speaks v0 only. This is not AlterUserScramCredentials
    // ThrottleTimeMs.
    let zero = DescribeUserScramCredentialsResponse::new(0, None, vec![]);
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    let mut buf = BytesMut::new();
    encode_describe_user_scram_credentials_response(&mut buf, &with).unwrap();
    let mut cur = buf.as_ref();
    let got = decode_describe_user_scram_credentials_response(&mut cur).unwrap();
    assert_eq!(got, with);
    assert_eq!(got.throttle_time_ms, 3_600_000);
    assert_eq!(got.throttle_time_ms(), 3_600_000);
    assert!(
        cur.is_empty(),
        "DescribeUserScramCredentials v0 ThrottleTimeMs leftover-empty"
    );

    let mut with_buf = BytesMut::new();
    encode_describe_user_scram_credentials_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_describe_user_scram_credentials_response(&mut zero_buf, &zero).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "DescribeUserScramCredentialsResponse::new still fills ThrottleTimeMs 0"
    );
    let err = DescribeUserScramCredentialsResponse::error(crate::error::NOT_CONTROLLER, 0);
    assert_eq!(
        err.throttle_time_ms, 0,
        "DescribeUserScramCredentialsResponse::error still fills ThrottleTimeMs 0"
    );
}

#[test]
fn describe_user_scram_credentials_request_round_trips() {
    let users = vec!["alice".to_string(), "bob".to_string()];
    for listed in [None, Some(users.as_slice())] {
        let mut buf = BytesMut::new();
        encode_describe_user_scram_credentials_request(&mut buf, listed).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_describe_user_scram_credentials_request(&mut cur).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded.as_deref(), listed);
    }
}

#[test]
fn describe_user_scram_credentials_response_round_trips() {
    let response = DescribeUserScramCredentialsResponse {
        throttle_time_ms: 12,
        error_code: 0,
        error_message: Some("listed".into()),
        results: vec![
            DescribeUserScramCredentialsResult {
                user: "alice".into(),
                error_code: 0,
                error_message: None,
                credential_infos: vec![
                    ScramCredentialInfo::new(1, 4096),
                    ScramCredentialInfo::new(2, 8192),
                ],
            },
            DescribeUserScramCredentialsResult {
                user: "bob".into(),
                error_code: 3,
                error_message: Some("busy".into()),
                credential_infos: Vec::new(),
            },
        ],
    };
    let mut buf = BytesMut::new();
    encode_describe_user_scram_credentials_response(&mut buf, &response).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_describe_user_scram_credentials_response(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, response);
}

#[test]
fn describe_user_scram_credentials_v0_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes the
    // request; broker encodes the response). Apache JSON api 50
    // validVersions 0, flexibleVersions 0+. This crate targets v0.
    // Not copied from AlterUserScramCredentials (no top-level error;
    // 41 after compact User at 11-12) or ListTransactions (16 at
    // bytes 4-5, different fields after the INT16).
    const REQ: &[u8] = &[0x02, 0x06, 0x61, 0x6c, 0x69, 0x63, 0x65, 0x00, 0x00];
    const RESP_41: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x29, 0x0f, 0x4e, 0x6f, 0x74, 0x20, 0x63, 0x6f, 0x6e, 0x74,
        0x72, 0x6f, 0x6c, 0x6c, 0x65, 0x72, 0x01, 0x00,
    ];
    let users = vec!["alice".to_string()];
    let mut buf = BytesMut::new();
    encode_describe_user_scram_credentials_request(&mut buf, Some(&users)).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = DescribeUserScramCredentialsResponse::new(
        crate::error::NOT_CONTROLLER,
        Some("Not controller".into()),
        Vec::new(),
    );
    buf.clear();
    encode_describe_user_scram_credentials_response(&mut buf, &resp).unwrap();
    assert_eq!(&buf[..], RESP_41);
}

#[test]
fn describe_user_scram_credentials_v0_roundtrip_is_leftover_empty() {
    let users = vec!["alice".to_string(), "bob".to_string()];
    let mut buf = BytesMut::new();
    encode_describe_user_scram_credentials_request(&mut buf, Some(&users)).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_user_scram_credentials_request(&mut cur).unwrap(),
        Some(users)
    );
    assert!(
        !cur.has_remaining(),
        "DescribeUserScramCredentials v0 request must be leftover-empty"
    );

    buf.clear();
    encode_describe_user_scram_credentials_request(&mut buf, None).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_user_scram_credentials_request(&mut cur).unwrap(),
        None
    );
    assert!(
        !cur.has_remaining(),
        "DescribeUserScramCredentials v0 null Users request must be leftover-empty"
    );

    let resp = DescribeUserScramCredentialsResponse::new(
        0,
        None,
        vec![DescribeUserScramCredentialsResult {
            user: "alice".into(),
            error_code: 0,
            error_message: None,
            credential_infos: vec![ScramCredentialInfo {
                mechanism: SCRAM_SHA_256,
                iterations: 4096,
            }],
        }],
    );
    buf.clear();
    encode_describe_user_scram_credentials_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_user_scram_credentials_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeUserScramCredentials v0 response must be leftover-empty"
    );
}

#[test]
fn describe_user_scram_credentials_not_controller_is_at_bytes_4_5() {
    // Official v0 body: throttle INT32, then top-level ErrorCode
    // INT16. Measured from Apache DescribeUserScramCredentialsResponse.json
    // and an independent kafka-protocol 0.18.0 broker encode.
    // Not copied from AlterUserScramCredentials (41 after compact
    // User at 11-12) or ListTransactions (same byte offset, different
    // fields after the INT16).
    let resp = DescribeUserScramCredentialsResponse::new(
        crate::error::NOT_CONTROLLER,
        Some("Not controller".into()),
        Vec::new(),
    );
    let mut buf = BytesMut::new();
    encode_describe_user_scram_credentials_response(&mut buf, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_CONTROLLER,
        "v0 throttle then top-level error must be 41 at bytes 4-5"
    );
    let b11 = buf.get(11).copied().unwrap();
    let b12 = buf.get(12).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b11, b12]),
        crate::error::NOT_CONTROLLER,
        "v0 41 is not a first-result ErrorCode after compact User"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_user_scram_credentials_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeUserScramCredentials v0 NOT_CONTROLLER must be leftover-empty"
    );
}

#[test]
fn describe_user_scram_credentials_get_error_response_does_not_copy_names() {
    let users = ["alice", "bob"];
    let err = DescribeUserScramCredentialsResponse::error(
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        users.len(),
    );
    assert_eq!(err.error_code(), crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert!(err.error_message().is_none());
    assert_eq!(err.results().len(), 2);
    let first = err.results().first().expect("first result");
    assert_eq!(first.user(), "");
    assert_ne!(first.user(), "alice", "getErrorResponse must not copy User");
    assert_eq!(
        first.error_code(),
        crate::error::CLUSTER_AUTHORIZATION_FAILED
    );
    assert!(first.error_message().is_none());
    assert!(first.credential_infos().is_empty());
    assert_eq!(
        err.results(),
        DescribeUserScramCredentialsResult::error_results(
            2,
            crate::error::CLUSTER_AUTHORIZATION_FAILED,
        )
    );
    let mut buf = BytesMut::new();
    encode_describe_user_scram_credentials_response(&mut buf, &err).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_user_scram_credentials_response(&mut cur).unwrap(),
        err
    );
    assert!(
        !cur.has_remaining(),
        "DescribeUserScramCredentials getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    let empty =
        DescribeUserScramCredentialsResponse::error(crate::error::CLUSTER_AUTHORIZATION_FAILED, 0);
    assert!(empty.results().is_empty());
    buf.clear();
    encode_describe_user_scram_credentials_response(&mut buf, &empty).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_user_scram_credentials_response(&mut cur).unwrap(),
        empty
    );
    assert!(
        !cur.has_remaining(),
        "DescribeUserScramCredentials n=0 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}
