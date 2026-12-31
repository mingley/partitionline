use super::*;
use std::collections::HashMap;

fn leftover_describe_client_quotas_error_response(version: i16, cur: &[u8]) {
    let msg = match version {
        0 => "DescribeClientQuotas v0 Request.getErrorResponse leftover-empty",
        1 => "DescribeClientQuotas v1 Request.getErrorResponse leftover-empty",
        _ => "DescribeClientQuotas Request.getErrorResponse leftover-empty",
    };
    assert!(cur.is_empty(), "{msg}; leftover {} bytes", cur.len());
}

fn leftover_alter_client_quotas_error_response(version: i16, empty: bool, cur: &[u8]) {
    let msg = match (version, empty) {
        (0, false) => "AlterClientQuotas v0 Request.getErrorResponse leftover-empty",
        (1, false) => "AlterClientQuotas v1 Request.getErrorResponse leftover-empty",
        (0, true) => "AlterClientQuotas v0 empty Request.getErrorResponse leftover-empty",
        (1, true) => "AlterClientQuotas v1 empty Request.getErrorResponse leftover-empty",
        _ => "AlterClientQuotas Request.getErrorResponse leftover-empty",
    };
    assert!(cur.is_empty(), "{msg}; leftover {} bytes", cur.len());
}

#[test]
fn alter_client_quotas_response_error_counts_matches_java() {
    assert!(AlterClientQuotasResponse::error_counts(&[]).is_empty());
    let counts = AlterClientQuotasResponse::error_counts(&[
        ClientQuotaAlterationResult::error([], 0),
        ClientQuotaAlterationResult::error([], crate::error::INVALID_REQUEST),
        ClientQuotaAlterationResult::error([], 0),
    ]);
    assert_eq!(
        counts,
        HashMap::from([(0, 2), (crate::error::INVALID_REQUEST, 1),])
    );
}

#[test]
fn alter_client_quotas_from_quota_entities_matches_java() {
    // Java AlterClientQuotasResponse.fromQuotaEntities: iterate
    // entities, copy ClientQuotaEntity.entries into EntityData,
    // ErrorCode/ErrorMessage from ApiError. throttleTimeMs unused.
    let empty = AlterClientQuotasResponse::from_quota_entities(std::iter::empty::<(
        Vec<(&str, Option<&str>)>,
        crate::error::ApiError,
    )>());
    assert!(empty.is_empty());

    let alice = ClientQuotaEntity::new(ClientQuotaEntity::USER, Some("alice".into()));
    let app = ClientQuotaEntity::new(ClientQuotaEntity::CLIENT_ID, Some("app".into()));
    let bob = ClientQuotaEntity::new(ClientQuotaEntity::USER, Some("bob".into()));
    let default_user = ClientQuotaEntity::new(ClientQuotaEntity::USER, None);
    let denied =
        crate::error::ApiError::from_code(crate::error::INVALID_REQUEST, Some("no".into()));
    let none = crate::error::ApiError::NONE;
    let auth = crate::error::ApiError::from_code(crate::error::CLUSTER_AUTHORIZATION_FAILED, None);
    let results = AlterClientQuotasResponse::from_quota_entities([
        (
            vec![
                (ClientQuotaEntity::USER, Some("alice")),
                (ClientQuotaEntity::CLIENT_ID, Some("app")),
                (ClientQuotaEntity::USER, Some("bob")),
            ],
            denied,
        ),
        (vec![(ClientQuotaEntity::USER, None)], none),
        (vec![(ClientQuotaEntity::USER, Some("alice"))], auth),
    ]);
    assert_eq!(
        results,
        vec![
            ClientQuotaAlterationResult {
                error_code: crate::error::INVALID_REQUEST,
                error_message: Some("no".into()),
                entity: vec![alice.clone(), app, bob],
            },
            ClientQuotaAlterationResult {
                error_code: 0,
                error_message: None,
                entity: vec![default_user],
            },
            ClientQuotaAlterationResult {
                error_code: crate::error::CLUSTER_AUTHORIZATION_FAILED,
                error_message: None,
                entity: vec![alice.clone()],
            },
        ]
    );
    let via_error = ClientQuotaAlterationResult::error(vec![alice], crate::error::INVALID_REQUEST);
    assert!(via_error.error_message().is_none());
    assert_ne!(
        results.first().expect("denied entry"),
        &via_error,
        "fromQuotaEntities copies ApiError.message; getErrorResponse leaves it null"
    );
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_alter_client_quotas_response(&mut buf, version, &results).unwrap();
        let mut cur = buf.as_ref();
        assert_eq!(
            decode_alter_client_quotas_response(&mut cur, version)
                .unwrap()
                .0,
            results
        );
        assert!(
            !cur.has_remaining(),
            "AlterClientQuotas v{version} fromQuotaEntities leftover-empty; leftover {} bytes",
            cur.remaining()
        );
        buf.clear();
        encode_alter_client_quotas_response(&mut buf, version, &empty).unwrap();
        let mut cur = buf.as_ref();
        assert_eq!(
            decode_alter_client_quotas_response(&mut cur, version)
                .unwrap()
                .0,
            empty
        );
        assert!(
            !cur.has_remaining(),
            "AlterClientQuotas v{version} fromQuotaEntities empty leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
}

#[test]
fn alter_client_quotas_request_entries_matches_java() {
    // Java AlterClientQuotasRequest.entries: HashMap.put last-wins on
    // EntityType, ArrayList ops, remove → null Op value.
    assert!(AlterClientQuotasRequest::entries(&[]).is_empty());
    let leftover_remove = ClientQuotaOp {
        key: "producer_byte_rate".into(),
        value: 99.0,
        remove: true,
    };
    let first_user = ClientQuotaEntity::new(ClientQuotaEntity::USER, Some("alice".into()));
    let later_user = ClientQuotaEntity::new(ClientQuotaEntity::USER, Some("bob".into()));
    let client = ClientQuotaEntity::new(ClientQuotaEntity::CLIENT_ID, Some("app".into()));
    let default_user = ClientQuotaEntity::new(ClientQuotaEntity::USER, None);
    let set = ClientQuotaOp::set("producer_byte_rate", 1024.0);
    let later_set = ClientQuotaOp::set("producer_byte_rate", 2048.0);
    let raw = vec![
        ClientQuotaAlteration::new(
            vec![first_user, client.clone(), later_user.clone()],
            vec![set.clone(), leftover_remove, later_set.clone()],
        ),
        ClientQuotaAlteration::new(vec![default_user.clone()], vec![ClientQuotaOp::remove("k")]),
    ];
    let entries = AlterClientQuotasRequest::entries(&raw);
    assert_eq!(
        entries,
        vec![
            ClientQuotaAlteration::new(
                vec![later_user, client],
                vec![set, ClientQuotaOp::remove("producer_byte_rate"), later_set],
            ),
            ClientQuotaAlteration::new(vec![default_user], vec![ClientQuotaOp::remove("k")]),
        ]
    );
    assert_eq!(
        entries.first().map(|e| e.ops.len()),
        Some(3),
        "duplicate Op keys are kept"
    );
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_alter_client_quotas_request(&mut buf, version, &entries, false).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, validate_only) =
            decode_alter_client_quotas_request(&mut cur, version).unwrap();
        assert_eq!(decoded, entries);
        assert!(!validate_only);
        assert!(
            !cur.has_remaining(),
            "AlterClientQuotas v{version} entries leftover-empty; leftover {} bytes",
            cur.remaining()
        );
        buf.clear();
        encode_alter_client_quotas_request(&mut buf, version, &[], false).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, validate_only) =
            decode_alter_client_quotas_request(&mut cur, version).unwrap();
        assert!(decoded.is_empty());
        assert!(!validate_only);
        assert!(
            !cur.has_remaining(),
            "AlterClientQuotas v{version} entries empty leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
}

#[test]
fn alter_client_quotas_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 AlterClientQuotasResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on spoken v0–v1; first field). Official
    // Java AlterClientQuotasResponse constructor / throttleTimeMs /
    // maybeSetThrottleTimeMs set / read it.
    // AlterClientQuotasRequest.getErrorResponse sets throttleTimeMs
    // from the argument. fromQuotaEntities also sets it; crate
    // from_quota_entities leaves throttle unused.
    // encode_alter_client_quotas_response still writes 0. Empty-Entries
    // v0 != v1 (classic vs compact+tagged). There is no top-level
    // ErrorCode. This crate speaks 0–1. This is not
    // DescribeUserScramCredentials ThrottleTimeMs.
    let results: Vec<ClientQuotaAlterationResult> = vec![];
    for version in [0, 1] {
        let mut buf = BytesMut::new();
        encode_alter_client_quotas_response_with_throttle(&mut buf, version, &results, 3_600_000)
            .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_alter_client_quotas_response(&mut cur, version).unwrap();
        assert_eq!(decoded, results);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "AlterClientQuotas v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with = BytesMut::new();
    encode_alter_client_quotas_response_with_throttle(&mut with, 0, &results, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_alter_client_quotas_response_with_throttle(&mut zero, 0, &results, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_alter_client_quotas_response(&mut conv, 0, &results).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_alter_client_quotas_response still writes ThrottleTimeMs 0"
    );

    let mut v1_with = BytesMut::new();
    encode_alter_client_quotas_response_with_throttle(&mut v1_with, 1, &results, 3_600_000)
        .unwrap();
    assert_ne!(
        &with[..],
        &v1_with[..],
        "v1 adds compact arrays/strings plus tagged fields"
    );
}

#[test]
fn alter_client_quotas_error_response_matches_named_results() {
    let entries = [
        ClientQuotaAlteration::new(
            vec![
                ClientQuotaEntity::new(ClientQuotaEntity::USER, Some("alice".into())),
                ClientQuotaEntity::new(ClientQuotaEntity::CLIENT_ID, None),
            ],
            vec![ClientQuotaOp::set("producer_byte_rate", 1000.0)],
        ),
        ClientQuotaAlteration::new(
            vec![ClientQuotaEntity::new(
                ClientQuotaEntity::IP,
                Some("10.0.0.1".into()),
            )],
            vec![ClientQuotaOp::remove("request_percentage")],
        ),
    ];
    for version in [0_i16, 1] {
        for throttle in [0_i32, 12] {
            let results = ClientQuotaAlterationResult::error_results(
                &entries,
                crate::error::CLUSTER_AUTHORIZATION_FAILED,
            );
            let mut expected = BytesMut::new();
            encode_alter_client_quotas_response_with_throttle(
                &mut expected,
                version,
                &results,
                throttle,
            )
            .unwrap();
            let mut got = BytesMut::new();
            AlterClientQuotasRequest::error_response(
                &mut got,
                version,
                &entries,
                crate::error::CLUSTER_AUTHORIZATION_FAILED,
                throttle,
            )
            .unwrap();
            assert_eq!(
                got.as_ref(),
                expected.as_ref(),
                "version {version} throttle {throttle}"
            );
        }
    }
    let mut empty = BytesMut::new();
    AlterClientQuotasRequest::error_response(&mut empty, 1, &[], 41, 1).unwrap();
    let mut expected_empty = BytesMut::new();
    encode_alter_client_quotas_response_with_throttle(&mut expected_empty, 1, &[], 1).unwrap();
    assert_eq!(empty.as_ref(), expected_empty.as_ref());
    assert!(
        AlterClientQuotasRequest::error_response(&mut BytesMut::new(), 2, &entries, 41, 0).is_err()
    );
}

#[test]
fn alter_client_quotas_request_error_response_matches_java() {
    // Java 4.0 AlterClientQuotasRequest.getErrorResponse copies
    // entity type/name from each request entry and sets
    // ThrottleTimeMs from the argument. Request ops are not copied.
    // ErrorMessage stays JSON-null. Official Java
    // AlterClientQuotasRequest.getErrorResponse. Convenience encode
    // still writes ThrottleTimeMs 0. This crate speaks 0–1. This is
    // not error_result leftover / from_quota_entities leftover /
    // entries leftover / ThrottleTimeMs leftover.
    let entries = [
        ClientQuotaAlteration::new(
            vec![ClientQuotaEntity::new("user", Some("alice".into()))],
            vec![ClientQuotaOp::set("producer_byte_rate", 1024.0)],
        ),
        ClientQuotaAlteration::new(
            vec![ClientQuotaEntity::new("user", Some("carol".into()))],
            vec![],
        ),
    ];
    let err = ClientQuotaAlterationResult::error_results(&entries, crate::error::NOT_CONTROLLER);
    assert_eq!(err.len(), 2);
    assert!(err.iter().all(|r| r.error_message.is_none()));
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        AlterClientQuotasRequest::error_response(
            &mut buf,
            version,
            &entries,
            crate::error::NOT_CONTROLLER,
            3_600_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_alter_client_quotas_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert_eq!(throttle, 3_600_000);
        leftover_alter_client_quotas_error_response(version, false, cur);
    }

    for version in [0_i16, 1] {
        let mut expected = BytesMut::new();
        encode_alter_client_quotas_response_with_throttle(&mut expected, version, &err, 3_600_000)
            .unwrap();
        let mut got = BytesMut::new();
        AlterClientQuotasRequest::error_response(
            &mut got,
            version,
            &entries,
            crate::error::NOT_CONTROLLER,
            3_600_000,
        )
        .unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "AlterClientQuotas v{version} getErrorResponse must match with_throttle encode"
        );
    }

    let mut conv = BytesMut::new();
    encode_alter_client_quotas_response(&mut conv, 0, &err).unwrap();
    let mut zero = BytesMut::new();
    encode_alter_client_quotas_response_with_throttle(&mut zero, 0, &err, 0).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_alter_client_quotas_response still writes ThrottleTimeMs 0"
    );
    let mut with = BytesMut::new();
    AlterClientQuotasRequest::error_response(
        &mut with,
        0,
        &entries,
        crate::error::NOT_CONTROLLER,
        3_600_000,
    )
    .unwrap();
    assert_ne!(
        &with[..],
        &conv[..],
        "AlterClientQuotas Request.getErrorResponse must write the throttleTimeMs argument"
    );

    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        AlterClientQuotasRequest::error_response(
            &mut buf,
            version,
            &[],
            crate::error::NOT_CONTROLLER,
            3_600_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_alter_client_quotas_response(&mut cur, version).unwrap();
        assert!(decoded.is_empty());
        assert_eq!(throttle, 3_600_000);
        leftover_alter_client_quotas_error_response(version, true, cur);
    }
}

#[test]
fn alter_client_quotas_request_round_trips() {
    let entries = vec![ClientQuotaAlteration {
        entity: vec![
            ClientQuotaEntity::new(ClientQuotaEntity::USER, Some("alice".into())),
            ClientQuotaEntity::new(ClientQuotaEntity::CLIENT_ID, None),
        ],
        ops: vec![
            ClientQuotaOp {
                key: "producer_byte_rate".into(),
                value: 1024.0,
                remove: false,
            },
            ClientQuotaOp {
                key: "consumer_byte_rate".into(),
                value: 0.0,
                remove: true,
            },
        ],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_alter_client_quotas_request(&mut buf, version, &entries, true).unwrap();
        let mut cur = &buf[..];
        let (decoded, validate_only) =
            decode_alter_client_quotas_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, entries);
        assert!(validate_only);
    }
}

#[test]
fn alter_client_quotas_response_round_trips() {
    let results = vec![ClientQuotaAlterationResult {
        error_code: 0,
        error_message: Some("updated".into()),
        entity: vec![ClientQuotaEntity::new(
            ClientQuotaEntity::USER,
            Some("alice".into()),
        )],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_alter_client_quotas_response_with_throttle(&mut buf, version, &results, 12).unwrap();
        let mut cur = &buf[..];
        let (decoded, throttle) = decode_alter_client_quotas_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, results);
        assert_eq!(throttle, 12);
    }
}

#[test]
fn alter_client_quotas_v1_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes the
    // request; broker encodes the response). Apache JSON api 49
    // validVersions 0-1, flexibleVersions 1+. This crate speaks 0–1;
    // this fixture is v1.
    // v0 is classic (not copied from AlterUserScramCredentials).
    const REQ: &[u8] = &[
        0x02, 0x02, 0x05, 0x75, 0x73, 0x65, 0x72, 0x06, 0x61, 0x6c, 0x69, 0x63, 0x65, 0x00, 0x02,
        0x13, 0x70, 0x72, 0x6f, 0x64, 0x75, 0x63, 0x65, 0x72, 0x5f, 0x62, 0x79, 0x74, 0x65, 0x5f,
        0x72, 0x61, 0x74, 0x65, 0x40, 0x90, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00,
    ];
    const RESP_41: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x29, 0x0f, 0x4e, 0x6f, 0x74, 0x20, 0x63, 0x6f, 0x6e,
        0x74, 0x72, 0x6f, 0x6c, 0x6c, 0x65, 0x72, 0x02, 0x05, 0x75, 0x73, 0x65, 0x72, 0x06, 0x61,
        0x6c, 0x69, 0x63, 0x65, 0x00, 0x00, 0x00,
    ];
    let entries = vec![ClientQuotaAlteration::new(
        vec![ClientQuotaEntity::new("user", Some("alice".into()))],
        vec![ClientQuotaOp::set("producer_byte_rate", 1024.0)],
    )];
    let mut buf = BytesMut::new();
    encode_alter_client_quotas_request(&mut buf, 1, &entries, false).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = vec![ClientQuotaAlterationResult {
        error_code: crate::error::NOT_CONTROLLER,
        error_message: Some("Not controller".into()),
        entity: vec![ClientQuotaEntity::new("user", Some("alice".into()))],
    }];
    buf.clear();
    encode_alter_client_quotas_response(&mut buf, 1, &resp).unwrap();
    assert_eq!(&buf[..], RESP_41);
}

#[test]
fn alter_client_quotas_v1_roundtrip_is_leftover_empty() {
    let entries = vec![
        ClientQuotaAlteration::new(
            vec![ClientQuotaEntity::new("user", Some("alice".into()))],
            vec![ClientQuotaOp::set("producer_byte_rate", 1024.0)],
        ),
        ClientQuotaAlteration::new(
            vec![ClientQuotaEntity::new("user", Some("carol".into()))],
            vec![ClientQuotaOp::remove("producer_byte_rate")],
        ),
    ];
    let mut buf = BytesMut::new();
    encode_alter_client_quotas_request(&mut buf, 1, &entries, true).unwrap();
    let mut cur = &buf[..];
    let (got, validate_only) = decode_alter_client_quotas_request(&mut cur, 1).unwrap();
    assert_eq!(got, entries);
    assert!(validate_only);
    assert!(
        !cur.has_remaining(),
        "AlterClientQuotas v1 request must be leftover-empty"
    );

    let resp = vec![
        ClientQuotaAlterationResult {
            error_code: 0,
            error_message: None,
            entity: vec![ClientQuotaEntity::new("user", Some("alice".into()))],
        },
        ClientQuotaAlterationResult {
            error_code: 0,
            error_message: None,
            entity: vec![ClientQuotaEntity::new("user", Some("carol".into()))],
        },
    ];
    buf.clear();
    encode_alter_client_quotas_response(&mut buf, 1, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_client_quotas_response(&mut cur, 1).unwrap().0,
        resp
    );
    assert!(
        !cur.has_remaining(),
        "AlterClientQuotas v1 response must be leftover-empty"
    );

    let results =
        ClientQuotaAlterationResult::error_results(&entries, crate::error::NOT_CONTROLLER);
    assert_eq!(
        results,
        vec![
            ClientQuotaAlterationResult::error(
                vec![ClientQuotaEntity::new("user", Some("alice".into()))],
                crate::error::NOT_CONTROLLER,
            ),
            entries
                .get(1)
                .expect("carol entry")
                .error_result(crate::error::NOT_CONTROLLER),
        ]
    );
    let first = results.first().expect("error entry");
    assert_eq!(first.error_code(), crate::error::NOT_CONTROLLER);
    assert!(first.error_message().is_none());
    assert_eq!(
        first.entity(),
        [ClientQuotaEntity::new("user", Some("alice".into()))]
    );
    let default_user = ClientQuotaAlteration::new(
        vec![ClientQuotaEntity::new("user", None)],
        vec![ClientQuotaOp::set("producer_byte_rate", 1024.0)],
    );
    let default_err = default_user.error_result(crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(default_err.entity(), [ClientQuotaEntity::new("user", None)]);
    assert!(default_err.error_message().is_none());
    let multi = ClientQuotaAlteration::new(
        vec![
            ClientQuotaEntity::new("user", Some("alice".into())),
            ClientQuotaEntity::new("client-id", Some("app".into())),
        ],
        vec![],
    );
    let multi_err = multi.error_result(crate::error::NOT_CONTROLLER);
    assert_eq!(multi_err.entity().len(), 2);
    let empty = ClientQuotaAlterationResult::error_results(&[], crate::error::NOT_CONTROLLER);
    assert!(empty.is_empty());
    buf.clear();
    encode_alter_client_quotas_response(&mut buf, 1, &results).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_alter_client_quotas_response(&mut cur, 1).unwrap().0,
        results
    );
    assert!(
        !cur.has_remaining(),
        "AlterClientQuotas getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_alter_client_quotas_response(&mut buf, 0, &results).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_alter_client_quotas_response(&mut cur, 0).unwrap().0,
        results
    );
    assert!(
        !cur.has_remaining(),
        "AlterClientQuotas v0 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_alter_client_quotas_response(&mut buf, 1, &empty).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_alter_client_quotas_response(&mut cur, 1).unwrap().0,
        empty
    );
    assert!(
        !cur.has_remaining(),
        "AlterClientQuotas empty getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_alter_client_quotas_response(&mut buf, 1, std::slice::from_ref(&default_err)).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_alter_client_quotas_response(&mut cur, 1).unwrap().0,
        vec![default_err]
    );
    assert!(
        !cur.has_remaining(),
        "AlterClientQuotas default-entity getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_alter_client_quotas_response(&mut buf, 1, std::slice::from_ref(&multi_err)).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_alter_client_quotas_response(&mut cur, 1).unwrap().0,
        vec![multi_err]
    );
    assert!(
        !cur.has_remaining(),
        "AlterClientQuotas multi-entity getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}

#[test]
fn alter_client_quotas_not_controller_is_at_byte_five() {
    // Official v1 body: throttle INT32, compact Entries[], then each
    // entry is ErrorCode INT16, ErrorMessage, Entity. Verified from
    // Apache AlterClientQuotasResponse.json and kafka-protocol 0.18.0.
    // Not copied from UpdateFeatures (top-level 41 at bytes 4-5) or
    // AlterUserScramCredentials (41 after compact User at 11-12).
    // ErrorCode is before Entity, not after.
    let resp = vec![ClientQuotaAlterationResult {
        error_code: crate::error::NOT_CONTROLLER,
        error_message: Some("Not controller".into()),
        entity: vec![ClientQuotaEntity::new("user", Some("alice".into()))],
    }];
    let mut buf = BytesMut::new();
    encode_alter_client_quotas_response(&mut buf, 1, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_CONTROLLER,
        "v1 has no top-level error; bytes 4-5 are compact entries len + high byte, not 41"
    );
    let b6 = buf.get(6).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b5, b6]),
        crate::error::NOT_CONTROLLER,
        "v1 41 is the first entry ErrorCode after throttle and compact entries len"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_client_quotas_response(&mut cur, 1).unwrap().0,
        resp
    );
    assert!(
        !cur.has_remaining(),
        "AlterClientQuotas v1 NOT_CONTROLLER must be leftover-empty"
    );
}

#[test]
fn alter_client_quotas_v0_is_classic() {
    const REQ_V0: &[u8] = &[
        0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00, 0x04, 0x75, 0x73, 0x65, 0x72, 0x00,
        0x05, 0x61, 0x6c, 0x69, 0x63, 0x65, 0x00, 0x00, 0x00, 0x01, 0x00, 0x12, 0x70, 0x72, 0x6f,
        0x64, 0x75, 0x63, 0x65, 0x72, 0x5f, 0x62, 0x79, 0x74, 0x65, 0x5f, 0x72, 0x61, 0x74, 0x65,
        0x40, 0x90, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    const RESP_V0_41: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x29, 0x00, 0x0e, 0x4e, 0x6f, 0x74,
        0x20, 0x63, 0x6f, 0x6e, 0x74, 0x72, 0x6f, 0x6c, 0x6c, 0x65, 0x72, 0x00, 0x00, 0x00, 0x01,
        0x00, 0x04, 0x75, 0x73, 0x65, 0x72, 0x00, 0x05, 0x61, 0x6c, 0x69, 0x63, 0x65,
    ];
    let entries = vec![ClientQuotaAlteration::new(
        vec![ClientQuotaEntity::new("user", Some("alice".into()))],
        vec![ClientQuotaOp::set("producer_byte_rate", 1024.0)],
    )];
    let resp = vec![ClientQuotaAlterationResult {
        error_code: crate::error::NOT_CONTROLLER,
        error_message: Some("Not controller".into()),
        entity: vec![ClientQuotaEntity::new("user", Some("alice".into()))],
    }];
    let mut buf = BytesMut::new();
    encode_alter_client_quotas_request(&mut buf, 0, &entries, false).unwrap();
    assert_eq!(&buf[..], REQ_V0);
    let mut cur = &buf[..];
    let (got, validate_only) = decode_alter_client_quotas_request(&mut cur, 0).unwrap();
    assert_eq!(got, entries);
    assert!(!validate_only);
    assert!(
        !cur.has_remaining(),
        "AlterClientQuotas v0 request leftover-empty"
    );
    buf.clear();
    encode_alter_client_quotas_response(&mut buf, 0, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V0_41);
    let b8 = buf.get(8).copied().unwrap();
    let b9 = buf.get(9).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b8, b9]),
        crate::error::NOT_CONTROLLER,
        "v0 first-entry ErrorCode is after throttle and classic array len (bytes 8-9)"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_client_quotas_response(&mut cur, 0).unwrap().0,
        resp
    );
    assert!(!cur.has_remaining());
    assert_eq!(crate::protocol::api_keys::pick_version(0, 1, 0, 1), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 0, 1), Some(0));
    assert_eq!(crate::protocol::api_keys::pick_version(2, 2, 0, 1), None);
}

#[test]
fn alter_client_quotas_v2_is_not_spoken() {
    let mut buf = BytesMut::new();
    let err = encode_alter_client_quotas_request(&mut buf, 2, &[], false).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v2+ is not spoken, got {err}"
    );
}

#[test]
fn client_quota_filter_matches_java_factories() {
    let all = ClientQuotaFilter::all();
    assert!(all.components().is_empty());
    assert!(!all.strict());
    let c = ClientQuotaFilterComponent::of_entity(ClientQuotaEntity::USER, "alice");
    assert_eq!(
        c,
        ClientQuotaFilterComponent::new(
            ClientQuotaEntity::USER,
            QUOTA_MATCH_EXACT,
            Some("alice".into())
        )
    );
    assert_eq!(c.entity_type(), ClientQuotaEntity::USER);
    assert_eq!(c.matched(), Some(Some("alice")));
    let contains = ClientQuotaFilter::contains([c.clone()]);
    assert_eq!(contains.components(), std::slice::from_ref(&c));
    assert!(!contains.strict());
    let only = ClientQuotaFilter::contains_only([c.clone()]);
    assert_eq!(only.components(), std::slice::from_ref(&c));
    assert!(only.strict());
    let default = ClientQuotaFilterComponent::of_default_entity(ClientQuotaEntity::CLIENT_ID);
    assert_eq!(default.match_type, QUOTA_MATCH_DEFAULT);
    assert!(default.match_value.is_none());
    assert_eq!(default.matched(), Some(None));
    let any = ClientQuotaFilterComponent::of_entity_type(ClientQuotaEntity::IP);
    assert_eq!(any.match_type, QUOTA_MATCH_ANY);
    assert!(any.match_value.is_none());
    assert_eq!(any.matched(), None);
    assert!(ClientQuotaEntity::is_valid_entity_type(
        ClientQuotaEntity::USER
    ));
    assert!(ClientQuotaEntity::is_valid_entity_type(
        ClientQuotaEntity::CLIENT_ID
    ));
    assert!(ClientQuotaEntity::is_valid_entity_type(
        ClientQuotaEntity::IP
    ));
    assert!(!ClientQuotaEntity::is_valid_entity_type("group"));
    let entity = ClientQuotaEntity::new(ClientQuotaEntity::USER, Some("alice".into()));
    assert_eq!(entity.entity_type(), ClientQuotaEntity::USER);
    assert_eq!(entity.name(), Some("alice"));
    assert_eq!(
        entity.to_string(),
        "ClientQuotaEntity(entries={user=alice})"
    );
    assert_eq!(
        ClientQuotaEntity::new(ClientQuotaEntity::USER, None).to_string(),
        "ClientQuotaEntity(entries={user=null})"
    );
    let set = ClientQuotaOp::set("producer_byte_rate", 1024.0);
    assert_eq!(set.key(), "producer_byte_rate");
    assert_eq!(set.value(), Some(1024.0));
    assert_eq!(
        set.to_string(),
        "ClientQuotaAlteration.Op(key=producer_byte_rate, value=1024.0)"
    );
    let del = ClientQuotaOp::remove("producer_byte_rate");
    assert_eq!(del.key(), "producer_byte_rate");
    assert!(del.value().is_none());
    assert_eq!(
        del.to_string(),
        "ClientQuotaAlteration.Op(key=producer_byte_rate, value=null)"
    );
    let alteration = ClientQuotaAlteration::new(vec![entity.clone()], vec![set.clone()]);
    assert_eq!(alteration.entity(), std::slice::from_ref(&entity));
    assert_eq!(alteration.ops(), std::slice::from_ref(&set));
    assert_eq!(
        alteration.to_string(),
        "ClientQuotaAlteration(entity=ClientQuotaEntity(entries={user=alice}), ops=[ClientQuotaAlteration.Op(key=producer_byte_rate, value=1024.0)])"
    );
    assert_eq!(
        c.to_string(),
        "ClientQuotaFilterComponent(entityType=user, match=Optional[alice])"
    );
    assert_eq!(
        default.to_string(),
        "ClientQuotaFilterComponent(entityType=client-id, match=Optional.empty)"
    );
    assert_eq!(
        any.to_string(),
        "ClientQuotaFilterComponent(entityType=ip, match=null)"
    );
    assert_eq!(
        all.to_string(),
        "ClientQuotaFilter(components=[], strict=false)"
    );
    assert_eq!(
        contains.to_string(),
        "ClientQuotaFilter(components=[ClientQuotaFilterComponent(entityType=user, match=Optional[alice])], strict=false)"
    );
    assert_eq!(
        only.to_string(),
        "ClientQuotaFilter(components=[ClientQuotaFilterComponent(entityType=user, match=Optional[alice])], strict=true)"
    );
    let value = ClientQuotaValue::new("producer_byte_rate", 1024.0);
    assert_eq!(value.key(), "producer_byte_rate");
    assert_eq!(value.value(), 1024.0);
    let entry = ClientQuotaEntry::new(vec![entity.clone()], vec![value.clone()]);
    assert_eq!(entry.entity(), std::slice::from_ref(&entity));
    assert_eq!(entry.values(), std::slice::from_ref(&value));
    let result = ClientQuotaAlterationResult {
        error_code: 0,
        error_message: None,
        entity: vec![entity.clone()],
    };
    assert_eq!(result.error_code(), 0);
    assert!(result.error_message().is_none());
    assert_eq!(result.entity(), std::slice::from_ref(&entity));
    const REQ: &[u8] = &[
        0x02, 0x05, 0x75, 0x73, 0x65, 0x72, 0x00, 0x06, 0x61, 0x6c, 0x69, 0x63, 0x65, 0x00, 0x00,
        0x00,
    ];
    let mut buf = BytesMut::new();
    encode_describe_client_quotas_request(&mut buf, 1, std::slice::from_ref(&c), false).unwrap();
    assert_eq!(&buf[..], REQ, "ofEntity must encode MatchType exact");
}

#[test]
fn describe_client_quotas_request_filter_matches_java() {
    assert_eq!(
        DescribeClientQuotasRequest::MATCH_TYPE_EXACT,
        QUOTA_MATCH_EXACT
    );
    assert_eq!(
        DescribeClientQuotasRequest::MATCH_TYPE_DEFAULT,
        QUOTA_MATCH_DEFAULT
    );
    assert_eq!(
        DescribeClientQuotasRequest::MATCH_TYPE_SPECIFIED,
        QUOTA_MATCH_ANY
    );

    let exact = ClientQuotaFilterComponent::of_entity(ClientQuotaEntity::USER, "alice");
    let loose = DescribeClientQuotasRequest::filter(std::slice::from_ref(&exact), false)
        .expect("exact contains");
    assert_eq!(loose, ClientQuotaFilter::contains([exact.clone()]));
    assert!(!loose.strict());
    let only = DescribeClientQuotasRequest::filter(std::slice::from_ref(&exact), true)
        .expect("exact containsOnly");
    assert_eq!(only, ClientQuotaFilter::contains_only([exact.clone()]));
    assert!(only.strict());

    let leftover_default = ClientQuotaFilterComponent::new(
        ClientQuotaEntity::CLIENT_ID,
        DescribeClientQuotasRequest::MATCH_TYPE_DEFAULT,
        Some("ignored".into()),
    );
    let default_filter =
        DescribeClientQuotasRequest::filter(std::slice::from_ref(&leftover_default), false)
            .expect("default ignores Match");
    let default = default_filter
        .components()
        .first()
        .expect("one default component");
    assert_eq!(
        default,
        &ClientQuotaFilterComponent::of_default_entity(ClientQuotaEntity::CLIENT_ID)
    );
    assert!(default.match_value.is_none());

    let leftover_specified = ClientQuotaFilterComponent::new(
        ClientQuotaEntity::IP,
        DescribeClientQuotasRequest::MATCH_TYPE_SPECIFIED,
        Some("ignored".into()),
    );
    let specified_filter =
        DescribeClientQuotasRequest::filter(std::slice::from_ref(&leftover_specified), true)
            .expect("specified ignores Match");
    assert!(specified_filter.strict());
    let specified = specified_filter
        .components()
        .first()
        .expect("one specified component");
    assert_eq!(
        specified,
        &ClientQuotaFilterComponent::of_entity_type(ClientQuotaEntity::IP)
    );

    let unknown = ClientQuotaFilterComponent::new("user", 99, None);
    let err = DescribeClientQuotasRequest::filter(std::slice::from_ref(&unknown), false)
        .expect_err("unknown MatchType");
    assert!(
        err.to_string().contains("Unexpected match type: 99"),
        "Java IllegalArgumentException message: {err}"
    );
}

#[test]
fn describe_client_quotas_from_filter_matches_java() {
    // Java DescribeClientQuotasRequest.Builder(ClientQuotaFilter):
    // match() present → EXACT, empty Optional → DEFAULT, null →
    // SPECIFIED; leftover Match on default/specified is null.
    let (empty, empty_strict) = DescribeClientQuotasRequest::from_filter(&ClientQuotaFilter::all());
    assert!(empty.is_empty());
    assert!(!empty_strict);

    let exact = ClientQuotaFilterComponent::of_entity(ClientQuotaEntity::USER, "alice");
    let default = ClientQuotaFilterComponent::of_default_entity(ClientQuotaEntity::CLIENT_ID);
    let specified = ClientQuotaFilterComponent::of_entity_type(ClientQuotaEntity::IP);
    let (factory, strict) =
        DescribeClientQuotasRequest::from_filter(&ClientQuotaFilter::contains_only([
            exact.clone(),
            default.clone(),
            specified.clone(),
        ]));
    assert!(strict);
    assert_eq!(
        factory,
        vec![exact.clone(), default.clone(), specified.clone()]
    );

    let leftover_default = ClientQuotaFilterComponent::new(
        ClientQuotaEntity::CLIENT_ID,
        DescribeClientQuotasRequest::MATCH_TYPE_DEFAULT,
        Some("ignored".into()),
    );
    let leftover_specified = ClientQuotaFilterComponent::new(
        ClientQuotaEntity::IP,
        DescribeClientQuotasRequest::MATCH_TYPE_SPECIFIED,
        Some("ignored".into()),
    );
    let unknown = ClientQuotaFilterComponent::new("user", 99, Some("x".into()));
    let (rewritten, loose) =
        DescribeClientQuotasRequest::from_filter(&ClientQuotaFilter::contains([
            leftover_default,
            leftover_specified,
            unknown,
            exact.clone(),
        ]));
    assert!(!loose);
    assert_eq!(
        rewritten,
        vec![
            default,
            specified,
            ClientQuotaFilterComponent::of_entity_type("user"),
            exact,
        ]
    );

    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_describe_client_quotas_request(&mut buf, version, &rewritten, loose).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, decoded_strict) =
            decode_describe_client_quotas_request(&mut cur, version).unwrap();
        assert_eq!(decoded, rewritten);
        assert_eq!(decoded_strict, loose);
        assert!(
            !cur.has_remaining(),
            "DescribeClientQuotas v{version} from_filter leftover-empty; leftover {} bytes",
            cur.remaining()
        );
        buf.clear();
        encode_describe_client_quotas_request(&mut buf, version, &empty, empty_strict).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, decoded_strict) =
            decode_describe_client_quotas_request(&mut cur, version).unwrap();
        assert_eq!(decoded, empty);
        assert_eq!(decoded_strict, empty_strict);
        assert!(
            !cur.has_remaining(),
            "DescribeClientQuotas v{version} from_filter empty leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
}

#[test]
fn describe_client_quotas_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 DescribeClientQuotasResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on spoken v0–v1; first field). Official
    // Java DescribeClientQuotasRequest.getErrorResponse /
    // DescribeClientQuotasResponse.fromQuotaEntities /
    // DescribeClientQuotasResponse.throttleTimeMs set / read it.
    // Encode writes DescribeClientQuotasResponse.throttle_time_ms
    // (JSON default 0; DescribeClientQuotasResponse::new /
    // DescribeClientQuotasResponse::error fill 0). fromQuotaEntities
    // also sets it; crate from_quota_entities leaves throttle unused.
    // Empty-Entries v0 != v1 (classic vs compact+tagged). Top-level
    // ErrorCode is at bytes 4–5. This crate speaks 0–1. This is not
    // AlterClientQuotas ThrottleTimeMs.
    let zero = DescribeClientQuotasResponse::new(0, None, Some(Vec::new()));
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    for version in [0, 1] {
        let mut buf = BytesMut::new();
        encode_describe_client_quotas_response(&mut buf, version, &with).unwrap();
        let mut cur = buf.as_ref();
        let got = decode_describe_client_quotas_response(&mut cur, version).unwrap();
        assert_eq!(got, with);
        assert_eq!(got.throttle_time_ms, 3_600_000);
        assert_eq!(got.throttle_time_ms(), 3_600_000);
        assert!(
            cur.is_empty(),
            "DescribeClientQuotas v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with_v0 = BytesMut::new();
    encode_describe_client_quotas_response(&mut with_v0, 0, &with).unwrap();
    let mut with_v1 = BytesMut::new();
    encode_describe_client_quotas_response(&mut with_v1, 1, &with).unwrap();
    assert_ne!(
        &with_v0[..],
        &with_v1[..],
        "v1 adds compact arrays/strings plus tagged fields"
    );
    let mut zero_v0 = BytesMut::new();
    encode_describe_client_quotas_response(&mut zero_v0, 0, &zero).unwrap();
    assert_ne!(
        &with_v0[..],
        &zero_v0[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "DescribeClientQuotasResponse::new still fills ThrottleTimeMs 0"
    );
    let err = DescribeClientQuotasResponse::error(crate::error::NOT_CONTROLLER);
    assert_eq!(
        err.throttle_time_ms, 0,
        "DescribeClientQuotasResponse::error still fills ThrottleTimeMs 0"
    );
    let from_entities = DescribeClientQuotasResponse::from_quota_entities(std::iter::empty::<(
        Vec<(&str, Option<&str>)>,
        Vec<(&str, f64)>,
    )>());
    assert_eq!(
        from_entities.throttle_time_ms, 0,
        "DescribeClientQuotasResponse::from_quota_entities still fills ThrottleTimeMs 0"
    );
}

#[test]
fn describe_client_quotas_response_error_counts_matches_java() {
    // Java DescribeClientQuotasResponse.errorCounts:
    // errorCounts(Errors.forCode(data.errorCode())), including NONE
    // (AbstractResponse.errorCounts is Collections.singletonMap).
    // Official Java DescribeClientQuotasResponse.errorCounts. Java
    // DescribeClientQuotasResponse has no error() helper (crate
    // error() is getErrorResponse). Quota entries are not counted.
    // This is not AlterClientQuotas errorCounts /
    // DescribeClientQuotasResponse.error (getErrorResponse).
    let with_entries = DescribeClientQuotasResponse::from_quota_entities([(
        vec![("client-id", Some("c"))],
        vec![("producer_byte_rate", 1024.0)],
    )]);
    assert_eq!(
        with_entries.error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    assert_eq!(
        DescribeClientQuotasResponse::new(
            crate::error::CLUSTER_AUTHORIZATION_FAILED,
            None,
            Some(vec![ClientQuotaEntry::new(Vec::new(), Vec::new())]),
        )
        .error_counts(),
        HashMap::from([(crate::error::CLUSTER_AUTHORIZATION_FAILED, 1)])
    );
    for version in 0..=1_i16 {
        let mut resp = BytesMut::new();
        encode_describe_client_quotas_response(
            &mut resp,
            version,
            &DescribeClientQuotasResponse::new(
                crate::error::CLUSTER_AUTHORIZATION_FAILED,
                None,
                Some(vec![ClientQuotaEntry::new(Vec::new(), Vec::new())]),
            ),
        )
        .unwrap();
        let mut cur = &resp[..];
        let decoded = decode_describe_client_quotas_response(&mut cur, version).unwrap();
        assert_eq!(
            decoded.error_counts(),
            HashMap::from([(crate::error::CLUSTER_AUTHORIZATION_FAILED, 1)]),
            "DescribeClientQuotas v{version} errorCounts must count the decoded code"
        );
        assert!(
            cur.is_empty(),
            "DescribeClientQuotas v{version} errorCounts leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
}

#[test]
fn describe_client_quotas_request_round_trips() {
    let components = vec![
        ClientQuotaFilterComponent {
            entity_type: ClientQuotaEntity::USER.into(),
            match_type: QUOTA_MATCH_EXACT,
            match_value: Some("alice".into()),
        },
        ClientQuotaFilterComponent {
            entity_type: ClientQuotaEntity::CLIENT_ID.into(),
            match_type: QUOTA_MATCH_ANY,
            match_value: None,
        },
    ];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_describe_client_quotas_request(&mut buf, version, &components, true).unwrap();
        let mut cur = &buf[..];
        let (decoded, strict) = decode_describe_client_quotas_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, components);
        assert!(strict);
    }
}

#[test]
fn describe_client_quotas_response_round_trips() {
    let listed = DescribeClientQuotasResponse {
        throttle_time_ms: 12,
        error_code: 0,
        error_message: Some("listed".into()),
        entries: Some(vec![ClientQuotaEntry {
            entity: vec![ClientQuotaEntity::new(
                ClientQuotaEntity::USER,
                Some("alice".into()),
            )],
            values: vec![ClientQuotaValue {
                key: "producer_byte_rate".into(),
                value: 1024.0,
            }],
        }]),
    };
    let empty = DescribeClientQuotasResponse {
        throttle_time_ms: 12,
        error_code: 0,
        error_message: None,
        entries: None,
    };
    for version in [0_i16, 1] {
        for response in [&listed, &empty] {
            let mut buf = BytesMut::new();
            encode_describe_client_quotas_response(&mut buf, version, response).unwrap();
            let mut cur = &buf[..];
            let decoded = decode_describe_client_quotas_response(&mut cur, version).unwrap();
            assert!(cur.is_empty());
            assert_eq!(decoded, *response);
        }
    }
}

#[test]
fn describe_client_quotas_v1_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes the
    // request; broker encodes the response). Apache JSON api 48
    // validVersions 0-1, flexibleVersions 1+, listeners broker only.
    // This crate speaks 0–1; this fixture is v1. Not copied from AlterClientQuotas
    // (no top-level error; first-entry 41 at bytes 5-6).
    const REQ: &[u8] = &[
        0x02, 0x05, 0x75, 0x73, 0x65, 0x72, 0x00, 0x06, 0x61, 0x6c, 0x69, 0x63, 0x65, 0x00, 0x00,
        0x00,
    ];
    const RESP_ERR: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x29, 0x0f, 0x4e, 0x6f, 0x74, 0x20, 0x63, 0x6f, 0x6e, 0x74,
        0x72, 0x6f, 0x6c, 0x6c, 0x65, 0x72, 0x00, 0x00,
    ];
    let components = vec![ClientQuotaFilterComponent::new(
        "user",
        QUOTA_MATCH_EXACT,
        Some("alice".into()),
    )];
    let mut buf = BytesMut::new();
    encode_describe_client_quotas_request(&mut buf, 1, &components, false).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = DescribeClientQuotasResponse::new(
        crate::error::NOT_CONTROLLER,
        Some("Not controller".into()),
        None,
    );
    buf.clear();
    encode_describe_client_quotas_response(&mut buf, 1, &resp).unwrap();
    assert_eq!(&buf[..], RESP_ERR);
}

#[test]
fn describe_client_quotas_v1_roundtrip_is_leftover_empty() {
    let components = vec![
        ClientQuotaFilterComponent::new("user", QUOTA_MATCH_EXACT, Some("alice".into())),
        ClientQuotaFilterComponent::new("client-id", QUOTA_MATCH_ANY, None),
    ];
    let mut buf = BytesMut::new();
    encode_describe_client_quotas_request(&mut buf, 1, &components, true).unwrap();
    let mut cur = &buf[..];
    let (got, strict) = decode_describe_client_quotas_request(&mut cur, 1).unwrap();
    assert_eq!(got, components);
    assert!(strict);
    assert!(
        !cur.has_remaining(),
        "DescribeClientQuotas v1 request must be leftover-empty"
    );

    let resp = DescribeClientQuotasResponse::new(
        0,
        None,
        Some(vec![ClientQuotaEntry::new(
            vec![ClientQuotaEntity::new("user", Some("alice".into()))],
            vec![ClientQuotaValue::new("producer_byte_rate", 1024.0)],
        )]),
    );
    buf.clear();
    encode_describe_client_quotas_response(&mut buf, 1, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_client_quotas_response(&mut cur, 1).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeClientQuotas v1 response must be leftover-empty"
    );
}

#[test]
fn describe_client_quotas_error_code_is_at_bytes_4_5() {
    // Official v1 body: throttle INT32, then top-level ErrorCode
    // INT16, ErrorMessage, nullable Entries. Measured independently
    // from Apache DescribeClientQuotasResponse.json and a
    // kafka-protocol 0.18.0 broker encode (`features = ["broker"]`).
    // Do not assume bytes 4-5 from UnregisterBroker /
    // AllocateProducerIds (same offset, different fields after) or
    // AlterClientQuotas (first-entry code at bytes 5-6).
    let resp = DescribeClientQuotasResponse::new(
        crate::error::NOT_CONTROLLER,
        Some("Not controller".into()),
        None,
    );
    let mut buf = BytesMut::new();
    encode_describe_client_quotas_response(&mut buf, 1, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_CONTROLLER,
        "v1 throttle then top-level error must be the INT16 at bytes 4-5"
    );
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5, b6]),
        crate::error::NOT_CONTROLLER,
        "v1 ErrorCode is not a first-result field at bytes 5-6"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_client_quotas_response(&mut cur, 1).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeClientQuotas v1 ErrorCode body must be leftover-empty"
    );
}

#[test]
fn describe_client_quotas_v0_is_classic() {
    const REQ_V0: &[u8] = &[
        0x00, 0x00, 0x00, 0x01, 0x00, 0x04, 0x75, 0x73, 0x65, 0x72, 0x00, 0x00, 0x05, 0x61, 0x6c,
        0x69, 0x63, 0x65, 0x00,
    ];
    const RESP_V0_ERR: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x29, 0x00, 0x0e, 0x4e, 0x6f, 0x74, 0x20, 0x63, 0x6f, 0x6e,
        0x74, 0x72, 0x6f, 0x6c, 0x6c, 0x65, 0x72, 0xff, 0xff, 0xff, 0xff,
    ];
    let components = vec![ClientQuotaFilterComponent::new(
        "user",
        QUOTA_MATCH_EXACT,
        Some("alice".into()),
    )];
    let resp = DescribeClientQuotasResponse::new(
        crate::error::NOT_CONTROLLER,
        Some("Not controller".into()),
        None,
    );
    let mut buf = BytesMut::new();
    encode_describe_client_quotas_request(&mut buf, 0, &components, false).unwrap();
    assert_eq!(&buf[..], REQ_V0);
    let mut cur = &buf[..];
    let (got, strict) = decode_describe_client_quotas_request(&mut cur, 0).unwrap();
    assert_eq!(got, components);
    assert!(!strict);
    assert!(
        !cur.has_remaining(),
        "DescribeClientQuotas v0 request leftover-empty"
    );
    buf.clear();
    encode_describe_client_quotas_response(&mut buf, 0, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V0_ERR);
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_CONTROLLER,
        "v0 top-level ErrorCode is still the INT16 at bytes 4-5"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_client_quotas_response(&mut cur, 0).unwrap(),
        resp
    );
    assert!(!cur.has_remaining());
    assert_eq!(crate::protocol::api_keys::pick_version(0, 1, 0, 1), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 0, 1), Some(0));
    assert_eq!(crate::protocol::api_keys::pick_version(2, 2, 0, 1), None);
}

#[test]
fn describe_client_quotas_get_error_response_null_entries_is_leftover_empty() {
    let err = DescribeClientQuotasResponse::error(crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(err.error_code(), crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert!(err.error_message().is_none());
    assert!(err.entries().is_none());
    let empty_entries = DescribeClientQuotasResponse::new(
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        None,
        Some(Vec::new()),
    );
    assert_ne!(
        err, empty_entries,
        "getErrorResponse Entries must be null, not empty"
    );
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_describe_client_quotas_response(&mut buf, version, &err).unwrap();
        let mut empty = BytesMut::new();
        encode_describe_client_quotas_response(&mut empty, version, &empty_entries).unwrap();
        assert_ne!(
            &buf[..],
            &empty[..],
            "DescribeClientQuotas v{version} null Entries must not match empty"
        );
        let mut cur = buf.as_ref();
        assert_eq!(
            decode_describe_client_quotas_response(&mut cur, version).unwrap(),
            err
        );
        assert!(
            !cur.has_remaining(),
            "DescribeClientQuotas v{version} getErrorResponse leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
}

#[test]
fn describe_client_quotas_request_error_response_matches_java() {
    // Java 4.0 DescribeClientQuotasRequest.getErrorResponse writes
    // null Entries, ErrorCode from ApiError, and ThrottleTimeMs from
    // the argument. ErrorMessage stays JSON-null. Official Java
    // DescribeClientQuotasRequest.getErrorResponse.
    // DescribeClientQuotasResponse::error still fills throttle 0.
    // This crate speaks 0–1. This is not filter leftover /
    // from_filter leftover / from_quota_entities leftover /
    // ThrottleTimeMs leftover / null-Entries leftover.
    let code = crate::error::CLUSTER_AUTHORIZATION_FAILED;
    let mut err = DescribeClientQuotasResponse::error(code);
    err.throttle_time_ms = 3_600_000;
    assert!(err.entries().is_none());
    assert!(err.error_message().is_none());
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        DescribeClientQuotasRequest::error_response(&mut buf, version, code, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let decoded = decode_describe_client_quotas_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert_eq!(decoded.throttle_time_ms, 3_600_000);
        leftover_describe_client_quotas_error_response(version, cur);
    }

    let mut conv = BytesMut::new();
    encode_describe_client_quotas_response(
        &mut conv,
        0,
        &DescribeClientQuotasResponse::error(code),
    )
    .unwrap();
    let mut with = BytesMut::new();
    DescribeClientQuotasRequest::error_response(&mut with, 0, code, 3_600_000).unwrap();
    assert_ne!(
        &with[..],
        &conv[..],
        "DescribeClientQuotas Request.getErrorResponse must write the throttleTimeMs argument"
    );
    let empty_entries = DescribeClientQuotasResponse::new(code, None, Some(Vec::new()));
    let mut empty = BytesMut::new();
    encode_describe_client_quotas_response(&mut empty, 0, &empty_entries).unwrap();
    assert_ne!(
        &with[..],
        &empty[..],
        "DescribeClientQuotas Request.getErrorResponse Entries must be null, not empty"
    );
}

#[test]
fn describe_client_quotas_from_quota_entities_matches_java() {
    // Java DescribeClientQuotasResponse.fromQuotaEntities: iterate
    // entities, copy ClientQuotaEntity.entries and values into
    // EntryData lists, ErrorCode 0, ErrorMessage null. Empty map is
    // empty Entries, not null. throttleTimeMs unused.
    let empty = DescribeClientQuotasResponse::from_quota_entities(std::iter::empty::<(
        Vec<(&str, Option<&str>)>,
        Vec<(&str, f64)>,
    )>());
    assert_eq!(empty.error_code(), 0);
    assert!(empty.error_message().is_none());
    assert_eq!(empty.entries(), Some(&[] as &[ClientQuotaEntry]));
    let none_entries = DescribeClientQuotasResponse::error(0);
    assert!(none_entries.entries().is_none());
    assert_ne!(
        empty, none_entries,
        "fromQuotaEntities empty Entries must not be null"
    );

    let alice = ClientQuotaEntity::new(ClientQuotaEntity::USER, Some("alice".into()));
    let app = ClientQuotaEntity::new(ClientQuotaEntity::CLIENT_ID, Some("app".into()));
    let bob = ClientQuotaEntity::new(ClientQuotaEntity::USER, Some("bob".into()));
    let default_user = ClientQuotaEntity::new(ClientQuotaEntity::USER, None);
    let ip = ClientQuotaEntity::new(ClientQuotaEntity::IP, Some("127.0.0.1".into()));
    let producer = ClientQuotaValue::new("producer_byte_rate", 1024.0);
    let consumer = ClientQuotaValue::new("consumer_byte_rate", 2048.0);
    let duplicate = ClientQuotaValue::new("producer_byte_rate", 4096.0);
    let resp = DescribeClientQuotasResponse::from_quota_entities([
        (
            vec![
                (ClientQuotaEntity::USER, Some("alice")),
                (ClientQuotaEntity::CLIENT_ID, Some("app")),
                (ClientQuotaEntity::USER, Some("bob")),
            ],
            vec![
                ("producer_byte_rate", 1024.0),
                ("consumer_byte_rate", 2048.0),
                ("producer_byte_rate", 4096.0),
            ],
        ),
        (
            vec![(ClientQuotaEntity::USER, None)],
            Vec::<(&str, f64)>::new(),
        ),
        (
            vec![(ClientQuotaEntity::IP, Some("127.0.0.1"))],
            vec![("producer_byte_rate", 1024.0)],
        ),
    ]);
    assert_eq!(
        resp,
        DescribeClientQuotasResponse::new(
            0,
            None,
            Some(vec![
                ClientQuotaEntry::new(
                    vec![alice, app, bob],
                    vec![producer.clone(), consumer, duplicate],
                ),
                ClientQuotaEntry::new(vec![default_user], Vec::new()),
                ClientQuotaEntry::new(vec![ip], vec![producer]),
            ]),
        )
    );
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_describe_client_quotas_response(&mut buf, version, &resp).unwrap();
        let mut empty_buf = BytesMut::new();
        encode_describe_client_quotas_response(&mut empty_buf, version, &empty).unwrap();
        let mut none_buf = BytesMut::new();
        encode_describe_client_quotas_response(&mut none_buf, version, &none_entries).unwrap();
        assert_ne!(
            &empty_buf[..],
            &none_buf[..],
            "DescribeClientQuotas v{version} empty Entries must not match null"
        );
        let mut cur = buf.as_ref();
        assert_eq!(
            decode_describe_client_quotas_response(&mut cur, version).unwrap(),
            resp
        );
        assert!(
            !cur.has_remaining(),
            "DescribeClientQuotas v{version} fromQuotaEntities leftover-empty; leftover {} bytes",
            cur.remaining()
        );
        let mut cur = empty_buf.as_ref();
        assert_eq!(
            decode_describe_client_quotas_response(&mut cur, version).unwrap(),
            empty
        );
        assert!(
            !cur.has_remaining(),
            "DescribeClientQuotas v{version} fromQuotaEntities empty leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
}

#[test]
fn describe_client_quotas_v2_is_not_spoken() {
    let mut buf = BytesMut::new();
    let err = encode_describe_client_quotas_request(&mut buf, 2, &[], false).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v2+ is not spoken, got {err}"
    );
}
