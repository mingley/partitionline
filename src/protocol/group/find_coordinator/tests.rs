use super::super::offset_delete::{decode_offset_delete_response, encode_offset_delete_response};
use super::*;

#[test]
fn coordinator_type_matches_java() {
    assert_eq!(CoordinatorType::Group.id(), COORDINATOR_GROUP);
    assert_eq!(CoordinatorType::Transaction.id(), COORDINATOR_TRANSACTION);
    assert_eq!(CoordinatorType::Share.id(), COORDINATOR_SHARE);
    assert_eq!(
        CoordinatorType::from_id(COORDINATOR_GROUP),
        Some(CoordinatorType::Group)
    );
    assert_eq!(
        CoordinatorType::from_id(COORDINATOR_TRANSACTION),
        Some(CoordinatorType::Transaction)
    );
    assert_eq!(
        CoordinatorType::from_id(COORDINATOR_SHARE),
        Some(CoordinatorType::Share)
    );
    assert_eq!(CoordinatorType::from_id(3), None);
    assert_eq!(CoordinatorType::Group.to_string(), "GROUP");
    assert_eq!(CoordinatorType::Transaction.to_string(), "TRANSACTION");
    assert_eq!(CoordinatorType::Share.to_string(), "SHARE");
    assert_eq!(MIN_BATCHED_VERSION, 4);
    assert!(find_coordinator_batched(MIN_BATCHED_VERSION));
    assert!(!find_coordinator_batched(MIN_BATCHED_VERSION - 1));
    assert!(!FindCoordinatorResponse::should_client_throttle(1));
    assert!(FindCoordinatorResponse::should_client_throttle(2));
}
#[test]
fn find_coordinator_response_error_counts_matches_java() {
    assert_eq!(
        FindCoordinatorResponse::error_counts(&[]),
        HashMap::from([(0, 1)])
    );
    assert_eq!(
        FindCoordinatorResponse::error_counts(&[CoordinatorResult::error(0)]),
        HashMap::from([(0, 1)])
    );
    let batched = FindCoordinatorResponse::error_counts(&[
        CoordinatorResult::error_for_key(0, "g1"),
        CoordinatorResult::error_for_key(crate::error::NOT_COORDINATOR, "g2"),
        CoordinatorResult::error_for_key(0, "g3"),
    ]);
    assert_eq!(
        batched,
        HashMap::from([(0, 2), (crate::error::NOT_COORDINATOR, 1)])
    );
    let same = FindCoordinatorResponse::error_counts(&[
        CoordinatorResult::error_for_key(crate::error::NOT_COORDINATOR, "a"),
        CoordinatorResult::error_for_key(crate::error::NOT_COORDINATOR, "b"),
    ]);
    assert_eq!(same, HashMap::from([(crate::error::NOT_COORDINATOR, 2)]));
    assert_eq!(
        FindCoordinatorResponse::error_counts(&[CoordinatorResult::error(
            crate::error::NOT_COORDINATOR
        )]),
        HashMap::from([(crate::error::NOT_COORDINATOR, 1)])
    );
}
#[test]
fn find_coordinator_response_has_error_matches_java() {
    // Java 4.0 FindCoordinatorResponse.hasError is error() != NONE on the
    // top-level errorCode. Java error() is Errors.forCode only (identity on i16;
    // not mapped). v1-v3 fold that field into the single CoordinatorResult. v4+
    // has no top-level ErrorCode on the wire (JSON default NONE), so
    // coordinator-level codes are ignored.
    let none = CoordinatorResult::error(0);
    let err = CoordinatorResult::error(crate::error::COORDINATOR_NOT_AVAILABLE);
    let batched_err =
        CoordinatorResult::error_for_key(crate::error::COORDINATOR_NOT_AVAILABLE, "g");
    assert!(
        !FindCoordinatorResponse::has_error(1, &[]),
        "empty Coordinators is not hasError (JSON default NONE)"
    );
    assert!(
        !FindCoordinatorResponse::has_error(1, std::slice::from_ref(&none)),
        "v1 top-level NONE is not hasError"
    );
    assert!(FindCoordinatorResponse::has_error(
        1,
        std::slice::from_ref(&err)
    ));
    for version in 1..=3_i16 {
        let mut resp = BytesMut::new();
        encode_find_coordinator_response_coordinators(
            &mut resp,
            version,
            std::slice::from_ref(&err),
        )
        .unwrap();
        let mut cur = &resp[..];
        let (decoded, ..) =
            decode_find_coordinator_response_coordinators(&mut cur, version).unwrap();
        assert!(
            FindCoordinatorResponse::has_error(version, &decoded),
            "FindCoordinator v{version} hasError must follow the decoded top-level ErrorCode"
        );
        assert_eq!(
            &resp[4..6],
            crate::error::COORDINATOR_NOT_AVAILABLE.to_be_bytes(),
            "FindCoordinator v{version} top-level ErrorCode is at bytes 4-5"
        );
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    for version in 4..=6_i16 {
        assert!(
            !FindCoordinatorResponse::has_error(version, std::slice::from_ref(&batched_err)),
            "v{version} coordinator-level error is not top-level hasError"
        );
        let mut resp = BytesMut::new();
        encode_find_coordinator_response_coordinators(
            &mut resp,
            version,
            std::slice::from_ref(&batched_err),
        )
        .unwrap();
        let mut cur = &resp[..];
        let (decoded, ..) =
            decode_find_coordinator_response_coordinators(&mut cur, version).unwrap();
        assert!(
            !FindCoordinatorResponse::has_error(version, &decoded),
            "FindCoordinator v{version} hasError ignores Coordinators[].ErrorCode"
        );
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
#[test]
fn find_coordinator_request_build_matches_java() {
    // Java 4.0 FindCoordinatorRequest.Builder.build: TRANSACTION below v1 is
    // UnsupportedVersionException; more than one CoordinatorKey below
    // MIN_BATCHED_VERSION is NoBatchedFindCoordinatorsException; a single
    // CoordinatorKey below v4 is copied into Key; v4+ with empty CoordinatorKeys
    // and a non-null Key copies that key into CoordinatorKeys and clears Key to
    // "".
    let v0_txn =
        FindCoordinatorRequest::build(0, Some("t"), COORDINATOR_TRANSACTION, &[]).unwrap_err();
    assert!(
        matches!(v0_txn, Error::Unsupported(_)),
        "v0 TRANSACTION is Java UnsupportedVersionException, got {v0_txn}"
    );
    assert!(
        v0_txn.to_string().contains("only in 2 or later"),
        "got {v0_txn}"
    );
    assert_eq!(
        FindCoordinatorRequest::build(0, Some("g"), COORDINATOR_GROUP, &[]).unwrap(),
        (Some("g".into()), Vec::new()),
        "v0 GROUP is not the TRANSACTION check"
    );
    assert_eq!(
        FindCoordinatorRequest::build(1, Some("t"), COORDINATOR_TRANSACTION, &[]).unwrap(),
        (Some("t".into()), Vec::new()),
        "v1 TRANSACTION is spoken"
    );
    let batched =
        FindCoordinatorRequest::build(3, Some("g"), COORDINATOR_GROUP, &["a", "b"]).unwrap_err();
    assert!(
        matches!(batched, Error::Unsupported(_)),
        "two keys on v3 is Java NoBatchedFindCoordinatorsException, got {batched}"
    );
    assert!(
        batched.to_string().contains("only in 4 or later"),
        "got {batched}"
    );
    assert!(
        encode_find_coordinator_request_keys(
            &mut BytesMut::new(),
            3,
            &["a", "b"],
            COORDINATOR_GROUP,
        )
        .is_err(),
        "encode also rejects two keys below v4"
    );
    assert_eq!(
        FindCoordinatorRequest::build(3, None, COORDINATOR_GROUP, &["g"]).unwrap(),
        (Some("g".into()), Vec::new()),
        "v3 CoordinatorKeys of 1 is copied into Key"
    );
    assert_eq!(
        FindCoordinatorRequest::build(3, Some("old"), COORDINATOR_GROUP, &["g"]).unwrap(),
        (Some("g".into()), Vec::new()),
        "v3 CoordinatorKeys of 1 overwrites Key"
    );
    assert_eq!(
        FindCoordinatorRequest::build(3, Some("g"), COORDINATOR_GROUP, &[]).unwrap(),
        (Some("g".into()), Vec::new()),
        "v3 empty CoordinatorKeys keeps Key"
    );
    assert_eq!(
        FindCoordinatorRequest::build(4, Some("g"), COORDINATOR_GROUP, &[]).unwrap(),
        (Some(String::new()), vec!["g".into()]),
        "v4 empty CoordinatorKeys copies Key"
    );
    assert_eq!(
        FindCoordinatorRequest::build(4, Some(""), COORDINATOR_GROUP, &[]).unwrap(),
        (Some(String::new()), vec![String::new()]),
        "v4 empty Key is not Java null"
    );
    assert_eq!(
        FindCoordinatorRequest::build(4, None, COORDINATOR_GROUP, &[]).unwrap(),
        (None, Vec::new()),
        "v4 null Key is not copied into CoordinatorKeys"
    );
    assert_eq!(
        FindCoordinatorRequest::build(4, Some("old"), COORDINATOR_GROUP, &["g"]).unwrap(),
        (Some("old".into()), vec!["g".into()]),
        "v4 existing CoordinatorKeys keeps Key"
    );
    assert_eq!(
        FindCoordinatorRequest::build(6, Some("g"), COORDINATOR_SHARE, &["a", "b"]).unwrap(),
        (Some("g".into()), vec!["a".into(), "b".into()]),
        "v6 CoordinatorKeys of N is as-is"
    );

    for version in 1..=3_i16 {
        let (key, keys) =
            FindCoordinatorRequest::build(version, None, COORDINATOR_GROUP, &["g"]).unwrap();
        assert_eq!(key.as_deref(), Some("g"));
        assert!(keys.is_empty());
        let mut buf = BytesMut::new();
        encode_find_coordinator_request_typed(
            &mut buf,
            version,
            key.as_deref().unwrap_or(""),
            COORDINATOR_GROUP,
        )
        .unwrap();
        let mut cur = &buf[..];
        let (decoded, key_type) = decode_find_coordinator_request_keys(&mut cur, version).unwrap();
        assert_eq!(key_type, COORDINATOR_GROUP);
        assert_eq!(decoded, vec!["g".to_string()]);
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    for version in 4..=6_i16 {
        let (key, keys) =
            FindCoordinatorRequest::build(version, Some("g"), COORDINATOR_GROUP, &[]).unwrap();
        assert_eq!(key.as_deref(), Some(""));
        assert_eq!(keys, vec!["g".to_string()]);
        let mut buf = BytesMut::new();
        let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
        encode_find_coordinator_request_keys(&mut buf, version, &key_refs, COORDINATOR_GROUP)
            .unwrap();
        let mut typed = BytesMut::new();
        encode_find_coordinator_request_typed(&mut typed, version, "g", COORDINATOR_GROUP).unwrap();
        assert_eq!(
            buf.as_ref(),
            typed.as_ref(),
            "v{version} folded Key must match encode_find_coordinator_request_typed"
        );
        let mut cur = &buf[..];
        let (decoded, key_type) = decode_find_coordinator_request_keys(&mut cur, version).unwrap();
        assert_eq!(key_type, COORDINATOR_GROUP);
        assert_eq!(decoded, vec!["g".to_string()]);
        assert!(cur.is_empty(), "{} bytes left over", cur.len());

        let (kept_key, kept_keys) =
            FindCoordinatorRequest::build(version, Some("old"), COORDINATOR_GROUP, &["h"]).unwrap();
        assert_eq!(kept_key.as_deref(), Some("old"));
        assert_eq!(kept_keys, vec!["h".to_string()]);
        buf.clear();
        encode_find_coordinator_request_keys(&mut buf, version, &["h"], COORDINATOR_GROUP).unwrap();
        let mut cur = &buf[..];
        let (decoded, ..) = decode_find_coordinator_request_keys(&mut cur, version).unwrap();
        assert_eq!(decoded, vec!["h".to_string()]);
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
#[test]
fn find_coordinator_response_coordinator_by_key_matches_java() {
    let v3 = CoordinatorResult {
        key: String::new(),
        node_id: 1,
        host: "localhost".into(),
        port: 9092,
        error_code: 0,
        error_message: None,
    };
    let stuffed =
        FindCoordinatorResponse::coordinator_by_key(3, std::slice::from_ref(&v3), "g").unwrap();
    assert_eq!(stuffed.key, "g");
    assert_eq!(stuffed.node_id, 1);
    assert_eq!(stuffed.host, "localhost");
    assert_eq!(stuffed.port, 9092);
    assert_eq!(stuffed.error_code, 0);
    assert_eq!(
        FindCoordinatorResponse::coordinator_by_key(3, &[], "g").unwrap(),
        CoordinatorResult {
            key: "g".into(),
            node_id: 0,
            host: String::new(),
            port: 0,
            error_code: 0,
            error_message: None,
        }
    );

    let batched = [
        CoordinatorResult::error_for_key(0, "g1"),
        CoordinatorResult {
            key: "g2".into(),
            node_id: 2,
            host: "broker".into(),
            port: 9093,
            error_code: crate::error::NOT_COORDINATOR,
            error_message: Some("no".into()),
        },
    ];
    assert_eq!(
        FindCoordinatorResponse::coordinator_by_key(4, &batched, "g2").unwrap(),
        batched[1]
    );
    assert!(FindCoordinatorResponse::coordinator_by_key(4, &batched, "g3").is_none());
    let empty_v4 = FindCoordinatorResponse::coordinator_by_key(4, &[], "g").unwrap();
    assert_eq!(empty_v4.key, "g");
    assert_eq!(empty_v4.node_id, 0);
    assert_eq!(empty_v4.port, 0);
    assert_eq!(empty_v4.error_code, 0);
}
#[test]
fn find_coordinator_response_node_matches_java() {
    // Java 4.0 FindCoordinatorResponse.node: new Node(data.nodeId(), data.host(),
    // data.port()). v1-v3 are the folded top-level fields. v4+ Coordinators are
    // ignored (those fields are not on the wire; JSON defaults 0 / empty / 0).
    let broker = CoordinatorResult {
        key: "g".into(),
        node_id: 1,
        host: "h".into(),
        port: 9092,
        error_code: 0,
        error_message: None,
    };
    assert_eq!(
        FindCoordinatorResponse::node(1, std::slice::from_ref(&broker)),
        NodeEndpoint::new(1, "h", 9092, None)
    );
    assert_eq!(
        FindCoordinatorResponse::node(3, std::slice::from_ref(&broker)),
        NodeEndpoint::new(1, "h", 9092, None)
    );
    assert_eq!(
        FindCoordinatorResponse::node(1, &[]),
        NodeEndpoint::new(0, "", 0, None),
        "empty v1-v3 is JSON defaults, not Node.noNode"
    );
    assert_ne!(
        FindCoordinatorResponse::node(1, &[]),
        NodeEndpoint::no_node()
    );
    assert_eq!(
        FindCoordinatorResponse::node(4, std::slice::from_ref(&broker)),
        NodeEndpoint::new(0, "", 0, None),
        "v4+ ignores Coordinators"
    );
    assert_eq!(
        FindCoordinatorResponse::node(6, std::slice::from_ref(&broker)),
        NodeEndpoint::new(0, "", 0, None)
    );
    assert_eq!(
        FindCoordinatorResponse::node(4, &[]),
        NodeEndpoint::new(0, "", 0, None)
    );
    let stuffed =
        FindCoordinatorResponse::coordinator_by_key(4, std::slice::from_ref(&broker), "g").unwrap();
    assert_eq!(stuffed.node_id, 1, "coordinatorByKey reads Coordinators");
    assert_eq!(
        FindCoordinatorResponse::node(4, std::slice::from_ref(&broker)).node_id,
        0
    );
    let prepared = FindCoordinatorResponse::prepare_response(0, "g", 1, "h", 9092);
    assert_eq!(
        FindCoordinatorResponse::node(4, &prepared),
        NodeEndpoint::new(0, "", 0, None),
        "prepareResponse fills Coordinators; node() still reads top-level defaults on v4+"
    );
    assert_eq!(
        FindCoordinatorResponse::node(1, &prepared),
        NodeEndpoint::new(1, "h", 9092, None)
    );
}
#[test]
fn find_coordinator_response_coordinators_matches_java() {
    // Java 4.0 FindCoordinatorResponse.coordinators: non-empty Coordinators is the
    // list as-is; empty synthesizes a singleton from JSON defaults with Key null.
    let broker = CoordinatorResult {
        key: "g".into(),
        node_id: 1,
        host: "h".into(),
        port: 9092,
        error_code: 0,
        error_message: None,
    };
    assert_eq!(
        FindCoordinatorResponse::coordinators(std::slice::from_ref(&broker)),
        vec![broker.clone()]
    );
    let two = [
        broker.clone(),
        CoordinatorResult::error_for_key(crate::error::NOT_COORDINATOR, "h"),
    ];
    assert_eq!(FindCoordinatorResponse::coordinators(&two), two);
    let empty = FindCoordinatorResponse::coordinators(&[]);
    assert_eq!(
        empty,
        vec![CoordinatorResult {
            key: String::new(),
            node_id: 0,
            host: String::new(),
            port: 0,
            error_code: 0,
            error_message: None,
        }]
    );
    assert_ne!(
        empty.first().expect("synthesized").node_id,
        -1,
        "empty Coordinators is JSON defaults, not Node.noNode"
    );
    assert_eq!(
        FindCoordinatorResponse::coordinator_by_key(4, &[], "g")
            .expect("by key")
            .key,
        "g"
    );
    assert_eq!(
        empty.first().expect("null key").key,
        "",
        "coordinators() setKey(null)"
    );
    assert_eq!(
        FindCoordinatorResponse::node(4, &two),
        NodeEndpoint::new(0, "", 0, None),
        "node() ignores Coordinators on v4+"
    );

    check_find_coordinator_coordinators_encode(1);
    check_find_coordinator_coordinators_encode(3);
    check_find_coordinator_coordinators_encode(4);
    check_find_coordinator_coordinators_encode(6);
    check_find_coordinator_coordinators_encode_body(1, std::slice::from_ref(&broker));
    check_find_coordinator_coordinators_encode_body(4, &two);
}
fn check_find_coordinator_coordinators_encode(version: i16) {
    check_find_coordinator_coordinators_encode_body(
        version,
        &FindCoordinatorResponse::coordinators(&[]),
    );
}
fn check_find_coordinator_coordinators_encode_body(
    version: i16,
    coordinators: &[CoordinatorResult],
) {
    let mut buf = BytesMut::new();
    encode_find_coordinator_response_coordinators(
        &mut buf,
        version,
        &FindCoordinatorResponse::coordinators(coordinators),
    )
    .unwrap();
    let mut cur = buf.as_ref();
    drop(decode_find_coordinator_response_coordinators(&mut cur, version).unwrap());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn find_coordinator_v2_sends_key_type_and_reads_every_byte() {
    let mut buf = BytesMut::new();
    encode_find_coordinator_request_typed(&mut buf, 2, "tx-1", COORDINATOR_TRANSACTION).unwrap();
    let mut cur = &buf[..];
    let (key, key_type) = decode_find_coordinator_request(&mut cur, 2).unwrap();
    assert_eq!((key.as_str(), key_type), ("tx-1", COORDINATOR_TRANSACTION));
    assert!(
        cur.is_empty(),
        "v2 decoder must consume key_type; {} bytes left over",
        cur.len()
    );

    buf.clear();
    encode_find_coordinator_request_typed(&mut buf, 2, "g", COORDINATOR_GROUP).unwrap();
    let mut cur = &buf[..];
    let (key, key_type) = decode_find_coordinator_request(&mut cur, 2).unwrap();
    assert_eq!((key.as_str(), key_type), ("g", COORDINATOR_GROUP));
    assert!(
        cur.is_empty(),
        "group key_type leftover {} bytes",
        cur.len()
    );
    buf.clear();
    assert!(
        encode_find_coordinator_request_typed(&mut buf, 7, "g", COORDINATOR_GROUP).is_err(),
        "FindCoordinator v7+ is not spoken"
    );
    buf.clear();
    assert!(
        encode_find_coordinator_request_typed(&mut buf, 0, "g", COORDINATOR_GROUP).is_ok(),
        "FindCoordinator v0 supports GROUP without KeyType"
    );

    let err =
        FindCoordinatorResponse::error_results(2, ["g"], crate::error::COORDINATOR_NOT_AVAILABLE);
    assert_eq!(err.len(), 1);
    let first = err.first().expect("old response");
    assert_eq!(first.key, "");
    assert_eq!(first.node_id, -1);
    assert_eq!(first.host, "");
    assert_eq!(first.port, -1);
    assert_eq!(first.error_code, crate::error::COORDINATOR_NOT_AVAILABLE);
    assert!(first.error_message.is_none());
    assert_eq!(
        err,
        vec![CoordinatorResult::error(
            crate::error::COORDINATOR_NOT_AVAILABLE
        )]
    );
    buf.clear();
    encode_find_coordinator_response_coordinators(&mut buf, 2, &err).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_find_coordinator_response_coordinators(&mut cur, 2)
            .unwrap()
            .0,
        err
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_find_coordinator_response_coordinators(&mut buf, 1, &err).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_find_coordinator_response_coordinators(&mut cur, 1)
            .unwrap()
            .0,
        err
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn find_coordinator_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 FindCoordinatorResponse.json ThrottleTimeMs is versions 1+
    // (INT32 on spoken v1–v6; first field; ignorable). KIP-219 only changes
    // shouldClientThrottle (v2+). Empty-error v1 == v2 (classic); v3 is compact;
    // empty-Coordinators v4 == v5 == v6 (KIP-699; TRANSACTION_ABORTABLE / share
    // groups same layout). Top-level ErrorCode is at bytes 4–5 on v1–v3; v4+ has
    // no top-level ErrorCode. This crate supports 0–6.
    let one = vec![CoordinatorResult::error(0)];
    for version in [1, 2, 3] {
        let mut buf = BytesMut::new();
        encode_find_coordinator_response_coordinators_with_throttle(
            &mut buf, version, &one, 3_600_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) =
            decode_find_coordinator_response_coordinators(&mut cur, version).unwrap();
        assert_eq!(decoded, one);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "FindCoordinator v{version} ThrottleTimeMs has unread bytes"
        );
    }
    let empty: Vec<CoordinatorResult> = vec![];
    for version in [4, 5, 6] {
        let mut buf = BytesMut::new();
        encode_find_coordinator_response_coordinators_with_throttle(
            &mut buf, version, &empty, 3_600_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) =
            decode_find_coordinator_response_coordinators(&mut cur, version).unwrap();
        assert_eq!(decoded, empty);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "FindCoordinator v{version} ThrottleTimeMs has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_find_coordinator_response_coordinators_with_throttle(&mut with, 1, &one, 3_600_000)
        .unwrap();
    let mut zero = BytesMut::new();
    encode_find_coordinator_response_coordinators_with_throttle(&mut zero, 1, &one, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_find_coordinator_response_coordinators(&mut conv, 1, &one).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_find_coordinator_response_coordinators still writes ThrottleTimeMs 0"
    );
    assert_eq!(
        &with[4..6],
        &[0, 0],
        "v1 top-level ErrorCode is at bytes 4-5"
    );

    let mut v2_with = BytesMut::new();
    encode_find_coordinator_response_coordinators_with_throttle(&mut v2_with, 2, &one, 3_600_000)
        .unwrap();
    assert_eq!(
        &with[..],
        &v2_with[..],
        "empty-error ThrottleTimeMs bodies: v1 == v2"
    );
    let mut v3_with = BytesMut::new();
    encode_find_coordinator_response_coordinators_with_throttle(&mut v3_with, 3, &one, 3_600_000)
        .unwrap();
    assert_ne!(&v2_with[..], &v3_with[..], "v3 adds compact tagged fields");
    let mut v4_with = BytesMut::new();
    encode_find_coordinator_response_coordinators_with_throttle(&mut v4_with, 4, &empty, 3_600_000)
        .unwrap();
    assert_ne!(
        &v3_with[..],
        &v4_with[..],
        "v4 Coordinators must not match v3 top-level fields"
    );
    assert_ne!(&v4_with[4..6], &[0, 0], "v4+ has no top-level ErrorCode");
    let mut v5_with = BytesMut::new();
    encode_find_coordinator_response_coordinators_with_throttle(&mut v5_with, 5, &empty, 3_600_000)
        .unwrap();
    let mut v6_with = BytesMut::new();
    encode_find_coordinator_response_coordinators_with_throttle(&mut v6_with, 6, &empty, 3_600_000)
        .unwrap();
    assert_eq!(
        &v4_with[..],
        &v5_with[..],
        "empty-Coordinators ThrottleTimeMs bodies: v4 == v5"
    );
    assert_eq!(
        &v5_with[..],
        &v6_with[..],
        "empty-Coordinators ThrottleTimeMs bodies: v5 == v6"
    );
}
#[test]
fn find_coordinator_v3_roundtrip_reads_every_byte() {
    let mut req = BytesMut::new();
    encode_find_coordinator_request_typed(&mut req, 3, "tx-1", COORDINATOR_TRANSACTION).unwrap();
    let mut cur = &req[..];
    let (key, key_type) = decode_find_coordinator_request(&mut cur, 3).unwrap();
    assert_eq!((key.as_str(), key_type), ("tx-1", COORDINATOR_TRANSACTION));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut resp = BytesMut::new();
    encode_find_coordinator_response(&mut resp, 3, 1, "h", 9092, "tx-1").unwrap();
    let mut cur = &resp[..];
    let (err, node, host, port) = decode_find_coordinator_response(&mut cur, 3).unwrap();
    assert_eq!(err, 0);
    assert_eq!(node, 1);
    assert_eq!(host, "h");
    assert_eq!(port, 9092);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let err = FindCoordinatorResponse::error_results(
        3,
        ["tx-1", "tx-2"],
        crate::error::COORDINATOR_NOT_AVAILABLE,
    );
    assert_eq!(
        err,
        vec![CoordinatorResult::error(
            crate::error::COORDINATOR_NOT_AVAILABLE
        )],
        "v3 getErrorResponse is prepareOldResponse; keys are not copied"
    );
    let mut buf = BytesMut::new();
    encode_find_coordinator_response_coordinators(&mut buf, 3, &err).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_find_coordinator_response_coordinators(&mut cur, 3)
            .unwrap()
            .0,
        err
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn find_coordinator_v3_request_matches_compact_layout() {
    // Compact "g" (n+1 = 2), key_type 0, tagged.
    const REQ: &[u8] = &[0x02, 0x67, 0x00, 0x00];
    let mut buf = BytesMut::new();
    encode_find_coordinator_request_typed(&mut buf, 3, "g", COORDINATOR_GROUP).unwrap();
    assert_eq!(&buf[..], REQ);
}
#[test]
fn find_coordinator_v3_response_matches_compact_layout() {
    // Throttle 0, error 0, null ErrorMessage, node 1, compact "h", port 9092, tagged.
    const RESP: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x02, 0x68, 0x00, 0x00,
        0x23, 0x84, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_find_coordinator_response(&mut buf, 3, 1, "h", 9092, "g").unwrap();
    assert_eq!(&buf[..], RESP);
}
#[test]
fn find_coordinator_v4_roundtrip_reads_every_byte() {
    let mut req = BytesMut::new();
    encode_find_coordinator_request_typed(&mut req, 4, "g", COORDINATOR_GROUP).unwrap();
    let mut cur = &req[..];
    let (key, key_type) = decode_find_coordinator_request(&mut cur, 4).unwrap();
    assert_eq!((key.as_str(), key_type), ("g", COORDINATOR_GROUP));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut resp = BytesMut::new();
    encode_find_coordinator_response(&mut resp, 4, 1, "h", 9092, "g").unwrap();
    let mut cur = &resp[..];
    let (err, node, host, port) = decode_find_coordinator_response(&mut cur, 4).unwrap();
    assert_eq!(err, 0);
    assert_eq!(node, 1);
    assert_eq!(host, "h");
    assert_eq!(port, 9092);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let err =
        FindCoordinatorResponse::error_results(4, ["g"], crate::error::COORDINATOR_NOT_AVAILABLE);
    assert_eq!(
        err,
        vec![CoordinatorResult::error_for_key(
            crate::error::COORDINATOR_NOT_AVAILABLE,
            "g"
        )]
    );
    let mut buf = BytesMut::new();
    encode_find_coordinator_response_coordinators(&mut buf, 4, &err).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_find_coordinator_response_coordinators(&mut cur, 4)
            .unwrap()
            .0,
        err
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn find_coordinator_v4_request_matches_compact_layout() {
    // KeyType 0, compact CoordinatorKeys of 1 ("g"), tagged.
    const REQ: &[u8] = &[0x00, 0x02, 0x02, 0x67, 0x00];
    let mut buf = BytesMut::new();
    encode_find_coordinator_request_typed(&mut buf, 4, "g", COORDINATOR_GROUP).unwrap();
    assert_eq!(&buf[..], REQ);
    buf.clear();
    encode_find_coordinator_request_typed(&mut buf, 6, "g", COORDINATOR_GROUP).unwrap();
    assert_eq!(&buf[..], REQ, "v6 request layout matches v4");
}
#[test]
fn find_coordinator_v4_response_matches_compact_layout() {
    // Throttle 0, compact Coordinators of 1: key "g", node 1, host "h",
    // port 9092, error 0, null ErrorMessage, nested tags, top tags.
    const RESP: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x02, 0x67, 0x00, 0x00, 0x00, 0x01, 0x02, 0x68, 0x00, 0x00,
        0x23, 0x84, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_find_coordinator_response(&mut buf, 4, 1, "h", 9092, "g").unwrap();
    assert_eq!(&buf[..], RESP);
    buf.clear();
    encode_find_coordinator_response(&mut buf, 6, 1, "h", 9092, "g").unwrap();
    assert_eq!(&buf[..], RESP, "v6 response layout matches v4");
}
#[test]
fn find_coordinator_v4_vs_v3_request_layout_differs() {
    let mut v3 = BytesMut::new();
    encode_find_coordinator_request_typed(&mut v3, 3, "g", COORDINATOR_GROUP).unwrap();
    let mut v4 = BytesMut::new();
    encode_find_coordinator_request_typed(&mut v4, 4, "g", COORDINATOR_GROUP).unwrap();
    assert_ne!(
        &v3[..],
        &v4[..],
        "v4 CoordinatorKeys must not match v3 Key + KeyType"
    );
}
#[test]
fn find_coordinator_v4_coordinator_keys_array_of_two() {
    let mut buf = BytesMut::new();
    encode_find_coordinator_request_keys(&mut buf, 4, &["g", "h"], COORDINATOR_GROUP).unwrap();
    let mut cur = &buf[..];
    let (keys, key_type) = decode_find_coordinator_request_keys(&mut cur, 4).unwrap();
    assert_eq!(key_type, COORDINATOR_GROUP);
    assert_eq!(keys, vec!["g".to_string(), "h".to_string()]);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    // KeyType 0, compact CoordinatorKeys of 2 ("g", "h"), tagged.
    const REQ: &[u8] = &[0x00, 0x03, 0x02, 0x67, 0x02, 0x68, 0x00];
    assert_eq!(&buf[..], REQ);

    let mut via_keys = BytesMut::new();
    encode_find_coordinator_request_keys(&mut via_keys, 4, &["g"], COORDINATOR_GROUP).unwrap();
    let mut via_one = BytesMut::new();
    encode_find_coordinator_request_typed(&mut via_one, 4, "g", COORDINATOR_GROUP).unwrap();
    assert_eq!(
        via_keys.as_ref(),
        via_one.as_ref(),
        "CoordinatorKeys of 1 must match encode_find_coordinator_request_typed"
    );
    let batched = encode_find_coordinator_request_keys(
        &mut BytesMut::new(),
        3,
        &["g", "h"],
        COORDINATOR_GROUP,
    )
    .unwrap_err();
    assert!(
        matches!(batched, Error::Unsupported(_)),
        "two keys on v3 is Java NoBatchedFindCoordinatorsException, got {batched}"
    );
    assert!(
        batched.to_string().contains("only in 4 or later"),
        "got {batched}"
    );

    let coords = vec![
        CoordinatorResult {
            key: "g".into(),
            node_id: 1,
            host: "h".into(),
            port: 9092,
            error_code: 0,
            error_message: None,
        },
        CoordinatorResult {
            key: "h".into(),
            node_id: 1,
            host: "h".into(),
            port: 9092,
            error_code: 0,
            error_message: None,
        },
    ];
    buf.clear();
    encode_find_coordinator_response_coordinators(&mut buf, 4, &coords).unwrap();
    let mut cur = &buf[..];
    let (decoded, ..) = decode_find_coordinator_response_coordinators(&mut cur, 4).unwrap();
    assert_eq!(decoded, coords);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut via_one = BytesMut::new();
    encode_find_coordinator_response(&mut via_one, 4, 1, "h", 9092, "g").unwrap();
    let one = coords.first().cloned().map(|c| vec![c]).unwrap_or_default();
    let mut via_coords = BytesMut::new();
    encode_find_coordinator_response_coordinators(&mut via_coords, 4, &one).unwrap();
    assert_eq!(
        via_one.as_ref(),
        via_coords.as_ref(),
        "Coordinators of 1 must match encode_find_coordinator_response"
    );

    let two_err = FindCoordinatorResponse::prepare_error_response(
        ["g", "h"],
        crate::error::COORDINATOR_NOT_AVAILABLE,
    );
    assert_eq!(two_err.len(), 2);
    assert_eq!(two_err.first().expect("g key").key, "g");
    assert_eq!(two_err.get(1).expect("h key").key, "h");
    assert_eq!(two_err.first().expect("g node").node_id, -1);
    assert_eq!(two_err.first().expect("g host").host, "");
    assert_eq!(two_err.first().expect("g port").port, -1);
    assert!(two_err.first().expect("g msg").error_message.is_none());
    assert_eq!(
        two_err,
        vec![
            CoordinatorResult::error_for_key(crate::error::COORDINATOR_NOT_AVAILABLE, "g"),
            CoordinatorResult::error_for_key(crate::error::COORDINATOR_NOT_AVAILABLE, "h"),
        ]
    );
    buf.clear();
    encode_find_coordinator_response_coordinators(&mut buf, 4, &two_err).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_find_coordinator_response_coordinators(&mut cur, 4)
            .unwrap()
            .0,
        two_err
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_find_coordinator_response_coordinators(&mut buf, 6, &two_err).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_find_coordinator_response_coordinators(&mut cur, 6)
            .unwrap()
            .0,
        two_err
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let batched =
        FindCoordinatorResponse::error_results(4, ["g", "h"], crate::error::NOT_COORDINATOR);
    assert_eq!(
        batched,
        FindCoordinatorResponse::prepare_error_response(["g", "h"], crate::error::NOT_COORDINATOR)
    );
    let empty = FindCoordinatorResponse::prepare_error_response(
        Vec::<String>::new(),
        crate::error::COORDINATOR_NOT_AVAILABLE,
    );
    assert!(empty.is_empty());
    buf.clear();
    encode_find_coordinator_response_coordinators(&mut buf, 4, &empty).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_find_coordinator_response_coordinators(&mut cur, 4)
            .unwrap()
            .0,
        empty
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn find_coordinator_response_prepare_response_matches_java() {
    // Java 4.0 FindCoordinatorResponse.prepareResponse: singleton Coordinators
    // from prepareCoordinatorResponse(error, key, node). ErrorMessage stays the
    // generated default null. Convenience encode still writes ErrorCode 0.
    // error_for_key / prepareErrorResponse still use Node.noNode.
    let err = crate::error::COORDINATOR_NOT_AVAILABLE;
    let body = FindCoordinatorResponse::prepare_coordinator_response(err, "g", 1, "h", 9092);
    assert_eq!(body.key, "g");
    assert_eq!(body.node_id, 1);
    assert_eq!(body.host, "h");
    assert_eq!(body.port, 9092);
    assert_eq!(body.error_code, err);
    assert_eq!(body.error_message, None);
    assert_eq!(
        CoordinatorResult::error_for_key(err, "g"),
        FindCoordinatorResponse::prepare_coordinator_response(err, "g", -1, "", -1),
        "error_for_key is prepareCoordinatorResponse with Node.noNode"
    );

    let prepared = FindCoordinatorResponse::prepare_response(err, "g", 1, "h", 9092);
    assert_eq!(prepared, vec![body.clone()]);
    let no_node = FindCoordinatorResponse::prepare_error_response(["g"], err);
    assert_ne!(
        prepared, no_node,
        "prepareResponse writes Node from the argument; prepareErrorResponse uses noNode"
    );

    let none = FindCoordinatorResponse::prepare_response(0, "g", 1, "h", 9092);
    for version in [1_i16, 3, 4, 6] {
        let mut via_prepare = BytesMut::new();
        encode_find_coordinator_response_coordinators(&mut via_prepare, version, &none).unwrap();
        let mut via_conv = BytesMut::new();
        encode_find_coordinator_response(&mut via_conv, version, 1, "h", 9092, "g").unwrap();
        assert_eq!(
            via_prepare, via_conv,
            "prepareResponse(NONE, node) matches convenience encode"
        );
        check_find_coordinator_prepare_response_encode(version, 0, "g", 1, "h", 9092);
    }

    check_find_coordinator_prepare_response_encode(1, err, "g", 1, "h", 9092);
    check_find_coordinator_prepare_response_encode(3, err, "g", 1, "h", 9092);
    check_find_coordinator_prepare_response_encode(4, err, "g", 1, "h", 9092);
    check_find_coordinator_prepare_response_encode(6, err, "g", 1, "h", 9092);

    for version in [1_i16, 3] {
        let mut buf = BytesMut::new();
        encode_find_coordinator_response_coordinators(&mut buf, version, &prepared).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) =
            decode_find_coordinator_response_coordinators(&mut cur, version).unwrap();
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
        assert_eq!(decoded.len(), 1);
        let first = decoded.first().expect("v1-v3 coordinator");
        assert_eq!(first.key, "", "v1-v3 omit Key even when the body has one");
        assert_eq!(first.node_id, 1);
        assert_eq!(first.host, "h");
        assert_eq!(first.port, 9092);
        assert_eq!(first.error_code, err);
        assert_eq!(first.error_message, None);
        assert_eq!(throttle, 0);
    }
    for version in [4_i16, 6] {
        let mut buf = BytesMut::new();
        encode_find_coordinator_response_coordinators(&mut buf, version, &prepared).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) =
            decode_find_coordinator_response_coordinators(&mut cur, version).unwrap();
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
        assert_eq!(decoded, prepared);
        assert_eq!(throttle, 0);
    }
}
fn check_find_coordinator_prepare_response_encode(
    version: i16,
    error_code: i16,
    key: &str,
    node_id: i32,
    host: &str,
    port: i32,
) {
    let prepared = FindCoordinatorResponse::prepare_response(error_code, key, node_id, host, port);
    let mut buf = BytesMut::new();
    encode_find_coordinator_response_coordinators(&mut buf, version, &prepared).unwrap();
    let mut cur = buf.as_ref();
    drop(decode_find_coordinator_response_coordinators(&mut cur, version).unwrap());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn find_coordinator_builder_matches_java() {
    let batched = encode_find_coordinator_request_keys(
        &mut BytesMut::new(),
        1,
        &["g", "h"],
        COORDINATOR_GROUP,
    )
    .unwrap_err();
    assert!(
        matches!(batched, Error::Unsupported(_)),
        "two keys on v1 is Java NoBatchedFindCoordinatorsException, got {batched}"
    );
    assert!(
        batched
            .to_string()
            .contains("Cannot create a v1 FindCoordinator request"),
        "got {batched}"
    );
    let empty =
        encode_find_coordinator_request_keys(&mut BytesMut::new(), 3, &[], COORDINATOR_GROUP)
            .unwrap_err();
    assert!(
        empty
            .to_string()
            .contains("does not support CoordinatorKeys"),
        "empty keys below v4 stays crate API, got {empty}"
    );
    encode_find_coordinator_request_keys(&mut BytesMut::new(), 4, &[], COORDINATOR_GROUP).unwrap();
    let v0 = encode_find_coordinator_request_keys(
        &mut BytesMut::new(),
        0,
        &["g", "h"],
        COORDINATOR_GROUP,
    )
    .unwrap_err();
    assert!(
        v0.to_string()
            .contains("features supported only in 4 or later"),
        "v0 refuses batched coordinator keys, got {v0}"
    );
}
#[test]
fn offset_delete_not_coordinator_is_not_at_byte_four() {
    let mut buf = BytesMut::new();
    encode_offset_delete_response(&mut buf, crate::error::NOT_COORDINATOR, &[]).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_COORDINATOR,
        "error is at bytes 0-1; throttle occupies bytes 2-5"
    );
    let mut cur = &buf[..];
    let (err, results, ..) = decode_offset_delete_response(&mut cur).unwrap();
    assert_eq!(err, crate::error::NOT_COORDINATOR);
    assert!(results.is_empty());
    assert!(
        !cur.has_remaining(),
        "OffsetDelete v0 NOT_COORDINATOR must be read in full"
    );
}
