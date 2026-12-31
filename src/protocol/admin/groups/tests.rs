use super::*;
use crate::protocol::admin::consumer_groups::{
    encode_consumer_group_describe_ids, encode_consumer_group_describe_request,
};
use crate::protocol::admin::share_groups::{
    encode_share_group_describe_ids, encode_share_group_describe_request,
};
use crate::protocol::admin::transactions::{
    encode_describe_transactions_ids, encode_describe_transactions_request,
};
use std::collections::HashMap;

#[test]
fn describe_groups_response_error_counts_matches_java() {
    assert!(DescribeGroupsResponse::error_counts(&[]).is_empty());
    let counts = DescribeGroupsResponse::error_counts(&[
        DescribedGroup::new("ok", 0),
        DescribedGroup::new("gone", crate::error::GROUP_ID_NOT_FOUND),
        DescribedGroup::new("ok2", 0),
        DescribedGroup::new("moved", crate::error::NOT_COORDINATOR),
    ]);
    assert_eq!(
        counts,
        HashMap::from([
            (0, 2),
            (crate::error::GROUP_ID_NOT_FOUND, 1),
            (crate::error::NOT_COORDINATOR, 1),
        ])
    );
}

#[test]
fn list_groups_response_error_counts_matches_java() {
    // Java ListGroupsResponse.errorCounts:
    // errorCounts(Errors.forCode(data.errorCode())), including NONE
    // (AbstractResponse.errorCounts is Collections.singletonMap).
    // Official Java ListGroupsResponse.errorCounts. Java
    // ListGroupsResponse has no error() helper. Listed groups are
    // not counted. This is not DeleteGroups errorCounts /
    // DescribeGroups errorCounts / SaslHandshake errorCounts.
    assert_eq!(
        ListGroupsResponse {
            error_code: 0,
            groups: Vec::new(),
        }
        .error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    assert_eq!(
        ListGroupsResponse {
            error_code: crate::error::COORDINATOR_NOT_AVAILABLE,
            groups: vec![ListedGroup::new("g")],
        }
        .error_counts(),
        HashMap::from([(crate::error::COORDINATOR_NOT_AVAILABLE, 1)])
    );
    for version in 0..=5_i16 {
        let mut resp = BytesMut::new();
        encode_list_groups_response(
            &mut resp,
            version,
            &ListGroupsResponse {
                error_code: crate::error::COORDINATOR_NOT_AVAILABLE,
                groups: vec![ListedGroup::new("g")],
            },
        )
        .unwrap();
        let mut cur = &resp[..];
        let (decoded, ..) = decode_list_groups_response(&mut cur, version).unwrap();
        assert_eq!(
            decoded.error_counts(),
            HashMap::from([(crate::error::COORDINATOR_NOT_AVAILABLE, 1)]),
            "ListGroups v{version} errorCounts must count the decoded code"
        );
        assert!(
            cur.is_empty(),
            "ListGroups v{version} errorCounts leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
}

#[test]
fn delete_groups_response_error_counts_matches_java() {
    assert!(DeleteGroupsResponse::error_counts(&[]).is_empty());
    let results = [
        DeletableGroupResult::new("ok", 0),
        DeletableGroupResult::new("busy", crate::error::NON_EMPTY_GROUP),
        DeletableGroupResult::new("ok2", 0),
        DeletableGroupResult::new("gone", crate::error::GROUP_ID_NOT_FOUND),
    ];
    let counts = DeleteGroupsResponse::error_counts(&results);
    assert_eq!(
        counts,
        HashMap::from([
            (0, 2),
            (crate::error::NON_EMPTY_GROUP, 1),
            (crate::error::GROUP_ID_NOT_FOUND, 1),
        ])
    );
    assert_eq!(
        DeleteGroupsResponse::errors(&results),
        HashMap::from([
            ("ok".into(), 0),
            ("busy".into(), crate::error::NON_EMPTY_GROUP),
            ("ok2".into(), 0),
            ("gone".into(), crate::error::GROUP_ID_NOT_FOUND),
        ])
    );
    assert!(DeleteGroupsResponse::errors(&[]).is_empty());
    assert_eq!(DeleteGroupsResponse::get(&results, "ok").unwrap(), 0);
    assert_eq!(
        DeleteGroupsResponse::get(&results, "busy").unwrap(),
        crate::error::NON_EMPTY_GROUP
    );
    let missing = DeleteGroupsResponse::get(&results, "missing").unwrap_err();
    assert!(
        missing
            .to_string()
            .contains("could not find group missing in the delete group response"),
        "{missing}"
    );
    let empty_missing = DeleteGroupsResponse::get(&[], "g").unwrap_err();
    assert!(
        empty_missing
            .to_string()
            .contains("could not find group g in the delete group response"),
        "{empty_missing}"
    );
}

#[test]
fn borrowed_coordinator_ids_match_owned_ids() {
    let owned = vec![
        "orders-group-name-is-long".to_string(),
        "payments".to_string(),
    ];
    let borrowed = ["orders-group-name-is-long", "payments"];
    let mut expected = BytesMut::new();
    let mut got = BytesMut::new();
    encode_describe_transactions_request(&mut expected, &owned).unwrap();
    encode_describe_transactions_ids(&mut got, &borrowed).unwrap();
    assert_eq!(got.as_ref(), expected.as_ref(), "describe transactions");
    for version in [0_i16, 1] {
        expected.clear();
        got.clear();
        encode_consumer_group_describe_request(&mut expected, version, &owned, true).unwrap();
        encode_consumer_group_describe_ids(&mut got, version, &borrowed, true).unwrap();
        assert_eq!(got.as_ref(), expected.as_ref(), "consumer {version}");
        expected.clear();
        got.clear();
        encode_share_group_describe_request(&mut expected, version, &owned, false).unwrap();
        encode_share_group_describe_ids(&mut got, version, &borrowed, false).unwrap();
        assert_eq!(got.as_ref(), expected.as_ref(), "share {version}");
    }
    for version in [0_i16, 3, 6] {
        expected.clear();
        got.clear();
        encode_describe_groups_request(&mut expected, version, &owned, true).unwrap();
        encode_describe_groups_ids(&mut got, version, &borrowed, true).unwrap();
        assert_eq!(got.as_ref(), expected.as_ref(), "describe groups {version}");
    }
    for version in [0_i16, 2] {
        expected.clear();
        got.clear();
        encode_delete_groups_request(&mut expected, version, &owned).unwrap();
        encode_delete_groups_ids(&mut got, version, &borrowed).unwrap();
        assert_eq!(got.as_ref(), expected.as_ref(), "delete groups {version}");
    }
}

#[test]
fn describe_groups_v6_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 15
    // validVersions 0-6, flexibleVersions 5+, listeners broker only.
    // This crate speaks 0–6; this fixture is v6. Not copied from
    // DescribeClientQuotas (top-level ErrorCode at bytes 4-5),
    // ConsumerGroupDescribe (first-group ErrorCode at bytes 5-6),
    // or DescribeProducers (first-partition ErrorCode at bytes 12-13).
    const REQ: &[u8] = &[0x02, 0x02, 0x67, 0x00, 0x00];
    const RESP_16: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x10, 0x00, 0x02, 0x67, 0x01, 0x01, 0x01, 0x01, 0x80,
        0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let ids = vec!["g".to_string()];
    let mut buf = BytesMut::new();
    encode_describe_groups_request(&mut buf, 6, &ids, false).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = vec![DescribedGroup::new("g", crate::error::NOT_COORDINATOR)];
    assert_eq!(resp[0].group_state, DescribeGroupsResponse::UNKNOWN_STATE);
    assert_eq!(
        resp[0].protocol_type,
        DescribeGroupsResponse::UNKNOWN_PROTOCOL_TYPE
    );
    assert_eq!(
        resp[0].protocol_data,
        DescribeGroupsResponse::UNKNOWN_PROTOCOL
    );
    assert_eq!(
        resp[0].authorized_operations,
        DescribeGroupsResponse::AUTHORIZED_OPERATIONS_OMITTED
    );
    assert_eq!(
        DescribeGroupsRequest::error_described_group_list(["g"], crate::error::NOT_COORDINATOR),
        resp
    );
    assert!(DescribeGroupsRequest::error_described_group_list(
        Vec::<String>::new(),
        crate::error::NOT_COORDINATOR
    )
    .is_empty());
    let member =
        DescribeGroupsResponse::group_member("m", Some("gi"), "cid", "chost", &[1, 2], &[3]);
    assert_eq!(member.member_id, "m");
    assert_eq!(member.group_instance_id.as_deref(), Some("gi"));
    assert_eq!(member.client_id, "cid");
    assert_eq!(member.client_host, "chost");
    assert_eq!(member.member_assignment, vec![1, 2]);
    assert_eq!(member.member_metadata, vec![3]);
    let no_instance = DescribeGroupsResponse::group_member("m", None, "c", "h", &[], &[]);
    assert!(no_instance.group_instance_id.is_none());
    assert!(no_instance.member_assignment.is_empty());
    assert!(no_instance.member_metadata.is_empty());
    let stable = DescribeGroupsResponse::group_metadata(
        "g",
        0,
        "Stable",
        "consumer",
        "range",
        vec![member],
        8,
    );
    assert_eq!(stable.group_id, "g");
    assert_eq!(stable.error_code, 0);
    assert!(stable.error_message.is_none());
    assert_eq!(stable.group_state, "Stable");
    assert_eq!(stable.protocol_type, "consumer");
    assert_eq!(stable.protocol_data, "range");
    assert_eq!(stable.members.len(), 1);
    assert_eq!(stable.authorized_operations, 8);
    assert_eq!(
        DescribeGroupsResponse::group_metadata(
            "g",
            crate::error::NOT_COORDINATOR,
            DescribeGroupsResponse::UNKNOWN_STATE,
            DescribeGroupsResponse::UNKNOWN_PROTOCOL_TYPE,
            DescribeGroupsResponse::UNKNOWN_PROTOCOL,
            Vec::new(),
            DescribeGroupsResponse::AUTHORIZED_OPERATIONS_OMITTED,
        ),
        DescribedGroup::new("g", crate::error::NOT_COORDINATOR)
    );
    assert_eq!(
        DescribeGroupsResponse::group_error("g", crate::error::NOT_COORDINATOR, None),
        DescribedGroup::new("g", crate::error::NOT_COORDINATOR)
    );
    let with_msg = DescribeGroupsResponse::group_error(
        "g",
        crate::error::NOT_COORDINATOR,
        Some("no such group"),
    );
    assert_eq!(with_msg.error_message.as_deref(), Some("no such group"));
    assert_eq!(with_msg.group_state, DescribeGroupsResponse::UNKNOWN_STATE);
    assert_eq!(
        with_msg.protocol_type,
        DescribeGroupsResponse::UNKNOWN_PROTOCOL_TYPE
    );
    assert_eq!(
        with_msg.protocol_data,
        DescribeGroupsResponse::UNKNOWN_PROTOCOL
    );
    assert!(with_msg.members.is_empty());
    assert_eq!(
        with_msg.authorized_operations,
        DescribeGroupsResponse::AUTHORIZED_OPERATIONS_OMITTED
    );
    assert_eq!(
        DescribeGroupsResponse::AUTHORIZED_OPERATIONS_OMITTED,
        AUTHORIZED_OPERATIONS_OMITTED
    );
    assert!(!DescribeGroupsResponse::should_client_throttle(1));
    assert!(DescribeGroupsResponse::should_client_throttle(2));
    buf.clear();
    encode_describe_groups_response(&mut buf, 6, &resp).unwrap();
    assert_eq!(&buf[..], RESP_16);
}

#[test]
fn describe_groups_v2_request_omits_include_authorized_operations() {
    // Official JSON: IncludeAuthorizedOperations is v3+. v0–v2 are
    // the same request: classic Groups only.
    const REQ_V2: &[u8] = &[0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x67];
    const REQ_V3: &[u8] = &[0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x67, 0x01];
    let ids = vec!["g".to_string()];
    let mut buf = BytesMut::new();
    encode_describe_groups_request(&mut buf, 2, &ids, true).unwrap();
    assert_eq!(&buf[..], REQ_V2);
    let mut cur = &buf[..];
    let (got, include) = decode_describe_groups_request(&mut cur, 2).unwrap();
    assert_eq!(got, ids);
    assert!(
        !include,
        "v2 has no IncludeAuthorizedOperations; decode fills false"
    );
    assert!(
        !cur.has_remaining(),
        "DescribeGroups v2 request leftover-empty"
    );
    buf.clear();
    encode_describe_groups_request(&mut buf, 3, &ids, true).unwrap();
    assert_eq!(&buf[..], REQ_V3);
    assert_ne!(REQ_V2, REQ_V3, "v3 must send IncludeAuthorizedOperations");
}

#[test]
fn describe_groups_v0_and_v4_and_v5_fixtures() {
    const REQ_V0: &[u8] = &[0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x67];
    const RESP_V0_16: &[u8] = &[
        0x00, 0x00, 0x00, 0x01, 0x00, 0x10, 0x00, 0x01, 0x67, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00,
    ];
    const RESP_V4_16: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x10, 0x00, 0x01, 0x67, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80, 0x00, 0x00, 0x00,
    ];
    const RESP_V5_16: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x10, 0x02, 0x67, 0x01, 0x01, 0x01, 0x01, 0x80, 0x00,
        0x00, 0x00, 0x00, 0x00,
    ];
    const RESP_V6_16: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x10, 0x00, 0x02, 0x67, 0x01, 0x01, 0x01, 0x01, 0x80,
        0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let ids = vec!["g".to_string()];
    let resp = vec![DescribedGroup::new("g", crate::error::NOT_COORDINATOR)];
    let mut buf = BytesMut::new();
    encode_describe_groups_request(&mut buf, 0, &ids, true).unwrap();
    assert_eq!(&buf[..], REQ_V0);
    buf.clear();
    encode_describe_groups_response(&mut buf, 0, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V0_16);
    buf.clear();
    encode_describe_groups_response(&mut buf, 4, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V4_16);
    buf.clear();
    encode_describe_groups_response(&mut buf, 5, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V5_16);
    assert_ne!(
        RESP_V5_16, RESP_V6_16,
        "v5 must not send ErrorMessage (v6+)"
    );
    assert_eq!(crate::protocol::api_keys::pick_version(0, 6, 0, 6), Some(6));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 5, 0, 6), Some(5));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 0, 6), Some(0));
    assert_eq!(crate::protocol::api_keys::pick_version(7, 7, 0, 6), None);
}

#[test]
fn describe_groups_v4_sends_group_instance_id_v3_does_not() {
    let mut member = DescribedGroupMember::new("m", "c", "h");
    member.group_instance_id = Some("i1".into());
    let resp = vec![DescribedGroup {
        error_code: 0,
        error_message: Some("x".into()),
        group_id: "g".into(),
        group_state: String::new(),
        protocol_type: String::new(),
        protocol_data: String::new(),
        members: vec![member.clone()],
        authorized_operations: AUTHORIZED_OPERATIONS_OMITTED,
    }];
    let mut buf = BytesMut::new();
    encode_describe_groups_response(&mut buf, 3, &resp).unwrap();
    let mut cur = &buf[..];
    let (got, ..) = decode_describe_groups_response(&mut cur, 3).unwrap();
    assert!(
        !cur.has_remaining(),
        "DescribeGroups v3 response leftover-empty"
    );
    assert!(
        got[0].members[0].group_instance_id.is_none(),
        "v3 must not send GroupInstanceId"
    );
    assert!(
        got[0].error_message.is_none(),
        "v3 must not send ErrorMessage"
    );
    buf.clear();
    encode_describe_groups_response(&mut buf, 4, &resp).unwrap();
    let mut cur = &buf[..];
    let (got, ..) = decode_describe_groups_response(&mut cur, 4).unwrap();
    assert!(
        !cur.has_remaining(),
        "DescribeGroups v4 response leftover-empty"
    );
    assert_eq!(got[0].members[0].group_instance_id.as_deref(), Some("i1"));
    assert!(
        got[0].error_message.is_none(),
        "v4 must not send ErrorMessage"
    );
}

#[test]
fn describe_groups_v6_roundtrip_is_leftover_empty() {
    let ids = vec!["g".to_string(), "g2".to_string()];
    let mut buf = BytesMut::new();
    encode_describe_groups_request(&mut buf, 6, &ids, true).unwrap();
    let mut cur = &buf[..];
    let (got, include) = decode_describe_groups_request(&mut cur, 6).unwrap();
    assert_eq!(got, ids);
    assert!(include);
    assert!(
        !cur.has_remaining(),
        "DescribeGroups v6 request must be leftover-empty"
    );

    let mut member = DescribedGroupMember::new("m1", "c", "h");
    member.group_instance_id = Some("i1".into());
    member.member_metadata = vec![0x01];
    member.member_assignment = vec![0x02];
    let resp = vec![DescribedGroup {
        error_code: 0,
        error_message: None,
        group_id: "g".into(),
        group_state: "Stable".into(),
        protocol_type: "consumer".into(),
        protocol_data: "range".into(),
        members: vec![member],
        authorized_operations: AUTHORIZED_OPERATIONS_OMITTED,
    }];
    buf.clear();
    encode_describe_groups_response(&mut buf, 6, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_groups_response(&mut cur, 6).unwrap().0,
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeGroups v6 response must be leftover-empty"
    );
}

#[test]
fn describe_groups_v7_is_not_spoken() {
    let mut buf = BytesMut::new();
    let err = encode_describe_groups_request(&mut buf, 7, &[], false).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v7+ is not spoken, got {err}"
    );
}

#[test]
fn describe_groups_first_group_error_code_is_at_bytes_5_6() {
    // Official v6 body: throttle INT32, compact Groups of
    // {ErrorCode, ...}. Measured independently from Apache
    // DescribeGroupsResponse.json and a kafka-protocol 0.18.0
    // broker encode (`features = ["broker"]`) on leftover-empty
    // fixture group "g". Do not assume bytes 4-5 from
    // DescribeClientQuotas, bytes 5-6 from ConsumerGroupDescribe,
    // or bytes 12-13 from DescribeProducers.
    let resp = vec![DescribedGroup::new("g", crate::error::NOT_COORDINATOR)];
    let mut buf = BytesMut::new();
    encode_describe_groups_response(&mut buf, 6, &resp).unwrap();
    let b5 = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b5, b6]),
        crate::error::NOT_COORDINATOR,
        "v6 first-group ErrorCode must be the INT16 at bytes 5-6"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5b = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5b]),
        crate::error::NOT_COORDINATOR,
        "v6 ErrorCode is not a top-level field at bytes 4-5"
    );
    let b12 = buf.get(12).copied().unwrap();
    let b13 = buf.get(13).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b12, b13]),
        crate::error::NOT_COORDINATOR,
        "v6 ErrorCode is not at DescribeProducers first-partition bytes 12-13"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_groups_response(&mut cur, 6).unwrap().0,
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeGroups v6 ErrorCode body must be leftover-empty"
    );
}

#[test]
fn describe_groups_throttle_time_ms_matches_java() {
    let err = DescribeGroupsRequest::error_described_group_list(["g"], 16);
    for version in [1_i16, 2, 4, 5, 6] {
        let mut buf = BytesMut::new();
        DescribeGroupsRequest::error_response(&mut buf, version, ["g"], 16, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_describe_groups_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "DescribeGroups v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut buf = BytesMut::new();
    DescribeGroupsRequest::error_response(&mut buf, 0, ["g"], 16, 3_600_000).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_describe_groups_response(&mut cur, 0).unwrap();
    assert_eq!(decoded, err);
    assert!(
        cur.is_empty(),
        "DescribeGroups v0 ThrottleTimeMs leftover-empty"
    );
    assert_eq!(
        throttle, 0,
        "DescribeGroups v0 omits ThrottleTimeMs even when the body has a non-zero value"
    );

    let mut with = BytesMut::new();
    encode_describe_groups_response_with_throttle(&mut with, 1, &err, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_describe_groups_response_with_throttle(&mut zero, 1, &err, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_describe_groups_response(&mut conv, 1, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_describe_groups_response still writes ThrottleTimeMs 0"
    );
    let mut v0_with = BytesMut::new();
    encode_describe_groups_response_with_throttle(&mut v0_with, 0, &err, 3_600_000).unwrap();
    let mut v0_zero = BytesMut::new();
    encode_describe_groups_response_with_throttle(&mut v0_zero, 0, &err, 0).unwrap();
    assert_eq!(
        &v0_with[..],
        &v0_zero[..],
        "v0 encode omits ThrottleTimeMs even when the body has a non-zero value"
    );
    assert_ne!(
        &v0_with[..],
        &with[..],
        "v1 adds ThrottleTimeMs before Groups"
    );

    for version in [0_i16, 1, 4, 6] {
        let mut expected = BytesMut::new();
        encode_describe_groups_response_with_throttle(&mut expected, version, &err, 3_600_000)
            .unwrap();
        let mut got = BytesMut::new();
        DescribeGroupsRequest::error_response(&mut got, version, ["g"], 16, 3_600_000).unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "DescribeGroups v{version} getErrorResponse must match with_throttle encode"
        );
        let mut cur = got.as_ref();
        let (_, throttle) = decode_describe_groups_response(&mut cur, version).unwrap();
        if version >= 1 {
            assert_eq!(throttle, 3_600_000);
        } else {
            assert_eq!(throttle, 0);
        }
        assert!(
            cur.is_empty(),
            "DescribeGroups v{version} getErrorResponse leftover-empty"
        );
    }
}

#[test]
fn list_groups_v5_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 16
    // validVersions 0-5, flexibleVersions 3+, listeners broker only.
    // This crate speaks 0–5; this fixture is v5. Not copied from
    // DescribeGroups (first-group ErrorCode at bytes 5-6),
    // DescribeClientQuotas (top-level ErrorCode at bytes 4-5,
    // different fields after), or DescribeProducers
    // (first-partition ErrorCode at bytes 12-13).
    const REQ: &[u8] = &[
        0x02, 0x07, 0x53, 0x74, 0x61, 0x62, 0x6c, 0x65, 0x02, 0x08, 0x63, 0x6c, 0x61, 0x73, 0x73,
        0x69, 0x63, 0x00,
    ];
    const RESP_15: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x0f, 0x02, 0x02, 0x67, 0x01, 0x01, 0x01, 0x00, 0x00,
    ];
    let states = vec!["Stable".to_string()];
    let types = vec!["classic".to_string()];
    let mut buf = BytesMut::new();
    encode_list_groups_request(&mut buf, 5, &states, &types).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = ListGroupsResponse {
        error_code: crate::error::COORDINATOR_NOT_AVAILABLE,
        groups: vec![ListedGroup::new("g")],
    };
    assert!(!ListGroupsResponse::should_client_throttle(1));
    assert!(ListGroupsResponse::should_client_throttle(2));
    buf.clear();
    encode_list_groups_response(&mut buf, 5, &resp).unwrap();
    assert_eq!(&buf[..], RESP_15);
}

#[test]
fn list_groups_error_response_matches_java() {
    // Java ListGroupsRequest.getErrorResponse: empty Groups, throttle
    // JSON default 0 on v1+. StatesFilter / TypesFilter are not copied.
    for version in [0_i16, 1, 3, 5] {
        let mut expected = BytesMut::new();
        encode_list_groups_response(
            &mut expected,
            version,
            &ListGroupsResponse {
                error_code: 16,
                groups: Vec::new(),
            },
        )
        .unwrap();
        let mut got = BytesMut::new();
        ListGroupsRequest::error_response(&mut got, version, 16, 0).unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "ListGroups v{version} getErrorResponse must match empty-Groups encode"
        );
        let mut cur = &got[..];
        let (decoded, ..) = decode_list_groups_response(&mut cur, version).unwrap();
        assert_eq!(decoded.error_code, 16);
        assert!(decoded.groups.is_empty(), "v{version} Groups must be empty");
        assert!(
            cur.is_empty(),
            "ListGroups v{version} getErrorResponse leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
    let mut v0 = BytesMut::new();
    ListGroupsRequest::error_response(&mut v0, 0, 16, 0).unwrap();
    let mut v1 = BytesMut::new();
    ListGroupsRequest::error_response(&mut v1, 1, 16, 0).unwrap();
    assert_ne!(&v0[..], &v1[..], "v1+ getErrorResponse includes throttle");
    let mut with_group = BytesMut::new();
    encode_list_groups_response(
        &mut with_group,
        5,
        &ListGroupsResponse {
            error_code: 16,
            groups: vec![ListedGroup::new("g")],
        },
    )
    .unwrap();
    let mut empty = BytesMut::new();
    ListGroupsRequest::error_response(&mut empty, 5, 16, 0).unwrap();
    assert_ne!(
        &empty[..],
        &with_group[..],
        "getErrorResponse must not copy a request group listing"
    );
}

#[test]
fn list_groups_throttle_time_ms_matches_java() {
    for version in [1_i16, 2, 3, 4, 5] {
        let mut buf = BytesMut::new();
        ListGroupsRequest::error_response(&mut buf, version, 16, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_list_groups_response(&mut cur, version).unwrap();
        assert_eq!(decoded.error_code, 16);
        assert!(decoded.groups.is_empty());
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "ListGroups v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut buf = BytesMut::new();
    ListGroupsRequest::error_response(&mut buf, 0, 16, 3_600_000).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_list_groups_response(&mut cur, 0).unwrap();
    assert_eq!(decoded.error_code, 16);
    assert!(decoded.groups.is_empty());
    assert!(
        cur.is_empty(),
        "ListGroups v0 ThrottleTimeMs leftover-empty"
    );
    assert_eq!(
        throttle, 0,
        "ListGroups v0 omits ThrottleTimeMs even when the body has a non-zero value"
    );

    let empty = ListGroupsResponse {
        error_code: 16,
        groups: Vec::new(),
    };
    let mut with = BytesMut::new();
    encode_list_groups_response_with_throttle(&mut with, 1, &empty, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_list_groups_response_with_throttle(&mut zero, 1, &empty, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_list_groups_response(&mut conv, 1, &empty).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_list_groups_response still writes ThrottleTimeMs 0"
    );
    let mut v0_with = BytesMut::new();
    encode_list_groups_response_with_throttle(&mut v0_with, 0, &empty, 3_600_000).unwrap();
    let mut v0_zero = BytesMut::new();
    encode_list_groups_response_with_throttle(&mut v0_zero, 0, &empty, 0).unwrap();
    assert_eq!(
        &v0_with[..],
        &v0_zero[..],
        "v0 encode omits ThrottleTimeMs even when the body has a non-zero value"
    );
    assert_ne!(
        &v0_with[..],
        &with[..],
        "v1 adds ThrottleTimeMs before ErrorCode"
    );

    for version in [0_i16, 1, 3, 5] {
        let mut expected = BytesMut::new();
        encode_list_groups_response_with_throttle(&mut expected, version, &empty, 3_600_000)
            .unwrap();
        let mut got = BytesMut::new();
        ListGroupsRequest::error_response(&mut got, version, 16, 3_600_000).unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "ListGroups v{version} getErrorResponse must match with_throttle encode"
        );
        let mut cur = got.as_ref();
        let (_, throttle) = decode_list_groups_response(&mut cur, version).unwrap();
        if version >= 1 {
            assert_eq!(throttle, 3_600_000);
        } else {
            assert_eq!(throttle, 0);
        }
        assert!(
            cur.is_empty(),
            "ListGroups v{version} getErrorResponse leftover-empty"
        );
    }
}

#[test]
fn list_groups_v0_v3_v4_omit_later_fields() {
    const REQ_V0: &[u8] = &[];
    const REQ_V3: &[u8] = &[0x00];
    const REQ_V4: &[u8] = &[0x02, 0x07, 0x53, 0x74, 0x61, 0x62, 0x6c, 0x65, 0x00];
    const RESP_V0_15: &[u8] = &[
        0x00, 0x0f, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x67, 0x00, 0x00,
    ];
    const RESP_V3_15: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x0f, 0x02, 0x02, 0x67, 0x01, 0x00, 0x00,
    ];
    const RESP_V4_15: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x0f, 0x02, 0x02, 0x67, 0x01, 0x01, 0x00, 0x00,
    ];
    const RESP_V5_15: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x0f, 0x02, 0x02, 0x67, 0x01, 0x01, 0x01, 0x00, 0x00,
    ];
    let states = vec!["Stable".to_string()];
    let types = vec!["classic".to_string()];
    let resp = ListGroupsResponse {
        error_code: crate::error::COORDINATOR_NOT_AVAILABLE,
        groups: vec![ListedGroup::new("g")],
    };
    let mut buf = BytesMut::new();
    encode_list_groups_request(&mut buf, 0, &states, &types).unwrap();
    assert_eq!(&buf[..], REQ_V0);
    let mut cur = &buf[..];
    let (got_s, got_t) = decode_list_groups_request(&mut cur, 0).unwrap();
    assert!(got_s.is_empty() && got_t.is_empty());
    assert!(!cur.has_remaining(), "ListGroups v0 request leftover-empty");
    buf.clear();
    encode_list_groups_request(&mut buf, 3, &states, &types).unwrap();
    assert_eq!(&buf[..], REQ_V3);
    buf.clear();
    encode_list_groups_request(&mut buf, 4, &states, &types).unwrap();
    assert_eq!(&buf[..], REQ_V4);
    let mut cur = &buf[..];
    let (got_s, got_t) = decode_list_groups_request(&mut cur, 4).unwrap();
    assert_eq!(got_s, states);
    assert!(got_t.is_empty(), "v4 must not send TypesFilter");
    assert!(!cur.has_remaining(), "ListGroups v4 request leftover-empty");
    buf.clear();
    encode_list_groups_response(&mut buf, 0, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V0_15);
    buf.clear();
    encode_list_groups_response(&mut buf, 3, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V3_15);
    buf.clear();
    encode_list_groups_response(&mut buf, 4, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V4_15);
    assert_ne!(RESP_V4_15, RESP_V5_15, "v4 must not send GroupType");
    assert_eq!(crate::protocol::api_keys::pick_version(0, 5, 0, 5), Some(5));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 4, 0, 5), Some(4));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 0, 5), Some(0));
    assert_eq!(crate::protocol::api_keys::pick_version(6, 6, 0, 5), None);
}

#[test]
fn list_groups_request_build_matches_java() {
    let empty: [String; 0] = [];
    let states = vec!["Stable".to_string()];
    let types = vec!["classic".to_string()];
    ListGroupsRequest::build(3, &empty, &empty).unwrap();
    ListGroupsRequest::build(4, &states, &empty).unwrap();
    ListGroupsRequest::build(4, &empty, &empty).unwrap();
    ListGroupsRequest::build(5, &states, &types).unwrap();
    ListGroupsRequest::build(5, &empty, &empty).unwrap();
    let v3_states = ListGroupsRequest::build(3, &states, &empty).unwrap_err();
    assert!(
        matches!(v3_states, Error::Unsupported(_)),
        "v3 with StatesFilter is Java UnsupportedVersionException, got {v3_states}"
    );
    assert!(
        v3_states
            .to_string()
            .contains("need v4 or newer to request groups by states"),
        "got {v3_states}"
    );
    let v4_types = ListGroupsRequest::build(4, &empty, &types).unwrap_err();
    assert!(
        matches!(v4_types, Error::Unsupported(_)),
        "v4 with TypesFilter is Java UnsupportedVersionException, got {v4_types}"
    );
    assert!(
        v4_types
            .to_string()
            .contains("need v5 or newer to request groups by type"),
        "got {v4_types}"
    );
    let blank = vec![String::new()];
    let empty_str = ListGroupsRequest::build(3, &blank, &empty).unwrap_err();
    assert!(
        matches!(empty_str, Error::Unsupported(_)),
        "a list of empty strings is still present (Java !isEmpty()), got {empty_str}"
    );
    encode_list_groups_request(&mut BytesMut::new(), 0, &states, &types).unwrap();
    assert!(
        ListGroupsRequest::build(0, &states, &types).is_err(),
        "encode omits StatesFilter below v4 and TypesFilter below v5; Builder.build rejects them"
    );

    for version in [4_i16, 5] {
        ListGroupsRequest::build(version, &states, &empty).unwrap();
        let mut buf = BytesMut::new();
        encode_list_groups_request(&mut buf, version, &states, &empty).unwrap();
        let mut cur = buf.as_ref();
        let (got_s, got_t) = decode_list_groups_request(&mut cur, version).unwrap();
        assert_eq!(got_s, states);
        assert!(got_t.is_empty());
        assert!(
            !cur.has_remaining(),
            "ListGroups v{version} Builder.build leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
    for version in [0_i16, 3, 4, 5] {
        ListGroupsRequest::build(version, &empty, &empty).unwrap();
        let mut buf = BytesMut::new();
        encode_list_groups_request(&mut buf, version, &empty, &empty).unwrap();
        let mut cur = buf.as_ref();
        let (got_s, got_t) = decode_list_groups_request(&mut cur, version).unwrap();
        assert!(got_s.is_empty() && got_t.is_empty());
        assert!(
            !cur.has_remaining(),
            "ListGroups v{version} Builder.build empty leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
}

#[test]
fn list_groups_v5_roundtrip_is_leftover_empty() {
    let states = vec!["Stable".to_string(), "Empty".to_string()];
    let types = vec!["classic".to_string(), "consumer".to_string()];
    let mut buf = BytesMut::new();
    encode_list_groups_request(&mut buf, 5, &states, &types).unwrap();
    let mut cur = &buf[..];
    let (got_states, got_types) = decode_list_groups_request(&mut cur, 5).unwrap();
    assert_eq!(got_states, states);
    assert_eq!(got_types, types);
    assert!(
        !cur.has_remaining(),
        "ListGroups v5 request must be leftover-empty"
    );

    let resp = ListGroupsResponse {
        error_code: 0,
        groups: vec![ListedGroup {
            group_id: "g".into(),
            protocol_type: "consumer".into(),
            group_state: "Stable".into(),
            group_type: "classic".into(),
        }],
    };
    buf.clear();
    encode_list_groups_response(&mut buf, 5, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_list_groups_response(&mut cur, 5).unwrap().0, resp);
    assert!(
        !cur.has_remaining(),
        "ListGroups v5 response must be leftover-empty"
    );
}

#[test]
fn list_groups_v6_is_not_spoken() {
    let mut buf = BytesMut::new();
    let err = encode_list_groups_request(&mut buf, 6, &[], &[]).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v6+ is not spoken, got {err}"
    );
}

#[test]
fn list_groups_error_code_is_at_bytes_4_5() {
    // Official v5 body: throttle INT32, then top-level ErrorCode
    // INT16, then compact Groups. Measured independently from
    // Apache ListGroupsResponse.json and a kafka-protocol 0.18.0
    // broker encode (`features = ["broker"]`) on leftover-empty
    // fixture group "g". Do not assume bytes 5-6 from
    // DescribeGroups / ConsumerGroupDescribe first-group, or
    // bytes 12-13 from DescribeProducers first partition. Official
    // listed errors include COORDINATOR_NOT_AVAILABLE (15), not
    // NOT_COORDINATOR (16).
    let resp = ListGroupsResponse {
        error_code: crate::error::COORDINATOR_NOT_AVAILABLE,
        groups: vec![ListedGroup::new("g")],
    };
    let mut buf = BytesMut::new();
    encode_list_groups_response(&mut buf, 5, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::COORDINATOR_NOT_AVAILABLE,
        "v5 top-level ErrorCode must be the INT16 at bytes 4-5"
    );
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5, b6]),
        crate::error::COORDINATOR_NOT_AVAILABLE,
        "v5 ErrorCode is not a first-group field at bytes 5-6"
    );
    let b12 = buf.get(12).copied().unwrap();
    let b13 = buf.get(13).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b12, b13]),
        crate::error::COORDINATOR_NOT_AVAILABLE,
        "v5 ErrorCode is not at DescribeProducers first-partition bytes 12-13"
    );
    let mut cur = &buf[..];
    assert_eq!(decode_list_groups_response(&mut cur, 5).unwrap().0, resp);
    assert!(
        !cur.has_remaining(),
        "ListGroups v5 ErrorCode body must be leftover-empty"
    );
}

#[test]
fn delete_groups_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 DeleteGroupsResponse.json ThrottleTimeMs is
    // versions 0+ (INT32 on spoken v0–v2; first field). Official
    // Java DeleteGroupsRequest.getErrorResponse /
    // DeleteGroupsResponse.throttleTimeMs set / read it.
    // encode_delete_groups_response still writes the JSON default
    // 0. KIP-219 only changes shouldClientThrottle (v1+).
    // Empty-Results v0 == v1 (classic); v2 is flexible. There is no
    // top-level ErrorCode. This crate speaks 0–2. This is not
    // DescribeCluster ThrottleTimeMs.
    let results: Vec<DeletableGroupResult> = vec![];
    for version in [0, 1, 2] {
        let mut buf = BytesMut::new();
        encode_delete_groups_response_with_throttle(&mut buf, version, &results, 3_600_000)
            .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_delete_groups_response(&mut cur, version).unwrap();
        assert_eq!(decoded, results);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "DeleteGroups v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with = BytesMut::new();
    encode_delete_groups_response_with_throttle(&mut with, 0, &results, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_delete_groups_response_with_throttle(&mut zero, 0, &results, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_delete_groups_response(&mut conv, 0, &results).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_delete_groups_response still writes ThrottleTimeMs 0"
    );

    let mut v1_with = BytesMut::new();
    encode_delete_groups_response_with_throttle(&mut v1_with, 1, &results, 3_600_000).unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "empty-Results ThrottleTimeMs bodies: v0 == v1"
    );
    let mut v2_with = BytesMut::new();
    encode_delete_groups_response_with_throttle(&mut v2_with, 2, &results, 3_600_000).unwrap();
    assert_ne!(
        &v1_with[..],
        &v2_with[..],
        "v2 adds compact arrays/strings plus tagged fields"
    );
}

#[test]
fn delete_groups_request_error_response_matches_java() {
    // Java 4.0 DeleteGroupsRequest.getErrorResponse:
    // getErrorResultCollection(data.groupsNames(), Errors.forException)
    // then setThrottleTimeMs. Copies group ids. There is no top-level
    // ErrorCode. Official Java DeleteGroupsRequest.getErrorResponse.
    // Official Java sets throttleTimeMs from the argument; convenience
    // encode still writes 0. ThrottleTimeMs is JSON 0+ (on v0 too).
    // Empty-Results v0 == v1; v2 is compact. This crate speaks 0-2.
    // This is not errorCounts / error_result_collection leftover /
    // ListGroups getErrorResponse / DescribeGroups getErrorResponse.
    let err = crate::error::INVALID_REQUEST;
    let empty = DeleteGroupsRequest::error_result_collection(Vec::<String>::new(), err);
    assert!(empty.is_empty(), "empty request copies no groups");
    let one = DeleteGroupsRequest::error_result_collection(["g"], err);
    let two = DeleteGroupsRequest::error_result_collection(["g", "g2"], err);
    let mut v0 = BytesMut::new();
    let mut v1 = BytesMut::new();
    for version in 0..=2_i16 {
        for groups in [&empty, &one, &two] {
            let ids: Vec<String> = groups.iter().map(|g| g.group_id.clone()).collect();
            let mut buf = BytesMut::new();
            DeleteGroupsRequest::error_response(&mut buf, version, ids, err, 0).unwrap();
            let mut expected = BytesMut::new();
            encode_delete_groups_response(&mut expected, version, groups).unwrap();
            assert_eq!(
                &buf[..],
                &expected[..],
                "DeleteGroups v{version} getErrorResponse must match convenience encode"
            );
            let mut cur = buf.as_ref();
            let (decoded, throttle) = decode_delete_groups_response(&mut cur, version).unwrap();
            assert_eq!(decoded, *groups);
            assert_eq!(throttle, 0);
            assert!(
                cur.is_empty(),
                "DeleteGroups v{version} getErrorResponse leftover-empty; leftover {} bytes",
                cur.len()
            );
        }
        let mut buf = BytesMut::new();
        DeleteGroupsRequest::error_response(&mut buf, version, ["g"], err, 0).unwrap();
        if version == 0 {
            v0.extend_from_slice(&buf);
        }
        if version == 1 {
            v1.extend_from_slice(&buf);
        }
    }
    let mut v2 = BytesMut::new();
    DeleteGroupsRequest::error_response(&mut v2, 2, ["g"], err, 0).unwrap();
    assert_eq!(
        &v0[..],
        &v1[..],
        "empty-Results getErrorResponse v0 and v1 bodies match (both classic)"
    );
    assert_ne!(
        &v1[..],
        &v2[..],
        "v2 adds compact arrays/strings plus tagged fields"
    );
    let mut with = BytesMut::new();
    DeleteGroupsRequest::error_response(&mut with, 0, ["g"], err, 3_600_000).unwrap();
    let mut expected_with = BytesMut::new();
    encode_delete_groups_response_with_throttle(&mut expected_with, 0, &one, 3_600_000).unwrap();
    assert_eq!(
        &with[..],
        &expected_with[..],
        "getErrorResponse must write the throttleTimeMs argument"
    );
    let mut zero = BytesMut::new();
    DeleteGroupsRequest::error_response(&mut zero, 0, ["g"], err, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_delete_groups_response(&mut conv, 0, &one).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "error_response convenience encode still writes ThrottleTimeMs 0"
    );
}

#[test]
fn delete_groups_v2_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 42
    // validVersions 0-2, flexibleVersions 2+, listeners broker only.
    // This crate speaks 0–2; this fixture is v2. Not copied from
    // ListGroups (top-level ErrorCode at bytes 4-5), DescribeGroups
    // / ConsumerGroupDescribe (first-group ErrorCode at bytes 5-6),
    // or DescribeProducers (first-partition ErrorCode at bytes 12-13).
    const REQ: &[u8] = &[0x02, 0x02, 0x67, 0x00];
    const RESP_16: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x02, 0x67, 0x00, 0x10, 0x00, 0x00,
    ];
    let ids = vec!["g".to_string()];
    let mut buf = BytesMut::new();
    encode_delete_groups_request(&mut buf, 2, &ids).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = vec![DeletableGroupResult::new(
        "g",
        crate::error::NOT_COORDINATOR,
    )];
    assert_eq!(
        DeleteGroupsRequest::error_result_collection(["g"], crate::error::NOT_COORDINATOR),
        resp
    );
    assert!(DeleteGroupsRequest::error_result_collection(
        Vec::<String>::new(),
        crate::error::NOT_COORDINATOR
    )
    .is_empty());
    buf.clear();
    encode_delete_groups_response(&mut buf, 2, &resp).unwrap();
    assert_eq!(&buf[..], RESP_16);
}

#[test]
fn delete_groups_v0_is_classic_v1_matches_v0() {
    const REQ_V0: &[u8] = &[0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x67];
    const RESP_V0_16: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x67, 0x00, 0x10,
    ];
    const REQ_V2: &[u8] = &[0x02, 0x02, 0x67, 0x00];
    let ids = vec!["g".to_string()];
    let resp = vec![DeletableGroupResult::new(
        "g",
        crate::error::NOT_COORDINATOR,
    )];
    let mut buf = BytesMut::new();
    encode_delete_groups_request(&mut buf, 0, &ids).unwrap();
    assert_eq!(&buf[..], REQ_V0);
    let mut cur = &buf[..];
    assert_eq!(decode_delete_groups_request(&mut cur, 0).unwrap(), ids);
    assert!(
        !cur.has_remaining(),
        "DeleteGroups v0 request leftover-empty"
    );
    buf.clear();
    encode_delete_groups_request(&mut buf, 1, &ids).unwrap();
    assert_eq!(&buf[..], REQ_V0, "v1 request matches v0");
    buf.clear();
    encode_delete_groups_response(&mut buf, 0, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V0_16);
    buf.clear();
    encode_delete_groups_response(&mut buf, 1, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V0_16, "v1 response matches v0");
    assert_ne!(REQ_V0, REQ_V2, "v2 must use compact arrays");
    assert_eq!(crate::protocol::api_keys::pick_version(0, 2, 0, 2), Some(2));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 1, 0, 2), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 0, 2), Some(0));
    assert_eq!(crate::protocol::api_keys::pick_version(3, 3, 0, 2), None);
}

#[test]
fn delete_groups_v2_roundtrip_is_leftover_empty() {
    let ids = vec!["g".to_string(), "g2".to_string()];
    let mut buf = BytesMut::new();
    encode_delete_groups_request(&mut buf, 2, &ids).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_delete_groups_request(&mut cur, 2).unwrap(), ids);
    assert!(
        !cur.has_remaining(),
        "DeleteGroups v2 request must be leftover-empty"
    );

    let resp = vec![
        DeletableGroupResult::new("g", 0),
        DeletableGroupResult::new("g2", crate::error::NOT_COORDINATOR),
    ];
    buf.clear();
    encode_delete_groups_response(&mut buf, 2, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_delete_groups_response(&mut cur, 2).unwrap().0, resp);
    assert!(
        !cur.has_remaining(),
        "DeleteGroups v2 response must be leftover-empty"
    );
}

#[test]
fn delete_groups_v3_is_not_spoken() {
    let mut buf = BytesMut::new();
    let err = encode_delete_groups_request(&mut buf, 3, &[]).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v3+ is not spoken, got {err}"
    );
}

#[test]
fn delete_groups_first_group_error_code_is_at_bytes_7_8() {
    // Official v2 body: throttle INT32, compact Results of
    // {GroupId, ErrorCode, tagged}. Measured independently from
    // Apache DeleteGroupsResponse.json and a kafka-protocol 0.18.0
    // broker encode (`features = ["broker"]`) on leftover-empty
    // fixture group "g". Do not assume bytes 4-5 from ListGroups /
    // DescribeClientQuotas, bytes 5-6 from DescribeGroups /
    // ConsumerGroupDescribe first-group, or bytes 12-13 from
    // DescribeProducers first partition.
    let resp = vec![DeletableGroupResult::new(
        "g",
        crate::error::NOT_COORDINATOR,
    )];
    assert!(!DeleteGroupsResponse::should_client_throttle(0));
    assert!(DeleteGroupsResponse::should_client_throttle(1));
    let mut buf = BytesMut::new();
    encode_delete_groups_response(&mut buf, 2, &resp).unwrap();
    let b7 = buf.get(7).copied().unwrap();
    let b8 = buf.get(8).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b7, b8]),
        crate::error::NOT_COORDINATOR,
        "v2 first-group ErrorCode must be the INT16 at bytes 7-8"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_COORDINATOR,
        "v2 ErrorCode is not a top-level field at bytes 4-5"
    );
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5, b6]),
        crate::error::NOT_COORDINATOR,
        "v2 ErrorCode is not a first-group first field at bytes 5-6"
    );
    assert!(
        buf.len() < 14,
        "leftover-empty fixture is shorter than DescribeProducers bytes 12-13"
    );
    let mut cur = &buf[..];
    assert_eq!(decode_delete_groups_response(&mut cur, 2).unwrap().0, resp);
    assert!(
        !cur.has_remaining(),
        "DeleteGroups v2 ErrorCode body must be leftover-empty"
    );
}
