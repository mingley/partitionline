use super::*;
use std::collections::HashMap;

#[test]
fn consumer_group_describe_response_error_counts_matches_java() {
    assert!(ConsumerGroupDescribeResponse::error_counts(&[]).is_empty());
    let counts = ConsumerGroupDescribeResponse::error_counts(&[
        DescribedConsumerGroup::new("ok", 0),
        DescribedConsumerGroup::new("gone", crate::error::GROUP_ID_NOT_FOUND),
        DescribedConsumerGroup::new("ok2", 0),
        DescribedConsumerGroup::new("auth", crate::error::GROUP_AUTHORIZATION_FAILED),
    ]);
    assert_eq!(
        counts,
        HashMap::from([
            (0, 2),
            (crate::error::GROUP_ID_NOT_FOUND, 1),
            (crate::error::GROUP_AUTHORIZATION_FAILED, 1),
        ])
    );
}

#[test]
fn consumer_group_describe_request_round_trips() {
    let groups = vec!["orders".to_string(), "payments".to_string()];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_consumer_group_describe_request(&mut buf, version, &groups, true).unwrap();
        let mut cur = &buf[..];
        let (decoded, include) = decode_consumer_group_describe_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, groups);
        assert!(include);
    }
}

#[test]
fn consumer_group_describe_v1_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 69
    // validVersions 0-1, flexibleVersions 0+, listeners broker only.
    // This crate speaks 0–1; this fixture is v1. Not copied from DescribeClientQuotas
    // (top-level ErrorCode at bytes 4-5) or DescribeProducers
    // (first-partition ErrorCode at bytes 12-13).
    const REQ: &[u8] = &[0x02, 0x02, 0x67, 0x00, 0x00];
    const RESP_16: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x10, 0x00, 0x02, 0x67, 0x01, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let ids = vec!["g".to_string()];
    let mut buf = BytesMut::new();
    encode_consumer_group_describe_request(&mut buf, 1, &ids, false).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = vec![DescribedConsumerGroup::new(
        "g",
        crate::error::NOT_COORDINATOR,
    )];
    assert_eq!(
        ConsumerGroupDescribeRequest::error_described_group_list(
            ["g"],
            crate::error::NOT_COORDINATOR
        ),
        resp
    );
    assert!(ConsumerGroupDescribeRequest::error_described_group_list(
        Vec::<String>::new(),
        crate::error::NOT_COORDINATOR
    )
    .is_empty());
    buf.clear();
    encode_consumer_group_describe_response(&mut buf, 1, &resp).unwrap();
    assert_eq!(&buf[..], RESP_16);
}

#[test]
fn consumer_group_describe_v1_roundtrip_is_leftover_empty() {
    let ids = vec!["g".to_string(), "g2".to_string()];
    let mut buf = BytesMut::new();
    encode_consumer_group_describe_request(&mut buf, 1, &ids, true).unwrap();
    let mut cur = &buf[..];
    let (got, include) = decode_consumer_group_describe_request(&mut cur, 1).unwrap();
    assert_eq!(got, ids);
    assert!(include);
    assert!(
        !cur.has_remaining(),
        "ConsumerGroupDescribe v1 request must be leftover-empty"
    );

    let mut member = ConsumerGroupMember::new("m1", 1, "c", "h");
    member.subscribed_topic_names = vec!["t".into()];
    member.assignment = ConsumerGroupAssignment::new(vec![ConsumerGroupTopicPartitions::new(
        [0; 16],
        "t",
        vec![0],
    )]);
    member.target_assignment = member.assignment.clone();
    member.member_type = 1;
    let resp = vec![DescribedConsumerGroup {
        error_code: 0,
        error_message: None,
        group_id: "g".into(),
        group_state: "Stable".into(),
        group_epoch: 1,
        assignment_epoch: 1,
        assignor_name: "uniform".into(),
        members: vec![member],
        authorized_operations: AUTHORIZED_OPERATIONS_OMITTED,
    }];
    buf.clear();
    encode_consumer_group_describe_response(&mut buf, 1, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_consumer_group_describe_response(&mut cur, 1)
            .unwrap()
            .0,
        resp
    );
    assert!(
        !cur.has_remaining(),
        "ConsumerGroupDescribe v1 response must be leftover-empty"
    );
}

#[test]
fn consumer_group_describe_first_group_error_code_is_at_bytes_5_6() {
    // Official v1 body: throttle INT32, compact Groups of
    // {ErrorCode, ...}. Measured independently from Apache
    // ConsumerGroupDescribeResponse.json and a kafka-protocol
    // 0.18.0 broker encode (`features = ["broker"]`) on leftover-
    // empty fixture group "g". Do not assume bytes 4-5 from
    // DescribeClientQuotas or bytes 12-13 from DescribeProducers.
    let resp = vec![DescribedConsumerGroup::new(
        "g",
        crate::error::NOT_COORDINATOR,
    )];
    let mut buf = BytesMut::new();
    encode_consumer_group_describe_response(&mut buf, 1, &resp).unwrap();
    let b5 = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b5, b6]),
        crate::error::NOT_COORDINATOR,
        "v1 first-group ErrorCode must be the INT16 at bytes 5-6"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5b = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5b]),
        crate::error::NOT_COORDINATOR,
        "v1 ErrorCode is not a top-level field at bytes 4-5"
    );
    let b12 = buf.get(12).copied().unwrap();
    let b13 = buf.get(13).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b12, b13]),
        crate::error::NOT_COORDINATOR,
        "v1 ErrorCode is not at DescribeProducers first-partition bytes 12-13"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_consumer_group_describe_response(&mut cur, 1)
            .unwrap()
            .0,
        resp
    );
    assert!(
        !cur.has_remaining(),
        "ConsumerGroupDescribe v1 ErrorCode body must be leftover-empty"
    );
}

#[test]
fn consumer_group_describe_v0_matches_v1_request_and_empty_member_response() {
    // Official JSON: request v1 is the same as v0. Empty-member
    // responses are also the same: MemberType lives on each member.
    const REQ: &[u8] = &[0x02, 0x02, 0x67, 0x00, 0x00];
    const RESP_16: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x10, 0x00, 0x02, 0x67, 0x01, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let ids = vec!["g".to_string()];
    let resp = vec![DescribedConsumerGroup::new(
        "g",
        crate::error::NOT_COORDINATOR,
    )];
    let mut buf = BytesMut::new();
    encode_consumer_group_describe_request(&mut buf, 0, &ids, false).unwrap();
    assert_eq!(&buf[..], REQ, "v0 request matches v1");
    buf.clear();
    encode_consumer_group_describe_response(&mut buf, 0, &resp).unwrap();
    assert_eq!(&buf[..], RESP_16, "v0 empty-member response matches v1");
    assert_eq!(crate::protocol::api_keys::pick_version(0, 1, 0, 1), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 0, 1), Some(0));
    assert_eq!(crate::protocol::api_keys::pick_version(2, 2, 0, 1), None);
}

#[test]
fn consumer_group_describe_v0_omits_member_type() {
    let mut member = ConsumerGroupMember::new("m1", 1, "c", "h");
    member.member_type = 1;
    let resp = vec![DescribedConsumerGroup {
        error_code: 0,
        error_message: None,
        group_id: "g".into(),
        group_state: "Stable".into(),
        group_epoch: 1,
        assignment_epoch: 1,
        assignor_name: "uniform".into(),
        members: vec![member],
        authorized_operations: AUTHORIZED_OPERATIONS_OMITTED,
    }];
    let mut v0 = BytesMut::new();
    encode_consumer_group_describe_response(&mut v0, 0, &resp).unwrap();
    let mut v1 = BytesMut::new();
    encode_consumer_group_describe_response(&mut v1, 1, &resp).unwrap();
    assert_eq!(
        v1.len(),
        v0.len() + 1,
        "v1 adds MemberType INT8 after TargetAssignment"
    );
    let mut cur = &v0[..];
    let (got, ..) = decode_consumer_group_describe_response(&mut cur, 0).unwrap();
    assert!(
        !cur.has_remaining(),
        "ConsumerGroupDescribe v0 response must be leftover-empty"
    );
    assert_eq!(
        got[0].members[0].member_type, -1,
        "v0 has no MemberType; decode fills -1"
    );
    let mut cur = &v1[..];
    let (got, ..) = decode_consumer_group_describe_response(&mut cur, 1).unwrap();
    assert_eq!(got[0].members[0].member_type, 1);
    assert!(!cur.has_remaining());
}

#[test]
fn consumer_group_describe_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 ConsumerGroupDescribeResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on every spoken version). Official Java
    // ConsumerGroupDescribeRequest.getErrorResponse /
    // ConsumerGroupDescribeResponse.throttleTimeMs set / read it.
    // encode_consumer_group_describe_response still writes the JSON
    // default 0. Empty-member error bodies match on v0 and v1
    // (MemberType is v1+ on each member). This is not
    // ShareGroupDescribe ThrottleTimeMs.
    let groups = ConsumerGroupDescribeRequest::error_described_group_list(
        ["g"],
        crate::error::NOT_COORDINATOR,
    );
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_consumer_group_describe_response_with_throttle(
            &mut buf, version, &groups, 3_600_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) =
            decode_consumer_group_describe_response(&mut cur, version).unwrap();
        assert_eq!(decoded, groups);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "ConsumerGroupDescribe v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with = BytesMut::new();
    encode_consumer_group_describe_response_with_throttle(&mut with, 0, &groups, 3_600_000)
        .unwrap();
    let mut zero = BytesMut::new();
    encode_consumer_group_describe_response_with_throttle(&mut zero, 0, &groups, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_consumer_group_describe_response(&mut conv, 0, &groups).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_consumer_group_describe_response still writes ThrottleTimeMs 0"
    );

    let mut v1_with = BytesMut::new();
    encode_consumer_group_describe_response_with_throttle(&mut v1_with, 1, &groups, 3_600_000)
        .unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "v0 and v1 both write ThrottleTimeMs (JSON 0+); empty-member ConsumerGroupDescribe response matches v0"
    );
}

#[test]
fn consumer_group_describe_request_error_response_matches_java() {
    // Java 4.0 ConsumerGroupDescribeRequest.getErrorResponse:
    // setThrottleTimeMs, then for each request groupId add a
    // DescribedGroup with GroupId + ErrorCode. ErrorMessage stays
    // the JSON default (null). IncludeAuthorizedOperations is not
    // copied. Official Java
    // ConsumerGroupDescribeRequest.getErrorResponse. Official Java
    // sets throttleTimeMs from the argument; convenience encode
    // still writes 0. Empty-member v0 == v1 (MemberType is v1+).
    // This crate speaks 0-1. First-group ErrorCode is at bytes 5-6.
    // This is not errorCounts / getErrorDescribedGroupList /
    // ShareGroupDescribe getErrorResponse / DescribeGroups
    // getErrorResponse.
    let err = crate::error::INVALID_REQUEST;
    let empty = ConsumerGroupDescribeRequest::error_described_group_list(Vec::<String>::new(), err);
    assert!(empty.is_empty(), "empty request copies no groups");
    let one = ConsumerGroupDescribeRequest::error_described_group_list(["g"], err);
    let two = ConsumerGroupDescribeRequest::error_described_group_list(["g", "g2"], err);
    let mut v0 = BytesMut::new();
    let mut v1 = BytesMut::new();
    for version in 0..=1_i16 {
        for groups in [&empty, &one, &two] {
            let ids: Vec<String> = groups.iter().map(|g| g.group_id.clone()).collect();
            let mut buf = BytesMut::new();
            ConsumerGroupDescribeRequest::error_response(&mut buf, version, ids, err, 0).unwrap();
            let mut expected = BytesMut::new();
            encode_consumer_group_describe_response(&mut expected, version, groups).unwrap();
            assert_eq!(
                &buf[..],
                &expected[..],
                "ConsumerGroupDescribe v{version} getErrorResponse must match convenience encode"
            );
            let mut cur = buf.as_ref();
            let (decoded, throttle) =
                decode_consumer_group_describe_response(&mut cur, version).unwrap();
            assert_eq!(decoded, *groups);
            assert_eq!(throttle, 0);
            assert!(
                cur.is_empty(),
                "ConsumerGroupDescribe v{version} getErrorResponse leftover-empty; leftover {} bytes",
                cur.len()
            );
        }
        let mut buf = BytesMut::new();
        ConsumerGroupDescribeRequest::error_response(&mut buf, version, ["g"], err, 0).unwrap();
        if version == 0 {
            v0.extend_from_slice(&buf);
        }
        if version == 1 {
            v1.extend_from_slice(&buf);
        }
        assert_eq!(
            &buf[5..7],
            err.to_be_bytes(),
            "ConsumerGroupDescribe v{version} first-group ErrorCode is at bytes 5-6"
        );
    }
    assert_eq!(
        &v0[..],
        &v1[..],
        "empty-member getErrorResponse v0 and v1 bodies match (MemberType is v1+)"
    );
    let mut with = BytesMut::new();
    ConsumerGroupDescribeRequest::error_response(&mut with, 0, ["g"], err, 3_600_000).unwrap();
    let mut expected_with = BytesMut::new();
    encode_consumer_group_describe_response_with_throttle(&mut expected_with, 0, &one, 3_600_000)
        .unwrap();
    assert_eq!(
        &with[..],
        &expected_with[..],
        "getErrorResponse must write the throttleTimeMs argument"
    );
    let mut zero = BytesMut::new();
    ConsumerGroupDescribeRequest::error_response(&mut zero, 0, ["g"], err, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_consumer_group_describe_response(&mut conv, 0, &one).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "error_response convenience encode still writes ThrottleTimeMs 0"
    );
}

#[test]
fn consumer_group_describe_v2_is_not_spoken() {
    let mut buf = BytesMut::new();
    let err = encode_consumer_group_describe_request(&mut buf, 2, &[], false).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v2+ is not spoken, got {err}"
    );
}
