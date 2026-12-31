use super::*;
use std::collections::HashMap;

#[test]
fn share_group_describe_response_error_counts_matches_java() {
    assert!(ShareGroupDescribeResponse::error_counts(&[]).is_empty());
    let counts = ShareGroupDescribeResponse::error_counts(&[
        DescribedShareGroup::new("ok", 0),
        DescribedShareGroup::new("gone", crate::error::GROUP_ID_NOT_FOUND),
        DescribedShareGroup::new("ok2", 0),
    ]);
    assert_eq!(
        counts,
        HashMap::from([(0, 2), (crate::error::GROUP_ID_NOT_FOUND, 1),])
    );
}

#[test]
fn share_member_and_group_getters_match_java() {
    let assigned = ShareGroupTopicPartitions::new([0; 16], "t", vec![0, 1]);
    assert_eq!(assigned.topic_id(), [0; 16]);
    assert_eq!(assigned.topic_name(), "t");
    assert_eq!(assigned.partitions(), &[0, 1]);
    let assignment = ShareGroupAssignment::new(vec![assigned.clone()]);
    assert_eq!(
        assignment.topic_partitions(),
        std::slice::from_ref(&assigned)
    );
    assert_eq!(assignment.to_string(), "(topicPartitions=t-0,t-1)");
    assert_eq!(
        ShareGroupAssignment::default().to_string(),
        "(topicPartitions=)"
    );
    let mut member = ShareGroupMember::new("m1", 3, "c", "h");
    member.assignment = assignment.clone();
    assert_eq!(member.member_id(), "m1");
    assert_eq!(member.client_id(), "c");
    assert_eq!(member.host(), "h");
    assert_eq!(member.assignment(), &assignment);
    assert_eq!(
        member.to_string(),
        "(memberId=m1, clientId=c, host=h, assignment=(topicPartitions=t-0,t-1))"
    );
    assert_eq!(
        ShareGroupMember::new("m", 1, "c", "h").to_string(),
        "(memberId=m, clientId=c, host=h, assignment=(topicPartitions=))"
    );
    let described = DescribedShareGroup {
        error_code: 0,
        error_message: None,
        group_id: "sg".into(),
        group_state: "Stable".into(),
        group_epoch: 2,
        assignment_epoch: 3,
        assignor_name: "uniform".into(),
        members: vec![member.clone()],
        authorized_operations: AUTHORIZED_OPERATIONS_OMITTED,
    };
    assert_eq!(described.error_code(), 0);
    assert!(described.error_message().is_none());
    assert_eq!(described.group_id(), "sg");
    assert_eq!(described.group_state(), "Stable");
    assert_eq!(described.group_epoch(), 2);
    assert_eq!(described.assignment_epoch(), 3);
    assert_eq!(described.assignor_name(), "uniform");
    assert_eq!(described.members(), std::slice::from_ref(&member));
    assert_eq!(
        described.authorized_operations(),
        AUTHORIZED_OPERATIONS_OMITTED
    );
}

#[test]
fn share_group_describe_request_round_trips() {
    let groups = vec!["orders".to_string(), "payments".to_string()];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_group_describe_request(&mut buf, version, &groups, true).unwrap();
        let mut cur = &buf[..];
        let (decoded, include) = decode_share_group_describe_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, groups);
        assert!(include);
    }
}

#[test]
fn share_group_describe_v1_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 77
    // Kafka 4.0 validVersions "0" / Kafka 4.1 "1", flexibleVersions
    // 0+, listeners broker only. This crate speaks 0–1. Not copied
    // from ListGroups (top-level ErrorCode at bytes 4-5),
    // DescribeGroups / ConsumerGroupDescribe (first-group ErrorCode
    // at bytes 5-6 on a different member layout), DeleteGroups
    // (after GroupId at bytes 7-8), or DescribeProducers
    // (first-partition ErrorCode at bytes 12-13).
    const REQ: &[u8] = &[0x02, 0x02, 0x67, 0x00, 0x00];
    const RESP_16: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x10, 0x00, 0x02, 0x67, 0x01, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let ids = vec!["g".to_string()];
    let mut buf = BytesMut::new();
    encode_share_group_describe_request(&mut buf, 1, &ids, false).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = vec![DescribedShareGroup::new("g", crate::error::NOT_COORDINATOR)];
    assert_eq!(
        ShareGroupDescribeRequest::error_described_group_list(["g"], crate::error::NOT_COORDINATOR),
        resp
    );
    assert!(ShareGroupDescribeRequest::error_described_group_list(
        Vec::<String>::new(),
        crate::error::NOT_COORDINATOR
    )
    .is_empty());
    buf.clear();
    encode_share_group_describe_response(&mut buf, 1, &resp).unwrap();
    assert_eq!(&buf[..], RESP_16);
}

#[test]
fn share_group_describe_v1_roundtrip_is_leftover_empty() {
    let ids = vec!["g".to_string(), "g2".to_string()];
    let mut buf = BytesMut::new();
    encode_share_group_describe_request(&mut buf, 1, &ids, true).unwrap();
    let mut cur = &buf[..];
    let (got, include) = decode_share_group_describe_request(&mut cur, 1).unwrap();
    assert_eq!(got, ids);
    assert!(include);
    assert!(
        !cur.has_remaining(),
        "ShareGroupDescribe v1 request must be leftover-empty"
    );

    let mut member = ShareGroupMember::new("m1", 1, "c", "h");
    member.subscribed_topic_names = vec!["t".into()];
    member.assignment =
        ShareGroupAssignment::new(vec![ShareGroupTopicPartitions::new([0; 16], "t", vec![0])]);
    let resp = vec![DescribedShareGroup {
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
    encode_share_group_describe_response(&mut buf, 1, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_share_group_describe_response(&mut cur, 1).unwrap().0,
        resp
    );
    assert!(
        !cur.has_remaining(),
        "ShareGroupDescribe v1 response must be leftover-empty"
    );
}

#[test]
fn share_group_describe_first_group_error_code_is_at_bytes_5_6() {
    // Official v1 body: throttle INT32, compact Groups of
    // {ErrorCode, ...}. Measured independently from Apache
    // ShareGroupDescribeResponse.json and a kafka-protocol 0.18.0
    // broker encode (`features = ["broker"]`) on leftover-empty
    // fixture group "g". Do not assume bytes 4-5 from ListGroups /
    // DescribeClientQuotas, bytes 5-6 from DescribeGroups /
    // ConsumerGroupDescribe, bytes 7-8 from DeleteGroups after
    // GroupId, or bytes 12-13 from DescribeProducers.
    let resp = vec![DescribedShareGroup::new("g", crate::error::NOT_COORDINATOR)];
    let mut buf = BytesMut::new();
    encode_share_group_describe_response(&mut buf, 1, &resp).unwrap();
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
    let b7 = buf.get(7).copied().unwrap();
    let b8 = buf.get(8).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b7, b8]),
        crate::error::NOT_COORDINATOR,
        "v1 ErrorCode is not at DeleteGroups after-GroupId bytes 7-8"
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
        decode_share_group_describe_response(&mut cur, 1).unwrap().0,
        resp
    );
    assert!(
        !cur.has_remaining(),
        "ShareGroupDescribe v1 ErrorCode body must be leftover-empty"
    );
}

#[test]
fn share_group_describe_v0_matches_v1_and_does_not_speak_v2() {
    // Official Kafka 4.0 JSON: validVersions "0", flexibleVersions "0+",
    // latestVersionUnstable. Official Kafka 4.1 JSON: validVersions "1"
    // (v0 removed). Same request/response fields. This crate speaks 0–1.
    let ids = vec!["g".to_string()];
    let mut v0 = BytesMut::new();
    encode_share_group_describe_request(&mut v0, 0, &ids, false).unwrap();
    let mut v1 = BytesMut::new();
    encode_share_group_describe_request(&mut v1, 1, &ids, false).unwrap();
    assert_eq!(v0.as_ref(), v1.as_ref(), "v0 and v1 request bodies match");
    let mut cur = v0.as_ref();
    let (got, include) = decode_share_group_describe_request(&mut cur, 0).unwrap();
    assert_eq!(got, ids);
    assert!(!include);
    assert!(!cur.has_remaining(), "v0 request leftover-empty");
    let err =
        encode_share_group_describe_request(&mut BytesMut::new(), 2, &ids, false).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v2 is not spoken, got {err}"
    );
    let mut empty: &[u8] = &[];
    let err = decode_share_group_describe_request(&mut empty, 2).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v2 decode is not spoken, got {err}"
    );
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 0, 1), Some(0));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 1, 0, 1), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 1, 0, 1), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(2, 2, 0, 1), None);

    let resp = vec![DescribedShareGroup::new("g", crate::error::NOT_COORDINATOR)];
    v0.clear();
    encode_share_group_describe_response(&mut v0, 0, &resp).unwrap();
    v1.clear();
    encode_share_group_describe_response(&mut v1, 1, &resp).unwrap();
    assert_eq!(v0.as_ref(), v1.as_ref(), "v0 and v1 response bodies match");
    let mut cur = v0.as_ref();
    assert_eq!(
        decode_share_group_describe_response(&mut cur, 0).unwrap().0,
        resp
    );
    assert!(!cur.has_remaining(), "v0 response leftover-empty");
    v0.clear();
    let err = encode_share_group_describe_response(&mut v0, 2, &resp).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v2 response is not spoken, got {err}"
    );
}

#[test]
fn share_group_describe_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareGroupDescribeResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on every spoken version). Official Java
    // ShareGroupDescribeRequest.getErrorResponse /
    // ShareGroupDescribeResponse.throttleTimeMs set / read it.
    // encode_share_group_describe_response still writes the JSON
    // default 0. v0 and v1 bodies match. This is not
    // ConsumerGroupDescribe ThrottleTimeMs.
    let groups =
        ShareGroupDescribeRequest::error_described_group_list(["g"], crate::error::NOT_COORDINATOR);
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_group_describe_response_with_throttle(&mut buf, version, &groups, 3_600_000)
            .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_share_group_describe_response(&mut cur, version).unwrap();
        assert_eq!(decoded, groups);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "ShareGroupDescribe v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with = BytesMut::new();
    encode_share_group_describe_response_with_throttle(&mut with, 0, &groups, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_share_group_describe_response_with_throttle(&mut zero, 0, &groups, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_share_group_describe_response(&mut conv, 0, &groups).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_share_group_describe_response still writes ThrottleTimeMs 0"
    );

    let mut v1_with = BytesMut::new();
    encode_share_group_describe_response_with_throttle(&mut v1_with, 1, &groups, 3_600_000)
        .unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "v0 and v1 both write ThrottleTimeMs (JSON 0+); ShareGroupDescribe response matches v0"
    );
}

#[test]
fn share_group_describe_request_error_response_matches_java() {
    // Java 4.0 ShareGroupDescribeRequest.getErrorResponse:
    // setThrottleTimeMs, then for each request groupId add a
    // DescribedGroup with GroupId + ErrorCode. ErrorMessage stays
    // the JSON default (null). IncludeAuthorizedOperations is not
    // copied. Official Java ShareGroupDescribeRequest.getErrorResponse
    // (same on 4.1.0). Official Java sets throttleTimeMs from the
    // argument; convenience encode still writes 0. v0 == v1 bodies
    // (same fields). This crate speaks 0-1. First-group ErrorCode
    // is at bytes 5-6. This is not errorCounts /
    // getErrorDescribedGroupList / ConsumerGroupDescribe
    // getErrorResponse / DescribeGroups getErrorResponse.
    let err = crate::error::INVALID_REQUEST;
    let empty = ShareGroupDescribeRequest::error_described_group_list(Vec::<String>::new(), err);
    assert!(empty.is_empty(), "empty request copies no groups");
    let one = ShareGroupDescribeRequest::error_described_group_list(["g"], err);
    let two = ShareGroupDescribeRequest::error_described_group_list(["g", "g2"], err);
    let mut v0 = BytesMut::new();
    let mut v1 = BytesMut::new();
    for version in 0..=1_i16 {
        for groups in [&empty, &one, &two] {
            let ids: Vec<String> = groups.iter().map(|g| g.group_id.clone()).collect();
            let mut buf = BytesMut::new();
            ShareGroupDescribeRequest::error_response(&mut buf, version, ids, err, 0).unwrap();
            let mut expected = BytesMut::new();
            encode_share_group_describe_response(&mut expected, version, groups).unwrap();
            assert_eq!(
                &buf[..],
                &expected[..],
                "ShareGroupDescribe v{version} getErrorResponse must match convenience encode"
            );
            let mut cur = buf.as_ref();
            let (decoded, throttle) =
                decode_share_group_describe_response(&mut cur, version).unwrap();
            assert_eq!(decoded, *groups);
            assert_eq!(throttle, 0);
            assert!(
                cur.is_empty(),
                "ShareGroupDescribe v{version} getErrorResponse leftover-empty; leftover {} bytes",
                cur.len()
            );
        }
        let mut buf = BytesMut::new();
        ShareGroupDescribeRequest::error_response(&mut buf, version, ["g"], err, 0).unwrap();
        if version == 0 {
            v0.extend_from_slice(&buf);
        }
        if version == 1 {
            v1.extend_from_slice(&buf);
        }
        assert_eq!(
            &buf[5..7],
            err.to_be_bytes(),
            "ShareGroupDescribe v{version} first-group ErrorCode is at bytes 5-6"
        );
    }
    assert_eq!(&v0[..], &v1[..], "getErrorResponse v0 and v1 bodies match");
    let mut with = BytesMut::new();
    ShareGroupDescribeRequest::error_response(&mut with, 0, ["g"], err, 3_600_000).unwrap();
    let mut expected_with = BytesMut::new();
    encode_share_group_describe_response_with_throttle(&mut expected_with, 0, &one, 3_600_000)
        .unwrap();
    assert_eq!(
        &with[..],
        &expected_with[..],
        "getErrorResponse must write the throttleTimeMs argument"
    );
    let mut zero = BytesMut::new();
    ShareGroupDescribeRequest::error_response(&mut zero, 0, ["g"], err, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_share_group_describe_response(&mut conv, 0, &one).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "error_response convenience encode still writes ThrottleTimeMs 0"
    );
}
