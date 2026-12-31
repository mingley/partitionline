use super::*;

#[test]
fn share_group_heartbeat_join_leave_roundtrip() {
    let req = ShareGroupHeartbeatRequest {
        group_id: "sg".into(),
        member_id: "m1".into(),
        member_epoch: ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH,
        rack_id: None,
        subscribed_topic_names: Some(vec!["t".into()]),
    };
    let mut buf = BytesMut::new();
    encode_share_group_heartbeat_request(&mut buf, 1, &req).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_share_group_heartbeat_request(&mut cur, 1).unwrap();
    assert!(!cur.has_remaining(), "v1 request has unread bytes");
    assert_eq!(
        decoded.member_epoch,
        ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH
    );
    assert_eq!(decoded.member_id, "m1");
    assert_eq!(decoded.subscribed_topic_names, Some(vec!["t".into()]));

    let resp = ShareGroupHeartbeatResponse {
        throttle_time_ms: 0,
        error_code: 0,
        error_message: None,
        member_id: Some("m1".into()),
        member_epoch: 1,
        heartbeat_interval_ms: 5000,
        assignment: Some(vec![ShareTopicPartitions {
            topic_id: [1u8; 16],
            partitions: vec![0],
        }]),
    };
    buf.clear();
    encode_share_group_heartbeat_response(&mut buf, 1, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_share_group_heartbeat_response(&mut cur, 1).unwrap(),
        resp
    );
    assert!(!cur.has_remaining(), "v1 response has unread bytes");

    let leave = ShareGroupHeartbeatRequest {
        group_id: "sg".into(),
        member_id: "m1".into(),
        member_epoch: ShareGroupHeartbeatRequest::LEAVE_GROUP_MEMBER_EPOCH,
        rack_id: None,
        subscribed_topic_names: None,
    };
    buf.clear();
    encode_share_group_heartbeat_request(&mut buf, 1, &leave).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_share_group_heartbeat_request(&mut cur, 1)
            .unwrap()
            .member_epoch,
        ShareGroupHeartbeatRequest::LEAVE_GROUP_MEMBER_EPOCH
    );
    assert!(!cur.has_remaining(), "v1 leave has unread bytes");
}
#[test]
fn share_group_heartbeat_v0_matches_v1_and_does_not_speak_v2() {
    // Same request/response fields.
    let req = ShareGroupHeartbeatRequest {
        group_id: "sg".into(),
        member_id: "m1".into(),
        member_epoch: ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH,
        rack_id: None,
        subscribed_topic_names: Some(vec!["t".into()]),
    };
    let mut v0 = BytesMut::new();
    encode_share_group_heartbeat_request(&mut v0, 0, &req).unwrap();
    let mut v1 = BytesMut::new();
    encode_share_group_heartbeat_request(&mut v1, 1, &req).unwrap();
    assert_eq!(v0.as_ref(), v1.as_ref(), "v0 and v1 request bodies match");
    let mut cur = v0.as_ref();
    assert_eq!(
        decode_share_group_heartbeat_request(&mut cur, 0).unwrap(),
        req
    );
    assert!(!cur.has_remaining(), "v0 request has unread bytes");
    let err = encode_share_group_heartbeat_request(&mut BytesMut::new(), 2, &req).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v2 is not spoken, got {err}"
    );
    let mut empty: &[u8] = &[];
    let err = decode_share_group_heartbeat_request(&mut empty, 2).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v2 decode is not spoken, got {err}"
    );
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 0, 1), Some(0));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 1, 0, 1), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 1, 0, 1), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(2, 2, 0, 1), None);
    assert_eq!(ShareGroupHeartbeatRequest::LEAVE_GROUP_MEMBER_EPOCH, -1);
    assert_eq!(ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH, 0);

    let resp = ShareGroupHeartbeatResponse {
        throttle_time_ms: 0,
        error_code: 0,
        error_message: None,
        member_id: Some("m1".into()),
        member_epoch: 1,
        heartbeat_interval_ms: 5000,
        assignment: None,
    };
    v0.clear();
    encode_share_group_heartbeat_response(&mut v0, 0, &resp).unwrap();
    v1.clear();
    encode_share_group_heartbeat_response(&mut v1, 1, &resp).unwrap();
    assert_eq!(v0.as_ref(), v1.as_ref(), "v0 and v1 response bodies match");
    let mut cur = v0.as_ref();
    assert_eq!(
        decode_share_group_heartbeat_response(&mut cur, 0).unwrap(),
        resp
    );
    assert!(!cur.has_remaining(), "v0 response has unread bytes");
    v0.clear();
    let err = encode_share_group_heartbeat_response(&mut v0, 2, &resp).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v2 response is not spoken, got {err}"
    );
}
#[test]
fn share_group_heartbeat_request_rack_id_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareGroupHeartbeatRequest.json RackId is versions 0+
    // (nullable STRING after MemberEpoch; default null). Encode previously always
    // wrote null; decode discarded it. JSON default null means not provided or
    // unchanged since the last heartbeat.
    let req = ShareGroupHeartbeatRequest {
        group_id: "sg".into(),
        member_id: "m1".into(),
        member_epoch: ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH,
        rack_id: Some("az-east".into()),
        subscribed_topic_names: Some(vec!["t".into()]),
    };
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_group_heartbeat_request(&mut buf, version, &req).unwrap();
        let mut cur = buf.as_ref();
        let got = decode_share_group_heartbeat_request(&mut cur, version).unwrap();
        assert_eq!(got.rack_id.as_deref(), Some("az-east"));
        assert_eq!(got, req);
        assert!(
            cur.is_empty(),
            "ShareGroupHeartbeat request v{version} RackId has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_group_heartbeat_request(&mut with, 0, &req).unwrap();
    let none = ShareGroupHeartbeatRequest {
        group_id: "sg".into(),
        member_id: "m1".into(),
        member_epoch: ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH,
        rack_id: None,
        subscribed_topic_names: Some(vec!["t".into()]),
    };
    let mut omitted = BytesMut::new();
    encode_share_group_heartbeat_request(&mut omitted, 0, &none).unwrap();
    assert_ne!(
        &with[..],
        &omitted[..],
        "v0 RackId is not always the JSON default null"
    );
    let got = decode_share_group_heartbeat_request(&mut omitted.as_ref(), 0).unwrap();
    assert_eq!(got.rack_id, None);

    let mut v1_with = BytesMut::new();
    encode_share_group_heartbeat_request(&mut v1_with, 1, &req).unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "v0 and v1 both write RackId (JSON 0+)"
    );
}
#[test]
fn share_group_heartbeat_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareGroupHeartbeatResponse.json ThrottleTimeMs is
    // versions 0+ (INT32 on every spoken version). Encode writes
    // ShareGroupHeartbeatResponse.throttle_time_ms (JSON default 0). v0 and v1
    // bodies match.
    let zero = ShareGroupHeartbeatResponse {
        throttle_time_ms: 0,
        error_code: 0,
        error_message: None,
        member_id: Some("m1".into()),
        member_epoch: 1,
        heartbeat_interval_ms: 5000,
        assignment: None,
    };
    let with = ShareGroupHeartbeatResponse {
        throttle_time_ms: 3_600_000,
        error_code: 0,
        error_message: None,
        member_id: Some("m1".into()),
        member_epoch: 1,
        heartbeat_interval_ms: 5000,
        assignment: None,
    };
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_group_heartbeat_response(&mut buf, version, &with).unwrap();
        let mut cur = buf.as_ref();
        let got = decode_share_group_heartbeat_response(&mut cur, version).unwrap();
        assert_eq!(got, with);
        assert_eq!(got.throttle_time_ms, 3_600_000);
        assert!(
            cur.is_empty(),
            "ShareGroupHeartbeat v{version} ThrottleTimeMs has unread bytes"
        );
    }

    let mut with_buf = BytesMut::new();
    encode_share_group_heartbeat_response(&mut with_buf, 0, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_share_group_heartbeat_response(&mut zero_buf, 0, &zero).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );

    let mut v1_with = BytesMut::new();
    encode_share_group_heartbeat_response(&mut v1_with, 1, &with).unwrap();
    assert_eq!(
        &with_buf[..],
        &v1_with[..],
        "v0 and v1 both write ThrottleTimeMs (JSON 0+); ShareGroupHeartbeat has no AcquisitionLockTimeoutMs"
    );
}
#[test]
fn share_group_heartbeat_request_error_response_matches_java() {
    // Java 4.0 ShareGroupHeartbeatRequest.getErrorResponse: ThrottleTimeMs from
    // the argument, ErrorCode from the exception, other fields at JSON defaults.
    let err = ShareGroupHeartbeatRequest::error_response(16, 3_600_000);
    assert_eq!(err.throttle_time_ms, 3_600_000);
    assert_eq!(err.error_code, 16);
    assert!(err.error_message.is_none());
    assert!(err.member_id.is_none());
    assert_eq!(err.member_epoch, 0);
    assert_eq!(err.heartbeat_interval_ms, 0);
    assert!(err.assignment.is_none());
    assert_eq!(
        ShareGroupHeartbeatRequest::error_response(0, 0),
        ShareGroupHeartbeatResponse {
            throttle_time_ms: 0,
            error_code: 0,
            error_message: None,
            member_id: None,
            member_epoch: 0,
            heartbeat_interval_ms: 0,
            assignment: None,
        }
    );
    check_share_group_heartbeat_error_response(0, &err);
    check_share_group_heartbeat_error_response(
        0,
        &ShareGroupHeartbeatRequest::error_response(0, 0),
    );
    check_share_group_heartbeat_error_response(1, &err);
    check_share_group_heartbeat_error_response(
        1,
        &ShareGroupHeartbeatRequest::error_response(0, 0),
    );
}
fn check_share_group_heartbeat_error_response(version: i16, resp: &ShareGroupHeartbeatResponse) {
    let mut buf = BytesMut::new();
    encode_share_group_heartbeat_response(&mut buf, version, resp).unwrap();
    let mut cur = buf.as_ref();
    let got = decode_share_group_heartbeat_response(&mut cur, version).unwrap();
    assert_eq!(got, *resp);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn share_group_heartbeat_response_error_counts_matches_java() {
    // Java ShareGroupHeartbeatResponse.errorCounts:
    // Collections.singletonMap(Errors.forCode(data.errorCode()), 1), including
    // NONE. Java ShareGroupHeartbeatResponse has no error() helper. Assignment is
    // not counted.
    let none = ShareGroupHeartbeatResponse {
        throttle_time_ms: 0,
        error_code: 0,
        error_message: None,
        member_id: Some("m1".into()),
        member_epoch: 1,
        heartbeat_interval_ms: 5000,
        assignment: Some(vec![ShareTopicPartitions {
            topic_id: [7u8; 16],
            partitions: vec![0, 1],
        }]),
    };
    assert_eq!(
        none.error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    let full = ShareGroupHeartbeatResponse {
        throttle_time_ms: 0,
        error_code: crate::error::GROUP_MAX_SIZE_REACHED,
        error_message: None,
        member_id: Some("m1".into()),
        member_epoch: 1,
        heartbeat_interval_ms: 5000,
        assignment: Some(vec![ShareTopicPartitions {
            topic_id: [7u8; 16],
            partitions: vec![0, 1],
        }]),
    };
    assert_eq!(
        full.error_counts(),
        HashMap::from([(crate::error::GROUP_MAX_SIZE_REACHED, 1)])
    );
    for version in 0..=1_i16 {
        let mut resp = BytesMut::new();
        encode_share_group_heartbeat_response(&mut resp, version, &full).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_share_group_heartbeat_response(&mut cur, version).unwrap();
        assert_eq!(
            decoded.error_counts(),
            HashMap::from([(crate::error::GROUP_MAX_SIZE_REACHED, 1)]),
            "ShareGroupHeartbeat v{version} errorCounts must count the decoded code"
        );
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
