use super::*;

#[test]
fn heartbeat_response_round_trips() {
    for version in [0_i16, 1, 3, 4] {
        let mut buf = BytesMut::new();
        encode_heartbeat_response_with_throttle(&mut buf, version, 0, 5).unwrap();
        let mut cur = &buf[..];
        let (error, throttle) = decode_heartbeat_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(error, 0);
        assert_eq!(throttle, if version >= 1 { 5 } else { 0 });
    }
}
#[test]
fn heartbeat_v0_v2_match_and_v1_adds_throttle() {
    // Official JSON: "Version 1 and version 2 are the same as version 0."
    // Request: STRING "g", INT32 7, STRING "m1". Instance id is v3+.
    const REQ: &[u8] = &[
        0x00, 0x01, 0x67, 0x00, 0x00, 0x00, 0x07, 0x00, 0x02, 0x6d, 0x31,
    ];
    let mut v0 = BytesMut::new();
    encode_heartbeat_request(&mut v0, 0, "g", 7, "m1", Some("ignored-on-v0")).unwrap();
    let mut v1 = BytesMut::new();
    encode_heartbeat_request(&mut v1, 1, "g", 7, "m1", Some("ignored-on-v1")).unwrap();
    let mut v2 = BytesMut::new();
    encode_heartbeat_request(&mut v2, 2, "g", 7, "m1", Some("ignored-on-v2")).unwrap();
    assert_eq!(&v0[..], REQ);
    assert_eq!(v0.as_ref(), v1.as_ref(), "v0 and v1 request bodies match");
    assert_eq!(v1.as_ref(), v2.as_ref(), "v1 and v2 request bodies match");
    let mut cur = v0.as_ref();
    let (gid, gen, mid, ..) = decode_heartbeat_request(&mut cur, 0).unwrap();
    assert_eq!((gid.as_str(), gen, mid.as_str()), ("g", 7, "m1"));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut cur = v2.as_ref();
    let (_gid, _gen, mid, ..) = decode_heartbeat_request(&mut cur, 2).unwrap();
    assert_eq!(mid, "m1");
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    v0.clear();
    encode_heartbeat_response(&mut v0, 0, 0).unwrap();
    v1.clear();
    encode_heartbeat_response(&mut v1, 1, 0).unwrap();
    v2.clear();
    encode_heartbeat_response(&mut v2, 2, 0).unwrap();
    // v0: error 0. v1+: throttle 0 then error 0.
    const RESP_V0: &[u8] = &[0x00, 0x00];
    const RESP_V1: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    assert_eq!(&v0[..], RESP_V0);
    assert_eq!(&v1[..], RESP_V1);
    assert_ne!(v0.as_ref(), v1.as_ref(), "v1 response adds ThrottleTimeMs");
    assert_eq!(v1.as_ref(), v2.as_ref(), "v1 and v2 response bodies match");
    let mut cur = v0.as_ref();
    assert_eq!(decode_heartbeat_response(&mut cur, 0).unwrap().0, 0);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut cur = v1.as_ref();
    assert_eq!(decode_heartbeat_response(&mut cur, 1).unwrap().0, 0);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    v0.clear();
    let err = encode_heartbeat_request(&mut v0, 5, "g", 7, "m1", None).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v5 is not spoken, got {err}"
    );
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 0, 4), Some(0));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 4, 0, 4), Some(4));
    assert_eq!(crate::protocol::api_keys::pick_version(3, 4, 0, 4), Some(4));
    assert_eq!(crate::protocol::api_keys::pick_version(5, 5, 0, 4), None);
}
#[test]
fn heartbeat_v3_roundtrip_reads_every_byte() {
    let mut buf = BytesMut::new();
    encode_heartbeat_request(&mut buf, 3, "g", 7, "m1", Some("i")).unwrap();
    let mut cur = &buf[..];
    let (gid, gen, mid, ..) = decode_heartbeat_request(&mut cur, 3).unwrap();
    assert_eq!((gid.as_str(), gen, mid.as_str()), ("g", 7, "m1"));
    assert!(
        cur.is_empty(),
        "v3 decoder must consume instance id; {} bytes left over",
        cur.len()
    );

    buf.clear();
    encode_heartbeat_response(&mut buf, 3, 0).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_heartbeat_response(&mut cur, 3).unwrap().0, 0);
    assert!(cur.is_empty(), "v3 response leftover {} bytes", cur.len());
}
#[test]
fn heartbeat_v4_roundtrip_reads_every_byte() {
    let mut req = BytesMut::new();
    encode_heartbeat_request(&mut req, 4, "g", 7, "m1", Some("i")).unwrap();
    let mut cur = &req[..];
    let (gid, gen, mid, ..) = decode_heartbeat_request(&mut cur, 4).unwrap();
    assert_eq!((gid.as_str(), gen, mid.as_str()), ("g", 7, "m1"));
    assert!(
        cur.is_empty(),
        "v4 decoder must consume compact strings and tagged fields; {} bytes left over",
        cur.len()
    );

    let mut resp = BytesMut::new();
    encode_heartbeat_response(&mut resp, 4, 0).unwrap();
    let mut cur = &resp[..];
    assert_eq!(decode_heartbeat_response(&mut cur, 4).unwrap().0, 0);
    assert!(
        cur.is_empty(),
        "v4 response must consume tagged fields; {} bytes left over",
        cur.len()
    );
}
#[test]
fn heartbeat_v4_request_matches_compact_layout() {
    // Compact "g", generation 7, compact "m1", null instance, tagged.
    const REQ: &[u8] = &[
        0x02, 0x67, 0x00, 0x00, 0x00, 0x07, 0x03, 0x6d, 0x31, 0x00, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_heartbeat_request(&mut buf, 4, "g", 7, "m1", None).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut v3 = BytesMut::new();
    encode_heartbeat_request(&mut v3, 3, "g", 7, "m1", None).unwrap();
    assert_ne!(&buf[..], &v3[..], "Heartbeat v4 must not be classic v3");
    assert!(
        encode_heartbeat_request(&mut BytesMut::new(), 5, "g", 7, "m1", None).is_err(),
        "Heartbeat v5+ is not spoken"
    );
}
#[test]
fn heartbeat_v4_response_matches_compact_layout() {
    // Throttle 0, error 0, tagged.
    const RESP: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    let mut buf = BytesMut::new();
    encode_heartbeat_response(&mut buf, 4, 0).unwrap();
    assert_eq!(&buf[..], RESP);
    let mut v3 = BytesMut::new();
    encode_heartbeat_response(&mut v3, 3, 0).unwrap();
    assert_ne!(
        &buf[..],
        &v3[..],
        "Heartbeat v4 response must include tagged fields"
    );
}
#[test]
fn heartbeat_request_build_matches_java() {
    HeartbeatRequest::build(2, None).unwrap();
    HeartbeatRequest::build(3, None).unwrap();
    HeartbeatRequest::build(3, Some("i")).unwrap();
    HeartbeatRequest::build(3, Some("")).unwrap();
    HeartbeatRequest::build(4, Some("i")).unwrap();
    let v2 = HeartbeatRequest::build(2, Some("i")).unwrap_err();
    assert!(
        matches!(v2, Error::Unsupported(_)),
        "v2 with group.instance.id is Java UnsupportedVersionException, got {v2}"
    );
    assert!(
        v2.to_string()
            .contains("does not support usage of config group.instance.id"),
        "got {v2}"
    );
    let empty = HeartbeatRequest::build(0, Some("")).unwrap_err();
    assert!(
        matches!(empty, Error::Unsupported(_)),
        "empty group.instance.id is still present (Java != null), got {empty}"
    );
    encode_heartbeat_request(&mut BytesMut::new(), 0, "g", 7, "m1", Some("ignored-on-v0")).unwrap();
    assert!(
        HeartbeatRequest::build(0, Some("ignored-on-v0")).is_err(),
        "encode omits group.instance.id below v3; Builder.build rejects it"
    );

    for version in [3_i16, 4] {
        HeartbeatRequest::build(version, Some("i")).unwrap();
        let mut buf = BytesMut::new();
        encode_heartbeat_request(&mut buf, version, "g", 7, "m1", Some("i")).unwrap();
        let mut cur = buf.as_ref();
        let (gid, gen, mid, ..) = decode_heartbeat_request(&mut cur, version).unwrap();
        assert_eq!((gid.as_str(), gen, mid.as_str()), ("g", 7, "m1"));
        assert!(
            !cur.has_remaining(),
            "Heartbeat v{version} Builder.build {} bytes left over",
            cur.remaining()
        );
    }
    for version in [0_i16, 2, 3, 4] {
        HeartbeatRequest::build(version, None).unwrap();
        let mut buf = BytesMut::new();
        encode_heartbeat_request(&mut buf, version, "g", 7, "m1", None).unwrap();
        let mut cur = buf.as_ref();
        let (gid, gen, mid, ..) = decode_heartbeat_request(&mut cur, version).unwrap();
        assert_eq!((gid.as_str(), gen, mid.as_str()), ("g", 7, "m1"));
        assert!(
            !cur.has_remaining(),
            "Heartbeat v{version} Builder.build empty {} bytes left over",
            cur.remaining()
        );
    }
}
#[test]
fn heartbeat_group_instance_id_matches_java() {
    for version in [3_i16, 4] {
        let mut buf = BytesMut::new();
        encode_heartbeat_request(&mut buf, version, "g", 7, "m1", Some("i")).unwrap();
        let mut cur = buf.as_ref();
        let (gid, gen, mid, inst) = decode_heartbeat_request(&mut cur, version).unwrap();
        assert_eq!((gid.as_str(), gen, mid.as_str()), ("g", 7, "m1"));
        assert_eq!(inst.as_deref(), Some("i"));
        assert!(
            cur.is_empty(),
            "Heartbeat v{version} GroupInstanceId has unread bytes"
        );
    }

    let mut buf = BytesMut::new();
    encode_heartbeat_request(&mut buf, 0, "g", 7, "m1", Some("i")).unwrap();
    let mut cur = buf.as_ref();
    let (_, _, _, inst) = decode_heartbeat_request(&mut cur, 0).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        inst, None,
        "Heartbeat v0 omits GroupInstanceId even when the body has an instance id"
    );

    let mut buf = BytesMut::new();
    encode_heartbeat_request(&mut buf, 2, "g", 7, "m1", Some("i")).unwrap();
    let mut cur = buf.as_ref();
    let (_, _, _, inst) = decode_heartbeat_request(&mut cur, 2).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        inst, None,
        "Heartbeat v2 omits GroupInstanceId even when the body has an instance id"
    );

    let mut with = BytesMut::new();
    encode_heartbeat_request(&mut with, 3, "g", 7, "m1", Some("i")).unwrap();
    let mut none = BytesMut::new();
    encode_heartbeat_request(&mut none, 3, "g", 7, "m1", None).unwrap();
    assert_ne!(
        &with[..],
        &none[..],
        "v3 GroupInstanceId is not always the JSON default null"
    );
    let mut v0_with = BytesMut::new();
    encode_heartbeat_request(&mut v0_with, 0, "g", 7, "m1", Some("i")).unwrap();
    let mut v0_none = BytesMut::new();
    encode_heartbeat_request(&mut v0_none, 0, "g", 7, "m1", None).unwrap();
    assert_eq!(
        &v0_with[..],
        &v0_none[..],
        "v0 encode omits GroupInstanceId even when the body has an instance id"
    );
    let mut v2_with = BytesMut::new();
    encode_heartbeat_request(&mut v2_with, 2, "g", 7, "m1", Some("i")).unwrap();
    assert_eq!(
        &v0_with[..],
        &v2_with[..],
        "v0–v2 Heartbeat requests omit GroupInstanceId"
    );
    assert_ne!(
        &v2_with[..],
        &with[..],
        "v3 adds GroupInstanceId after MemberId"
    );

    let mut empty = BytesMut::new();
    encode_heartbeat_request(&mut empty, 3, "g", 7, "m1", Some("")).unwrap();
    let mut cur = empty.as_ref();
    let (_, _, _, inst) = decode_heartbeat_request(&mut cur, 3).unwrap();
    assert_eq!(inst.as_deref(), Some(""));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_ne!(
        &empty[..],
        &none[..],
        "empty GroupInstanceId is still present (Java != null)"
    );
}
#[test]
fn heartbeat_throttle_time_ms_matches_java() {
    for version in [1_i16, 2, 3, 4] {
        let mut buf = BytesMut::new();
        encode_heartbeat_response_with_throttle(&mut buf, version, 16, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (err, throttle) = decode_heartbeat_response(&mut cur, version).unwrap();
        assert_eq!(err, 16);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "Heartbeat v{version} ThrottleTimeMs has unread bytes"
        );
    }

    let mut buf = BytesMut::new();
    encode_heartbeat_response_with_throttle(&mut buf, 0, 16, 3_600_000).unwrap();
    let mut cur = buf.as_ref();
    let (err, throttle) = decode_heartbeat_response(&mut cur, 0).unwrap();
    assert_eq!(err, 16);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        throttle, 0,
        "Heartbeat v0 omits ThrottleTimeMs even when the body has a non-zero value"
    );

    let mut with = BytesMut::new();
    encode_heartbeat_response_with_throttle(&mut with, 1, 16, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_heartbeat_response_with_throttle(&mut zero, 1, 16, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_heartbeat_response(&mut conv, 1, 16).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_heartbeat_response still writes ThrottleTimeMs 0"
    );
    let mut v0_with = BytesMut::new();
    encode_heartbeat_response_with_throttle(&mut v0_with, 0, 16, 3_600_000).unwrap();
    let mut v0_zero = BytesMut::new();
    encode_heartbeat_response_with_throttle(&mut v0_zero, 0, 16, 0).unwrap();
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

    for version in [0_i16, 1, 4] {
        let mut expected = BytesMut::new();
        encode_heartbeat_response_with_throttle(&mut expected, version, 16, 3_600_000).unwrap();
        let mut got = BytesMut::new();
        HeartbeatRequest::error_response(&mut got, version, 16, 3_600_000).unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "Heartbeat v{version} getErrorResponse must match with_throttle encode"
        );
        let mut cur = got.as_ref();
        let (err, throttle) = decode_heartbeat_response(&mut cur, version).unwrap();
        assert_eq!(err, 16);
        if version >= 1 {
            assert_eq!(throttle, 3_600_000);
        } else {
            assert_eq!(throttle, 0);
        }
        assert!(
            cur.is_empty(),
            "Heartbeat v{version} getErrorResponse has unread bytes"
        );
    }
}
#[test]
fn heartbeat_response_error_counts_matches_java() {
    // Java HeartbeatResponse.errorCounts:
    // Collections.singletonMap(Errors.forCode(data.errorCode()), 1), including
    // NONE.
    assert_eq!(
        HeartbeatResponse::error_counts(0),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    assert_eq!(
        HeartbeatResponse::error_counts(crate::error::REBALANCE_IN_PROGRESS),
        HashMap::from([(crate::error::REBALANCE_IN_PROGRESS, 1)])
    );
    for version in 0..=4_i16 {
        let mut resp = BytesMut::new();
        encode_heartbeat_response(&mut resp, version, crate::error::NOT_COORDINATOR).unwrap();
        let mut cur = resp.as_ref();
        let (err, ..) = decode_heartbeat_response(&mut cur, version).unwrap();
        assert_eq!(
            HeartbeatResponse::error_counts(err),
            HashMap::from([(crate::error::NOT_COORDINATOR, 1)]),
            "Heartbeat v{version} errorCounts must count the decoded code"
        );
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
