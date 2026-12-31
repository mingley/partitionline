use super::*;

#[test]
fn leave_group_v0_v1_v2_match_and_do_not_speak_v6() {
    let members = [LeaveGroupMember {
        member_id: "m1".into(),
        group_instance_id: Some("ignored-on-v0".into()),
        reason: Some("ignored-on-v0".into()),
    }];
    let mut v0 = BytesMut::new();
    encode_leave_group_request_members(&mut v0, 0, "g", &members).unwrap();
    let mut v1 = BytesMut::new();
    encode_leave_group_request_members(&mut v1, 1, "g", &members).unwrap();
    let mut v2 = BytesMut::new();
    encode_leave_group_request_members(&mut v2, 2, "g", &members).unwrap();
    assert_eq!(v0.as_ref(), v1.as_ref(), "v0 and v1 request bodies match");
    assert_eq!(v1.as_ref(), v2.as_ref(), "v1 and v2 request bodies match");
    let mut cur = v0.as_ref();
    let (gid, got) = decode_leave_group_request_version(&mut cur, 0).unwrap();
    assert_eq!(gid, "g");
    assert_eq!(got[0].member_id, "m1");
    assert_eq!(got[0].group_instance_id, None);
    assert!(!cur.has_remaining(), "v0 request has unread bytes");
    let mut cur = v2.as_ref();
    let (_gid, got) = decode_leave_group_request_version(&mut cur, 2).unwrap();
    assert_eq!(got[0].member_id, "m1");
    assert_eq!(got[0].group_instance_id, None);
    assert!(!cur.has_remaining(), "v2 request has unread bytes");

    v0.clear();
    encode_leave_group_response_version(&mut v0, 0, 0, &[]).unwrap();
    v1.clear();
    encode_leave_group_response_version(&mut v1, 1, 0, &[]).unwrap();
    v2.clear();
    encode_leave_group_response_version(&mut v2, 2, 0, &[]).unwrap();
    assert_ne!(v0.as_ref(), v1.as_ref(), "v1 response adds ThrottleTimeMs");
    assert_eq!(v1.as_ref(), v2.as_ref(), "v1 and v2 response bodies match");
    let mut cur = v0.as_ref();
    assert_eq!(
        decode_leave_group_response_version(&mut cur, 0).unwrap().0,
        0
    );
    assert!(!cur.has_remaining(), "v0 response has unread bytes");
    let mut cur = v1.as_ref();
    assert_eq!(
        decode_leave_group_response_version(&mut cur, 1).unwrap().0,
        0
    );
    assert!(!cur.has_remaining(), "v1 response has unread bytes");

    v0.clear();
    let err = encode_leave_group_request_members(&mut v0, 6, "g", &members).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v6 is not spoken, got {err}"
    );
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 0, 5), Some(0));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 5, 0, 5), Some(5));
    assert_eq!(crate::protocol::api_keys::pick_version(3, 5, 0, 5), Some(5));
    assert_eq!(crate::protocol::api_keys::pick_version(6, 6, 0, 5), None);
}
#[test]
fn leave_group_v3_roundtrip_reads_every_byte() {
    let members = vec![LeaveGroupMember {
        member_id: String::new(),
        group_instance_id: Some("worker-1".into()),
        reason: None,
    }];
    let mut buf = BytesMut::new();
    encode_leave_group_request_members(&mut buf, 3, "g-rm", &members).unwrap();
    let mut cur = &buf[..];
    let (gid, got) = decode_leave_group_request_version(&mut cur, 3).unwrap();
    assert_eq!(gid, "g-rm");
    assert_eq!(got, members);
    assert!(
        cur.is_empty(),
        "LeaveGroup v3 request leftover {} bytes",
        cur.len()
    );

    let results = vec![LeaveGroupMemberResult {
        member_id: String::new(),
        group_instance_id: Some("worker-1".into()),
        error_code: 0,
    }];
    buf.clear();
    encode_leave_group_response_version(&mut buf, 3, 0, &results).unwrap();
    let mut cur = &buf[..];
    let (err, decoded, ..) = decode_leave_group_response_version(&mut cur, 3).unwrap();
    assert_eq!(err, 0);
    assert_eq!(decoded, results);
    assert!(
        cur.is_empty(),
        "LeaveGroup v3 response leftover {} bytes",
        cur.len()
    );
}
#[test]
fn leave_group_v4_roundtrip_reads_every_byte() {
    let members = vec![LeaveGroupMember {
        member_id: String::new(),
        group_instance_id: Some("worker-1".into()),
        reason: Some("ignored-on-v4".into()),
    }];
    let mut buf = BytesMut::new();
    encode_leave_group_request_members(&mut buf, 4, "g-rm", &members).unwrap();
    let mut cur = &buf[..];
    let (gid, got) = decode_leave_group_request_version(&mut cur, 4).unwrap();
    assert_eq!(gid, "g-rm");
    assert_eq!(got[0].member_id, "");
    assert_eq!(got[0].group_instance_id.as_deref(), Some("worker-1"));
    assert_eq!(got[0].reason, None, "v4 must not write Reason");
    assert!(
        cur.is_empty(),
        "LeaveGroup v4 request leftover {} bytes",
        cur.len()
    );

    let results = vec![LeaveGroupMemberResult {
        member_id: String::new(),
        group_instance_id: Some("worker-1".into()),
        error_code: 0,
    }];
    buf.clear();
    encode_leave_group_response_version(&mut buf, 4, 0, &results).unwrap();
    let mut cur = &buf[..];
    let (err, decoded, ..) = decode_leave_group_response_version(&mut cur, 4).unwrap();
    assert_eq!(err, 0);
    assert_eq!(decoded, results);
    assert!(
        cur.is_empty(),
        "LeaveGroup v4 response leftover {} bytes",
        cur.len()
    );
}
#[test]
fn leave_group_v5_reason_roundtrip_reads_every_byte() {
    let members = vec![LeaveGroupMember {
        member_id: String::new(),
        group_instance_id: Some("worker-1".into()),
        reason: Some("member was removed by an admin".into()),
    }];
    let mut buf = BytesMut::new();
    encode_leave_group_request_members(&mut buf, 5, "g-rm", &members).unwrap();
    let mut cur = &buf[..];
    let (gid, got) = decode_leave_group_request_version(&mut cur, 5).unwrap();
    assert_eq!(gid, "g-rm");
    assert_eq!(got, members);
    assert!(
        cur.is_empty(),
        "LeaveGroup v5 request leftover {} bytes",
        cur.len()
    );

    buf.clear();
    encode_leave_group_response_version(&mut buf, 5, 0, &[]).unwrap();
    let mut cur = &buf[..];
    let (err, decoded, ..) = decode_leave_group_response_version(&mut cur, 5).unwrap();
    assert_eq!(err, 0);
    assert!(decoded.is_empty());
    assert!(
        cur.is_empty(),
        "LeaveGroup v5 response leftover {} bytes",
        cur.len()
    );
    buf.clear();
    assert!(
        encode_leave_group_request_members(&mut buf, 6, "g-rm", &members).is_err(),
        "LeaveGroup v6 is not spoken"
    );
}
#[test]
fn leave_group_v5_abort_matches_compact_layout() {
    // Compact GroupId "g-rm", one MemberIdentity { empty MemberId,
    // GroupInstanceId "worker-1", Reason "member was removed by an admin",
    // tagged }, tagged.
    const REQ: &[u8] = &[
        0x05, 0x67, 0x2d, 0x72, 0x6d, 0x02, 0x01, 0x09, 0x77, 0x6f, 0x72, 0x6b, 0x65, 0x72, 0x2d,
        0x31, 0x1f, 0x6d, 0x65, 0x6d, 0x62, 0x65, 0x72, 0x20, 0x77, 0x61, 0x73, 0x20, 0x72, 0x65,
        0x6d, 0x6f, 0x76, 0x65, 0x64, 0x20, 0x62, 0x79, 0x20, 0x61, 0x6e, 0x20, 0x61, 0x64, 0x6d,
        0x69, 0x6e, 0x00, 0x00,
    ];
    let members = vec![LeaveGroupMember {
        member_id: String::new(),
        group_instance_id: Some("worker-1".into()),
        reason: Some("member was removed by an admin".into()),
    }];
    let mut buf = BytesMut::new();
    encode_leave_group_request_members(&mut buf, 5, "g-rm", &members).unwrap();
    assert_eq!(&buf[..], REQ);
}
#[test]
fn leave_group_request_members_matches_java() {
    // Java LeaveGroupRequest.members: v0–v2 is a singleton of
    // data.memberId(); instance id and reason stay unset. v3+ is
    // data.members().
    let empty = LeaveGroupRequest::members(0, &[]);
    assert_eq!(empty.len(), 1);
    assert_eq!(empty[0].member_id, "");
    assert!(empty[0].group_instance_id.is_none());
    assert!(empty[0].reason.is_none());
    let one = [LeaveGroupMember {
        member_id: "m1".into(),
        group_instance_id: Some("worker-1".into()),
        reason: Some("admin".into()),
    }];
    let v2 = LeaveGroupRequest::members(2, &one);
    assert_eq!(
        v2,
        vec![LeaveGroupMember {
            member_id: "m1".into(),
            group_instance_id: None,
            reason: None,
        }]
    );
    let v5 = LeaveGroupRequest::members(5, &one);
    assert_eq!(v5, one);
    let two = vec![
        LeaveGroupMember {
            member_id: "a".into(),
            group_instance_id: Some("i1".into()),
            reason: None,
        },
        LeaveGroupMember {
            member_id: "b".into(),
            group_instance_id: None,
            reason: Some("gone".into()),
        },
    ];
    assert_eq!(LeaveGroupRequest::members(3, &two), two);
    let mut buf = BytesMut::new();
    encode_leave_group_request_members(&mut buf, 0, "g", &one).unwrap();
    let mut cur = buf.as_ref();
    let (_gid, decoded) = decode_leave_group_request_version(&mut cur, 0).unwrap();
    assert_eq!(LeaveGroupRequest::members(0, &decoded), v2);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_leave_group_request_members(&mut buf, 5, "g", &two).unwrap();
    let mut cur = buf.as_ref();
    let (_gid, decoded) = decode_leave_group_request_version(&mut cur, 5).unwrap();
    assert_eq!(decoded, two);
    assert_eq!(LeaveGroupRequest::members(5, &decoded), two);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn leave_group_throttle_time_ms_matches_java() {
    for version in [1_i16, 2, 3, 4, 5] {
        let mut buf = BytesMut::new();
        encode_leave_group_response_with_throttle(&mut buf, version, 16, &[], 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (err, members, throttle) =
            decode_leave_group_response_version(&mut cur, version).unwrap();
        assert_eq!(err, 16);
        assert!(members.is_empty());
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "LeaveGroup v{version} ThrottleTimeMs has unread bytes"
        );
    }

    let mut buf = BytesMut::new();
    encode_leave_group_response_with_throttle(&mut buf, 0, 16, &[], 3_600_000).unwrap();
    let mut cur = buf.as_ref();
    let (err, _, throttle) = decode_leave_group_response_version(&mut cur, 0).unwrap();
    assert_eq!(err, 16);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        throttle, 0,
        "LeaveGroup v0 omits ThrottleTimeMs even when the body has a non-zero value"
    );

    let mut with = BytesMut::new();
    encode_leave_group_response_with_throttle(&mut with, 1, 16, &[], 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_leave_group_response_with_throttle(&mut zero, 1, 16, &[], 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_leave_group_response_version(&mut conv, 1, 16, &[]).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_leave_group_response_version still writes ThrottleTimeMs 0"
    );
    let mut v0_with = BytesMut::new();
    encode_leave_group_response_with_throttle(&mut v0_with, 0, 16, &[], 3_600_000).unwrap();
    let mut v0_zero = BytesMut::new();
    encode_leave_group_response_with_throttle(&mut v0_zero, 0, 16, &[], 0).unwrap();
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

    for version in [0_i16, 1, 4, 5] {
        let mut expected = BytesMut::new();
        encode_leave_group_response_with_throttle(&mut expected, version, 16, &[], 3_600_000)
            .unwrap();
        let mut got = BytesMut::new();
        LeaveGroupRequest::error_response(&mut got, version, 16, 3_600_000).unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "LeaveGroup v{version} getErrorResponse must match with_throttle encode"
        );
        let mut cur = got.as_ref();
        let (err, members, throttle) =
            decode_leave_group_response_version(&mut cur, version).unwrap();
        assert_eq!(err, 16);
        assert!(members.is_empty(), "v{version} Members must be empty");
        if version >= 1 {
            assert_eq!(throttle, 3_600_000);
        } else {
            assert_eq!(throttle, 0);
        }
        assert!(
            cur.is_empty(),
            "LeaveGroup v{version} getErrorResponse has unread bytes"
        );
    }
}
#[test]
fn leave_group_error_response_matches_java() {
    // Java LeaveGroupRequest.getErrorResponse: top-level error only.
    // Members stay empty (request members are not copied). Throttle is
    // from the argument (0 here is the JSON default) on v1+.
    for version in [0_i16, 1, 3, 5] {
        let mut expected = BytesMut::new();
        encode_leave_group_response_version(&mut expected, version, 16, &[]).unwrap();
        let mut got = BytesMut::new();
        LeaveGroupRequest::error_response(&mut got, version, 16, 0).unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "LeaveGroup v{version} getErrorResponse must match empty-Members encode"
        );
        let mut cur = &got[..];
        let (err, members, ..) = decode_leave_group_response_version(&mut cur, version).unwrap();
        assert_eq!(err, 16);
        assert!(members.is_empty(), "v{version} Members must be empty");
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    let mut v0 = BytesMut::new();
    LeaveGroupRequest::error_response(&mut v0, 0, 16, 0).unwrap();
    let mut v1 = BytesMut::new();
    LeaveGroupRequest::error_response(&mut v1, 1, 16, 0).unwrap();
    assert_ne!(&v0[..], &v1[..], "v1+ getErrorResponse includes throttle");
    let copied = [LeaveGroupMemberResult {
        member_id: "m1".into(),
        group_instance_id: None,
        error_code: 16,
    }];
    let mut with_member = BytesMut::new();
    encode_leave_group_response_version(&mut with_member, 3, 16, &copied).unwrap();
    let mut empty = BytesMut::new();
    LeaveGroupRequest::error_response(&mut empty, 3, 16, 0).unwrap();
    assert_ne!(
        &empty[..],
        &with_member[..],
        "getErrorResponse must not copy request members"
    );
}
#[test]
fn leave_group_response_error_counts_matches_java() {
    assert_eq!(
        LeaveGroupResponse::error_counts(0, &[]),
        HashMap::from([(0, 1)])
    );
    let counts = LeaveGroupResponse::error_counts(
        0,
        &[
            LeaveGroupMemberResult {
                member_id: "ok".into(),
                group_instance_id: None,
                error_code: 0,
            },
            LeaveGroupMemberResult {
                member_id: "unknown".into(),
                group_instance_id: None,
                error_code: crate::error::UNKNOWN_MEMBER_ID,
            },
            LeaveGroupMemberResult {
                member_id: "ok2".into(),
                group_instance_id: Some("i1".into()),
                error_code: 0,
            },
        ],
    );
    assert_eq!(
        counts,
        HashMap::from([(0, 3), (crate::error::UNKNOWN_MEMBER_ID, 1)])
    );
    let top = LeaveGroupResponse::error_counts(crate::error::NOT_COORDINATOR, &[]);
    assert_eq!(top, HashMap::from([(crate::error::NOT_COORDINATOR, 1)]));
    let same = LeaveGroupResponse::error_counts(
        crate::error::UNKNOWN_MEMBER_ID,
        &[LeaveGroupMemberResult {
            member_id: "m".into(),
            group_instance_id: None,
            error_code: crate::error::UNKNOWN_MEMBER_ID,
        }],
    );
    assert_eq!(same, HashMap::from([(crate::error::UNKNOWN_MEMBER_ID, 2)]));
}
#[test]
fn leave_group_response_error_matches_java() {
    assert_eq!(LeaveGroupResponse::error(0, &[]), 0);
    assert_eq!(
        LeaveGroupResponse::error(crate::error::NOT_COORDINATOR, &[]),
        crate::error::NOT_COORDINATOR
    );
    let members = [
        LeaveGroupMemberResult {
            member_id: "ok".into(),
            group_instance_id: None,
            error_code: 0,
        },
        LeaveGroupMemberResult {
            member_id: "unknown".into(),
            group_instance_id: None,
            error_code: crate::error::UNKNOWN_MEMBER_ID,
        },
    ];
    assert_eq!(
        LeaveGroupResponse::error(0, &members),
        crate::error::UNKNOWN_MEMBER_ID
    );
    assert_eq!(
        LeaveGroupResponse::error(crate::error::NOT_COORDINATOR, &members),
        crate::error::NOT_COORDINATOR
    );
}
#[test]
fn leave_group_response_for_version_matches_java() {
    let members = [
        LeaveGroupMemberResult {
            member_id: "ok".into(),
            group_instance_id: None,
            error_code: 0,
        },
        LeaveGroupMemberResult {
            member_id: "unknown".into(),
            group_instance_id: Some("i1".into()),
            error_code: crate::error::UNKNOWN_MEMBER_ID,
        },
    ];
    assert_eq!(
        LeaveGroupResponse::for_version(3, crate::error::NOT_COORDINATOR, &members).unwrap(),
        (crate::error::NOT_COORDINATOR, members.to_vec())
    );
    assert_eq!(
        LeaveGroupResponse::for_version(5, 0, &members).unwrap(),
        (0, members.to_vec())
    );
    assert_eq!(
        LeaveGroupResponse::for_version(2, crate::error::NOT_COORDINATOR, &members).unwrap(),
        (crate::error::NOT_COORDINATOR, Vec::new())
    );
    let one = LeaveGroupMemberResult {
        member_id: "unknown".into(),
        group_instance_id: Some("i1".into()),
        error_code: crate::error::UNKNOWN_MEMBER_ID,
    };
    assert_eq!(
        LeaveGroupResponse::for_version(0, 0, std::slice::from_ref(&one)).unwrap(),
        (crate::error::UNKNOWN_MEMBER_ID, Vec::new())
    );
    assert_eq!(
        LeaveGroupResponse::for_version(3, 0, std::slice::from_ref(&one)).unwrap(),
        (0, vec![one.clone()])
    );
    let empty = LeaveGroupResponse::for_version(1, 0, &[]).unwrap_err();
    assert!(
        matches!(empty, Error::Unsupported(_)),
        "v1 NONE with no members is Java UnsupportedVersionException, got {empty}"
    );
    assert!(
        empty
            .to_string()
            .contains("can only contain one member, got 0 members"),
        "got {empty}"
    );
    let two = LeaveGroupResponse::for_version(2, 0, &members).unwrap_err();
    assert!(
        matches!(two, Error::Unsupported(_)),
        "v2 NONE with two members is Java UnsupportedVersionException, got {two}"
    );
    assert!(
        two.to_string()
            .contains("can only contain one member, got 2 members"),
        "got {two}"
    );
    let (error_code, rewritten) = LeaveGroupResponse::for_version(3, 0, &[]).unwrap();
    assert_eq!(error_code, 0);
    assert!(rewritten.is_empty(), "v3 NONE with no members is identity");

    for version in [0_i16, 1, 3, 5] {
        let (error_code, rewritten) =
            LeaveGroupResponse::for_version(version, crate::error::NOT_COORDINATOR, &members)
                .unwrap();
        let mut buf = BytesMut::new();
        encode_leave_group_response_version(&mut buf, version, error_code, &rewritten).unwrap();
        let mut cur = buf.as_ref();
        let (decoded_err, decoded_members, ..) =
            decode_leave_group_response_version(&mut cur, version).unwrap();
        assert_eq!(decoded_err, crate::error::NOT_COORDINATOR);
        if version >= 3 {
            assert_eq!(decoded_members, members);
        } else {
            assert!(
                decoded_members.is_empty(),
                "v{version} members must be dropped"
            );
        }
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    for version in [0_i16, 1, 3, 5] {
        let (error_code, rewritten) =
            LeaveGroupResponse::for_version(version, crate::error::NOT_COORDINATOR, &[]).unwrap();
        assert_eq!(error_code, crate::error::NOT_COORDINATOR);
        assert!(rewritten.is_empty());
        let mut buf = BytesMut::new();
        encode_leave_group_response_version(&mut buf, version, error_code, &rewritten).unwrap();
        let mut cur = buf.as_ref();
        let (decoded_err, decoded_members, ..) =
            decode_leave_group_response_version(&mut cur, version).unwrap();
        assert_eq!(decoded_err, crate::error::NOT_COORDINATOR);
        assert!(decoded_members.is_empty());
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
#[test]
fn leave_group_response_from_members_matches_java() {
    let members = [
        LeaveGroupMemberResult {
            member_id: "ok".into(),
            group_instance_id: None,
            error_code: 0,
        },
        LeaveGroupMemberResult {
            member_id: "unknown".into(),
            group_instance_id: Some("i1".into()),
            error_code: crate::error::UNKNOWN_MEMBER_ID,
        },
    ];
    assert_eq!(
        LeaveGroupResponse::from_members(3, crate::error::NOT_COORDINATOR, &members),
        (crate::error::NOT_COORDINATOR, members.to_vec())
    );
    assert_eq!(
        LeaveGroupResponse::from_members(5, 0, &members),
        (0, members.to_vec())
    );
    assert_eq!(
        LeaveGroupResponse::from_members(2, 0, &members),
        (crate::error::UNKNOWN_MEMBER_ID, Vec::new())
    );
    assert_eq!(
        LeaveGroupResponse::from_members(0, crate::error::NOT_COORDINATOR, &members),
        (crate::error::NOT_COORDINATOR, Vec::new())
    );
    assert_eq!(LeaveGroupResponse::from_members(1, 0, &[]), (0, Vec::new()));
    assert!(
        LeaveGroupResponse::for_version(1, 0, &[]).is_err(),
        "List constructor allows empty members on v<=2; data constructor does not"
    );
    assert!(
        LeaveGroupResponse::for_version(2, 0, &members).is_err(),
        "List constructor allows many members on v<=2; data constructor does not"
    );
    let one = LeaveGroupMemberResult {
        member_id: "unknown".into(),
        group_instance_id: Some("i1".into()),
        error_code: crate::error::UNKNOWN_MEMBER_ID,
    };
    assert_eq!(
        LeaveGroupResponse::from_members(0, 0, std::slice::from_ref(&one)),
        (crate::error::UNKNOWN_MEMBER_ID, Vec::new())
    );
    assert_eq!(
        LeaveGroupResponse::from_members(3, 0, std::slice::from_ref(&one)),
        (0, vec![one.clone()])
    );
    assert_eq!(LeaveGroupResponse::from_members(3, 0, &[]), (0, Vec::new()));

    for version in [0_i16, 1, 3, 5] {
        let (error_code, rewritten) = LeaveGroupResponse::from_members(version, 0, &members);
        let mut buf = BytesMut::new();
        encode_leave_group_response_version(&mut buf, version, error_code, &rewritten).unwrap();
        let mut cur = buf.as_ref();
        let (decoded_err, decoded_members, ..) =
            decode_leave_group_response_version(&mut cur, version).unwrap();
        if version >= 3 {
            assert_eq!(decoded_err, 0);
            assert_eq!(decoded_members, members);
        } else {
            assert_eq!(decoded_err, crate::error::UNKNOWN_MEMBER_ID);
            assert!(
                decoded_members.is_empty(),
                "v{version} members must be dropped"
            );
        }
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    for version in [0_i16, 1, 3, 5] {
        let (error_code, rewritten) = LeaveGroupResponse::from_members(version, 0, &[]);
        assert_eq!(error_code, 0);
        assert!(rewritten.is_empty());
        let mut buf = BytesMut::new();
        encode_leave_group_response_version(&mut buf, version, error_code, &rewritten).unwrap();
        let mut cur = buf.as_ref();
        let (decoded_err, decoded_members, ..) =
            decode_leave_group_response_version(&mut cur, version).unwrap();
        assert_eq!(decoded_err, 0);
        assert!(decoded_members.is_empty());
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
#[test]
fn leave_group_response_encode_from_members_matches_java() {
    // Java 4.0 LeaveGroupResponse(List, Errors, int, short): body is from_members;
    // ThrottleTimeMs from the argument on v1+. Convenience encode still writes
    // ThrottleTimeMs 0.
    let members = [
        LeaveGroupMemberResult {
            member_id: "ok".into(),
            group_instance_id: None,
            error_code: 0,
        },
        LeaveGroupMemberResult {
            member_id: "unknown".into(),
            group_instance_id: Some("i1".into()),
            error_code: crate::error::UNKNOWN_MEMBER_ID,
        },
    ];
    check_leave_group_encode_from_members(0, &members, crate::error::NONE, 3_600_000);
    check_leave_group_encode_from_members(0, &[], crate::error::NONE, 0);
    check_leave_group_encode_from_members(1, &members, crate::error::NONE, 3_600_000);
    check_leave_group_encode_from_members(1, &[], crate::error::NONE, 0);
    check_leave_group_encode_from_members(3, &members, crate::error::NONE, 3_600_000);
    check_leave_group_encode_from_members(3, &[], crate::error::NONE, 0);
    check_leave_group_encode_from_members(5, &members, crate::error::NONE, 3_600_000);
    check_leave_group_encode_from_members(5, &[], crate::error::NONE, 0);

    let (folded, dropped) = LeaveGroupResponse::from_members(1, 0, &members);
    assert_eq!(folded, crate::error::UNKNOWN_MEMBER_ID);
    assert!(dropped.is_empty());
    let mut encoded = BytesMut::new();
    LeaveGroupResponse::encode_from_members(&mut encoded, 1, 0, &members, 3_600_000).unwrap();
    let mut with = BytesMut::new();
    encode_leave_group_response_with_throttle(&mut with, 1, folded, &dropped, 3_600_000).unwrap();
    assert_eq!(
        encoded, with,
        "v1 encode_from_members is from_members then with_throttle"
    );
    let mut conv = BytesMut::new();
    encode_leave_group_response_version(&mut conv, 1, folded, &dropped).unwrap();
    assert_ne!(
        encoded, conv,
        "convenience encode still writes ThrottleTimeMs 0"
    );

    let mut v0_with = BytesMut::new();
    LeaveGroupResponse::encode_from_members(&mut v0_with, 0, 0, &members, 3_600_000).unwrap();
    let mut v0_zero = BytesMut::new();
    LeaveGroupResponse::encode_from_members(&mut v0_zero, 0, 0, &members, 0).unwrap();
    assert_eq!(
        v0_with, v0_zero,
        "v0 omits ThrottleTimeMs even when the argument is non-zero"
    );
    let mut v0_cur = v0_with.as_ref();
    let (.., v0_throttle) = decode_leave_group_response_version(&mut v0_cur, 0).unwrap();
    assert_eq!(v0_throttle, 0, "v0 decode fills ThrottleTimeMs 0");

    let mut none = BytesMut::new();
    LeaveGroupResponse::encode_from_members(&mut none, 3, 0, &[], 0).unwrap();
    let mut conv_empty = BytesMut::new();
    encode_leave_group_response_version(&mut conv_empty, 3, 0, &[]).unwrap();
    assert_eq!(
        none, conv_empty,
        "from_members(NONE, empty) plus throttle 0 equals convenience encode"
    );

    let mut v3 = BytesMut::new();
    LeaveGroupResponse::encode_from_members(&mut v3, 3, 0, &members, 3_600_000).unwrap();
    let mut v3_with = BytesMut::new();
    encode_leave_group_response_with_throttle(&mut v3_with, 3, 0, &members, 3_600_000).unwrap();
    assert_eq!(
        v3, v3_with,
        "v3 from_members is identity so encode_from_members equals with_throttle"
    );
    let mut v2 = BytesMut::new();
    LeaveGroupResponse::encode_from_members(&mut v2, 2, 0, &members, 3_600_000).unwrap();
    let mut v2_raw = BytesMut::new();
    encode_leave_group_response_with_throttle(&mut v2_raw, 2, 0, &members, 3_600_000).unwrap();
    assert_ne!(
        v2, v2_raw,
        "v2 with_throttle does not drop members; encode_from_members does"
    );

    let mut req_err = BytesMut::new();
    LeaveGroupRequest::error_response(&mut req_err, 3, 0, 3_600_000).unwrap();
    assert_ne!(
        v3, req_err,
        "Request getErrorResponse keeps Members empty; this constructor keeps v3+ members"
    );
}
fn check_leave_group_encode_from_members(
    version: i16,
    members: &[LeaveGroupMemberResult],
    error_code: i16,
    throttle_time_ms: i32,
) {
    let mut buf = BytesMut::new();
    LeaveGroupResponse::encode_from_members(
        &mut buf,
        version,
        error_code,
        members,
        throttle_time_ms,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (decoded_err, decoded_members, decoded_throttle) =
        decode_leave_group_response_version(&mut cur, version).unwrap();
    let (want_err, want_members) = LeaveGroupResponse::from_members(version, error_code, members);
    assert_eq!(decoded_err, want_err);
    assert_eq!(decoded_members, want_members);
    if version >= 1 {
        assert_eq!(decoded_throttle, throttle_time_ms);
    } else {
        assert_eq!(decoded_throttle, 0);
    }
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn leave_group_builder_matches_java() {
    assert!(!LeaveGroupResponse::should_client_throttle(1));
    assert!(LeaveGroupResponse::should_client_throttle(2));
    let empty = encode_leave_group_request_members(&mut BytesMut::new(), 5, "g", &[]).unwrap_err();
    assert!(
        matches!(empty, Error::Protocol(_)),
        "empty members is Java IllegalArgumentException, got {empty}"
    );
    assert!(
        empty
            .to_string()
            .contains("leaving members should not be empty"),
        "got {empty}"
    );
    let two = [
        LeaveGroupMember {
            member_id: "m1".into(),
            group_instance_id: None,
            reason: None,
        },
        LeaveGroupMember {
            member_id: "m2".into(),
            group_instance_id: None,
            reason: None,
        },
    ];
    let batched =
        encode_leave_group_request_members(&mut BytesMut::new(), 0, "g", &two).unwrap_err();
    assert!(
        matches!(batched, Error::Unsupported(_)),
        "v0 with two members is Java UnsupportedVersionException, got {batched}"
    );
    assert!(
        batched.to_string().contains("only supports single member"),
        "got {batched}"
    );
    encode_leave_group_request_members(&mut BytesMut::new(), 3, "g", &two).unwrap();
}
#[test]
fn leave_group_request_build_matches_java() {
    // Java 4.0 LeaveGroupRequest.Builder.build: empty members is
    // IllegalArgumentException (the Builder constructor); more than one member
    // below v3 is UnsupportedVersionException; below v3 the body is the first
    // member's memberId only. Encode still rejects empty and batched members below
    // v3.
    let empty = LeaveGroupRequest::build(5, &[]).unwrap_err();
    assert!(
        matches!(empty, Error::Protocol(_)),
        "empty members is Java IllegalArgumentException, got {empty}"
    );
    assert!(
        empty
            .to_string()
            .contains("leaving members should not be empty"),
        "got {empty}"
    );
    let two = [
        LeaveGroupMember {
            member_id: "m1".into(),
            group_instance_id: Some("i1".into()),
            reason: Some("r1".into()),
        },
        LeaveGroupMember {
            member_id: "m2".into(),
            group_instance_id: None,
            reason: None,
        },
    ];
    let batched = LeaveGroupRequest::build(0, &two).unwrap_err();
    assert!(
        matches!(batched, Error::Unsupported(_)),
        "v0 with two members is Java UnsupportedVersionException, got {batched}"
    );
    assert!(
        batched
            .to_string()
            .contains("only supports single member instance than 2 members"),
        "got {batched}"
    );
    let encode_batched =
        encode_leave_group_request_members(&mut BytesMut::new(), 0, "g", &two).unwrap_err();
    assert!(
        matches!(encode_batched, Error::Unsupported(_)),
        "encode also rejects two members below v3"
    );
    let one = LeaveGroupMember {
        member_id: "m".into(),
        group_instance_id: Some("i".into()),
        reason: Some("closed".into()),
    };
    assert_eq!(
        LeaveGroupRequest::build(2, std::slice::from_ref(&one)).unwrap(),
        vec![LeaveGroupMember {
            member_id: "m".into(),
            group_instance_id: None,
            reason: None,
        }],
        "v2 copies memberId only"
    );
    assert_eq!(
        LeaveGroupRequest::build(3, &two).unwrap(),
        two.to_vec(),
        "v3 Members is as-is"
    );
    assert_eq!(
        LeaveGroupRequest::build(5, std::slice::from_ref(&one)).unwrap(),
        vec![one.clone()],
        "v5 keeps instance id and reason"
    );

    for version in 0..=2_i16 {
        let built = LeaveGroupRequest::build(version, std::slice::from_ref(&one)).unwrap();
        let mut buf = BytesMut::new();
        encode_leave_group_request_members(&mut buf, version, "g", &built).unwrap();
        let mut via_one = BytesMut::new();
        encode_leave_group_request_members(&mut via_one, version, "g", std::slice::from_ref(&one))
            .unwrap();
        assert_eq!(
            buf.as_ref(),
            via_one.as_ref(),
            "v{version} encode omits instance id and reason; Builder.build strips them"
        );
        let mut cur = &buf[..];
        let (gid, decoded) = decode_leave_group_request_version(&mut cur, version).unwrap();
        assert_eq!(gid, "g");
        assert_eq!(decoded, built);
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    for version in 3..=5_i16 {
        let built = LeaveGroupRequest::build(version, &two).unwrap();
        assert_eq!(built, two.to_vec());
        let mut buf = BytesMut::new();
        encode_leave_group_request_members(&mut buf, version, "g", &built).unwrap();
        let mut cur = &buf[..];
        let (gid, decoded) = decode_leave_group_request_version(&mut cur, version).unwrap();
        assert_eq!(gid, "g");
        if version >= 5 {
            assert_eq!(decoded, two.to_vec());
        } else {
            assert_eq!(
                decoded,
                vec![
                    LeaveGroupMember {
                        member_id: "m1".into(),
                        group_instance_id: Some("i1".into()),
                        reason: None,
                    },
                    LeaveGroupMember {
                        member_id: "m2".into(),
                        group_instance_id: None,
                        reason: None,
                    },
                ],
                "v{version} omits Reason"
            );
        }
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
