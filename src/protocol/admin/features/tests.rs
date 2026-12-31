use super::*;
use std::collections::HashMap;

#[test]
fn update_features_response_error_counts_matches_java() {
    let empty = UpdateFeaturesResponse::error(0);
    assert_eq!(empty.error_counts(), HashMap::from([(0, 1)]));
    let counts = UpdateFeaturesResponse::new(
        0,
        None,
        vec![
            UpdatableFeatureResult::error("ok", 0),
            UpdatableFeatureResult::error("bad", crate::error::FEATURE_UPDATE_FAILED),
            UpdatableFeatureResult::error("ok2", 0),
        ],
    )
    .error_counts();
    assert_eq!(
        counts,
        HashMap::from([(0, 3), (crate::error::FEATURE_UPDATE_FAILED, 1),])
    );
    let top = UpdateFeaturesResponse::error(crate::error::NOT_CONTROLLER);
    assert_eq!(
        top.error_counts(),
        HashMap::from([(crate::error::NOT_CONTROLLER, 1)])
    );
    assert_eq!(
        top.top_level_error().to_string(),
        "ApiError(error=NOT_CONTROLLER, message=null)"
    );
    assert_eq!(
        UpdateFeaturesResponse::error(0).top_level_error(),
        crate::error::ApiError::NONE
    );
    let with_msg =
        UpdateFeaturesResponse::new(crate::error::NOT_CONTROLLER, Some("no".into()), Vec::new());
    assert_eq!(
        with_msg.top_level_error().to_string(),
        "ApiError(error=NOT_CONTROLLER, message=no)"
    );
}

#[test]
fn update_features_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 UpdateFeaturesResponse.json ThrottleTimeMs is
    // versions 0+ (INT32 on spoken v0–v2; first field). Official
    // Java UpdateFeaturesRequest.getErrorResponse /
    // UpdateFeaturesResponse.createWithErrors /
    // UpdateFeaturesResponse.throttleTimeMs set / read it.
    // Encode writes UpdateFeaturesResponse.throttle_time_ms
    // (JSON default 0; UpdateFeaturesResponse::new /
    // UpdateFeaturesResponse::error / create_with_errors fill 0).
    // Results are v0–v1; v2 omits them. Empty-Results v0 == v1; v2
    // differs. This crate speaks 0–2. This is not
    // ListPartitionReassignments ThrottleTimeMs.
    let zero = UpdateFeaturesResponse::new(0, None, vec![]);
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    let mut v0 = BytesMut::new();
    for version in [0, 1, 2] {
        let mut buf = BytesMut::new();
        encode_update_features_response(&mut buf, version, &with).unwrap();
        let mut cur = buf.as_ref();
        let got = decode_update_features_response(&mut cur, version).unwrap();
        assert_eq!(got.throttle_time_ms, 3_600_000);
        assert_eq!(got.throttle_time_ms(), 3_600_000);
        assert_eq!(got.error_code, 0);
        assert!(got.results.is_empty());
        assert!(
            cur.is_empty(),
            "UpdateFeatures v{version} ThrottleTimeMs leftover-empty"
        );
        if version == 0 {
            v0.extend_from_slice(&buf);
        }
    }

    let mut v1 = BytesMut::new();
    encode_update_features_response(&mut v1, 1, &with).unwrap();
    assert_eq!(
        &v0[..],
        &v1[..],
        "empty-Results v0 and v1 bodies match (both flexible; Results present)"
    );
    let mut v2 = BytesMut::new();
    encode_update_features_response(&mut v2, 2, &with).unwrap();
    assert_ne!(
        &v1[..],
        &v2[..],
        "v2 omits Results (empty compact array vs tagged-only)"
    );
    let mut zero_v0 = BytesMut::new();
    encode_update_features_response(&mut zero_v0, 0, &zero).unwrap();
    assert_ne!(
        &v0[..],
        &zero_v0[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "UpdateFeaturesResponse::new still fills ThrottleTimeMs 0"
    );
    let err = UpdateFeaturesResponse::error(crate::error::NOT_CONTROLLER);
    assert_eq!(
        err.throttle_time_ms, 0,
        "UpdateFeaturesResponse::error still fills ThrottleTimeMs 0"
    );
    let created = UpdateFeaturesResponse::create_with_errors(crate::error::NONE, ["f"]);
    assert_eq!(
        created.throttle_time_ms, 0,
        "UpdateFeaturesResponse::create_with_errors still fills ThrottleTimeMs 0"
    );
}

#[test]
fn update_features_request_round_trips() {
    let updates = vec![
        FeatureUpdateKey {
            name: "metadata.version".into(),
            max_version_level: 5,
            allow_downgrade: false,
            upgrade_type: UPGRADE_TYPE_UPGRADE,
        },
        FeatureUpdateKey {
            name: "kraft.version".into(),
            max_version_level: 0,
            allow_downgrade: true,
            upgrade_type: UPGRADE_TYPE_SAFE_DOWNGRADE,
        },
    ];
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        encode_update_features_request(&mut buf, version, 5_000, &updates, false).unwrap();
        let mut cur = &buf[..];
        let (timeout, decoded, validate_only) =
            decode_update_features_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(timeout, 5_000);
        assert!(!validate_only);
        assert_eq!(decoded, updates);
    }
}

#[test]
fn update_features_response_round_trips() {
    let response = UpdateFeaturesResponse {
        throttle_time_ms: 12,
        error_code: 0,
        error_message: Some("updated".into()),
        results: vec![
            UpdatableFeatureResult {
                name: "metadata.version".into(),
                error_code: 0,
                error_message: None,
            },
            UpdatableFeatureResult {
                name: "kraft.version".into(),
                error_code: 3,
                error_message: Some("busy".into()),
            },
        ],
    };
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        encode_update_features_response(&mut buf, version, &response).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_update_features_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded.throttle_time_ms, 12);
        assert_eq!(decoded.error_message.as_deref(), Some("updated"));
        if version < 2 {
            assert_eq!(decoded.results, response.results);
        } else {
            assert!(decoded.results.is_empty());
        }
    }
}

#[test]
fn update_features_v0_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client+broker).
    // Apache JSON: timeout INT32, compact FeatureUpdates
    // {Feature compact string, MaxVersionLevel INT16, AllowDowngrade
    // BOOLEAN, tagged}, tagged. Response: throttle INT32, error INT16,
    // compact-nullable ErrorMessage, compact Results (v0-1), tagged.
    const REQ: &[u8] = &[
        0x00, 0x00, 0x27, 0x10, 0x03, 0x11, 0x6d, 0x65, 0x74, 0x61, 0x64, 0x61, 0x74, 0x61, 0x2e,
        0x76, 0x65, 0x72, 0x73, 0x69, 0x6f, 0x6e, 0x00, 0x11, 0x00, 0x00, 0x0e, 0x67, 0x72, 0x6f,
        0x75, 0x70, 0x2e, 0x76, 0x65, 0x72, 0x73, 0x69, 0x6f, 0x6e, 0x00, 0x01, 0x01, 0x00, 0x00,
    ];
    const RESP_41: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x29, 0x0f, 0x4e, 0x6f, 0x74, 0x20, 0x63, 0x6f, 0x6e, 0x74,
        0x72, 0x6f, 0x6c, 0x6c, 0x65, 0x72, 0x01, 0x00,
    ];
    let updates = vec![
        FeatureUpdateKey::new("metadata.version", 17, false),
        FeatureUpdateKey::new("group.version", 1, true),
    ];
    let mut buf = BytesMut::new();
    encode_update_features_request(&mut buf, 0, 10_000, &updates, false).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = UpdateFeaturesResponse::new(
        crate::error::NOT_CONTROLLER,
        Some("Not controller".into()),
        Vec::new(),
    );
    buf.clear();
    encode_update_features_response(&mut buf, 0, &resp).unwrap();
    assert_eq!(&buf[..], RESP_41);
}

#[test]
fn update_features_v0_roundtrip_is_leftover_empty() {
    let updates = vec![
        FeatureUpdateKey::new("metadata.version", 17, false),
        FeatureUpdateKey::new("group.version", 1, true),
    ];
    let mut buf = BytesMut::new();
    encode_update_features_request(&mut buf, 0, 10_000, &updates, false).unwrap();
    let mut cur = &buf[..];
    let (timeout, got, validate) = decode_update_features_request(&mut cur, 0).unwrap();
    assert_eq!(timeout, 10_000);
    assert_eq!(got, updates);
    assert!(!validate);
    assert!(
        !cur.has_remaining(),
        "UpdateFeatures v0 request must be leftover-empty"
    );

    let resp = UpdateFeaturesResponse::new(
        0,
        None,
        vec![
            UpdatableFeatureResult {
                name: "metadata.version".into(),
                error_code: 0,
                error_message: None,
            },
            UpdatableFeatureResult {
                name: "group.version".into(),
                error_code: 0,
                error_message: None,
            },
        ],
    );
    buf.clear();
    encode_update_features_response(&mut buf, 0, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_update_features_response(&mut cur, 0).unwrap(), resp);
    assert!(
        !cur.has_remaining(),
        "UpdateFeatures v0 response must be leftover-empty"
    );
}

#[test]
fn update_features_not_controller_is_at_byte_four() {
    // Official v0 body: throttle_time_ms INT32, then error_code INT16.
    // Verified from Apache UpdateFeaturesResponse.json and
    // kafka-protocol 0.18.0 (not copied from List/Alter).
    let resp = UpdateFeaturesResponse::new(
        crate::error::NOT_CONTROLLER,
        Some("Not controller".into()),
        Vec::new(),
    );
    let mut buf = BytesMut::new();
    encode_update_features_response(&mut buf, 0, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_CONTROLLER,
        "v0 throttle then top-level error must be 41 at bytes 4-5"
    );
    let mut cur = &buf[..];
    assert_eq!(decode_update_features_response(&mut cur, 0).unwrap(), resp);
    assert!(
        !cur.has_remaining(),
        "UpdateFeatures v0 NOT_CONTROLLER must be leftover-empty"
    );
}

#[test]
fn update_features_v2_compact_layout_matches_independent_encode() {
    // timeout 1000, 1 update "f" max 1, UpgradeType upgrade, ValidateOnly
    // false, empty tagged fields on the feature and top-level.
    const REQ_V1: &[u8] = &[
        0x00, 0x00, 0x03, 0xe8, 0x02, 0x02, 0x66, 0x00, 0x01, 0x01, 0x00, 0x00, 0x00,
    ];
    const REQ_V0: &[u8] = &[
        0x00, 0x00, 0x03, 0xe8, 0x02, 0x02, 0x66, 0x00, 0x01, 0x00, 0x00, 0x00,
    ];
    let updates = vec![FeatureUpdateKey::new("f", 1, false)];
    let mut buf = BytesMut::new();
    encode_update_features_request(&mut buf, 2, 1000, &updates, false).unwrap();
    assert_eq!(&buf[..], REQ_V1);
    let mut v1 = BytesMut::new();
    encode_update_features_request(&mut v1, 1, 1000, &updates, false).unwrap();
    assert_eq!(&v1[..], REQ_V1, "UpdateFeatures v2 request matches v1");
    let mut v0 = BytesMut::new();
    encode_update_features_request(&mut v0, 0, 1000, &updates, false).unwrap();
    assert_eq!(&v0[..], REQ_V0);
    assert_ne!(
        &buf[..],
        &v0[..],
        "UpdateFeatures v1+ must send UpgradeType"
    );
    let mut cur = &buf[..];
    let (timeout, got, validate) = decode_update_features_request(&mut cur, 2).unwrap();
    assert_eq!(timeout, 1000);
    assert_eq!(got, updates);
    assert!(!validate);
    assert!(
        !cur.has_remaining(),
        "UpdateFeatures v2 request must consume compact fields and tagged fields"
    );
    buf.clear();
    encode_update_features_request(&mut buf, 2, 1000, &updates, true).unwrap();
    assert_eq!(
        &buf[..],
        &[0x00, 0x00, 0x03, 0xe8, 0x02, 0x02, 0x66, 0x00, 0x01, 0x01, 0x00, 0x01, 0x00]
    );
    assert!(
        encode_update_features_request(&mut BytesMut::new(), 3, 1000, &updates, false).is_err(),
        "UpdateFeatures v3+ is not spoken"
    );

    let resp = UpdateFeaturesResponse::new(
        0,
        None,
        vec![UpdatableFeatureResult {
            name: "f".into(),
            error_code: 0,
            error_message: None,
        }],
    );
    // v2 omits Results: throttle 0, error 0, null message, tagged.
    const RESP_V2: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    buf.clear();
    encode_update_features_response(&mut buf, 2, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V2);
    let mut cur = &buf[..];
    let got = decode_update_features_response(&mut cur, 2).unwrap();
    assert_eq!(got.error_code, 0);
    assert!(got.results.is_empty(), "UpdateFeatures v2 omits Results");
    assert!(
        !cur.has_remaining(),
        "UpdateFeatures v2 response must be leftover-empty"
    );
    let mut v1r = BytesMut::new();
    encode_update_features_response(&mut v1r, 1, &resp).unwrap();
    assert_ne!(
        &buf[..],
        &v1r[..],
        "UpdateFeatures v2 response must omit Results"
    );
    let mut cur = &v1r[..];
    assert_eq!(decode_update_features_response(&mut cur, 1).unwrap(), resp);
    assert!(
        encode_update_features_response(&mut BytesMut::new(), 3, &resp).is_err(),
        "UpdateFeatures v3+ is not spoken"
    );
}

#[test]
fn update_features_create_with_errors_is_leftover_empty() {
    let names = ["metadata.version", "group.version"];
    let top_level = UpdateFeaturesResponse::error(crate::error::NOT_CONTROLLER);
    assert_eq!(
        top_level,
        UpdateFeaturesResponse::create_with_errors(crate::error::NOT_CONTROLLER, names,)
    );
    assert_eq!(top_level.error_code(), crate::error::NOT_CONTROLLER);
    assert!(top_level.error_message().is_none());
    assert!(top_level.results().is_empty());
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        encode_update_features_response(&mut buf, version, &top_level).unwrap();
        let mut cur = buf.as_ref();
        assert_eq!(
            decode_update_features_response(&mut cur, version).unwrap(),
            top_level
        );
        assert!(
            !cur.has_remaining(),
            "UpdateFeatures v{version} getErrorResponse leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }

    let none = UpdateFeaturesResponse::create_with_errors(crate::error::NONE, names);
    assert_eq!(none.error_code(), crate::error::NONE);
    assert!(none.error_message().is_none());
    assert_eq!(
        none.results(),
        [
            UpdatableFeatureResult::error("metadata.version", crate::error::NONE),
            UpdatableFeatureResult::error("group.version", crate::error::NONE),
        ]
    );
    let first = none.results().first().expect("first feature");
    assert_eq!(first.name(), "metadata.version");
    assert_eq!(first.error_code(), crate::error::NONE);
    assert!(first.error_message().is_none());
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_update_features_response(&mut buf, version, &none).unwrap();
        let mut cur = buf.as_ref();
        assert_eq!(
            decode_update_features_response(&mut cur, version).unwrap(),
            none
        );
        assert!(
            !cur.has_remaining(),
            "UpdateFeatures v{version} createWithErrors NONE leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
    let mut v2 = BytesMut::new();
    encode_update_features_response(&mut v2, 2, &none).unwrap();
    let mut cur = v2.as_ref();
    let got = decode_update_features_response(&mut cur, 2).unwrap();
    assert_eq!(got.error_code(), crate::error::NONE);
    assert!(
        got.results().is_empty(),
        "UpdateFeatures v2 omits Results on the wire"
    );
    assert!(
        !cur.has_remaining(),
        "UpdateFeatures v2 createWithErrors NONE leftover-empty; leftover {} bytes",
        cur.remaining()
    );

    let empty_none = UpdateFeaturesResponse::error(crate::error::NONE);
    assert_eq!(
        empty_none,
        UpdateFeaturesResponse::create_with_errors(
            crate::error::NONE,
            std::iter::empty::<String>(),
        )
    );
    assert!(empty_none.results().is_empty());
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        encode_update_features_response(&mut buf, version, &empty_none).unwrap();
        let mut cur = buf.as_ref();
        assert_eq!(
            decode_update_features_response(&mut cur, version).unwrap(),
            empty_none
        );
        assert!(
            !cur.has_remaining(),
            "UpdateFeatures v{version} empty createWithErrors leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
}

#[test]
fn update_features_request_get_feature_matches_java() {
    // Java UpdateFeaturesRequest.getFeature: first matching Feature
    // name (find). Missing is NPE. v0 rewrites UpgradeType from
    // AllowDowngrade. v1+ is UpgradeType.fromCode (unknown → 0).
    // featureUpdates maps each name through getFeature, so duplicate
    // names all become the first match. Encode still writes
    // FeatureUpdates as-is.
    assert!(UpdateFeaturesRequest::feature_updates(0, &[]).is_empty());
    assert!(UpdateFeaturesRequest::feature_updates(1, &[]).is_empty());
    let missing = UpdateFeaturesRequest::get_feature(0, &[], "f").unwrap_err();
    assert!(
        matches!(missing, Error::Protocol(_)),
        "missing Feature is Java NPE, got {missing}"
    );
    assert!(
        missing.to_string().contains("null FeatureUpdateKey for f"),
        "got {missing}"
    );

    let mismatch = FeatureUpdateKey {
        name: "f".into(),
        max_version_level: 1,
        allow_downgrade: true,
        upgrade_type: UPGRADE_TYPE_UPGRADE,
    };
    let v0 = UpdateFeaturesRequest::get_feature(0, std::slice::from_ref(&mismatch), "f").unwrap();
    assert_eq!(v0.name, "f");
    assert_eq!(v0.max_version_level, 1);
    assert!(v0.allow_downgrade);
    assert_eq!(v0.upgrade_type, UPGRADE_TYPE_SAFE_DOWNGRADE);
    let v1 = UpdateFeaturesRequest::get_feature(1, std::slice::from_ref(&mismatch), "f").unwrap();
    assert!(!v1.allow_downgrade);
    assert_eq!(v1.upgrade_type, UPGRADE_TYPE_UPGRADE);
    let v2 = UpdateFeaturesRequest::get_feature(2, std::slice::from_ref(&mismatch), "f").unwrap();
    assert_eq!(v2, v1);

    let unknown = FeatureUpdateKey {
        name: "f".into(),
        max_version_level: 1,
        allow_downgrade: false,
        upgrade_type: 99,
    };
    let v0_unknown =
        UpdateFeaturesRequest::get_feature(0, std::slice::from_ref(&unknown), "f").unwrap();
    assert!(!v0_unknown.allow_downgrade);
    assert_eq!(v0_unknown.upgrade_type, UPGRADE_TYPE_UPGRADE);
    let v1_unknown =
        UpdateFeaturesRequest::get_feature(1, std::slice::from_ref(&unknown), "f").unwrap();
    assert!(v1_unknown.allow_downgrade);
    assert_eq!(v1_unknown.upgrade_type, 0);

    let first = FeatureUpdateKey::new("f", 17, false);
    let later = FeatureUpdateKey {
        name: "f".into(),
        max_version_level: 1,
        allow_downgrade: true,
        upgrade_type: UPGRADE_TYPE_UNSAFE_DOWNGRADE,
    };
    let other = FeatureUpdateKey::new("g", 1, true);
    let dup = vec![first.clone(), later, other.clone()];
    let found = UpdateFeaturesRequest::get_feature(1, &dup, "f").unwrap();
    assert_eq!(found, first);
    let grouped = UpdateFeaturesRequest::feature_updates(1, &dup);
    assert_eq!(grouped, vec![first.clone(), first.clone(), other.clone()]);
    let v0_grouped = UpdateFeaturesRequest::feature_updates(0, &dup);
    assert_eq!(
        v0_grouped,
        vec![
            FeatureUpdateKey::new("f", 17, false),
            FeatureUpdateKey::new("f", 17, false),
            FeatureUpdateKey::new("g", 1, true),
        ]
    );

    let named = vec![FeatureUpdateKey::new("f", 1, false)];
    for version in [0_i16, 1, 2] {
        let got = UpdateFeaturesRequest::get_feature(version, &named, "f").unwrap();
        assert_eq!(got, FeatureUpdateKey::new("f", 1, false));
        let grouped = UpdateFeaturesRequest::feature_updates(version, &named);
        assert_eq!(grouped, named);
        let mut buf = BytesMut::new();
        encode_update_features_request(&mut buf, version, 1000, &named, false).unwrap();
        let mut cur = buf.as_ref();
        let (timeout, decoded, validate) =
            decode_update_features_request(&mut cur, version).unwrap();
        assert_eq!(timeout, 1000);
        assert!(!validate);
        assert_eq!(
            UpdateFeaturesRequest::get_feature(version, &decoded, "f").unwrap(),
            got
        );
        assert!(
            !cur.has_remaining(),
            "UpdateFeatures v{version} getFeature leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
    for version in [0_i16, 1, 2] {
        let grouped = UpdateFeaturesRequest::feature_updates(version, &[]);
        assert!(grouped.is_empty());
        let mut buf = BytesMut::new();
        encode_update_features_request(&mut buf, version, 1000, &[], false).unwrap();
        let mut cur = buf.as_ref();
        let (timeout, decoded, validate) =
            decode_update_features_request(&mut cur, version).unwrap();
        assert_eq!(timeout, 1000);
        assert!(!validate);
        assert!(decoded.is_empty());
        assert!(UpdateFeaturesRequest::feature_updates(version, &decoded).is_empty());
        assert!(
            !cur.has_remaining(),
            "UpdateFeatures v{version} getFeature empty leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
}

#[test]
fn update_features_constructor_matches_java() {
    let err = encode_update_features_request(
        &mut BytesMut::new(),
        1,
        1000,
        &[FeatureUpdateKey::new("f", 0, false)],
        false,
    )
    .unwrap_err();
    assert!(
        matches!(err, Error::Protocol(_)),
        "maxVersionLevel 0 with UPGRADE is Java IllegalArgumentException, got {err}"
    );
    assert!(
        err.to_string().contains(
            "The upgradeType flag should be set to SAFE_DOWNGRADE or UNSAFE_DOWNGRADE when the provided maxVersionLevel:0 is < 1."
        ),
        "got {err}"
    );
    encode_update_features_request(
        &mut BytesMut::new(),
        1,
        1000,
        &[FeatureUpdateKey::new("f", 0, true)],
        false,
    )
    .unwrap();
    let err = encode_update_features_request(
        &mut BytesMut::new(),
        1,
        1000,
        &[FeatureUpdateKey::new("f", -1, false)],
        false,
    )
    .unwrap_err();
    assert!(
        matches!(err, Error::Protocol(_)),
        "negative maxVersionLevel is Java IllegalArgumentException, got {err}"
    );
    assert!(
        err.to_string()
            .contains("Cannot specify a negative version level."),
        "got {err}"
    );
}
