use super::*;
use bytes::Bytes;

#[test]
fn api_versions_rejects_padded_counts_before_allocating_output() {
    let n = 100_000usize;
    for version in [0, 4] {
        let flexible = version >= 3;
        let mut wire = BytesMut::new();
        wire.put_i16(0);
        buf::put_array_len(&mut wire, flexible, Some(n)).unwrap();
        wire.resize(wire.len() + n, 0);
        let mut input = wire.as_ref();
        assert!(decode_api_versions_response(&mut input, version).is_err());
    }
    let mut budget = ApiVersionsDecodeBudget::default();
    let padded = vec![0; n];
    assert!(
        bounded_api_versions_vec::<ApiVersion, _>(&padded.as_slice(), n, 6, &mut budget).is_err()
    );
    assert_eq!(budget.charged, 0);
}
#[test]
fn api_versions_feature_arrays_and_metadata_budget_are_bounded() {
    let n = 100_000usize;
    let mut padded = BytesMut::new();
    buf::put_array_len(&mut padded, true, Some(n)).unwrap();
    padded.resize(padded.len() + n, 0);
    let mut budget = ApiVersionsDecodeBudget::default();
    assert!(decode_supported_feature_keys(&mut padded.as_ref(), &mut budget).is_err());
    assert_eq!(budget.charged, 0);
    assert!(decode_finalized_feature_keys(&mut padded.as_ref(), &mut budget).is_err());
    assert_eq!(budget.charged, 0);
    let valid = &[0u8; 6][..];
    let mut near_limit = ApiVersionsDecodeBudget {
        charged: API_VERSIONS_METADATA_BUDGET - 1,
        limit: API_VERSIONS_METADATA_BUDGET,
    };
    assert!(
        bounded_api_versions_vec::<SupportedFeatureKey, _>(&valid, 1, 6, &mut near_limit).is_err()
    );
    let mut budget = ApiVersionsDecodeBudget::default();
    let out = bounded_api_versions_vec::<ApiVersion, _>(&valid, 1, 6, &mut budget).unwrap();
    assert_eq!(
        out.capacity(),
        0,
        "declared count must not eagerly allocate"
    );
}
#[test]
fn api_versions_low_level_metadata_limit_is_explicit() {
    let response = ApiVersionsResponse {
        api_keys: vec![ApiVersion {
            api_key: 18,
            min_version: 0,
            max_version: 4,
        }],
        ..ApiVersionsResponse::default()
    };
    let mut wire = BytesMut::new();
    encode_api_versions_response(&mut wire, 4, &response).unwrap();
    let item_bytes = std::mem::size_of::<ApiVersion>();
    let mut too_small = wire.as_ref();
    assert!(
        decode_api_versions_response_with_metadata_limit(&mut too_small, 4, item_bytes - 1)
            .is_err()
    );
    let mut exact = wire.as_ref();
    assert_eq!(
        decode_api_versions_response_with_metadata_limit(&mut exact, 4, item_bytes).unwrap(),
        response
    );
    assert!(!exact.has_remaining());
}
#[test]
fn api_versions_metadata_budget_is_shared_across_tagged_arrays() {
    let response = ApiVersionsResponse {
        supported_features: vec![SupportedFeatureKey {
            name: "a".to_string(),
            min_version: 1,
            max_version: 2,
        }],
        finalized_features: vec![FinalizedFeatureKey {
            name: "b".to_string(),
            max_version_level: 2,
            min_version_level: 1,
        }],
        ..ApiVersionsResponse::default()
    };
    let mut wire = BytesMut::new();
    encode_api_versions_response(&mut wire, 4, &response).unwrap();
    let first_only = std::mem::size_of::<SupportedFeatureKey>() + 1;
    let mut limited = wire.as_ref();
    assert!(decode_api_versions_response_with_metadata_limit(&mut limited, 4, first_only).is_err());
    let mut enough = wire.as_ref();
    assert_eq!(
        decode_api_versions_response_with_metadata_limit(&mut enough, 4, 4096).unwrap(),
        response
    );
    assert!(!enough.has_remaining());
}
#[test]
fn api_versions_large_valid_arrays_grow_fallibly_and_preserve_entries() {
    let count = 100_000usize;
    let response = ApiVersionsResponse {
        api_keys: (0..count)
            .map(|index| ApiVersion {
                api_key: i16::try_from(index % 1000).unwrap(),
                min_version: 0,
                max_version: 4,
            })
            .collect(),
        ..ApiVersionsResponse::default()
    };
    for version in [0, 1, 2, 3, 4] {
        let mut encoded = BytesMut::new();
        encode_api_versions_response(&mut encoded, version, &response).unwrap();
        let mut input = encoded.as_ref();
        let decoded = decode_api_versions_response(&mut input, version).unwrap();
        assert_eq!(decoded.api_keys, response.api_keys);
        assert!(!input.has_remaining());
    }
}
#[test]
fn api_versions_streams_unknown_tags_and_segmented_feature_fields() {
    let mut supported = BytesMut::new();
    buf::put_array_len(&mut supported, true, Some(1)).unwrap();
    buf::put_compact_string(&mut supported, Some("feature-α")).unwrap();
    supported.put_i16(1);
    supported.put_i16(7);
    buf::put_empty_tagged_fields(&mut supported);
    let mut finalized = BytesMut::new();
    buf::put_array_len(&mut finalized, true, Some(1)).unwrap();
    buf::put_compact_string(&mut finalized, Some("ready")).unwrap();
    finalized.put_i16(5);
    finalized.put_i16(2);
    buf::put_empty_tagged_fields(&mut finalized);
    let mut body = BytesMut::new();
    body.put_i16(0);
    buf::put_array_len(&mut body, true, Some(0)).unwrap();
    body.put_i32(0);
    buf::put_unsigned_varint(&mut body, 3);
    put_api_versions_tag(&mut body, 0, supported.len()).unwrap();
    body.extend_from_slice(&supported);
    put_api_versions_tag(&mut body, 2, finalized.len()).unwrap();
    body.extend_from_slice(&finalized);
    put_api_versions_tag(&mut body, 99, 1024).unwrap();
    body.resize(body.len() + 1024, 0x5a);
    let split = 16; // split inside the first tagged feature name
    let mut segmented =
        Bytes::copy_from_slice(&body[..split]).chain(Bytes::copy_from_slice(&body[split..]));
    let decoded = decode_api_versions_response(&mut segmented, 4).unwrap();
    assert_eq!(decoded.supported_features.len(), 1);
    assert_eq!(decoded.supported_features[0].name, "feature-α");
    assert_eq!(decoded.finalized_features.len(), 1);
    assert_eq!(decoded.finalized_features[0].name, "ready");
    assert!(!segmented.has_remaining());
}
#[test]
fn api_versions_v3_roundtrip() {
    let resp = ApiVersionsResponse {
        error_code: 0,
        api_keys: vec![
            ApiVersion {
                api_key: 0,
                min_version: 3,
                max_version: 9,
            },
            ApiVersion {
                api_key: 3,
                min_version: 0,
                max_version: 12,
            },
            ApiVersion {
                api_key: 18,
                min_version: 0,
                max_version: 4,
            },
        ],
        throttle_time_ms: 0,
        ..Default::default()
    };
    let mut buf = BytesMut::new();
    encode_api_versions_response(&mut buf, 3, &resp).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_api_versions_response(&mut cur, 3).unwrap();
    assert_eq!(decoded, resp);
    assert!(
        !cur.has_remaining(),
        "ApiVersions v3 empty features must be read in full"
    );
}
#[test]
fn api_versions_v3_empty_features_is_zero_tagged_fields() {
    let resp = ApiVersionsResponse {
        error_code: 0,
        api_keys: Vec::new(),
        throttle_time_ms: 0,
        ..Default::default()
    };
    let mut buf = BytesMut::new();
    encode_api_versions_response(&mut buf, 3, &resp).unwrap();
    assert_eq!(&buf[..], &[0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00]);
    let mut cur = &buf[..];
    assert_eq!(decode_api_versions_response(&mut cur, 3).unwrap(), resp);
    assert!(!cur.has_remaining());
}
#[test]
fn api_versions_v3_features_roundtrip_reads_every_byte() {
    // KIP-482: tag 0 supported (name, min, max), tag 1 epoch INT64,
    // tag 2 finalized (name, max, min). Empty tags omitted.
    const BODY: &[u8] = &[
        0x00, 0x00, 0x02, 0x00, 0x12, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03,
        0x00, 0x17, 0x02, 0x11, 0x6d, 0x65, 0x74, 0x61, 0x64, 0x61, 0x74, 0x61, 0x2e, 0x76, 0x65,
        0x72, 0x73, 0x69, 0x6f, 0x6e, 0x00, 0x01, 0x00, 0x14, 0x00, 0x01, 0x08, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x01, 0x02, 0x17, 0x02, 0x11, 0x6d, 0x65, 0x74, 0x61, 0x64, 0x61,
        0x74, 0x61, 0x2e, 0x76, 0x65, 0x72, 0x73, 0x69, 0x6f, 0x6e, 0x00, 0x14, 0x00, 0x01, 0x00,
    ];
    let resp = ApiVersionsResponse {
        error_code: 0,
        api_keys: vec![ApiVersion {
            api_key: 18,
            min_version: 0,
            max_version: 4,
        }],
        throttle_time_ms: 0,
        supported_features: vec![SupportedFeatureKey {
            name: "metadata.version".into(),
            min_version: 1,
            max_version: 20,
        }],
        finalized_features_epoch: Some(1),
        finalized_features: vec![FinalizedFeatureKey {
            name: "metadata.version".into(),
            max_version_level: 20,
            min_version_level: 1,
        }],
        zk_migration_ready: false,
    };
    let mut buf = BytesMut::new();
    encode_api_versions_response(&mut buf, 3, &resp).unwrap();
    assert_eq!(&buf[..], BODY);
    let mut cur = &buf[..];
    let decoded = decode_api_versions_response(&mut cur, 3).unwrap();
    assert_eq!(decoded, resp);
    assert!(
        !cur.has_remaining(),
        "ApiVersions v3 features must be read in full"
    );
}
#[test]
fn api_versions_response_helpers_match_java() {
    assert_eq!(ApiVersionsResponse::UNKNOWN_FINALIZED_FEATURES_EPOCH, -1);
    assert!(!ApiVersionsResponse::should_client_throttle(1));
    assert!(ApiVersionsResponse::should_client_throttle(2));
    let resp = ApiVersionsResponse {
        api_keys: vec![ApiVersion {
            api_key: 18,
            min_version: 0,
            max_version: 4,
        }],
        zk_migration_ready: true,
        ..Default::default()
    };
    assert_eq!(resp.api_version(18).map(|v| v.max_version), Some(4));
    assert!(resp.api_version(1).is_none());
    assert!(resp.zk_migration_ready());
    let produce = ApiVersion {
        api_key: 0,
        min_version: 0,
        max_version: 12,
    };
    assert_eq!(produce.api_key(), 0);
    assert_eq!(produce.min_version(), 0);
    assert_eq!(produce.max_version(), 12);
    let overlap = ApiVersion {
        api_key: 0,
        min_version: 3,
        max_version: 9,
    };
    let got = ApiVersionsResponse::intersect(Some(&produce), Some(&overlap))
        .expect("same api key")
        .expect("overlap");
    assert_eq!(got.api_key(), 0);
    assert_eq!(got.min_version(), 3);
    assert_eq!(got.max_version(), 9);
    let disjoint = ApiVersion {
        api_key: 0,
        min_version: 13,
        max_version: 15,
    };
    assert_eq!(
        ApiVersionsResponse::intersect(Some(&produce), Some(&disjoint)).expect("same api key"),
        None
    );
    assert_eq!(
        ApiVersionsResponse::intersect(None, Some(&produce)).expect("null"),
        None
    );
    assert_eq!(
        ApiVersionsResponse::intersect(Some(&produce), None).expect("null"),
        None
    );
    assert_eq!(
        ApiVersionsResponse::intersect(None, None).expect("null"),
        None
    );
    let fetch = ApiVersion {
        api_key: 1,
        min_version: 0,
        max_version: 17,
    };
    let err = ApiVersionsResponse::intersect(Some(&produce), Some(&fetch)).unwrap_err();
    assert!(err
        .to_string()
        .contains("thisVersion.apiKey: 0 must be equal to other.apiKey: 1"));
    let supported = SupportedFeatureKey {
        name: "metadata.version".into(),
        min_version: 1,
        max_version: 20,
    };
    assert_eq!(supported.name(), "metadata.version");
    assert_eq!(supported.min_version(), 1);
    assert_eq!(supported.max_version(), 20);
    let finalized = FinalizedFeatureKey {
        name: "metadata.version".into(),
        max_version_level: 20,
        min_version_level: 1,
    };
    assert_eq!(finalized.name(), "metadata.version");
    assert_eq!(finalized.max_version_level(), 20);
    assert_eq!(finalized.min_version_level(), 1);
}
#[test]
fn api_versions_response_error_counts_matches_java() {
    // Java ApiVersionsResponse.errorCounts:
    // errorCounts(Errors.forCode(this.data.errorCode())), including NONE
    // (AbstractResponse.errorCounts is Collections.singletonMap). Java
    // ApiVersionsResponse has no error() helper. Api keys and features are not
    // counted.
    let none = ApiVersionsResponse {
        error_code: 0,
        api_keys: vec![ApiVersion {
            api_key: 18,
            min_version: 0,
            max_version: 4,
        }],
        throttle_time_ms: 0,
        supported_features: vec![SupportedFeatureKey {
            name: "metadata.version".into(),
            min_version: 1,
            max_version: 20,
        }],
        finalized_features_epoch: Some(1),
        finalized_features: vec![FinalizedFeatureKey {
            name: "metadata.version".into(),
            max_version_level: 20,
            min_version_level: 1,
        }],
        zk_migration_ready: false,
    };
    assert_eq!(
        none.error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    let full = ApiVersionsResponse {
        error_code: crate::error::INVALID_REQUEST,
        api_keys: vec![ApiVersion {
            api_key: 18,
            min_version: 0,
            max_version: 4,
        }],
        throttle_time_ms: 0,
        supported_features: vec![SupportedFeatureKey {
            name: "metadata.version".into(),
            min_version: 1,
            max_version: 20,
        }],
        finalized_features_epoch: Some(1),
        finalized_features: vec![FinalizedFeatureKey {
            name: "metadata.version".into(),
            max_version_level: 20,
            min_version_level: 1,
        }],
        zk_migration_ready: false,
    };
    assert_eq!(
        full.error_counts(),
        HashMap::from([(crate::error::INVALID_REQUEST, 1)])
    );
    for version in 0..=4_i16 {
        let mut resp = BytesMut::new();
        encode_api_versions_response(&mut resp, version, &full).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_api_versions_response(&mut cur, version).unwrap();
        assert_eq!(
            decoded.error_counts(),
            HashMap::from([(crate::error::INVALID_REQUEST, 1)]),
            "ApiVersions v{version} errorCounts must count the decoded code"
        );
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
#[test]
fn api_versions_request_is_valid_matches_java() {
    assert!(ApiVersionsRequest::is_valid(2, "", ""));
    assert!(ApiVersionsRequest::is_valid(2, "-invalid", "x."));
    assert!(ApiVersionsRequest::is_valid(
        3,
        crate::CLIENT_NAME,
        crate::CLIENT_VERSION
    ));
    assert!(ApiVersionsRequest::is_valid(4, "a", "1"));
    assert!(ApiVersionsRequest::is_valid(3, "a-b.c", "0.1.0"));
    assert!(!ApiVersionsRequest::is_valid(3, "", "0.1.0"));
    assert!(!ApiVersionsRequest::is_valid(3, "partitionline", ""));
    assert!(!ApiVersionsRequest::is_valid(3, "-x", "0.1.0"));
    assert!(!ApiVersionsRequest::is_valid(3, "x-", "0.1.0"));
    assert!(!ApiVersionsRequest::is_valid(3, ".x", "0.1.0"));
    assert!(!ApiVersionsRequest::is_valid(3, "x.", "0.1.0"));
    assert!(!ApiVersionsRequest::is_valid(3, "x_y", "0.1.0"));
}
#[test]
fn api_versions_request_error_response_matches_java() {
    // Java ApiVersionsRequest.getErrorResponse: UNSUPPORTED_VERSION fills ApiKeys
    // with toApiVersion(API_VERSIONS). Any other error leaves ApiKeys empty.
    // Throttle is the JSON default (0).
    let none = ApiVersionsRequest::error_response(0);
    assert_eq!(none.error_code, 0);
    assert!(none.api_keys.is_empty());
    assert_eq!(none.throttle_time_ms, 0);
    assert!(none.supported_features.is_empty());
    assert!(none.finalized_features.is_empty());
    assert!(none.finalized_features_epoch.is_none());
    assert!(!none.zk_migration_ready);

    let other = ApiVersionsRequest::error_response(crate::error::INVALID_REQUEST);
    assert_eq!(other.error_code, crate::error::INVALID_REQUEST);
    assert!(other.api_keys.is_empty());

    let unsupported = ApiVersionsRequest::error_response(crate::error::UNSUPPORTED_VERSION);
    assert_eq!(unsupported.error_code, crate::error::UNSUPPORTED_VERSION);
    assert_eq!(
        unsupported.api_keys,
        [ApiVersion {
            api_key: API_VERSIONS,
            min_version: 0,
            max_version: 4,
        }]
    );
    assert_eq!(
        unsupported.api_version(API_VERSIONS).map(|v| v.max_version),
        Some(4)
    );

    for version in [0_i16, 1, 3, 4] {
        let mut buf = BytesMut::new();
        encode_api_versions_response(&mut buf, version, &unsupported).unwrap();
        let mut cur = buf.as_ref();
        let decoded = decode_api_versions_response(&mut cur, version).unwrap();
        assert_eq!(decoded.error_code, crate::error::UNSUPPORTED_VERSION);
        assert_eq!(decoded.api_keys, unsupported.api_keys);
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    for version in [0_i16, 1, 3, 4] {
        let mut buf = BytesMut::new();
        encode_api_versions_response(&mut buf, version, &none).unwrap();
        let mut cur = buf.as_ref();
        let decoded = decode_api_versions_response(&mut cur, version).unwrap();
        assert_eq!(decoded.error_code, 0);
        assert!(decoded.api_keys.is_empty());
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
#[test]
fn api_versions_create_finalized_feature_keys_matches_java() {
    // Java createFinalizedFeatureKeys: HashMap.put last-wins, then skip
    // versionLevel 0. Surviving names copy the same level onto min and max.
    let empty =
        ApiVersionsResponse::create_finalized_feature_keys(std::iter::empty::<(&str, i16)>());
    assert!(empty.is_empty());
    assert!(ApiVersionsResponse::create_finalized_feature_keys([("f", 0)]).is_empty());

    let skipped = ApiVersionsResponse::create_finalized_feature_keys([("f", 5), ("f", 0)]);
    assert!(skipped.is_empty(), "last-wins then skip");

    let kept = ApiVersionsResponse::create_finalized_feature_keys([("f", 0), ("f", 5)]);
    assert_eq!(
        kept,
        [FinalizedFeatureKey {
            name: "f".into(),
            max_version_level: 5,
            min_version_level: 5,
        }]
    );

    let keys = ApiVersionsResponse::create_finalized_feature_keys([
        ("b", 2),
        ("a", 0),
        ("c", 3),
        ("b", 7),
    ]);
    assert_eq!(
        keys,
        [
            FinalizedFeatureKey {
                name: "b".into(),
                max_version_level: 7,
                min_version_level: 7,
            },
            FinalizedFeatureKey {
                name: "c".into(),
                max_version_level: 3,
                min_version_level: 3,
            },
        ],
        "first-seen order; skip 0"
    );

    for version in [3_i16, 4] {
        let resp = ApiVersionsResponse {
            finalized_features: keys.clone(),
            ..Default::default()
        };
        let mut buf = BytesMut::new();
        encode_api_versions_response(&mut buf, version, &resp).unwrap();
        let mut cur = buf.as_ref();
        let decoded = decode_api_versions_response(&mut cur, version).unwrap();
        assert_eq!(decoded.finalized_features, keys);
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    for version in [3_i16, 4] {
        let resp = ApiVersionsResponse {
            finalized_features: empty.clone(),
            ..Default::default()
        };
        let mut buf = BytesMut::new();
        encode_api_versions_response(&mut buf, version, &resp).unwrap();
        let mut cur = buf.as_ref();
        let decoded = decode_api_versions_response(&mut cur, version).unwrap();
        assert!(decoded.finalized_features.is_empty());
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
#[test]
fn api_versions_maybe_filter_supported_feature_keys_matches_java() {
    // Java maybeFilterSupportedFeatureKeys: alterFeatureLevel0 omits minVersion 0
    // (KAFKA-17492). Names are not uniqued.
    let kraft = SupportedFeatureKey {
        name: "kraft.version".into(),
        min_version: 0,
        max_version: 1,
    };
    let meta = SupportedFeatureKey {
        name: "metadata.version".into(),
        min_version: 1,
        max_version: 20,
    };
    assert!(ApiVersionsResponse::maybe_filter_supported_feature_keys(&[], true).is_empty());
    assert!(ApiVersionsResponse::maybe_filter_supported_feature_keys(&[], false).is_empty());

    let filtered = ApiVersionsResponse::maybe_filter_supported_feature_keys(
        &[meta.clone(), kraft.clone()],
        true,
    );
    assert_eq!(filtered.as_slice(), std::slice::from_ref(&meta));

    let kept = ApiVersionsResponse::maybe_filter_supported_feature_keys(
        &[meta.clone(), kraft.clone()],
        false,
    );
    assert_eq!(kept, [meta.clone(), kraft.clone()]);

    let skipped = ApiVersionsResponse::maybe_filter_supported_feature_keys(
        std::slice::from_ref(&kraft),
        true,
    );
    assert!(skipped.is_empty());

    let dup = ApiVersionsResponse::maybe_filter_supported_feature_keys(
        &[meta.clone(), meta.clone()],
        true,
    );
    assert_eq!(dup.len(), 2, "names are not uniqued");

    for version in [3_i16, 4] {
        let resp = ApiVersionsResponse {
            supported_features: filtered.clone(),
            ..Default::default()
        };
        let mut buf = BytesMut::new();
        encode_api_versions_response(&mut buf, version, &resp).unwrap();
        let mut cur = buf.as_ref();
        let decoded = decode_api_versions_response(&mut cur, version).unwrap();
        assert_eq!(decoded.supported_features, filtered);
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    for version in [3_i16, 4] {
        let resp = ApiVersionsResponse::default();
        let mut buf = BytesMut::new();
        encode_api_versions_response(&mut buf, version, &resp).unwrap();
        let mut cur = buf.as_ref();
        let decoded = decode_api_versions_response(&mut cur, version).unwrap();
        assert!(decoded.supported_features.is_empty());
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
#[test]
fn api_versions_v3_matches_v4_and_does_not_speak_v5() {
    // v3 and v4 request match. v4 response includes SupportedFeatures with
    // MinVersion 0 (KAFKA-17011); v3 omits them.
    let mut v3 = BytesMut::new();
    encode_api_versions_request(&mut v3, 3, "partitionline", "0.1.0").unwrap();
    let mut v4 = BytesMut::new();
    encode_api_versions_request(&mut v4, 4, "partitionline", "0.1.0").unwrap();
    assert_eq!(v3.as_ref(), v4.as_ref(), "v3 and v4 request bodies match");
    let mut v0 = BytesMut::new();
    encode_api_versions_request(&mut v0, 0, "partitionline", "0.1.0").unwrap();
    assert!(v0.is_empty(), "v0–v2 request is empty");
    encode_api_versions_request(&mut v0, 2, "partitionline", "0.1.0").unwrap();
    assert!(v0.is_empty(), "v2 request is empty");
    let mut empty: &[u8] = &[];
    assert_eq!(
        decode_api_versions_request(&mut empty, 0).unwrap(),
        (String::new(), String::new())
    );
    let mut empty: &[u8] = &[];
    assert_eq!(
        decode_api_versions_request(&mut empty, 2).unwrap(),
        (String::new(), String::new())
    );
    let mut cur = v3.as_ref();
    assert_eq!(
        decode_api_versions_request(&mut cur, 3).unwrap(),
        ("partitionline".into(), "0.1.0".into())
    );
    assert!(!cur.has_remaining(), "v3 request has unread bytes");
    let mut cur = v4.as_ref();
    assert_eq!(
        decode_api_versions_request(&mut cur, 4).unwrap(),
        ("partitionline".into(), "0.1.0".into())
    );
    assert!(!cur.has_remaining(), "v4 request has unread bytes");
    let err =
        encode_api_versions_request(&mut BytesMut::new(), 5, "partitionline", "0.1.0").unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v5 is not spoken, got {err}"
    );
    let mut empty: &[u8] = &[];
    let err = decode_api_versions_request(&mut empty, 5).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v5 decode is not spoken, got {err}"
    );
    assert_eq!(crate::protocol::api_keys::pick_version(0, 3, 0, 4), Some(3));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 4, 0, 4), Some(4));
    assert_eq!(crate::protocol::api_keys::pick_version(5, 5, 0, 4), None);

    let kraft = SupportedFeatureKey {
        name: "kraft.version".into(),
        min_version: 0,
        max_version: 1,
    };
    let meta = SupportedFeatureKey {
        name: "metadata.version".into(),
        min_version: 1,
        max_version: 20,
    };
    let resp = ApiVersionsResponse {
        error_code: 0,
        api_keys: vec![ApiVersion {
            api_key: 18,
            min_version: 0,
            max_version: 4,
        }],
        throttle_time_ms: 0,
        supported_features: vec![meta.clone(), kraft.clone()],
        finalized_features_epoch: None,
        finalized_features: Vec::new(),
        zk_migration_ready: false,
    };
    v3.clear();
    encode_api_versions_response(&mut v3, 3, &resp).unwrap();
    v4.clear();
    encode_api_versions_response(&mut v4, 4, &resp).unwrap();
    assert_ne!(
        v3.as_ref(),
        v4.as_ref(),
        "v3 omits SupportedFeatures with MinVersion 0"
    );
    let mut cur = v3.as_ref();
    let decoded = decode_api_versions_response(&mut cur, 3).unwrap();
    assert_eq!(decoded.supported_features, vec![meta.clone()]);
    assert!(!cur.has_remaining(), "v3 response has unread bytes");
    let mut cur = v4.as_ref();
    let decoded = decode_api_versions_response(&mut cur, 4).unwrap();
    assert_eq!(decoded.supported_features, vec![meta, kraft]);
    assert!(!cur.has_remaining(), "v4 response has unread bytes");
    v3.clear();
    let err = encode_api_versions_response(&mut v3, 5, &resp).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v5 response is not spoken, got {err}"
    );
}
#[test]
fn api_versions_round_trips() {
    for version in [0_i16, 2] {
        let mut buf = BytesMut::new();
        encode_api_versions_request(&mut buf, version, "partitionline", "0.1.0").unwrap();
        assert!(buf.is_empty());
    }
    let mut buf = BytesMut::new();
    encode_api_versions_request(&mut buf, 3, "partitionline", "0.1.0").unwrap();

    let keys = vec![
        ApiVersion {
            api_key: 0,
            min_version: 0,
            max_version: 12,
        },
        ApiVersion {
            api_key: 18,
            min_version: 0,
            max_version: 4,
        },
    ];
    for version in [0_i16, 1, 2] {
        let resp = ApiVersionsResponse {
            error_code: 0,
            api_keys: keys.clone(),
            throttle_time_ms: 5,
            ..Default::default()
        };
        let mut out = BytesMut::new();
        encode_api_versions_response(&mut out, version, &resp).unwrap();
        let mut cur = &out[..];
        let decoded = decode_api_versions_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded.api_keys, keys);
        assert_eq!(decoded.throttle_time_ms, if version >= 1 { 5 } else { 0 });
    }

    let metadata = SupportedFeatureKey {
        name: "metadata.version".into(),
        min_version: 1,
        max_version: 20,
    };
    let kraft = SupportedFeatureKey {
        name: "kraft.version".into(),
        min_version: 0,
        max_version: 1,
    };
    let finalized = FinalizedFeatureKey {
        name: "metadata.version".into(),
        max_version_level: 20,
        min_version_level: 1,
    };
    let resp = ApiVersionsResponse {
        error_code: 0,
        api_keys: keys,
        throttle_time_ms: 0,
        supported_features: vec![metadata.clone(), kraft.clone()],
        finalized_features_epoch: Some(1),
        finalized_features: vec![finalized.clone()],
        zk_migration_ready: true,
    };
    for version in [3_i16, 4] {
        let mut out = BytesMut::new();
        encode_api_versions_response(&mut out, version, &resp).unwrap();
        let mut cur = &out[..];
        let decoded = decode_api_versions_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert!(decoded.zk_migration_ready);
        assert_eq!(decoded.finalized_features_epoch, Some(1));
        assert_eq!(decoded.finalized_features, vec![finalized.clone()]);
        if version >= 4 {
            assert_eq!(
                decoded.supported_features,
                vec![metadata.clone(), kraft.clone()]
            );
        } else {
            assert_eq!(decoded.supported_features, vec![metadata.clone()]);
        }
    }

    let empty = ApiVersionsResponse::default();
    let mut out = BytesMut::new();
    encode_api_versions_response(&mut out, 3, &empty).unwrap();
    assert_eq!(&out[..], &[0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00]);
}
#[test]
fn api_versions_kip511_v0_unsupported_body_parses_when_sent_v4() {
    // Brokers 2.4+ answer an unsupported ApiVersions version with a v0 body
    // (KIP-511).
    let resp = ApiVersionsResponse {
        error_code: crate::error::UNSUPPORTED_VERSION,
        api_keys: vec![ApiVersion {
            api_key: API_VERSIONS,
            min_version: 0,
            max_version: 3,
        }],
        ..Default::default()
    };
    let mut buf = BytesMut::new();
    encode_api_versions_response(&mut buf, 0, &resp).unwrap();
    let decoded = decode_api_versions_handshake(&buf, 4).unwrap();
    assert_eq!(decoded.error_code, crate::error::UNSUPPORTED_VERSION);
    assert_eq!(decoded.api_keys, resp.api_keys);
    assert_eq!(crate::protocol::api_keys::pick_version(0, 3, 0, 4), Some(3));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 0, 4), Some(0));
}
