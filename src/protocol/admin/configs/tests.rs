use super::*;
use crate::protocol::admin::topics::{CreatedTopicConfig, TopicResult};
use std::collections::{BTreeSet, HashMap};

fn sample_describe_configs_results() -> Vec<DescribeConfigsResult> {
    vec![DescribeConfigsResult {
        error_code: 0,
        error_message: None,
        resource_type: RESOURCE_TOPIC,
        name: "t".into(),
        entries: vec![ConfigEntry {
            name: "cleanup.policy".into(),
            value: Some("delete".into()),
            read_only: false,
            source: CONFIG_SOURCE_DEFAULT,
            is_sensitive: false,
            synonyms: Vec::new(),
            config_type: CONFIG_TYPE_STRING,
            documentation: Some("docs".into()),
        }],
    }]
}

fn sample_describe_configs_resources() -> Vec<DescribeConfigsResource> {
    vec![DescribeConfigsResource {
        resource_type: RESOURCE_TOPIC,
        name: "t".into(),
        keys: None,
    }]
}

fn leftover_incremental_alter_configs_error_response(version: i16, empty: bool, cur: &[u8]) {
    let msg = match (version, empty) {
        (0, false) => "IncrementalAlterConfigs v0 Request.getErrorResponse leftover-empty",
        (1, false) => "IncrementalAlterConfigs v1 Request.getErrorResponse leftover-empty",
        (0, true) => "IncrementalAlterConfigs v0 empty Request.getErrorResponse leftover-empty",
        (1, true) => "IncrementalAlterConfigs v1 empty Request.getErrorResponse leftover-empty",
        _ => "IncrementalAlterConfigs Request.getErrorResponse leftover-empty",
    };
    assert!(cur.is_empty(), "{msg}; leftover {} bytes", cur.len());
}

fn leftover_incremental_alter_configs_encode_from_errors_bytes(
    version: i16,
    empty: bool,
    cur: &[u8],
) {
    let msg = match (version, empty, cur.is_empty()) {
        (0, false, true) => {
            "IncrementalAlterConfigs v0 Response.from_errors throttle leftover-empty"
        }
        (1, false, true) => {
            "IncrementalAlterConfigs v1 Response.from_errors throttle leftover-empty"
        }
        (0, true, true) => {
            "IncrementalAlterConfigs v0 Response.from_errors throttle empty leftover-empty"
        }
        (1, true, true) => {
            "IncrementalAlterConfigs v1 Response.from_errors throttle empty leftover-empty"
        }
        _ => "IncrementalAlterConfigs Response.from_errors throttle leftover-empty",
    };
    assert!(cur.is_empty(), "{msg}; leftover {} bytes", cur.len());
}

fn leftover_incremental_alter_configs_encode_from_errors(
    version: i16,
    results: &[(i8, &str, crate::error::ApiError)],
    throttle_time_ms: i32,
) {
    let mut buf = BytesMut::new();
    IncrementalAlterConfigsResponse::encode_from_errors(
        &mut buf,
        version,
        results
            .iter()
            .map(|(resource_type, name, error)| (*resource_type, *name, error.clone())),
        throttle_time_ms,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (decoded, decoded_throttle) =
        decode_incremental_alter_configs_resource_results(&mut cur, version).unwrap();
    assert_eq!(
        decoded,
        IncrementalAlterConfigsResponse::from_errors(
            results.iter().map(|(resource_type, name, error)| (
                *resource_type,
                *name,
                error.clone()
            ))
        )
    );
    assert_eq!(decoded_throttle, throttle_time_ms);
    leftover_incremental_alter_configs_encode_from_errors_bytes(version, results.is_empty(), cur);
}

#[test]
fn describe_configs_response_error_counts_matches_java() {
    assert!(DescribeConfigsResponse::error_counts(&[]).is_empty());
    let counts = DescribeConfigsResponse::error_counts(&[
        DescribeConfigsResult::error(RESOURCE_TOPIC, "ok", 0),
        DescribeConfigsResult::error(
            RESOURCE_TOPIC,
            "missing",
            crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        ),
        DescribeConfigsResult::error(RESOURCE_BROKER, "1", 0),
        DescribeConfigsResult::error(RESOURCE_TOPIC, "bad", crate::error::INVALID_CONFIG),
    ]);
    assert_eq!(
        counts,
        HashMap::from([
            (0, 2),
            (crate::error::UNKNOWN_TOPIC_OR_PARTITION, 1),
            (crate::error::INVALID_CONFIG, 1),
        ])
    );
}

#[test]
fn alter_configs_response_error_counts_matches_java() {
    assert!(AlterConfigsResponse::error_counts(&[]).is_empty());
    let counts = AlterConfigsResponse::error_counts(&[
        AlterConfigsResourceResult::error(RESOURCE_TOPIC, "ok", 0),
        AlterConfigsResourceResult::error(RESOURCE_TOPIC, "bad", crate::error::INVALID_CONFIG),
        AlterConfigsResourceResult::error(RESOURCE_BROKER, "1", 0),
    ]);
    assert_eq!(
        counts,
        HashMap::from([(0, 2), (crate::error::INVALID_CONFIG, 1),])
    );
}

#[test]
fn incremental_alter_configs_response_error_counts_matches_java() {
    assert!(IncrementalAlterConfigsResponse::error_counts(&[]).is_empty());
    let counts = IncrementalAlterConfigsResponse::error_counts(&[
        AlterConfigsResourceResult::error(RESOURCE_TOPIC, "ok", 0),
        AlterConfigsResourceResult::error(
            RESOURCE_TOPIC,
            "denied",
            crate::error::TOPIC_AUTHORIZATION_FAILED,
        ),
        AlterConfigsResourceResult::error(RESOURCE_BROKER, "1", 0),
    ]);
    assert_eq!(
        counts,
        HashMap::from([(0, 2), (crate::error::TOPIC_AUTHORIZATION_FAILED, 1),])
    );
}

#[test]
fn incremental_alter_configs_from_errors_matches_java() {
    // Java IncrementalAlterConfigsResponse(int, Map): forEach
    // ConfigResource + ApiError into AlterConfigsResourceResponse.
    // throttleTimeMs unused.
    let empty = IncrementalAlterConfigsResponse::from_errors(std::iter::empty::<(
        i8,
        &str,
        crate::error::ApiError,
    )>());
    assert!(empty.is_empty());

    let denied = crate::error::ApiError::from_code(
        crate::error::TOPIC_AUTHORIZATION_FAILED,
        Some("no".into()),
    );
    let none = crate::error::ApiError::NONE;
    let invalid = crate::error::ApiError::from_code(crate::error::INVALID_CONFIG, None);
    let results = IncrementalAlterConfigsResponse::from_errors([
        (RESOURCE_TOPIC, "t", denied),
        (RESOURCE_BROKER, "1", none),
        (RESOURCE_TOPIC, "t", invalid),
    ]);
    assert_eq!(
        results,
        vec![
            AlterConfigsResourceResult {
                error_code: crate::error::TOPIC_AUTHORIZATION_FAILED,
                error_message: Some("no".into()),
                resource_type: RESOURCE_TOPIC,
                name: "t".into(),
            },
            AlterConfigsResourceResult {
                error_code: 0,
                error_message: None,
                resource_type: RESOURCE_BROKER,
                name: "1".into(),
            },
            AlterConfigsResourceResult {
                error_code: crate::error::INVALID_CONFIG,
                error_message: None,
                resource_type: RESOURCE_TOPIC,
                name: "t".into(),
            },
        ]
    );
    let via_error = AlterConfigsResourceResult::error(
        RESOURCE_TOPIC,
        "t",
        crate::error::TOPIC_AUTHORIZATION_FAILED,
    );
    assert!(via_error.error_message().is_none());
    assert_ne!(
        results.first().expect("denied"),
        &via_error,
        "from_errors copies ApiError.message; getErrorResponse leaves it null"
    );
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_incremental_alter_configs_resource_results(&mut buf, version, &results).unwrap();
        let mut cur = buf.as_ref();
        let (got, ..) =
            decode_incremental_alter_configs_resource_results(&mut cur, version).unwrap();
        assert_eq!(got, results);
        assert!(
            !cur.has_remaining(),
            "IncrementalAlterConfigs v{version} from_errors leftover-empty; leftover {} bytes",
            cur.remaining()
        );
        buf.clear();
        encode_incremental_alter_configs_resource_results(&mut buf, version, &empty).unwrap();
        let mut cur = buf.as_ref();
        let (got, ..) =
            decode_incremental_alter_configs_resource_results(&mut cur, version).unwrap();
        assert_eq!(got, empty);
        assert!(
            !cur.has_remaining(),
            "IncrementalAlterConfigs v{version} from_errors empty leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
}

#[test]
fn incremental_alter_configs_encode_from_errors_matches_reported_results() {
    let denied = crate::error::ApiError::from_code(
        crate::error::TOPIC_AUTHORIZATION_FAILED,
        Some("no".into()),
    );
    let none = crate::error::ApiError::NONE;
    let invalid = crate::error::ApiError::from_code(crate::error::INVALID_CONFIG, None);
    let rows = [
        (RESOURCE_TOPIC, "orders-topic-name-is-long", denied),
        (RESOURCE_BROKER, "1", none),
        (RESOURCE_TOPIC, "orders-topic-name-is-long", invalid),
    ];
    for version in [0_i16, 1] {
        for throttle in [0_i32, 12] {
            let reported = IncrementalAlterConfigsResponse::from_errors(
                rows.iter()
                    .map(|(resource_type, name, error)| (*resource_type, *name, error.clone())),
            );
            let mut expected = BytesMut::new();
            encode_incremental_alter_configs_resource_results_with_throttle(
                &mut expected,
                version,
                &reported,
                throttle,
            )
            .unwrap();
            let mut got = BytesMut::new();
            IncrementalAlterConfigsResponse::encode_from_errors(
                &mut got,
                version,
                rows.iter()
                    .map(|(resource_type, name, error)| (*resource_type, *name, error.clone())),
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
    assert!(IncrementalAlterConfigsResponse::encode_from_errors(
        &mut BytesMut::new(),
        2,
        rows.iter()
            .map(|(resource_type, name, error)| (*resource_type, *name, error.clone())),
        0,
    )
    .is_err());
}

#[test]
fn incremental_alter_configs_response_encode_from_errors_matches_java() {
    // Java 4.0 IncrementalAlterConfigsResponse(int, Map): Responses
    // from from_errors; ThrottleTimeMs from the argument on every
    // spoken version. Official Java IncrementalAlterConfigsResponse(int,
    // Map). Convenience encode still writes ThrottleTimeMs 0. This
    // crate speaks 0-1. This is not from_errors leftover /
    // from_configs leftover / Request getErrorResponse leftover.
    let denied = crate::error::ApiError::from_code(
        crate::error::TOPIC_AUTHORIZATION_FAILED,
        Some("no".into()),
    );
    let none = crate::error::ApiError::NONE;
    let invalid = crate::error::ApiError::from_code(crate::error::INVALID_CONFIG, None);
    let rows = [
        (RESOURCE_TOPIC, "t", denied),
        (RESOURCE_BROKER, "1", none),
        (RESOURCE_TOPIC, "t", invalid),
    ];
    leftover_incremental_alter_configs_encode_from_errors(0, &rows, 3_600_000);
    leftover_incremental_alter_configs_encode_from_errors(0, &[], 0);
    leftover_incremental_alter_configs_encode_from_errors(1, &rows, 3_600_000);
    leftover_incremental_alter_configs_encode_from_errors(1, &[], 0);

    let grouped = IncrementalAlterConfigsResponse::from_errors(rows.clone());
    let mut encoded = BytesMut::new();
    IncrementalAlterConfigsResponse::encode_from_errors(&mut encoded, 0, rows.clone(), 3_600_000)
        .unwrap();
    let mut with = BytesMut::new();
    encode_incremental_alter_configs_resource_results_with_throttle(
        &mut with, 0, &grouped, 3_600_000,
    )
    .unwrap();
    assert_eq!(
        encoded, with,
        "encode_from_errors is from_errors then with_throttle"
    );
    let mut conv = BytesMut::new();
    encode_incremental_alter_configs_resource_results(&mut conv, 0, &grouped).unwrap();
    assert_ne!(
        encoded, conv,
        "convenience encode still writes ThrottleTimeMs 0"
    );

    let mut none_buf = BytesMut::new();
    IncrementalAlterConfigsResponse::encode_from_errors(
        &mut none_buf,
        1,
        std::iter::empty::<(i8, &str, crate::error::ApiError)>(),
        0,
    )
    .unwrap();
    let mut conv_empty = BytesMut::new();
    encode_incremental_alter_configs_resource_results(&mut conv_empty, 1, &[]).unwrap();
    assert_eq!(
        none_buf, conv_empty,
        "from_errors(empty) plus throttle 0 equals convenience encode"
    );
}

#[test]
fn incremental_alter_configs_from_configs_matches_java() {
    // Java IncrementalAlterConfigsRequest.Builder(resources, configs):
    // iterate resources, Map.get ops (NPE if missing), Resources.add
    // mapKey type+name first stays, AlterableConfigCollection.add
    // mapKey name+op first stays.
    let empty = IncrementalAlterConfigsRequest::from_configs(
        std::iter::empty::<(i8, &str)>(),
        &HashMap::new(),
    )
    .unwrap();
    assert!(empty.is_empty());
    let unused = HashMap::from([(
        (RESOURCE_BROKER, "1".into()),
        vec![AlterConfig::set("k", "v")],
    )]);
    assert!(
        IncrementalAlterConfigsRequest::from_configs(std::iter::empty::<(i8, &str)>(), &unused)
            .unwrap()
            .is_empty(),
        "configs entry not in resources is omitted"
    );
    let missing =
        IncrementalAlterConfigsRequest::from_configs([(RESOURCE_TOPIC, "t")], &HashMap::new())
            .unwrap_err();
    assert!(
        matches!(missing, Error::Protocol(_)),
        "missing configs.get is Java NullPointerException, got {missing}"
    );

    let first_set = AlterConfig::set("retention.ms", "1");
    let later_set = AlterConfig::set("retention.ms", "2");
    let delete = AlterConfig::delete("retention.ms");
    let append = AlterConfig::append("cleanup.policy", "compact");
    let broker = AlterConfig::set("num.network.threads", "8");
    let configs = HashMap::from([
        (
            (RESOURCE_TOPIC, "t".into()),
            vec![first_set.clone(), later_set, delete.clone(), append.clone()],
        ),
        ((RESOURCE_BROKER, "1".into()), vec![broker.clone()]),
        (
            (RESOURCE_TOPIC, "other".into()),
            vec![AlterConfig::set("x", "y")],
        ),
    ]);
    let resources = IncrementalAlterConfigsRequest::from_configs(
        [
            (RESOURCE_TOPIC, "t"),
            (RESOURCE_BROKER, "1"),
            (RESOURCE_TOPIC, "t"),
        ],
        &configs,
    )
    .unwrap();
    assert_eq!(
        resources,
        vec![
            AlterableResource {
                resource_type: RESOURCE_TOPIC,
                name: "t".into(),
                configs: vec![first_set, delete, append],
            },
            AlterableResource {
                resource_type: RESOURCE_BROKER,
                name: "1".into(),
                configs: vec![broker],
            },
        ]
    );
    assert_eq!(
        resources.len(),
        2,
        "duplicate resource and extra map entry omitted"
    );
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_incremental_alter_configs_resources_request(&mut buf, version, &resources, false)
            .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, validate_only) =
            decode_incremental_alter_configs_resources_request(&mut cur, version).unwrap();
        assert_eq!(decoded, resources);
        assert!(!validate_only);
        assert!(
            !cur.has_remaining(),
            "IncrementalAlterConfigs v{version} from_configs leftover-empty; leftover {} bytes",
            cur.remaining()
        );
        buf.clear();
        encode_incremental_alter_configs_resources_request(&mut buf, version, &empty, false)
            .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, validate_only) =
            decode_incremental_alter_configs_resources_request(&mut cur, version).unwrap();
        assert_eq!(decoded, empty);
        assert!(!validate_only);
        assert!(
            !cur.has_remaining(),
            "IncrementalAlterConfigs v{version} from_configs empty leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
}

#[test]
fn alter_configs_from_configs_matches_java() {
    // Java AlterConfigsRequest.Builder(Map, boolean): iterate
    // entrySet, Resources.add mapKey type+name first stays,
    // Configs.add mapKey Name only first stays, ConfigEntry
    // requireNonNull on Value.
    let empty =
        AlterConfigsRequest::from_configs(std::iter::empty::<(i8, &str, Vec<TopicConfig>)>())
            .unwrap();
    assert!(empty.is_empty());
    let null_value = AlterConfigsRequest::from_configs([(
        RESOURCE_TOPIC,
        "t",
        vec![TopicConfig {
            name: "retention.ms".into(),
            value: None,
        }],
    )])
    .unwrap_err();
    assert!(
        matches!(null_value, Error::Protocol(_)),
        "null Value is Java NullPointerException, got {null_value}"
    );
    let null_on_dup_name = AlterConfigsRequest::from_configs([(
        RESOURCE_TOPIC,
        "t",
        vec![
            TopicConfig {
                name: "k".into(),
                value: Some("1".into()),
            },
            TopicConfig {
                name: "k".into(),
                value: None,
            },
        ],
    )])
    .unwrap_err();
    assert!(
        matches!(null_on_dup_name, Error::Protocol(_)),
        "ConfigEntry constructor runs before Configs.add, got {null_on_dup_name}"
    );

    let first = TopicConfig {
        name: "retention.ms".into(),
        value: Some("1".into()),
    };
    let later = TopicConfig {
        name: "retention.ms".into(),
        value: Some("2".into()),
    };
    let cleanup = TopicConfig {
        name: "cleanup.policy".into(),
        value: Some("compact".into()),
    };
    let broker = TopicConfig {
        name: "num.network.threads".into(),
        value: Some("8".into()),
    };
    let resources = AlterConfigsRequest::from_configs([
        (
            RESOURCE_TOPIC,
            "t",
            vec![first.clone(), later, cleanup.clone()],
        ),
        (RESOURCE_BROKER, "1", vec![broker.clone()]),
        (
            RESOURCE_TOPIC,
            "t",
            vec![TopicConfig {
                name: "x".into(),
                value: Some("y".into()),
            }],
        ),
    ])
    .unwrap();
    assert_eq!(
        resources,
        vec![
            AlterConfigsResource {
                resource_type: RESOURCE_TOPIC,
                name: "t".into(),
                configs: vec![first, cleanup],
            },
            AlterConfigsResource {
                resource_type: RESOURCE_BROKER,
                name: "1".into(),
                configs: vec![broker],
            },
        ]
    );
    assert_eq!(
        resources.len(),
        2,
        "duplicate resource omitted; later same Name dropped"
    );
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        encode_alter_configs_resources_request(&mut buf, version, &resources, false).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, validate_only) =
            decode_alter_configs_resources_request(&mut cur, version).unwrap();
        assert_eq!(decoded, resources);
        assert!(!validate_only);
        assert!(
            !cur.has_remaining(),
            "AlterConfigs v{version} from_configs leftover-empty; leftover {} bytes",
            cur.remaining()
        );
        buf.clear();
        encode_alter_configs_resources_request(&mut buf, version, &empty, false).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, validate_only) =
            decode_alter_configs_resources_request(&mut cur, version).unwrap();
        assert_eq!(decoded, empty);
        assert!(!validate_only);
        assert!(
            !cur.has_remaining(),
            "AlterConfigs v{version} from_configs empty leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
}

#[test]
fn incremental_alter_configs_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 IncrementalAlterConfigsResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on spoken v0–v1; first field). Official
    // Java IncrementalAlterConfigsResponse constructor /
    // throttleTimeMs / maybeSetThrottleTimeMs set / read it.
    // IncrementalAlterConfigsRequest.getErrorResponse leaves
    // ThrottleTimeMs at the JSON default (does not set the
    // argument). encode_incremental_alter_configs_resource_results
    // still writes 0. Empty-Responses v0 != v1 (classic vs
    // compact+tagged). This crate speaks 0–1. This is not
    // CreatePartitions ThrottleTimeMs.
    let results: Vec<AlterConfigsResourceResult> = vec![];
    for version in [0, 1] {
        let mut buf = BytesMut::new();
        encode_incremental_alter_configs_resource_results_with_throttle(
            &mut buf, version, &results, 3_600_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) =
            decode_incremental_alter_configs_resource_results(&mut cur, version).unwrap();
        assert_eq!(decoded, results);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "IncrementalAlterConfigs v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with = BytesMut::new();
    encode_incremental_alter_configs_resource_results_with_throttle(
        &mut with, 0, &results, 3_600_000,
    )
    .unwrap();
    let mut zero = BytesMut::new();
    encode_incremental_alter_configs_resource_results_with_throttle(&mut zero, 0, &results, 0)
        .unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_incremental_alter_configs_resource_results(&mut conv, 0, &results).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_incremental_alter_configs_resource_results still writes ThrottleTimeMs 0"
    );

    let mut v1_with = BytesMut::new();
    encode_incremental_alter_configs_resource_results_with_throttle(
        &mut v1_with,
        1,
        &results,
        3_600_000,
    )
    .unwrap();
    assert_ne!(
        &with[..],
        &v1_with[..],
        "v1 adds compact arrays/strings plus tagged fields"
    );
}

#[test]
fn incremental_alter_configs_error_response_matches_named_results() {
    let resources = [
        AlterableResource {
            resource_type: RESOURCE_TOPIC,
            name: "orders-topic-name-is-long".into(),
            configs: vec![AlterConfig::set("cleanup.policy", "compact")],
        },
        AlterableResource {
            resource_type: RESOURCE_BROKER,
            name: "1".into(),
            configs: vec![AlterConfig::delete("log.retention.ms")],
        },
    ];
    for version in [0_i16, 1] {
        let results =
            AlterConfigsResourceResult::error_results(&resources, crate::error::NOT_CONTROLLER);
        let mut expected = BytesMut::new();
        encode_incremental_alter_configs_resource_results(&mut expected, version, &results)
            .unwrap();
        let mut got = BytesMut::new();
        IncrementalAlterConfigsRequest::error_response(
            &mut got,
            version,
            &resources,
            crate::error::NOT_CONTROLLER,
        )
        .unwrap();
        assert_eq!(got.as_ref(), expected.as_ref(), "version {version}");
    }
    let mut empty = BytesMut::new();
    IncrementalAlterConfigsRequest::error_response(&mut empty, 1, &[], 41).unwrap();
    let mut expected_empty = BytesMut::new();
    encode_incremental_alter_configs_resource_results(&mut expected_empty, 1, &[]).unwrap();
    assert_eq!(empty.as_ref(), expected_empty.as_ref());
    assert!(IncrementalAlterConfigsRequest::error_response(
        &mut BytesMut::new(),
        2,
        &resources,
        41
    )
    .is_err());
}

#[test]
fn incremental_alter_configs_request_error_response_matches_java() {
    // Java 4.0 IncrementalAlterConfigsRequest.getErrorResponse copies
    // ResourceName / ResourceType and leaves ThrottleTimeMs at the
    // JSON default (does not set the argument). Official Java
    // IncrementalAlterConfigsRequest.getErrorResponse. Convenience
    // encode still writes ThrottleTimeMs 0. This crate speaks 0–1.
    // This is not from_configs leftover / error_result leftover /
    // from_errors leftover / ThrottleTimeMs leftover.
    let resources = [
        AlterableResource {
            resource_type: RESOURCE_TOPIC,
            name: "a".into(),
            configs: vec![AlterConfig::set("k", "1")],
        },
        AlterableResource {
            resource_type: RESOURCE_TOPIC,
            name: "b".into(),
            configs: vec![AlterConfig::set("k", "2")],
        },
    ];
    let err = AlterConfigsResourceResult::error_results(&resources, crate::error::NOT_COORDINATOR);
    assert_eq!(err.len(), 2);
    assert!(err.iter().all(|r| r.error_message.is_none()));
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        IncrementalAlterConfigsRequest::error_response(
            &mut buf,
            version,
            &resources,
            crate::error::NOT_COORDINATOR,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) =
            decode_incremental_alter_configs_resource_results(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert_eq!(throttle, 0);
        leftover_incremental_alter_configs_error_response(version, false, cur);
    }

    for version in [0_i16, 1] {
        let mut expected = BytesMut::new();
        encode_incremental_alter_configs_resource_results(&mut expected, version, &err).unwrap();
        let mut got = BytesMut::new();
        IncrementalAlterConfigsRequest::error_response(
            &mut got,
            version,
            &resources,
            crate::error::NOT_COORDINATOR,
        )
        .unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "IncrementalAlterConfigs v{version} getErrorResponse must match throttle-0 encode"
        );
        let mut with = BytesMut::new();
        encode_incremental_alter_configs_resource_results_with_throttle(
            &mut with, version, &err, 3_600_000,
        )
        .unwrap();
        assert_ne!(
            &got[..],
            &with[..],
            "getErrorResponse must not write the throttleTimeMs argument"
        );
    }

    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        IncrementalAlterConfigsRequest::error_response(
            &mut buf,
            version,
            &[],
            crate::error::NOT_COORDINATOR,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) =
            decode_incremental_alter_configs_resource_results(&mut cur, version).unwrap();
        assert!(decoded.is_empty());
        assert_eq!(throttle, 0);
        leftover_incremental_alter_configs_error_response(version, true, cur);
    }
}

#[test]
fn incremental_alter_configs_not_controller_is_not_at_byte_four() {
    for version in [0i16, 1] {
        let mut buf = BytesMut::new();
        encode_incremental_alter_configs_response(
            &mut buf,
            version,
            crate::error::NOT_CONTROLLER,
            "t",
        )
        .unwrap();
        let b4 = buf.get(4).copied().unwrap();
        let b5 = buf.get(5).copied().unwrap();
        assert_ne!(
            i16::from_be_bytes([b4, b5]),
            crate::error::NOT_CONTROLLER,
            "throttle + resource-array length must not look like error 41 at v{version}"
        );
        let mut cur = &buf[..];
        assert_eq!(
            decode_incremental_alter_configs_response(&mut cur, version).unwrap(),
            crate::error::NOT_CONTROLLER
        );
        assert!(
            !cur.has_remaining(),
            "IncrementalAlterConfigs v{version} NOT_CONTROLLER must be leftover-empty"
        );
    }
}

#[test]
fn incremental_alter_configs_request_round_trips() {
    let resources = vec![
        AlterableResource {
            resource_type: RESOURCE_TOPIC,
            name: "orders".into(),
            configs: vec![
                AlterConfig::set("cleanup.policy", "compact"),
                AlterConfig::delete("retention.ms"),
            ],
        },
        AlterableResource {
            resource_type: RESOURCE_BROKER,
            name: "1".into(),
            configs: vec![AlterConfig::append("listener.name", "PLAINTEXT")],
        },
    ];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_incremental_alter_configs_resources_request(&mut buf, version, &resources, true)
            .unwrap();
        let mut cur = &buf[..];
        let (decoded, validate_only) =
            decode_incremental_alter_configs_resources_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, resources);
        assert!(validate_only);
    }
}

#[test]
fn incremental_alter_configs_response_round_trips() {
    let results = vec![
        AlterConfigsResourceResult {
            error_code: 0,
            error_message: None,
            resource_type: RESOURCE_TOPIC,
            name: "orders".into(),
        },
        AlterConfigsResourceResult {
            error_code: 3,
            error_message: Some("busy".into()),
            resource_type: RESOURCE_BROKER,
            name: "1".into(),
        },
    ];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_incremental_alter_configs_resource_results_with_throttle(
            &mut buf, version, &results, 12,
        )
        .unwrap();
        let mut cur = &buf[..];
        let (decoded, throttle) =
            decode_incremental_alter_configs_resource_results(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, results);
        assert_eq!(throttle, 12);
    }
}

#[test]
fn incremental_alter_configs_v1_compact_layout_matches_independent_encode() {
    assert!(IncrementalAlterConfigsResponse::should_client_throttle(0));
    assert!(IncrementalAlterConfigsResponse::should_client_throttle(1));
    // Compact 1 resource type=2 name "t", 1 config "k"=SET "v",
    // validateOnly false, empty tagged fields.
    const REQ: &[u8] = &[
        0x02, 0x02, 0x02, 0x74, 0x02, 0x02, 0x6b, 0x00, 0x02, 0x76, 0x00, 0x00, 0x00, 0x00,
    ];
    let configs = [AlterConfig::set("k", "v")];
    let mut buf = BytesMut::new();
    encode_incremental_alter_configs_request(&mut buf, 1, RESOURCE_TOPIC, "t", &configs, false)
        .unwrap();
    assert_eq!(&buf[..], REQ);
    let mut cur = &buf[..];
    let (rt, name, decoded, validate) =
        decode_incremental_alter_configs_request(&mut cur, 1).unwrap();
    assert_eq!(rt, RESOURCE_TOPIC);
    assert_eq!(name, "t");
    assert_eq!(decoded, configs);
    assert!(!validate);
    assert!(
        !cur.has_remaining(),
        "IncrementalAlterConfigs v1 request must consume compact fields and tagged fields"
    );
    let mut v0 = BytesMut::new();
    encode_incremental_alter_configs_request(&mut v0, 0, RESOURCE_TOPIC, "t", &configs, false)
        .unwrap();
    assert_ne!(
        &buf[..],
        &v0[..],
        "IncrementalAlterConfigs v1 must not be classic v0"
    );
    let mut cur = &v0[..];
    let (rt0, name0, decoded0, validate0) =
        decode_incremental_alter_configs_request(&mut cur, 0).unwrap();
    assert_eq!(rt0, RESOURCE_TOPIC);
    assert_eq!(name0, "t");
    assert_eq!(decoded0, configs);
    assert!(!validate0);
    assert!(
        !cur.has_remaining(),
        "IncrementalAlterConfigs v0 request must be leftover-empty"
    );
    assert!(
        encode_incremental_alter_configs_request(
            &mut BytesMut::new(),
            2,
            RESOURCE_TOPIC,
            "t",
            &configs,
            false
        )
        .is_err(),
        "IncrementalAlterConfigs v2+ is not spoken"
    );

    buf.clear();
    encode_incremental_alter_configs_response(&mut buf, 1, 0, "t").unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_incremental_alter_configs_response(&mut cur, 1).unwrap(),
        0
    );
    assert!(
        !cur.has_remaining(),
        "IncrementalAlterConfigs v1 response must be leftover-empty"
    );
    let mut v0r = BytesMut::new();
    encode_incremental_alter_configs_response(&mut v0r, 0, 0, "t").unwrap();
    assert_ne!(
        &buf[..],
        &v0r[..],
        "IncrementalAlterConfigs v1 response must not be classic v0"
    );
}

#[test]
fn incremental_alter_configs_append_subtract_ops_roundtrip() {
    assert_eq!(ALTER_CONFIG_APPEND, 2);
    assert_eq!(ALTER_CONFIG_SUBTRACT, 3);
    const APPEND: &[u8] = &[
        0x02, 0x02, 0x02, 0x74, 0x02, 0x02, 0x6b, 0x02, 0x02, 0x76, 0x00, 0x00, 0x00, 0x00,
    ];
    const SUBTRACT: &[u8] = &[
        0x02, 0x02, 0x02, 0x74, 0x02, 0x02, 0x6b, 0x03, 0x02, 0x76, 0x00, 0x00, 0x00, 0x00,
    ];
    let append = [AlterConfig::append("k", "v")];
    let mut buf = BytesMut::new();
    encode_incremental_alter_configs_request(&mut buf, 1, RESOURCE_TOPIC, "t", &append, false)
        .unwrap();
    assert_eq!(&buf[..], APPEND);
    let mut cur = &buf[..];
    let (_, _, decoded, _) = decode_incremental_alter_configs_request(&mut cur, 1).unwrap();
    assert_eq!(decoded, append);
    assert!(
        !cur.has_remaining(),
        "IncrementalAlterConfigs APPEND request must be leftover-empty"
    );
    let subtract = [AlterConfig::subtract("k", "v")];
    buf.clear();
    encode_incremental_alter_configs_request(&mut buf, 1, RESOURCE_TOPIC, "t", &subtract, false)
        .unwrap();
    assert_eq!(&buf[..], SUBTRACT);
    let mut cur = &buf[..];
    let (_, _, decoded, _) = decode_incremental_alter_configs_request(&mut cur, 1).unwrap();
    assert_eq!(decoded, subtract);
    assert!(
        !cur.has_remaining(),
        "IncrementalAlterConfigs SUBTRACT request must be leftover-empty"
    );
}

#[test]
fn incremental_alter_configs_v1_resources_of_two_matches_independent_encode() {
    const REQ: &[u8] = &[
        0x03, 0x02, 0x02, 0x61, 0x02, 0x02, 0x6b, 0x00, 0x02, 0x31, 0x00, 0x00, 0x02, 0x02, 0x62,
        0x02, 0x02, 0x6b, 0x00, 0x02, 0x32, 0x00, 0x00, 0x00, 0x00,
    ];
    let resources = [
        AlterableResource {
            resource_type: RESOURCE_TOPIC,
            name: "a".into(),
            configs: vec![AlterConfig::set("k", "1")],
        },
        AlterableResource {
            resource_type: RESOURCE_TOPIC,
            name: "b".into(),
            configs: vec![AlterConfig::set("k", "2")],
        },
    ];
    let mut buf = BytesMut::new();
    encode_incremental_alter_configs_resources_request(&mut buf, 1, &resources, false).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut cur = &buf[..];
    let (got, validate) = decode_incremental_alter_configs_resources_request(&mut cur, 1).unwrap();
    assert_eq!(got, resources);
    assert!(!validate);
    assert!(
        !cur.has_remaining(),
        "IncrementalAlterConfigs v1 Resources of 2 must be leftover-empty"
    );

    let mut v0 = BytesMut::new();
    encode_incremental_alter_configs_resources_request(&mut v0, 0, &resources, false).unwrap();
    const V0: &[u8] = &[
        0x00, 0x00, 0x00, 0x02, 0x02, 0x00, 0x01, 0x61, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x6b,
        0x00, 0x00, 0x01, 0x31, 0x02, 0x00, 0x01, 0x62, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x6b,
        0x00, 0x00, 0x01, 0x32, 0x00,
    ];
    assert_eq!(&v0[..], V0);
    let mut cur = &v0[..];
    let (got0, validate0) =
        decode_incremental_alter_configs_resources_request(&mut cur, 0).unwrap();
    assert_eq!(got0, resources);
    assert!(!validate0);
    assert!(
        !cur.has_remaining(),
        "IncrementalAlterConfigs v0 Resources of 2 must be leftover-empty"
    );

    let err_results =
        AlterConfigsResourceResult::error_results(&resources, crate::error::NOT_CONTROLLER);
    assert_eq!(
        err_results,
        vec![
            AlterConfigsResourceResult::error(RESOURCE_TOPIC, "a", crate::error::NOT_CONTROLLER,),
            resources
                .get(1)
                .expect("b resource")
                .error_result(crate::error::NOT_CONTROLLER),
        ]
    );
    let first = err_results.first().expect("error resource");
    assert_eq!(first.error_code(), crate::error::NOT_CONTROLLER);
    assert!(first.error_message().is_none());
    assert_eq!(first.resource_type, RESOURCE_TOPIC);
    assert_eq!(first.name(), "a");
    let broker = AlterableResource {
        resource_type: RESOURCE_BROKER,
        name: "1".into(),
        configs: vec![AlterConfig::set("k", "v")],
    };
    let broker_err = broker.error_result(crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(broker_err.resource_type, RESOURCE_BROKER);
    assert!(broker_err.error_message().is_none());
    let empty = AlterConfigsResourceResult::error_results(&[], crate::error::NOT_CONTROLLER);
    assert!(empty.is_empty());
    buf.clear();
    encode_incremental_alter_configs_resource_results(&mut buf, 1, &err_results).unwrap();
    let mut cur = buf.as_ref();
    let (got, ..) = decode_incremental_alter_configs_resource_results(&mut cur, 1).unwrap();
    assert_eq!(got, err_results);
    assert!(
        !cur.has_remaining(),
        "IncrementalAlterConfigs v1 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_incremental_alter_configs_resource_results(&mut buf, 0, &err_results).unwrap();
    let mut cur = buf.as_ref();
    let (got, ..) = decode_incremental_alter_configs_resource_results(&mut cur, 0).unwrap();
    assert_eq!(got, err_results);
    assert!(
        !cur.has_remaining(),
        "IncrementalAlterConfigs v0 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_incremental_alter_configs_resource_results(
        &mut buf,
        1,
        std::slice::from_ref(&broker_err),
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (got, ..) = decode_incremental_alter_configs_resource_results(&mut cur, 1).unwrap();
    assert_eq!(got, vec![broker_err]);
    assert!(
        !cur.has_remaining(),
        "IncrementalAlterConfigs broker getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_incremental_alter_configs_resource_results(&mut buf, 1, &empty).unwrap();
    let mut cur = buf.as_ref();
    let (got, ..) = decode_incremental_alter_configs_resource_results(&mut cur, 1).unwrap();
    assert_eq!(got, empty);
    assert!(
        !cur.has_remaining(),
        "IncrementalAlterConfigs empty getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}

#[test]
fn describe_configs_request_round_trips() {
    let resources = vec![
        DescribeConfigsResource {
            resource_type: RESOURCE_TOPIC,
            name: "orders".into(),
            keys: Some(vec!["cleanup.policy".into(), "retention.ms".into()]),
        },
        DescribeConfigsResource {
            resource_type: RESOURCE_BROKER,
            name: "1".into(),
            keys: None,
        },
    ];
    for version in [0_i16, 1, 3, 4] {
        let mut buf = BytesMut::new();
        encode_describe_configs_request(&mut buf, version, &resources, true, true).unwrap();
        let mut cur = &buf[..];
        let (decoded, _, _) = decode_describe_configs_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, resources);
    }
}

#[test]
fn describe_configs_response_round_trips() {
    let results = vec![DescribeConfigsResult {
        error_code: 0,
        error_message: Some("ok".into()),
        resource_type: RESOURCE_TOPIC,
        name: "orders".into(),
        entries: vec![ConfigEntry {
            name: "cleanup.policy".into(),
            value: Some("compact".into()),
            read_only: false,
            source: CONFIG_SOURCE_DYNAMIC_TOPIC,
            is_sensitive: false,
            synonyms: vec![ConfigSynonym {
                name: "cleanup.policy".into(),
                value: None,
                source: CONFIG_SOURCE_DEFAULT,
            }],
            config_type: CONFIG_TYPE_STRING,
            documentation: Some("policy".into()),
        }],
    }];
    for version in [0_i16, 1, 3, 4] {
        let mut buf = BytesMut::new();
        encode_describe_configs_response_with_throttle(&mut buf, version, &results, 12).unwrap();
        let mut cur = &buf[..];
        let (decoded, throttle) = decode_describe_configs_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded.len(), 1);
        assert_eq!(throttle, 12);
    }
}

#[test]
fn describe_configs_v1_roundtrip() {
    assert!(!DescribeConfigsResponse::should_client_throttle(1));
    assert!(DescribeConfigsResponse::should_client_throttle(2));
    let resources = vec![DescribeConfigsResource {
        resource_type: RESOURCE_TOPIC,
        name: "orders".into(),
        keys: Some(vec!["cleanup.policy".into()]),
    }];
    let mut buf = BytesMut::new();
    encode_describe_configs_request(&mut buf, 1, &resources, true, false).unwrap();
    let mut cur = &buf[..];
    let (decoded, syn, docs) = decode_describe_configs_request(&mut cur, 1).unwrap();
    assert_eq!(decoded, resources);
    assert!(syn);
    assert!(!docs);
    assert!(
        !cur.has_remaining(),
        "DescribeConfigs v1 request must be leftover-empty"
    );

    let results = vec![DescribeConfigsResult {
        error_code: 0,
        error_message: None,
        resource_type: RESOURCE_TOPIC,
        name: "orders".into(),
        entries: vec![ConfigEntry {
            name: "cleanup.policy".into(),
            value: Some("compact".into()),
            read_only: false,
            source: CONFIG_SOURCE_DYNAMIC_TOPIC,
            is_sensitive: false,
            synonyms: vec![ConfigSynonym {
                name: "cleanup.policy".into(),
                value: Some("delete".into()),
                source: CONFIG_SOURCE_DEFAULT,
            }],
            config_type: CONFIG_TYPE_UNKNOWN,
            documentation: None,
        }],
    }];
    buf.clear();
    encode_describe_configs_response(&mut buf, 1, &results).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_configs_response(&mut cur, 1).unwrap().0,
        results
    );
    assert!(
        !cur.has_remaining(),
        "DescribeConfigs v1 response must be leftover-empty"
    );

    let err_resources = vec![
        DescribeConfigsResource {
            resource_type: RESOURCE_TOPIC,
            name: "orders".into(),
            keys: Some(vec!["cleanup.policy".into()]),
        },
        DescribeConfigsResource {
            resource_type: RESOURCE_BROKER,
            name: "1".into(),
            keys: None,
        },
    ];
    let err_results =
        DescribeConfigsResult::error_results(&err_resources, crate::error::NOT_CONTROLLER);
    assert_eq!(
        err_results,
        vec![
            DescribeConfigsResult::error(RESOURCE_TOPIC, "orders", crate::error::NOT_CONTROLLER,),
            err_resources
                .get(1)
                .expect("broker resource")
                .error_result(crate::error::NOT_CONTROLLER),
        ]
    );
    let first = err_results.first().expect("error resource");
    assert_eq!(first.error_code(), crate::error::NOT_CONTROLLER);
    assert!(first.error_message().is_none());
    assert_eq!(first.resource_type, RESOURCE_TOPIC);
    assert_eq!(first.name(), "orders");
    assert!(first.entries().is_empty());
    assert!(first.config().entries().is_empty());
    let empty =
        DescribeConfigsResult::error_results(&[], crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert!(empty.is_empty());
    buf.clear();
    encode_describe_configs_response(&mut buf, 1, &err_results).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_configs_response(&mut cur, 1).unwrap().0,
        err_results
    );
    assert!(
        !cur.has_remaining(),
        "DescribeConfigs v1 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_describe_configs_response(&mut buf, 4, &err_results).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_configs_response(&mut cur, 4).unwrap().0,
        err_results
    );
    assert!(
        !cur.has_remaining(),
        "DescribeConfigs v4 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_describe_configs_response(&mut buf, 4, &empty).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_describe_configs_response(&mut cur, 4).unwrap().0,
        empty
    );
    assert!(
        !cur.has_remaining(),
        "DescribeConfigs empty getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}

#[test]
fn describe_configs_v0_is_default() {
    let results = vec![DescribeConfigsResult {
        error_code: 0,
        error_message: None,
        resource_type: RESOURCE_BROKER,
        name: "1".into(),
        entries: vec![ConfigEntry {
            name: "log.retention.hours".into(),
            value: Some("168".into()),
            read_only: true,
            source: CONFIG_SOURCE_DEFAULT,
            is_sensitive: false,
            synonyms: vec![],
            config_type: CONFIG_TYPE_UNKNOWN,
            documentation: None,
        }],
    }];
    let mut buf = BytesMut::new();
    encode_describe_configs_response(&mut buf, 0, &results).unwrap();
    let mut cur = &buf[..];
    let (decoded, ..) = decode_describe_configs_response(&mut cur, 0).unwrap();
    assert_eq!(decoded[0].entries[0].source, CONFIG_SOURCE_DEFAULT);
    assert!(decoded[0].entries[0].synonyms.is_empty());
    assert!(
        !cur.has_remaining(),
        "DescribeConfigs v0 response must be leftover-empty"
    );
}

#[test]
fn describe_configs_v2_request_matches_v1() {
    let resources = sample_describe_configs_resources();
    let mut v1 = BytesMut::new();
    encode_describe_configs_request(&mut v1, 1, &resources, false, false).unwrap();
    let mut v2 = BytesMut::new();
    encode_describe_configs_request(&mut v2, 2, &resources, false, false).unwrap();
    assert_eq!(&v1[..], &v2[..], "DescribeConfigs v2 request matches v1");
    let mut cur = &v2[..];
    let (decoded, syn, docs) = decode_describe_configs_request(&mut cur, 2).unwrap();
    assert_eq!(decoded, resources);
    assert!(!syn);
    assert!(!docs);
    assert!(
        !cur.has_remaining(),
        "DescribeConfigs v2 request must be leftover-empty"
    );
}

#[test]
fn describe_configs_v3_adds_include_documentation_and_config_type() {
    let resources = sample_describe_configs_resources();
    let mut v2 = BytesMut::new();
    encode_describe_configs_request(&mut v2, 2, &resources, false, true).unwrap();
    let mut v3 = BytesMut::new();
    encode_describe_configs_request(&mut v3, 3, &resources, false, true).unwrap();
    assert_ne!(
        &v2[..],
        &v3[..],
        "DescribeConfigs v3 request must include IncludeDocumentation"
    );
    let mut cur = &v3[..];
    let (decoded, syn, docs) = decode_describe_configs_request(&mut cur, 3).unwrap();
    assert_eq!(decoded, resources);
    assert!(!syn);
    assert!(docs);
    assert!(
        !cur.has_remaining(),
        "DescribeConfigs v3 request must be leftover-empty"
    );

    let results = sample_describe_configs_results();
    let mut v2r = BytesMut::new();
    encode_describe_configs_response(&mut v2r, 2, &results).unwrap();
    let mut v3r = BytesMut::new();
    encode_describe_configs_response(&mut v3r, 3, &results).unwrap();
    assert_ne!(
        &v2r[..],
        &v3r[..],
        "DescribeConfigs v3 response must include ConfigType and Documentation"
    );
    let mut cur = &v3r[..];
    assert_eq!(
        decode_describe_configs_response(&mut cur, 3).unwrap().0,
        results
    );
    assert!(
        !cur.has_remaining(),
        "DescribeConfigs v3 response must be leftover-empty"
    );
    let mut cur = &v2r[..];
    let (got2, ..) = decode_describe_configs_response(&mut cur, 2).unwrap();
    assert_eq!(got2[0].entries[0].config_type, CONFIG_TYPE_UNKNOWN);
    assert_eq!(got2[0].entries[0].documentation, None);
    assert!(
        !cur.has_remaining(),
        "DescribeConfigs v2 response must be leftover-empty"
    );
}

#[test]
fn describe_configs_v4_compact_layout_matches_independent_encode() {
    // Compact 1 resource type=2 name "t", null keys, IncludeSynonyms
    // false, IncludeDocumentation false, empty tagged fields.
    const REQ: &[u8] = &[0x02, 0x02, 0x02, 0x74, 0x00, 0x00, 0x00, 0x00, 0x00];
    let resources = sample_describe_configs_resources();
    let mut buf = BytesMut::new();
    encode_describe_configs_request(&mut buf, 4, &resources, false, false).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut cur = &buf[..];
    let (decoded, syn, docs) = decode_describe_configs_request(&mut cur, 4).unwrap();
    assert_eq!(decoded, resources);
    assert!(!syn);
    assert!(!docs);
    assert!(
        !cur.has_remaining(),
        "DescribeConfigs v4 request must consume compact fields and tagged fields"
    );
    let mut v3 = BytesMut::new();
    encode_describe_configs_request(&mut v3, 3, &resources, false, false).unwrap();
    assert_ne!(
        &buf[..],
        &v3[..],
        "DescribeConfigs v4 must not be classic v3"
    );
    assert!(
        encode_describe_configs_request(&mut BytesMut::new(), 5, &resources, false, false).is_err(),
        "DescribeConfigs v5+ is not spoken"
    );

    let results = sample_describe_configs_results();
    buf.clear();
    encode_describe_configs_response(&mut buf, 4, &results).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_configs_response(&mut cur, 4).unwrap().0,
        results
    );
    assert!(
        !cur.has_remaining(),
        "DescribeConfigs v4 response must be leftover-empty"
    );
    let mut v3r = BytesMut::new();
    encode_describe_configs_response(&mut v3r, 3, &results).unwrap();
    assert_ne!(
        &buf[..],
        &v3r[..],
        "DescribeConfigs v4 response must not be classic v3"
    );
}

#[test]
fn describe_configs_error_response_matches_named_results() {
    let resources = [
        DescribeConfigsResource {
            resource_type: RESOURCE_TOPIC,
            name: "orders-topic-name-is-long".into(),
            keys: Some(vec!["cleanup.policy".into(), "retention.ms".into()]),
        },
        DescribeConfigsResource {
            resource_type: RESOURCE_BROKER,
            name: "1".into(),
            keys: None,
        },
    ];
    for version in 0..=4 {
        for throttle in [0_i32, 12] {
            let results =
                DescribeConfigsResult::error_results(&resources, crate::error::NOT_CONTROLLER);
            let mut expected = BytesMut::new();
            encode_describe_configs_response_with_throttle(
                &mut expected,
                version,
                &results,
                throttle,
            )
            .unwrap();
            let mut got = BytesMut::new();
            DescribeConfigsRequest::error_response(
                &mut got,
                version,
                &resources,
                crate::error::NOT_CONTROLLER,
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
    DescribeConfigsRequest::error_response(&mut empty, 4, &[], 41, 1).unwrap();
    let mut expected_empty = BytesMut::new();
    encode_describe_configs_response_with_throttle(&mut expected_empty, 4, &[], 1).unwrap();
    assert_eq!(empty.as_ref(), expected_empty.as_ref());
    assert!(
        DescribeConfigsRequest::error_response(&mut BytesMut::new(), 5, &resources, 41, 0).is_err()
    );
}

#[test]
fn describe_configs_throttle_time_ms_matches_java() {
    let resources = [DescribeConfigsResource {
        resource_type: RESOURCE_TOPIC,
        name: "t".into(),
        keys: Some(vec!["cleanup.policy".into()]),
    }];
    let err = DescribeConfigsResult::error_results(&resources, 16);
    assert!(err
        .first()
        .and_then(|r| r.error_message.as_deref())
        .is_none());
    for version in [0_i16, 1, 2, 3, 4] {
        let mut buf = BytesMut::new();
        DescribeConfigsRequest::error_response(&mut buf, version, &resources, 16, 3_600_000)
            .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_describe_configs_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "DescribeConfigs v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with = BytesMut::new();
    encode_describe_configs_response_with_throttle(&mut with, 0, &err, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_describe_configs_response_with_throttle(&mut zero, 0, &err, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_describe_configs_response(&mut conv, 0, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_describe_configs_response still writes ThrottleTimeMs 0"
    );
    let mut v1_with = BytesMut::new();
    encode_describe_configs_response_with_throttle(&mut v1_with, 1, &err, 3_600_000).unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "v0 and v1 both write ThrottleTimeMs (JSON 0+); empty Configs; do not confuse with v1 ConfigSource/Synonyms or v4 flexible"
    );
    let mut v3_with = BytesMut::new();
    encode_describe_configs_response_with_throttle(&mut v3_with, 3, &err, 3_600_000).unwrap();
    assert_eq!(
        &v1_with[..],
        &v3_with[..],
        "v1–v3 error Results match (empty Configs; v3 ConfigType/Documentation are inside Configs)"
    );
    let mut v4_with = BytesMut::new();
    encode_describe_configs_response_with_throttle(&mut v4_with, 4, &err, 3_600_000).unwrap();
    assert_ne!(
        &v3_with[..],
        &v4_with[..],
        "v4 adds compact arrays/strings plus tagged fields"
    );

    for version in [0_i16, 1, 2, 3, 4] {
        let mut expected = BytesMut::new();
        encode_describe_configs_response_with_throttle(&mut expected, version, &err, 3_600_000)
            .unwrap();
        let mut got = BytesMut::new();
        DescribeConfigsRequest::error_response(&mut got, version, &resources, 16, 3_600_000)
            .unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "DescribeConfigs v{version} getErrorResponse must match with_throttle encode"
        );
        let mut cur = got.as_ref();
        let (decoded, throttle) = decode_describe_configs_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert!(decoded.iter().all(|r| r.error_message.is_none()));
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "DescribeConfigs v{version} getErrorResponse leftover-empty"
        );
    }
}

#[test]
fn alter_configs_request_round_trips() {
    let resources = vec![
        AlterConfigsResource {
            resource_type: RESOURCE_TOPIC,
            name: "orders".into(),
            configs: vec![
                TopicConfig {
                    name: "cleanup.policy".into(),
                    value: Some("compact".into()),
                },
                TopicConfig {
                    name: "retention.ms".into(),
                    value: None,
                },
            ],
        },
        AlterConfigsResource {
            resource_type: RESOURCE_BROKER,
            name: "1".into(),
            configs: vec![TopicConfig {
                name: "log.retention.hours".into(),
                value: Some("168".into()),
            }],
        },
    ];
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        encode_alter_configs_resources_request(&mut buf, version, &resources, true).unwrap();
        let mut cur = &buf[..];
        let (decoded, validate_only) =
            decode_alter_configs_resources_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, resources);
        assert!(validate_only);
    }
}

#[test]
fn alter_configs_response_round_trips() {
    let results = vec![
        AlterConfigsResourceResult {
            error_code: 0,
            error_message: None,
            resource_type: RESOURCE_TOPIC,
            name: "orders".into(),
        },
        AlterConfigsResourceResult {
            error_code: 3,
            error_message: Some("busy".into()),
            resource_type: RESOURCE_BROKER,
            name: "1".into(),
        },
    ];
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        encode_alter_configs_resource_results_with_throttle(&mut buf, version, &results, 12)
            .unwrap();
        let mut cur = &buf[..];
        let (decoded, throttle) = decode_alter_configs_resource_results(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, results);
        assert_eq!(throttle, 12);
    }
}

#[test]
fn alter_configs_v1_roundtrip() {
    assert!(!AlterConfigsResponse::should_client_throttle(0));
    assert!(AlterConfigsResponse::should_client_throttle(1));
    let configs = [TopicConfig {
        name: "retention.ms".into(),
        value: Some("1".into()),
    }];
    let mut buf = BytesMut::new();
    encode_alter_configs_request(&mut buf, 1, RESOURCE_TOPIC, "t", &configs, false).unwrap();
    let mut cur = &buf[..];
    let (rt, name, decoded, validate) = decode_alter_configs_request(&mut cur, 1).unwrap();
    assert_eq!(rt, RESOURCE_TOPIC);
    assert_eq!(name, "t");
    assert_eq!(decoded, configs);
    assert!(!validate);
    assert!(
        !cur.has_remaining(),
        "AlterConfigs v1 request must be leftover-empty"
    );
    buf.clear();
    encode_alter_configs_response(&mut buf, 1, 0, "t").unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_alter_configs_response(&mut cur, 1).unwrap(), 0);
    assert!(
        !cur.has_remaining(),
        "AlterConfigs v1 response must be leftover-empty"
    );
}

#[test]
fn alter_configs_v2_compact_layout_matches_independent_encode() {
    // Compact 1 resource type=2 name "t", 1 config "k"="v",
    // validateOnly false, empty tagged fields.
    const REQ: &[u8] = &[
        0x02, 0x02, 0x02, 0x74, 0x02, 0x02, 0x6b, 0x02, 0x76, 0x00, 0x00, 0x00, 0x00,
    ];
    let configs = [TopicConfig {
        name: "k".into(),
        value: Some("v".into()),
    }];
    let mut buf = BytesMut::new();
    encode_alter_configs_request(&mut buf, 2, RESOURCE_TOPIC, "t", &configs, false).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut cur = &buf[..];
    let (rt, name, decoded, validate) = decode_alter_configs_request(&mut cur, 2).unwrap();
    assert_eq!(rt, RESOURCE_TOPIC);
    assert_eq!(name, "t");
    assert_eq!(decoded, configs);
    assert!(!validate);
    assert!(
        !cur.has_remaining(),
        "AlterConfigs v2 request must consume compact fields and tagged fields"
    );
    let mut v1 = BytesMut::new();
    encode_alter_configs_request(&mut v1, 1, RESOURCE_TOPIC, "t", &configs, false).unwrap();
    assert_ne!(&buf[..], &v1[..], "AlterConfigs v2 must not be classic v1");
    assert!(
        encode_alter_configs_request(
            &mut BytesMut::new(),
            3,
            RESOURCE_TOPIC,
            "t",
            &configs,
            false
        )
        .is_err(),
        "AlterConfigs v3+ is not spoken"
    );

    buf.clear();
    encode_alter_configs_response(&mut buf, 2, 0, "t").unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_alter_configs_response(&mut cur, 2).unwrap(), 0);
    assert!(
        !cur.has_remaining(),
        "AlterConfigs v2 response must be leftover-empty"
    );
    let mut v1r = BytesMut::new();
    encode_alter_configs_response(&mut v1r, 1, 0, "t").unwrap();
    assert_ne!(
        &buf[..],
        &v1r[..],
        "AlterConfigs v2 response must not be classic v1"
    );
    let mut v0r = BytesMut::new();
    encode_alter_configs_response(&mut v0r, 0, 0, "t").unwrap();
    assert_eq!(
        &v1r[..],
        &v0r[..],
        "AlterConfigs v0 and v1 both write ThrottleTimeMs (JSON 0+)"
    );
    let mut cur = &v0r[..];
    assert_eq!(decode_alter_configs_response(&mut cur, 0).unwrap(), 0);
    assert!(
        !cur.has_remaining(),
        "AlterConfigs v0 response must be leftover-empty"
    );
}

#[test]
fn alter_configs_v2_resources_of_two_matches_independent_encode() {
    const REQ: &[u8] = &[
        0x03, 0x02, 0x02, 0x61, 0x02, 0x02, 0x6b, 0x02, 0x31, 0x00, 0x00, 0x02, 0x02, 0x62, 0x02,
        0x02, 0x6b, 0x02, 0x32, 0x00, 0x00, 0x00, 0x00,
    ];
    let resources = [
        AlterConfigsResource {
            resource_type: RESOURCE_TOPIC,
            name: "a".into(),
            configs: vec![TopicConfig {
                name: "k".into(),
                value: Some("1".into()),
            }],
        },
        AlterConfigsResource {
            resource_type: RESOURCE_TOPIC,
            name: "b".into(),
            configs: vec![TopicConfig {
                name: "k".into(),
                value: Some("2".into()),
            }],
        },
    ];
    let mut buf = BytesMut::new();
    encode_alter_configs_resources_request(&mut buf, 2, &resources, false).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut cur = &buf[..];
    let (got, validate) = decode_alter_configs_resources_request(&mut cur, 2).unwrap();
    assert_eq!(got, resources);
    assert!(!validate);
    assert!(
        !cur.has_remaining(),
        "AlterConfigs v2 Resources of 2 must be leftover-empty"
    );

    let mut v1 = BytesMut::new();
    encode_alter_configs_resources_request(&mut v1, 1, &resources, false).unwrap();
    const V1: &[u8] = &[
        0x00, 0x00, 0x00, 0x02, 0x02, 0x00, 0x01, 0x61, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x6b,
        0x00, 0x01, 0x31, 0x02, 0x00, 0x01, 0x62, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x6b, 0x00,
        0x01, 0x32, 0x00,
    ];
    assert_eq!(&v1[..], V1);
    let mut cur = &v1[..];
    let (got1, validate1) = decode_alter_configs_resources_request(&mut cur, 1).unwrap();
    assert_eq!(got1, resources);
    assert!(!validate1);
    assert!(
        !cur.has_remaining(),
        "AlterConfigs v1 Resources of 2 must be leftover-empty"
    );

    let err_results = AlterConfigsResource::error_results(&resources, crate::error::NOT_CONTROLLER);
    assert_eq!(
        err_results,
        vec![
            AlterConfigsResourceResult::error(RESOURCE_TOPIC, "a", crate::error::NOT_CONTROLLER,),
            resources
                .get(1)
                .expect("b resource")
                .error_result(crate::error::NOT_CONTROLLER),
        ]
    );
    let first = err_results.first().expect("error resource");
    assert_eq!(first.error_code(), crate::error::NOT_CONTROLLER);
    assert!(first.error_message().is_none());
    assert_eq!(first.resource_type, RESOURCE_TOPIC);
    assert_eq!(first.name(), "a");
    let broker = AlterConfigsResource {
        resource_type: RESOURCE_BROKER,
        name: "1".into(),
        configs: vec![TopicConfig {
            name: "k".into(),
            value: Some("v".into()),
        }],
    };
    let broker_err = broker.error_result(crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(broker_err.resource_type, RESOURCE_BROKER);
    assert!(broker_err.error_message().is_none());
    let empty = AlterConfigsResource::error_results(&[], crate::error::NOT_CONTROLLER);
    assert!(empty.is_empty());
    buf.clear();
    encode_alter_configs_resource_results(&mut buf, 2, &err_results).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_alter_configs_resource_results(&mut cur, 2).unwrap();
    assert_eq!(decoded, err_results);
    assert!(
        !cur.has_remaining(),
        "AlterConfigs v2 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_alter_configs_resource_results(&mut buf, 1, &err_results).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_alter_configs_resource_results(&mut cur, 1).unwrap();
    assert_eq!(decoded, err_results);
    assert!(
        !cur.has_remaining(),
        "AlterConfigs v1 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_alter_configs_resource_results(&mut buf, 0, &err_results).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_alter_configs_resource_results(&mut cur, 0).unwrap();
    assert_eq!(decoded, err_results);
    assert!(
        !cur.has_remaining(),
        "AlterConfigs v0 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_alter_configs_resource_results(&mut buf, 2, std::slice::from_ref(&broker_err)).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_alter_configs_resource_results(&mut cur, 2).unwrap();
    assert_eq!(decoded, vec![broker_err]);
    assert!(
        !cur.has_remaining(),
        "AlterConfigs broker getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_alter_configs_resource_results(&mut buf, 2, &empty).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_alter_configs_resource_results(&mut cur, 2).unwrap();
    assert_eq!(decoded, empty);
    assert!(
        !cur.has_remaining(),
        "AlterConfigs empty getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}

#[test]
fn alter_configs_error_response_matches_named_results() {
    let resources = [
        AlterConfigsResource {
            resource_type: RESOURCE_TOPIC,
            name: "orders-topic-name-is-long".into(),
            configs: vec![TopicConfig {
                name: "cleanup.policy".into(),
                value: Some("compact".into()),
            }],
        },
        AlterConfigsResource {
            resource_type: RESOURCE_BROKER,
            name: "1".into(),
            configs: Vec::new(),
        },
    ];
    for version in 0..=2 {
        for throttle in [0_i32, 12] {
            let results =
                AlterConfigsResource::error_results(&resources, crate::error::NOT_CONTROLLER);
            let mut expected = BytesMut::new();
            encode_alter_configs_resource_results_with_throttle(
                &mut expected,
                version,
                &results,
                throttle,
            )
            .unwrap();
            let mut got = BytesMut::new();
            AlterConfigsRequest::error_response(
                &mut got,
                version,
                &resources,
                crate::error::NOT_CONTROLLER,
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
    AlterConfigsRequest::error_response(&mut empty, 2, &[], 41, 1).unwrap();
    let mut expected_empty = BytesMut::new();
    encode_alter_configs_resource_results_with_throttle(&mut expected_empty, 2, &[], 1).unwrap();
    assert_eq!(empty.as_ref(), expected_empty.as_ref());
    assert!(
        AlterConfigsRequest::error_response(&mut BytesMut::new(), 3, &resources, 41, 0).is_err()
    );
}

#[test]
fn alter_configs_throttle_time_ms_matches_java() {
    let resources = [AlterConfigsResource {
        resource_type: RESOURCE_TOPIC,
        name: "t".into(),
        configs: vec![TopicConfig {
            name: "k".into(),
            value: Some("v".into()),
        }],
    }];
    let err = AlterConfigsResource::error_results(&resources, 16);
    assert!(err
        .first()
        .and_then(|r| r.error_message.as_deref())
        .is_none());
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        AlterConfigsRequest::error_response(&mut buf, version, &resources, 16, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_alter_configs_resource_results(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "AlterConfigs v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with = BytesMut::new();
    encode_alter_configs_resource_results_with_throttle(&mut with, 0, &err, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_alter_configs_resource_results_with_throttle(&mut zero, 0, &err, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_alter_configs_resource_results(&mut conv, 0, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_alter_configs_resource_results still writes ThrottleTimeMs 0"
    );
    let mut v1_with = BytesMut::new();
    encode_alter_configs_resource_results_with_throttle(&mut v1_with, 1, &err, 3_600_000).unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "v0 and v1 both write ThrottleTimeMs (JSON 0+); do not confuse with v2 flexible"
    );
    let mut v2_with = BytesMut::new();
    encode_alter_configs_resource_results_with_throttle(&mut v2_with, 2, &err, 3_600_000).unwrap();
    assert_ne!(
        &v1_with[..],
        &v2_with[..],
        "v2 adds compact arrays/strings plus tagged fields"
    );

    for version in [0_i16, 1, 2] {
        let mut expected = BytesMut::new();
        encode_alter_configs_resource_results_with_throttle(
            &mut expected,
            version,
            &err,
            3_600_000,
        )
        .unwrap();
        let mut got = BytesMut::new();
        AlterConfigsRequest::error_response(&mut got, version, &resources, 16, 3_600_000).unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "AlterConfigs v{version} getErrorResponse must match with_throttle encode"
        );
        let mut cur = got.as_ref();
        let (decoded, throttle) = decode_alter_configs_resource_results(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert!(decoded.iter().all(|r| r.error_message.is_none()));
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "AlterConfigs v{version} getErrorResponse leftover-empty"
        );
    }
}

#[test]
fn config_new_get_matches_java() {
    let entry = ConfigEntry::new("cleanup.policy", Some("compact".into()));
    let config = Config::new([entry.clone()]);
    assert_eq!(config.entries().len(), 1);
    assert_eq!(config.get("cleanup.policy"), Some(&entry));
    assert_eq!(config.get("retention.ms"), None);
    assert_eq!(entry.source, CONFIG_SOURCE_UNKNOWN);
    assert_eq!(entry.source(), ConfigSource::Unknown);
    assert_eq!(entry.config_type, CONFIG_TYPE_UNKNOWN);
    assert_eq!(entry.config_type(), ConfigType::Unknown);
    assert!(!entry.is_default());
    assert_eq!(entry.name(), "cleanup.policy");
    assert_eq!(entry.value(), Some("compact"));
    assert!(!entry.is_sensitive());
    assert!(!entry.is_read_only());
    assert_eq!(
        entry.to_string(),
        "ConfigEntry(name=cleanup.policy, value=compact, source=UNKNOWN, isSensitive=false, isReadOnly=false, synonyms=[], type=UNKNOWN, documentation=null)"
    );
    assert_eq!(
        config.to_string(),
        "Config(entries=[ConfigEntry(name=cleanup.policy, value=compact, source=UNKNOWN, isSensitive=false, isReadOnly=false, synonyms=[], type=UNKNOWN, documentation=null)])"
    );
    assert_eq!(
        ConfigEntry::new("unset", None).to_string(),
        "ConfigEntry(name=unset, value=null, source=UNKNOWN, isSensitive=false, isReadOnly=false, synonyms=[], type=UNKNOWN, documentation=null)"
    );
    let result = DescribeConfigsResult {
        error_code: 0,
        error_message: None,
        resource_type: RESOURCE_TOPIC,
        name: "orders".into(),
        entries: vec![entry.clone()],
    };
    assert_eq!(result.config().get("cleanup.policy"), Some(&entry));
    assert_eq!(result.name(), "orders");
    assert_eq!(result.error_code(), 0);
    assert_eq!(result.entries().len(), 1);
    let mut secret = ConfigEntry::new("ssl.keystore.password", Some("s3cret".into()));
    secret.is_sensitive = true;
    let debug = format!("{secret:?}");
    assert!(
        debug.contains("Redacted"),
        "sensitive ConfigEntry Debug must match Java toString redaction: {debug}"
    );
    assert!(
        !debug.contains("s3cret"),
        "sensitive ConfigEntry Debug must not leak the value: {debug}"
    );
    assert_eq!(secret.value(), Some("s3cret"));
    assert_eq!(
        secret.to_string(),
        "ConfigEntry(name=ssl.keystore.password, value=Redacted, source=UNKNOWN, isSensitive=true, isReadOnly=false, synonyms=[], type=UNKNOWN, documentation=null)"
    );
    assert!(
        !secret.to_string().contains("s3cret"),
        "sensitive ConfigEntry Display must not leak the value"
    );
    let created = CreatedTopicConfig {
        name: "ssl.keystore.password".into(),
        value: Some("s3cret".into()),
        read_only: false,
        config_source: CONFIG_SOURCE_DYNAMIC_TOPIC,
        is_sensitive: true,
    };
    assert_eq!(created.name(), "ssl.keystore.password");
    assert_eq!(created.value(), Some("s3cret"));
    assert!(!created.is_read_only());
    assert_eq!(created.source(), ConfigSource::DynamicTopic);
    assert!(created.is_sensitive());
    assert!(!created.is_default());
    assert_eq!(
        created.to_string(),
        "ConfigEntry(name=ssl.keystore.password, value=Redacted, source=DYNAMIC_TOPIC_CONFIG, isSensitive=true, isReadOnly=false, synonyms=[], type=UNKNOWN, documentation=null)"
    );
    assert!(
        !created.to_string().contains("s3cret"),
        "sensitive CreatedTopicConfig Display must not leak the value"
    );
    let defaulted = CreatedTopicConfig {
        name: "retention.ms".into(),
        value: Some("86400000".into()),
        read_only: false,
        config_source: CONFIG_SOURCE_DEFAULT,
        is_sensitive: false,
    };
    assert!(defaulted.is_default());
    assert_eq!(
        defaulted.to_string(),
        "ConfigEntry(name=retention.ms, value=86400000, source=DEFAULT_CONFIG, isSensitive=false, isReadOnly=false, synonyms=[], type=UNKNOWN, documentation=null)"
    );
    let created_debug = format!("{created:?}");
    assert!(
        created_debug.contains("Redacted"),
        "sensitive CreatedTopicConfig Debug must match Java toString redaction: {created_debug}"
    );
    assert!(
        !created_debug.contains("s3cret"),
        "sensitive CreatedTopicConfig Debug must not leak the value: {created_debug}"
    );
    let topic = TopicResult {
        name: "orders".into(),
        error_code: 0,
        error_message: None,
        topic_id: [0; 16],
        num_partitions: 3,
        replication_factor: 1,
        configs: vec![CreatedTopicConfig {
            name: "cleanup.policy".into(),
            value: Some("compact".into()),
            read_only: false,
            config_source: CONFIG_SOURCE_DYNAMIC_TOPIC,
            is_sensitive: false,
        }],
    };
    assert_eq!(
        topic
            .config()
            .get("cleanup.policy")
            .and_then(ConfigEntry::value),
        Some("compact")
    );
    assert_eq!(
        topic
            .config()
            .get("cleanup.policy")
            .map(ConfigEntry::config_type),
        Some(ConfigType::Unknown),
        "CreateTopics Config type is unknown (Java null)"
    );
}

#[test]
fn list_config_resources_response_throttle_time_ms_matches_java() {
    // Kafka 4.1.0 ListConfigResourcesResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on spoken v0–v1). Kafka 4.0.0 api 74 is
    // ListClientMetricsResourcesResponse.json, same ThrottleTimeMs
    // 0+. Official Java ListConfigResourcesRequest.getErrorResponse
    // / ListConfigResourcesResponse.throttleTimeMs set / read it.
    // Encode writes ListConfigResourcesResponse.throttle_time_ms
    // (JSON default 0; ListConfigResourcesResponse::new fills 0).
    // This crate speaks 0–1. Empty-resource bodies: v0 == v1. This
    // is not DescribeTopicPartitions ThrottleTimeMs.
    let zero =
        ListConfigResourcesResponse::new(crate::error::CLUSTER_AUTHORIZATION_FAILED, Vec::new());
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    for version in [0, 1] {
        let mut buf = BytesMut::new();
        encode_list_config_resources_response(&mut buf, version, &with).unwrap();
        let mut cur = buf.as_ref();
        let got = decode_list_config_resources_response(&mut cur, version).unwrap();
        assert_eq!(got, with);
        assert_eq!(got.throttle_time_ms, 3_600_000);
        assert!(
            cur.is_empty(),
            "ListConfigResources v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with_v0 = BytesMut::new();
    encode_list_config_resources_response(&mut with_v0, 0, &with).unwrap();
    let mut zero_v0 = BytesMut::new();
    encode_list_config_resources_response(&mut zero_v0, 0, &zero).unwrap();
    assert_ne!(
        &with_v0[..],
        &zero_v0[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut with_v1 = BytesMut::new();
    encode_list_config_resources_response(&mut with_v1, 1, &with).unwrap();
    assert_eq!(
        &with_v0[..],
        &with_v1[..],
        "empty-resource ThrottleTimeMs bodies: v0 == v1"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "ListConfigResourcesResponse::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn list_config_resources_response_error_counts_matches_java() {
    // Java 4.1.0 ListConfigResourcesResponse.errorCounts:
    // errorCounts(Errors.forCode(data.errorCode())), including
    // NONE (AbstractResponse.errorCounts is Collections.singletonMap).
    // Official Java ListConfigResourcesResponse.errorCounts (4.1.0;
    // 4.0.0 404 as the current name). Config resources are not
    // counted (no per-resource errorCode). Java error() is ApiError
    // from the top-level code. This crate speaks 0-1 (v0 Kafka 4.0
    // ListClientMetricsResources; v1 Kafka 4.1). This is not
    // GetTelemetrySubscriptions errorCounts / PushTelemetry
    // errorCounts / DescribeConfigs errorCounts.
    let resources = vec![ListedConfigResource::new("r", RESOURCE_CLIENT_METRICS)];
    assert_eq!(
        ListConfigResourcesResponse::new(0, resources.clone()).error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    let full = ListConfigResourcesResponse::new(crate::error::UNSUPPORTED_VERSION, resources);
    assert_eq!(
        full.error_counts(),
        HashMap::from([(crate::error::UNSUPPORTED_VERSION, 1)])
    );
    for version in 0..=1_i16 {
        let mut resp = BytesMut::new();
        encode_list_config_resources_response(&mut resp, version, &full).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_list_config_resources_response(&mut cur, version).unwrap();
        assert_eq!(
            decoded.error_counts(),
            HashMap::from([(crate::error::UNSUPPORTED_VERSION, 1)]),
            "ListConfigResources v{version} errorCounts must count the decoded code"
        );
        assert!(
            cur.is_empty(),
            "ListConfigResources v{version} errorCounts leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
}

#[test]
fn list_config_resources_response_error_matches_java() {
    // Java 4.1.0 ListConfigResourcesResponse.error:
    // new ApiError(Errors.forCode(data.errorCode())). Official Java
    // ListConfigResourcesResponse.error (4.1.0; 4.0.0 404 as the
    // current name). JSON has no ErrorMessage; this crate fills a
    // null message. Official Java's one-arg ApiError(Errors) also
    // sets the English Errors.message string. Unknown codes become
    // UNKNOWN_SERVER_ERROR (Java Errors.forCode). This crate speaks
    // 0-1. This is not errorCounts / DescribeAcls error /
    // DescribeConfigs error.
    assert_eq!(
        ListConfigResourcesResponse::new(0, Vec::new()).error(),
        crate::error::ApiError::NONE,
        "NONE plus null message is ApiError.NONE"
    );
    let resources = vec![ListedConfigResource::new("cfg", RESOURCE_CLIENT_METRICS)];
    let full = ListConfigResourcesResponse::new(crate::error::INVALID_REQUEST, resources);
    assert_eq!(
        full.error(),
        crate::error::ApiError::from_code(crate::error::INVALID_REQUEST, None)
    );
    assert_eq!(
        ListConfigResourcesResponse::new(999, Vec::new())
            .error()
            .error(),
        crate::error::UNKNOWN_SERVER_ERROR,
        "unknown ErrorCode is Java Errors.forCode UNKNOWN_SERVER_ERROR"
    );
    for version in 0..=1_i16 {
        let mut resp = BytesMut::new();
        encode_list_config_resources_response(&mut resp, version, &full).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_list_config_resources_response(&mut cur, version).unwrap();
        assert_eq!(
            decoded.error(),
            crate::error::ApiError::from_code(crate::error::INVALID_REQUEST, None),
            "ListConfigResources v{version} error must wrap the decoded ErrorCode"
        );
        assert!(
            cur.is_empty(),
            "ListConfigResources v{version} error leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
}

#[test]
fn list_config_resources_request_error_response_matches_java() {
    // Java 4.1.0 ListConfigResourcesRequest.getErrorResponse:
    // Errors.forException then setErrorCode / setThrottleTimeMs;
    // ConfigResources stay empty. Official Java
    // ListConfigResourcesRequest.getErrorResponse (4.1.0; 4.0.0 404
    // as the current name). Request ResourceTypes are not copied.
    // Official Java sets throttleTimeMs from the argument;
    // ListConfigResourcesResponse::new fills 0. This crate speaks
    // 0-1. This is not ListConfigResourcesResponse.error /
    // errorCounts / DescribeTopicPartitions getErrorResponse.
    assert_eq!(
        ListConfigResourcesRequest::error_response(0),
        ListConfigResourcesResponse::new(0, Vec::new())
    );
    let err = ListConfigResourcesRequest::error_response(crate::error::INVALID_REQUEST);
    assert_eq!(err.error_code, crate::error::INVALID_REQUEST);
    assert!(err.config_resources.is_empty());
    assert_eq!(
        err.throttle_time_ms, 0,
        "ListConfigResourcesResponse::new still fills ThrottleTimeMs 0"
    );
    for version in 0..=1_i16 {
        let mut resp = BytesMut::new();
        encode_list_config_resources_response(&mut resp, version, &err).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_list_config_resources_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert!(
            cur.is_empty(),
            "ListConfigResources v{version} getErrorResponse leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
    let mut with = err.clone();
    with.throttle_time_ms = 3_600_000;
    let mut with_buf = BytesMut::new();
    encode_list_config_resources_response(&mut with_buf, 0, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_list_config_resources_response(&mut zero_buf, 0, &err).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_list_config_resources_response(&mut conv, 0, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero_buf[..],
        "error_response still fills ThrottleTimeMs 0"
    );
}

#[test]
fn list_config_resources_request_supported_resource_types_matches_java() {
    // Java 4.1.0 ListConfigResourcesRequest.supportedResourceTypes:
    // version() == 0 is CLIENT_METRICS only; otherwise TOPIC, BROKER,
    // BROKER_LOGGER, CLIENT_METRICS, and GROUP. Official Java
    // ListConfigResourcesRequest.supportedResourceTypes (4.1.0;
    // 4.0.0 404 as the current name). UNKNOWN is not included. This
    // crate speaks 0-1. This is not getErrorResponse / Builder.build
    // / DescribeConfigs resource types.
    assert_eq!(
        ListConfigResourcesRequest::supported_resource_types(0),
        BTreeSet::from([RESOURCE_CLIENT_METRICS])
    );
    assert_eq!(
        ListConfigResourcesRequest::supported_resource_types(1),
        BTreeSet::from([
            RESOURCE_TOPIC,
            RESOURCE_BROKER,
            RESOURCE_BROKER_LOGGER,
            RESOURCE_CLIENT_METRICS,
            RESOURCE_GROUP,
        ])
    );
    assert_ne!(
        ListConfigResourcesRequest::supported_resource_types(0),
        ListConfigResourcesRequest::supported_resource_types(1),
        "v0 CLIENT_METRICS-only is not the v1 set"
    );
}

#[test]
fn list_config_resources_request_build_matches_java() {
    // Java 4.1.0 ListConfigResourcesRequest.Builder.build: v0 is
    // UnsupportedVersionException unless HashSet(resourceTypes) is
    // size 1 and contains CLIENT_METRICS. Official Java
    // ListConfigResourcesRequest.Builder.build (4.1.0; 4.0.0 404 as
    // the current name). Encode still omits ResourceTypes on v0.
    // v1 does not check ResourceTypes. This crate speaks 0-1. This
    // is not supportedResourceTypes / getErrorResponse / ListGroups
    // Builder.build.
    ListConfigResourcesRequest::build(0, &[RESOURCE_CLIENT_METRICS]).unwrap();
    ListConfigResourcesRequest::build(0, &[RESOURCE_CLIENT_METRICS, RESOURCE_CLIENT_METRICS])
        .unwrap();
    ListConfigResourcesRequest::build(1, &[]).unwrap();
    ListConfigResourcesRequest::build(1, &[RESOURCE_TOPIC]).unwrap();
    ListConfigResourcesRequest::build(1, &[RESOURCE_CLIENT_METRICS, RESOURCE_TOPIC]).unwrap();
    let empty = ListConfigResourcesRequest::build(0, &[]).unwrap_err();
    assert!(
        matches!(empty, Error::Unsupported(_)),
        "v0 empty ResourceTypes is Java UnsupportedVersionException, got {empty}"
    );
    assert!(
        empty
            .to_string()
            .contains("The v0 ListConfigResources only supports CLIENT_METRICS"),
        "got {empty}"
    );
    let topic = ListConfigResourcesRequest::build(0, &[RESOURCE_TOPIC]).unwrap_err();
    assert!(
        matches!(topic, Error::Unsupported(_)),
        "v0 TOPIC is Java UnsupportedVersionException, got {topic}"
    );
    let both = ListConfigResourcesRequest::build(0, &[RESOURCE_CLIENT_METRICS, RESOURCE_TOPIC])
        .unwrap_err();
    assert!(
        matches!(both, Error::Unsupported(_)),
        "v0 CLIENT_METRICS plus TOPIC is Java UnsupportedVersionException, got {both}"
    );
    encode_list_config_resources_request(&mut BytesMut::new(), 0, &[RESOURCE_TOPIC]).unwrap();
    assert!(
        ListConfigResourcesRequest::build(0, &[RESOURCE_TOPIC]).is_err(),
        "encode omits ResourceTypes on v0; Builder.build rejects a non-CLIENT_METRICS set"
    );

    for version in 0..=1_i16 {
        ListConfigResourcesRequest::build(version, &[RESOURCE_CLIENT_METRICS]).unwrap();
        let mut buf = BytesMut::new();
        encode_list_config_resources_request(&mut buf, version, &[RESOURCE_CLIENT_METRICS])
            .unwrap();
        let mut cur = &buf[..];
        let got = decode_list_config_resources_request(&mut cur, version).unwrap();
        if version == 0 {
            assert!(
                got.is_empty(),
                "v0 omits ResourceTypes even when CLIENT_METRICS"
            );
        } else {
            assert_eq!(got, vec![RESOURCE_CLIENT_METRICS]);
        }
        assert!(
            cur.is_empty(),
            "ListConfigResources v{version} Builder.build leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
}

#[test]
fn list_config_resources_request_round_trips() {
    let types = [RESOURCE_TOPIC, RESOURCE_BROKER];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_list_config_resources_request(&mut buf, version, &types).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_list_config_resources_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        if version >= 1 {
            assert_eq!(decoded, types);
        } else {
            assert!(decoded.is_empty());
        }
    }
}

#[test]
fn list_config_resources_response_round_trips() {
    let response = ListConfigResourcesResponse {
        throttle_time_ms: 12,
        error_code: 0,
        config_resources: vec![
            ListedConfigResource::new("orders", RESOURCE_TOPIC),
            ListedConfigResource::new("1", RESOURCE_BROKER),
        ],
    };
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_list_config_resources_response(&mut buf, version, &response).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_list_config_resources_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded.throttle_time_ms, 12);
        assert_eq!(decoded.config_resources.len(), 2);
        assert_eq!(decoded.config_resources[0].resource_name, "orders");
        if version >= 1 {
            assert_eq!(decoded, response);
        }
    }
}

#[test]
fn list_config_resources_v1_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 74
    // validVersions 0-1, flexibleVersions 0+, listeners broker only.
    // This crate speaks 0–1; this fixture is v1. Not copied from
    // DeleteShareGroupOffsets / AlterShareGroupOffsets / ListGroups
    // (top-level ErrorCode at bytes 4-5, different fields after),
    // DescribeTopicPartitions / ShareGroupDescribe / DescribeGroups
    // (first-topic / first-group ErrorCode at bytes 5-6),
    // DeleteGroups (after GroupId at bytes 7-8),
    // DescribeShareGroupOffsets (first-group after GroupId and
    // Topics at bytes 8-9), or DescribeProducers (first-partition
    // ErrorCode at bytes 12-13).
    const REQ: &[u8] = &[0x02, 0x10, 0x00];
    const RESP_31: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x1f, 0x02, 0x02, 0x72, 0x10, 0x00, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_list_config_resources_request(&mut buf, 1, &[RESOURCE_CLIENT_METRICS]).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = ListConfigResourcesResponse::new(
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        vec![ListedConfigResource::new("r", RESOURCE_CLIENT_METRICS)],
    );
    buf.clear();
    encode_list_config_resources_response(&mut buf, 1, &resp).unwrap();
    assert_eq!(&buf[..], RESP_31);
}

#[test]
fn list_config_resources_v1_roundtrip_is_leftover_empty() {
    let types = vec![RESOURCE_CLIENT_METRICS, RESOURCE_TOPIC];
    let mut buf = BytesMut::new();
    encode_list_config_resources_request(&mut buf, 1, &types).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_list_config_resources_request(&mut cur, 1).unwrap(),
        types
    );
    assert!(
        !cur.has_remaining(),
        "ListConfigResources v1 request must be leftover-empty"
    );

    let resp = ListConfigResourcesResponse::new(
        0,
        vec![
            ListedConfigResource::new("r", RESOURCE_CLIENT_METRICS),
            ListedConfigResource::new("t", RESOURCE_TOPIC),
        ],
    );
    buf.clear();
    encode_list_config_resources_response(&mut buf, 1, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_list_config_resources_response(&mut cur, 1).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "ListConfigResources v1 response must be leftover-empty"
    );
}

#[test]
fn list_config_resources_top_level_error_code_is_at_bytes_4_5() {
    // Official v1 body: throttle INT32, then top-level ErrorCode
    // INT16, then compact ConfigResources. There is no first-
    // resource ErrorCode. Measured independently from Apache
    // ListConfigResourcesResponse.json and a kafka-protocol
    // 0.18.0 broker encode (`features = ["broker"]`) on leftover-
    // empty fixture resource "r" type CLIENT_METRICS (16). Do not
    // assume bytes 4-5 from DeleteShareGroupOffsets /
    // AlterShareGroupOffsets / ListGroups, bytes 5-6 from
    // DescribeTopicPartitions / ShareGroupDescribe /
    // DescribeGroups / ConsumerGroupDescribe, bytes 7-8 from
    // DeleteGroups after GroupId, bytes 8-9 from
    // DescribeShareGroupOffsets first-group, or bytes 12-13 from
    // DescribeProducers. The leftover-empty body is 12 bytes, so
    // bytes 12-13 are not present. Official JSON lists no
    // errorCodes; official handler writes
    // CLUSTER_AUTHORIZATION_FAILED (31) via getErrorResponse.
    let resp = ListConfigResourcesResponse::new(
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        vec![ListedConfigResource::new("r", RESOURCE_CLIENT_METRICS)],
    );
    let mut buf = BytesMut::new();
    encode_list_config_resources_response(&mut buf, 1, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v1 top-level ErrorCode must be the INT16 at bytes 4-5"
    );
    let b5b = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5b, b6]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v1 ErrorCode is not a first-resource field at bytes 5-6"
    );
    let b7 = buf.get(7).copied().unwrap();
    let b8 = buf.get(8).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b7, b8]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v1 ErrorCode is not at DeleteGroups after-GroupId bytes 7-8"
    );
    let b8b = buf.get(8).copied().unwrap();
    let b9 = buf.get(9).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b8b, b9]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v1 ErrorCode is not at DescribeShareGroupOffsets first-group bytes 8-9"
    );
    assert!(
        buf.get(12).is_none(),
        "v1 leftover-empty body is 12 bytes; DescribeProducers bytes 12-13 are not present"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_list_config_resources_response(&mut cur, 1).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "ListConfigResources v1 ErrorCode body must be leftover-empty"
    );
}

#[test]
fn list_config_resources_v0_omits_resource_types() {
    const REQ_V0: &[u8] = &[0x00];
    const RESP_V0_31: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x1f, 0x02, 0x02, 0x72, 0x00, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_list_config_resources_request(&mut buf, 0, &[RESOURCE_TOPIC]).unwrap();
    assert_eq!(&buf[..], REQ_V0, "v0 request is tagged fields only");
    let mut cur = &buf[..];
    assert_eq!(
        decode_list_config_resources_request(&mut cur, 0).unwrap(),
        Vec::<i8>::new(),
        "v0 has no ResourceTypes; decode fills empty"
    );
    assert!(!cur.has_remaining());
    let resp = ListConfigResourcesResponse::new(
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        vec![ListedConfigResource::new("r", RESOURCE_TOPIC)],
    );
    buf.clear();
    encode_list_config_resources_response(&mut buf, 0, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V0_31);
    let mut cur = &buf[..];
    let got = decode_list_config_resources_response(&mut cur, 0).unwrap();
    assert!(!cur.has_remaining());
    assert_eq!(got.error_code, crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(got.config_resources[0].resource_name, "r");
    assert_eq!(
        got.config_resources[0].resource_type, RESOURCE_CLIENT_METRICS,
        "v0 has no ResourceType; decode fills CLIENT_METRICS (16)"
    );
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 0, 1), Some(0));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 1, 0, 1), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(2, 2, 0, 1), None);
}

#[test]
fn list_config_resources_v2_is_not_spoken() {
    let mut buf = BytesMut::new();
    let err = encode_list_config_resources_request(&mut buf, 2, &[]).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v2+ is not spoken, got {err}"
    );
}
