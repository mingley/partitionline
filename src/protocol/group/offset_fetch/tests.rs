use super::*;

#[test]
fn fetched_offset_partition_data_matches_java() {
    assert_eq!(FetchedOffset::INVALID_OFFSET, -1);
    assert_eq!(FetchedOffset::NO_METADATA, "");
    assert!(!OffsetFetchResponse::should_client_throttle(3));
    assert!(OffsetFetchResponse::should_client_throttle(4));
    assert_eq!(
        FetchedOffset::INVALID_OFFSET,
        crate::OffsetAndMetadata::INVALID_OFFSET
    );
    assert_eq!(
        FetchedOffset::NO_METADATA,
        crate::OffsetAndMetadata::NO_METADATA
    );
    let none = FetchedOffset::new(0, FetchedOffset::INVALID_OFFSET, 0);
    assert!(!none.has_error());
    assert_eq!(none.leader_epoch, RecordBatch::NO_PARTITION_LEADER_EPOCH);
    assert_eq!(
        none.to_string(),
        "PartitionData(offset=-1, leaderEpoch=-1, metadata=, error='NONE')"
    );
    let unknown = FetchedOffset::unknown_partition(1);
    assert_eq!(
        unknown,
        FetchedOffset::new(
            1,
            FetchedOffset::INVALID_OFFSET,
            crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        )
    );
    assert!(unknown.has_error());
    assert_eq!(
        unknown.to_string(),
        "PartitionData(offset=-1, leaderEpoch=-1, metadata=, error='UNKNOWN_TOPIC_OR_PARTITION')"
    );
    let unauthorized = FetchedOffset::unauthorized_partition(2);
    assert_eq!(
        unauthorized,
        FetchedOffset::new(
            2,
            FetchedOffset::INVALID_OFFSET,
            crate::error::TOPIC_AUTHORIZATION_FAILED,
        )
    );
    assert!(unauthorized.has_error());
    assert_eq!(
        unauthorized.to_string(),
        "PartitionData(offset=-1, leaderEpoch=-1, metadata=, error='TOPIC_AUTHORIZATION_FAILED')"
    );
    assert_eq!(
        FetchedOffset::unknown_partition(1),
        FetchedOffset::error(1, crate::error::UNKNOWN_TOPIC_OR_PARTITION)
    );
    let topic = OffsetFetchTopic {
        topic: "t".into(),
        partitions: vec![0, 3],
    };
    let v1 = topic.error_result(1, crate::error::NOT_COORDINATOR);
    assert_eq!(
        v1,
        FetchedOffsetTopic {
            topic: "t".into(),
            partitions: vec![
                FetchedOffset::error(0, crate::error::NOT_COORDINATOR),
                FetchedOffset::error(3, crate::error::NOT_COORDINATOR),
            ],
        }
    );
    let v2 = topic.error_result(2, crate::error::NOT_COORDINATOR);
    assert_eq!(
        v2,
        FetchedOffsetTopic {
            topic: "t".into(),
            partitions: Vec::new(),
        }
    );
    let mut buf = BytesMut::new();
    encode_offset_fetch_response(
        &mut buf,
        1,
        "g",
        std::slice::from_ref(&v1),
        crate::error::NOT_COORDINATOR,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_offset_fetch_response(&mut cur, 1).unwrap();
    assert_eq!(decoded, vec![v1]);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut buf = BytesMut::new();
    encode_offset_fetch_response(
        &mut buf,
        2,
        "g",
        std::slice::from_ref(&v2),
        crate::error::NOT_COORDINATOR,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, 2).unwrap();
    assert_eq!(
        decoded,
        vec![OffsetFetchGroupResult {
            group_id: String::new(),
            topics: vec![v2],
            error_code: crate::error::NOT_COORDINATOR,
        }]
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let ok = FetchedOffset {
        partition: 0,
        offset: 5,
        leader_epoch: 2,
        metadata: "m".into(),
        error_code: 0,
    };
    assert_eq!(
        ok.to_string(),
        "PartitionData(offset=5, leaderEpoch=2, metadata=m, error='NONE')"
    );
}
#[test]
fn offset_fetch_response_partition_data_constructor_matches_java() {
    // Java 4.0 OffsetFetchResponse.PartitionData(long, Optional, String, Errors):
    // offset / leaderEpoch / metadata / error from the arguments. This type stores
    // partitionIndex. Optional.empty epoch is NO_PARTITION_LEADER_EPOCH.
    // FetchedOffset::new is this helper with empty epoch and NO_METADATA.
    // UNKNOWN_PARTITION / UNAUTHORIZED_PARTITION are this helper with
    // INVALID_OFFSET / empty epoch / NO_METADATA.
    let none = FetchedOffset::partition_data(0, FetchedOffset::INVALID_OFFSET, None, "", 0);
    assert_eq!(none.partition, 0);
    assert_eq!(none.offset, FetchedOffset::INVALID_OFFSET);
    assert_eq!(none.leader_epoch, RecordBatch::NO_PARTITION_LEADER_EPOCH);
    assert_eq!(none.metadata, FetchedOffset::NO_METADATA);
    assert_eq!(none.error_code, 0);
    assert_eq!(
        none,
        FetchedOffset::new(0, FetchedOffset::INVALID_OFFSET, 0)
    );
    let with = FetchedOffset::partition_data(3, 42, Some(8), "m", 0);
    assert_eq!(with.partition, 3);
    assert_eq!(with.offset, 42);
    assert_eq!(with.leader_epoch, 8);
    assert_eq!(with.metadata, "m");
    assert_eq!(with.error_code, 0);
    assert_eq!(
        FetchedOffset::unknown_partition(1),
        FetchedOffset::partition_data(
            1,
            FetchedOffset::INVALID_OFFSET,
            None,
            FetchedOffset::NO_METADATA,
            crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        )
    );
    assert_eq!(
        FetchedOffset::unauthorized_partition(2),
        FetchedOffset::partition_data(
            2,
            FetchedOffset::INVALID_OFFSET,
            None,
            FetchedOffset::NO_METADATA,
            crate::error::TOPIC_AUTHORIZATION_FAILED,
        )
    );
    let topics = [FetchedOffsetTopic {
        topic: "t".into(),
        partitions: vec![with],
    }];
    check_offset_fetch_partition_data(1, &topics);
    check_offset_fetch_partition_data(1, &[]);
    check_offset_fetch_partition_data(5, &topics);
    check_offset_fetch_partition_data(5, &[]);
    check_offset_fetch_partition_data(6, &topics);
    check_offset_fetch_partition_data(6, &[]);
    check_offset_fetch_partition_data(9, &topics);
    check_offset_fetch_partition_data(9, &[]);
}
fn check_offset_fetch_partition_data(version: i16, topics: &[FetchedOffsetTopic]) {
    let mut buf = BytesMut::new();
    encode_offset_fetch_response(&mut buf, version, "g", topics, 0).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_offset_fetch_groups_response(&mut cur, version).unwrap();
    assert_eq!(throttle, 0);
    assert_eq!(decoded.len(), 1);
    let got = decoded.first().expect("one group");
    if version >= 8 {
        assert_eq!(got.group_id, "g");
    } else {
        assert!(got.group_id.is_empty());
    }
    assert_eq!(got.error_code, 0);
    assert_eq!(got.topics.len(), topics.len());
    if let Some(topic) = topics.first() {
        let got_topic = got.topics.first().expect("one topic");
        assert_eq!(got_topic.topic, topic.topic);
        assert_eq!(got_topic.partitions.len(), topic.partitions.len());
        let want = topic.partitions.first().expect("one partition");
        let got_part = got_topic.partitions.first().expect("one partition");
        assert_eq!(got_part.partition, want.partition);
        assert_eq!(got_part.offset, want.offset);
        assert_eq!(got_part.metadata, want.metadata);
        assert_eq!(got_part.error_code, want.error_code);
        if version >= 5 {
            assert_eq!(got_part.leader_epoch, want.leader_epoch);
        } else {
            assert_eq!(
                got_part.leader_epoch,
                RecordBatch::NO_PARTITION_LEADER_EPOCH
            );
        }
    }
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_fetch_response_error_counts_matches_java() {
    assert!(OffsetFetchResponse::error_counts(8, &[]).is_empty());
    assert_eq!(
        OffsetFetchResponse::error_counts(7, &[]),
        HashMap::from([(0, 1)])
    );
    assert_eq!(
        OffsetFetchResponse::error_counts(1, &[]),
        HashMap::from([(0, 1)])
    );
    let v8 = OffsetFetchResponse::error_counts(
        8,
        &[
            OffsetFetchGroupResult {
                group_id: "ok".into(),
                topics: vec![FetchedOffsetTopic {
                    topic: "t".into(),
                    partitions: vec![
                        FetchedOffset::error(0, 0),
                        FetchedOffset::error(1, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
                    ],
                }],
                error_code: 0,
            },
            OffsetFetchGroupResult::error("missing", crate::error::NOT_COORDINATOR),
        ],
    );
    assert_eq!(
        v8,
        HashMap::from([
            (0, 2),
            (crate::error::UNKNOWN_TOPIC_OR_PARTITION, 1),
            (crate::error::NOT_COORDINATOR, 1),
        ])
    );
    let v7 = OffsetFetchResponse::error_counts(
        7,
        &[OffsetFetchGroupResult {
            group_id: String::new(),
            topics: vec![FetchedOffsetTopic {
                topic: "t".into(),
                partitions: vec![
                    FetchedOffset::error(0, 0),
                    FetchedOffset::error(1, crate::error::NOT_LEADER_OR_FOLLOWER),
                ],
            }],
            error_code: 0,
        }],
    );
    assert_eq!(
        v7,
        HashMap::from([(0, 2), (crate::error::NOT_LEADER_OR_FOLLOWER, 1)])
    );
    let v1_partition = OffsetFetchResponse::error_counts(
        1,
        &[OffsetFetchGroupResult {
            group_id: String::new(),
            topics: vec![FetchedOffsetTopic {
                topic: "t".into(),
                partitions: vec![FetchedOffset::unknown_partition(0)],
            }],
            error_code: 0,
        }],
    );
    assert_eq!(
        v1_partition,
        HashMap::from([(0, 1), (crate::error::UNKNOWN_TOPIC_OR_PARTITION, 1)])
    );
    let v1_coord = OffsetFetchResponse::error_counts(
        1,
        &[OffsetFetchGroupResult {
            group_id: String::new(),
            topics: vec![FetchedOffsetTopic {
                topic: "t".into(),
                partitions: vec![FetchedOffset::error(0, crate::error::NOT_COORDINATOR)],
            }],
            error_code: 0,
        }],
    );
    assert_eq!(
        v1_coord,
        HashMap::from([(crate::error::NOT_COORDINATOR, 2)])
    );
}
#[test]
fn offset_fetch_response_group_has_error_matches_java() {
    assert!(!OffsetFetchResponse::group_has_error(8, &[], "g"));
    assert_eq!(OffsetFetchResponse::group_level_error(8, &[], "g"), None);
    assert!(!OffsetFetchResponse::group_has_error(7, &[], "g"));
    assert_eq!(OffsetFetchResponse::group_level_error(7, &[], "g"), Some(0));
    assert!(!OffsetFetchResponse::group_has_error(1, &[], "g"));
    assert_eq!(OffsetFetchResponse::group_level_error(1, &[], "g"), Some(0));

    let groups = [
        OffsetFetchGroupResult {
            group_id: "ok".into(),
            topics: vec![FetchedOffsetTopic {
                topic: "t".into(),
                partitions: vec![FetchedOffset::error(0, 0)],
            }],
            error_code: 0,
        },
        OffsetFetchGroupResult::error("missing", crate::error::NOT_COORDINATOR),
        OffsetFetchGroupResult::error("loading", crate::error::COORDINATOR_LOAD_IN_PROGRESS),
    ];
    assert!(!OffsetFetchResponse::group_has_error(8, &groups, "ok"));
    assert_eq!(
        OffsetFetchResponse::group_level_error(8, &groups, "ok"),
        Some(0)
    );
    assert!(OffsetFetchResponse::group_has_error(8, &groups, "missing"));
    assert_eq!(
        OffsetFetchResponse::group_level_error(8, &groups, "missing"),
        Some(crate::error::NOT_COORDINATOR)
    );
    assert!(OffsetFetchResponse::group_has_error(8, &groups, "loading"));
    assert_eq!(
        OffsetFetchResponse::group_level_error(8, &groups, "loading"),
        Some(crate::error::COORDINATOR_LOAD_IN_PROGRESS)
    );
    assert!(!OffsetFetchResponse::group_has_error(8, &groups, "other"));
    assert_eq!(
        OffsetFetchResponse::group_level_error(8, &groups, "other"),
        None
    );

    let v7 = [OffsetFetchGroupResult {
        group_id: String::new(),
        topics: vec![FetchedOffsetTopic {
            topic: "t".into(),
            partitions: vec![FetchedOffset::error(0, 0)],
        }],
        error_code: crate::error::NOT_COORDINATOR,
    }];
    assert!(OffsetFetchResponse::group_has_error(7, &v7, "ignored"));
    assert_eq!(
        OffsetFetchResponse::group_level_error(7, &v7, "ignored"),
        Some(crate::error::NOT_COORDINATOR)
    );
    let v7_none = [OffsetFetchGroupResult {
        group_id: String::new(),
        topics: Vec::new(),
        error_code: 0,
    }];
    assert!(!OffsetFetchResponse::group_has_error(7, &v7_none, "g"));
    assert_eq!(
        OffsetFetchResponse::group_level_error(7, &v7_none, "g"),
        Some(0)
    );

    let v1_partition = [OffsetFetchGroupResult {
        group_id: String::new(),
        topics: vec![FetchedOffsetTopic {
            topic: "t".into(),
            partitions: vec![FetchedOffset::unknown_partition(0)],
        }],
        error_code: 0,
    }];
    assert!(!OffsetFetchResponse::group_has_error(1, &v1_partition, "g"));
    assert_eq!(
        OffsetFetchResponse::group_level_error(1, &v1_partition, "g"),
        Some(0)
    );
    let v1_coord = [OffsetFetchGroupResult {
        group_id: String::new(),
        topics: vec![FetchedOffsetTopic {
            topic: "t".into(),
            partitions: vec![FetchedOffset::error(0, crate::error::NOT_COORDINATOR)],
        }],
        error_code: 0,
    }];
    assert!(OffsetFetchResponse::group_has_error(1, &v1_coord, "g"));
    assert_eq!(
        OffsetFetchResponse::group_level_error(1, &v1_coord, "g"),
        Some(crate::error::NOT_COORDINATOR)
    );

    let dup = [
        OffsetFetchGroupResult::error("g", 0),
        OffsetFetchGroupResult::error("g", crate::error::NOT_COORDINATOR),
    ];
    assert!(OffsetFetchResponse::group_has_error(8, &dup, "g"));
    assert_eq!(
        OffsetFetchResponse::group_level_error(8, &dup, "g"),
        Some(crate::error::NOT_COORDINATOR)
    );
}
#[test]
fn offset_fetch_response_error_matches_java() {
    // Java OffsetFetchResponse.error: v8+ the wrapper error field is
    // null even when groups have errors. Distinct from groupLevelError,
    // which looks up a named group. v2–v7 are the top-level errorCode.
    // v1 synthesizes the first non-partition error. Java hasError() is
    // not mapped (NPE on v8+).
    assert_eq!(OffsetFetchResponse::error(8, &[]), None);
    assert_eq!(OffsetFetchResponse::error(7, &[]), Some(0));
    assert_eq!(OffsetFetchResponse::error(1, &[]), Some(0));

    let groups = [
        OffsetFetchGroupResult {
            group_id: "ok".into(),
            topics: vec![FetchedOffsetTopic {
                topic: "t".into(),
                partitions: vec![FetchedOffset::error(0, 0)],
            }],
            error_code: 0,
        },
        OffsetFetchGroupResult::error("missing", crate::error::NOT_COORDINATOR),
    ];
    assert_eq!(OffsetFetchResponse::error(8, &groups), None);
    assert_eq!(
        OffsetFetchResponse::group_level_error(8, &groups, "missing"),
        Some(crate::error::NOT_COORDINATOR),
        "groupLevelError still sees the group on v8+"
    );

    let v7 = [OffsetFetchGroupResult {
        group_id: String::new(),
        topics: vec![FetchedOffsetTopic {
            topic: "t".into(),
            partitions: vec![FetchedOffset::error(0, 0)],
        }],
        error_code: crate::error::NOT_COORDINATOR,
    }];
    assert_eq!(
        OffsetFetchResponse::error(7, &v7),
        Some(crate::error::NOT_COORDINATOR)
    );
    assert_eq!(OffsetFetchResponse::error(8, &v7), None);

    let v1_partition = [OffsetFetchGroupResult {
        group_id: String::new(),
        topics: vec![FetchedOffsetTopic {
            topic: "t".into(),
            partitions: vec![FetchedOffset::unknown_partition(0)],
        }],
        error_code: 0,
    }];
    assert_eq!(OffsetFetchResponse::error(1, &v1_partition), Some(0));

    let v1_coord = [OffsetFetchGroupResult {
        group_id: String::new(),
        topics: vec![FetchedOffsetTopic {
            topic: "t".into(),
            partitions: vec![FetchedOffset::error(0, crate::error::NOT_COORDINATOR)],
        }],
        error_code: 0,
    }];
    assert_eq!(
        OffsetFetchResponse::error(1, &v1_coord),
        Some(crate::error::NOT_COORDINATOR)
    );

    for (version, groups, what) in [
        (
            8_i16,
            groups.as_slice(),
            "OffsetFetch v8 Response.error has unread bytes",
        ),
        (
            7,
            v7.as_slice(),
            "OffsetFetch v7 Response.error has unread bytes",
        ),
        (
            1,
            v1_coord.as_slice(),
            "OffsetFetch v1 Response.error has unread bytes",
        ),
    ] {
        let mut buf = BytesMut::new();
        encode_offset_fetch_groups_response(&mut buf, version, groups).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, version).unwrap();
        assert_eq!(
            OffsetFetchResponse::error(version, &decoded),
            OffsetFetchResponse::error(version, groups)
        );
        assert!(
            !cur.has_remaining(),
            "{what}; {} bytes left over",
            cur.remaining()
        );
    }
    for version in [1_i16, 7, 8] {
        let mut buf = BytesMut::new();
        encode_offset_fetch_groups_response(&mut buf, version, &[]).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, version).unwrap();
        assert_eq!(
            OffsetFetchResponse::error(version, &decoded),
            OffsetFetchResponse::error(version, &[])
        );
        assert!(
            !cur.has_remaining(),
            "OffsetFetch v{version} Response.error empty {} bytes left over",
            cur.remaining()
        );
    }
}
#[test]
fn offset_fetch_response_partition_data_map_matches_java() {
    // Java OffsetFetchResponse.partitionDataMap: v1–v7 ignore
    // group_id and flatten &data.topics. v8+ with no groups is
    // empty (groupLevelErrors empty → v0–v7 path). v8+ with groups
    // uses the first matching group_id (stream filter get(0)).
    // Missing group is IndexOutOfBoundsException. HashMap.put
    // overwrites the same pair.
    assert!(OffsetFetchResponse::partition_data_map(8, &[], "g")
        .unwrap()
        .is_empty());
    assert!(OffsetFetchResponse::partition_data_map(7, &[], "g")
        .unwrap()
        .is_empty());
    let first = FetchedOffset {
        partition: 0,
        offset: 5,
        leader_epoch: 2,
        metadata: "m".into(),
        error_code: 0,
    };
    let second = FetchedOffset::error(1, crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    let overwrite = FetchedOffset {
        partition: 0,
        offset: 9,
        leader_epoch: 3,
        metadata: "n".into(),
        error_code: crate::error::NOT_LEADER_OR_FOLLOWER,
    };
    let v7 = [OffsetFetchGroupResult {
        group_id: String::new(),
        topics: vec![
            FetchedOffsetTopic {
                topic: "t".into(),
                partitions: vec![first.clone(), second.clone()],
            },
            FetchedOffsetTopic {
                topic: "t".into(),
                partitions: vec![overwrite.clone()],
            },
        ],
        error_code: 0,
    }];
    assert_eq!(
        OffsetFetchResponse::partition_data_map(7, &v7, "ignored").unwrap(),
        HashMap::from([
            (("t".into(), 0), overwrite.clone()),
            (("t".into(), 1), second.clone()),
        ])
    );
    let v8 = [
        OffsetFetchGroupResult {
            group_id: "g".into(),
            topics: vec![FetchedOffsetTopic {
                topic: "a".into(),
                partitions: vec![first.clone()],
            }],
            error_code: 0,
        },
        OffsetFetchGroupResult {
            group_id: "g".into(),
            topics: vec![FetchedOffsetTopic {
                topic: "b".into(),
                partitions: vec![second.clone()],
            }],
            error_code: crate::error::NOT_COORDINATOR,
        },
        OffsetFetchGroupResult {
            group_id: "other".into(),
            topics: vec![FetchedOffsetTopic {
                topic: "c".into(),
                partitions: vec![overwrite.clone()],
            }],
            error_code: 0,
        },
    ];
    assert_eq!(
        OffsetFetchResponse::partition_data_map(8, &v8, "g").unwrap(),
        HashMap::from([(("a".into(), 0), first.clone())])
    );
    assert_eq!(
        OffsetFetchResponse::group_level_error(8, &v8, "g"),
        Some(crate::error::NOT_COORDINATOR)
    );
    assert_eq!(
        OffsetFetchResponse::partition_data_map(8, &v8, "other").unwrap(),
        HashMap::from([(("c".into(), 0), overwrite.clone())])
    );
    let missing = OffsetFetchResponse::partition_data_map(8, &v8, "missing").unwrap_err();
    assert!(
        matches!(missing, Error::Protocol(_)),
        "v8+ missing group is Java IndexOutOfBoundsException"
    );
    let v2 = [OffsetFetchGroupResult {
        group_id: String::new(),
        topics: vec![FetchedOffsetTopic {
            topic: "t".into(),
            partitions: vec![FetchedOffset::new(0, 5, 0)],
        }],
        error_code: 0,
    }];
    let mut buf = BytesMut::new();
    encode_offset_fetch_groups_response(&mut buf, 2, &v2).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, 2).unwrap();
    assert_eq!(decoded, v2);
    assert_eq!(
        OffsetFetchResponse::partition_data_map(2, &decoded, "ignored").unwrap(),
        OffsetFetchResponse::partition_data_map(2, &v2, "ignored").unwrap()
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_offset_fetch_groups_response(&mut buf, 8, &v8).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, 8).unwrap();
    assert_eq!(decoded, v8);
    assert_eq!(
        OffsetFetchResponse::partition_data_map(8, &decoded, "g").unwrap(),
        OffsetFetchResponse::partition_data_map(8, &v8, "g").unwrap()
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_fetch_response_from_partition_data_matches_java() {
    // Java OffsetFetchResponse(Errors, Map) / (int, Errors, Map):
    // HashMap.getOrDefault by topic name, then partitions().add.
    // Empty map is empty Topics. A later entry for the same name
    // appends even when another topic sits between. Duplicate
    // partitions for the same pair are kept (ArrayList).
    assert!(
        OffsetFetchResponse::from_partition_data(std::iter::empty::<(&str, FetchedOffset)>())
            .is_empty()
    );
    let a0 = FetchedOffset {
        partition: 0,
        offset: 5,
        leader_epoch: RecordBatch::NO_PARTITION_LEADER_EPOCH,
        metadata: "m".into(),
        error_code: 0,
    };
    let b2 = FetchedOffset::new(2, 7, 0);
    let a1 = FetchedOffset::error(1, crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    let grouped = OffsetFetchResponse::from_partition_data([
        ("a", a0.clone()),
        ("b", b2.clone()),
        ("a", a1.clone()),
    ]);
    assert_eq!(
        grouped,
        vec![
            FetchedOffsetTopic {
                topic: "a".into(),
                partitions: vec![a0, a1],
            },
            FetchedOffsetTopic {
                topic: "b".into(),
                partitions: vec![b2],
            },
        ]
    );
    let dup = OffsetFetchResponse::from_partition_data([
        ("t", FetchedOffset::new(0, 1, 0)),
        ("t", FetchedOffset::new(0, 2, 0)),
    ]);
    assert_eq!(
        dup,
        vec![FetchedOffsetTopic {
            topic: "t".into(),
            partitions: vec![FetchedOffset::new(0, 1, 0), FetchedOffset::new(0, 2, 0)],
        }]
    );
    let groups = [OffsetFetchGroupResult {
        group_id: String::new(),
        topics: grouped.clone(),
        error_code: 0,
    }];
    let mut buf = BytesMut::new();
    encode_offset_fetch_groups_response(&mut buf, 2, &groups).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, 2).unwrap();
    assert_eq!(decoded, groups);
    assert_eq!(
        decoded.first().map(|g| g.topics.as_slice()),
        Some(grouped.as_slice())
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_offset_fetch_groups_response(&mut buf, 6, &groups).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, 6).unwrap();
    assert_eq!(decoded, groups);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_fetch_encode_from_partition_data_matches_grouped_results() {
    let rows = [
        (
            "orders-topic-name-is-long",
            FetchedOffset {
                partition: 2,
                offset: 10,
                leader_epoch: 4,
                metadata: "keep".into(),
                error_code: 0,
            },
        ),
        (
            "payments",
            FetchedOffset {
                partition: 1,
                offset: -1,
                leader_epoch: -1,
                metadata: String::new(),
                error_code: 16,
            },
        ),
        (
            "orders-topic-name-is-long",
            FetchedOffset {
                partition: 0,
                offset: 4,
                leader_epoch: 1,
                metadata: String::new(),
                error_code: 0,
            },
        ),
    ];
    for version in 1..=9 {
        for throttle in [0_i32, 12] {
            let grouped = OffsetFetchResponse::from_partition_data(rows.iter().cloned());
            let mut expected = BytesMut::new();
            encode_offset_fetch_groups_response_with_throttle(
                &mut expected,
                version,
                &[OffsetFetchGroupResult {
                    group_id: String::new(),
                    topics: grouped,
                    error_code: 16,
                }],
                throttle,
            )
            .unwrap();
            let mut got = BytesMut::new();
            OffsetFetchResponse::encode_from_partition_data(
                &mut got,
                version,
                16,
                rows.iter().cloned(),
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
    assert!(OffsetFetchResponse::encode_from_partition_data(
        &mut BytesMut::new(),
        0,
        0,
        rows.iter().cloned(),
        0
    )
    .is_err());
    assert!(OffsetFetchResponse::encode_from_partition_data(
        &mut BytesMut::new(),
        10,
        0,
        rows.iter().cloned(),
        0
    )
    .is_err());
}
#[test]
fn offset_fetch_response_encode_from_partition_data_matches_java() {
    // Java 4.0 OffsetFetchResponse(int, Errors, Map): Topics from
    // from_partition_data; ErrorCode from the argument on v2+; ThrottleTimeMs from
    // the argument on v3+. Convenience encode still writes ThrottleTimeMs 0. Java
    // constructor is v0-v7.
    let a0 = FetchedOffset {
        partition: 0,
        offset: 5,
        leader_epoch: RecordBatch::NO_PARTITION_LEADER_EPOCH,
        metadata: "m".into(),
        error_code: 0,
    };
    let b2 = FetchedOffset::new(2, 7, 0);
    let a1 = FetchedOffset::error(1, crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    let rows = [("a", a0.clone()), ("b", b2.clone()), ("a", a1.clone())];
    check_offset_fetch_encode_from_partition_data(
        1,
        &rows,
        crate::error::NOT_COORDINATOR,
        3_600_000,
    );
    check_offset_fetch_encode_from_partition_data(1, &[], crate::error::NONE, 0);
    check_offset_fetch_encode_from_partition_data(
        3,
        &rows,
        crate::error::NOT_COORDINATOR,
        3_600_000,
    );
    check_offset_fetch_encode_from_partition_data(3, &[], crate::error::NONE, 0);
    check_offset_fetch_encode_from_partition_data(
        6,
        &rows,
        crate::error::NOT_COORDINATOR,
        3_600_000,
    );
    check_offset_fetch_encode_from_partition_data(6, &[], crate::error::NONE, 0);
    check_offset_fetch_encode_from_partition_data(
        7,
        &rows,
        crate::error::NOT_COORDINATOR,
        3_600_000,
    );
    check_offset_fetch_encode_from_partition_data(7, &[], crate::error::NONE, 0);

    let grouped = OffsetFetchResponse::from_partition_data(rows.clone());
    let groups = [OffsetFetchGroupResult {
        group_id: String::new(),
        topics: grouped.clone(),
        error_code: crate::error::NOT_COORDINATOR,
    }];
    let mut encoded = BytesMut::new();
    OffsetFetchResponse::encode_from_partition_data(
        &mut encoded,
        3,
        crate::error::NOT_COORDINATOR,
        rows.clone(),
        3_600_000,
    )
    .unwrap();
    let mut with = BytesMut::new();
    encode_offset_fetch_groups_response_with_throttle(&mut with, 3, &groups, 3_600_000).unwrap();
    assert_eq!(
        encoded, with,
        "encode_from_partition_data is from_partition_data then with_throttle"
    );
    let mut conv = BytesMut::new();
    encode_offset_fetch_groups_response(&mut conv, 3, &groups).unwrap();
    assert_ne!(
        encoded, conv,
        "convenience encode still writes ThrottleTimeMs 0"
    );

    let mut v1_with = BytesMut::new();
    OffsetFetchResponse::encode_from_partition_data(
        &mut v1_with,
        1,
        crate::error::NOT_COORDINATOR,
        rows.clone(),
        3_600_000,
    )
    .unwrap();
    let mut v1_zero = BytesMut::new();
    OffsetFetchResponse::encode_from_partition_data(
        &mut v1_zero,
        1,
        crate::error::NOT_COORDINATOR,
        rows.clone(),
        0,
    )
    .unwrap();
    assert_eq!(
        v1_with, v1_zero,
        "v1 omits ThrottleTimeMs even when the argument is non-zero"
    );
    let mut v1_err = BytesMut::new();
    OffsetFetchResponse::encode_from_partition_data(
        &mut v1_err,
        1,
        crate::error::NOT_COORDINATOR,
        rows.clone(),
        0,
    )
    .unwrap();
    let mut v1_none = BytesMut::new();
    OffsetFetchResponse::encode_from_partition_data(&mut v1_none, 1, crate::error::NONE, rows, 0)
        .unwrap();
    assert_eq!(
        v1_err, v1_none,
        "v1 omits ErrorCode even when the argument is non-zero"
    );
    let mut v1_cur = v1_with.as_ref();
    let (decoded, v1_throttle) = decode_offset_fetch_groups_response(&mut v1_cur, 1).unwrap();
    assert_eq!(
        decoded.first().map(|g| g.error_code),
        Some(0),
        "v1 decode fills ErrorCode 0"
    );
    assert_eq!(v1_throttle, 0, "v1 decode fills ThrottleTimeMs 0");

    let mut none = BytesMut::new();
    OffsetFetchResponse::encode_from_partition_data(
        &mut none,
        6,
        crate::error::NONE,
        std::iter::empty::<(&str, FetchedOffset)>(),
        0,
    )
    .unwrap();
    let mut conv_empty = BytesMut::new();
    encode_offset_fetch_groups_response(
        &mut conv_empty,
        6,
        &[OffsetFetchGroupResult {
            group_id: String::new(),
            topics: Vec::new(),
            error_code: 0,
        }],
    )
    .unwrap();
    assert_eq!(
        none, conv_empty,
        "from_partition_data(empty) plus NONE/0 equals convenience encode"
    );
}
fn check_offset_fetch_encode_from_partition_data(
    version: i16,
    response_data: &[(&str, FetchedOffset)],
    error_code: i16,
    throttle_time_ms: i32,
) {
    let mut buf = BytesMut::new();
    OffsetFetchResponse::encode_from_partition_data(
        &mut buf,
        version,
        error_code,
        response_data
            .iter()
            .map(|(topic, part)| (*topic, part.clone())),
        throttle_time_ms,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (decoded, decoded_throttle) =
        decode_offset_fetch_groups_response(&mut cur, version).unwrap();
    let topics = OffsetFetchResponse::from_partition_data(
        response_data
            .iter()
            .map(|(topic, part)| (*topic, part.clone())),
    );
    let want_err = if version >= 2 { error_code } else { 0 };
    assert_eq!(decoded.len(), 1);
    assert_eq!(
        decoded.first().map(|g| g.topics.as_slice()),
        Some(topics.as_slice())
    );
    assert_eq!(decoded.first().map(|g| g.error_code), Some(want_err));
    if version >= 3 {
        assert_eq!(decoded_throttle, throttle_time_ms);
    } else {
        assert_eq!(decoded_throttle, 0);
    }
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_fetch_response_from_groups_partition_data_matches_java() {
    // Java OffsetFetchResponse(int, Map, Map) v8+: iterate
    // responseData, group inner partitions like (Errors, Map),
    // errors.get(groupId).code(). A group only in errors is omitted.
    // A group in responseData missing from errors is NPE.
    let errors = HashMap::from([
        ("g".into(), 0i16),
        ("h".into(), crate::error::NOT_COORDINATOR),
        ("unused".into(), crate::error::GROUP_AUTHORIZATION_FAILED),
    ]);
    assert!(OffsetFetchResponse::from_groups_partition_data(
        &errors,
        std::iter::empty::<(&str, Vec<(&str, FetchedOffset)>)>(),
    )
    .unwrap()
    .is_empty());
    let missing = OffsetFetchResponse::from_groups_partition_data(
        &errors,
        [("missing", Vec::<(&str, FetchedOffset)>::new())],
    )
    .unwrap_err();
    assert!(
        matches!(missing, Error::Protocol(_)),
        "missing errors.get is Java NullPointerException, got {missing}"
    );
    let a0 = FetchedOffset {
        partition: 0,
        offset: 5,
        leader_epoch: RecordBatch::NO_PARTITION_LEADER_EPOCH,
        metadata: "m".into(),
        error_code: 0,
    };
    let b2 = FetchedOffset::new(2, 7, 0);
    let a1 = FetchedOffset::error(1, crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    let grouped = OffsetFetchResponse::from_groups_partition_data(
        &errors,
        [
            (
                "g",
                vec![("a", a0.clone()), ("b", b2.clone()), ("a", a1.clone())],
            ),
            ("h", Vec::new()),
        ],
    )
    .unwrap();
    assert_eq!(
        grouped,
        vec![
            OffsetFetchGroupResult {
                group_id: "g".into(),
                topics: OffsetFetchResponse::from_partition_data(
                    [("a", a0), ("b", b2), ("a", a1),]
                ),
                error_code: 0,
            },
            OffsetFetchGroupResult {
                group_id: "h".into(),
                topics: Vec::new(),
                error_code: crate::error::NOT_COORDINATOR,
            },
        ]
    );
    assert_eq!(grouped.len(), 2, "unused errors entry is omitted");
    let mut buf = BytesMut::new();
    encode_offset_fetch_groups_response(&mut buf, 8, &grouped).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, 8).unwrap();
    assert_eq!(decoded, grouped);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_offset_fetch_groups_response(&mut buf, 9, &grouped).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, 9).unwrap();
    assert_eq!(decoded, grouped);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_fetch_encode_from_groups_matches_grouped_results() {
    let orders = FetchedOffset {
        partition: 2,
        offset: 10,
        leader_epoch: 4,
        metadata: "keep".into(),
        error_code: 0,
    };
    let payments = FetchedOffset {
        partition: 1,
        offset: -1,
        leader_epoch: -1,
        metadata: String::new(),
        error_code: 16,
    };
    let errors = HashMap::from([("orders".to_string(), 0i16), ("payments".to_string(), 16)]);
    let rows = [
        (
            "orders",
            vec![
                ("orders-topic-name-is-long", orders.clone()),
                ("orders-topic-name-is-long", orders),
            ],
        ),
        ("payments", vec![("payments", payments)]),
    ];
    for version in 8..=9 {
        for throttle in [0_i32, 12] {
            let grouped = OffsetFetchResponse::from_groups_partition_data(
                &errors,
                rows.iter()
                    .map(|(group, parts)| (*group, parts.iter().cloned())),
            )
            .unwrap();
            let mut expected = BytesMut::new();
            encode_offset_fetch_groups_response_with_throttle(
                &mut expected,
                version,
                &grouped,
                throttle,
            )
            .unwrap();
            let mut got = BytesMut::new();
            OffsetFetchResponse::encode_from_groups_partition_data(
                &mut got,
                version,
                &errors,
                rows.iter()
                    .map(|(group, parts)| (*group, parts.iter().cloned())),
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
    assert!(OffsetFetchResponse::encode_from_groups_partition_data(
        &mut BytesMut::new(),
        7,
        &errors,
        rows.iter()
            .map(|(group, parts)| (*group, parts.iter().cloned())),
        0,
    )
    .is_err());
    assert!(OffsetFetchResponse::encode_from_groups_partition_data(
        &mut BytesMut::new(),
        10,
        &errors,
        rows.iter()
            .map(|(group, parts)| (*group, parts.iter().cloned())),
        0,
    )
    .is_err());
}
#[test]
fn offset_fetch_response_encode_from_groups_partition_data_matches_java() {
    // Java 4.0 OffsetFetchResponse(int, Map, Map): Groups from
    // from_groups_partition_data; ThrottleTimeMs from the argument. Convenience
    // encode still writes ThrottleTimeMs 0. Java constructor is v8+.
    let errors = HashMap::from([
        ("g".into(), 0i16),
        ("h".into(), crate::error::NOT_COORDINATOR),
        ("unused".into(), crate::error::GROUP_AUTHORIZATION_FAILED),
    ]);
    let a0 = FetchedOffset {
        partition: 0,
        offset: 5,
        leader_epoch: RecordBatch::NO_PARTITION_LEADER_EPOCH,
        metadata: "m".into(),
        error_code: 0,
    };
    let b2 = FetchedOffset::new(2, 7, 0);
    let a1 = FetchedOffset::error(1, crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    let rows = [
        (
            "g",
            vec![("a", a0.clone()), ("b", b2.clone()), ("a", a1.clone())],
        ),
        ("h", Vec::new()),
    ];
    check_offset_fetch_encode_from_groups_partition_data(8, &errors, &rows, 3_600_000);
    check_offset_fetch_encode_from_groups_partition_data(8, &errors, &[], 0);
    check_offset_fetch_encode_from_groups_partition_data(9, &errors, &rows, 3_600_000);
    check_offset_fetch_encode_from_groups_partition_data(9, &errors, &[], 0);

    let grouped = OffsetFetchResponse::from_groups_partition_data(&errors, rows.clone()).unwrap();
    let mut encoded = BytesMut::new();
    OffsetFetchResponse::encode_from_groups_partition_data(
        &mut encoded,
        8,
        &errors,
        rows.clone(),
        3_600_000,
    )
    .unwrap();
    let mut with = BytesMut::new();
    encode_offset_fetch_groups_response_with_throttle(&mut with, 8, &grouped, 3_600_000).unwrap();
    assert_eq!(
        encoded, with,
        "encode_from_groups_partition_data is from_groups_partition_data then with_throttle"
    );
    let mut conv = BytesMut::new();
    encode_offset_fetch_groups_response(&mut conv, 8, &grouped).unwrap();
    assert_ne!(
        encoded, conv,
        "convenience encode still writes ThrottleTimeMs 0"
    );

    let missing = OffsetFetchResponse::encode_from_groups_partition_data(
        &mut BytesMut::new(),
        8,
        &errors,
        [("missing", Vec::<(&str, FetchedOffset)>::new())],
        0,
    )
    .unwrap_err();
    assert!(
        matches!(missing, Error::Protocol(_)),
        "missing errors.get is Java NullPointerException, got {missing}"
    );

    let mut none = BytesMut::new();
    OffsetFetchResponse::encode_from_groups_partition_data(
        &mut none,
        8,
        &errors,
        std::iter::empty::<(&str, Vec<(&str, FetchedOffset)>)>(),
        0,
    )
    .unwrap();
    let mut conv_empty = BytesMut::new();
    encode_offset_fetch_groups_response(&mut conv_empty, 8, &[]).unwrap();
    assert_eq!(
        none, conv_empty,
        "from_groups_partition_data(empty) plus throttle 0 equals convenience encode"
    );
}
fn check_offset_fetch_encode_from_groups_partition_data(
    version: i16,
    errors: &HashMap<String, i16>,
    response_data: &[(&str, Vec<(&str, FetchedOffset)>)],
    throttle_time_ms: i32,
) {
    let mut buf = BytesMut::new();
    OffsetFetchResponse::encode_from_groups_partition_data(
        &mut buf,
        version,
        errors,
        response_data.iter().map(|(group, parts)| {
            (
                *group,
                parts.iter().map(|(topic, part)| (*topic, part.clone())),
            )
        }),
        throttle_time_ms,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (decoded, decoded_throttle) =
        decode_offset_fetch_groups_response(&mut cur, version).unwrap();
    let grouped = OffsetFetchResponse::from_groups_partition_data(
        errors,
        response_data.iter().map(|(group, parts)| {
            (
                *group,
                parts.iter().map(|(topic, part)| (*topic, part.clone())),
            )
        }),
    )
    .unwrap();
    assert_eq!(decoded, grouped);
    assert_eq!(decoded_throttle, throttle_time_ms);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_fetch_response_from_groups_matches_java() {
    // Java OffsetFetchResponse(List, short): v8+ keeps groups. Below
    // v8 requires exactly one group (UnsupportedVersionException).
    // v1 with a non-NONE group error rewrites every partition body
    // (no top-level error field).
    let empty = OffsetFetchResponse::from_groups(7, &[]).unwrap_err();
    assert!(
        matches!(empty, Error::Unsupported(_)),
        "empty groups below v8 is Java UnsupportedVersionException, got {empty}"
    );
    assert!(
        empty.to_string().contains("only supports one group"),
        "got {empty}"
    );
    let two = [
        OffsetFetchGroupResult {
            group_id: "g".into(),
            topics: Vec::new(),
            error_code: 0,
        },
        OffsetFetchGroupResult {
            group_id: "h".into(),
            topics: Vec::new(),
            error_code: 0,
        },
    ];
    let two_err = OffsetFetchResponse::from_groups(7, &two).unwrap_err();
    assert!(
        matches!(two_err, Error::Unsupported(_)),
        "two groups below v8 is Java UnsupportedVersionException, got {two_err}"
    );
    assert_eq!(OffsetFetchResponse::from_groups(8, &two).unwrap(), two);
    let partition = FetchedOffset {
        partition: 0,
        offset: 5,
        leader_epoch: RecordBatch::NO_PARTITION_LEADER_EPOCH,
        metadata: "m".into(),
        error_code: 0,
    };
    let v1_err = [OffsetFetchGroupResult {
        group_id: String::new(),
        topics: vec![FetchedOffsetTopic {
            topic: "t".into(),
            partitions: vec![partition.clone()],
        }],
        error_code: crate::error::NOT_COORDINATOR,
    }];
    let rewritten = OffsetFetchResponse::from_groups(1, &v1_err).unwrap();
    let rewritten_part = rewritten
        .first()
        .and_then(|g| g.topics.first())
        .and_then(|t| t.partitions.first())
        .expect("rewritten partition");
    assert_eq!(
        rewritten_part,
        &FetchedOffset::error(0, crate::error::NOT_COORDINATOR)
    );
    assert_eq!(
        rewritten.first().map(|g| g.error_code),
        Some(crate::error::NOT_COORDINATOR)
    );
    let v2_err = OffsetFetchResponse::from_groups(2, &v1_err).unwrap();
    assert_eq!(
        v2_err, v1_err,
        "v2+ copies partitions when the group has an error"
    );
    let mut buf = BytesMut::new();
    encode_offset_fetch_groups_response(&mut buf, 1, &rewritten).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, 1).unwrap();
    assert_eq!(
        decoded.first().map(|g| g.topics.as_slice()),
        rewritten.first().map(|g| g.topics.as_slice())
    );
    assert_eq!(
        decoded.first().map(|g| g.error_code),
        Some(0),
        "v1 wire has no top-level error"
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_offset_fetch_groups_response(&mut buf, 2, &v2_err).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, 2).unwrap();
    assert_eq!(decoded, v2_err);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_offset_fetch_groups_response(&mut buf, 8, &two).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, 8).unwrap();
    assert_eq!(decoded, OffsetFetchResponse::from_groups(8, &two).unwrap());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_fetch_v5_batches_partitions_and_consumes_tail() {
    let req = vec![OffsetFetchTopic {
        topic: "t".into(),
        partitions: vec![0, 1, 2],
    }];
    let mut buf = BytesMut::new();
    encode_offset_fetch_request(&mut buf, 5, "g", None, -1, false, Some(&req)).unwrap();
    let mut cur = &buf[..];
    let (gid, got, stable) = decode_offset_fetch_request(&mut cur, 5).unwrap();
    assert_eq!(gid, "g");
    assert_eq!(got, Some(req));
    assert!(!stable);
    assert!(cur.is_empty());

    let resp = vec![FetchedOffsetTopic {
        topic: "t".into(),
        partitions: vec![
            FetchedOffset {
                partition: 0,
                offset: 4,
                leader_epoch: 2,
                metadata: "m".into(),
                error_code: 0,
            },
            FetchedOffset::new(1, -1, 0),
        ],
    }];
    buf.clear();
    encode_offset_fetch_response(&mut buf, 5, "g", &resp, 0).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_offset_fetch_response(&mut cur, 5).unwrap();
    assert_eq!(decoded, resp);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
fn offset_fetch_one_topic() -> Vec<OffsetFetchTopic> {
    vec![OffsetFetchTopic {
        topic: "t".into(),
        partitions: vec![0],
    }]
}
#[test]
fn offset_fetch_v1_v5_match_and_v5_adds_epoch() {
    // Topics is non-null so v1 matches v2–v5.
    const REQ: &[u8] = &[
        0x00, 0x01, 0x67, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x74, 0x00, 0x00, 0x00, 0x01, 0x00,
        0x00, 0x00, 0x00,
    ];
    let req = offset_fetch_one_topic();
    let mut v1 = BytesMut::new();
    encode_offset_fetch_request(&mut v1, 1, "g", None, -1, false, Some(&req)).unwrap();
    let mut v2 = BytesMut::new();
    encode_offset_fetch_request(&mut v2, 2, "g", None, -1, false, Some(&req)).unwrap();
    let mut v3 = BytesMut::new();
    encode_offset_fetch_request(&mut v3, 3, "g", None, -1, false, Some(&req)).unwrap();
    let mut v4 = BytesMut::new();
    encode_offset_fetch_request(&mut v4, 4, "g", None, -1, false, Some(&req)).unwrap();
    let mut v5 = BytesMut::new();
    encode_offset_fetch_request(&mut v5, 5, "g", None, -1, false, Some(&req)).unwrap();
    assert_eq!(&v1[..], REQ);
    assert_eq!(v1.as_ref(), v2.as_ref(), "v1 and v2 request bodies match");
    assert_eq!(v2.as_ref(), v3.as_ref(), "v2 and v3 request bodies match");
    assert_eq!(v3.as_ref(), v4.as_ref(), "v3 and v4 request bodies match");
    assert_eq!(v4.as_ref(), v5.as_ref(), "v4 and v5 request bodies match");
    let mut cur = v1.as_ref();
    let (gid, got, stable) = decode_offset_fetch_request(&mut cur, 1).unwrap();
    assert_eq!((gid.as_str(), stable), ("g", false));
    assert_eq!(got.as_deref(), Some(req.as_slice()));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let resp = vec![FetchedOffsetTopic {
        topic: "t".into(),
        partitions: vec![FetchedOffset {
            partition: 0,
            offset: 4,
            leader_epoch: 2,
            metadata: String::new(),
            error_code: 0,
        }],
    }];
    v1.clear();
    encode_offset_fetch_response(&mut v1, 1, "g", &resp, 0).unwrap();
    v2.clear();
    encode_offset_fetch_response(&mut v2, 2, "g", &resp, 0).unwrap();
    assert_ne!(
        v1.as_ref(),
        v2.as_ref(),
        "v2 response adds top-level ErrorCode"
    );
    let mut cur = v1.as_ref();
    let decoded = decode_offset_fetch_response(&mut cur, 1).unwrap();
    assert_eq!(decoded[0].partitions[0].leader_epoch, -1);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut cur = v2.as_ref();
    let decoded = decode_offset_fetch_response(&mut cur, 2).unwrap();
    assert_eq!(decoded[0].partitions[0].leader_epoch, -1);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    v3.clear();
    encode_offset_fetch_response(&mut v3, 3, "g", &resp, 0).unwrap();
    assert_ne!(v2.as_ref(), v3.as_ref(), "v3 response adds ThrottleTimeMs");
    v4.clear();
    encode_offset_fetch_response(&mut v4, 4, "g", &resp, 0).unwrap();
    assert_eq!(v3.as_ref(), v4.as_ref(), "v3 and v4 response bodies match");
    let mut cur = v4.as_ref();
    let decoded = decode_offset_fetch_response(&mut cur, 4).unwrap();
    assert_eq!(decoded[0].partitions[0].leader_epoch, -1);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    v5.clear();
    encode_offset_fetch_response(&mut v5, 5, "g", &resp, 0).unwrap();
    assert_ne!(
        v4.as_ref(),
        v5.as_ref(),
        "v5 response adds CommittedLeaderEpoch"
    );
    let mut cur = v5.as_ref();
    let decoded = decode_offset_fetch_response(&mut cur, 5).unwrap();
    assert_eq!(decoded[0].partitions[0].leader_epoch, 2);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    v1.clear();
    let err =
        encode_offset_fetch_request(&mut v1, 0, "g", None, -1, false, Some(&req)).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v0 is not spoken, got {err}"
    );
    assert_eq!(crate::protocol::api_keys::pick_version(1, 1, 1, 9), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 9, 1, 9), Some(9));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 1, 9), None);
    assert_eq!(crate::protocol::api_keys::pick_version(10, 10, 1, 9), None);
}
#[test]
fn offset_fetch_v6_roundtrip_reads_every_byte() {
    let req = offset_fetch_one_topic();
    let mut buf = BytesMut::new();
    encode_offset_fetch_request(&mut buf, 6, "g", None, -1, false, Some(&req)).unwrap();
    let mut cur = &buf[..];
    let (gid, got, stable) = decode_offset_fetch_request(&mut cur, 6).unwrap();
    assert_eq!((gid.as_str(), stable), ("g", false));
    assert_eq!(got, Some(req));
    assert!(
        cur.is_empty(),
        "v6 request must consume tagged fields; {} bytes left over",
        cur.len()
    );

    let resp = vec![FetchedOffsetTopic {
        topic: "t".into(),
        partitions: vec![FetchedOffset::new(0, 4, 0)],
    }];
    buf.clear();
    encode_offset_fetch_response(&mut buf, 6, "g", &resp, 0).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_offset_fetch_response(&mut cur, 6).unwrap();
    assert_eq!(decoded, resp);
    assert!(
        cur.is_empty(),
        "v6 response must consume tagged fields; {} bytes left over",
        cur.len()
    );
}
#[test]
fn offset_fetch_v6_request_matches_compact_layout() {
    // Compact "g", one topic "t" partition 0, tagged.
    const REQ: &[u8] = &[
        0x02, 0x67, 0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let req = offset_fetch_one_topic();
    let mut buf = BytesMut::new();
    encode_offset_fetch_request(&mut buf, 6, "g", None, -1, false, Some(&req)).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut v5 = BytesMut::new();
    encode_offset_fetch_request(&mut v5, 5, "g", None, -1, false, Some(&req)).unwrap();
    assert_ne!(&buf[..], &v5[..], "OffsetFetch v6 must not be classic v5");
    assert!(
        encode_offset_fetch_request(&mut BytesMut::new(), 0, "g", None, -1, false, Some(&req))
            .is_err(),
        "OffsetFetch v0 is not spoken"
    );
    assert!(
        encode_offset_fetch_request(&mut BytesMut::new(), 10, "g", None, -1, false, Some(&req))
            .is_err(),
        "OffsetFetch v10+ is not spoken"
    );
}
#[test]
fn offset_fetch_v7_sends_require_stable() {
    let req = offset_fetch_one_topic();
    let mut off = BytesMut::new();
    encode_offset_fetch_request(&mut off, 7, "g", None, -1, false, Some(&req)).unwrap();
    let mut on = BytesMut::new();
    encode_offset_fetch_request(&mut on, 7, "g", None, -1, true, Some(&req)).unwrap();
    assert_ne!(&off[..], &on[..], "RequireStable must change the v7 body");
    let mut cur = &on[..];
    let (_gid, _got, stable) = decode_offset_fetch_request(&mut cur, 7).unwrap();
    assert!(stable);
    assert!(cur.is_empty());
    // Compact "g", one topic "t" p0, RequireStable 1, tagged.
    const REQ: &[u8] = &[
        0x02, 0x67, 0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00,
    ];
    assert_eq!(&on[..], REQ);
}
#[test]
fn offset_fetch_v8_groups_roundtrip_reads_every_byte() {
    let req = offset_fetch_one_topic();
    let mut buf = BytesMut::new();
    encode_offset_fetch_request(&mut buf, 8, "g", None, -1, false, Some(&req)).unwrap();
    let mut cur = &buf[..];
    let (gid, got, stable) = decode_offset_fetch_request(&mut cur, 8).unwrap();
    assert_eq!((gid.as_str(), stable), ("g", false));
    assert_eq!(got, Some(req));
    assert!(
        cur.is_empty(),
        "v8 request must consume Groups tagged fields; {} bytes left over",
        cur.len()
    );
    // Compact Groups of 1 ("g"), one topic "t" p0, group tags, RequireStable 0, top tags.
    const REQ: &[u8] = &[
        0x02, 0x02, 0x67, 0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    assert_eq!(&buf[..], REQ);

    let resp = vec![FetchedOffsetTopic {
        topic: "t".into(),
        partitions: vec![FetchedOffset::new(0, 4, 0)],
    }];
    buf.clear();
    encode_offset_fetch_response(&mut buf, 8, "g", &resp, 0).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_offset_fetch_response(&mut cur, 8).unwrap();
    assert_eq!(decoded, resp);
    assert!(
        cur.is_empty(),
        "v8 response must consume Groups tagged fields; {} bytes left over",
        cur.len()
    );
}
#[test]
fn offset_fetch_v9_sends_member_id_and_epoch() {
    let req = offset_fetch_one_topic();
    let mut v8 = BytesMut::new();
    encode_offset_fetch_request(&mut v8, 8, "g", Some("m1"), 3, false, Some(&req)).unwrap();
    let mut v9 = BytesMut::new();
    encode_offset_fetch_request(&mut v9, 9, "g", Some("m1"), 3, false, Some(&req)).unwrap();
    assert_ne!(&v8[..], &v9[..], "v9 must write MemberId / MemberEpoch");
    let mut cur = &v9[..];
    let (gid, got, _stable) = decode_offset_fetch_request(&mut cur, 9).unwrap();
    assert_eq!(gid, "g");
    assert_eq!(got, Some(req));
    assert!(cur.is_empty());
    // Compact Groups of 1: "g", compact "m1", epoch 3, one topic "t" p0,
    // group tags, RequireStable 0, top tags.
    const REQ: &[u8] = &[
        0x02, 0x02, 0x67, 0x03, 0x6d, 0x31, 0x00, 0x00, 0x00, 0x03, 0x02, 0x02, 0x74, 0x02, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    assert_eq!(&v9[..], REQ);

    let resp = vec![FetchedOffsetTopic {
        topic: "t".into(),
        partitions: vec![FetchedOffset::new(0, 4, 0)],
    }];
    let mut r8 = BytesMut::new();
    encode_offset_fetch_response(&mut r8, 8, "g", &resp, 0).unwrap();
    let mut r9 = BytesMut::new();
    encode_offset_fetch_response(&mut r9, 9, "g", &resp, 0).unwrap();
    assert_eq!(&r8[..], &r9[..], "OffsetFetch v9 response matches v8");
}
#[test]
fn offset_fetch_null_topics_is_all_partitions() {
    let all = OffsetFetchGroup::new("g", None);
    let empty = OffsetFetchGroup::new("g", Some(Vec::new()));
    let one = OffsetFetchGroup::new("g", Some(offset_fetch_one_topic()));
    assert!(all.is_all_partitions());
    assert!(!empty.is_all_partitions());
    assert!(!one.is_all_partitions());

    let mut v1 = BytesMut::new();
    let err = encode_offset_fetch_request(&mut v1, 1, "g", None, -1, false, None).unwrap_err();
    assert!(
        matches!(err, Error::Unsupported(_)),
        "null Topics on v1 is Java UnsupportedVersionException, got {err}"
    );
    assert!(
        err.to_string().contains("v2 or newer"),
        "v1 Topics is not nullable, got {err}"
    );

    let mut v1_empty = BytesMut::new();
    encode_offset_fetch_request(&mut v1_empty, 1, "g", None, -1, false, Some(&[])).unwrap();
    let mut cur = v1_empty.as_ref();
    let (gid, got, stable) = decode_offset_fetch_request(&mut cur, 1).unwrap();
    assert_eq!((gid.as_str(), stable), ("g", false));
    assert_eq!(got, Some(Vec::new()));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut v2 = BytesMut::new();
    encode_offset_fetch_request(&mut v2, 2, "g", None, -1, false, None).unwrap();
    let mut cur = v2.as_ref();
    let (gid, got, stable) = decode_offset_fetch_request(&mut cur, 2).unwrap();
    assert_eq!((gid.as_str(), stable), ("g", false));
    assert_eq!(got, None);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    const V2: &[u8] = &[0x00, 0x01, 0x67, 0xFF, 0xFF, 0xFF, 0xFF];
    assert_eq!(&v2[..], V2);

    let mut v2_empty = BytesMut::new();
    encode_offset_fetch_request(&mut v2_empty, 2, "g", None, -1, false, Some(&[])).unwrap();
    let mut cur = v2_empty.as_ref();
    let (gid, got, stable) = decode_offset_fetch_request(&mut cur, 2).unwrap();
    assert_eq!((gid.as_str(), stable), ("g", false));
    assert_eq!(got, Some(Vec::new()));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_ne!(
        v2.as_ref(),
        v2_empty.as_ref(),
        "v2 null Topics (INT32 -1) differs from empty (INT32 0)"
    );

    let mut v8 = BytesMut::new();
    encode_offset_fetch_request(&mut v8, 8, "g", None, -1, false, None).unwrap();
    let mut cur = v8.as_ref();
    let (gid, got, stable) = decode_offset_fetch_request(&mut cur, 8).unwrap();
    assert_eq!((gid.as_str(), stable), ("g", false));
    assert_eq!(got, None);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    const V8: &[u8] = &[0x02, 0x02, 0x67, 0x00, 0x00, 0x00, 0x00];
    assert_eq!(&v8[..], V8);

    let mut v8_empty = BytesMut::new();
    encode_offset_fetch_request(&mut v8_empty, 8, "g", None, -1, false, Some(&[])).unwrap();
    let mut cur = v8_empty.as_ref();
    let (gid, got, stable) = decode_offset_fetch_request(&mut cur, 8).unwrap();
    assert_eq!((gid.as_str(), stable), ("g", false));
    assert_eq!(got, Some(Vec::new()));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_ne!(
        v8.as_ref(),
        v8_empty.as_ref(),
        "v8 null Topics (compact 0x00) differs from empty (compact 0x01)"
    );

    let mut v9 = BytesMut::new();
    encode_offset_fetch_request(&mut v9, 9, "g", None, -1, false, None).unwrap();
    let mut cur = v9.as_ref();
    let (gid, got, stable) = decode_offset_fetch_request(&mut cur, 9).unwrap();
    assert_eq!((gid.as_str(), stable), ("g", false));
    assert_eq!(got, None);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut v9_empty = BytesMut::new();
    encode_offset_fetch_request(&mut v9_empty, 9, "g", None, -1, false, Some(&[])).unwrap();
    let mut cur = v9_empty.as_ref();
    let (gid, got, stable) = decode_offset_fetch_request(&mut cur, 9).unwrap();
    assert_eq!((gid.as_str(), stable), ("g", false));
    assert_eq!(got, Some(Vec::new()));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_ne!(
        v9.as_ref(),
        v9_empty.as_ref(),
        "v9 null Topics differs from empty"
    );
}
#[test]
fn offset_fetch_group_ids_to_partitions_matches_java() {
    // Java OffsetFetchRequest.groupIdsToPartitions: each group id maps
    // to that group's (topic, partition) list. Null Topics is null.
    // Empty Topics is empty, not all partitions. Later groups
    // overwrite the same id (HashMap.put).
    assert!(OffsetFetchRequest::group_ids_to_partitions(&[]).is_empty());
    let all = OffsetFetchGroup::new("all", None);
    let empty = OffsetFetchGroup::new("empty", Some(Vec::new()));
    let one = OffsetFetchGroup::new("g", Some(offset_fetch_one_topic()));
    assert_eq!(
        OffsetFetchRequest::group_ids_to_partitions(&[all, empty, one]),
        HashMap::from([
            ("all".into(), None),
            ("empty".into(), Some(Vec::new())),
            ("g".into(), Some(vec![("t".into(), 0)])),
        ])
    );
    let first = OffsetFetchGroup::new("g", Some(offset_fetch_one_topic()));
    let second = OffsetFetchGroup::new(
        "g",
        Some(vec![OffsetFetchTopic {
            topic: "b".into(),
            partitions: vec![1, 2],
        }]),
    );
    let other = OffsetFetchGroup::new(
        "h",
        Some(vec![OffsetFetchTopic {
            topic: "c".into(),
            partitions: vec![3],
        }]),
    );
    let two = vec![first, second, other];
    assert_eq!(
        OffsetFetchRequest::group_ids_to_partitions(&two),
        HashMap::from([
            ("g".into(), Some(vec![("b".into(), 1), ("b".into(), 2)])),
            ("h".into(), Some(vec![("c".into(), 3)])),
        ])
    );
    let mut buf = BytesMut::new();
    encode_offset_fetch_groups_request(&mut buf, 8, &two, false).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, stable) = decode_offset_fetch_groups_request(&mut cur, 8).unwrap();
    assert!(!stable);
    assert_eq!(decoded, two);
    assert_eq!(
        OffsetFetchRequest::group_ids_to_partitions(&decoded),
        OffsetFetchRequest::group_ids_to_partitions(&two)
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_offset_fetch_groups_request(&mut buf, 9, &two, false).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, stable) = decode_offset_fetch_groups_request(&mut cur, 9).unwrap();
    assert!(!stable);
    assert_eq!(decoded, two);
    assert_eq!(
        OffsetFetchRequest::group_ids_to_partitions(&decoded),
        OffsetFetchRequest::group_ids_to_partitions(&two)
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_fetch_group_ids_to_topics_matches_java() {
    // Java OffsetFetchRequest.groupIdsToTopics: each group id maps
    // to that group's Topics list as-is. Null Topics is null. Empty
    // Topics is empty, not all partitions. Later groups overwrite
    // the same id (HashMap.put). Distinct from groupIdsToPartitions,
    // which flattens.
    assert!(OffsetFetchRequest::group_ids_to_topics(&[]).is_empty());
    let all = OffsetFetchGroup::new("all", None);
    let empty = OffsetFetchGroup::new("empty", Some(Vec::new()));
    let one = OffsetFetchGroup::new("g", Some(offset_fetch_one_topic()));
    assert_eq!(
        OffsetFetchRequest::group_ids_to_topics(&[all, empty, one]),
        HashMap::from([
            ("all".into(), None),
            ("empty".into(), Some(Vec::new())),
            ("g".into(), Some(offset_fetch_one_topic())),
        ])
    );
    let first = OffsetFetchGroup::new("g", Some(offset_fetch_one_topic()));
    let second = OffsetFetchGroup::new(
        "g",
        Some(vec![OffsetFetchTopic {
            topic: "b".into(),
            partitions: vec![1, 2],
        }]),
    );
    let other = OffsetFetchGroup::new(
        "h",
        Some(vec![OffsetFetchTopic {
            topic: "c".into(),
            partitions: vec![3],
        }]),
    );
    let two = vec![first, second, other];
    assert_eq!(
        OffsetFetchRequest::group_ids_to_topics(&two),
        HashMap::from([
            (
                "g".into(),
                Some(vec![OffsetFetchTopic {
                    topic: "b".into(),
                    partitions: vec![1, 2],
                }])
            ),
            (
                "h".into(),
                Some(vec![OffsetFetchTopic {
                    topic: "c".into(),
                    partitions: vec![3],
                }])
            ),
        ])
    );
    assert_eq!(
        OffsetFetchRequest::group_ids_to_partitions(&two)
            .get("g")
            .cloned()
            .flatten(),
        Some(vec![("b".into(), 1), ("b".into(), 2)])
    );
    let mut buf = BytesMut::new();
    encode_offset_fetch_groups_request(&mut buf, 8, &two, false).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, stable) = decode_offset_fetch_groups_request(&mut cur, 8).unwrap();
    assert!(!stable);
    assert_eq!(decoded, two);
    assert_eq!(
        OffsetFetchRequest::group_ids_to_topics(&decoded),
        OffsetFetchRequest::group_ids_to_topics(&two)
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_offset_fetch_groups_request(&mut buf, 9, &two, false).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, stable) = decode_offset_fetch_groups_request(&mut cur, 9).unwrap();
    assert!(!stable);
    assert_eq!(decoded, two);
    assert_eq!(
        OffsetFetchRequest::group_ids_to_topics(&decoded),
        OffsetFetchRequest::group_ids_to_topics(&two)
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_fetch_group_ids_matches_java() {
    // Java OffsetFetchRequest.groupIds: stream GroupId into a List.
    // Duplicate ids are kept. Distinct from groupIdsToTopics, which
    // HashMap.put overwrites the same id.
    assert!(OffsetFetchRequest::group_ids(&[]).is_empty());
    let first = OffsetFetchGroup::new("g", Some(offset_fetch_one_topic()));
    let second = OffsetFetchGroup::new(
        "g",
        Some(vec![OffsetFetchTopic {
            topic: "b".into(),
            partitions: vec![1],
        }]),
    );
    let other = OffsetFetchGroup::new("h", None);
    let groups = vec![first, second, other];
    assert_eq!(
        OffsetFetchRequest::group_ids(&groups),
        ["g".to_string(), "g".to_string(), "h".to_string()]
    );
    assert_eq!(OffsetFetchRequest::group_ids_to_topics(&groups).len(), 2);
    let mut buf = BytesMut::new();
    encode_offset_fetch_groups_request(&mut buf, 8, &groups, false).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, stable) = decode_offset_fetch_groups_request(&mut cur, 8).unwrap();
    assert!(!stable);
    assert_eq!(decoded, groups);
    assert_eq!(
        OffsetFetchRequest::group_ids(&decoded),
        OffsetFetchRequest::group_ids(&groups)
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_offset_fetch_groups_request(&mut buf, 9, &groups, false).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, stable) = decode_offset_fetch_groups_request(&mut cur, 9).unwrap();
    assert!(!stable);
    assert_eq!(decoded, groups);
    assert_eq!(
        OffsetFetchRequest::group_ids(&decoded),
        OffsetFetchRequest::group_ids(&groups)
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_fetch_partitions_matches_java() {
    // Java OffsetFetchRequest.partitions: null Topics is null. Otherwise
    // each (topic, partition) in request order. Duplicate pairs are
    // kept (ArrayList).
    assert_eq!(OffsetFetchRequest::partitions(None), None);
    assert_eq!(OffsetFetchRequest::partitions(Some(&[])), Some(Vec::new()));
    let one = offset_fetch_one_topic();
    assert_eq!(
        OffsetFetchRequest::partitions(Some(&one)),
        Some(vec![("t".into(), 0)])
    );
    let two = [
        OffsetFetchTopic {
            topic: "a".into(),
            partitions: vec![0, 1],
        },
        OffsetFetchTopic {
            topic: "b".into(),
            partitions: vec![2],
        },
    ];
    assert_eq!(
        OffsetFetchRequest::partitions(Some(&two)),
        Some(vec![("a".into(), 0), ("a".into(), 1), ("b".into(), 2),])
    );
    let mut buf = BytesMut::new();
    encode_offset_fetch_request(&mut buf, 2, "g", None, -1, false, Some(&two)).unwrap();
    let mut cur = buf.as_ref();
    let (_gid, decoded, stable) = decode_offset_fetch_request(&mut cur, 2).unwrap();
    assert!(!stable);
    assert_eq!(decoded.as_deref(), Some(two.as_slice()));
    assert_eq!(
        OffsetFetchRequest::partitions(decoded.as_deref()),
        OffsetFetchRequest::partitions(Some(&two))
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_offset_fetch_request(&mut buf, 7, "g", None, -1, false, Some(&two)).unwrap();
    let mut cur = buf.as_ref();
    let (_gid, decoded, stable) = decode_offset_fetch_request(&mut cur, 7).unwrap();
    assert!(!stable);
    assert_eq!(decoded.as_deref(), Some(two.as_slice()));
    assert_eq!(
        OffsetFetchRequest::partitions(decoded.as_deref()),
        OffsetFetchRequest::partitions(Some(&two))
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_offset_fetch_request(&mut buf, 2, "g", None, -1, false, None).unwrap();
    let mut cur = buf.as_ref();
    let (_gid, decoded, _stable) = decode_offset_fetch_request(&mut cur, 2).unwrap();
    assert_eq!(OffsetFetchRequest::partitions(decoded.as_deref()), None);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_fetch_from_partitions_matches_java() {
    // Java OffsetFetchRequest.Builder Topics from a partition list:
    // null is ALL_TOPIC_PARTITIONS. HashMap.getOrDefault by topic
    // name, then partitionIndexes().add. Empty list is empty Topics,
    // not all partitions. A later entry for the same name appends
    // even when another topic sits between. Duplicate partitions
    // for the same pair are kept (ArrayList).
    assert_eq!(
        OffsetFetchRequest::from_partitions(None::<std::iter::Empty<(&str, i32)>>),
        None
    );
    assert_eq!(
        OffsetFetchRequest::from_partitions(Some(std::iter::empty::<(&str, i32)>())),
        Some(Vec::new())
    );
    let grouped = OffsetFetchRequest::from_partitions(Some([("a", 0), ("b", 2), ("a", 1)]));
    assert_eq!(
        grouped,
        Some(vec![
            OffsetFetchTopic {
                topic: "a".into(),
                partitions: vec![0, 1],
            },
            OffsetFetchTopic {
                topic: "b".into(),
                partitions: vec![2],
            },
        ])
    );
    let dup = OffsetFetchRequest::from_partitions(Some([("t", 0), ("t", 0)]));
    assert_eq!(
        dup,
        Some(vec![OffsetFetchTopic {
            topic: "t".into(),
            partitions: vec![0, 0],
        }])
    );
    let grouped = grouped.expect("grouped topics");
    let mut buf = BytesMut::new();
    encode_offset_fetch_request(&mut buf, 2, "g", None, -1, false, Some(&grouped)).unwrap();
    let mut cur = buf.as_ref();
    let (_gid, decoded, stable) = decode_offset_fetch_request(&mut cur, 2).unwrap();
    assert!(!stable);
    assert_eq!(decoded.as_deref(), Some(grouped.as_slice()));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_offset_fetch_request(&mut buf, 7, "g", None, -1, false, Some(&grouped)).unwrap();
    let mut cur = buf.as_ref();
    let (_gid, decoded, stable) = decode_offset_fetch_request(&mut cur, 7).unwrap();
    assert!(!stable);
    assert_eq!(decoded.as_deref(), Some(grouped.as_slice()));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_offset_fetch_request(&mut buf, 2, "g", None, -1, false, None).unwrap();
    let mut cur = buf.as_ref();
    let (_gid, decoded, _stable) = decode_offset_fetch_request(&mut cur, 2).unwrap();
    assert_eq!(decoded, None);
    assert_eq!(
        OffsetFetchRequest::from_partitions(None::<std::iter::Empty<(&str, i32)>>),
        None
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_fetch_request_for_group_matches_java() {
    // Java 4.0 OffsetFetchRequest.Builder(String groupId, String memberId, int
    // memberEpoch, boolean requireStable, List partitions, boolean
    // throwOnFetchStableOffsetsUnsupported): Groups is a singleton; Topics from
    // the partition list; MemberId / MemberEpoch from the arguments; RequireStable
    // from the argument. The four-argument Builder is this helper with MemberId
    // null and MemberEpoch -1.
    let (empty, empty_stable) = OffsetFetchRequest::for_group(
        "g",
        None,
        -1,
        false,
        Some(std::iter::empty::<(&str, i32)>()),
    );
    assert_eq!(empty, OffsetFetchGroup::new("g", Some(Vec::new())));
    assert!(!empty_stable);
    check_offset_fetch_for_group(1, &empty, empty_stable);
    check_offset_fetch_for_group(7, &empty, empty_stable);
    check_offset_fetch_for_group(9, &empty, empty_stable);

    let (all, all_stable) =
        OffsetFetchRequest::for_group("g", None, -1, true, None::<std::iter::Empty<(&str, i32)>>);
    assert_eq!(all, OffsetFetchGroup::new("g", None));
    assert!(all_stable);
    check_offset_fetch_for_group(2, &all, all_stable);
    check_offset_fetch_for_group(7, &all, all_stable);
    check_offset_fetch_for_group(9, &all, all_stable);

    let (grouped, grouped_stable) =
        OffsetFetchRequest::for_group("g", None, -1, false, Some([("a", 0), ("b", 2), ("a", 1)]));
    assert_eq!(
        grouped.topics,
        OffsetFetchRequest::from_partitions(Some([("a", 0), ("b", 2), ("a", 1)]))
    );
    assert!(!grouped_stable);
    check_offset_fetch_for_group(1, &grouped, grouped_stable);
    check_offset_fetch_for_group(7, &grouped, grouped_stable);
    check_offset_fetch_for_group(9, &grouped, grouped_stable);

    let (with_member, member_stable) =
        OffsetFetchRequest::for_group("g", Some("m".into()), 3, true, Some([("t", 0)]));
    assert_eq!(with_member.group_id, "g");
    assert_eq!(with_member.member_id.as_deref(), Some("m"));
    assert_eq!(with_member.member_epoch, 3);
    assert!(member_stable);
    check_offset_fetch_for_group(1, &with_member, member_stable);
    check_offset_fetch_for_group(7, &with_member, member_stable);
    check_offset_fetch_for_group(9, &with_member, member_stable);
}
fn check_offset_fetch_for_group(version: i16, group: &OffsetFetchGroup, require_stable: bool) {
    let mut buf = BytesMut::new();
    encode_offset_fetch_request(
        &mut buf,
        version,
        &group.group_id,
        group.member_id.as_deref(),
        group.member_epoch,
        require_stable,
        group.topics.as_deref(),
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (decoded, got_stable) = decode_offset_fetch_groups_request(&mut cur, version).unwrap();
    let got = decoded.first().expect("singleton Groups");
    assert_eq!(got.group_id, group.group_id);
    assert_eq!(got.topics, group.topics);
    if version >= 9 {
        assert_eq!(got.member_id, group.member_id);
        assert_eq!(got.member_epoch, group.member_epoch);
    } else {
        assert!(got.member_id.is_none());
        assert_eq!(got.member_epoch, -1);
    }
    if version >= 7 {
        assert_eq!(got_stable, require_stable);
    } else {
        assert!(!got_stable);
    }
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_fetch_request_for_groups_matches_java() {
    // Java 4.0 OffsetFetchRequest.Builder(Map groupIdToTopicPartitionMap, boolean
    // requireStable, boolean throwOnFetchStableOffsetsUnsupported): one group per
    // map entry; Topics from the partition list; null list is all partitions;
    // MemberId null / MemberEpoch -1; RequireStable from the argument.
    let (empty, empty_stable) = OffsetFetchRequest::for_groups(
        std::iter::empty::<(&str, Option<Vec<(&str, i32)>>)>(),
        false,
    );
    assert!(empty.is_empty());
    assert!(!empty_stable);
    check_offset_fetch_for_groups(8, &empty, empty_stable);
    check_offset_fetch_for_groups(9, &empty, empty_stable);

    let (one, one_stable) =
        OffsetFetchRequest::for_groups([("g", Some(vec![("a", 0), ("b", 2), ("a", 1)]))], false);
    assert_eq!(one.len(), 1);
    let one_group = one.first().expect("one group");
    assert_eq!(one_group.group_id, "g");
    assert!(one_group.member_id.is_none());
    assert_eq!(one_group.member_epoch, -1);
    assert_eq!(
        one_group.topics,
        OffsetFetchRequest::from_partitions(Some([("a", 0), ("b", 2), ("a", 1)]))
    );
    assert!(!one_stable);
    check_offset_fetch_for_groups(8, &one, one_stable);
    check_offset_fetch_for_groups(9, &one, one_stable);

    let (all, all_stable) = OffsetFetchRequest::for_groups([("g", None::<Vec<(&str, i32)>>)], true);
    assert_eq!(all, vec![OffsetFetchGroup::new("g", None)]);
    assert!(all_stable);
    check_offset_fetch_for_groups(8, &all, all_stable);
    check_offset_fetch_for_groups(9, &all, all_stable);

    let (two, two_stable) = OffsetFetchRequest::for_groups(
        [("g", Some(vec![("t", 0)])), ("h", None::<Vec<(&str, i32)>>)],
        false,
    );
    assert_eq!(
        two,
        vec![
            OffsetFetchGroup::new("g", OffsetFetchRequest::from_partitions(Some([("t", 0)]))),
            OffsetFetchGroup::new("h", None),
        ]
    );
    assert!(!two_stable);
    check_offset_fetch_for_groups(8, &two, two_stable);
    check_offset_fetch_for_groups(9, &two, two_stable);
}
fn check_offset_fetch_for_groups(version: i16, groups: &[OffsetFetchGroup], require_stable: bool) {
    let mut buf = BytesMut::new();
    encode_offset_fetch_groups_request(&mut buf, version, groups, require_stable).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, got_stable) = decode_offset_fetch_groups_request(&mut cur, version).unwrap();
    assert_eq!(decoded, groups);
    assert_eq!(got_stable, require_stable);
    for group in &decoded {
        assert!(group.member_id.is_none());
        assert_eq!(group.member_epoch, -1);
    }
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_fetch_request_build_matches_java() {
    assert!(!OffsetFetchRequest::build(6, false, true).unwrap());
    assert!(!OffsetFetchRequest::build(6, true, false).unwrap());
    assert!(OffsetFetchRequest::build(7, true, true).unwrap());
    assert!(OffsetFetchRequest::build(7, true, false).unwrap());
    assert!(!OffsetFetchRequest::build(7, false, true).unwrap());
    let v6 = OffsetFetchRequest::build(6, true, true).unwrap_err();
    assert!(
        matches!(v6, Error::Unsupported(_)),
        "v6 requireStable with throwOnFetchStableOffsetsUnsupported is Java UnsupportedVersionException, got {v6}"
    );
    assert!(
        v6.to_string()
            .contains("doesn't support requireStable flag on version 6"),
        "got {v6}"
    );
    let req = offset_fetch_one_topic();
    encode_offset_fetch_request(&mut BytesMut::new(), 6, "g", None, -1, true, Some(&req)).unwrap();
    assert!(
        OffsetFetchRequest::build(6, true, true).is_err(),
        "encode omits RequireStable below v7; Builder.build rejects it when throwOnFetchStableOffsetsUnsupported"
    );

    for version in [7_i16, 8] {
        assert!(OffsetFetchRequest::build(version, true, false).unwrap());
        let mut buf = BytesMut::new();
        encode_offset_fetch_request(&mut buf, version, "g", None, -1, true, Some(&req)).unwrap();
        let mut cur = buf.as_ref();
        let (_gid, decoded, stable) = decode_offset_fetch_request(&mut cur, version).unwrap();
        assert!(stable);
        assert_eq!(decoded.as_deref(), Some(req.as_slice()));
        assert!(
            !cur.has_remaining(),
            "OffsetFetch v{version} Builder.build {} bytes left over",
            cur.remaining()
        );
    }
    for version in [1_i16, 6, 7, 9] {
        assert!(!OffsetFetchRequest::build(version, false, false).unwrap());
        let mut buf = BytesMut::new();
        encode_offset_fetch_request(&mut buf, version, "g", None, -1, false, Some(&req)).unwrap();
        let mut cur = buf.as_ref();
        let (_gid, decoded, stable) = decode_offset_fetch_request(&mut cur, version).unwrap();
        assert!(!stable);
        assert_eq!(decoded.as_deref(), Some(req.as_slice()));
        assert!(
            !cur.has_remaining(),
            "OffsetFetch v{version} Builder.build empty {} bytes left over",
            cur.remaining()
        );
    }
}
#[test]
fn offset_fetch_request_groups_matches_java() {
    // Java OffsetFetchRequest.groups: v8+ is data.groups() as-is.
    // Below v8 is always a singleton from old GroupId / Topics (member
    // id null / epoch -1). Empty Groups below v8 is still that
    // singleton. Extra groups below v8 are dropped.
    assert!(OffsetFetchRequest::groups(8, &[]).is_empty());
    let empty_v7 = OffsetFetchRequest::groups(7, &[]);
    assert_eq!(empty_v7, vec![OffsetFetchGroup::new("", None)]);
    assert_eq!(OffsetFetchRequest::group_ids(&[]).len(), 0);

    let first = OffsetFetchGroup {
        group_id: "g".into(),
        member_id: Some("m1".into()),
        member_epoch: 3,
        topics: Some(offset_fetch_one_topic()),
    };
    let second = OffsetFetchGroup::new("h", None);
    let two = vec![first.clone(), second.clone()];
    let v8 = OffsetFetchRequest::groups(8, &two);
    assert_eq!(v8, two);
    assert_eq!(v8.first().and_then(|g| g.member_id.as_deref()), Some("m1"));
    let v7 = OffsetFetchRequest::groups(7, &two);
    assert_eq!(v7.len(), 1);
    let v7_one = v7.first().expect("v7 singleton");
    assert_eq!(v7_one.group_id, "g");
    assert_eq!(v7_one.member_id, None);
    assert_eq!(v7_one.member_epoch, -1);
    assert_eq!(v7_one.topics, Some(offset_fetch_one_topic()));
    assert_eq!(OffsetFetchRequest::group_ids(&two).len(), 2);

    let req = offset_fetch_one_topic();
    for version in [7_i16, 8] {
        let grouped = OffsetFetchRequest::groups(
            version,
            std::slice::from_ref(&OffsetFetchGroup::new("g", Some(req.clone()))),
        );
        assert_eq!(grouped.len(), 1);
        let mut buf = BytesMut::new();
        encode_offset_fetch_request(&mut buf, version, "g", None, -1, false, Some(&req)).unwrap();
        let mut cur = buf.as_ref();
        let (_gid, decoded, stable) = decode_offset_fetch_request(&mut cur, version).unwrap();
        assert!(!stable);
        assert_eq!(decoded.as_deref(), Some(req.as_slice()));
        assert!(
            !cur.has_remaining(),
            "OffsetFetch v{version} groups {} bytes left over",
            cur.remaining()
        );
    }
    for version in [8_i16, 9] {
        let grouped = OffsetFetchRequest::groups(version, &[]);
        assert!(grouped.is_empty());
        let mut buf = BytesMut::new();
        encode_offset_fetch_groups_request(&mut buf, version, &[], false).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, stable) = decode_offset_fetch_groups_request(&mut cur, version).unwrap();
        assert!(!stable);
        assert!(decoded.is_empty());
        assert!(
            !cur.has_remaining(),
            "OffsetFetch v{version} groups empty {} bytes left over",
            cur.remaining()
        );
    }
    for version in [2_i16, 7] {
        let grouped = OffsetFetchRequest::groups(version, &[]);
        assert_eq!(grouped, vec![OffsetFetchGroup::new("", None)]);
        let mut buf = BytesMut::new();
        encode_offset_fetch_request(&mut buf, version, "", None, -1, false, None).unwrap();
        let mut cur = buf.as_ref();
        let (gid, decoded, stable) = decode_offset_fetch_request(&mut cur, version).unwrap();
        assert!(!stable);
        assert_eq!(gid, "");
        assert_eq!(decoded, None);
        assert!(
            !cur.has_remaining(),
            "OffsetFetch v{version} groups singleton {} bytes left over",
            cur.remaining()
        );
    }
}
#[test]
fn offset_fetch_request_is_all_partitions_for_group_matches_java() {
    // Java OffsetFetchRequest.isAllPartitionsForGroup: first matching
    // GroupId (stream.filter then List.get(0)). Missing group is
    // IndexOutOfBoundsException. Duplicate ids keep the first.
    // None Topics is every committed partition.
    let missing = OffsetFetchRequest::is_all_partitions_for_group(&[], "g").unwrap_err();
    assert!(
        missing.to_string().contains("no group named g"),
        "empty Groups is Java IndexOutOfBoundsException, got {missing}"
    );
    let named = OffsetFetchGroup::new("g", Some(offset_fetch_one_topic()));
    let all = OffsetFetchGroup::new("g", None);
    let other = OffsetFetchGroup::new("h", None);
    assert!(
        !OffsetFetchRequest::is_all_partitions_for_group(std::slice::from_ref(&named), "g")
            .unwrap()
    );
    assert!(
        OffsetFetchRequest::is_all_partitions_for_group(std::slice::from_ref(&all), "g").unwrap()
    );
    assert!(
        OffsetFetchRequest::is_all_partitions_for_group(&[named.clone(), other.clone()], "h")
            .unwrap()
    );
    assert!(
        !OffsetFetchRequest::is_all_partitions_for_group(&[named.clone(), all.clone()], "g")
            .unwrap(),
        "duplicate GroupId keeps the first (Some Topics, not later None)"
    );
    let empty_topics = OffsetFetchGroup::new("g", Some(Vec::new()));
    assert!(
        !OffsetFetchRequest::is_all_partitions_for_group(std::slice::from_ref(&empty_topics), "g")
            .unwrap(),
        "Some empty is not all partitions"
    );
    let unknown =
        OffsetFetchRequest::is_all_partitions_for_group(std::slice::from_ref(&named), "nope")
            .unwrap_err();
    assert!(
        unknown.to_string().contains("no group named nope"),
        "got {unknown}"
    );

    for version in [8_i16, 9] {
        let groups = [named.clone(), other.clone()];
        assert!(!OffsetFetchRequest::is_all_partitions_for_group(&groups, "g").unwrap());
        assert!(OffsetFetchRequest::is_all_partitions_for_group(&groups, "h").unwrap());
        let mut buf = BytesMut::new();
        encode_offset_fetch_groups_request(&mut buf, version, &groups, false).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, stable) = decode_offset_fetch_groups_request(&mut cur, version).unwrap();
        assert!(!stable);
        assert_eq!(
            OffsetFetchRequest::is_all_partitions_for_group(&decoded, "g").unwrap(),
            OffsetFetchRequest::is_all_partitions_for_group(&groups, "g").unwrap()
        );
        assert!(
            !cur.has_remaining(),
            "OffsetFetch v{version} isAllPartitionsForGroup {} bytes left over",
            cur.remaining()
        );
    }
    for version in [8_i16, 9] {
        let mut buf = BytesMut::new();
        encode_offset_fetch_groups_request(&mut buf, version, &[], false).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, stable) = decode_offset_fetch_groups_request(&mut cur, version).unwrap();
        assert!(!stable);
        assert!(decoded.is_empty());
        let empty_err = OffsetFetchRequest::is_all_partitions_for_group(&decoded, "g").unwrap_err();
        assert!(
            empty_err.to_string().contains("no group named g"),
            "got {empty_err}"
        );
        assert!(
            !cur.has_remaining(),
            "OffsetFetch v{version} isAllPartitionsForGroup empty {} bytes left over",
            cur.remaining()
        );
    }
}
#[test]
fn offset_fetch_request_error_response_matches_java() {
    // Java OffsetFetchRequest.getErrorResponse: v1 fills unique
    // partitions from &data.topics (null is NPE). v2–v7 omit
    // partitions. Below v8 is the groups() singleton. v8+ unique
    // GroupId (HashMap.put); error_results keeps duplicates.
    let named = OffsetFetchGroup::new("g", Some(offset_fetch_one_topic()));
    let all = OffsetFetchGroup::new("g", None);
    let extra = OffsetFetchGroup::new("h", None);
    let null_v1 =
        OffsetFetchRequest::error_response(1, std::slice::from_ref(&all), 16).unwrap_err();
    assert!(
        null_v1.to_string().contains("null Topics"),
        "v1 null Topics is Java NullPointerException, got {null_v1}"
    );

    let v1 = OffsetFetchRequest::error_response(1, std::slice::from_ref(&named), 16).unwrap();
    assert_eq!(
        v1,
        vec![OffsetFetchGroupResult {
            group_id: "g".into(),
            topics: vec![FetchedOffsetTopic {
                topic: "t".into(),
                partitions: vec![FetchedOffset::error(0, 16)],
            }],
            error_code: 16,
        }]
    );
    let dup_part = OffsetFetchTopic {
        topic: "t".into(),
        partitions: vec![0, 0, 1],
    };
    let v1_dup = OffsetFetchRequest::error_response(
        1,
        std::slice::from_ref(&OffsetFetchGroup::new("g", Some(vec![dup_part.clone()]))),
        16,
    )
    .unwrap();
    assert_eq!(
        v1_dup.first().map(|g| g.topics.as_slice()),
        Some(
            [FetchedOffsetTopic {
                topic: "t".into(),
                partitions: vec![FetchedOffset::error(0, 16), FetchedOffset::error(1, 16)],
            }]
            .as_slice()
        ),
        "v1 duplicate (topic, partition) is unique"
    );
    assert_eq!(
        OffsetFetchTopic {
            topic: "t".into(),
            partitions: vec![0, 0, 1],
        }
        .error_result(1, 16)
        .partitions
        .len(),
        3,
        "error_result keeps duplicate partitions"
    );
    let v1_drop =
        OffsetFetchRequest::error_response(1, &[named.clone(), extra.clone()], 16).unwrap();
    assert_eq!(v1_drop.len(), 1, "below v8 extra groups are dropped");

    let v2 = OffsetFetchRequest::error_response(2, std::slice::from_ref(&named), 16).unwrap();
    assert_eq!(v2, vec![OffsetFetchGroupResult::error("g", 16)]);
    assert!(v2.first().is_some_and(|g| g.topics.is_empty()));
    let v2_all = OffsetFetchRequest::error_response(2, std::slice::from_ref(&all), 16).unwrap();
    assert_eq!(v2_all, vec![OffsetFetchGroupResult::error("g", 16)]);

    let v8 = OffsetFetchRequest::error_response(8, &[named.clone(), extra.clone()], 16).unwrap();
    assert_eq!(
        v8,
        vec![
            OffsetFetchGroupResult::error("g", 16),
            OffsetFetchGroupResult::error("h", 16),
        ]
    );
    let dup_id = OffsetFetchRequest::error_response(8, &[named.clone(), all.clone()], 16).unwrap();
    assert_eq!(
        dup_id,
        vec![OffsetFetchGroupResult::error("g", 16)],
        "v8+ duplicate GroupId is unique"
    );
    assert_eq!(
        OffsetFetchGroup::error_results(&[named.clone(), all.clone()], 16).len(),
        2,
        "error_results keeps duplicate ids"
    );
    assert!(OffsetFetchRequest::error_response(8, &[], 16)
        .unwrap()
        .is_empty());

    for version in [1_i16, 2, 7] {
        let got =
            OffsetFetchRequest::error_response(version, std::slice::from_ref(&named), 16).unwrap();
        let mut buf = BytesMut::new();
        encode_offset_fetch_groups_response(&mut buf, version, &got).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, version).unwrap();
        if version < 2 {
            assert_eq!(
                decoded.first().map(|g| g.topics.as_slice()),
                got.first().map(|g| g.topics.as_slice())
            );
            assert_eq!(
                decoded.first().map(|g| g.error_code),
                Some(0),
                "v1 has no top-level ErrorCode on the wire"
            );
        } else {
            assert_eq!(
                decoded.first().map(|g| g.error_code),
                got.first().map(|g| g.error_code)
            );
            assert!(
                decoded.first().is_some_and(|g| g.topics.is_empty()),
                "v2–v7 omit partitions"
            );
            assert_eq!(
                decoded.first().map(|g| g.group_id.as_str()),
                Some(""),
                "v1–v7 have no Groups on the wire"
            );
        }
        assert!(
            !cur.has_remaining(),
            "OffsetFetch v{version} Request.getErrorResponse {} bytes left over",
            cur.remaining()
        );
    }
    for version in [8_i16, 9] {
        let got = OffsetFetchRequest::error_response(version, &[named.clone(), extra.clone()], 16)
            .unwrap();
        let mut buf = BytesMut::new();
        encode_offset_fetch_groups_response(&mut buf, version, &got).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, version).unwrap();
        assert_eq!(decoded, got);
        assert!(
            !cur.has_remaining(),
            "OffsetFetch v{version} Request.getErrorResponse {} bytes left over",
            cur.remaining()
        );
    }
    for version in [8_i16, 9] {
        let got = OffsetFetchRequest::error_response(version, &[], 16).unwrap();
        assert!(got.is_empty());
        let mut buf = BytesMut::new();
        encode_offset_fetch_groups_response(&mut buf, version, &got).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, version).unwrap();
        assert!(decoded.is_empty());
        assert!(
            !cur.has_remaining(),
            "OffsetFetch v{version} Request.getErrorResponse empty {} bytes left over",
            cur.remaining()
        );
    }
}
#[test]
fn offset_fetch_group_error_result_reads_every_byte() {
    let topic = OffsetFetchTopic {
        topic: "t".into(),
        partitions: vec![0, 3],
    };
    let groups = [
        OffsetFetchGroup::new("a", Some(vec![topic.clone()])),
        OffsetFetchGroup::new("b", Some(vec![topic])),
    ];
    let err = OffsetFetchGroup::error_results(&groups, crate::error::NOT_COORDINATOR);
    assert_eq!(
        err,
        vec![
            OffsetFetchGroupResult::error("a", crate::error::NOT_COORDINATOR),
            OffsetFetchGroupResult::error("b", crate::error::NOT_COORDINATOR),
        ]
    );
    assert!(
        err.iter().all(|g| g.topics.is_empty()),
        "v8+ getErrorResponse does not copy request partitions"
    );
    assert_eq!(
        groups
            .first()
            .map(|g| g.error_result(crate::error::NOT_COORDINATOR)),
        err.first().cloned()
    );

    for version in [8, 9] {
        let mut buf = BytesMut::new();
        encode_offset_fetch_groups_response(&mut buf, version, &err).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }

    let mut v8 = BytesMut::new();
    encode_offset_fetch_groups_response(&mut v8, 8, &err).unwrap();
    let mut v9 = BytesMut::new();
    encode_offset_fetch_groups_response(&mut v9, 9, &err).unwrap();
    assert_eq!(&v8[..], &v9[..], "OffsetFetch v9 response matches v8");
    // Throttle 0, compact Groups of 2 ("a", "b"), empty Topics, NOT_COORDINATOR.
    const TWO: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x03, 0x02, 0x61, 0x01, 0x00, 0x10, 0x00, 0x02, 0x62, 0x01, 0x00,
        0x10, 0x00, 0x00,
    ];
    assert_eq!(&v8[..], TWO);

    let empty = OffsetFetchGroup::error_results(&[], crate::error::NOT_COORDINATOR);
    assert!(empty.is_empty());
    let mut buf = BytesMut::new();
    encode_offset_fetch_groups_response(&mut buf, 8, &empty).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, 8).unwrap();
    assert!(decoded.is_empty());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    const ZERO: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x01, 0x00];
    assert_eq!(&buf[..], ZERO);
}
#[test]
fn offset_fetch_throttle_time_ms_matches_java() {
    let groups = [OffsetFetchGroupResult::error("g", 16)];
    for version in [3_i16, 4, 6, 7, 8, 9] {
        let mut buf = BytesMut::new();
        encode_offset_fetch_groups_response_with_throttle(&mut buf, version, &groups, 3_600_000)
            .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_offset_fetch_groups_response(&mut cur, version).unwrap();
        if version >= 8 {
            assert_eq!(decoded, groups);
        } else {
            assert_eq!(
                decoded,
                vec![OffsetFetchGroupResult {
                    group_id: String::new(),
                    topics: Vec::new(),
                    error_code: 16,
                }]
            );
        }
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "OffsetFetch v{version} ThrottleTimeMs has unread bytes"
        );
    }

    for version in [1_i16, 2] {
        let mut buf = BytesMut::new();
        encode_offset_fetch_groups_response_with_throttle(&mut buf, version, &groups, 3_600_000)
            .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_offset_fetch_groups_response(&mut cur, version).unwrap();
        assert!(
            cur.is_empty(),
            "OffsetFetch v{version} ThrottleTimeMs has unread bytes"
        );
        assert_eq!(
            throttle, 0,
            "OffsetFetch v{version} omits ThrottleTimeMs even when the body has a non-zero value"
        );
        if version == 1 {
            assert_eq!(decoded.first().map(|g| g.error_code), Some(0));
        } else {
            assert_eq!(decoded.first().map(|g| g.error_code), Some(16));
        }
    }

    let mut with = BytesMut::new();
    encode_offset_fetch_groups_response_with_throttle(&mut with, 3, &groups, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_offset_fetch_groups_response_with_throttle(&mut zero, 3, &groups, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v3 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_offset_fetch_groups_response(&mut conv, 3, &groups).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_offset_fetch_groups_response still writes ThrottleTimeMs 0"
    );
    let mut v2_with = BytesMut::new();
    encode_offset_fetch_groups_response_with_throttle(&mut v2_with, 2, &groups, 3_600_000).unwrap();
    let mut v2_zero = BytesMut::new();
    encode_offset_fetch_groups_response_with_throttle(&mut v2_zero, 2, &groups, 0).unwrap();
    assert_eq!(
        &v2_with[..],
        &v2_zero[..],
        "v2 encode omits ThrottleTimeMs even when the body has a non-zero value"
    );
    assert_ne!(
        &v2_with[..],
        &with[..],
        "v3 adds ThrottleTimeMs before Topics"
    );

    for version in [2_i16, 3, 8] {
        let named = OffsetFetchGroup::new("g", Some(offset_fetch_one_topic()));
        let err =
            OffsetFetchRequest::error_response(version, std::slice::from_ref(&named), 16).unwrap();
        let mut expected = BytesMut::new();
        encode_offset_fetch_groups_response_with_throttle(&mut expected, version, &err, 3_600_000)
            .unwrap();
        let mut got = BytesMut::new();
        encode_offset_fetch_groups_response_with_throttle(&mut got, version, &groups, 3_600_000)
            .unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "OffsetFetch v{version} getErrorResponse must match with_throttle encode"
        );
        let mut cur = got.as_ref();
        let (_, throttle) = decode_offset_fetch_groups_response(&mut cur, version).unwrap();
        if version >= 3 {
            assert_eq!(throttle, 3_600_000);
        } else {
            assert_eq!(throttle, 0);
        }
        assert!(
            cur.is_empty(),
            "OffsetFetch v{version} getErrorResponse has unread bytes"
        );
    }
}
#[test]
fn offset_fetch_encode_error_response_matches_named_results() {
    let named = OffsetFetchGroup::new(
        "orders",
        Some(vec![
            OffsetFetchTopic {
                topic: "orders-topic-name-is-long".into(),
                partitions: vec![0, 2, 0],
            },
            OffsetFetchTopic {
                topic: "payments".into(),
                partitions: vec![1],
            },
            OffsetFetchTopic {
                topic: "orders-topic-name-is-long".into(),
                partitions: vec![3],
            },
        ]),
    );
    let extra = OffsetFetchGroup::new("payments", None);
    let groups = [named, extra];
    for version in 1..=9 {
        for throttle in [0_i32, 12] {
            let reported = OffsetFetchRequest::error_response(version, &groups, 16).unwrap();
            let mut expected = BytesMut::new();
            encode_offset_fetch_groups_response_with_throttle(
                &mut expected,
                version,
                &reported,
                throttle,
            )
            .unwrap();
            let mut got = BytesMut::new();
            OffsetFetchRequest::encode_error_response(&mut got, version, &groups, 16, throttle)
                .unwrap();
            assert_eq!(
                got.as_ref(),
                expected.as_ref(),
                "version {version} throttle {throttle}"
            );
        }
    }
    assert!(OffsetFetchRequest::encode_error_response(
        &mut BytesMut::new(),
        1,
        &[OffsetFetchGroup::new("g", None)],
        16,
        0
    )
    .is_err());
    assert!(
        OffsetFetchRequest::encode_error_response(&mut BytesMut::new(), 10, &groups, 16, 0)
            .is_err()
    );
}
#[test]
fn offset_fetch_v8_groups_array_of_two() {
    let req = offset_fetch_one_topic();
    let groups = vec![
        OffsetFetchGroup::new("a", Some(req.clone())),
        OffsetFetchGroup::new("b", Some(req)),
    ];
    let mut buf = BytesMut::new();
    encode_offset_fetch_groups_request(&mut buf, 8, &groups, false).unwrap();
    let mut cur = buf.as_ref();
    let (got, stable) = decode_offset_fetch_groups_request(&mut cur, 8).unwrap();
    assert!(!stable);
    assert_eq!(got, groups);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    // Compact Groups of 2 ("a", "b"), each one topic "t" p0, RequireStable 0.
    const REQ: &[u8] = &[
        0x03, 0x02, 0x61, 0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x62,
        0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    assert_eq!(&buf[..], REQ);

    let one = vec![OffsetFetchGroup::new("g", Some(offset_fetch_one_topic()))];
    let mut single = BytesMut::new();
    encode_offset_fetch_groups_request(&mut single, 8, &one, false).unwrap();
    let mut via_one = BytesMut::new();
    encode_offset_fetch_request(
        &mut via_one,
        8,
        "g",
        None,
        -1,
        false,
        Some(&offset_fetch_one_topic()),
    )
    .unwrap();
    assert_eq!(
        single.as_ref(),
        via_one.as_ref(),
        "Groups of 1 must match encode_offset_fetch_request"
    );

    let resp = vec![
        OffsetFetchGroupResult {
            group_id: "a".into(),
            topics: vec![FetchedOffsetTopic {
                topic: "t".into(),
                partitions: vec![FetchedOffset::new(0, 1, 0)],
            }],
            error_code: 0,
        },
        OffsetFetchGroupResult {
            group_id: "b".into(),
            topics: vec![FetchedOffsetTopic {
                topic: "t".into(),
                partitions: vec![FetchedOffset::new(0, 2, 0)],
            }],
            error_code: 0,
        },
    ];
    buf.clear();
    encode_offset_fetch_groups_response(&mut buf, 8, &resp).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_offset_fetch_groups_response(&mut cur, 8).unwrap();
    assert_eq!(decoded, resp);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let err =
        encode_offset_fetch_groups_request(&mut BytesMut::new(), 7, &groups, false).unwrap_err();
    assert!(
        matches!(err, Error::Unsupported(_)),
        "two groups on v7 is Java NoBatchedOffsetFetchRequestException, got {err}"
    );
    assert!(err.to_string().contains("batching groups"), "got {err}");

    let err = encode_offset_fetch_groups_response(&mut BytesMut::new(), 7, &resp).unwrap_err();
    assert!(
        matches!(err, Error::Unsupported(_)),
        "two groups on v7 response is Java UnsupportedVersionException, got {err}"
    );
    assert!(
        err.to_string().contains("only supports one group"),
        "got {err}"
    );
}
#[test]
fn offset_fetch_builder_matches_java() {
    let err = encode_offset_fetch_request(&mut BytesMut::new(), 1, "g", None, -1, false, None)
        .unwrap_err();
    assert!(matches!(err, Error::Unsupported(_)), "got {err}");
    let one = [OffsetFetchGroup::new("g", None)];
    let err = encode_offset_fetch_groups_request(&mut BytesMut::new(), 7, &one, false).unwrap_err();
    assert!(
        err.to_string().contains("does not support Groups"),
        "single group below v8 stays on encode_offset_fetch_request, got {err}"
    );
    encode_offset_fetch_groups_request(&mut BytesMut::new(), 8, &one, false).unwrap();
    encode_offset_fetch_groups_response(&mut BytesMut::new(), 7, &[]).unwrap();
}
#[test]
fn offset_fetch_v8_groups_null_topics_array_of_two() {
    let groups = vec![
        OffsetFetchGroup::new("a", None),
        OffsetFetchGroup::new("b", None),
    ];
    let mut buf = BytesMut::new();
    encode_offset_fetch_groups_request(&mut buf, 8, &groups, true).unwrap();
    let mut cur = buf.as_ref();
    let (got, stable) = decode_offset_fetch_groups_request(&mut cur, 8).unwrap();
    assert!(stable);
    assert_eq!(got, groups);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    const REQ: &[u8] = &[
        0x03, 0x02, 0x61, 0x00, 0x00, 0x02, 0x62, 0x00, 0x00, 0x01, 0x00,
    ];
    assert_eq!(&buf[..], REQ);
}
