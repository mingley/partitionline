use super::*;

#[test]
fn write_txn_markers_response_error_counts_matches_java() {
    assert!(WriteTxnMarkersResponse::error_counts(&[]).is_empty());
    let counts = WriteTxnMarkersResponse::error_counts(&[
        WritableTxnMarkerResult {
            producer_id: 1,
            topics: vec![WritableTxnMarkerTopicResult {
                name: "ok".into(),
                partitions: vec![
                    WritableTxnMarkerPartitionResult {
                        partition_index: 0,
                        error_code: 0,
                    },
                    WritableTxnMarkerPartitionResult {
                        partition_index: 1,
                        error_code: crate::error::NOT_LEADER_OR_FOLLOWER,
                    },
                ],
            }],
        },
        WritableTxnMarkerResult {
            producer_id: 2,
            topics: vec![WritableTxnMarkerTopicResult {
                name: "missing".into(),
                partitions: vec![WritableTxnMarkerPartitionResult {
                    partition_index: 0,
                    error_code: crate::error::UNKNOWN_TOPIC_OR_PARTITION,
                }],
            }],
        },
        WritableTxnMarkerResult {
            producer_id: 3,
            topics: vec![WritableTxnMarkerTopicResult {
                name: "ok2".into(),
                partitions: vec![WritableTxnMarkerPartitionResult {
                    partition_index: 0,
                    error_code: 0,
                }],
            }],
        },
    ]);
    assert_eq!(
        counts,
        HashMap::from([
            (0, 2),
            (crate::error::NOT_LEADER_OR_FOLLOWER, 1),
            (crate::error::UNKNOWN_TOPIC_OR_PARTITION, 1),
        ])
    );
}
#[test]
fn write_txn_markers_errors_by_producer_id_matches_java() {
    // Java WriteTxnMarkersResponse.errorsByProducerId: each producer
    // id maps to (topic, partition) error codes. Later markers
    // overwrite the same producer id (HashMap.put). Later partitions
    // overwrite the same pair.
    assert!(WriteTxnMarkersResponse::errors_by_producer_id(&[]).is_empty());
    let one = vec![WritableTxnMarkerResult {
        producer_id: 1000,
        topics: vec![WritableTxnMarkerTopicResult {
            name: "t".into(),
            partitions: vec![
                WritableTxnMarkerPartitionResult {
                    partition_index: 0,
                    error_code: 0,
                },
                WritableTxnMarkerPartitionResult {
                    partition_index: 1,
                    error_code: crate::error::NOT_LEADER_OR_FOLLOWER,
                },
            ],
        }],
    }];
    assert_eq!(
        WriteTxnMarkersResponse::errors_by_producer_id(&one),
        HashMap::from([(
            1000,
            HashMap::from([
                (("t".into(), 0), 0),
                (("t".into(), 1), crate::error::NOT_LEADER_OR_FOLLOWER),
            ])
        )])
    );
    let two = vec![
        WritableTxnMarkerResult {
            producer_id: 1000,
            topics: vec![WritableTxnMarkerTopicResult {
                name: "a".into(),
                partitions: vec![WritableTxnMarkerPartitionResult {
                    partition_index: 0,
                    error_code: crate::error::UNKNOWN_TOPIC_OR_PARTITION,
                }],
            }],
        },
        WritableTxnMarkerResult {
            producer_id: 1000,
            topics: vec![WritableTxnMarkerTopicResult {
                name: "b".into(),
                partitions: vec![WritableTxnMarkerPartitionResult {
                    partition_index: 0,
                    error_code: crate::error::NOT_LEADER_OR_FOLLOWER,
                }],
            }],
        },
        WritableTxnMarkerResult {
            producer_id: 2000,
            topics: vec![WritableTxnMarkerTopicResult {
                name: "c".into(),
                partitions: vec![WritableTxnMarkerPartitionResult {
                    partition_index: 3,
                    error_code: 0,
                }],
            }],
        },
    ];
    assert_eq!(
        WriteTxnMarkersResponse::errors_by_producer_id(&two),
        HashMap::from([
            (
                1000,
                HashMap::from([(("b".into(), 0), crate::error::NOT_LEADER_OR_FOLLOWER)])
            ),
            (2000, HashMap::from([(("c".into(), 3), 0)])),
        ])
    );
    let mut buf = BytesMut::new();
    encode_write_txn_markers_response(&mut buf, 0, &two).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_write_txn_markers_response(&mut cur, 0).unwrap();
    assert_eq!(decoded, two);
    assert_eq!(
        WriteTxnMarkersResponse::errors_by_producer_id(&decoded),
        WriteTxnMarkersResponse::errors_by_producer_id(&two)
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_write_txn_markers_response(&mut buf, 1, &two).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_write_txn_markers_response(&mut cur, 1).unwrap();
    assert_eq!(decoded, two);
    assert_eq!(
        WriteTxnMarkersResponse::errors_by_producer_id(&decoded),
        WriteTxnMarkersResponse::errors_by_producer_id(&two)
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn write_txn_markers_from_errors_matches_java() {
    // Java WriteTxnMarkersResponse(Map): HashMap.getOrDefault by
    // topic name, then partitions().add. Empty map is empty. A later
    // entry for the same name appends even when another topic sits
    // between. One marker per outer entry. Duplicate partitions
    // for the same pair are kept (ArrayList).
    assert!(WriteTxnMarkersResponse::from_errors(std::iter::empty::<(
        i64,
        std::iter::Empty<(&str, i32, i16)>
    )>())
    .is_empty());
    let grouped = WriteTxnMarkersResponse::from_errors([
        (
            1000i64,
            vec![
                ("a", 0, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
                ("b", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
                ("a", 1, 0i16),
            ],
        ),
        (2000, vec![("c", 3, 0)]),
    ]);
    assert_eq!(
        grouped,
        vec![
            WritableTxnMarkerResult {
                producer_id: 1000,
                topics: vec![
                    WritableTxnMarkerTopicResult {
                        name: "a".into(),
                        partitions: vec![
                            WritableTxnMarkerPartitionResult {
                                partition_index: 0,
                                error_code: crate::error::UNKNOWN_TOPIC_OR_PARTITION,
                            },
                            WritableTxnMarkerPartitionResult {
                                partition_index: 1,
                                error_code: 0,
                            },
                        ],
                    },
                    WritableTxnMarkerTopicResult {
                        name: "b".into(),
                        partitions: vec![WritableTxnMarkerPartitionResult {
                            partition_index: 0,
                            error_code: crate::error::NOT_LEADER_OR_FOLLOWER,
                        }],
                    },
                ],
            },
            WritableTxnMarkerResult {
                producer_id: 2000,
                topics: vec![WritableTxnMarkerTopicResult {
                    name: "c".into(),
                    partitions: vec![WritableTxnMarkerPartitionResult {
                        partition_index: 3,
                        error_code: 0,
                    }],
                }],
            },
        ]
    );
    let dup = WriteTxnMarkersResponse::from_errors([(
        1000i64,
        [
            ("t", 0, 0i16),
            ("t", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
        ],
    )]);
    assert_eq!(
        dup,
        vec![WritableTxnMarkerResult {
            producer_id: 1000,
            topics: vec![WritableTxnMarkerTopicResult {
                name: "t".into(),
                partitions: vec![
                    WritableTxnMarkerPartitionResult {
                        partition_index: 0,
                        error_code: 0,
                    },
                    WritableTxnMarkerPartitionResult {
                        partition_index: 0,
                        error_code: crate::error::NOT_LEADER_OR_FOLLOWER,
                    },
                ],
            }],
        }]
    );
    let mut buf = BytesMut::new();
    encode_write_txn_markers_response(&mut buf, 0, &grouped).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_write_txn_markers_response(&mut cur, 0).unwrap();
    assert_eq!(decoded, grouped);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_write_txn_markers_response(&mut buf, 1, &grouped).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_write_txn_markers_response(&mut cur, 1).unwrap();
    assert_eq!(decoded, grouped);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn writable_txn_marker_partitions_matches_java() {
    // Java WriteTxnMarkersRequest.TxnMarkerEntry.partitions /
    // WriteTxnMarkersRequest.markers inner flatten: each
    // (topic, partition) in request order. Duplicates are kept
    // (ArrayList).
    let empty = WritableTxnMarker {
        producer_id: 1,
        producer_epoch: 0,
        transaction_result: TransactionResult::Abort.id(),
        topics: vec![],
        coordinator_epoch: 0,
    };
    assert!(empty.partitions().is_empty());
    let marker = WritableTxnMarker {
        producer_id: 1000,
        producer_epoch: 1,
        transaction_result: TransactionResult::Commit.id(),
        topics: vec![
            WritableTxnMarkerTopic {
                name: "a".into(),
                partitions: vec![0, 1],
            },
            WritableTxnMarkerTopic {
                name: "b".into(),
                partitions: vec![2],
            },
            WritableTxnMarkerTopic {
                name: "a".into(),
                partitions: vec![0],
            },
        ],
        coordinator_epoch: 3,
    };
    assert_eq!(
        marker.partitions(),
        vec![
            ("a".into(), 0),
            ("a".into(), 1),
            ("b".into(), 2),
            ("a".into(), 0),
        ]
    );
    let markers = std::slice::from_ref(&marker);
    let mut buf = BytesMut::new();
    encode_write_txn_markers_request(&mut buf, 0, markers).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_write_txn_markers_request(&mut cur, 0).unwrap();
    assert_eq!(decoded, vec![marker.clone()]);
    assert_eq!(decoded[0].partitions(), marker.partitions());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_write_txn_markers_request(&mut buf, 1, markers).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_write_txn_markers_request(&mut cur, 1).unwrap();
    assert_eq!(decoded, vec![marker.clone()]);
    assert_eq!(decoded[0].partitions(), marker.partitions());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn writable_txn_marker_from_partitions_matches_java() {
    // Java WriteTxnMarkersRequest.Builder(List) one marker:
    // HashMap.getOrDefault by topic name, then
    // partitionIndexes().add. Empty list is empty Topics. A later
    // entry for the same name appends even when another topic sits
    // between. Duplicate partitions for the same pair are kept
    // (ArrayList of PartitionIndexes).
    let empty = WritableTxnMarker::from_partitions(
        1,
        0,
        0,
        TransactionResult::Abort.id(),
        std::iter::empty::<(&str, i32)>(),
    );
    assert!(empty.topics.is_empty());
    assert_eq!(empty.producer_id, 1);
    assert_eq!(empty.producer_epoch, 0);
    assert_eq!(empty.coordinator_epoch, 0);
    assert!(!empty.transaction_result);
    let grouped = WritableTxnMarker::from_partitions(
        1000,
        1,
        3,
        TransactionResult::Commit.id(),
        [("a", 0), ("b", 2), ("a", 1)],
    );
    assert_eq!(
        grouped,
        WritableTxnMarker {
            producer_id: 1000,
            producer_epoch: 1,
            transaction_result: TransactionResult::Commit.id(),
            topics: vec![
                WritableTxnMarkerTopic {
                    name: "a".into(),
                    partitions: vec![0, 1],
                },
                WritableTxnMarkerTopic {
                    name: "b".into(),
                    partitions: vec![2],
                },
            ],
            coordinator_epoch: 3,
        }
    );
    let dup = WritableTxnMarker::from_partitions(
        1000,
        0,
        0,
        TransactionResult::Abort.id(),
        [("t", 0), ("t", 0)],
    );
    assert_eq!(
        dup.topics,
        vec![WritableTxnMarkerTopic {
            name: "t".into(),
            partitions: vec![0, 0],
        }]
    );
    let markers = std::slice::from_ref(&grouped);
    let mut buf = BytesMut::new();
    encode_write_txn_markers_request(&mut buf, 0, markers).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_write_txn_markers_request(&mut cur, 0).unwrap();
    assert_eq!(decoded, vec![grouped.clone()]);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_write_txn_markers_request(&mut buf, 1, markers).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_write_txn_markers_request(&mut cur, 1).unwrap();
    assert_eq!(decoded, vec![grouped.clone()]);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn write_txn_markers_request_builder_matches_java() {
    // Java 4.0 WriteTxnMarkersRequest.Builder(List markers):
    // super(ApiKeys.WRITE_TXN_MARKERS, (short) 1) pins oldest and latest to 1.
    // Marker grouping is WritableTxnMarker.from_partitions. The data-only Builder
    // uses the full spoken range.
    let (oldest, latest) = WriteTxnMarkersRequest::builder();
    assert_eq!(oldest, 1);
    assert_eq!(latest, 1);
    check_write_txn_markers_builder(0, &[]);
    check_write_txn_markers_builder(1, &[]);
    let grouped = WritableTxnMarker::from_partitions(
        1000,
        1,
        3,
        TransactionResult::Commit.id(),
        [("a", 0), ("b", 2), ("a", 1)],
    );
    check_write_txn_markers_builder(0, std::slice::from_ref(&grouped));
    check_write_txn_markers_builder(1, std::slice::from_ref(&grouped));
}
fn check_write_txn_markers_builder(version: i16, markers: &[WritableTxnMarker]) {
    let mut buf = BytesMut::new();
    encode_write_txn_markers_request(&mut buf, version, markers).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_write_txn_markers_request(&mut cur, version).unwrap();
    assert_eq!(decoded, markers);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn write_txn_markers_encode_error_response_matches_named_results() {
    let markers = [
        WritableTxnMarker {
            producer_id: 1000,
            producer_epoch: 1,
            transaction_result: TransactionResult::Commit.id(),
            topics: vec![
                WritableTxnMarkerTopic {
                    name: "orders-topic-name-is-long".into(),
                    partitions: vec![0, 2, 0],
                },
                WritableTxnMarkerTopic {
                    name: "payments".into(),
                    partitions: vec![1],
                },
                WritableTxnMarkerTopic {
                    name: "orders-topic-name-is-long".into(),
                    partitions: vec![3],
                },
            ],
            coordinator_epoch: 3,
        },
        WritableTxnMarker {
            producer_id: 1000,
            producer_epoch: 2,
            transaction_result: TransactionResult::Abort.id(),
            topics: vec![WritableTxnMarkerTopic {
                name: "replaced".into(),
                partitions: vec![4],
            }],
            coordinator_epoch: 4,
        },
        WritableTxnMarker {
            producer_id: 2000,
            producer_epoch: 1,
            transaction_result: TransactionResult::Commit.id(),
            topics: Vec::new(),
            coordinator_epoch: 1,
        },
    ];
    let code = crate::error::CLUSTER_AUTHORIZATION_FAILED;
    for version in 0..=2 {
        let grouped = WriteTxnMarkersRequest::error_response(&markers, code);
        let mut expected = BytesMut::new();
        encode_write_txn_markers_response(&mut expected, version, &grouped).unwrap();
        let mut got = BytesMut::new();
        WriteTxnMarkersRequest::encode_error_response(&mut got, version, &markers, code).unwrap();
        assert_eq!(got.as_ref(), expected.as_ref(), "version {version}");
    }
    let mut empty = BytesMut::new();
    WriteTxnMarkersRequest::encode_error_response(&mut empty, 1, &[], code).unwrap();
    let mut expected_empty = BytesMut::new();
    encode_write_txn_markers_response(&mut expected_empty, 1, &[]).unwrap();
    assert_eq!(empty.as_ref(), expected_empty.as_ref());
    assert!(
        WriteTxnMarkersRequest::encode_error_response(&mut BytesMut::new(), 3, &markers, code)
            .is_err()
    );
}
#[test]
fn write_txn_markers_get_error_response_matches_java() {
    // Java WriteTxnMarkersRequest.getErrorResponse: inner HashMap.put
    // keeps the last (topic, partition) per marker. A later marker
    // overwrites an earlier one for the same producer id. Empty
    // topics are dropped. Duplicate pairs are not kept. Topic
    // grouping is WriteTxnMarkersResponse(Map). Distinct from
    // WritableTxnMarker.result, which copies the request layout.
    assert!(WriteTxnMarkersRequest::error_response(
        &[],
        crate::error::CLUSTER_AUTHORIZATION_FAILED
    )
    .is_empty());
    let grouped = WritableTxnMarker {
        producer_id: 1000,
        producer_epoch: 1,
        transaction_result: TransactionResult::Commit.id(),
        topics: vec![
            WritableTxnMarkerTopic {
                name: "a".into(),
                partitions: vec![0],
            },
            WritableTxnMarkerTopic {
                name: "b".into(),
                partitions: vec![1],
            },
            WritableTxnMarkerTopic {
                name: "a".into(),
                partitions: vec![2],
            },
        ],
        coordinator_epoch: 3,
    };
    let err = WriteTxnMarkersRequest::error_response(
        std::slice::from_ref(&grouped),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
    );
    assert_eq!(
        err,
        vec![WritableTxnMarkerResult {
            producer_id: 1000,
            topics: vec![
                WritableTxnMarkerTopicResult {
                    name: "a".into(),
                    partitions: vec![
                        WritableTxnMarkerPartitionResult {
                            partition_index: 0,
                            error_code: crate::error::CLUSTER_AUTHORIZATION_FAILED,
                        },
                        WritableTxnMarkerPartitionResult {
                            partition_index: 2,
                            error_code: crate::error::CLUSTER_AUTHORIZATION_FAILED,
                        },
                    ],
                },
                WritableTxnMarkerTopicResult {
                    name: "b".into(),
                    partitions: vec![WritableTxnMarkerPartitionResult {
                        partition_index: 1,
                        error_code: crate::error::CLUSTER_AUTHORIZATION_FAILED,
                    }],
                },
            ],
        }]
    );
    let result_layout = grouped.result(crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(result_layout.topics.len(), 3);
    assert_eq!(err.first().map(|m| m.topics.len()), Some(2));
    let dup = WritableTxnMarker {
        producer_id: 1000,
        producer_epoch: 0,
        transaction_result: TransactionResult::Abort.id(),
        topics: vec![WritableTxnMarkerTopic {
            name: "t".into(),
            partitions: vec![0, 0],
        }],
        coordinator_epoch: 0,
    };
    let dup_err = WriteTxnMarkersRequest::error_response(
        std::slice::from_ref(&dup),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
    );
    assert_eq!(
        dup_err.first().and_then(|m| m.topics.first()),
        Some(&WritableTxnMarkerTopicResult {
            name: "t".into(),
            partitions: vec![WritableTxnMarkerPartitionResult {
                partition_index: 0,
                error_code: crate::error::CLUSTER_AUTHORIZATION_FAILED,
            }],
        })
    );
    assert_eq!(
        dup.result(crate::error::CLUSTER_AUTHORIZATION_FAILED)
            .topics
            .first()
            .map(|t| t.partitions.len()),
        Some(2)
    );
    let empty_topic = WritableTxnMarker {
        producer_id: 7,
        producer_epoch: 0,
        transaction_result: false,
        topics: vec![
            WritableTxnMarkerTopic {
                name: "empty".into(),
                partitions: Vec::new(),
            },
            WritableTxnMarkerTopic {
                name: "kept".into(),
                partitions: vec![4],
            },
        ],
        coordinator_epoch: 0,
    };
    let dropped = WriteTxnMarkersRequest::error_response(
        std::slice::from_ref(&empty_topic),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
    );
    assert_eq!(
        dropped
            .first()
            .map(|m| m.topics.iter().map(|t| t.name.as_str()).collect::<Vec<_>>()),
        Some(vec!["kept"])
    );
    let empty_marker = WritableTxnMarker {
        producer_id: 8,
        producer_epoch: 0,
        transaction_result: false,
        topics: Vec::new(),
        coordinator_epoch: 0,
    };
    let kept_empty = WriteTxnMarkersRequest::error_response(
        std::slice::from_ref(&empty_marker),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
    );
    assert_eq!(
        kept_empty,
        vec![WritableTxnMarkerResult {
            producer_id: 8,
            topics: Vec::new(),
        }]
    );
    let overwrite = WriteTxnMarkersRequest::error_response(
        &[
            WritableTxnMarker {
                producer_id: 1,
                producer_epoch: 0,
                transaction_result: false,
                topics: vec![WritableTxnMarkerTopic {
                    name: "first".into(),
                    partitions: vec![0],
                }],
                coordinator_epoch: 0,
            },
            WritableTxnMarker {
                producer_id: 2,
                producer_epoch: 0,
                transaction_result: false,
                topics: vec![WritableTxnMarkerTopic {
                    name: "other".into(),
                    partitions: vec![1],
                }],
                coordinator_epoch: 0,
            },
            WritableTxnMarker {
                producer_id: 1,
                producer_epoch: 0,
                transaction_result: false,
                topics: vec![WritableTxnMarkerTopic {
                    name: "last".into(),
                    partitions: vec![9],
                }],
                coordinator_epoch: 0,
            },
        ],
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
    );
    assert_eq!(
        overwrite
            .iter()
            .map(|m| (
                m.producer_id,
                m.topics.iter().map(|t| t.name.as_str()).collect::<Vec<_>>()
            ))
            .collect::<Vec<_>>(),
        vec![(1, vec!["last"]), (2, vec!["other"])]
    );
    let mut buf = BytesMut::new();
    encode_write_txn_markers_request(&mut buf, 0, std::slice::from_ref(&grouped)).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_write_txn_markers_request(&mut cur, 0).unwrap();
    assert_eq!(
        WriteTxnMarkersRequest::error_response(
            &decoded,
            crate::error::CLUSTER_AUTHORIZATION_FAILED
        ),
        err
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_write_txn_markers_response(&mut buf, 0, &err).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_write_txn_markers_response(&mut cur, 0).unwrap();
    assert_eq!(decoded, err);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_write_txn_markers_response(&mut buf, 1, &err).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_write_txn_markers_response(&mut cur, 1).unwrap();
    assert_eq!(decoded, err);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn write_txn_markers_v0_roundtrip_reads_every_byte() {
    let markers = vec![WritableTxnMarker {
        producer_id: 1000,
        producer_epoch: 0,
        transaction_result: TransactionResult::Abort.id(),
        topics: vec![WritableTxnMarkerTopic {
            name: "t".into(),
            partitions: vec![0],
        }],
        coordinator_epoch: 1,
    }];
    let mut buf = BytesMut::new();
    encode_write_txn_markers_request(&mut buf, 0, &markers).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_write_txn_markers_request(&mut cur, 0).unwrap(),
        markers
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let resp = vec![markers[0].result(0)];
    buf.clear();
    encode_write_txn_markers_response(&mut buf, 0, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_write_txn_markers_response(&mut cur, 0).unwrap(),
        resp
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn write_txn_markers_v1_roundtrip_reads_every_byte() {
    let markers = vec![WritableTxnMarker {
        producer_id: 1000,
        producer_epoch: 0,
        transaction_result: TransactionResult::Abort.id(),
        topics: vec![WritableTxnMarkerTopic {
            name: "t".into(),
            partitions: vec![0],
        }],
        coordinator_epoch: 1,
    }];
    let mut buf = BytesMut::new();
    encode_write_txn_markers_request(&mut buf, 1, &markers).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_write_txn_markers_request(&mut cur, 1).unwrap(),
        markers
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let resp = vec![markers[0].result(0)];
    buf.clear();
    encode_write_txn_markers_response(&mut buf, 1, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_write_txn_markers_response(&mut cur, 1).unwrap(),
        resp
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn write_txn_markers_v0_abort_matches_classic_layout() {
    // Independent encode: markers INT32, {ProducerId INT64,
    // ProducerEpoch INT16, TransactionResult BOOLEAN, topics
    // {Name STRING, PartitionIndexes INT32 array}, CoordinatorEpoch
    // INT32}. Response has no throttle; first partition ErrorCode
    // for topic "t" / partition 0 is at bytes 27–28.
    const REQ: &[u8] = &[
        0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0xe8, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x74, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x01,
    ];
    const RESP_6: &[u8] = &[
        0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0xe8, 0x00, 0x00, 0x00,
        0x01, 0x00, 0x01, 0x74, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x06,
    ];
    let markers = vec![WritableTxnMarker {
        producer_id: 1000,
        producer_epoch: 0,
        transaction_result: TransactionResult::Abort.id(),
        topics: vec![WritableTxnMarkerTopic {
            name: "t".into(),
            partitions: vec![0],
        }],
        coordinator_epoch: 1,
    }];
    let mut buf = BytesMut::new();
    encode_write_txn_markers_request(&mut buf, 0, &markers).unwrap();
    assert_eq!(&buf[..], REQ);
    buf.clear();
    encode_write_txn_markers_response(
        &mut buf,
        0,
        &[markers[0].result(crate::error::NOT_LEADER_OR_FOLLOWER)],
    )
    .unwrap();
    assert_eq!(&buf[..], RESP_6);
    assert_eq!(
        &RESP_6[27..29],
        &crate::error::NOT_LEADER_OR_FOLLOWER.to_be_bytes()
    );
}
#[test]
fn write_txn_markers_v1_abort_matches_compact_layout() {
    // Compact: Markers uvarint n+1, {ProducerId, ProducerEpoch,
    // TransactionResult, Topics compact {Name COMPACT_STRING,
    // PartitionIndexes compact INT32 array, tagged}, CoordinatorEpoch,
    // tagged}, tagged. Response: same plus per-partition ErrorCode
    // and tagged fields on partition / topic / marker / top-level.
    const REQ: &[u8] = &[
        0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0xe8, 0x00, 0x00, 0x00, 0x02, 0x02, 0x74,
        0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00,
    ];
    const RESP_6: &[u8] = &[
        0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0xe8, 0x02, 0x02, 0x74, 0x02, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x06, 0x00, 0x00, 0x00, 0x00,
    ];
    let markers = vec![WritableTxnMarker {
        producer_id: 1000,
        producer_epoch: 0,
        transaction_result: TransactionResult::Abort.id(),
        topics: vec![WritableTxnMarkerTopic {
            name: "t".into(),
            partitions: vec![0],
        }],
        coordinator_epoch: 1,
    }];
    let mut buf = BytesMut::new();
    encode_write_txn_markers_request(&mut buf, 1, &markers).unwrap();
    assert_eq!(&buf[..], REQ);
    buf.clear();
    encode_write_txn_markers_response(
        &mut buf,
        1,
        &[markers[0].result(crate::error::NOT_LEADER_OR_FOLLOWER)],
    )
    .unwrap();
    assert_eq!(&buf[..], RESP_6);
    assert_eq!(
        &RESP_6[17..19],
        &crate::error::NOT_LEADER_OR_FOLLOWER.to_be_bytes()
    );
    buf.clear();
    assert!(
        encode_write_txn_markers_request(&mut buf, 3, &markers).is_err(),
        "WriteTxnMarkers v3 is not implemented"
    );
}
