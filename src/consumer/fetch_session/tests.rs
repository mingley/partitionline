use super::super::connection::retire_fetch_conn;
use super::super::fetch::fetch_topics;
use super::*;
use crate::protocol::fetch::fetch_metadata_budget;
use std::time::Duration;

#[tokio::test(flavor = "current_thread")]
async fn fetch_session_validation_rejects_v12_duplicates_and_bounds_topic_tracking() {
    let mut session = BrokerFetchSession::default();
    let mut parts = SessionParts::new();
    let _ = parts.insert(
        0,
        SessionPartition {
            id: [0; 16],
            data: crate::protocol::fetch::FetchPartition::partition_data(
                0, 0, -1, 1024, None, None,
            ),
            stamp: 0,
        },
    );
    let _ = session.partitions.insert(Arc::<str>::from("t"), parts);
    let topic = FetchedTopic {
        topic: "t".into(),
        topic_id: [0; 16],
        partitions: vec![
            crate::protocol::fetch::FetchedPartition::partition_response(0, 0),
            crate::protocol::fetch::FetchedPartition::partition_response(0, 0),
        ],
    };
    let mut metadata = DecodeMetadataBudget::with_limit(64 * 1024);
    let error = session
        .validate_partitions(&[topic], 12, true, &mut metadata)
        .unwrap_err();
    assert!(error.to_string().contains("duplicate partition"));

    let mut many = SessionParts::new();
    for partition in 0..200 {
        let _ = many.insert(
            partition,
            SessionPartition {
                id: [0; 16],
                data: crate::protocol::fetch::FetchPartition::partition_data(
                    partition, 0, -1, 1024, None, None,
                ),
                stamp: 0,
            },
        );
    }
    let _ = session.partitions.insert(Arc::<str>::from("t"), many);
    let reversed = FetchedTopic {
        topic: "t".into(),
        topic_id: [0; 16],
        partitions: (0..200)
            .rev()
            .map(|partition| {
                crate::protocol::fetch::FetchedPartition::partition_response(partition, 0)
            })
            .collect(),
    };
    let mut metadata = DecodeMetadataBudget::with_limit(4096);
    assert!(matches!(
        session.validate_partitions(&[reversed], 12, true, &mut metadata),
        Err(SessionValidationError::Budget(_))
    ));

    let topics: Vec<_> = (0..2000)
        .map(|index| FetchedTopic {
            topic: format!("t-{index}"),
            topic_id: [0; 16],
            partitions: Vec::new(),
        })
        .collect();
    let mut metadata = DecodeMetadataBudget::with_limit(64 * 1024);
    assert!(session_response_is_unique(&topics, 12, &HashMap::new(), &mut metadata).is_err());
}
#[tokio::test(flavor = "current_thread")]
async fn retiring_a_fetch_session_lets_the_broker_leave() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let open = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&open);
    let peer = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        let _started = flag.fetch_add(1, Ordering::SeqCst);
        let mut buf = [0u8; 8];
        loop {
            match socket.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        let _left = flag.fetch_sub(1, Ordering::SeqCst);
    });
    let conn = crate::net::BrokerConn::connect(&addr, "fetch-retire", Duration::from_secs(2))
        .await
        .unwrap();
    while open.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    retire_fetch_conn(conn).await;
    assert_eq!(
        open.load(Ordering::SeqCst),
        0,
        "retiring a fetch session left the broker blocked in a read"
    );
    peer.abort();
}
struct OwnedPlan {
    topic: Arc<str>,
    topic_id: [u8; 16],
    partitions: Vec<FetchPartition>,
}
impl OwnedPlan {
    fn as_plan(&self) -> PlannedFetch<'_> {
        PlannedFetch {
            topic: &self.topic,
            topic_id: self.topic_id,
            partitions: &self.partitions,
        }
    }
}
fn prepare_session(
    session: &mut BrokerFetchSession,
    topics: &[PlannedFetch<'_>],
    version: i16,
) -> SessionFetchRequest {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|error| panic!("{error}"));
    runtime.block_on(session.prepare(topics, version))
}
fn prepare_topic(
    session: &mut BrokerFetchSession,
    id: [u8; 16],
    offset: i64,
    version: i16,
) -> SessionFetchRequest {
    let topic = session_topic(id, offset);
    prepare_session(session, &[topic.as_plan()], version)
}
fn session_topic(id: [u8; 16], offset: i64) -> OwnedPlan {
    OwnedPlan {
        topic: Arc::from("t"),
        topic_id: id,
        partitions: vec![FetchPartition {
            partition: 0,
            current_leader_epoch: 1,
            fetch_offset: offset,
            last_fetched_epoch: -1,
            log_start_offset: -1,
            partition_max_bytes: 1024,
            replica_directory_id: [0; 16],
        }],
    }
}
#[test]
fn fetch_topics_use_metadata_ids_and_prefer_an_assigned_override() {
    let topic = Arc::<str>::from("orders");
    let partitions = session_topic([0; 16], 0).partitions;
    let mut known = HashMap::new();
    let _ = known.insert("orders".to_owned(), [1; 16]);
    let mut planned = HashMap::new();
    let _ = planned.insert(Arc::clone(&topic), partitions.clone());
    let resolved = fetch_topics(&planned, &HashMap::new(), &known);
    assert!(matches!(resolved, PlannedList::One(_)));
    assert_eq!(
        resolved.as_slice().first().map(|topic| topic.topic_id),
        Some([1; 16])
    );

    let mut overrides = HashMap::new();
    let _ = overrides.insert(Arc::clone(&topic), [2; 16]);
    let mut planned = HashMap::new();
    let _ = planned.insert(Arc::clone(&topic), partitions.clone());
    let resolved = fetch_topics(&planned, &overrides, &known);
    assert!(matches!(resolved, PlannedList::One(_)));
    assert_eq!(
        resolved.as_slice().first().map(|topic| topic.topic_id),
        Some([2; 16])
    );

    let mut zeros = HashMap::new();
    let _ = zeros.insert("orders".to_owned(), [0; 16]);
    let mut planned = HashMap::new();
    let _ = planned.insert(topic, partitions);
    let resolved = fetch_topics(&planned, &HashMap::new(), &zeros);
    assert!(matches!(resolved, PlannedList::One(_)));
    assert_eq!(
        resolved.as_slice().first().map(|topic| topic.topic_id),
        Some([0; 16])
    );
}
#[test]
fn fetch_session_reuses_the_topic_name() {
    let mut session = BrokerFetchSession::default();
    let _ = prepare_topic(&mut session, [1; 16], 0, 7);
    let first = Arc::clone(
        session
            .partitions
            .get_key_value("t")
            .map(|(name, _)| name)
            .unwrap(),
    );
    let _ = prepare_topic(&mut session, [1; 16], 4, 7);
    let second = session
        .partitions
        .get_key_value("t")
        .map(|(name, _)| name)
        .unwrap();
    assert!(Arc::ptr_eq(&first, second));
}
fn session_header(code: i16, id: i32) -> Bytes {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&code.to_be_bytes());
    bytes.extend_from_slice(&id.to_be_bytes());
    Bytes::from(bytes)
}
#[tokio::test(flavor = "current_thread")]
async fn an_increasing_partition_list_cannot_repeat() {
    use crate::protocol::fetch::FetchedPartition;
    let parts = [
        FetchedPartition::partition_response(0, 0),
        FetchedPartition::partition_response(1, 0),
        FetchedPartition::partition_response(4, 0),
    ];
    assert!(partitions_strictly_increase(&parts));
    assert!(partitions_strictly_increase(&[]));
    let repeated = [
        FetchedPartition::partition_response(0, 0),
        FetchedPartition::partition_response(0, 0),
    ];
    assert!(!partitions_strictly_increase(&repeated));
    let backwards = [
        FetchedPartition::partition_response(2, 0),
        FetchedPartition::partition_response(1, 0),
    ];
    assert!(!partitions_strictly_increase(&backwards));
    let orders = FetchedTopic {
        topic: "orders".to_owned(),
        topic_id: [0; 16],
        partitions: vec![
            FetchedPartition::partition_response(0, 0),
            FetchedPartition::partition_response(1, 0),
        ],
    };
    let payments = FetchedTopic {
        topic: "payments".to_owned(),
        topic_id: [0; 16],
        partitions: vec![FetchedPartition::partition_response(0, 0)],
    };
    let ids = HashMap::new();
    assert!(session_response_is_unique(
        std::slice::from_ref(&orders),
        11,
        &ids,
        &mut fetch_metadata_budget()
    )
    .unwrap());
    assert!(session_response_is_unique(
        &[orders.clone(), payments.clone()],
        11,
        &ids,
        &mut fetch_metadata_budget()
    )
    .unwrap());
    assert!(!session_response_is_unique(
        &[orders.clone(), orders],
        11,
        &ids,
        &mut fetch_metadata_budget()
    )
    .unwrap());
    let backwards = FetchedTopic {
        topic: "payments".to_owned(),
        topic_id: [0; 16],
        partitions: vec![
            FetchedPartition::partition_response(1, 0),
            FetchedPartition::partition_response(0, 0),
        ],
    };
    assert!(!session_response_is_unique(
        &[payments, backwards],
        11,
        &ids,
        &mut fetch_metadata_budget()
    )
    .unwrap());
}
#[test]
fn a_fetch_session_reuses_the_topic_allocation() {
    let topic = session_topic([1; 16], 4);
    let mut session = BrokerFetchSession::default();
    let legacy = prepare_session(&mut session, &[topic.as_plan()], 4);
    assert_eq!(
        legacy.topics.first().map(|item| Arc::as_ptr(&item.topic)),
        Some(Arc::as_ptr(&topic.topic))
    );
    let full = prepare_session(&mut session, &[topic.as_plan()], 12);
    assert_eq!(
        full.topics.first().map(|item| Arc::as_ptr(&item.topic)),
        Some(Arc::as_ptr(&topic.topic))
    );
    session.response(&session_header(0, 91), 12).unwrap();
    let mut moved = session_topic([1; 16], 5);
    moved.topic = Arc::clone(&topic.topic);
    let incremental = prepare_session(&mut session, &[moved.as_plan()], 12);
    assert_eq!(
        incremental
            .topics
            .first()
            .map(|item| Arc::as_ptr(&item.topic)),
        Some(Arc::as_ptr(&topic.topic))
    );
    let kept = incremental
        .topics
        .first()
        .map(|item| item.partitions.as_ptr())
        .expect("partition list");
    let kept_topics = incremental.topics.as_ptr();
    session.response(&session_header(0, 91), 12).unwrap();
    session.reclaim_request_partitions(incremental);
    let mut again = session_topic([1; 16], 6);
    again.topic = Arc::clone(&topic.topic);
    let next = prepare_session(&mut session, &[again.as_plan()], 12);
    assert_eq!(
        next.topics.first().map(|item| item.partitions.as_ptr()),
        Some(kept)
    );
    assert_eq!(next.topics.as_ptr(), kept_topics);
}
#[test]
fn a_steady_fetch_session_keeps_the_topic_id_index() {
    let topic = session_topic([1; 16], 4);
    let mut session = BrokerFetchSession::default();
    let _ = prepare_session(&mut session, &[topic.as_plan()], 13);
    let first = session
        .id_names
        .get(&[1; 16])
        .cloned()
        .unwrap_or_else(|| panic!("topic id"));
    assert!(Arc::ptr_eq(&first, &topic.topic));
    let _ = prepare_session(&mut session, &[topic.as_plan()], 13);
    let second = session
        .id_names
        .get(&[1; 16])
        .cloned()
        .unwrap_or_else(|| panic!("topic id"));
    assert!(Arc::ptr_eq(&first, &second));
    assert!(!session.id_names_dirty);
}
#[test]
fn fetch_session_abandoned_request_requires_full_map_and_closes_known_session() {
    let topic = session_topic([1; 16], 0);
    let mut session = BrokerFetchSession::default();
    let first = prepare_session(&mut session, &[topic.as_plan()], 17);
    assert_eq!(first.metadata, FetchMetadata::INITIAL);
    session.response(&session_header(0, 91), 17).unwrap();
    let second = prepare_session(&mut session, &[topic.as_plan()], 17);
    assert_eq!(second.metadata, FetchMetadata::new(91, 1));
    assert!(second.topics.is_empty());
    // No response was observed; an outer future may have been canceled.
    let third = prepare_session(&mut session, &[topic.as_plan()], 17);
    assert_eq!(third.metadata, FetchMetadata::new(91, 0));
    assert_eq!(third.topics.len(), 1);
    assert!(third.forgotten.is_empty());
}
#[test]
fn fetch_session_topic_id_replacement_forgets_old_identity() {
    let mut session = BrokerFetchSession::default();
    let _ = prepare_topic(&mut session, [1; 16], 0, 17);
    session.response(&session_header(0, 91), 17).unwrap();
    let request = prepare_topic(&mut session, [2; 16], 0, 17);
    assert_eq!(request.topics[0].topic_id, [2; 16]);
    assert_eq!(request.forgotten[0].topic_id, [1; 16]);
    assert_eq!(request.forgotten[0].partitions, [0]);
}
#[test]
fn fetch_session_failure_or_malformed_header_resets_before_partition_application() {
    for code in [
        error::FETCH_SESSION_ID_NOT_FOUND,
        error::INVALID_FETCH_SESSION_EPOCH,
        error::FETCH_SESSION_TOPIC_ID_ERROR,
    ] {
        let mut session = BrokerFetchSession::default();
        let _ = prepare_topic(&mut session, [1; 16], 0, 17);
        session.response(&session_header(0, 91), 17).unwrap();
        let _ = prepare_topic(&mut session, [1; 16], 0, 17);
        assert!(
            matches!(session.response(&session_header(code, 0), 17), Err(Error::Broker { code: got, .. }) if got == code)
        );
        let request = prepare_topic(&mut session, [1; 16], 0, 17);
        assert!(request.metadata.is_full());
        assert_eq!(request.topics.len(), 1);
        if code == error::FETCH_SESSION_ID_NOT_FOUND {
            assert_eq!(request.metadata, FetchMetadata::INITIAL);
        } else {
            assert_eq!(request.metadata, FetchMetadata::new(91, 0));
        }
    }
    let mut session = BrokerFetchSession::default();
    let _ = prepare_topic(&mut session, [1; 16], 0, 17);
    assert!(session.response(&Bytes::from_static(&[0; 6]), 17).is_err());
    assert!(prepare_topic(&mut session, [1; 16], 0, 17)
        .metadata
        .is_full());
}
#[test]
fn fetch_session_decline_version_change_and_epoch_wrap() {
    let mut session = BrokerFetchSession::default();
    let _ = prepare_topic(&mut session, [1; 16], 0, 17);
    session.response(&session_header(0, 0), 17).unwrap();
    assert_eq!(prepare_topic(&mut session, [1; 16], 0, 17).topics.len(), 1);
    session.response(&session_header(0, 91), 17).unwrap();
    session.metadata = FetchMetadata::new(91, i32::MAX);
    let _ = prepare_topic(&mut session, [1; 16], 0, 17);
    session.response(&session_header(0, 91), 17).unwrap();
    assert_eq!(session.metadata, FetchMetadata::new(91, 1));
    let changed = prepare_topic(&mut session, [1; 16], 0, 12);
    assert!(changed.metadata.is_full());
    assert_eq!(changed.topics.len(), 1);
    let legacy = prepare_topic(&mut session, [1; 16], 0, 6);
    assert_eq!(legacy.metadata, FetchMetadata::LEGACY);
    assert_eq!(legacy.topics.len(), 1);
    assert!(session.partitions.is_empty());
}
