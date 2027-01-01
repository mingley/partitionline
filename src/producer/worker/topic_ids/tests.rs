use super::super::in_flight::ProduceTopicIds;
use super::*;

#[test]
fn produce_topic_ids_keep_the_first_name_and_reject_a_shared_uuid() {
    let orders = Arc::<str>::from("orders");
    let orders_again = Arc::<str>::from("orders");
    let payments = Arc::<str>::from("payments");
    let id_a = [1u8; 16];
    let id_b = [2u8; 16];
    let kept = collect_produce_topic_ids([
        (&orders, Some(id_a)),
        (&orders_again, Some(id_b)),
        (&payments, Some(id_b)),
    ]);
    assert_eq!(kept.as_ref().map(Vec::len), Ok(2));
    assert_eq!(
        kept.as_ref()
            .ok()
            .and_then(|ids| ids.first())
            .map(|(topic, id)| (topic.as_ref(), *id)),
        Some(("orders", id_a))
    );
    assert_eq!(
        kept.as_ref()
            .ok()
            .and_then(|ids| ids.get(1))
            .map(|(topic, id)| (topic.as_ref(), *id)),
        Some(("payments", id_b))
    );
    assert_eq!(
        collect_produce_topic_ids([(&orders, Some(id_a)), (&payments, Some(id_a))])
            .as_ref()
            .map_err(String::as_str),
        Err("payments (ambiguous UUID)")
    );
    assert_eq!(
        collect_produce_topic_ids([(&payments, None)])
            .as_ref()
            .map_err(String::as_str),
        Err("payments")
    );
    assert_eq!(
        collect_produce_topic_ids([(&orders, Some([0; 16]))])
            .as_ref()
            .map(Vec::len),
        Ok(1)
    );
}

#[tokio::test(flavor = "current_thread")]
async fn one_produce_topic_id_stays_inline() {
    let orders = Arc::<str>::from("orders");
    let one = ProduceTopicIds::One((Arc::clone(&orders), [1; 16]));
    assert!(matches!(one, ProduceTopicIds::One(_)));
    assert_eq!(one.len(), 1);
    assert_eq!(
        one.first().map(|(topic, id)| (topic.as_ref(), *id)),
        Some(("orders", [1; 16]))
    );
    let folded = ProduceTopicIds::from_vec(vec![(orders, [1; 16])]);
    assert!(matches!(folded, ProduceTopicIds::One(_)));
    assert!(matches!(
        ProduceTopicIds::from_vec(Vec::new()),
        ProduceTopicIds::Empty
    ));
    let many = ProduceTopicIds::from_vec(vec![
        (Arc::<str>::from("orders"), [1; 16]),
        (Arc::<str>::from("payments"), [2; 16]),
    ]);
    assert!(matches!(many, ProduceTopicIds::Many(_)));
    assert_eq!(many.len(), 2);
}

#[tokio::test(flavor = "current_thread")]
async fn produce_topic_ids_keep_the_first_copy() {
    let orders = Arc::<str>::from("orders");
    let payments = Arc::<str>::from("payments");
    let ids = vec![
        (Arc::clone(&orders), [1; 16]),
        (Arc::clone(&payments), [2; 16]),
        (Arc::clone(&orders), [9; 16]),
        (Arc::<str>::from("zero"), [0; 16]),
    ];
    let mut by_name = HashMap::new();
    fill_topic_ids(&ids, &mut by_name);
    let name_capacity = by_name.capacity();
    assert!(name_capacity > 0);
    fill_topic_ids(&ids, &mut by_name);
    assert!(by_name.capacity() >= name_capacity);
    assert_eq!(
        topic_id_for(&ids, Some(&by_name), &orders).copied(),
        Some([1; 16])
    );
    assert_eq!(
        topic_id_for(&ids, Some(&by_name), &payments).copied(),
        Some([2; 16])
    );
    let zero = Arc::<str>::from("zero");
    assert_eq!(topic_id_for(&ids, Some(&by_name), &zero), None);
    let missing = Arc::<str>::from("missing");
    assert_eq!(topic_id_for(&ids, Some(&by_name), &missing), None);
    let one = vec![(Arc::clone(&orders), [4; 16])];
    assert_eq!(topic_id_for(&one, None, &orders).copied(), Some([4; 16]));
    let only_zero = vec![(Arc::clone(&payments), [0; 16])];
    assert_eq!(topic_id_for(&only_zero, None, &payments), None);

    let mut by_uuid = HashMap::new();
    fill_ids_by_uuid(&ids, &mut by_uuid);
    let uuid_capacity = by_uuid.capacity();
    assert!(uuid_capacity > 0);
    fill_ids_by_uuid(&ids, &mut by_uuid);
    assert!(by_uuid.capacity() >= uuid_capacity);
    assert_eq!(
        name_for_topic_id(&ids, Some(&by_uuid), [2; 16]),
        Some("payments")
    );
    assert_eq!(
        name_for_topic_id(&ids, Some(&by_uuid), [1; 16]),
        Some("orders")
    );
    assert_eq!(name_for_topic_id(&ids, Some(&by_uuid), [0; 16]), None);
    assert_eq!(
        name_for_topic_id(&ids, Some(&by_uuid), [9; 16]),
        Some("orders")
    );
    assert_eq!(name_for_topic_id(&one, None, [4; 16]), Some("orders"));
    assert_eq!(name_for_topic_id(&one, None, [1; 16]), None);
    let shared_id = vec![
        (Arc::clone(&orders), [7; 16]),
        (Arc::clone(&payments), [7; 16]),
    ];
    let mut shared = HashMap::new();
    fill_ids_by_uuid(&shared_id, &mut shared);
    assert_eq!(
        name_for_topic_id(&shared_id, Some(&shared), [7; 16]),
        Some("orders")
    );
}
