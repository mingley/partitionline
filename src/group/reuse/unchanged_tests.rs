use super::copy_member_id;

#[test]
fn an_unchanged_member_id_keeps_its_buffer() {
    let mut dest = String::from("member-1");
    let ptr = dest.as_ptr();
    let capacity = dest.capacity();
    copy_member_id(&mut dest, "member-1");
    assert_eq!(dest.as_ptr(), ptr);
    assert!(dest.capacity() >= capacity);
    copy_member_id(&mut dest, "member-2");
    assert_eq!(dest, "member-2");
}

#[test]
fn an_unchanged_join_subscription_keeps_its_buffer() {
    let topics = vec!["orders".to_string()];
    let mut names = Some(topics.clone());
    let ptr = names.as_ref().map(Vec::as_ptr);
    super::reuse_topic_names(&mut names, &topics);
    assert_eq!(names.as_ref().map(Vec::as_ptr), ptr);
    let changed = ["payments".to_string()];
    super::reuse_topic_names(&mut names, &changed);
    assert_eq!(names.as_deref(), Some(changed.as_slice()));
}

#[test]
fn an_unchanged_heartbeat_assignment_keeps_its_buffer() {
    let owned = vec![super::TopicPartitions {
        topic_id: [1; 16],
        partitions: vec![0, 1],
    }];
    let mut dest = Some(owned.clone());
    let ptr = dest.as_ref().map(Vec::as_ptr);
    super::reuse_topic_partitions(&mut dest, &Some(owned));
    assert_eq!(dest.as_ref().map(Vec::as_ptr), ptr);
    let changed = Some(vec![super::TopicPartitions {
        topic_id: [2; 16],
        partitions: vec![3],
    }]);
    super::reuse_topic_partitions(&mut dest, &changed);
    assert_eq!(dest, changed);
    super::reuse_topic_partitions(&mut dest, &None);
    assert!(dest.is_none());
}

/// An assignment applied while a heartbeat is in flight is still unsent.
#[test]
fn a_reply_clears_only_the_acknowledgement_it_answers() {
    let owned = |partitions: &[i32]| {
        Some(vec![crate::protocol::cgheartbeat::TopicPartitions {
            topic_id: [1; 16],
            partitions: partitions.to_vec(),
        }])
    };
    let pending = parking_lot::Mutex::new(owned(&[0]));
    super::clear_sent_ack(&pending, &None);
    assert_eq!(*pending.lock(), owned(&[0]));
    super::clear_sent_ack(&pending, &owned(&[0, 1]));
    assert_eq!(*pending.lock(), owned(&[0]));
    super::clear_sent_ack(&pending, &owned(&[0]));
    assert_eq!(*pending.lock(), None);
}
