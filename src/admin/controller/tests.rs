use super::*;

#[test]
fn a_result_finds_the_first_topic_it_matches() {
    let topics = [
        DeleteTopicState::by_id([9; 16]),
        DeleteTopicState::by_name("orders"),
        DeleteTopicState::by_name("orders"),
    ];
    let slots = TopicSlots::new(&topics);
    let find = |name, id| slots.find(&TopicResult::error(0, name, id));
    assert_eq!(find(Some("orders"), [9; 16]), Some(0));
    assert_eq!(find(Some("orders"), [0; 16]), Some(1));
    assert_eq!(find(None, [9; 16]), Some(0));
    assert_eq!(find(Some("other"), [1; 16]), None);
}
