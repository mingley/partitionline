use super::*;

#[test]
fn a_short_topic_list_does_not_allocate_a_set() {
    let mut seen = ShortSet::new();
    assert!(seen.insert("orders"));
    assert!(seen.insert("payments"));
    assert!(!seen.insert("orders"));
    assert!(seen.contains(&"payments"));
    assert!(!seen.contains(&"trades"));
    assert_eq!(seen.heap.capacity(), 0);
    let names = [
        "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p", "q",
    ];
    let mut many = ShortSet::new();
    for name in names {
        assert!(many.insert(name));
    }
    assert!(many.heap.capacity() > 0);
    assert!(many.contains(&"a"));
    assert!(many.contains(&"q"));
    assert!(many.remove(&"a"));
    assert!(!many.contains(&"a"));
    assert!(many.contains(&"q"));
}
