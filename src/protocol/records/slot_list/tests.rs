use super::super::budget::MIN_DECODE_METADATA_BYTES;
use super::*;

#[test]
fn slot_list_hints_and_growth_obey_the_shared_budget() {
    let hinted = SlotList::<u8>::with_capacity(usize::MAX);
    let SlotList::Many(hinted) = hinted else {
        panic!("many slots")
    };
    assert!(hinted.capacity() <= 256);

    let mut budget = DecodeMetadataBudget::for_wire_limit(1);
    let mut slots = SlotList::<[u8; 512]>::try_with_budget(usize::MAX, &mut budget).unwrap();
    let initial = match &slots {
        SlotList::Many(items) => items.capacity(),
        _ => panic!("budget permits a bounded initial allocation"),
    };
    assert!(initial.saturating_mul(512) <= MIN_DECODE_METADATA_BYTES);
    for index in 0..initial {
        slots
            .try_push_with_budget([u8::try_from(index % 256).unwrap(); 512], &mut budget)
            .unwrap();
    }
    assert!(slots.try_push_with_budget([0; 512], &mut budget).is_err());
    assert_eq!(slots.len(), initial);
    assert_eq!(slots.first().unwrap().first(), Some(&0));
}
