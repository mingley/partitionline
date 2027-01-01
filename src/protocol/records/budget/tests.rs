use super::*;

#[test]
fn excess_allocator_capacity_preserves_vector_and_budget() {
    let mut values = Vec::with_capacity(2);
    values.extend([11_u32, 22]);
    let original_capacity = values.capacity();
    let target = original_capacity + 2;
    let limit = original_capacity + target;
    let mut budget = DecodeMetadataBudget::with_limit(limit * std::mem::size_of::<u32>());
    budget.charge::<u32>(original_capacity).unwrap();
    let remaining = budget.remaining_slots::<u32>();
    let result = budget.reserve_using(&mut values, target, |replacement, requested| {
        replacement
            .try_reserve_exact(requested + 1)
            .map_err(|_| Error::protocol("test allocation failed"))
    });
    assert!(result.is_err());
    assert_eq!(values, [11, 22]);
    assert_eq!(values.capacity(), original_capacity);
    assert_eq!(budget.remaining_slots::<u32>(), remaining);

    let peak = std::cell::Cell::new(0);
    budget
        .reserve_using(&mut values, target, |replacement, requested| {
            replacement
                .try_reserve_exact(requested)
                .map_err(|_| Error::protocol("test allocation failed"))?;
            peak.set(original_capacity + replacement.capacity());
            Ok(())
        })
        .unwrap();
    assert_eq!(values, [11, 22]);
    assert!(values.capacity() >= target);
    assert!(peak.get() <= limit);
    assert_eq!(budget.remaining_slots::<u32>(), limit - values.capacity());
}
