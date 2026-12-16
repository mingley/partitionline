mod common;

#[test]
fn planned_encoder_growth_uses_at_most_one_allocation() {
    common::check("reserve_reuse");
}
