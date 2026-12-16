mod common;

#[test]
fn seeded_json1k_payloads_and_allocation_baselines() {
    common::check("json1k");
}
