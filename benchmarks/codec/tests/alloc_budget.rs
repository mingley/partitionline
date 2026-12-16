//! Exact cell budgets and fixtures live in `src/bin/check-census/alloc_budget.rs`.

mod common;

#[test]
fn alloc_budgets() {
    common::check("alloc_budget");
}
