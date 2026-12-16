//! Run the same serial reservation census without test-only dependencies.
#[path = "check-census/reserve_reuse.rs"]
mod reserve_reuse;

#[global_allocator]
static ALLOC: codec::CountingAlloc = codec::CountingAlloc;

fn main() {
    reserve_reuse::run();
}
