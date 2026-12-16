//! Each allocation test runs one synchronous census outside libtest.
//! Keep the process-wide allocator so worker allocations still count.
mod alloc_budget;
mod decompress_budget;
mod json1k;
mod reserve_reuse;

#[global_allocator]
static ALLOC: codec::CountingAlloc = codec::CountingAlloc;

fn main() {
    let case = std::env::args().nth(1).expect("missing census name");
    match case.as_str() {
        "alloc_budget" => alloc_budget::run(),
        "decompress_budget" => decompress_budget::run(),
        "json1k" => json1k::run(),
        "reserve_reuse" => reserve_reuse::run(),
        _ => panic!("unknown census {case}"),
    }
    println!("census passed {case}");
}
