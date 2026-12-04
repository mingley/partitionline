use partitionline::share::RouteFixture;
use std::alloc::{GlobalAlloc, Layout, System};
use std::future::{Future, poll_fn};
use std::hint::black_box;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

struct CountingSystem;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);

// Transparent forwarding to the same allocator. Count each allocation and realloc request.
unsafe impl GlobalAlloc for CountingSystem {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(new_size as u64, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}
#[global_allocator]
static SYSTEM: CountingSystem = CountingSystem;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut fixtures = Vec::new();
    for size in [1, 1025, 32768, 200000] {
        fixtures.push((size, RouteFixture::new(size).await));
    }
    let count: i32 = std::env::args().nth(1).unwrap().parse().unwrap();
    let shift: usize = std::env::args().nth(2).unwrap().parse().unwrap();
    println!("repeat,runs,missing,polls,allocations,requested_bytes,max_poll_ns,elapsed_ns");
    for repeat in -8..count {
        for step in 0..fixtures.len() {
            let (size, fixture) =
                &fixtures[(repeat.rem_euclid(4) as usize + step + shift) % fixtures.len()];
            for place in 0..2 {
                let missing = (repeat + place).rem_euclid(2) == 1;
                let before_allocs = ALLOCS.load(Ordering::Relaxed);
                let before_bytes = BYTES.load(Ordering::Relaxed);
                let began = Instant::now();
                let mut lookup = std::pin::pin!(fixture.node(black_box(missing)));
                let mut polls = 0;
                let mut longest = 0;
                let node = poll_fn(|cx| {
                    polls += 1;
                    let step = Instant::now();
                    let value = lookup.as_mut().poll(cx);
                    longest = longest.max(step.elapsed().as_nanos());
                    value
                })
                .await;
                let duration = began.elapsed().as_nanos();
                let allocations = ALLOCS.load(Ordering::Relaxed) - before_allocs;
                let bytes = BYTES.load(Ordering::Relaxed) - before_bytes;
                assert_eq!(black_box(node), (!missing).then_some(4));
                println!(
                    "{repeat},{size},{missing},{polls},{allocations},{bytes},{longest},{duration}"
                );
            }
        }
    }
}
