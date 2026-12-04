    #[tokio::test(flavor = "current_thread")]
    async fn profile_pending_drain_slices() {
        use std::future::{poll_fn, Future};
        use std::time::Instant;
        let mut pending = PendingRecords::new();
        let _spare = pending.extend_reusing(many_fetched(2_000_000)).await;
        let paused = PartitionMap::new();
        let mut bytes = 2_000_000;
        let mut totals = FetchTotals::new();
        let mut drain = std::pin::pin!(pending.drain(&paused, usize::MAX, &mut bytes, &mut totals));
        let mut slices = Vec::new();
        let start = Instant::now();
        let records = poll_fn(|cx| {
            let turn = Instant::now();
            let result = drain.as_mut().poll(cx);
            slices.push(turn.elapsed().as_nanos());
            result
        }).await;
        let elapsed = start.elapsed().as_nanos();
        assert_eq!(records.len(), 2_000_000);
        println!("DRAIN_SLICES {{\"elapsed_ns\":{elapsed},\"slices_ns\":{slices:?}}}");
    }
