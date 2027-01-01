//! Stopping background tasks.

use std::time::Instant;

/// Abort a spawned task if the caller drops it before joining.
pub(crate) struct AbortOnDrop<T> {
    pub(crate) task: tokio::task::JoinHandle<T>,
}

impl<T> AbortOnDrop<T> {
    pub(crate) fn new(task: tokio::task::JoinHandle<T>) -> Self {
        Self { task }
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl<T> std::future::Future for AbortOnDrop<T> {
    type Output = std::result::Result<T, tokio::task::JoinError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::pin::Pin::new(&mut self.task).poll(cx)
    }
}

/// Signal every task in a shutdown phase before yielding. Dropping the
/// close future during a wait must not detach the remaining tasks after
/// their handles have been removed from the producer.
pub(crate) async fn abort_and_wait<'a>(
    tasks: impl Iterator<Item = &'a tokio::task::JoinHandle<()>> + Clone,
    deadline: Option<Instant>,
) {
    let mut any = false;
    for task in tasks.clone() {
        task.abort();
        any = true;
    }
    if !any {
        return;
    }
    // Abort schedules cancellation. Preserve each task's bounded chance
    // to finish, including on a current-thread runtime after the deadline.
    for task in tasks {
        let mut turns = 0u32;
        while !task.is_finished() {
            let deadline_open = deadline.is_none_or(|deadline| Instant::now() < deadline);
            if (!deadline_open && turns >= 8) || turns >= 64 {
                break;
            }
            turns = turns.saturating_add(1);
            tokio::task::yield_now().await;
        }
    }
    // Idle socket watchers for the entire phase can run in the same turn.
    crate::net::settle_closed_socket().await;
}
