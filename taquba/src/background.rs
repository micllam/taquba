//! Background tasks of an open queue: a spawned task with a shutdown signal,
//! and the periodic tick of a task that runs on an interval.

use std::future::Future;
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{debug, error, warn};

use crate::error::Result;

/// A unit of work run once per tick by [`BackgroundTask::spawn_periodic`],
/// which owns the task and runs one step at a time.
pub(crate) trait Periodic: Send + 'static {
    /// Name used in the task's log lines.
    const NAME: &'static str;

    /// Run one tick. An error is logged at warn level and the task continues.
    fn step(&mut self) -> impl Future<Output = Result<()>> + Send;
}

/// A spawned task stopped by [`BackgroundTask::stop`]. The task is given a
/// [`Shutdown`] and must end once it is signalled, which dropping the handle
/// and a cancel of the task's parent token also do.
pub(crate) struct BackgroundTask<T = ()> {
    shutdown: DropGuard,
    handle: JoinHandle<T>,
}

impl<T: Send + 'static> BackgroundTask<T> {
    /// Spawn `run` with a shutdown signal that is a child of `parent`.
    pub(crate) fn spawn<F, Fut>(parent: &CancellationToken, run: F) -> Self
    where
        F: FnOnce(Shutdown) -> Fut,
        Fut: Future<Output = T> + Send + 'static,
    {
        let token = parent.child_token();
        let handle = tokio::spawn(run(Shutdown(token.clone())));
        Self {
            shutdown: token.drop_guard(),
            handle,
        }
    }

    /// Signal shutdown and wait for the task to finish. Returns its output, or
    /// `None` when the task panicked.
    pub(crate) async fn stop(self) -> Option<T> {
        self.shutdown.disarm().cancel();
        match self.handle.await {
            Ok(output) => Some(output),
            Err(e) => {
                error!("background task ended abnormally: {e}");
                None
            }
        }
    }

    /// Wait for the task to finish without a shutdown signal, for a task that
    /// ends by another signal. Returns its output, or `None` when the task
    /// panicked. A drop of the call signals shutdown.
    pub(crate) async fn join(self) -> Option<T> {
        let Self { shutdown, handle } = self;
        let output = match handle.await {
            Ok(output) => Some(output),
            Err(e) => {
                error!("background task ended abnormally: {e}");
                None
            }
        };
        drop(shutdown.disarm());
        output
    }

    #[cfg(test)]
    pub(crate) fn is_finished(&self) -> bool {
        self.handle.is_finished()
    }
}

impl BackgroundTask {
    /// Spawn `task` so that its [`Periodic::step`] runs once per `interval`
    /// until shutdown.
    pub(crate) fn spawn_periodic<P: Periodic>(
        parent: &CancellationToken,
        interval: Duration,
        mut task: P,
    ) -> BackgroundTask {
        BackgroundTask::spawn(parent, move |shutdown| async move {
            let mut ticker = Ticker::new(interval, shutdown);
            while ticker.tick().await {
                if let Err(e) = task.step().await {
                    warn!("{} error: {e}", P::NAME);
                }
            }
            debug!("{} stopped", P::NAME);
        })
    }
}

/// The shutdown signal of a [`BackgroundTask`].
pub(crate) struct Shutdown(CancellationToken);

impl Shutdown {
    /// Wait until shutdown is signalled, the [`BackgroundTask`] is dropped or
    /// the parent token is cancelled.
    pub(crate) async fn signalled(&self) {
        self.0.cancelled().await
    }
}

/// The periodic tick of a background task.
pub(crate) struct Ticker {
    interval: Duration,
    shutdown: Shutdown,
}

impl Ticker {
    pub(crate) fn new(interval: Duration, shutdown: Shutdown) -> Self {
        Self { interval, shutdown }
    }

    /// Wait for the next tick. Returns `false` once shutdown is signalled,
    /// which ends the task's loop.
    pub(crate) async fn tick(&mut self) -> bool {
        tokio::select! {
            _ = tokio::time::sleep(self.interval) => true,
            _ = self.shutdown.signalled() => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    struct SetOnDrop(Arc<AtomicBool>);

    impl Drop for SetOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stop_returns_the_output_after_the_current_tick() {
        let task = BackgroundTask::spawn(&CancellationToken::new(), |shutdown| async move {
            let mut ticker = Ticker::new(Duration::from_secs(1), shutdown);
            let mut ticks = 0u32;
            while ticker.tick().await {
                ticks += 1;
            }
            ticks
        });
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        assert_eq!(task.stop().await, Some(2));
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_the_handle_stops_the_task() {
        let dropped = Arc::new(AtomicBool::new(false));
        let guard = SetOnDrop(dropped.clone());
        let task = BackgroundTask::spawn(&CancellationToken::new(), |shutdown| async move {
            let _guard = guard;
            shutdown.signalled().await;
        });
        tokio::task::yield_now().await;
        assert!(!dropped.load(Ordering::SeqCst));
        drop(task);
        tokio::task::yield_now().await;
        assert!(dropped.load(Ordering::SeqCst));
    }
}
