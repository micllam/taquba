//! In-process registry of tasks waiting for a job's terminal transition.
//!
//! A terminal transition registers a [`Mark`] when it is staged. The durable
//! task settles the mark once the commit is durable, with the outcome that the
//! transition wrote, so a waiter learns the outcome without a second read. A
//! mark that ends without a settlement, after a conflict or a close of the
//! store, wakes the waiters to read again.
//!
//! A waiter registers its job id, reads the record of the job at a sequence
//! number of the store and then resolves the read with
//! [`CompletionWaiters::resolve`], which takes the lock of the registry. A
//! terminal or absent record with a mark is the state of a transition that is
//! not yet durable, so the wait continues until the mark ends. A wait that
//! starts during the flush of a transition therefore receives its outcome. A
//! terminal or absent record without a mark is reported once the durable
//! sequence number of the store reaches the sequence number of the read, so a
//! wait reports only a durable state.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::oneshot;

use crate::WaitOutcome;
use crate::job::{JobRecord, JobStatus};
use crate::txn::Durable;

#[derive(Default)]
pub(crate) struct CompletionWaiters {
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    next_key: u64,
    waiters: HashMap<String, Vec<(u64, oneshot::Sender<Wake>)>>,
    /// The count of the terminal transitions in flight of each job id.
    marks: HashMap<String, usize>,
}

/// What a registration receives.
#[derive(Debug)]
pub(crate) enum Wake {
    /// The outcome of a settled terminal transition.
    Outcome(WaitOutcome),
    /// A terminal transition ended without a settlement, so the wait must read
    /// the record again.
    Recheck,
}

/// What a wait does with the read of its record, from
/// [`CompletionWaiters::resolve`].
pub(crate) enum Resolved {
    /// Report this outcome of a settled transition.
    Settled(WaitOutcome),
    /// Report this outcome of the read once the read is durable.
    Read(WaitOutcome),
    /// Wait for the wake of the registration.
    Wait,
    /// Register and read again.
    Recheck,
}

/// One registered waiter. Dropping it withdraws the registration.
pub(crate) struct Registration {
    registry: Arc<CompletionWaiters>,
    id: String,
    key: u64,
    receiver: oneshot::Receiver<Wake>,
}

/// A terminal transition of a job in flight, from its staging until the durable
/// task settles it. A drop without a settlement wakes the waiters of the job to
/// read again.
pub(crate) struct Mark {
    registry: Arc<CompletionWaiters>,
    id: String,
    settled: bool,
}

impl std::fmt::Debug for Mark {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Mark").field("id", &self.id).finish()
    }
}

impl CompletionWaiters {
    /// Register a waiter for `id`. The call is synchronous, which lets a caller
    /// register before its first await.
    pub(crate) fn register(self: &Arc<Self>, id: &str) -> Registration {
        let (sender, receiver) = oneshot::channel();
        let key = {
            let mut inner = self.lock();
            let key = inner.next_key;
            inner.next_key += 1;
            inner
                .waiters
                .entry(id.to_string())
                .or_default()
                .push((key, sender));
            key
        };
        Registration {
            registry: self.clone(),
            id: id.to_string(),
            key,
            receiver,
        }
    }

    /// Register a terminal transition of the job `id` in flight.
    pub(crate) fn mark(self: &Arc<Self>, id: &str) -> Mark {
        *self.lock().marks.entry(id.to_string()).or_default() += 1;
        Mark {
            registry: self.clone(),
            id: id.to_string(),
            settled: false,
        }
    }

    /// Resolve the read `read` of the record of the wait `registration`, under
    /// the lock of the registry:
    ///
    /// - A wake that the registration has received is returned.
    /// - A terminal or absent record with a mark continues the wait, because
    ///   the transition that wrote or removed the record is not yet durable.
    /// - Any other terminal or absent record is the outcome of the read.
    /// - A record in another state continues the wait.
    pub(crate) fn resolve(
        &self,
        registration: &mut Registration,
        read: Option<JobRecord>,
    ) -> Resolved {
        let inner = self.lock();
        match registration.receiver.try_recv() {
            Ok(Wake::Outcome(outcome)) => return Resolved::Settled(outcome),
            Ok(Wake::Recheck) => return Resolved::Recheck,
            Err(_) => {}
        }
        let marked = inner.marks.contains_key(&registration.id);
        match read {
            Some(job) if !matches!(job.status, JobStatus::Done | JobStatus::Dead) => Resolved::Wait,
            _ if marked => Resolved::Wait,
            Some(job) if job.status == JobStatus::Done => {
                Resolved::Read(WaitOutcome::Done(Box::new(job)))
            }
            Some(job) => Resolved::Read(WaitOutcome::Dead(Box::new(job))),
            None => Resolved::Read(WaitOutcome::NotFound),
        }
    }

    /// Whether the registry is without a waiter and without a mark.
    #[cfg(test)]
    pub(crate) fn inner_is_empty(&self) -> bool {
        let inner = self.lock();
        inner.waiters.is_empty() && inner.marks.is_empty()
    }

    /// Whether a waiter is registered.
    #[cfg(test)]
    pub(crate) fn has_waiter(&self) -> bool {
        !self.lock().waiters.is_empty()
    }

    fn withdraw(&self, id: &str, key: u64) {
        let mut inner = self.lock();
        if let Some(waiters) = inner.waiters.get_mut(id) {
            waiters.retain(|(k, _)| *k != key);
            if waiters.is_empty() {
                inner.waiters.remove(id);
            }
        }
    }

    /// End a mark of `id` and send `wake` to every waiter of `id`, under the
    /// lock of the registry. A wait that resolves its read therefore finds the
    /// mark or the wake.
    fn end_mark(&self, id: &str, wake: impl Fn() -> Wake) {
        let mut inner = self.lock();
        if let Some(count) = inner.marks.get_mut(id) {
            *count -= 1;
            if *count == 0 {
                inner.marks.remove(id);
            }
        }
        for (_, sender) in inner.waiters.remove(id).unwrap_or_default() {
            let _ = sender.send(wake());
        }
    }

    /// Wake every waiter to read again. The store has closed, so the read of
    /// each wait fails with the error of the store.
    pub(crate) fn wake_all(&self) {
        let waiters = std::mem::take(&mut self.lock().waiters);
        for (_, sender) in waiters.into_values().flatten() {
            let _ = sender.send(Wake::Recheck);
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().expect("completion waiters lock")
    }
}

impl Mark {
    /// Deliver `outcome` to the waiters of the job and end the mark. The proof
    /// `_durable` shows that the commit of the transition is durable.
    pub(crate) fn settle(mut self, _durable: &Durable, outcome: WaitOutcome) {
        self.settled = true;
        self.registry
            .end_mark(&self.id, || Wake::Outcome(outcome.clone()));
    }
}

impl Drop for Mark {
    fn drop(&mut self) {
        if !self.settled {
            self.registry.end_mark(&self.id, || Wake::Recheck);
        }
    }
}

impl Registration {
    /// The outcome, if it was delivered already.
    #[cfg(test)]
    pub(crate) fn try_outcome(&mut self) -> Option<WaitOutcome> {
        match self.receiver.try_recv().ok()? {
            Wake::Outcome(outcome) => Some(outcome),
            Wake::Recheck => None,
        }
    }

    /// The channel the wake arrives on.
    pub(crate) fn receiver(&mut self) -> &mut oneshot::Receiver<Wake> {
        &mut self.receiver
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.registry.withdraw(&self.id, self.key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_settled_outcome_reaches_every_waiter_of_that_job_only() {
        let registry = Arc::new(CompletionWaiters::default());
        let mut a = registry.register("a");
        let mut b = registry.register("a");
        let mut other = registry.register("b");
        let mark = registry.mark("a");
        mark.settle(&Durable::proof(), WaitOutcome::Cancelled);
        assert!(matches!(a.try_outcome(), Some(WaitOutcome::Cancelled)));
        assert!(matches!(b.try_outcome(), Some(WaitOutcome::Cancelled)));
        assert!(other.try_outcome().is_none());
        assert!(!registry.inner_is_empty());
        drop(other);
        assert!(registry.inner_is_empty());
    }

    #[tokio::test]
    async fn a_dropped_registration_is_withdrawn() {
        let registry = Arc::new(CompletionWaiters::default());
        drop(registry.register("a"));
        assert!(registry.inner_is_empty());
    }

    use crate::test_util::*;

    /// Poll `fut` once with a no-op waker. A pending result shows the future
    /// reached its first await, which for `wait_for_completion` is past the
    /// waiter registration.
    fn poll_once<F: std::future::Future>(fut: std::pin::Pin<&mut F>) -> std::task::Poll<F::Output> {
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        fut.poll(&mut cx)
    }

    #[tokio::test]
    async fn test_wait_for_completion_unknown_id_is_not_found() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let outcome = q.wait_for_completion("does-not-exist").await.unwrap();
        assert!(matches!(outcome, WaitOutcome::NotFound), "{outcome:?}");
        q.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn test_wait_for_completion_pending_times_out() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let id = q.enqueue("work", b"payload".to_vec()).await.unwrap();
        let outcome = q
            .wait_for_completion_timeout(&id, Duration::from_secs(60))
            .await
            .unwrap();
        assert!(outcome.is_none(), "{outcome:?}");
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_wait_for_completion_wakes_on_ack() {
        // Default retention deletes the record on ack. The waiter receives it
        // from the settlement.
        let q = Queue::open(make_store(), "test").await.unwrap();
        let id = q.enqueue("work", b"payload".to_vec()).await.unwrap();

        let waiter = q.wait_for_completion(&id);
        tokio::pin!(waiter);
        assert!(poll_once(waiter.as_mut()).is_pending());

        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.ack(&job).await.unwrap();

        match waiter.await.unwrap() {
            WaitOutcome::Done(record) => {
                assert_eq!(record.id, id);
                assert_eq!(record.status, JobStatus::Done);
                assert!(record.completed_at.is_some());
                assert_eq!(record.payload, inline(b"payload"));
            }
            other => panic!("expected Done(record), got {other:?}"),
        }
        assert!(q.view().get_job(&id).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_wait_for_completion_wakes_on_exhausted_nack() {
        let opts = OpenOptions {
            default_queue_config: QueueConfig {
                max_attempts: 1,
                ..QueueConfig::default()
            },
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();
        let id = q.enqueue("work", b"payload".to_vec()).await.unwrap();

        let waiter = q.wait_for_completion(&id);
        tokio::pin!(waiter);
        assert!(poll_once(waiter.as_mut()).is_pending());

        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.nack(&job, "transient").await.unwrap();

        match waiter.await.unwrap() {
            WaitOutcome::Dead(record) => {
                assert_eq!(record.id, id);
                assert_eq!(record.status, JobStatus::Dead);
                assert_eq!(record.last_error.as_deref(), Some("transient"));
            }
            other => panic!("expected Dead(record), got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_wait_for_completion_wakes_on_cancel_removed() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let id = q.enqueue("work", b"payload".to_vec()).await.unwrap();

        let waiter = q.wait_for_completion(&id);
        tokio::pin!(waiter);
        assert!(poll_once(waiter.as_mut()).is_pending());

        assert_eq!(q.cancel(&id).await.unwrap(), CancelOutcome::Removed);

        assert!(matches!(waiter.await.unwrap(), WaitOutcome::Cancelled));
        assert!(q.view().get_job(&id).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_wait_for_completion_does_not_wake_on_cancel_requested() {
        // A `Claimed` cancel fires the token but the job is still in flight.
        // The wait continues until the worker settles the claim.
        let q = Queue::open(make_store(), "test").await.unwrap();
        q.enqueue("work", b"payload".to_vec()).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        let id = job.id.clone();

        let waiter = q.wait_for_completion(&id);
        tokio::pin!(waiter);
        assert!(poll_once(waiter.as_mut()).is_pending());

        assert_eq!(q.cancel(&id).await.unwrap(), CancelOutcome::Requested);
        assert!(poll_once(waiter.as_mut()).is_pending());

        q.ack(&job).await.unwrap();
        assert!(matches!(waiter.await.unwrap(), WaitOutcome::Done(_)));
    }

    #[tokio::test]
    async fn test_wait_for_completion_returns_immediately_for_a_dead_job_without_its_payload_object()
     {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();
        q.enqueue("work", vec![7u8; 256]).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        let id = job.id.clone();
        q.dead_letter(&job, "permanent").await.unwrap();
        delete_payload_objects(&store).await;

        match q.wait_for_completion(&id).await.unwrap() {
            WaitOutcome::Dead(record) => {
                assert_eq!(record.id, id);
                assert_eq!(record.status, JobStatus::Dead);
                assert_eq!(record.last_error.as_deref(), Some("permanent"));
            }
            other => panic!("expected Dead(record), got {other:?}"),
        }
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_wait_for_completion_fan_out_to_multiple_waiters() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let id = q.enqueue("work", b"payload".to_vec()).await.unwrap();

        let mut waiters = Vec::new();
        for _ in 0..4 {
            let mut waiter = Box::pin(q.wait_for_completion(&id));
            assert!(poll_once(waiter.as_mut()).is_pending());
            waiters.push(waiter);
        }

        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.dead_letter(&job, "permanent").await.unwrap();

        for waiter in waiters {
            match waiter.await.unwrap() {
                WaitOutcome::Dead(record) => {
                    assert_eq!(record.id, id);
                    assert_eq!(record.status, JobStatus::Dead);
                    assert_eq!(record.last_error.as_deref(), Some("permanent"));
                }
                other => panic!("waiter saw {other:?}, expected Dead(record)"),
            }
        }
    }

    #[tokio::test]
    async fn test_wait_for_completion_delivers_the_stored_record_of_an_offloaded_job() {
        // Covers the three settlements that hold a stored record: ack, worker
        // dead-letter and reaper dead-letter.
        fn assert_stored(record: &JobRecord) {
            assert!(matches!(record.payload, Payload::Offloaded(_)));
        }

        let clock = Arc::new(MockClock::new(1_000_000));
        let opts = OpenOptions {
            reaper_interval: Duration::from_secs(3600),
            clock: clock.clone(),
            default_queue_config: QueueConfig {
                max_attempts: 1,
                ..offload_opts().default_queue_config
            },
            ..offload_opts()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();
        let payload = vec![7u8; 256];

        let id = q.enqueue("work", payload.clone()).await.unwrap();
        let waiter = q.wait_for_completion(&id);
        tokio::pin!(waiter);
        assert!(poll_once(waiter.as_mut()).is_pending());
        let job = q
            .claim("work", Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        q.ack(&job).await.unwrap();
        match waiter.await.unwrap() {
            WaitOutcome::Done(record) => assert_stored(&record),
            other => panic!("expected Done(record), got {other:?}"),
        }

        let id = q.enqueue("work", payload.clone()).await.unwrap();
        let waiter = q.wait_for_completion(&id);
        tokio::pin!(waiter);
        assert!(poll_once(waiter.as_mut()).is_pending());
        let job = q
            .claim("work", Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        q.dead_letter(&job, "permanent").await.unwrap();
        match waiter.await.unwrap() {
            WaitOutcome::Dead(record) => assert_stored(&record),
            other => panic!("expected Dead(record), got {other:?}"),
        }

        let id = q.enqueue("work", payload.clone()).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        drop(job);
        let waiter = q.wait_for_completion(&id);
        tokio::pin!(waiter);
        assert!(poll_once(waiter.as_mut()).is_pending());
        clock.advance(Duration::from_secs(11));
        q.reap_now().await.unwrap();
        match waiter.await.unwrap() {
            WaitOutcome::Dead(record) => {
                assert_stored(&record);
                assert_eq!(record.last_error.as_deref(), Some("lease expired"));
            }
            other => panic!("expected Dead(record), got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_wait_for_completion_reports_a_removal_that_races_the_read() {
        // An outcome delivered after the registration takes precedence over
        // `NotFound` when the record is gone at the read.
        let q = Queue::open(make_store(), "test").await.unwrap();
        let id = q.enqueue("work", b"payload".to_vec()).await.unwrap();
        let mut registration = q.core.completion_waiters.register(&id);
        assert_eq!(q.cancel(&id).await.unwrap(), CancelOutcome::Removed);
        assert!(matches!(
            registration.try_outcome(),
            Some(WaitOutcome::Cancelled)
        ));
        assert!(q.core.completion_waiters.inner_is_empty());
    }

    /// A queue on a fault store, with the store.
    async fn open_on_fault_store() -> (Arc<FaultStore>, Arc<Queue>) {
        let faults = FaultStore::wrap();
        let store: Arc<dyn ObjectStore> = faults.clone();
        let q = Queue::open(store, "test").await.unwrap();
        (faults, Arc::new(q))
    }

    /// Run `transition` with its flush stopped, start a wait for `id` during
    /// the flush, then release the flush and return the outcome of the wait.
    async fn wait_during_the_flush(
        faults: &FaultStore,
        q: &Arc<Queue>,
        id: &str,
        transition: impl Future<Output = ()> + Send + 'static,
    ) -> WaitOutcome {
        faults.wal_put_gate.hold_next();
        let transition = tokio::spawn(transition);
        faults.wal_put_gate.reached().await;
        let wait = tokio::spawn({
            let (q, id) = (q.clone(), id.to_string());
            async move { q.wait_for_completion(&id).await }
        });
        while !q.core.completion_waiters.has_waiter() {
            tokio::task::yield_now().await;
        }
        // The yields let the wait resolve its read.
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert!(!wait.is_finished(), "the wait reported before the flush");
        faults.wal_put_gate.release();
        transition.await.unwrap();
        wait.await.unwrap().unwrap()
    }

    #[tokio::test]
    async fn a_wait_during_the_flush_of_a_terminal_transition_receives_its_outcome() {
        let (faults, q) = open_on_fault_store().await;
        let lease = Duration::from_secs(30);

        // An ack removes the record, so the read of the wait is without one.
        let id = q.enqueue("work", b"p".to_vec()).await.unwrap();
        let claim = q.claim("work", lease).await.unwrap().unwrap();
        let acked = {
            let q = q.clone();
            async move { q.ack(&claim).await.unwrap() }
        };
        let outcome = wait_during_the_flush(&faults, &q, &id, acked).await;
        assert!(matches!(outcome, WaitOutcome::Done(_)), "{outcome:?}");

        // A dead letter keeps the record, so the read finds a dead record that
        // is not yet durable.
        let id = q.enqueue("work", b"p".to_vec()).await.unwrap();
        let claim = q.claim("work", lease).await.unwrap().unwrap();
        let dead_lettered = {
            let q = q.clone();
            async move { q.dead_letter(&claim, "permanent").await.unwrap() }
        };
        let outcome = wait_during_the_flush(&faults, &q, &id, dead_lettered).await;
        assert!(matches!(outcome, WaitOutcome::Dead(_)), "{outcome:?}");

        let id = q.enqueue("work", b"p".to_vec()).await.unwrap();
        let cancelled = {
            let (q, id) = (q.clone(), id.clone());
            async move {
                q.cancel(&id).await.unwrap();
            }
        };
        let outcome = wait_during_the_flush(&faults, &q, &id, cancelled).await;
        assert!(matches!(outcome, WaitOutcome::Cancelled), "{outcome:?}");

        assert!(q.core.completion_waiters.inner_is_empty());
        Arc::into_inner(q).unwrap().close().await.unwrap();
    }

    /// A queue on `faults` with the mock clock `clock`, a reaper interval of 10
    /// ms, a dead retention of 50 ms and a single attempt per job.
    async fn open_for_sweeps(faults: &Arc<FaultStore>, clock: &MockClock) -> Arc<Queue> {
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            reaper_interval: Duration::from_millis(10),
            default_queue_config: QueueConfig {
                dead_retention: Some(Duration::from_millis(50)),
                max_attempts: 1,
                ..QueueConfig::default()
            },
            ..OpenOptions::default()
        };
        let store: Arc<dyn ObjectStore> = faults.clone();
        let q = Queue::open_with_options(store, "test", opts).await.unwrap();
        Arc::new(q)
    }

    /// Dead-letter a new job of `q` and return its id.
    async fn dead_job(q: &Queue) -> String {
        let id = q.enqueue("work", b"p".to_vec()).await.unwrap();
        let claim = q.claim("work", Duration::from_secs(30)).await;
        q.nack(&claim.unwrap().unwrap(), "boom").await.unwrap();
        id
    }

    /// Advance `clock` past the dead retention and wait until the retention
    /// sweep has removed the record of `id`.
    async fn sweep(q: &Queue, clock: &MockClock, id: &str) {
        clock.advance(Duration::from_secs(1));
        while q.view().get_job(id).await.unwrap().is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn a_wait_reports_a_removal_without_a_mark_once_it_is_durable() {
        let faults = FaultStore::wrap();
        let clock = MockClock::new(1_700_000_000_000);
        let q = open_for_sweeps(&faults, &clock).await;
        let id = dead_job(&q).await;

        // The retention sweep removes the dead record without a mark.
        let swept = {
            let (q, id) = (q.clone(), id.clone());
            async move { sweep(&q, &clock, &id).await }
        };
        let outcome = wait_during_the_flush(&faults, &q, &id, swept).await;
        assert!(matches!(outcome, WaitOutcome::NotFound), "{outcome:?}");
        Arc::into_inner(q).unwrap().close().await.unwrap();
    }

    #[tokio::test]
    async fn a_fence_fails_a_wait_on_a_state_that_is_not_durable() {
        let faults = FaultStore::wrap();
        let store: Arc<dyn ObjectStore> = faults.clone();
        let clock = MockClock::new(1_700_000_000_000);
        let q = open_for_sweeps(&faults, &clock).await;
        let swept = dead_job(&q).await;
        let acked = q.enqueue("work", b"p".to_vec()).await.unwrap();
        let claim = q.claim("work", Duration::from_secs(30)).await;
        let claim = claim.unwrap().unwrap();

        // An ack with a mark and a sweep without one are waiting for the same
        // flush.
        faults.wal_put_gate.hold_next();
        sweep(&q, &clock, &swept).await;
        let ack = tokio::spawn({
            let q = q.clone();
            async move { q.ack(&claim).await }
        });
        faults.wal_put_gate.reached().await;
        let waits: Vec<_> = [&swept, &acked]
            .into_iter()
            .map(|id| {
                let (q, id) = (q.clone(), id.clone());
                tokio::spawn(async move { q.wait_for_completion(&id).await })
            })
            .collect();
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }

        // A second writer fences the queue before the flush.
        let successor = Queue::open(store, "test").await.unwrap();
        faults.wal_put_gate.release();
        assert!(ack.await.unwrap().is_err());
        for wait in waits {
            let waited = wait.await.unwrap();
            assert!(
                matches!(waited, Err(crate::Error::Storage(_))),
                "{waited:?}"
            );
        }
        let job = successor.view().get_job(&swept).await.unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Dead);
        assert!(successor.view().get_job(&acked).await.unwrap().is_some());
        successor.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_wait_held_on_a_failed_transition_reads_again() {
        let q = Arc::new(Queue::open(make_store(), "test").await.unwrap());
        let id = q.enqueue("work", b"p".to_vec()).await.unwrap();
        let lease = Duration::from_secs(30);
        let claim = q.claim("work", lease).await.unwrap().unwrap();
        q.dead_letter(&claim, "permanent").await.unwrap();

        // A terminal transition of the dead job that is staged and never
        // commits.
        let scope = &q.core;
        let mut txn = scope.begin().unwrap();
        txn.stage_settle(&id, WaitOutcome::Cancelled);
        let wait = tokio::spawn({
            let (q, id) = (q.clone(), id.clone());
            async move { q.wait_for_completion(&id).await }
        });
        while !q.core.completion_waiters.has_waiter() {
            tokio::task::yield_now().await;
        }
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert!(!wait.is_finished(), "the mark did not hold the wait");

        drop(txn);
        let outcome = wait.await.unwrap().unwrap();
        assert!(matches!(outcome, WaitOutcome::Dead(_)), "{outcome:?}");
        assert!(q.core.completion_waiters.inner_is_empty());
        Arc::into_inner(q).unwrap().close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_bounded_wait_during_a_flush_ends_at_its_bound() {
        let (faults, q) = open_on_fault_store().await;
        let id = q.enqueue("work", b"p".to_vec()).await.unwrap();

        faults.wal_put_gate.hold_next();
        let cancel = tokio::spawn({
            let (q, id) = (q.clone(), id.clone());
            async move { q.cancel(&id).await }
        });
        faults.wal_put_gate.reached().await;
        let bound = Duration::from_millis(50);
        let waited = q.wait_for_completion_timeout(&id, bound).await.unwrap();
        assert!(waited.is_none(), "{waited:?}");

        faults.wal_put_gate.release();
        cancel.await.unwrap().unwrap();
        Arc::into_inner(q).unwrap().close().await.unwrap();
    }
}
