use std::borrow::Cow;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::claim::Claim;
use crate::effects::SettlementEffects;
use crate::error::{Error, Result};
use crate::job::JobRecord;
use crate::lease::LeaseHandle;
use crate::queue::Queue;

/// Boxed error type returned from [`Worker::process`].
pub type WorkerError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Marker error: returning this from [`Worker::process`] dead-letters the job
/// immediately, without a retry. The runner records the error's `Display`
/// output in the job's `last_error` field.
///
/// Use when the failure is *known* not to recover on retry.
///
/// ```rust,ignore
/// async fn process(
///     &self,
///     job: &JobRecord,
///     payload: &[u8],
///     _lease: &LeaseHandle,
/// ) -> Result<(), WorkerError> {
///     match http.send(...).await {
///         Ok(_) => Ok(()),
///         Err(e) if e.is_4xx() => Err(PermanentFailure::new(e.to_string()).into()),
///         Err(e) => Err(e.into()),
///     }
/// }
/// ```
#[derive(Debug, Clone)]
pub struct PermanentFailure {
    /// Human-readable reason, recorded on the job's `last_error` field.
    pub reason: String,
}

impl PermanentFailure {
    /// Build a [`PermanentFailure`] with a human-readable reason.
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

impl std::fmt::Display for PermanentFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}

impl std::error::Error for PermanentFailure {}

/// Wrapper error attaching [`SettlementEffects`] to a failure returned from
/// [`Worker::process`] or [`Worker::process_with_effects`].
///
/// The worker loop settles the wrapped error exactly as the unwrapped error,
/// and applies `effects` atomically with a settlement that dead-letters the
/// job. A wrapped [`PermanentFailure`] dead-letters through
/// [`crate::Queue::dead_letter_with`]. Any other wrapped error is reported
/// through [`crate::Queue::nack_with`], whose effects apply only once the job's
/// attempts are exhausted. Effects on a retried failure are discarded, so a
/// handler attaches them on every attempt. A dead-letter by the reaper or by
/// crash recovery at open runs without a worker, and the effects do not apply.
/// A layer that needs them reconciles through [`crate::Queue::commit_effects`].
///
/// ```rust,ignore
/// Err(FailWith::new(PermanentFailure::new("bad input"), effects).into())
/// ```
#[derive(Debug)]
pub struct FailWith {
    /// The failure itself. Settlement routing (dead-letter or retry) follows
    /// this error.
    pub error: WorkerError,
    /// Effects applied atomically with a dead-lettering settlement of this
    /// failure.
    pub effects: SettlementEffects,
}

impl FailWith {
    /// Attach `effects` to `error`.
    pub fn new(error: impl Into<WorkerError>, effects: SettlementEffects) -> Self {
        Self {
            error: error.into(),
            effects,
        }
    }
}

impl std::fmt::Display for FailWith {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.error.fmt(f)
    }
}

impl std::error::Error for FailWith {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.error.as_ref())
    }
}

/// Implement this trait to define how a job is processed.
///
/// # Example
///
/// ```rust,ignore
/// struct EmailWorker;
///
/// impl taquba::Worker for EmailWorker {
///     async fn process(
///         &self,
///         _job: &taquba::JobRecord,
///         payload: &[u8],
///         _lease: &taquba::LeaseHandle,
///     ) -> Result<(), taquba::WorkerError> {
///         let to = std::str::from_utf8(payload)?;
///         send_email(to).await?;
///         Ok(())
///     }
/// }
/// ```
/// Implement exactly one of [`Worker::process`] and
/// [`Worker::process_with_effects`]. Each default delegates to the other, so a
/// type implementing neither fails to compile at its first use (the two default
/// futures embed each other, which rustc rejects as a layout cycle).
pub trait Worker: Send + Sync {
    /// Process a single claimed job.
    ///
    /// Return `Ok(())` to ack the job (mark it complete) or `Err(_)` to nack it
    /// (re-queue with backoff, or dead-letter once `attempts` reaches
    /// `max_attempts`). The returned error is converted to a string via
    /// `Display` and stored on the job's `last_error` field.
    ///
    /// `payload` has the payload bytes of the job. The record `job` is in its
    /// stored form, without the bytes of an offloaded payload, and the worker
    /// loop reads the bytes of either form before the call.
    ///
    /// `lease` extends the claim's lease for long-running work, through
    /// [`LeaseHandle::ensure_at_least`]. The claim itself stays with the worker
    /// loop, which settles the job when this returns, so an implementation
    /// cannot settle its own job mid-execution.
    ///
    /// Processing is called sequentially for each job in [`run_worker`], or
    /// concurrently up to the configured limit in [`run_worker_concurrent`].
    /// Implementations must be idempotent: Taquba delivers a job at least once.
    fn process(
        &self,
        job: &JobRecord,
        payload: &[u8],
        lease: &LeaseHandle,
    ) -> impl Future<Output = std::result::Result<(), WorkerError>> + Send {
        async move {
            self.process_with_effects(job, payload, lease)
                .await
                .map(|_| ())
        }
    }

    /// Process a single claimed job and return effects to apply atomically with
    /// its acknowledgement.
    ///
    /// Like [`Self::process`], but an `Ok` return contains
    /// [`SettlementEffects`] that the worker loop passes to
    /// [`crate::Queue::ack_with`], so follow-up enqueues and caller KV changes
    /// are written in the same transaction as the ack. Errors behave exactly as
    /// in [`Self::process`]. When a compare of the effects does not match, the
    /// worker loop nacks the job without the effects, so the job runs again
    /// against the current state within its attempts. The same applies to the
    /// effects of a [`FailWith`].
    fn process_with_effects(
        &self,
        job: &JobRecord,
        payload: &[u8],
        lease: &LeaseHandle,
    ) -> impl Future<Output = std::result::Result<SettlementEffects, WorkerError>> + Send {
        async move {
            self.process(job, payload, lease)
                .await
                .map(|()| SettlementEffects::default())
        }
    }
}

/// Run a polling worker loop: claim the next job, call [`Worker::process`],
/// then ack on success or nack on failure.
///
/// `shutdown` is any future that resolves when the worker must stop. Common
/// choices:
/// - `tokio::signal::ctrl_c()` - exit on Ctrl-C
/// - `async move { rx.await.ok(); }` - exit when a oneshot fires
/// - `std::future::pending::<()>()` - never exit
///
/// The worker stops only at safe points: between jobs and while the queue is
/// idle. An in-flight `process` call always finishes, so a graceful restart
/// does not leave the claim to the reaper, which consumes a retry. The drain
/// does not have an internal bound, and the process supervisor's kill timeout
/// bounds it. A killed process is recovered at the next open, where every
/// claimed job is requeued immediately and its next claim consumes one attempt.
///
/// Once the store closes, including at a fence by a second writer, the loop
/// drops the in-flight `process` future without a settlement and returns
/// [`Error::QueueEnded`], or [`Error::Storage`] when the store fails during a
/// claim. The handler stops at its next await point. Blocking code and a task
/// that the handler spawned continue to run.
///
/// `poll_interval` is the maximum time the loop will wait on an empty queue
/// before re-checking. In-process inserts wake the loop immediately via the
/// queue-scoped notify (one waiting worker per inserted job), so this only
/// bounds the latency of out-of-band events, such as a scheduled job becoming
/// due.
///
/// The loop reads the payload of each claimed job with
/// [`QueueView::payload`](crate::QueueView::payload) and passes the record and
/// the payload bytes to [`Worker::process`]. The loop dead-letters a job whose
/// payload object is missing, with [`Error::PayloadMissing`] as the error. A
/// job that was removed before the read has lost its claim, and the loop
/// continues without a settlement, as after [`Error::ClaimLost`]. The fetch is
/// part of the attempt: the loop nacks a job whose fetch the payload store
/// fails, with the error of the store, as it nacks a job whose handler fails. A
/// fetch that outlasts the lease leaves the job to the reaper without a call of
/// the handler.
///
/// Errors from the claim path terminate the loop and propagate. Settlement
/// failures do not: they affect only the one job. A settlement that the queue
/// rejects with a permanent error, such as effects that write and delete one
/// key, dead-letters the job without its effects, with that error. When a job
/// outlives its lease and the reaper requeues it, the late settlement fails
/// with [`Error::ClaimLost`]. The loop logs it and continues, and the
/// redelivered attempt settles the job instead. Size the queue's lease to cover
/// the payload fetch and the processing time so late settlements are rare, or
/// have a long-running [`Worker::process`] extend it through the
/// [`LeaseHandle`] it was given: renewal advances the lease and leaves the
/// claim valid for the settlement the loop performs afterwards.
pub async fn run_worker<W, F>(
    queue_handle: &Queue,
    queue: &str,
    worker: &W,
    poll_interval: Duration,
    shutdown: F,
) -> Result<()>
where
    W: Worker,
    F: Future<Output = ()>,
{
    let mut shutdown = std::pin::pin!(shutdown);
    loop {
        match queue_handle.claim_next(queue).await? {
            Some(claim) => {
                // Shutdown does not interrupt `process`, so a job claimed while
                // shutdown was signalled still finishes.
                if let Some(delivery) = fetch_payload(queue_handle, queue, claim).await {
                    process_and_settle(queue_handle, queue, worker, delivery).await;
                }
                if check_shutdown(shutdown.as_mut()) {
                    debug!(queue = queue, "worker shutdown requested");
                    return Ok(());
                }
            }
            None => {
                // Empty queue: wait for new work, the poll timeout or shutdown.
                // This is the only point where shutdown can interrupt the loop.
                // A closed store fails the next claim.
                tokio::select! {
                    biased;
                    _ = &mut shutdown => {
                        debug!(queue = queue, "worker shutdown requested");
                        return Ok(());
                    }
                    _ = queue_handle.store_closed() => {}
                    _ = queue_handle.wait_for_jobs_on(queue, poll_interval) => {}
                }
            }
        }
    }
}

/// Run a concurrent polling worker loop that processes up to `concurrency` jobs
/// simultaneously.
///
/// Behaves like [`run_worker`] but spawns each job onto a
/// [`tokio::task::JoinSet`] so up to `concurrency` jobs run in parallel. Jobs
/// are claimed in batches sized to the free capacity via
/// [`Queue::claim_batch`], so a backlog costs one claim transaction per batch.
/// Each job is still processed and acked individually. On shutdown the loop
/// stops claiming new work and waits for the in-flight set to drain before
/// returning, without an internal bound. [`run_worker`] describes recovery from
/// a supervisor kill.
///
/// Each spawned job fetches its own payload, so a slow fetch delays its job
/// alone. A claim error ends the loop like a shutdown: the loop waits for the
/// in-flight set to drain and then returns the error. Settlement failures and
/// panics inside spawned tasks are logged but do not terminate the loop.
/// [`run_worker`] describes a missing payload object, the job after a failure
/// of the payload store, the [`Error::ClaimLost`] case and the end of the
/// queue.
pub async fn run_worker_concurrent<W, F>(
    queue_handle: &Arc<Queue>,
    queue: &str,
    worker: Arc<W>,
    concurrency: usize,
    poll_interval: Duration,
    shutdown: F,
) -> Result<()>
where
    W: Worker + 'static,
    F: Future<Output = ()>,
{
    assert!(concurrency > 0, "concurrency must be at least 1");
    let mut set = tokio::task::JoinSet::new();
    let mut shutdown = std::pin::pin!(shutdown);
    let mut error = None;

    'main: loop {
        // Reap completed tasks (non-blocking) and log any panics.
        while let Some(result) = set.try_join_next() {
            note_task_result(queue, result);
        }

        // If at capacity, wait for one slot to free up. Shutdown can interrupt
        // this wait. Spawned tasks already running are drained at the bottom of
        // the loop.
        if set.len() >= concurrency {
            tokio::select! {
                biased;
                _ = &mut shutdown => break 'main,
                r = set.join_next() => {
                    if let Some(result) = r {
                        note_task_result(queue, result);
                    }
                }
            }
            continue;
        }

        // Claim up to the free capacity in one transaction. If the queue is
        // non-empty, spawn each claimed job and loop. If empty, wait for new
        // work or shutdown.
        let free = concurrency - set.len();
        let lease = queue_handle.queue_config(queue).lease_duration;
        let jobs = match queue_handle.claim_batch(queue, free, lease).await {
            Ok(jobs) => jobs,
            Err(e) => {
                error = Some(e);
                break 'main;
            }
        };
        if jobs.is_empty() {
            tokio::select! {
                biased;
                _ = &mut shutdown => break 'main,
                _ = queue_handle.store_closed() => {}
                _ = queue_handle.wait_for_jobs_on(queue, poll_interval) => {}
            }
            continue;
        }
        for claim in jobs {
            let q = queue_handle.clone();
            let w = worker.clone();
            let queue_owned = queue.to_string();
            set.spawn(async move {
                if let Some(delivery) = fetch_payload(&q, &queue_owned, claim).await {
                    process_and_settle(&q, &queue_owned, w.as_ref(), delivery).await;
                }
            });
        }
        if check_shutdown(shutdown.as_mut()) {
            break 'main;
        }
    }

    debug!(queue = queue, in_flight = set.len(), "draining workers");
    while let Some(result) = set.join_next().await {
        note_task_result(queue, result);
    }
    error.map_or(Ok(()), Err)
}

/// A claim with the payload bytes that [`Worker::process`] receives.
struct Delivery {
    claim: Claim,
    /// The fetched bytes of an offloaded payload, and `None` for an inline
    /// payload, whose bytes are in the record of the claim.
    fetched: Option<Vec<u8>>,
}

impl Delivery {
    fn payload(&self) -> &[u8] {
        match &self.fetched {
            Some(bytes) => bytes,
            None => self
                .claim
                .payload
                .inline()
                .expect("an unfetched payload is inline"),
        }
    }
}

/// Fetch the offloaded payload of `claim` for [`Worker::process`]. The call
/// returns `None` for a job that it does not deliver: it dead-letters a job
/// whose payload object is missing, it nacks a job whose fetch the payload
/// store fails, and it leaves a removed job and a claim whose lease ended
/// during the fetch without a settlement.
async fn fetch_payload(queue_handle: &Queue, queue: &str, claim: Claim) -> Option<Delivery> {
    let fetched = match queue_handle.view().payload(&claim).await {
        Ok(Some(Cow::Borrowed(_))) => None,
        Ok(Some(Cow::Owned(bytes))) => Some(bytes),
        Ok(None) => {
            warn!(queue = queue, job_id = %claim.id, "job removed before its payload fetch; the claim has ended");
            return None;
        }
        Err(missing @ Error::PayloadMissing { .. }) => {
            warn!(queue = queue, job_id = %claim.id, "payload object missing; the job is dead-lettered");
            if let Err(e) = queue_handle.dead_letter(&claim, &missing.to_string()).await {
                warn!(queue = queue, job_id = %claim.id, "dead letter of a job without its payload object failed: {e}");
            }
            return None;
        }
        Err(e) => {
            warn!(queue = queue, job_id = %claim.id, "payload fetch failed; the job is nacked: {e}");
            if let Err(e) = queue_handle.nack(&claim, &e.to_string()).await {
                warn!(queue = queue, job_id = %claim.id, "nack of a job whose payload fetch failed failed: {e}");
            }
            return None;
        }
    };
    // The reaper may already have delivered the job of an expired lease again.
    let now = queue_handle.clock().now_ms();
    if !queue_handle
        .lease_expiry(&claim)
        .is_some_and(|expires_at| expires_at > now)
    {
        warn!(queue = queue, job_id = %claim.id, "lease ended during the payload fetch; the job is left to the reaper");
        return None;
    }
    Some(Delivery { claim, fetched })
}

/// Log a spawned worker task that ended by panic. A settlement failure is
/// logged by the task itself.
fn note_task_result(queue: &str, result: std::result::Result<(), tokio::task::JoinError>) {
    if let Err(e) = result {
        warn!(queue = queue, "worker task panicked: {e}");
    }
}

/// Process one claimed job and apply its settlement (ack with effects, nack or
/// dead-letter). A settlement failure affects one job and does not stop the
/// loop. A [`Error::ClaimLost`] means the job outlived its lease and the reaper
/// requeued it, so the redelivered attempt settles it. A settlement that fails
/// with another permanent error, such as effects that the queue rejects,
/// dead-letters the job without the effects, with that error. A transient
/// failure leaves the claim to the reaper. A close of the store drops `process`
/// and skips the settlement.
async fn process_and_settle<W: Worker>(
    queue_handle: &Queue,
    queue: &str,
    worker: &W,
    delivery: Delivery,
) {
    let claim = &delivery.claim;
    let job_id = claim.id.clone();
    let process = worker.process_with_effects(claim.job(), delivery.payload(), claim.lease());
    let outcome = tokio::select! {
        biased;
        _ = queue_handle.store_closed() => None,
        outcome = process => Some(outcome),
    };
    let Some(outcome) = outcome else {
        warn!(
            queue = queue,
            job_id = %job_id,
            "store closed during processing; the job was dropped without a settlement"
        );
        return;
    };
    let settlement = match outcome {
        Ok(effects) => queue_handle.ack_with(claim, effects).await.map(|_| ()),
        Err(e) => {
            let (error, effects) = match e.downcast::<FailWith>() {
                Ok(wrapped) => (wrapped.error, wrapped.effects),
                Err(e) => (e, SettlementEffects::default()),
            };
            if error.downcast_ref::<PermanentFailure>().is_some() {
                queue_handle
                    .dead_letter_with(claim, &error.to_string(), effects)
                    .await
                    .map(|_| ())
            } else {
                queue_handle
                    .nack_with(claim, &error.to_string(), effects)
                    .await
                    .map(|_| ())
            }
        }
    };
    match settlement {
        Ok(()) => {}
        Err(err @ (Error::KvCompareFailed { .. } | Error::CountCompareFailed { .. })) => {
            if let Err(e) = queue_handle
                .nack_with(claim, &err.to_string(), SettlementEffects::default())
                .await
            {
                warn!(queue = queue, job_id = %job_id, "retry of a settlement whose compare failed failed: {e}");
            }
        }
        Err(Error::ClaimLost) => warn!(
            queue = queue,
            job_id = %job_id,
            "job lost its claim during processing; the redelivered attempt settles it"
        ),
        Err(Error::QueueEnded) => warn!(
            queue = queue,
            job_id = %job_id,
            "the queue ended before the settlement; the next open requeues the job"
        ),
        Err(e) if e.is_permanent() => {
            warn!(queue = queue, job_id = %job_id, "settlement rejected: {e}");
            let error = e.to_string();
            if let Err(e) = queue_handle
                .dead_letter_with(claim, &error, SettlementEffects::default())
                .await
            {
                warn!(queue = queue, job_id = %job_id, "dead-letter of a rejected settlement failed: {e}");
            }
        }
        Err(e) => warn!(queue = queue, job_id = %job_id, "settlement failed: {e}"),
    }
}

/// Whether the pinned shutdown future is resolved, polled without waiting. Used
/// to stop between jobs without putting `process` inside a `select!`, which
/// cancels it when the shutdown signal arrives while a claim is in flight.
fn check_shutdown<F: Future<Output = ()>>(shutdown: std::pin::Pin<&mut F>) -> bool {
    shutdown.now_or_never().is_some()
}

/// A loop spawned as a Tokio task by [`WorkerHandle::spawn`].
///
/// Dropping the handle does not stop the loop: the task runs until the
/// `shutdown` future passed to `spawn` resolves, the loop returns on its own or
/// [`shutdown`](Self::shutdown) is called.
pub struct WorkerHandle<T = Result<()>> {
    stop: CancellationToken,
    join: JoinHandle<T>,
}

impl<T: Send + 'static> WorkerHandle<T> {
    /// Spawn the loop `run` builds as a Tokio task. The token passed to `run`
    /// is cancelled when `shutdown` resolves or [`shutdown`](Self::shutdown) is
    /// called. The loop must return once it observes the cancellation, for
    /// instance by passing `stop.cancelled_owned()` to [`run_worker`].
    ///
    /// ```rust,ignore
    /// let handle = WorkerHandle::spawn(tokio::signal::ctrl_c().map(|_| ()), |stop| async move {
    ///     run_worker(&queue, "emails", &worker, poll, stop.cancelled_owned()).await
    /// });
    /// handle.wait().await?;
    /// ```
    pub fn spawn<S, F, Fut>(shutdown: S, run: F) -> Self
    where
        S: Future<Output = ()> + Send + 'static,
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future<Output = T> + Send + 'static,
    {
        let stop = CancellationToken::new();
        let task = run(stop.clone());
        let token = stop.clone();
        let join = tokio::spawn(async move {
            let mut task = pin!(task);
            tokio::select! {
                output = &mut task => output,
                _ = shutdown => {
                    token.cancel();
                    task.await
                }
            }
        });
        Self { stop, join }
    }

    /// Signal the loop to stop and wait for it to return.
    pub async fn shutdown(self) -> T {
        self.stop.cancel();
        self.wait().await
    }

    /// Wait for the loop to return on its own, because the `shutdown` future
    /// passed to [`spawn`](Self::spawn) resolved or the loop ended by itself. A
    /// panic in the loop is resumed here.
    pub async fn wait(self) -> T {
        match self.join.await {
            Ok(output) => output,
            Err(join_error) => std::panic::resume_unwind(join_error.into_panic()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::MockClock;
    use crate::effects::KvCompare;
    use crate::options::{OpenOptions, QueueConfig};
    use crate::queue::Queue;
    use slatedb::object_store::memory::InMemory;
    use slatedb::object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingWorker {
        processed: Arc<AtomicUsize>,
        in_flight: Arc<AtomicUsize>,
        max_in_flight: Arc<AtomicUsize>,
    }

    impl Worker for CountingWorker {
        async fn process(
            &self,
            _job: &JobRecord,
            _payload: &[u8],
            _lease: &LeaseHandle,
        ) -> std::result::Result<(), WorkerError> {
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(20)).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            self.processed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    struct ChainingWorker {
        processed: Arc<AtomicUsize>,
    }

    impl Worker for ChainingWorker {
        async fn process_with_effects(
            &self,
            job: &JobRecord,
            payload: &[u8],
            _lease: &LeaseHandle,
        ) -> std::result::Result<SettlementEffects, WorkerError> {
            self.processed.fetch_add(1, Ordering::SeqCst);
            if payload == b"first" {
                Ok(SettlementEffects {
                    enqueues: vec![crate::effects::EnqueueRequest {
                        queue: job.queue.to_string(),
                        payload: b"second".to_vec(),
                        options: crate::options::EnqueueOptions::default(),
                    }],
                    ..SettlementEffects::default()
                })
            } else {
                Ok(SettlementEffects::default())
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn worker_effects_chain_a_follow_up_job() {
        let queue = Queue::open(Arc::new(InMemory::new()), "test")
            .await
            .unwrap();
        queue.enqueue("work", b"first".to_vec()).await.unwrap();

        let processed = Arc::new(AtomicUsize::new(0));
        let worker = ChainingWorker {
            processed: processed.clone(),
        };
        let all_processed = {
            let processed = processed.clone();
            async move {
                while processed.load(Ordering::SeqCst) < 2 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        };
        run_worker(
            &queue,
            "work",
            &worker,
            Duration::from_millis(50),
            all_processed,
        )
        .await
        .unwrap();

        assert_eq!(processed.load(Ordering::SeqCst), 2);
        let stats = queue.view().stats("work").await.unwrap();
        assert_eq!(stats.pending, 0);
        assert_eq!(stats.done, 2);
        queue.close().await.unwrap();
    }

    struct LeaseLosingWorker {
        queue: Arc<Queue>,
        clock: MockClock,
        lease: Duration,
        calls: Arc<AtomicUsize>,
    }

    impl Worker for LeaseLosingWorker {
        async fn process(
            &self,
            _job: &JobRecord,
            _payload: &[u8],
            _lease: &LeaseHandle,
        ) -> std::result::Result<(), WorkerError> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                // First attempt: outlive the lease and let the reaper requeue
                // the job, so the loop's ack finds the claim gone and fails
                // with ClaimLost.
                self.clock.advance(self.lease + Duration::from_millis(1));
                self.queue.reap_now().await?;
            }
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn worker_loop_survives_settlement_on_a_lost_claim() {
        let clock = MockClock::new(1_700_000_000_000);
        let lease = Duration::from_secs(30);
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            default_queue_config: QueueConfig {
                lease_duration: lease,
                ..QueueConfig::default()
            },
            ..OpenOptions::default()
        };
        let queue = Arc::new(
            Queue::open_with_options(Arc::new(InMemory::new()), "test", opts)
                .await
                .unwrap(),
        );
        queue.enqueue("work", b"job".to_vec()).await.unwrap();

        let calls = Arc::new(AtomicUsize::new(0));
        let worker = LeaseLosingWorker {
            queue: queue.clone(),
            clock,
            lease,
            calls: calls.clone(),
        };
        let second_attempt_done = {
            let calls = calls.clone();
            async move {
                while calls.load(Ordering::SeqCst) < 2 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        };
        run_worker(
            &queue,
            "work",
            &worker,
            Duration::from_millis(50),
            second_attempt_done,
        )
        .await
        .unwrap();

        // The first attempt's settlement lost the claim. The loop kept running
        // and the redelivered attempt settled the job.
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let stats = queue.view().stats("work").await.unwrap();
        assert_eq!(stats.pending, 0);
        assert_eq!(stats.claimed, 0);
        assert_eq!(stats.done, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_worker_fills_capacity_from_a_backlog() {
        let queue = Arc::new(
            Queue::open(Arc::new(InMemory::new()), "test")
                .await
                .unwrap(),
        );
        queue
            .enqueue_batch("work", vec![vec![0u8; 8]; 10])
            .await
            .unwrap();

        let processed = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let worker = Arc::new(CountingWorker {
            processed: processed.clone(),
            in_flight: Arc::new(AtomicUsize::new(0)),
            max_in_flight: max_in_flight.clone(),
        });

        let all_processed = {
            let processed = processed.clone();
            async move {
                while processed.load(Ordering::SeqCst) < 10 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        };
        run_worker_concurrent(
            &queue,
            "work",
            worker,
            4,
            Duration::from_millis(50),
            all_processed,
        )
        .await
        .unwrap();

        assert_eq!(processed.load(Ordering::SeqCst), 10);
        assert_eq!(
            max_in_flight.load(Ordering::SeqCst),
            4,
            "a batch claim fills the free capacity without exceeding it",
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_payload_fetch_of_the_concurrent_loop_delays_its_job_alone() {
        // A read of a payload object takes ten seconds.
        let throttle = ThrottleConfig {
            wait_get_per_call: Duration::from_secs(10),
            ..ThrottleConfig::default()
        };
        let payloads: Arc<dyn slatedb::object_store::ObjectStore> =
            Arc::new(ThrottledStore::new(InMemory::new(), throttle));
        let opts = OpenOptions {
            payload_store: Some(payloads),
            ..offload_opts()
        };
        let queue = Arc::new(
            Queue::open_with_options(Arc::new(InMemory::new()), "test", opts)
                .await
                .unwrap(),
        );
        queue
            .enqueue_batch("work", vec![vec![1u8; 256], vec![2u8; 8]])
            .await
            .unwrap();
        let worker = Arc::new(PayloadWorker::new());
        let run = tokio::spawn({
            let (queue, worker) = (queue.clone(), worker.clone());
            async move {
                let poll = Duration::from_millis(50);
                let shutdown = std::future::pending();
                run_worker_concurrent(&queue, "work", worker, 2, poll, shutdown).await
            }
        });

        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(*worker.seen.lock().unwrap(), [vec![2u8; 8]]);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(worker.seen.lock().unwrap().len(), 2);
        run.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn the_concurrent_loop_runs_the_other_jobs_of_a_batch_after_a_failed_payload_fetch() {
        let payloads = FaultStore::wrap();
        let opts = OpenOptions {
            payload_store: Some(payloads.clone()),
            ..offload_opts()
        };
        let queue = Arc::new(
            Queue::open_with_options(Arc::new(InMemory::new()), "test", opts)
                .await
                .unwrap(),
        );
        let batch = queue
            .enqueue_batch("work", vec![vec![1u8; 256], vec![2u8; 8]])
            .await
            .unwrap();
        // Every path ends with the empty suffix.
        payloads.fail_reads_ending(Some(""));

        let worker = Arc::new(PayloadWorker::new());
        let shutdown = worker.seen(1);
        let poll = Duration::from_millis(50);
        run_worker_concurrent(&queue, "work", worker.clone(), 2, poll, shutdown)
            .await
            .unwrap();

        assert_eq!(*worker.seen.lock().unwrap(), [vec![2u8; 8]]);
        let job = queue.view().get_job(&batch[0]).await.unwrap().unwrap();
        assert_ne!(job.status, JobStatus::Claimed);
        let error = job.last_error.unwrap_or_default();
        assert!(error.starts_with("payload store error"), "{error}");
    }

    struct PayloadWorker {
        seen: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    }

    impl PayloadWorker {
        fn new() -> Self {
            Self {
                seen: Arc::default(),
            }
        }

        /// A shutdown future that resolves once the worker has seen `n` jobs.
        fn seen(&self, n: usize) -> impl Future<Output = ()> + use<> {
            let seen = self.seen.clone();
            async move {
                while seen.lock().unwrap().len() < n {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }
    }

    impl Worker for PayloadWorker {
        async fn process(
            &self,
            _job: &JobRecord,
            payload: &[u8],
            _lease: &LeaseHandle,
        ) -> std::result::Result<(), WorkerError> {
            self.seen.lock().unwrap().push(payload.to_vec());
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_worker_loop_dead_letters_a_job_without_its_payload_object_and_delivers_the_next() {
        let store = make_store();
        let queue = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();
        let missing = queue.enqueue("work", vec![1u8; 256]).await.unwrap();
        delete_payload_objects(&store).await;
        let next = vec![7u8; 256];
        queue.enqueue("work", next.clone()).await.unwrap();

        let worker = PayloadWorker::new();
        let poll = Duration::from_millis(50);
        run_worker(&queue, "work", &worker, poll, worker.seen(1))
            .await
            .unwrap();

        assert_eq!(*worker.seen.lock().unwrap(), [next]);
        let job = queue.view().get_job(&missing).await.unwrap().unwrap();
        assert_eq!((job.status, job.attempts), (JobStatus::Dead, 1));
        let error = Error::PayloadMissing {
            id: missing.clone(),
        };
        assert_eq!(job.last_error, Some(error.to_string()));
        let history = queue.view().attempt_history(&missing).await.unwrap();
        let outcomes: Vec<_> = history.iter().map(|a| a.outcome).collect();
        assert_eq!(outcomes, [crate::AttemptOutcome::DeadLettered]);
        queue.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_claim_error_ends_the_concurrent_loop_with_the_error() {
        let queue = Arc::new(Queue::open(make_store(), "test").await.unwrap());
        let worker = Arc::new(PayloadWorker::new());
        let poll = Duration::from_millis(50);
        // A queue name outside its form fails the claim before a read of the
        // store.
        let never = std::future::pending();
        let ended = run_worker_concurrent(&queue, "not/a/queue", worker, 2, poll, never).await;
        assert!(
            matches!(ended, Err(Error::InvalidQueueName { .. })),
            "{ended:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_concurrent_loop_dead_letters_a_job_whose_payload_object_is_missing() {
        let store = make_store();
        let opts = OpenOptions {
            payload_offload_threshold: Some(64),
            clock: Arc::new(MockClock::new(1_700_000_000_000)),
            ..OpenOptions::default()
        };
        let queue = Arc::new(
            Queue::open_with_options(store.clone(), "test", opts)
                .await
                .unwrap(),
        );
        let missing = queue.enqueue("work", vec![1u8; 256]).await.unwrap();
        delete_payload_objects(&store).await;
        // The batch of the claim also has an inline payload and an offloaded
        // payload with its object.
        let delivered = vec![vec![2u8; 256], b"inline".to_vec()];
        queue
            .enqueue_batch("work", delivered.clone())
            .await
            .unwrap();

        let worker = Arc::new(PayloadWorker::new());
        let poll = Duration::from_millis(50);
        run_worker_concurrent(&queue, "work", worker.clone(), 3, poll, worker.seen(2))
            .await
            .unwrap();

        let mut seen = worker.seen.lock().unwrap().clone();
        seen.sort();
        assert_eq!(seen, delivered);
        let job = queue.view().get_job(&missing).await.unwrap().unwrap();
        assert_eq!((job.status, job.attempts), (JobStatus::Dead, 1));
        let error = Error::PayloadMissing {
            id: missing.clone(),
        };
        assert_eq!(job.last_error, Some(error.to_string()));
    }

    #[tokio::test(start_paused = true)]
    async fn the_concurrent_loop_fetches_the_payloads_of_a_batch_concurrently() {
        // A read of a payload object takes ten seconds.
        let throttle = ThrottleConfig {
            wait_get_per_call: Duration::from_secs(10),
            ..ThrottleConfig::default()
        };
        let opts = OpenOptions {
            payload_offload_threshold: Some(64),
            payload_store: Some(Arc::new(ThrottledStore::new(InMemory::new(), throttle))),
            ..OpenOptions::default()
        };
        let queue = Arc::new(
            Queue::open_with_options(make_store(), "test", opts)
                .await
                .unwrap(),
        );
        let payloads = vec![vec![1u8; 256], vec![2u8; 256], vec![3u8; 256]];
        queue.enqueue_batch("work", payloads.clone()).await.unwrap();

        let worker = Arc::new(PayloadWorker::new());
        let poll = Duration::from_millis(50);
        let started = tokio::time::Instant::now();
        run_worker_concurrent(&queue, "work", worker.clone(), 3, poll, worker.seen(3))
            .await
            .unwrap();

        // Three reads in sequence would take thirty seconds.
        assert!(started.elapsed() < Duration::from_secs(20));
        let mut seen = worker.seen.lock().unwrap().clone();
        seen.sort();
        assert_eq!(seen, payloads);
    }

    #[tokio::test(start_paused = true)]
    async fn the_payload_fetch_of_a_removed_job_delivers_nothing_and_settles_nothing() {
        let clock = MockClock::new(1_700_000_000_000);
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            reaper_interval: Duration::from_secs(3600),
            ..offload_opts()
        };
        let queue = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();
        let id = queue.enqueue("work", vec![1u8; 256]).await.unwrap();

        // The first claim lapses, and the ack of a second claim removes the
        // job.
        let lease = Duration::from_secs(30);
        let lapsed = queue.claim("work", lease).await.unwrap().unwrap();
        clock.advance(lease + Duration::from_millis(1));
        queue.reap_now().await.unwrap();
        let second = queue.claim("work", lease).await.unwrap().unwrap();
        queue.ack(&second).await.unwrap();

        let delivery = fetch_payload(&queue, "work", lapsed).await;
        assert!(delivery.is_none());
        assert!(queue.view().get_job(&id).await.unwrap().is_none());
        assert!(queue.view().attempt_history(&id).await.unwrap().is_empty());
        queue.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_payload_fetch_counts_its_attempt_and_the_loop_claims_the_next_job() {
        let payloads = FaultStore::wrap();
        let opts = OpenOptions {
            payload_store: Some(payloads.clone()),
            ..offload_opts()
        };
        let queue = Queue::open_with_options(Arc::new(InMemory::new()), "test", opts)
            .await
            .unwrap();
        let offloaded = queue.enqueue("work", vec![1u8; 256]).await.unwrap();
        queue.enqueue("work", vec![2u8; 8]).await.unwrap();
        // Every path ends with the empty suffix.
        payloads.fail_reads_ending(Some(""));

        let worker = PayloadWorker::new();
        let poll = Duration::from_millis(50);
        let shutdown = worker.seen(1);
        run_worker(&queue, "work", &worker, poll, shutdown)
            .await
            .unwrap();

        assert_eq!(*worker.seen.lock().unwrap(), [vec![2u8; 8]]);
        let job = queue.view().get_job(&offloaded).await.unwrap().unwrap();
        assert_eq!((job.status, job.attempts), (JobStatus::Dead, 3));
        let error = job.last_error.unwrap_or_default();
        assert!(error.starts_with("payload store error"), "{error}");
        let history = queue.view().attempt_history(&offloaded).await.unwrap();
        assert_eq!(history.len(), 3);
        queue.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_payload_fetch_that_outlasts_its_lease_delivers_nothing_and_settles_nothing() {
        let clock = MockClock::new(1_700_000_000_000);
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            reaper_interval: Duration::from_secs(3600),
            ..offload_opts()
        };
        let queue = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();
        let id = queue.enqueue("work", vec![1u8; 256]).await.unwrap();
        let lease = Duration::from_secs(30);
        let claim = queue.claim("work", lease).await.unwrap().unwrap();
        clock.advance(lease + Duration::from_millis(1));

        assert!(fetch_payload(&queue, "work", claim).await.is_none());
        let job = queue.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!((job.status, job.attempts), (JobStatus::Claimed, 1));
        assert!(queue.view().attempt_history(&id).await.unwrap().is_empty());
        queue.close().await.unwrap();
    }

    struct EffectfulFailureWorker {
        permanent: bool,
        attempts_seen: Arc<AtomicUsize>,
    }

    impl Worker for EffectfulFailureWorker {
        async fn process(
            &self,
            _job: &JobRecord,
            payload: &[u8],
            _lease: &LeaseHandle,
        ) -> std::result::Result<(), WorkerError> {
            self.attempts_seen.fetch_add(1, Ordering::SeqCst);
            let effects = SettlementEffects {
                enqueues: vec![crate::effects::EnqueueRequest {
                    queue: "notify".to_string(),
                    payload: payload.to_vec(),
                    options: crate::options::EnqueueOptions::default(),
                }],
                ..SettlementEffects::default()
            };
            let error: WorkerError = if self.permanent {
                Box::new(PermanentFailure::new("permanent failure"))
            } else {
                "transient failure".into()
            };
            Err(Box::new(FailWith::new(error, effects)))
        }
    }

    async fn run_one_failing_attempt(queue: &Queue, worker: &EffectfulFailureWorker) {
        let one_attempt_done = {
            let seen = worker.attempts_seen.clone();
            async move {
                while seen.load(Ordering::SeqCst) < 1 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        };
        run_worker(
            queue,
            "work",
            worker,
            Duration::from_millis(50),
            one_attempt_done,
        )
        .await
        .unwrap();
    }

    /// Returns effects that write and delete one key.
    struct RejectedEffectsWorker;

    impl Worker for RejectedEffectsWorker {
        async fn process_with_effects(
            &self,
            _job: &JobRecord,
            _payload: &[u8],
            _lease: &LeaseHandle,
        ) -> std::result::Result<SettlementEffects, WorkerError> {
            Ok(SettlementEffects::default()
                .kv_put(b"k".to_vec(), b"v".to_vec())
                .kv_delete(b"k".to_vec()))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_rejected_settlement_dead_letters_the_job_with_its_error() {
        let queue = Queue::open(Arc::new(InMemory::new()), "test")
            .await
            .unwrap();
        let id = queue.enqueue("work", b"job".to_vec()).await.unwrap();

        let settled = async {
            while queue.view().stats("work").await.unwrap().dead == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        run_worker(
            &queue,
            "work",
            &RejectedEffectsWorker,
            Duration::from_millis(50),
            settled,
        )
        .await
        .unwrap();

        let dead = queue.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(dead.attempts, 1);
        let rejection = Error::ConflictingKvEffect { key: b"k".to_vec() };
        assert_eq!(dead.last_error, Some(rejection.to_string()));
        assert!(queue.view().kv_get(b"k").await.unwrap().is_none());
        queue.close().await.unwrap();
    }

    /// Writes its attempt under `k`, with a compare that only the second
    /// attempt matches.
    struct ComparingWorker;

    impl Worker for ComparingWorker {
        async fn process_with_effects(
            &self,
            job: &JobRecord,
            _payload: &[u8],
            _lease: &LeaseHandle,
        ) -> std::result::Result<SettlementEffects, WorkerError> {
            let expected: &[u8] = if job.attempts == 1 {
                b"stale"
            } else {
                b"current"
            };
            Ok(SettlementEffects::default()
                .kv_compare(KvCompare::value(b"k", expected))
                .kv_put(b"k".to_vec(), job.attempts.to_string().into_bytes()))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_settlement_whose_compare_fails_runs_the_job_again_without_its_effects() {
        let queue = Queue::open(Arc::new(InMemory::new()), "test")
            .await
            .unwrap();
        queue.kv_put(b"k", b"current").await.unwrap();
        queue.enqueue("work", b"job".to_vec()).await.unwrap();

        let settled = async {
            while queue.view().kv_get(b"k").await.unwrap().as_deref() == Some(b"current") {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        run_worker(
            &queue,
            "work",
            &ComparingWorker,
            Duration::from_millis(50),
            settled,
        )
        .await
        .unwrap();

        assert_eq!(
            queue.view().kv_get(b"k").await.unwrap().as_deref(),
            Some(b"2".as_slice())
        );
        let stats = queue.view().stats("work").await.unwrap();
        assert_eq!((stats.pending, stats.dead), (0, 0));
        queue.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_wrapped_permanent_failure_dead_letters_with_its_effects() {
        let queue = Queue::open(Arc::new(InMemory::new()), "test")
            .await
            .unwrap();
        queue.enqueue("work", b"job".to_vec()).await.unwrap();

        let worker = EffectfulFailureWorker {
            permanent: true,
            attempts_seen: Arc::new(AtomicUsize::new(0)),
        };
        run_one_failing_attempt(&queue, &worker).await;

        assert_eq!(queue.view().stats("work").await.unwrap().dead, 1);
        assert_eq!(queue.view().stats("notify").await.unwrap().pending, 1);
        queue.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_wrapped_permanent_failure_settles_as_the_unwrapped_error_does() {
        let queue = Queue::open(Arc::new(InMemory::new()), "test")
            .await
            .unwrap();
        let id = queue.enqueue("work", b"job".to_vec()).await.unwrap();

        let worker = EffectfulFailureWorker {
            permanent: true,
            attempts_seen: Arc::new(AtomicUsize::new(0)),
        };
        run_one_failing_attempt(&queue, &worker).await;

        let dead = queue.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(dead.attempts, 1, "a wrapped failure consumes one attempt");
        assert_eq!(dead.last_error.as_deref(), Some("permanent failure"));
        queue.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_wrapped_transient_failure_retries_without_its_effects() {
        let queue = Queue::open(Arc::new(InMemory::new()), "test")
            .await
            .unwrap();
        queue.enqueue("work", b"job".to_vec()).await.unwrap();

        let worker = EffectfulFailureWorker {
            permanent: false,
            attempts_seen: Arc::new(AtomicUsize::new(0)),
        };
        run_one_failing_attempt(&queue, &worker).await;

        let stats = queue.view().stats("work").await.unwrap();
        assert_eq!(stats.dead, 0);
        assert_eq!(stats.scheduled + stats.pending, 1);
        assert_eq!(queue.view().stats("notify").await.unwrap().pending, 0);
        queue.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_wrapped_transient_failure_on_the_final_attempt_applies_its_effects() {
        let queue = Queue::open(Arc::new(InMemory::new()), "test")
            .await
            .unwrap();
        queue
            .enqueue_with(
                "work",
                b"job".to_vec(),
                crate::options::EnqueueOptions {
                    max_attempts: Some(1),
                    ..crate::options::EnqueueOptions::default()
                },
            )
            .await
            .unwrap();

        let worker = EffectfulFailureWorker {
            permanent: false,
            attempts_seen: Arc::new(AtomicUsize::new(0)),
        };
        run_one_failing_attempt(&queue, &worker).await;

        assert_eq!(queue.view().stats("work").await.unwrap().dead, 1);
        assert_eq!(queue.view().stats("notify").await.unwrap().pending, 1);
        queue.close().await.unwrap();
    }

    use crate::test_util::*;

    #[tokio::test]
    async fn test_run_worker_dead_letters_on_permanent_failure() {
        // A Worker returning PermanentFailure dead-letters immediately,
        // skipping the retry/backoff path that a plain error takes.
        use crate::worker::{PermanentFailure, Worker, WorkerError, run_worker};

        struct PermanentFailWorker;
        impl Worker for PermanentFailWorker {
            async fn process(
                &self,
                _job: &JobRecord,
                _payload: &[u8],
                _lease: &LeaseHandle,
            ) -> std::result::Result<(), WorkerError> {
                Err(PermanentFailure::new("HTTP 410 Gone").into())
            }
        }

        let q = Arc::new(Queue::open(make_store(), "test").await.unwrap());
        let id = q.enqueue("work", b"payload".to_vec()).await.unwrap();

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let q2 = q.clone();
        let handle = tokio::spawn(async move {
            run_worker(
                &q2,
                "work",
                &PermanentFailWorker,
                Duration::from_millis(10),
                async move {
                    let _ = shutdown_rx.await;
                },
            )
            .await
        });

        // Wait for the dead counter to tick, then shut down.
        loop {
            let s = q.view().stats("work").await.unwrap();
            if s.dead > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = shutdown_tx.send(());
        let _ = handle.await;

        let job = q.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Dead);
        assert_eq!(
            job.attempts, 1,
            "PermanentFailure should not consume retries"
        );
        assert_eq!(job.last_error.as_deref(), Some("HTTP 410 Gone"));
    }

    #[tokio::test]
    async fn test_worker_finishes_in_flight_job_on_shutdown() {
        use crate::worker::{Worker, WorkerError, run_worker};
        use std::sync::atomic::{AtomicBool, Ordering};

        // Worker that takes 100ms to process, long enough that shutdown fires
        // while the job is in flight.
        struct SlowWorker {
            finished: Arc<AtomicBool>,
        }
        impl Worker for SlowWorker {
            async fn process(
                &self,
                _job: &JobRecord,
                _payload: &[u8],
                _lease: &LeaseHandle,
            ) -> std::result::Result<(), WorkerError> {
                tokio::time::sleep(Duration::from_millis(100)).await;
                self.finished.store(true, Ordering::SeqCst);
                Ok(())
            }
        }

        let q = Arc::new(Queue::open(make_store(), "test").await.unwrap());
        q.enqueue("work", b"x".to_vec()).await.unwrap();

        let finished = Arc::new(AtomicBool::new(false));
        let worker = SlowWorker {
            finished: finished.clone(),
        };
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let q2 = q.clone();
        let handle = tokio::spawn(async move {
            run_worker(
                &q2,
                "work",
                &worker,
                Duration::from_millis(50),
                async move {
                    let _ = shutdown_rx.await;
                },
            )
            .await
        });

        // Wait for the worker to claim the job, then immediately request
        // shutdown.
        loop {
            if q.view().stats("work").await.unwrap().claimed == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = shutdown_tx.send(());
        let _ = handle.await;

        assert!(
            finished.load(Ordering::SeqCst),
            "in-flight job must finish before shutdown returns"
        );
        // And the job was acked and was not left in claimed for the reaper.
        assert_eq!(q.view().stats("work").await.unwrap().claimed, 0);
        assert_eq!(q.view().stats("work").await.unwrap().done, 1);
    }

    #[tokio::test]
    async fn worker_process_can_renew_its_own_lease() {
        use crate::worker::{Worker, WorkerError, run_worker};

        struct RenewingWorker {
            queue: Arc<Queue>,
            clock: MockClock,
        }
        impl Worker for RenewingWorker {
            async fn process(
                &self,
                _job: &JobRecord,
                _payload: &[u8],
                lease: &LeaseHandle,
            ) -> std::result::Result<(), WorkerError> {
                lease.ensure_at_least(Duration::from_secs(60)).unwrap();
                self.clock.advance(Duration::from_secs(2));
                self.queue.reap_now().await.unwrap();
                Ok(())
            }
        }

        let clock = MockClock::new(1_700_000_000_000);
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            default_queue_config: QueueConfig {
                lease_duration: Duration::from_secs(1),
                ..QueueConfig::default()
            },
            ..OpenOptions::default()
        };
        let q = Arc::new(
            Queue::open_with_options(make_store(), "test", opts)
                .await
                .unwrap(),
        );
        q.enqueue("work", b"x".to_vec()).await.unwrap();

        let worker = RenewingWorker {
            queue: q.clone(),
            clock: clock.clone(),
        };
        run_worker(
            &q,
            "work",
            &worker,
            Duration::from_millis(10),
            std::future::ready(()),
        )
        .await
        .unwrap();

        let stats = q.view().stats("work").await.unwrap();
        assert_eq!(stats.done, 1, "the ack after a renewal must succeed");
        assert_eq!(stats.pending, 0, "the renewed job must not be requeued");
        assert_eq!(stats.claimed, 0);
    }

    #[tokio::test]
    async fn test_concurrent_worker() {
        use crate::worker::{Worker, WorkerError, run_worker_concurrent};

        struct EchoWorker;
        impl Worker for EchoWorker {
            async fn process(
                &self,
                _job: &JobRecord,
                _payload: &[u8],
                _lease: &LeaseHandle,
            ) -> std::result::Result<(), WorkerError> {
                tokio::time::sleep(Duration::from_millis(5)).await;
                Ok(())
            }
        }

        let q = Arc::new(Queue::open(make_store(), "test").await.unwrap());
        let ids = q
            .enqueue_batch(
                "work",
                vec![
                    b"a".to_vec(),
                    b"b".to_vec(),
                    b"c".to_vec(),
                    b"d".to_vec(),
                    b"e".to_vec(),
                ],
            )
            .await
            .unwrap();
        assert_eq!(ids.len(), 5);

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let q2 = q.clone();
        let handle = tokio::spawn(async move {
            run_worker_concurrent(
                &q2,
                "work",
                Arc::new(EchoWorker),
                3,
                Duration::from_millis(10),
                async move {
                    let _ = shutdown_rx.await;
                },
            )
            .await
        });

        loop {
            let s = q.view().stats("work").await.unwrap();
            if s.pending == 0 && s.claimed == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = shutdown_tx.send(());
        let _ = handle.await;

        assert_eq!(q.view().stats("work").await.unwrap().done, 5);
    }

    #[tokio::test]
    async fn test_cancel_token_used_in_worker_select() {
        // Verify a worker can `select!` on the token to short-circuit a slow
        // tool invocation.
        let q = Queue::open(make_store(), "test").await.unwrap();
        let id = q.enqueue("work", b"payload".to_vec()).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        let token = job.cancel_token().clone();

        // External cooperative cancel.
        assert_eq!(q.cancel(&id).await.unwrap(), CancelOutcome::Requested);

        // Worker-side: short-circuit on token.
        let took_path = tokio::select! {
            biased;
            _ = token.cancelled() => "cancelled",
            _ = tokio::time::sleep(Duration::from_secs(5)) => "slept",
        };
        assert_eq!(took_path, "cancelled");

        q.ack(&job).await.unwrap();
        q.close().await.unwrap();
    }

    struct StallingWorker {
        started: Arc<tokio::sync::Notify>,
    }

    impl Worker for StallingWorker {
        async fn process(
            &self,
            _job: &JobRecord,
            _payload: &[u8],
            _lease: &LeaseHandle,
        ) -> std::result::Result<(), WorkerError> {
            self.started.notify_one();
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn a_fence_drops_the_in_flight_process_and_ends_the_loop() {
        let store = make_store();
        let first = Queue::open(store.clone(), "test").await.unwrap();
        first.enqueue("work", b"payload".to_vec()).await.unwrap();
        let worker = StallingWorker {
            started: Arc::new(tokio::sync::Notify::new()),
        };
        let poll = Duration::from_secs(60);
        let mut run = pin!(run_worker(
            &first,
            "work",
            &worker,
            poll,
            std::future::pending()
        ));
        tokio::select! {
            _ = &mut run => panic!("the loop ended before the fence"),
            _ = worker.started.notified() => {}
        }

        let second = Queue::open(store, "test").await.unwrap();
        // The handler ignores its token, and a write of the first queue reports
        // the fence.
        let late = first.enqueue("work", b"late".to_vec()).await;
        assert!(matches!(late, Err(Error::QueueEnded)), "{late:?}");
        let ended = run.await;
        assert!(matches!(ended, Err(Error::QueueEnded)), "{ended:?}");
        second.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_fence_ends_an_idle_loop_before_its_poll() {
        let store = make_store();
        let first = Queue::open(store.clone(), "test").await.unwrap();
        let worker = StallingWorker {
            started: Arc::new(tokio::sync::Notify::new()),
        };
        let poll = Duration::from_secs(3600);
        let mut run = pin!(run_worker(
            &first,
            "work",
            &worker,
            poll,
            std::future::pending()
        ));
        // Paused time advances only once every task is idle, so the loop waits
        // on the empty queue when the sleep ends.
        tokio::select! {
            _ = &mut run => panic!("the loop ended before the fence"),
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
        }

        let second = Queue::open(store, "test").await.unwrap();
        let late = first.enqueue("work", b"late".to_vec()).await;
        assert!(matches!(late, Err(Error::QueueEnded)), "{late:?}");
        let ended = tokio::time::timeout(Duration::from_secs(60), run).await;
        assert!(matches!(ended, Ok(Err(Error::QueueEnded))), "{ended:?}");
        second.close().await.unwrap();
    }

    /// Run an idle loop on a current-thread runtime, end the queue with a panic
    /// at `point` while the gate is stopping the flush of the close, and return
    /// the result of the loop.
    fn idle_loop_after_a_panic(point: &'static str, concurrent: bool) -> Result<()> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let faults = FaultStore::wrap();
            let store: Arc<dyn ObjectStore> = faults.clone();
            let queue = Arc::new(Queue::open(store, "test").await.unwrap());
            let worker = Arc::new(StallingWorker {
                started: Arc::new(tokio::sync::Notify::new()),
            });
            let run = tokio::spawn({
                let (queue, worker) = (queue.clone(), worker.clone());
                async move {
                    let (poll, never) = (Duration::from_secs(3600), std::future::pending());
                    if concurrent {
                        run_worker_concurrent(&queue, "work", worker, 2, poll, never).await
                    } else {
                        run_worker(&queue, "work", worker.as_ref(), poll, never).await
                    }
                }
            });
            while !queue.core.claim_cursor.known_empty("work") {
                tokio::task::yield_now().await;
            }

            // The enqueues go to another queue, so the queue of the loop stays
            // known empty.
            queue.core.durable.panics.arm(point);
            faults.wal_put_gate.hold_next();
            let enqueue = |payload: &'static [u8]| {
                let queue = queue.clone();
                tokio::spawn(async move { queue.enqueue("other", payload.to_vec()).await })
            };
            let _first = enqueue(b"p");
            faults.wal_put_gate.reached().await;
            if point == "durable task" {
                // The durable task panics at the entry of the first enqueue.
                // The second enqueue gives the flush of the close a WAL object,
                // which the gate stops.
                let _second = enqueue(b"q");
                while queue.core.durable.len() < 2 {
                    tokio::task::yield_now().await;
                }
                faults.wal_put_gate.hold_next();
                faults.wal_put_gate.release();
                faults.wal_put_gate.reached().await;
            }
            let ended = run.await.unwrap();
            faults.wal_put_gate.release();
            ended
        })
    }

    #[test]
    fn an_idle_loop_returns_after_a_panic_while_the_flush_of_the_close_is_held() {
        for point in ["committer", "durable task"] {
            for concurrent in [false, true] {
                // A loop that does not yield stops its runtime, so the test
                // waits for the loop from another thread.
                let (sender, ended) = std::sync::mpsc::channel();
                std::thread::spawn(move || sender.send(idle_loop_after_a_panic(point, concurrent)));
                let ended = ended.recv_timeout(Duration::from_secs(10));
                let ended = ended.unwrap_or_else(|_| {
                    panic!(
                        "the loop (concurrent: {concurrent}) returns after a panic of the {point}"
                    )
                });
                assert!(matches!(ended, Err(Error::QueueEnded)), "{ended:?}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_cancels_the_loop_and_returns_its_output() {
        let handle = WorkerHandle::spawn(std::future::pending(), |stop| async move {
            stop.cancelled().await;
            7u32
        });
        assert_eq!(handle.shutdown().await, 7);
    }

    #[tokio::test(start_paused = true)]
    async fn the_shutdown_future_cancels_the_loop() {
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let shutdown = async move {
            let _ = released.await;
        };
        let handle = WorkerHandle::spawn(shutdown, |stop| async move {
            stop.cancelled().await;
            7u32
        });
        release.send(()).unwrap();
        assert_eq!(handle.wait().await, 7);
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_the_handle_leaves_the_loop_running() {
        let (report, reported) = tokio::sync::oneshot::channel::<bool>();
        let handle = WorkerHandle::spawn(std::future::pending(), |stop| async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let _ = report.send(stop.is_cancelled());
        });
        drop(handle);
        assert!(!reported.await.unwrap());
    }
}
