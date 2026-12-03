use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::{
    RunOptions, RunSpec, RunnerHandle, Step, StepError, StepOutcome, StepRunner, WorkflowRuntime,
};
use taquba::object_store::ObjectStore;
use taquba::{Clock, Queue, QueueName, SettlementEffects};

use crate::Result;
use crate::jobs::context::{JobContext, State};
use crate::jobs::group::JobGroup;
use crate::jobs::handle::JobHandle;
use crate::jobs::job::Job;
use crate::keys::RunId;

/// The payload of a job's run: the job's [`Job::NAME`], by which the step
/// runner routes the run to the registered handler, and the serialized job.
#[derive(Serialize, Deserialize)]
struct JobPayload {
    name: String,
    #[serde(with = "serde_bytes")]
    input: Vec<u8>,
}

const DEFAULT_QUEUE_NAME: &str = "jobs";

/// The run id of a job with an idempotency key: the hex SHA-256 digest of the
/// key, so any key maps onto the character set a run id accepts.
fn run_id_for_key(key: &str) -> RunId {
    RunId::digest(&[key.as_bytes()])
}

/// The run payload of `job`: its [`Job::NAME`] and its serialized fields.
pub(crate) fn job_payload<J: Job>(job: &J) -> Result<Vec<u8>> {
    let input = rmp_serde::to_vec_named(job)?;
    Ok(crate::durable::encode(&JobPayload {
        name: J::NAME.to_string(),
        input,
    }))
}

type DispatchFuture<'a> =
    Pin<Box<dyn Future<Output = std::result::Result<StepOutcome, StepError>> + Send + 'a>>;

/// Type-erased dispatch from a job name to a typed [`Job::run`] over the
/// serialized job.
trait ErasedHandler: Send + Sync {
    fn dispatch<'a>(
        &'a self,
        state: &'a State,
        step: &'a Step,
        input: Vec<u8>,
    ) -> DispatchFuture<'a>;
}

struct TypedHandler<J: Job> {
    _marker: PhantomData<fn() -> J>,
}

impl<J: Job> ErasedHandler for TypedHandler<J> {
    fn dispatch<'a>(
        &'a self,
        state: &'a State,
        step: &'a Step,
        input: Vec<u8>,
    ) -> DispatchFuture<'a> {
        Box::pin(run_typed::<J>(state, step, input))
    }
}

/// Run a single job of a known type: decode `input`, the serialized job in the
/// step's payload, run it and encode its output as the step's result. An input
/// that does not decode and an output that does not encode are permanent
/// errors, because a retry cannot change either.
async fn run_typed<J: Job>(
    state: &State,
    step: &Step,
    input: Vec<u8>,
) -> std::result::Result<StepOutcome, StepError> {
    #[expect(clippy::disallowed_methods, reason = "a decode of a caller type")]
    let input: J = rmp_serde::from_slice(&input)
        .map_err(|err| StepError::permanent(format!("invalid input for `{}`: {err}", J::NAME)))?;
    let output = {
        let ctx = JobContext::new(state, &step.delivery);
        tracing::info!(
            job_id = %step.run_id,
            job_type = J::NAME,
            attempt = step.attempts,
            "job started"
        );
        match input.run(ctx).await {
            Ok(output) => {
                tracing::info!(job_id = %step.run_id, job_type = J::NAME, "job completed");
                output
            }
            Err(error) => {
                let message = error.to_string();
                let kind = input.classify(&error);
                tracing::warn!(
                    job_id = %step.run_id,
                    job_type = J::NAME,
                    attempt = step.attempts,
                    "job failed ({kind:?}): {message}"
                );
                return Err(StepError { message, kind });
            }
        }
    };
    let result = rmp_serde::to_vec_named(&output).map_err(|err| {
        StepError::permanent(format!(
            "`{}` produced an output that failed to serialize: {err}",
            J::NAME
        ))
    })?;
    Ok(StepOutcome::Succeed { result })
}

/// The step runner of the workflow runtime: routes each run's single step to
/// the handler registered for its job type, with the registered application
/// state.
pub(crate) struct Dispatch {
    handlers: HashMap<&'static str, Box<dyn ErasedHandler>>,
    state: State,
}

impl StepRunner for Dispatch {
    async fn run_step(&self, step: &Step) -> std::result::Result<StepOutcome, StepError> {
        #[expect(
            clippy::disallowed_methods,
            reason = "a job payload, whose failure fails the step permanently"
        )]
        let JobPayload { name, input } = rmp_serde::from_slice(&step.payload).map_err(|err| {
            StepError::permanent(format!(
                "job {} has a malformed payload: {err}",
                step.run_id
            ))
        })?;
        let handler = self.handlers.get(name.as_str()).ok_or_else(|| {
            StepError::permanent(format!("no handler registered for job type `{name}`"))
        })?;
        handler.dispatch(&self.state, step, input).await
    }
}

/// The orchestration service: submits jobs and spawns the worker that runs
/// them. A clone shares the runtime (internally `Arc`).
///
/// Build it with [`JobRunner::builder`], registering every job type on the
/// builder, then [`spawn`](Self::spawn) the worker. Jobs can be submitted
/// before or after spawning.
pub struct JobRunner {
    /// The runtime a job runs as one step of.
    runtime: WorkflowRuntime<Dispatch>,
}

impl Clone for JobRunner {
    fn clone(&self) -> Self {
        Self {
            runtime: self.runtime.clone(),
        }
    }
}

impl JobRunner {
    /// Start configuring a runner over `queue`, with job memos and outcome
    /// records persisted to `object_store`.
    ///
    /// `queue` accepts a `Queue` or an `Arc<Queue>`. `object_store` is
    /// typically the same `Arc<dyn ObjectStore>` passed to
    /// [`Queue::open`](taquba::Queue::open). The runner writes its records to
    /// [`JobRunnerBuilder::memo_prefix`], which must not overlap the path the
    /// queue's SlateDB store was opened at when the two share a store.
    pub fn builder(
        queue: impl Into<Arc<Queue>>,
        object_store: Arc<dyn ObjectStore>,
    ) -> JobRunnerBuilder {
        JobRunnerBuilder::new(queue.into(), object_store)
    }

    /// Submit a job with the queue's default options.
    ///
    /// Returns a [`JobHandle`] that can be awaited for the typed result.
    pub async fn submit<J: Job>(&self, job: J) -> Result<JobHandle<J>> {
        self.submit_with(job, RunOptions::default()).await
    }

    /// Submit a job with `options`: its headers, priority, attempt limit and
    /// earliest run time. [`RunOptions::max_attempts_per_step`] takes
    /// precedence over [`Job::max_attempts`], and the queue's limit applies
    /// when neither is set.
    ///
    /// A call that is dropped before it returns can still start the job. A
    /// retry after a timeout therefore requires a job with a
    /// [`Job::idempotency_key`], because a retry without it starts a second
    /// job.
    pub async fn submit_with<J: Job>(&self, job: J, options: RunOptions) -> Result<JobHandle<J>> {
        let payload = job_payload(&job)?;
        let key = job.idempotency_key();
        let run_id = match key.as_deref() {
            Some(key) => run_id_for_key(key),
            None => RunId::generate(&self.runtime.inner.core.queue),
        };
        let outcome = self
            .runtime
            .submit(RunSpec {
                run_id: run_id.clone(),
                input: payload,
                options: RunOptions {
                    max_attempts_per_step: options
                        .max_attempts_per_step
                        .or_else(|| job.max_attempts()),
                    ..options
                },
                effects: SettlementEffects::default(),
            })
            .await?;
        tracing::debug!(
            job_id = %run_id,
            job_type = J::NAME,
            ?outcome,
            "job submitted"
        );
        Ok(JobHandle::new(
            run_id,
            self.runtime.inner.core.clone(),
            outcome,
        ))
    }

    /// The group of `J` jobs named `id`.
    pub fn group<J: Job>(&self, id: RunId) -> JobGroup<J> {
        JobGroup::new(self.runtime.group(id))
    }

    /// A group of `J` jobs with a generated id.
    pub fn new_group<J: Job>(&self) -> JobGroup<J> {
        JobGroup::new(self.runtime.new_group())
    }

    /// Spawn the worker task and return a handle for graceful shutdown.
    ///
    /// The worker claims and runs jobs concurrently (up to the configured
    /// limit) until either `shutdown` resolves or [`RunnerHandle::shutdown`] is
    /// called. In-flight jobs are allowed to finish. Every call spawns one more
    /// worker over the same queue.
    pub fn spawn<F>(&self, shutdown: F) -> RunnerHandle
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.runtime.spawn(shutdown)
    }
}

/// Builder for a [`JobRunner`]. Created via [`JobRunner::builder`].
pub struct JobRunnerBuilder {
    queue: Arc<Queue>,
    object_store: Arc<dyn ObjectStore>,
    queue_name: QueueName,
    memo_prefix: Option<String>,
    handlers: HashMap<&'static str, Box<dyn ErasedHandler>>,
    state: State,
    concurrency: Option<usize>,
    poll_interval: Option<Duration>,
    retention: Option<Duration>,
    group_retention: Option<Duration>,
    clock: Option<Arc<dyn Clock>>,
}

impl JobRunnerBuilder {
    fn new(queue: Arc<Queue>, object_store: Arc<dyn ObjectStore>) -> Self {
        Self {
            queue,
            object_store,
            queue_name: QueueName::new(DEFAULT_QUEUE_NAME)
                .expect("the default queue name is valid"),
            memo_prefix: None,
            handlers: HashMap::new(),
            state: State::default(),
            concurrency: None,
            poll_interval: None,
            retention: None,
            group_retention: None,
            clock: None,
        }
    }

    /// Register a job type so the worker can run it.
    ///
    /// # Panics
    ///
    /// Panics if another job type with the same [`Job::NAME`] is already
    /// registered.
    #[must_use]
    pub fn register<J: Job>(mut self) -> Self {
        let previous = self.handlers.insert(
            J::NAME,
            Box::new(TypedHandler::<J> {
                _marker: PhantomData,
            }),
        );
        assert!(
            previous.is_none(),
            "job type `{}` is already registered (duplicate Job::NAME)",
            J::NAME
        );
        self
    }

    /// The logical queue name jobs are enqueued under. Defaults to `"jobs"`.
    #[must_use]
    pub fn queue_name(mut self, name: QueueName) -> Self {
        self.queue_name = name;
        self
    }

    /// The object-store prefix of the job memos and the result objects.
    /// Defaults to `"{queue_name}-memo"`.
    #[must_use]
    pub fn memo_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.memo_prefix = Some(prefix.into());
        self
    }

    /// Register a piece of application state, retrievable from handlers via
    /// [`JobContext::state`]. At most one value per type.
    #[must_use]
    pub fn state<T: Any + Send + Sync>(mut self, value: T) -> Self {
        self.state.insert(value);
        self
    }

    /// The maximum number of jobs the worker runs concurrently. Defaults to
    /// 16.
    ///
    /// # Panics
    ///
    /// Panics if `max` is zero.
    #[must_use]
    pub fn max_concurrent_jobs(mut self, max: usize) -> Self {
        assert!(max > 0, "max_concurrent_jobs must be at least 1");
        self.concurrency = Some(max);
        self
    }

    /// How long the worker waits on an idle queue before re-checking.
    /// In-process submissions wake it immediately regardless. Defaults to
    /// 250 ms.
    #[must_use]
    pub fn poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = Some(interval);
        self
    }

    /// Remove a job's memo, result object and terminal record `retention` after
    /// it reaches a terminal state. A job of a group stays until the removal of
    /// its group. When unset (default), records are retained indefinitely.
    ///
    /// Once the records are removed, [`JobHandle::fetch_result`] for that job
    /// returns `Ok(None)` and an idempotent re-submission of the same payload
    /// runs the job again. Set the window to cover the longest gap callers need
    /// between the original submission and an idempotent re-submission.
    ///
    /// [`JobHandle::fetch_result`]: crate::jobs::JobHandle::fetch_result
    #[must_use]
    pub fn retention(mut self, retention: Duration) -> Self {
        self.retention = Some(retention);
        self
    }

    /// Remove a job group's state `retention` after its first submission, once
    /// no member is active. See
    /// [`WorkflowRuntimeBuilder::group_retention`][group-retention]. When unset
    /// (default), a group stays until [`JobGroup::forget`].
    ///
    /// [group-retention]: crate::WorkflowRuntimeBuilder::group_retention
    /// [`JobGroup::forget`]: crate::jobs::JobGroup::forget
    #[must_use]
    pub fn group_retention(mut self, retention: Duration) -> Self {
        self.group_retention = Some(retention);
        self
    }

    /// Override the [`Clock`] the runner reads timestamps from. Defaults to the
    /// queue's clock ([`Queue::clock`]).
    #[must_use]
    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = Some(clock);
        self
    }

    /// Build the runner.
    pub fn build(self) -> JobRunner {
        let dispatch = Dispatch {
            handlers: self.handlers,
            state: self.state,
        };
        let mut builder = WorkflowRuntime::builder(self.queue, self.object_store, dispatch)
            .queue_name(self.queue_name);
        if let Some(prefix) = self.memo_prefix {
            builder = builder.memo_prefix(prefix);
        }
        if let Some(max) = self.concurrency {
            builder = builder.max_concurrent_steps(max);
        }
        if let Some(interval) = self.poll_interval {
            builder = builder.poll_interval(interval);
        }
        if let Some(clock) = self.clock {
            builder = builder.clock(clock);
        }
        if let Some(retention) = self.retention {
            builder = builder.memo_retention(retention);
        }
        if let Some(retention) = self.group_retention {
            builder = builder.group_retention(retention);
        }
        JobRunner {
            // A runtime without a hook or a control queue passes the checks of
            // `build`.
            runtime: builder.assemble(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{Error, SubmitOutcome};

    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::SystemTime;

    use serde::{Deserialize, Serialize};
    use taquba::object_store::{ObjectStore, memory::InMemory};
    use taquba::{JobStatus, MockClock, OpenOptions, Queue, QueueConfig};

    use crate::jobs::handle::JoinError;
    use crate::jobs::job::payload_idempotency_key;
    use crate::test_util::{fast_options, open_queue, open_queue_at_with, open_queue_with, qn};
    use crate::{RunState, StepErrorKind, TerminalStatus};

    #[derive(Debug, thiserror::Error)]
    #[error("{0}")]
    struct TestError(String);

    #[derive(Serialize, Deserialize)]
    struct Adder {
        a: i64,
        b: i64,
    }

    impl Job for Adder {
        const NAME: &'static str = "test.adder";
        type Output = i64;
        type Error = TestError;

        async fn run(&self, ctx: JobContext<'_>) -> std::result::Result<i64, TestError> {
            let label = ctx.state::<&'static str>();
            assert_eq!(*label, "ok");
            Ok(self.a + self.b)
        }
    }

    #[derive(Serialize, Deserialize)]
    struct AlwaysFails;

    impl Job for AlwaysFails {
        const NAME: &'static str = "test.always-fails";
        type Output = ();
        type Error = TestError;

        async fn run(&self, _ctx: JobContext<'_>) -> std::result::Result<(), TestError> {
            Err(TestError("nope".to_string()))
        }

        fn classify(&self, _error: &TestError) -> StepErrorKind {
            StepErrorKind::Permanent
        }
    }

    #[derive(Serialize, Deserialize)]
    struct AlwaysFailsTransient;

    impl Job for AlwaysFailsTransient {
        const NAME: &'static str = "test.always-fails-transient";
        type Output = ();
        type Error = TestError;

        async fn run(&self, _ctx: JobContext<'_>) -> std::result::Result<(), TestError> {
            Err(TestError("flaky".to_string()))
        }
    }

    #[derive(Serialize, Deserialize)]
    struct Renewing;

    #[derive(Default)]
    struct RenewGate {
        renewed: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    impl Job for Renewing {
        const NAME: &'static str = "test.renewing";
        type Output = ();
        type Error = TestError;

        async fn run(&self, ctx: JobContext<'_>) -> std::result::Result<(), TestError> {
            ctx.lease
                .ensure_at_least(Duration::from_secs(600))
                .map_err(|e| TestError(e.to_string()))?;
            let gate = ctx.state::<Arc<RenewGate>>();
            gate.renewed.notify_one();
            gate.release.notified().await;
            Ok(())
        }
    }

    #[derive(Serialize, Deserialize)]
    struct Keyed {
        n: i64,
    }

    impl Job for Keyed {
        const NAME: &'static str = "test.keyed";
        type Output = i64;
        type Error = TestError;

        async fn run(&self, _ctx: JobContext<'_>) -> std::result::Result<i64, TestError> {
            Ok(self.n)
        }

        fn idempotency_key(&self) -> Option<String> {
            Some(format!("keyed:{}", self.n))
        }
    }

    #[derive(Serialize, Deserialize)]
    struct CountedKeyed {
        n: i64,
    }

    impl Job for CountedKeyed {
        const NAME: &'static str = "test.counted-keyed";
        type Output = i64;
        type Error = TestError;

        async fn run(&self, ctx: JobContext<'_>) -> std::result::Result<i64, TestError> {
            ctx.state::<Arc<AtomicU32>>().fetch_add(1, Ordering::SeqCst);
            Ok(self.n)
        }

        fn idempotency_key(&self) -> Option<String> {
            Some(format!("counted-keyed:{}", self.n))
        }
    }

    /// The key of a [`CountedKeyed`] over a different payload.
    #[derive(Serialize, Deserialize)]
    struct CountedKeyedOther {
        n: i64,
    }

    impl Job for CountedKeyedOther {
        const NAME: &'static str = "test.counted-keyed-other";
        type Output = i64;
        type Error = TestError;

        async fn run(&self, _: JobContext<'_>) -> std::result::Result<i64, TestError> {
            Ok(self.n)
        }

        fn idempotency_key(&self) -> Option<String> {
            Some(format!("counted-keyed:{}", self.n))
        }
    }

    #[derive(Serialize, Deserialize)]
    struct Reclaimable;

    impl Job for Reclaimable {
        const NAME: &'static str = "test.reclaimable";
        type Output = u32;
        type Error = TestError;

        async fn run(&self, ctx: JobContext<'_>) -> std::result::Result<u32, TestError> {
            ctx.state::<Arc<AtomicU32>>().fetch_add(1, Ordering::SeqCst);
            if ctx.attempts == 1 {
                // Past the lease under virtual time. Later attempts return at
                // once.
                tokio::time::sleep(Duration::from_secs(300)).await;
            }
            Ok(ctx.attempts)
        }
    }

    #[derive(Serialize, Deserialize)]
    struct KeyedFailure {
        n: i64,
    }

    impl Job for KeyedFailure {
        const NAME: &'static str = "test.keyed-failure";
        type Output = ();
        type Error = TestError;

        async fn run(&self, _ctx: JobContext<'_>) -> std::result::Result<(), TestError> {
            Err(TestError(format!("permanent failure for n={}", self.n)))
        }

        fn idempotency_key(&self) -> Option<String> {
            Some(format!("keyed-failure:{}", self.n))
        }

        fn classify(&self, _error: &TestError) -> StepErrorKind {
            StepErrorKind::Permanent
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct FixedKey {
        content: String,
    }

    impl Job for FixedKey {
        const NAME: &'static str = "test.fixed-key";
        type Output = ();
        type Error = TestError;

        async fn run(&self, _ctx: JobContext<'_>) -> std::result::Result<(), TestError> {
            Ok(())
        }

        fn idempotency_key(&self) -> Option<String> {
            Some("fixed".to_string())
        }
    }

    #[derive(Serialize, Deserialize)]
    struct Memoizing;

    impl Job for Memoizing {
        const NAME: &'static str = "test.memoizing";
        type Output = u32;
        type Error = TestError;

        async fn run(&self, ctx: JobContext<'_>) -> std::result::Result<u32, TestError> {
            let calls = ctx.state::<Arc<AtomicU32>>().clone();
            let value = ctx
                .memo
                .memoized("expensive", async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, crate::Error>(7u32)
                })
                .await
                .map_err(|e| TestError(e.to_string()))?;
            ctx.effects
                .put(b"jobs-test/marker".to_vec(), b"done".to_vec())
                .map_err(|e| TestError(e.to_string()))?;
            if ctx.attempts == 1 {
                return Err(TestError("retry once".to_string()));
            }
            Ok(value)
        }
    }

    async fn count_jobs(queue: &Queue, status: JobStatus) -> usize {
        queue
            .view()
            .list_jobs(DEFAULT_QUEUE_NAME, status, None, 100)
            .await
            .unwrap()
            .jobs
            .len()
    }

    #[tokio::test(start_paused = true)]
    async fn submit_without_idempotency_key_is_always_new() {
        let (queue, store) = open_queue().await;
        let runner = JobRunner::builder(queue, store).state("ok").build();

        let first = runner.submit(Adder { a: 1, b: 2 }).await.unwrap();
        let second = runner.submit(Adder { a: 1, b: 2 }).await.unwrap();
        assert_eq!(first.outcome(), SubmitOutcome::New);
        assert_eq!(second.outcome(), SubmitOutcome::New);
        assert_ne!(first.id(), second.id());
    }

    #[tokio::test(start_paused = true)]
    async fn a_handler_uses_its_memo_and_effects_across_a_retry() {
        let cfg = QueueConfig::default()
            .max_attempts(3)
            .retry_backoff_base(Duration::ZERO);
        let (queue, store) =
            open_queue_with(OpenOptions::default().default_queue_config(cfg)).await;
        let calls = Arc::new(AtomicU32::new(0));
        let runner = JobRunner::builder(queue.clone(), store)
            .state(calls.clone())
            .register::<Memoizing>()
            .build();
        let handle = runner.spawn(std::future::pending::<()>());

        let value = runner.submit(Memoizing).await.unwrap().await.unwrap();

        assert_eq!(value, 7);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            queue
                .view()
                .kv_get(b"jobs-test/marker")
                .await
                .unwrap()
                .as_deref(),
            Some(&b"done"[..]),
        );

        handle.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_handler_extends_its_lease_through_the_context() {
        let base = 1_700_000_000_000;
        let (queue, store, _clock) = open_queue_at_with(base, fast_options()).await;
        let gate = Arc::new(RenewGate::default());
        let runner = JobRunner::builder(queue.clone(), store)
            .state(gate.clone())
            .register::<Renewing>()
            .build();
        let handle = runner.spawn(std::future::pending::<()>());

        let job = runner.submit(Renewing).await.unwrap();
        gate.renewed.notified().await;
        let claimed = queue
            .view()
            .list_jobs(DEFAULT_QUEUE_NAME, JobStatus::Claimed, None, 10)
            .await
            .unwrap()
            .jobs;
        assert_eq!(claimed.len(), 1);
        let expiry = queue
            .lease_expiry(&claimed[0])
            .expect("a running delivery holds a lease");
        assert!(
            expiry >= base + 600_000,
            "the extension must reach the lease registry",
        );
        gate.release.notify_one();
        job.await.unwrap();

        handle.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn permanent_failure_is_dead_lettered_with_recorded_outcome() {
        let (queue, store) = open_queue().await;
        let runner = JobRunner::builder(queue.clone(), store)
            .register::<AlwaysFails>()
            .build();
        let handle = runner.spawn(std::future::pending::<()>());

        let job = runner.submit(AlwaysFails).await.unwrap();
        match job.clone().await {
            Err(JoinError::Job(error)) => {
                assert_eq!(error.kind, StepErrorKind::Permanent);
                assert!(error.message.contains("nope"));
            }
            other => panic!("expected JoinError::Job, got {other:?}"),
        }
        assert_eq!(count_jobs(&queue, JobStatus::Dead).await, 1);
        assert!(matches!(
            job.status().await.unwrap().map(|s| s.state),
            Some(RunState::Terminated(termination)) if termination.status == TerminalStatus::Failed
        ));

        handle.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_duplicate_submission_joins_the_in_flight_job() {
        let (queue, store) = open_queue().await;
        let runs = Arc::new(AtomicU32::new(0));
        let runner = JobRunner::builder(queue, store)
            .state(runs.clone())
            .register::<CountedKeyed>()
            .build();

        // No worker yet: the jobs stay pending, so the runs are active.
        let first = runner.submit(CountedKeyed { n: 3 }).await.unwrap();
        assert_eq!(first.outcome(), SubmitOutcome::New);
        let second = runner.submit(CountedKeyed { n: 3 }).await.unwrap();
        assert_eq!(second.outcome(), SubmitOutcome::Existing);
        assert_eq!(first.id(), second.id());
        let different = runner.submit(CountedKeyed { n: 4 }).await.unwrap();
        assert_eq!(different.outcome(), SubmitOutcome::New);
        assert_ne!(first.id(), different.id());
        let handle = runner.spawn(std::future::pending::<()>());

        assert_eq!(second.await.unwrap(), 3);
        assert_eq!(first.await.unwrap(), 3);
        assert_eq!(different.await.unwrap(), 4);
        assert_eq!(runs.load(Ordering::SeqCst), 2);

        handle.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn input_mismatch_names_the_run_id_and_survives_restart() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let queue_name = "test-mismatch-restart";

        {
            let queue = Arc::new(Queue::open(store.clone(), queue_name).await.unwrap());
            let runner = JobRunner::builder(queue.clone(), store.clone()).build();
            runner
                .submit(FixedKey {
                    content: "alpha".into(),
                })
                .await
                .unwrap();
        }

        let queue = Arc::new(Queue::open(store.clone(), queue_name).await.unwrap());
        let runner = JobRunner::builder(queue, store).build();
        let result = runner
            .submit(FixedKey {
                content: "beta".into(),
            })
            .await;
        match result {
            Err(Error::InputMismatch(id)) => assert_eq!(id, run_id_for_key("fixed")),
            Err(other) => panic!("expected InputMismatch across restart, got Err({other:?})"),
            Ok(_) => panic!("expected InputMismatch across restart, got Ok(_)"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn idempotency_key_short_circuits_to_cached_failure_after_completion() {
        let (queue, store) = open_queue_with(
            OpenOptions::default().default_queue_config(QueueConfig::default().max_attempts(1)),
        )
        .await;
        let runner = JobRunner::builder(queue, store)
            .register::<KeyedFailure>()
            .build();
        let handle = runner.spawn(std::future::pending::<()>());

        let first = runner.submit(KeyedFailure { n: 7 }).await.unwrap();
        assert_eq!(first.outcome(), SubmitOutcome::New);
        let first_id = first.id().clone();
        match first.await {
            Err(JoinError::Job(job_err)) => assert_eq!(job_err.kind, StepErrorKind::Permanent),
            other => panic!("expected Permanent JobError, got {other:?}"),
        }

        let second = runner.submit(KeyedFailure { n: 7 }).await.unwrap();
        assert_eq!(second.outcome(), SubmitOutcome::Existing);
        assert_eq!(*second.id(), first_id);
        match second.await {
            Err(JoinError::Job(job_err)) => assert_eq!(job_err.kind, StepErrorKind::Permanent),
            other => panic!("expected cached Permanent JobError, got {other:?}"),
        }

        handle.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn idempotency_key_short_circuits_after_restart() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let queue_name = "test-cached-restart";

        let first_id = {
            let queue = Arc::new(Queue::open(store.clone(), queue_name).await.unwrap());
            let runner = JobRunner::builder(queue.clone(), store.clone())
                .register::<Keyed>()
                .build();
            let handle = runner.spawn(std::future::pending::<()>());

            let job = runner.submit(Keyed { n: 99 }).await.unwrap();
            let id = job.id().clone();
            assert_eq!(job.await.unwrap(), 99);

            handle.shutdown().await.unwrap();
            id
        };

        let queue = Arc::new(Queue::open(store.clone(), queue_name).await.unwrap());
        let runner = JobRunner::builder(queue, store).build();
        let second = runner.submit(Keyed { n: 99 }).await.unwrap();
        assert_eq!(second.outcome(), SubmitOutcome::Existing);
        assert_eq!(*second.id(), first_id);
        let outcome = second
            .fetch_result()
            .await
            .unwrap()
            .expect("cached result should be reachable across restart");
        assert_eq!(outcome.unwrap(), 99);
        assert_eq!(second.await.unwrap(), 99);
    }

    #[tokio::test(start_paused = true)]
    async fn idempotent_resubmit_after_result_swept_reruns() {
        let (queue, store, clock) = open_queue_at_with(10_000, fast_options()).await;
        let runs = Arc::new(AtomicU32::new(0));
        let runner = JobRunner::builder(queue, store)
            .state(runs.clone())
            .retention(Duration::from_secs(60))
            .register::<CountedKeyed>()
            .build();
        let handle = runner.spawn(std::future::pending::<()>());

        let first = runner.submit(CountedKeyed { n: 5 }).await.unwrap();
        assert_eq!(first.outcome(), SubmitOutcome::New);
        let first_id = first.id().to_string();
        assert_eq!(first.clone().await.unwrap(), 5);
        assert_eq!(runs.load(Ordering::SeqCst), 1);

        // The retention sweep removes the terminal record with the memos.
        clock.advance(Duration::from_secs(61));
        assert_eq!(runner.runtime.inner.core.sweep_once().await.unwrap(), 1);
        assert!(first.fetch_result().await.unwrap().is_none());

        // The re-submission does not find a terminal record and runs the job
        // again under the same id.
        let second = runner.submit(CountedKeyed { n: 5 }).await.unwrap();
        assert_eq!(second.outcome(), SubmitOutcome::New);
        assert_eq!(*second.id(), first_id);
        assert_eq!(second.await.unwrap(), 5);
        assert_eq!(runs.load(Ordering::SeqCst), 2);

        handle.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_resubmission_after_a_cancellation_joins_it() {
        let (queue, store) = open_queue().await;
        let runs = Arc::new(AtomicU32::new(0));
        let runner = JobRunner::builder(queue, store)
            .state(runs.clone())
            .register::<CountedKeyed>()
            .build();

        // No worker: the cancellation of the pending step terminates the run.
        let first = runner.submit(CountedKeyed { n: 7 }).await.unwrap();
        assert_eq!(
            runner.runtime.cancel(first.id(), None).await.unwrap(),
            crate::CancelRunOutcome::Removed
        );
        let fetched = first.fetch_result().await.unwrap().expect("terminated");
        assert_eq!(fetched.unwrap_err().message, "job cancelled");

        let second = runner.submit(CountedKeyed { n: 7 }).await.unwrap();
        assert_eq!(
            second.outcome(),
            SubmitOutcome::Existing,
            "the terminal record answers"
        );
        assert_eq!(second.id(), first.id());
        let error = second.join().await.unwrap().unwrap_err();
        assert_eq!(
            (error.kind, error.message.as_str()),
            (StepErrorKind::Transient, "job cancelled")
        );
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        assert!(matches!(
            runner.submit(CountedKeyedOther { n: 7 }).await,
            Err(crate::Error::InputMismatch(id)) if &id == first.id()
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn join_timeout_reads_none_then_the_output_then_not_found_after_retention() {
        let (queue, store, clock) = open_queue_at_with(10_000, fast_options()).await;
        let runner = JobRunner::builder(queue, store)
            .state("ok")
            .retention(Duration::from_secs(60))
            .register::<Adder>()
            .build();

        let job = runner.submit(Adder { a: 1, b: 2 }).await.unwrap();
        assert!(
            job.join_timeout(Duration::from_secs(1))
                .await
                .unwrap()
                .is_none()
        );
        let handle = runner.spawn(std::future::pending::<()>());
        let output = job.join_timeout(Duration::from_secs(10)).await.unwrap();
        assert_eq!(output.unwrap().unwrap(), 3);
        handle.shutdown().await.unwrap();

        clock.advance(Duration::from_secs(61));
        assert_eq!(runner.runtime.inner.core.sweep_once().await.unwrap(), 1);
        assert!(matches!(
            job.join_timeout(Duration::from_secs(1)).await,
            Err(Error::RunNotFound(_))
        ));
    }

    /// A job whose fields differ from those of [`Narrow`], under the same name.
    #[derive(Serialize, Deserialize)]
    struct Wide {
        a: i64,
    }

    impl Job for Wide {
        const NAME: &'static str = "test.narrow";
        type Output = ();
        type Error = TestError;

        async fn run(&self, _: JobContext<'_>) -> std::result::Result<(), TestError> {
            Ok(())
        }
    }

    #[derive(Serialize, Deserialize)]
    struct Narrow {
        s: String,
    }

    impl Job for Narrow {
        const NAME: &'static str = "test.narrow";
        type Output = ();
        type Error = TestError;

        async fn run(&self, _: JobContext<'_>) -> std::result::Result<(), TestError> {
            Ok(())
        }
    }

    /// An output whose serialization fails.
    #[derive(Debug, Deserialize)]
    struct Unencodable;

    impl Serialize for Unencodable {
        fn serialize<S: serde::Serializer>(&self, _: S) -> std::result::Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("unencodable"))
        }
    }

    #[derive(Serialize, Deserialize)]
    struct ReturnsUnencodable;

    impl Job for ReturnsUnencodable {
        const NAME: &'static str = "test.returns-unencodable";
        type Output = Unencodable;
        type Error = TestError;

        async fn run(&self, _: JobContext<'_>) -> std::result::Result<Unencodable, TestError> {
            Ok(Unencodable)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_undecodable_input_or_an_unencodable_output_fails_the_job_permanently() {
        let (queue, store) = open_queue_with(
            fast_options().default_queue_config(
                QueueConfig::default()
                    .max_attempts(3)
                    .retry_backoff_base(Duration::ZERO),
            ),
        )
        .await;
        let runner = JobRunner::builder(queue.clone(), store)
            .register::<Narrow>()
            .register::<ReturnsUnencodable>()
            .build();
        let handle = runner.spawn(std::future::pending::<()>());

        let input = runner.submit(Wide { a: 1 }).await.unwrap();
        let error = input.join().await.unwrap().unwrap_err();
        assert_eq!(error.kind, StepErrorKind::Permanent);
        assert!(error.message.contains("invalid input for `test.narrow`"));

        let output = runner.submit(ReturnsUnencodable).await.unwrap();
        let error = output.join().await.unwrap().unwrap_err();
        assert_eq!(error.kind, StepErrorKind::Permanent);
        assert!(error.message.contains("failed to serialize"));

        let dead = queue
            .view()
            .dead_jobs(DEFAULT_QUEUE_NAME, None, 10)
            .await
            .unwrap();
        assert_eq!(dead.len(), 2);
        assert!(dead.iter().all(|job| job.attempts == 1));

        handle.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_job_runner_runs_its_jobs_on_its_named_queue() {
        let (queue, store) = open_queue().await;
        let runner = JobRunner::builder(queue.clone(), store)
            .queue_name(qn("custom-jobs"))
            .state("ok")
            .register::<Adder>()
            .build();

        let job = runner.submit(Adder { a: 1, b: 2 }).await.unwrap();
        assert_eq!(queue.view().stats("custom-jobs").await.unwrap().pending, 1);
        assert_eq!(count_jobs(&queue, JobStatus::Pending).await, 0);
        let handle = runner.spawn(std::future::pending::<()>());
        assert_eq!(job.await.unwrap(), 3);

        handle.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    #[should_panic(expected = "max_concurrent_jobs must be at least 1")]
    async fn max_concurrent_jobs_rejects_zero() {
        let (queue, store) = open_queue().await;
        let _ = JobRunner::builder(queue, store).max_concurrent_jobs(0);
    }

    #[tokio::test(start_paused = true)]
    async fn the_retentions_remove_a_job_and_a_group_after_their_windows_on_the_runner_clock() {
        let (queue, store, _queue_clock) = open_queue_at_with(10_000, fast_options()).await;
        let clock = MockClock::new(10_000);
        let runner = JobRunner::builder(queue, store)
            .state("ok")
            .clock(Arc::new(clock.clone()))
            .retention(Duration::from_secs(1))
            .group_retention(Duration::from_secs(1))
            .register::<Adder>()
            .build();
        let handle = runner.spawn(std::future::pending::<()>());

        let job = runner.submit(Adder { a: 1, b: 2 }).await.unwrap();
        let sum = tokio::time::timeout(Duration::from_secs(10), job.clone())
            .await
            .expect("the job finished in time")
            .unwrap();
        assert_eq!(sum, 3);
        let group = runner.group::<Adder>(crate::test_util::rid("adders"));
        group.submit(vec![Adder { a: 2, b: 2 }]).await.unwrap();
        let results = tokio::time::timeout(Duration::from_secs(10), group.join())
            .await
            .expect("join finished in time")
            .unwrap();
        assert_eq!(results[0].result.as_ref().unwrap(), &4);
        handle.shutdown().await.unwrap();

        // Only the runner's clock passes the windows.
        clock.advance(Duration::from_secs(2));
        assert_eq!(runner.runtime.inner.core.sweep_once().await.unwrap(), 2);
        assert!(job.fetch_result().await.unwrap().is_none());
        assert!(matches!(group.status().await, Err(Error::GroupNotFound(_))));
    }

    #[derive(Serialize, Deserialize)]
    struct ReadsState;

    impl Job for ReadsState {
        const NAME: &'static str = "test.reads-state";
        type Output = (bool, Option<String>);
        type Error = TestError;

        async fn run(
            &self,
            ctx: JobContext<'_>,
        ) -> std::result::Result<(bool, Option<String>), TestError> {
            Ok((
                ctx.try_state::<u64>().is_some(),
                ctx.try_state::<&'static str>().map(|s| s.to_string()),
            ))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn try_state_reads_a_registered_type_and_none_otherwise() {
        let (queue, store) = open_queue().await;
        let runner = JobRunner::builder(queue, store)
            .state("ok")
            .register::<ReadsState>()
            .build();
        let handle = runner.spawn(std::future::pending::<()>());

        let read = runner.submit(ReadsState).await.unwrap().await.unwrap();
        assert_eq!(read, (false, Some("ok".to_string())));

        handle.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn unknown_job_type_is_dead_lettered() {
        let (queue, store) = open_queue().await;
        let runner = JobRunner::builder(queue.clone(), store).build();
        let handle = runner.spawn(std::future::pending::<()>());

        let job = runner.submit(Keyed { n: 9 }).await.unwrap();
        let outcome = job.join().await.unwrap();
        let error = outcome.unwrap_err();
        assert!(error.message.contains("no handler registered"));
        assert_eq!(count_jobs(&queue, JobStatus::Dead).await, 1);

        handle.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn transient_failure_exhausts_retries_and_dead_letters() {
        let cfg = QueueConfig::default()
            .max_attempts(2)
            .retry_backoff_base(Duration::ZERO);
        let (queue, store) =
            open_queue_with(OpenOptions::default().default_queue_config(cfg)).await;
        let runner = JobRunner::builder(queue.clone(), store)
            .register::<AlwaysFailsTransient>()
            .build();
        let handle = runner.spawn(std::future::pending::<()>());

        let job = runner.submit(AlwaysFailsTransient).await.unwrap();
        let error = job.join().await.unwrap().unwrap_err();

        assert_eq!(error.kind, StepErrorKind::Transient);
        assert!(error.message.contains("flaky"));
        assert_eq!(count_jobs(&queue, JobStatus::Dead).await, 1);

        handle.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn await_after_the_run_terminated_reads_the_outcome_record() {
        let (queue, store) = open_queue().await;
        let runner = JobRunner::builder(queue, store)
            .state("ok")
            .register::<Adder>()
            .build();
        let handle = runner.spawn(std::future::pending::<()>());

        let job = runner.submit(Adder { a: 11, b: 31 }).await.unwrap();
        // Long enough for the worker to claim, run and ack the job before the
        // wait starts.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(matches!(
            job.status().await.unwrap().map(|s| s.state),
            Some(RunState::Terminated(_))
        ));

        assert_eq!(job.await.unwrap(), 42);

        handle.shutdown().await.unwrap();
    }

    #[test]
    fn payload_idempotency_key_is_stable_and_distinguishes_payloads() {
        let same_a = payload_idempotency_key(&Keyed { n: 7 }).unwrap();
        let same_b = payload_idempotency_key(&Keyed { n: 7 }).unwrap();
        assert_eq!(same_a, same_b);

        let different = payload_idempotency_key(&Keyed { n: 8 }).unwrap();
        assert_ne!(same_a, different);

        assert!(same_a.starts_with(&format!("{}:", Keyed::NAME)));
        let hex_part = same_a.split_once(':').unwrap().1;
        assert_eq!(hex_part.len(), 64);
        assert!(hex_part.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[tokio::test(start_paused = true)]
    async fn scheduled_job_runs_when_clock_passes_run_at() {
        let t0_ms = 1_700_000_000_000_u64;
        let (queue, store, clock) = open_queue_at_with(t0_ms, fast_options()).await;
        let runner = JobRunner::builder(queue.clone(), store)
            .state("ok")
            .register::<Adder>()
            .build();
        let handle = runner.spawn(std::future::pending::<()>());

        let run_at = SystemTime::UNIX_EPOCH + Duration::from_millis(t0_ms + 60_000);
        let job = runner
            .submit_with(
                Adder { a: 5, b: 7 },
                RunOptions {
                    run_at: Some(run_at),
                    ..RunOptions::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(count_jobs(&queue, JobStatus::Scheduled).await, 1);

        clock.advance(Duration::from_secs(120));

        assert_eq!(job.await.unwrap(), 12);

        handle.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn lease_expiry_triggers_reaper_requeue() {
        let t0_ms = 1_700_000_000_000_u64;
        let cfg = QueueConfig::default()
            .lease_duration(Duration::from_secs(10))
            .max_attempts(5)
            .retry_backoff_base(Duration::ZERO);
        let (queue, store, clock) =
            open_queue_at_with(t0_ms, fast_options().default_queue_config(cfg)).await;
        let attempts = Arc::new(AtomicU32::new(0));
        let runner = JobRunner::builder(queue, store)
            .state(attempts.clone())
            .register::<Reclaimable>()
            .build();
        let handle = runner.spawn(std::future::pending::<()>());

        let job = runner.submit(Reclaimable).await.unwrap();

        // Past the worker's poll interval, so the worker made the first claim.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(attempts.load(Ordering::SeqCst), 1);

        clock.advance(Duration::from_secs(30));

        let attempt = job.await.unwrap();
        assert_eq!(attempt, 2);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);

        // A graceful shutdown waits for the first handler, which is still in
        // its virtual sleep.
        drop(handle);
    }
}
