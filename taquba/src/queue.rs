use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use slatedb::config::Settings;
use slatedb::object_store::ObjectStore;
use slatedb::{Db, IsolationLevel};
use tokio::sync::oneshot;
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{debug, instrument, warn};

use crate::background::{BackgroundTask, Ticker};
use crate::claim::{Claim, ClaimKey};
use crate::claim_cursor::ClaimCursor;
use crate::clock::{self, Clock};
use crate::committer::Committer;
use crate::completion::{CompletionWaiters, Resolved, Wake};
use crate::durable_log::{DurableLog, DurableTask};
use crate::effects::{EnqueueRequest, PreparedEffects, SettlementEffects};
use crate::error::{Error, Form, Result};
use crate::history::AttemptOutcome;
use crate::inbox::{Inbox, InboxState};
use crate::job::JobRecord;
use crate::keys::QueueName;
use crate::lease_registry::LeaseRegistry;
use crate::options::{EnqueueOptions, OpenOptions, QueueConfig};
use crate::payload_store::{PayloadStore, default_payload_path};
use crate::queue_core::{QueueConfigs, QueueCore};
use crate::reaper::Reaper;
use crate::scheduler::Scheduler;
use crate::stats::QueueMergeOperator;
use crate::time_bound::TimeBound;
use crate::txn::{ClaimEnd, get_indexed_job};
use crate::ulids::MonotonicUlids;
use crate::view::{Handle, QueueView};

/// Outcome of [`Queue::cancel`], reflecting which lifecycle branch the job was
/// in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelOutcome {
    /// The job was `Pending` or `Scheduled`, and the call removed it from the
    /// queue. No worker will ever see it.
    Removed,
    /// The job was `Claimed`. The call requested the cancellation via the
    /// persisted [`JobRecord::cancel_requested`] flag and fired the in-process
    /// [`Claim::cancel_token`]. The worker is still running and will eventually
    /// `ack` / `nack` / `dead_letter` the job according to its own logic.
    Requested,
    /// No job with this ID was found, or it was already in a terminal state
    /// (`Done` / `Dead`).
    NotFound,
}

/// Outcome of [`Queue::nack_with`], reflecting which settlement branch the
/// failure took.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NackOutcome {
    /// Attempts remained, so the job was re-queued (immediately or after
    /// backoff) and the effects were discarded.
    Retried,
    /// Attempts were exhausted, so the job was dead-lettered and the effects
    /// were applied. The results align index-wise with the effects' enqueues.
    DeadLettered(Vec<EnqueueResult>),
}

/// Outcome of [`Queue::signal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignalOutcome {
    /// The job was waiting for a signal and is now pending, with the payload on
    /// its record.
    Delivered,
    /// The job is absent or is not waiting for a signal. Nothing was changed.
    NotWaiting,
}

/// Outcome of [`Queue::wake_scheduled`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeOutcome {
    /// The job was `Scheduled`, and the call moved it to pending. It is
    /// claimable immediately.
    Woken,
    /// A job with this ID exists but is not `Scheduled` (it is pending,
    /// claimed, done or dead). Nothing was changed.
    NotScheduled,
    /// No job with this ID was found.
    NotFound,
}

/// Outcome of [`Queue::claim_by_id`].
#[derive(Debug)]
pub enum ClaimOutcome {
    /// The job was `Pending` or `Scheduled` and is now claimed by the caller.
    Claimed(Box<Claim>),
    /// A job with this ID exists but is claimed, done or dead. Nothing was
    /// changed.
    NotClaimable,
    /// No job with this ID was found.
    NotFound,
}

/// One page of a job listing. Returned by
/// [`QueueView::list_jobs`](crate::QueueView::list_jobs).
#[derive(Debug, Clone)]
pub struct JobPage {
    /// Jobs on this page, in the scan order of the listed state's key space
    /// (see [`QueueView::list_jobs`](crate::QueueView::list_jobs)).
    pub jobs: Vec<JobRecord>,
    /// Opaque resume token: pass it as the `cursor` of the next
    /// [`QueueView::list_jobs`](crate::QueueView::list_jobs) call to continue
    /// the listing. `None` when no further entries existed at scan time.
    pub next_cursor: Option<Vec<u8>>,
}

/// Maximum byte length of a caller-supplied [`EnqueueOptions::id_override`].
/// Enforces a sane cap on key sizes independently of the underlying object
/// store's path limits.
const MAX_ID_OVERRIDE_LEN: usize = 128;

/// Validate a caller-supplied job id. Caller-supplied ids must be
/// 1-[`MAX_ID_OVERRIDE_LEN`] bytes of `[A-Za-z0-9_-]`. The bound keeps ids safe
/// for object-store paths and log lines downstream.
pub(crate) fn validate_id_override(id: &str) -> Result<()> {
    ID_OVERRIDE_FORM
        .check(id)
        .map_err(|reason| Error::InvalidId {
            id: id.to_string(),
            reason,
        })
}

const ID_OVERRIDE_FORM: Form = Form::id(MAX_ID_OVERRIDE_LEN);

/// Outcome of [`Queue::enqueue_with_effects`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EnqueueResult {
    /// A new job was enqueued, with its effects. The string is the id of the
    /// new job.
    New(String),
    /// A pending or scheduled job with the same `dedup_key` already existed. No
    /// new job was written and the effects were not applied. The string is the
    /// existing job's id.
    AlreadyEnqueued(String),
}

impl EnqueueResult {
    /// The id of the underlying job, whether newly enqueued or pre-existing.
    pub fn id(&self) -> &str {
        match self {
            Self::New(id) | Self::AlreadyEnqueued(id) => id,
        }
    }

    /// The id of the underlying job, by value.
    pub fn into_id(self) -> String {
        match self {
            Self::New(id) | Self::AlreadyEnqueued(id) => id,
        }
    }
}

/// Compute the retry delay for the next attempt after a nack.
///
/// Exponential backoff: `min(base * 2^(attempts - 1), max)`. If `base` is zero,
/// returns zero (re-queue immediately).
pub(crate) fn backoff_delay(attempts: u32, base: Duration, max: Duration) -> Duration {
    if base.is_zero() {
        return Duration::ZERO;
    }
    let mult = 2u32.saturating_pow(attempts.saturating_sub(1));
    base.saturating_mul(mult).min(max)
}

/// A durable task queue backed by object storage.
///
/// `Queue` persists all job state to an object store via SlateDB.
///
/// # Lifecycle
///
/// Open with [`Queue::open`] or [`Queue::open_with_options`], use the queue,
/// then call [`Queue::close`] to flush state and shut down background tasks
/// cleanly.
///
/// The queue runs its tasks on the Tokio runtime of the open. It is a logic
/// error to call the queue during or after a shutdown of that runtime. The
/// behaviour of such a call is not specified, but it stays within this queue
/// and is not undefined behaviour: the call can return an error, panic or never
/// return. The store is left as after a crash, and the next open recovers it.
///
/// An open re-queues every job that a previous process left claimed. Crash
/// recovery therefore happens at open, and lease expiry detects a delivery that
/// stops progressing while the process lives.
///
/// A second process that opens the store fences this one, and its open
/// re-queues the jobs claimed here. SlateDB detects the fence at the next write
/// of the fenced process or at its next manifest poll, whichever comes first.
/// The poll runs every second.
///
/// Once the store closes, by a fence or otherwise, every background task ends.
/// The queue fires the cancellation token of every claim and refuses each
/// renewal with [`Error::ClaimLost`]. The worker loops drop the `process`
/// future of each in-flight job without a settlement and return the store's
/// error. A handler stops at its next await point, and blocking code or a task
/// that it spawned continues to run.
///
/// # Writes
///
/// An enqueue, a claim, a settlement, a cancel, a wake, a signal and a compare
/// of the KV namespace each commit a transaction. Such a write runs its reads
/// in its call and sends the transaction to the committer, a task that commits
/// one transaction at a time. Up to 256 transactions wait for the committer,
/// and a call beyond them waits for room.
///
/// A call that is dropped before the committer takes its transaction leaves the
/// store as it was. A call dropped while it is waiting for room also leaves the
/// payload objects that it offloaded. A call that is dropped later still
/// commits its write with its consequences, and the caller loses only the
/// result. A conflict is retried in the call, so the write of a dropped call
/// whose commit conflicts ends without a commit. A caller that retries a write
/// after a dropped call must make the write idempotent: an enqueue requires
/// [`EnqueueOptions::dedup_key`] or [`EnqueueOptions::id_override`].
///
/// At [`Queue::close`] every caller has gone, so the committer drops each
/// transaction that is waiting for it and deletes the payload objects of each.
/// A queue that is dropped without a close ends the committer at its next await
/// point, as a crash does. A panic of the committer closes the store, and each
/// later call fails. [`Queue::kv_put`] and [`Queue::kv_delete`] write in the
/// call itself.
///
/// # Background tasks
///
/// Background tasks run while the queue and its store are open:
///
/// - **Reaper**: re-queues or dead-letters jobs whose lease expired and runs
///   the done and dead-letter retention sweeps
///   ([`OpenOptions::reaper_interval`]).
/// - **Scheduler**: promotes jobs whose `run_at` is past from the scheduled
///   state to pending ([`OpenOptions::scheduler_interval`]).
/// - **Metrics sampler**, when [`OpenOptions::metrics_sample_interval`] is set:
///   emits per-queue depth and oldest-pending-age gauges.
/// - **Liveness heartbeat**, when [`OpenOptions::liveness_heartbeat`] is set:
///   commits a beat that a [`QueueReader`](crate::QueueReader) reads from
///   another process.
/// - **Inbox**, when [`OpenOptions::inbox`] is set: applies the entries that
///   another process sent
///   ([`InboxOptions::interval`](crate::InboxOptions::interval)).
/// - **Close watcher**: once the store closes, fires the cancellation token of
///   every claim and fails later renewals with [`Error::ClaimLost`].
///
/// # Concurrency
///
/// `Queue` is `Send + Sync` and is shared through an [`Arc`], whose clone
/// increments a reference count. All workers must run in the same process:
/// SlateDB's single-writer constraint means the queue cannot be shared across
/// processes.
pub struct Queue {
    pub(crate) core: Arc<QueueCore>,
    reaper_task: BackgroundTask,
    scheduler_task: BackgroundTask,
    /// `Some` only when `OpenOptions::inbox` was set.
    inbox_task: Option<BackgroundTask>,
    /// `Some` only when built with the `metrics` feature and
    /// `OpenOptions::metrics_sample_interval` was set.
    metrics_sampler: Option<BackgroundTask>,
    /// `Some` only when `OpenOptions::liveness_heartbeat` was set. Stopping
    /// returns the task so `close` can commit the closing beat with the task's
    /// counter.
    heartbeat: Option<BackgroundTask<crate::liveness::HeartbeatTask>>,
    close_watcher: BackgroundTask,
    /// The task that applies the durable effects of each commit.
    durable_task: BackgroundTask,
    /// The task that commits each transaction and applies its consequences.
    committer_task: BackgroundTask,
    /// Fires [`QueueCore::abandoned`] when the queue is dropped without a
    /// close.
    abandoned: DropGuard,
}

/// Outcome of [`Queue::wait_for_completion`].
///
/// The terminal variants identify the transition that ended the job. A
/// transition observed while waiting delivers the final [`JobRecord`] as the
/// settlement wrote it, whether or not the queue retains the record afterwards:
///
/// | Transition                                             | Outcome |
/// |--------------------------------------------------------|---------|
/// | Worker `ack` (success)                                 | `Done(record)` |
/// | Worker `nack` past `max_attempts`                      | `Dead(record)` |
/// | Worker [`Queue::dead_letter`] (permanent failure)      | `Dead(record)` |
/// | Reaper dead-letter (lease expired past `max_attempts`) | `Dead(record)` |
/// | [`Queue::cancel`] removing a `Pending`/`Scheduled` job | `Cancelled` |
///
/// A call that begins while a terminal transition is waiting for its flush
/// receives the outcome of that transition once it is durable. A job whose
/// terminal transition was durable when the call began is reported from its
/// retained record (`Done` only under [`QueueConfig::keep_done_jobs`], `Dead`
/// always), and such a job without a record is `NotFound`. The call reports a
/// record that it read, or its absence, only once the read is durable, so a
/// removal by a retention sweep is `NotFound` once the sweep is durable.
///
/// The record of an outcome is in its stored form, as
/// [`QueueView::list_jobs`](crate::QueueView::list_jobs) describes it, so an
/// offloaded payload is not included.
/// [`QueueView::payload`](crate::QueueView::payload) reads the payload while
/// the queue retains the record. An ack that does not keep the record deletes
/// the payload object.
#[derive(Debug, Clone)]
pub enum WaitOutcome {
    /// The job was acknowledged.
    Done(Box<JobRecord>),
    /// The job was dead-lettered. The dead record is always kept.
    Dead(Box<JobRecord>),
    /// The job was removed by [`Queue::cancel`] before it was claimed. No
    /// record remains after the removal.
    Cancelled,
    /// No job with this ID was present at the start of the call.
    NotFound,
}

/// The wake a registration received. The sender is consumed only by the end of
/// a mark, so the channel cannot close without a wake.
fn delivered(received: std::result::Result<Wake, oneshot::error::RecvError>) -> Wake {
    received.expect("a completion sender is consumed only by a wake")
}

impl Queue {
    /// Open a queue with default settings.
    pub async fn open(object_store: Arc<dyn ObjectStore>, path: &str) -> Result<Self> {
        Self::open_with_options(object_store, path, OpenOptions::default()).await
    }

    /// Open a queue with explicit options.
    pub async fn open_with_options(
        object_store: Arc<dyn ObjectStore>,
        path: &str,
        opts: OpenOptions,
    ) -> Result<Self> {
        crate::obs::describe();
        let payload_store = Arc::new(PayloadStore::new(
            opts.payload_store.unwrap_or_else(|| object_store.clone()),
            opts.payload_path
                .unwrap_or_else(|| default_payload_path(path)),
            opts.payload_offload_threshold,
        ));
        let mut settings = Settings::default();
        if let Some(flush_interval) = opts.flush_interval {
            settings.flush_interval = Some(flush_interval);
        }
        if !opts.in_process_compactor {
            settings.compactor_options = None;
        }
        if !opts.in_process_garbage_collector {
            settings.garbage_collector_options = None;
        }
        let mut builder = Db::builder(path, object_store.clone())
            .with_merge_operator(Arc::new(QueueMergeOperator))
            .with_settings(settings);
        if let Some(wal_object_store) = opts.wal_object_store {
            builder = builder.with_wal_object_store(wal_object_store);
        }
        #[cfg(feature = "metrics")]
        {
            builder = builder.with_metrics_recorder(crate::obs::slatedb_recorder());
        }
        // A configuration for a queue name over the limit of the key encoding
        // does not apply to any job, so the names are validated here.
        for queue in opts.queue_configs.keys() {
            QueueName::new(queue.as_str())?;
        }
        let inbox = opts
            .inbox
            .map(|inbox| InboxState::new(inbox, &object_store, path).map(Arc::new))
            .transpose()?;
        let db = Arc::new(builder.build().await?);
        let (committer, requests) = Committer::new();
        let core = Arc::new(QueueCore {
            view: QueueView::new(Handle::Writer(db.clone()), payload_store.clone()),
            db,
            clock: opts.clock,
            configs: QueueConfigs::new(opts.default_queue_config, opts.queue_configs),
            claim_cursor: ClaimCursor::new(),
            scheduled_bound: TimeBound::new(),
            done_bound: TimeBound::new(),
            lease_registry: LeaseRegistry::new(),
            completion_waiters: Arc::new(CompletionWaiters::default()),
            payload_store,
            id_gen: MonotonicUlids::new(),
            closed: CancellationToken::new(),
            inbox,
            committer,
            abandoned: CancellationToken::new(),
            durable: Arc::new(DurableLog::default()),
        });
        let abandoned = core.abandoned.clone().drop_guard();
        let durable_task = DurableTask {
            db: core.db.clone(),
            log: core.durable.clone(),
            payload_store: core.payload_store.clone(),
            lease_registry: core.lease_registry.clone(),
            clock: core.clock.clone(),
        };
        let durable_task =
            BackgroundTask::spawn(&core.abandoned, |shutdown| durable_task.run(shutdown));
        let committer_task = BackgroundTask::spawn(&core.abandoned, |shutdown| {
            crate::committer::run(core.clone(), requests, shutdown)
        });
        let close_watcher = BackgroundTask::spawn(&core.closed, |shutdown| {
            crate::queue_core::watch_store_close(core.clone(), shutdown)
        });
        let scope = core.clone();
        crate::claim_cursor::restore_cursor_state(&core).await?;
        // A claimed record found at open belongs to a process that no longer
        // owns the store, so its claim is lost and the job is re-queued
        // immediately. Runs after `restore_cursor_state` so each re-queued
        // job's pending insert is recorded against the restored bound.
        scope.requeue_interrupted_claims().await?;
        // The first pass precedes the scheduler, so a signal that arrived
        // during downtime wakes a waiter whose timeout passed in the same
        // window before the scheduler promotes it.
        let inbox_pass = Inbox::open(scope.clone()).await?;
        let reaper_task = BackgroundTask::spawn_periodic(
            &core.closed,
            opts.reaper_interval,
            Reaper::new(scope.clone()),
        );
        let scheduler_task = BackgroundTask::spawn_periodic(
            &core.closed,
            opts.scheduler_interval,
            Scheduler::new(scope),
        );
        let inbox_task = inbox_pass
            .map(|inbox| BackgroundTask::spawn_periodic(&core.closed, inbox.tick(), inbox));

        #[cfg(feature = "metrics")]
        let metrics_sampler = opts.metrics_sample_interval.map(|interval| {
            let sampler = crate::metrics_sampler::MetricsSampler::new(core.clone());
            BackgroundTask::spawn_periodic(&core.closed, interval, sampler)
        });
        #[cfg(not(feature = "metrics"))]
        let metrics_sampler: Option<BackgroundTask> = None;

        let heartbeat = match opts.liveness_heartbeat {
            Some(interval) => {
                let task = crate::liveness::HeartbeatTask::start(core.clone(), interval).await?;
                Some(BackgroundTask::spawn(&core.closed, move |shutdown| {
                    task.run(Ticker::new(interval, shutdown))
                }))
            }
            None => None,
        };

        Ok(Self {
            core,
            reaper_task,
            scheduler_task,
            inbox_task,
            metrics_sampler,
            heartbeat,
            close_watcher,
            durable_task,
            committer_task,
            abandoned,
        })
    }

    /// The writer's live view of the store: the read-only queries, with a write
    /// visible to the next read.
    pub fn view(&self) -> &QueueView {
        &self.core.view
    }

    /// Generate a job id without enqueuing anything.
    ///
    /// For callers that need the id before the enqueue commits, to write a
    /// record pointing at the job in the same transaction. Pass it as
    /// [`EnqueueOptions::id_override`]. Ids increase with call order and take
    /// their timestamp from this queue's [`Clock`].
    pub fn next_job_id(&self) -> String {
        self.core.next_job_id()
    }

    /// The configuration of `queue`: its entry of
    /// [`OpenOptions::queue_configs`], or
    /// [`OpenOptions::default_queue_config`]. The configurations are fixed at
    /// open.
    pub fn queue_config(&self, queue: &str) -> &QueueConfig {
        self.core.configs.get(queue)
    }

    /// Wait until the store has a close reason, including a fence by a second
    /// writer and the close after a panic of a task of the queue. A close sets
    /// its reason before its final flush, so the wait ends during that flush.
    pub(crate) async fn store_closed(&self) {
        self.core.closed.cancelled().await
    }

    /// The [`Clock`] this queue was opened with, as an `Arc` clone that shares
    /// the time source with downstream crates for their own timestamp work.
    pub fn clock(&self) -> Arc<dyn Clock> {
        self.core.clock.clone()
    }

    /// Enqueue a job using the queue's configured defaults for everything
    /// (max_attempts, priority, no schedule, no dedup). Equivalent to
    /// [`Self::enqueue_with`] with [`EnqueueOptions::default`].
    pub async fn enqueue(&self, queue: &str, payload: Vec<u8>) -> Result<String> {
        self.enqueue_with(queue, payload, EnqueueOptions::default())
            .await
    }

    /// Enqueue a job with one or more options overridden.
    ///
    /// Any field of [`EnqueueOptions`] left as `None` falls back to the queue's
    /// configured default.
    ///
    /// ```no_run
    /// # use std::time::{Duration, SystemTime};
    /// # async fn ex(q: &taquba::Queue) -> taquba::Result<()> {
    /// use taquba::{EnqueueOptions, PRIORITY_HIGH};
    ///
    /// let opts = EnqueueOptions::default()
    ///     .priority(PRIORITY_HIGH)
    ///     .run_at(SystemTime::now() + Duration::from_secs(300))
    ///     .dedup_key("welcome:user-42".to_string());
    /// q.enqueue_with("email", b"to=alice".to_vec(), opts).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// When `dedup_key` is `Some` and a pending job with the same key already
    /// exists, this returns the existing job's ID without creating a new one.
    /// When `run_at` is in the past or is now, the job is written straight to
    /// pending. Otherwise it waits in the scheduled key space until the
    /// background scheduler promotes it.
    ///
    /// A call that is dropped before it returns can still enqueue its job. A
    /// caller that retries after a timeout must therefore pass a `dedup_key` or
    /// an `id_override`, or the retry enqueues a second job.
    ///
    /// A queue name outside the form of [`QueueName`] returns
    /// [`Error::InvalidQueueName`].
    #[instrument(skip(self, payload), fields(queue, job_id))]
    pub async fn enqueue_with(
        &self,
        queue: &str,
        payload: Vec<u8>,
        opts: EnqueueOptions,
    ) -> Result<String> {
        let prepared = self.core.prepare_job_record(queue, payload, opts)?;
        self.core
            .write_job(prepared, PreparedEffects::default())
            .await
            .map(|(result, _)| result.into_id())
    }

    /// Enqueue a job and apply `effects` in one transaction.
    ///
    /// When the job is new ([`EnqueueResult::New`]), the job and every effect
    /// commit together: the enqueues, the KV writes, the KV deletes and the
    /// expiry entries, which are recorded on their
    /// [`ExpiryIndex`](crate::ExpiryIndex) once the transaction commits. On a
    /// `dedup_key` hit ([`EnqueueResult::AlreadyEnqueued`]) the effects are not
    /// applied and the existing job's id is returned. Because a dedup hit
    /// discards the effects, derive them from the dedup key: a producer that
    /// retries after a crash then converges on the winning submission's writes.
    /// A write that must apply regardless of the dedup outcome belongs in
    /// [`Self::kv_put`] or [`Self::commit_effects`]. The second value returned
    /// contains one [`EnqueueResult`] per enqueue of `effects`, in order, as
    /// [`Self::ack_with`] returns them, and is empty on a dedup hit.
    ///
    /// Caller-supplied KV keys are internally scoped under a reserved user key
    /// tag so they cannot collide with Taquba's internal layout. Each value is
    /// validated against [`MAX_KV_VALUE_SIZE`](crate::MAX_KV_VALUE_SIZE) up
    /// front, and oversized values return [`Error::KvValueTooLarge`] before the
    /// transaction begins. Conflict retries are handled internally.
    ///
    /// ```no_run
    /// # use taquba::{EnqueueOptions, EnqueueResult};
    /// # use taquba::SettlementEffects;
    /// # async fn ex(q: &taquba::Queue) -> taquba::Result<()> {
    /// let effects = SettlementEffects::default().kv_put(b"runs/abc", b"submitted");
    /// let (outcome, _) = q.enqueue_with_effects(
    ///     "workflow-steps",
    ///     b"step-0-payload".to_vec(),
    ///     EnqueueOptions::default().dedup_key("run:abc:0".to_string()),
    ///     effects,
    /// ).await?;
    /// match outcome {
    ///     EnqueueResult::New(id) => println!("submitted: {id}"),
    ///     EnqueueResult::AlreadyEnqueued(id) => println!("already running: {id}"),
    /// }
    /// # Ok(()) }
    /// ```
    #[instrument(skip(self, payload, effects), fields(queue, job_id))]
    pub async fn enqueue_with_effects(
        &self,
        queue: &str,
        payload: Vec<u8>,
        opts: EnqueueOptions,
        effects: SettlementEffects,
    ) -> Result<(EnqueueResult, Vec<EnqueueResult>)> {
        let prepared = self.core.prepare_job_record(queue, payload, opts)?;
        let effects = self.core.prepare_effects(effects)?;
        self.core.write_job(prepared, effects).await
    }

    /// Apply `effects` as one transaction without a job transition: the
    /// enqueues, the KV writes and the KV deletes commit together or not at
    /// all. Returns one [`EnqueueResult`] per enqueue, in order. An enqueue
    /// whose `dedup_key` matches a pending or scheduled job is reported as
    /// [`EnqueueResult::AlreadyEnqueued`] while the rest of the effects still
    /// apply, unlike [`Self::enqueue_with_effects`], whose effects belong to
    /// the one job it enqueues.
    ///
    /// The effects of a claim's own settlement belong on [`Self::ack_with`] and
    /// the other `*_with` settlements. This method is for state that a layer
    /// keeps separate from the queue and must move in one step without a
    /// transition of its own, such as reconciling the state of a job the reaper
    /// dead-lettered.
    ///
    /// A compare of [`SettlementEffects::kv_compares`] or
    /// [`SettlementEffects::count_compares`] that does not match returns
    /// [`Error::KvCompareFailed`] or [`Error::CountCompareFailed`] and leaves
    /// the store as it was. The effects are durable before the call returns
    /// `Ok`.
    pub async fn commit_effects(&self, effects: SettlementEffects) -> Result<Vec<EnqueueResult>> {
        let prepared = self.core.prepare_effects(effects)?;
        self.core.commit_effects(prepared).await
    }

    /// Claim the next pending job using the configured default lease duration.
    pub async fn claim_next(&self, queue: &str) -> Result<Option<Claim>> {
        let lease_duration = self.queue_config(queue).lease_duration;
        self.claim(queue, lease_duration).await
    }

    /// Block up to `max_wait` for a job to become claimable on `queue`.
    ///
    /// The wakeup is queue-scoped and delivered to one waiter per inserted job,
    /// so a pool of waiting workers does not contend on the claim path when a
    /// single job arrives. To wait on several queues at once, `select!` over
    /// one call per queue. Returning does not guarantee a job is still
    /// available, because another worker can claim it first. Follow up with a
    /// claim call, and wait again if it returns `None`.
    pub async fn wait_for_jobs_on(&self, queue: &str, max_wait: Duration) {
        let wakeup = self.core.claim_cursor.wakeup_for(queue);
        let notified = wakeup.notified();
        tokio::pin!(notified);
        // `enable` consumes a permit left by an insert written before this
        // waiter subscribed, so the wait returns immediately and does not sleep
        // past an already-available job.
        notified.as_mut().enable();
        let _ = tokio::time::timeout(max_wait, notified).await;
    }

    /// Claim the next pending job, waiting up to `max_wait` for one to appear.
    ///
    /// This replaces a polling [`Self::claim_next`] + [`tokio::time::sleep`]
    /// loop: when a job is written to `queue` (enqueue, retry requeue, dead-job
    /// requeue, scheduled-job promotion, lease reap), the wakeup is delivered
    /// via an in-memory notify so the worker resumes immediately, without
    /// waiting out the poll interval. Wakeups are queue-scoped and delivered to
    /// one waiter per inserted job, so a pool of waiting workers does not
    /// contend on the claim path when a single job arrives. Only when nothing
    /// is available within `max_wait` does the call return `None`.
    ///
    /// The `lease_duration` controls how long the resulting claim is held.
    pub async fn claim_with_wait(
        &self,
        queue: &str,
        lease_duration: Duration,
        max_wait: Duration,
    ) -> Result<Option<Claim>> {
        // `None` for a wait past the range of an `Instant`, which never ends.
        let deadline = tokio::time::Instant::now().checked_add(max_wait);
        loop {
            if let Some(job) = self.claim(queue, lease_duration).await? {
                // Pass the wakeup on: the wait below can consume a permit that
                // another waiter needs, and while a backlog remains each
                // delivered job wakes one more worker.
                self.core.claim_cursor.wakeup_for(queue).notify_one();
                return Ok(Some(job));
            }
            let now = tokio::time::Instant::now();
            let remaining = match deadline {
                Some(deadline) if now >= deadline => return Ok(None),
                Some(deadline) => deadline - now,
                None => Duration::MAX,
            };
            // An insert between the empty scan and this wait leaves a permit
            // that the wait consumes, so no insert is missed. A wake does not
            // reserve the job: another worker can claim it first, and then the
            // loop waits out the remaining time. A stale permit costs one extra
            // pass.
            self.wait_for_jobs_on(queue, remaining).await;
        }
    }

    /// Claim the next pending job with an explicit lease duration. Returns
    /// `None` if the queue is empty.
    ///
    /// The call returns once the claim is durable, so every delivery consumes
    /// an attempt. After a crash, the next open requeues the job without
    /// waiting for its lease to expire, or dead-letters it after its last
    /// attempt. Fails with the store's error once the store closes, including a
    /// fence by a second writer. The lease starts at the flush, when the call
    /// returns its claim, so the holder receives the whole `lease_duration`.
    ///
    /// The record of the claim is in its stored form, without the bytes of an
    /// offloaded payload. The caller must read the bytes of either form with
    /// [`QueueView::payload`](crate::QueueView::payload), and a failed read
    /// does not end the claim.
    ///
    /// A call that is dropped before the committer takes its transaction leaves
    /// its jobs pending. A call that is dropped later spends the attempt of
    /// each job, unless its commit conflicts: the lease starts at the flush,
    /// and the reaper requeues the job at its expiry. A timeout around a claim
    /// must therefore exceed one flush interval and the write latency of the
    /// store. [`Self::claim_with_wait`] bounds the wait for a job without
    /// dropping a claim.
    ///
    /// Same-queue claim attempts serialise through an in-process
    /// `tokio::sync::Mutex`, so a transaction-conflict retry does not decide
    /// which worker takes the head of the pending key space. The lock is
    /// per-queue, so different queues' claim paths still run in parallel.
    ///
    /// A per-queue in-memory bound is the key that the next scan starts from:
    /// after the most recently claimed key, or at an earlier key that a later
    /// insert wrote, such as a job that `nack` requeued. Steady-state claims
    /// therefore skip the tombstones left by previously claimed pending
    /// entries. The first claim after an open scans from the front of the
    /// queue's prefix, unless [`Self::close`] persisted the bound. When a scan
    /// ends without a key, the queue is marked empty in memory, and later
    /// claims return `None` without a scan until the next pending insert.
    #[instrument(skip(self), fields(queue))]
    pub async fn claim(&self, queue: &str, lease_duration: Duration) -> Result<Option<Claim>> {
        Ok(self.claim_batch(queue, 1, lease_duration).await?.pop())
    }

    /// Claim up to `max_jobs` pending jobs in one transaction.
    ///
    /// Jobs are returned in claim order (priority, then enqueue order), and the
    /// lease of each starts once the batch is durable. Size batches so the
    /// lease covers processing the whole batch, or renew leases as the batch
    /// progresses. Returns an empty `Vec` when the queue is empty and fewer
    /// than `max_jobs` jobs when the queue runs out. Fails with the store's
    /// error once the store closes for any reason, including a fence by a
    /// second writer.
    ///
    /// One batch costs one claim-lock hold, one transaction and one commit
    /// regardless of size, so a fetcher that claims batches and dispatches jobs
    /// to local workers contends far less on a busy queue than one
    /// [`Self::claim`] call per job.
    /// [`run_worker_concurrent`](crate::run_worker_concurrent) is that pattern
    /// built in: it claims batches sized to its free capacity. Durability, the
    /// form of the records, serialisation and cursor semantics are those of
    /// [`Self::claim`].
    ///
    /// A call that is dropped after the committer takes its transaction spends
    /// the attempt of each job in the batch, as a dropped [`Self::claim`] does.
    /// [`Self::claim_with_wait`] bounds the wait for a job without dropping a
    /// claim.
    #[instrument(skip(self), fields(queue, max_jobs))]
    pub async fn claim_batch(
        &self,
        queue: &str,
        max_jobs: usize,
        lease_duration: Duration,
    ) -> Result<Vec<Claim>> {
        let queue = QueueName::new(queue)?;
        if max_jobs == 0 {
            return Ok(Vec::new());
        }
        self.core
            .claim_batch(&queue, max_jobs, lease_duration)
            .await
    }

    /// Claim one pending or scheduled job by ID with an explicit lease
    /// duration.
    ///
    /// This is the targeted counterpart of [`Self::claim`]: the same transition
    /// (to claimed), applied to a single job by ID at the caller's initiative
    /// and without the scan, for a producer that performs the job it created or
    /// an operator that runs one job now. A scheduled job is claimed before its
    /// `run_at`. The claim consumes an attempt, releases the job's dedup key
    /// and registers its lease exactly as a scan claim does, so the reaper
    /// requeues it when the lease expires and the next open requeues it after a
    /// crash. The call returns once the claim is durable, with the record in
    /// its stored form, as [`Self::claim`] does. An outcome without a claim
    /// returns once the state that the call read is durable.
    ///
    /// Exactly one caller wins the transition: a concurrent scan claim,
    /// scheduler promotion, [`Self::cancel`] and this call conflict on the
    /// record, and the loser observes [`ClaimOutcome::NotClaimable`] or
    /// [`ClaimOutcome::NotFound`].
    #[instrument(skip(self), fields(job_id = %id))]
    pub async fn claim_by_id(&self, id: &str, lease_duration: Duration) -> Result<ClaimOutcome> {
        self.core.claim_by_id(id, lease_duration).await
    }

    /// Acknowledge successful completion.
    ///
    /// By default the job is deleted outright. The success counter in
    /// [`QueueStats::done`](crate::QueueStats::done) is still incremented.
    ///
    /// Set [`QueueConfig::keep_done_jobs`] (per-queue, or on
    /// [`OpenOptions::default_queue_config`] for an instance-wide default) to
    /// retain completed jobs for a bounded duration.
    pub async fn ack(&self, claim: &Claim) -> Result<()> {
        self.ack_with(claim, SettlementEffects::default())
            .await
            .map(|_| ())
    }

    /// Acknowledge successful completion and apply `effects` in the same
    /// transaction.
    ///
    /// Either the acknowledgement and every effect land together or nothing
    /// does. In particular, if the job's claim is no longer present (its lease
    /// expired and the reaper requeued it), the call fails with
    /// [`Error::ClaimLost`] and no effect is applied, so a follow-up job exists
    /// only if this settlement won.
    ///
    /// Each enqueue in [`SettlementEffects::enqueues`] behaves exactly like
    /// [`Self::enqueue_with`]: a `dedup_key` hit downgrades that request to
    /// [`EnqueueResult::AlreadyEnqueued`] without affecting the ack or the
    /// other effects, and a future `run_at` lands the job in the scheduled key
    /// space. The returned results align index-wise with `effects.enqueues`. KV
    /// writes and deletes behave like [`Self::kv_put`] and [`Self::kv_delete`].
    #[instrument(skip(self, claim, effects), fields(queue = %claim.queue, job_id = %claim.id))]
    pub async fn ack_with(
        &self,
        claim: &Claim,
        effects: SettlementEffects,
    ) -> Result<Vec<EnqueueResult>> {
        let timer = crate::obs::start();
        let keep = self.queue_config(&claim.queue).keep_done_jobs.is_some();
        let key = claim.key();
        let prepared = self.core.prepare_effects(effects)?;
        let ended = self
            .core
            .settle_claim(&key, prepared, |_, _| ClaimEnd::Done { keep })
            .await?;
        crate::obs::completed(&ended.queue, timer);
        debug!(queue = %ended.queue, job_id = %ended.id, "job acked");
        Ok(ended.results.unwrap_or_default())
    }

    /// Report failure. Re-queues if attempts < max_attempts, otherwise
    /// dead-letters.
    ///
    /// The requeue applies the queue's `retry_backoff_base` and
    /// `retry_backoff_max`: when the backoff is non-zero, the job waits in the
    /// scheduled key space and the background scheduler promotes it once the
    /// delay elapses. With zero backoff the job goes straight back to pending.
    pub async fn nack(&self, claim: &Claim, error: &str) -> Result<()> {
        self.nack_with(claim, error, SettlementEffects::default())
            .await
            .map(|_| ())
    }

    /// Report failure and apply `effects` in the same transaction when the
    /// failure dead-letters the job.
    ///
    /// Behaves like [`Self::nack`]. While attempts remain the job is re-queued,
    /// the effects are discarded and the call returns [`NackOutcome::Retried`].
    /// A later settlement passes its own effects. Once attempts are exhausted
    /// the job is dead-lettered and the effects are applied atomically with
    /// that transition, exactly as in [`Self::ack_with`], and the call returns
    /// [`NackOutcome::DeadLettered`].
    #[instrument(skip(self, claim, effects), fields(queue = %claim.queue, job_id = %claim.id))]
    pub async fn nack_with(
        &self,
        claim: &Claim,
        error: &str,
        effects: SettlementEffects,
    ) -> Result<NackOutcome> {
        let key = claim.key();
        let prepared = self.core.prepare_effects(effects)?;
        let end_for = |stored: &JobRecord, now| {
            if stored.is_last_attempt() {
                return ClaimEnd::Dead { error };
            }
            let cfg = self.core.configs.get(&stored.queue);
            let backoff = backoff_delay(
                stored.attempts,
                cfg.retry_backoff_base,
                cfg.retry_backoff_max,
            );
            ClaimEnd::Retry {
                run_at: (!backoff.is_zero()).then(|| clock::after(now, backoff)),
                outcome: AttemptOutcome::Retried,
                error: Some(error),
            }
        };
        let ended = self.core.settle_claim(&key, prepared, end_for).await?;
        match ended.results {
            Some(results) => {
                crate::obs::dead_lettered(&ended.queue);
                Ok(NackOutcome::DeadLettered(results))
            }
            None => {
                crate::obs::nacked(&ended.queue);
                Ok(NackOutcome::Retried)
            }
        }
    }

    /// Dead-letter a claimed job immediately, regardless of its `attempts`. Use
    /// this when the failure is *known* to be permanent and a retry cannot
    /// succeed.
    ///
    /// Unlike [`Self::nack`], this does not increment `attempts` or schedule a
    /// backoff: the job goes straight to the dead-letter set.
    /// [`worker::run_worker`](crate::worker::run_worker) and
    /// [`worker::run_worker_concurrent`](crate::worker::run_worker_concurrent)
    /// dead-letter through [`Self::dead_letter_with`] when a worker returns
    /// [`worker::PermanentFailure`](crate::worker::PermanentFailure).
    pub async fn dead_letter(&self, claim: &Claim, reason: &str) -> Result<()> {
        self.dead_letter_with(claim, reason, SettlementEffects::default())
            .await
            .map(|_| ())
    }

    /// Dead-letter a claimed job and apply `effects` in the same transaction.
    ///
    /// Behaves like [`Self::dead_letter`]. The effects behave exactly as in
    /// [`Self::ack_with`], and the returned results align index-wise with the
    /// effects' enqueues.
    #[instrument(skip(self, claim, effects), fields(queue = %claim.queue, job_id = %claim.id))]
    pub async fn dead_letter_with(
        &self,
        claim: &Claim,
        reason: &str,
        effects: SettlementEffects,
    ) -> Result<Vec<EnqueueResult>> {
        let key = claim.key();
        let prepared = self.core.prepare_effects(effects)?;
        let error = reason;
        let ended = self
            .core
            .settle_claim(&key, prepared, |_, _| ClaimEnd::Dead { error })
            .await?;
        crate::obs::dead_lettered(&ended.queue);
        Ok(ended.results.unwrap_or_default())
    }

    /// Move the dead-letter job `id` back to the pending queue for a fresh
    /// attempt.
    ///
    /// Resets `attempts` to 0 and clears `last_error`, so the job is delivered
    /// up to its `max_attempts` again. The stored record is read inside the
    /// transaction, and the commit is durable before the call returns. A job
    /// without a record, removed by the retention sweep or by a concurrent
    /// revival, is [`Error::JobNotFound`], and a job in any state other than
    /// `Dead` is [`Error::InvalidState`].
    #[instrument(skip(self), fields(job_id = %id))]
    pub async fn requeue_dead_job(&self, id: &str) -> Result<()> {
        self.core.requeue_dead_job(id).await
    }

    /// The current lease expiry of the claim of `job`, as epoch milliseconds.
    /// `job` is the record of a claimed job: a [`Claim`] dereferences to it,
    /// and [`QueueView::list_jobs`](crate::QueueView::list_jobs) returns it.
    ///
    /// The lease is process state, so this is a synchronous read of the
    /// in-memory lease registry and reflects any renewal. Returns `None` for a
    /// record in any state other than `Claimed`, and for a claim without a live
    /// lease in this process. A claim does not have a lease before its commit
    /// is durable, while its claim call is waiting for the flush.
    pub fn lease_expiry(&self, job: &JobRecord) -> Option<u64> {
        job.claim_id?;
        self.core.lease_registry.expiry(&ClaimKey::of(job))
    }

    /// Wait until the given job reaches a terminal state.
    ///
    /// Wake-up is notification-based: every terminal transition in the queue
    /// (`ack`, `nack` past `max_attempts`, `dead_letter`, `cancel`-Removed,
    /// reaper dead-letter) delivers its outcome to the tasks waiting on that
    /// job, once the transition is durable. There is no per-job polling.
    /// Transient transitions (a `nack` that re-queues for retry, the reaper
    /// re-queuing an expired lease, the scheduler promoting a scheduled job) do
    /// **not** wake the wait: they are not terminal.
    ///
    /// See [`WaitOutcome`] for the transition each variant reports and whether
    /// it contains a record. [`Self::wait_for_completion_timeout`] bounds the
    /// wait.
    ///
    /// # Multiple waiters per job
    ///
    /// Several tasks can wait on the same job ID concurrently, and each
    /// receives the same outcome when the terminal transition fires.
    ///
    /// # Already-terminal jobs
    ///
    /// If the job is already terminal (`Done` with `keep_done_jobs`, or `Dead`)
    /// at call time, this returns with the kept record once the read of the
    /// record is durable. A subscription before the enqueue is unnecessary,
    /// because the pre-check covers it.
    ///
    /// # Across-process semantics
    ///
    /// The completion signal is in-process. A wait in process A on a job worked
    /// in process B is not supported, because taquba is single-process by
    /// design.
    pub async fn wait_for_completion(&self, id: &str) -> Result<WaitOutcome> {
        loop {
            // Registered before the read: a terminal transition that is staged
            // after the read reaches the registration, and the registry shows
            // the mark of one that was staged before it.
            let mut registration = self.core.completion_waiters.register(id);
            let txn = self.core.db.begin(IsolationLevel::Snapshot)?;
            let read = get_indexed_job(&txn, id).await?.map(|(_, _, job)| job);
            let read_seq = txn.seqnum();
            txn.rollback();
            let waiters = &self.core.completion_waiters;
            match waiters.resolve(&mut registration, read) {
                Resolved::Settled(outcome) => return Ok(outcome),
                Resolved::Read(outcome) => {
                    self.core.wait_durable(read_seq).await?;
                    return Ok(outcome);
                }
                Resolved::Recheck => {}
                Resolved::Wait => match delivered(registration.receiver().await) {
                    Wake::Outcome(outcome) => return Ok(outcome),
                    Wake::Recheck => {}
                },
            }
        }
    }

    /// [`Self::wait_for_completion`] bounded by `timeout`: `None` when the
    /// timeout elapses before the job reaches a terminal state. The bound
    /// includes the reads of the record.
    pub async fn wait_for_completion_timeout(
        &self,
        id: &str,
        timeout: Duration,
    ) -> Result<Option<WaitOutcome>> {
        match tokio::time::timeout(timeout, self.wait_for_completion(id)).await {
            Ok(outcome) => outcome.map(Some),
            Err(_) => Ok(None),
        }
    }

    /// Cancel a job, handling every lifecycle state.
    ///
    /// - **`Pending` or `Scheduled`**: removes the job, its attempt history and
    ///   its dedup key in one transaction. Returns [`CancelOutcome::Removed`].
    /// - **`Claimed` (a worker is processing it)**: persists a
    ///   `cancel_requested` flag on the job record and fires the in-process
    ///   [`tokio_util::sync::CancellationToken`] exposed on
    ///   [`Claim::cancel_token`] and
    ///   [`LeaseHandle::cancel_token`](crate::LeaseHandle::cancel_token).
    ///   Returns [`CancelOutcome::Requested`].
    /// - **`Done` / `Dead` / unknown**: returns [`CancelOutcome::NotFound`].
    ///
    /// Cancellation does not abort a running worker. A worker that uses
    /// `select!` on the token stops at a point where its own state is
    /// consistent. A worker that ignores the token runs to completion. A
    /// renewal of a cancelled claim fails with [`Error::CancelRequested`], so
    /// the worker keeps the claim at most until its lease expires. The flag is
    /// stored, so every later claim of the job starts with its token already
    /// fired until [`Self::requeue_dead_job`] clears the flag.
    pub async fn cancel(&self, id: &str) -> Result<CancelOutcome> {
        self.cancel_with(id, SettlementEffects::default())
            .await
            .map(|(outcome, _)| outcome)
    }

    /// Cancel a job and apply `effects` in the same transaction as its removal.
    ///
    /// Behaves like [`Self::cancel`]. On [`CancelOutcome::Removed`] the effects
    /// are applied atomically with the removal, exactly as in
    /// [`Self::ack_with`], and the returned results align index-wise with the
    /// effects' enqueues. On every other outcome the effects are discarded and
    /// the results are empty. A claimed job's terminal settlement passes its
    /// own effects.
    pub async fn cancel_with(
        &self,
        id: &str,
        effects: SettlementEffects,
    ) -> Result<(CancelOutcome, Vec<EnqueueResult>)> {
        let prepared = self.core.prepare_effects(effects)?;
        self.core.cancel(id, prepared).await
    }

    /// Move a `Scheduled` job to pending immediately, before its `run_at`.
    ///
    /// This is the targeted counterpart of the scheduler's due-job promotion:
    /// the same transition (scheduled to pending), applied to one job by ID
    /// when the caller asks, without waiting for `run_at`. On
    /// [`WakeOutcome::Woken`] the job is claimable immediately and any worker
    /// waiting on the queue is notified. The wake leaves the rest of the record
    /// unchanged, so a job waiting for a signal ends its wait as at its
    /// `run_at`, with [`JobRecord::signal`] `None`.
    ///
    /// Exactly one caller wins the transition: a concurrent scheduler
    /// promotion, `wake_scheduled` call, or [`Self::cancel`] and this call
    /// conflict on the scheduled record, and the loser observes
    /// [`WakeOutcome::NotScheduled`] or [`WakeOutcome::NotFound`]. The commit
    /// is durable before the call returns.
    pub async fn wake_scheduled(&self, id: &str) -> Result<WakeOutcome> {
        self.core.wake_scheduled(id).await
    }

    /// Deliver a signal to the job `job_id`.
    ///
    /// A scheduled job enqueued with [`EnqueueOptions::signal_wait`] moves to
    /// pending before its `run_at`, as [`Self::wake_scheduled`] moves it, with
    /// `payload` on [`JobRecord::signal`], and the call returns
    /// [`SignalOutcome::Delivered`]. For any other job, including one whose
    /// wait ended, the call returns [`SignalOutcome::NotWaiting`] without a
    /// change. A signal is never held for a later wait, so the work that leads
    /// to a signal starts after the wait commits.
    ///
    /// A signal and a concurrent promotion or cancellation of the job conflict
    /// on its record, and one of the two observes the other's commit. The
    /// commit is durable before the call returns.
    pub async fn signal(&self, job_id: &str, payload: Vec<u8>) -> Result<SignalOutcome> {
        self.core.signal(job_id, payload).await
    }

    /// Enqueue multiple jobs atomically in a single transaction.
    ///
    /// All jobs use the queue's configured `max_attempts` and
    /// `default_priority`. Returns the IDs in the same order as `payloads`. The
    /// enqueues are committed as the effects of [`Self::commit_effects`].
    pub async fn enqueue_batch(&self, queue: &str, payloads: Vec<Vec<u8>>) -> Result<Vec<String>> {
        if payloads.is_empty() {
            return Ok(Vec::new());
        }
        let timer = crate::obs::start();
        let enqueues = payloads
            .into_iter()
            .map(|payload| EnqueueRequest {
                queue: queue.to_string(),
                payload,
                options: EnqueueOptions::default(),
            })
            .collect();
        let results = self
            .commit_effects(SettlementEffects::default().enqueues(enqueues))
            .await?;
        crate::obs::enqueue_committed(queue, timer);
        debug!(queue = queue, count = results.len(), "batch enqueued");
        // A batch job does not have a dedup key, so every result is `New`.
        Ok(results
            .into_iter()
            .map(|result| match result {
                EnqueueResult::New(id) | EnqueueResult::AlreadyEnqueued(id) => id,
            })
            .collect())
    }

    /// Trigger an immediate reap sweep (primarily useful in tests and tooling).
    pub async fn reap_now(&self) -> Result<()> {
        self.core.reap_expired().await
    }

    /// Trigger an immediate scheduled-job promotion sweep (primarily useful in
    /// tests).
    pub async fn promote_scheduled_now(&self) -> Result<()> {
        self.core.promote_due_jobs().await
    }

    /// Run one pass over the inbox now, as the inbox task runs it on its
    /// interval. A queue opened without [`OpenOptions::inbox`] returns without
    /// a request.
    pub async fn apply_inbox_now(&self) -> Result<()> {
        self.core.inbox_pass().await
    }

    /// Whether the inbox accepts the entries of `queue`, which
    /// [`InboxOptions::queues`](crate::InboxOptions::queues) lists. It is
    /// `false` for every queue of a queue opened without
    /// [`OpenOptions::inbox`].
    pub fn inbox_accepts(&self, queue: &str) -> bool {
        self.core
            .inbox
            .as_ref()
            .is_some_and(|inbox| inbox.accepts(queue))
    }

    /// The [`InboxOptions::record_retention`](crate::InboxOptions::record_retention)
    /// of the inbox, or `None` for a queue opened without
    /// [`OpenOptions::inbox`].
    pub fn inbox_record_retention(&self) -> Option<Duration> {
        self.core.inbox.as_ref().map(|inbox| inbox.retention)
    }

    /// Shut down the background tasks, end the committer, which drops each
    /// transaction that is waiting for it, apply the durable effects of each
    /// commit, persist each queue's claim-scan state, then close the underlying
    /// database. The call waits without a bound for the store to reply. A close
    /// that its caller drops ends as a drop of the queue does.
    ///
    /// The persisted state lets the next open resume claims at the recorded
    /// bound without a scan of the tombstone band left by previously claimed
    /// jobs. It is written best-effort: a failed write is logged, the database
    /// still closes and the next open scans from the front of the prefix. With
    /// [`OpenOptions::liveness_heartbeat`] set, a final beat marked closed is
    /// committed best-effort as well, so readers can distinguish this close
    /// from a writer that stopped committing beats.
    pub async fn close(self) -> Result<()> {
        let Queue {
            core,
            reaper_task,
            scheduler_task,
            inbox_task,
            metrics_sampler,
            heartbeat,
            close_watcher,
            durable_task,
            committer_task,
            abandoned: _abandoned,
        } = self;
        tokio::join!(reaper_task.stop(), scheduler_task.stop(), async {
            if let Some(inbox) = inbox_task {
                inbox.stop().await;
            }
        });
        if let Some(sampler) = metrics_sampler {
            sampler.stop().await;
        }
        // The committer never waits for a flush, so it ends once the store has
        // taken each queued transaction.
        core.committer.close();
        committer_task.join().await;
        // Every commit of the queue precedes this flush, so the durable task
        // applies each entry of its log in its last pass.
        if let Err(e) = core.db.flush().await {
            warn!("the flush after the last commit failed: {e}");
        }
        core.durable.drain();
        durable_task.join().await;
        if let Some(heartbeat) = heartbeat
            && let Some(task) = heartbeat.stop().await
        {
            task.write_closing_beat().await;
        }
        if let Err(e) = crate::claim_cursor::persist_cursor_state(&core).await {
            warn!("persisting the claim-scan state failed: {e}");
        }
        let closed = core.db.close().await;
        close_watcher.stop().await;
        Ok(closed?)
    }
}

#[cfg(test)]
mod tests;
