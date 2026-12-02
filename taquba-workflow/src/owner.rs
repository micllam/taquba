//! Owned work: the runs submitted with [`RunOptions::owner`]. Every step job of
//! an owned run has the header [`HEADER_OWNER`], and the submission writes an
//! index entry of the run under the owner's submission id and the queue of the
//! run's runtime. The owner's queues are one key, which each submission to a
//! new queue rewrites under a compare.
//!
//! An owned submission is fenced on the claim of the owner's step, so a step
//! whose claim has ended cannot submit. When the step returns, the runtime
//! seals its owner after the submissions in flight have committed. The
//! termination of the owner follows the seal or the end of the claim, so it
//! reads every queue with owned runs and enqueues a cancel job with
//! [`HEADER_OWNED`] on each. The runtime of the queue cancels the owned runs of
//! its index entries, and the termination of each owned run deletes its entry.
//!
//! [`RunOptions::owner`]: crate::RunOptions::owner

use std::fmt;
use std::sync::Arc;

use futures_util::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use taquba::{
    ClaimFence, EnqueueOptions, EnqueueRequest, JobRecord, KvCompare, KvOrder, Queue, QueueName,
    SettlementEffects, WorkerError,
};
use tokio::sync::{OwnedRwLockReadGuard, RwLock};
use tracing::warn;

use crate::durable::{self, Submission};
use crate::error::{Error, Result, worker_error};
use crate::keys::{Namespace, RunId, Section};
use crate::runtime::RuntimeCore;
use crate::terminal::CancelOrigin;

/// Header key identifying the owner of a run and its submission id, set on
/// every step job of an owned run.
pub(crate) const HEADER_OWNER: &str = "workflow.owner";
/// Header key marking the job that cancels the owned runs of an owner's
/// submission in the runtime of the job's queue.
pub(crate) const HEADER_OWNED: &str = "workflow.owned";

/// The reason of the cancel of an owned run whose owner terminated.
pub(crate) const OWNER_TERMINATED: &str = "the owner run terminated";

/// The cancels of owned runs that a cancel job keeps in flight.
const CANCEL_CONCURRENCY: usize = 100;

/// The index entries of owned runs read per page.
const OWNED_PAGE_SIZE: usize = 256;

/// The id of one submission of a run id: the job id of its step 0, a ULID, as
/// its 16 bytes. A run id identifies a new run after the records of the earlier
/// one are removed, and the submission id tells the two apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) struct SubmissionId([u8; 16]);

impl SubmissionId {
    /// The submission id of the run whose step 0 is the job `job_id`, an id
    /// from [`Queue::next_job_id`].
    pub(crate) fn of_job(job_id: &str) -> Self {
        let id = ulid::Ulid::from_string(job_id).expect("`Queue::next_job_id` returns a ULID");
        Self(id.to_bytes())
    }

    /// The submission id of [`crate::Delivery::detached`].
    pub(crate) fn detached() -> Self {
        Self([0; 16])
    }

    pub(crate) fn parse(text: &str) -> Option<Self> {
        ulid::Ulid::from_string(text)
            .ok()
            .map(|id| Self(id.to_bytes()))
    }
}

impl fmt::Display for SubmissionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ulid::Ulid::from_bytes(self.0))
    }
}

/// An owner run as the indexes and the headers store it: the step queue of its
/// runtime, its run id and its submission id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct OwnerRef {
    pub(crate) queue: QueueName,
    pub(crate) run_id: RunId,
    pub(crate) submission_id: SubmissionId,
}

impl OwnerRef {
    /// The value of [`HEADER_OWNER`] and [`HEADER_OWNED`]:
    /// `{queue}:{run_id}:{ulid}`. A queue name and a run id do not contain `:`.
    pub(crate) fn header_value(&self) -> String {
        format!("{}:{}:{}", self.queue, self.run_id, self.submission_id)
    }

    /// The owner of a header value from [`Self::header_value`].
    pub(crate) fn from_header(value: &str) -> Result<Self> {
        let invalid = || Error::InvalidStepHeader {
            header: HEADER_OWNER,
            value: value.to_string(),
        };
        let mut parts = value.split(':');
        let (Some(queue), Some(run_id), Some(submission_id), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(invalid());
        };
        Ok(Self {
            queue: QueueName::new(queue).map_err(|_| invalid())?,
            run_id: RunId::new(run_id)?,
            submission_id: SubmissionId::parse(submission_id).ok_or_else(invalid)?,
        })
    }

    /// The namespace of the owner's runtime.
    pub(crate) fn namespace(&self) -> Namespace {
        Namespace::new(self.queue.clone())
    }

    /// The dedup key of the cancel job of this owner on a queue.
    fn cancel_dedup_key(&self) -> String {
        format!("owned:{}", self.header_value())
    }
}

/// The run of a step as the owner of the runs submitted with it in
/// [`RunOptions::owner`](crate::RunOptions::owner) and of the groups of
/// [`WorkflowRuntime::owned_group`](crate::WorkflowRuntime::owned_group), from
/// [`Delivery::owner`](crate::Delivery::owner). The owner's termination cancels
/// its owned runs. An owner is valid while its step runs: a submission with it
/// fails with [`Error::OwnerStepEnded`] once the step has returned or its claim
/// has ended, and with [`Error::OwnerOfAnotherQueue`] on a runtime over another
/// [`Queue`].
#[derive(Clone)]
pub struct Owner {
    pub(crate) run: OwnerRef,
    /// The queue of the owner's runtime, absent for a detached delivery.
    pub(crate) queue: Option<Arc<Queue>>,
    /// The step that submits with the owner, absent for a detached delivery.
    pub(crate) step: Option<OwnerStep>,
}

impl Owner {
    /// The run id of the owner.
    pub fn run_id(&self) -> &RunId {
        &self.run.run_id
    }
}

impl fmt::Debug for Owner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Owner")
            .field("run_id", &self.run.run_id)
            .field("submission_id", &self.run.submission_id)
            .finish_non_exhaustive()
    }
}

/// The step of an [`Owner`]: the fence of its claim and its seal, which the
/// runtime closes when the step returns.
#[derive(Clone)]
pub(crate) struct OwnerStep {
    fence: ClaimFence,
    sealed: Arc<RwLock<bool>>,
}

impl OwnerStep {
    pub(crate) fn new(fence: ClaimFence) -> Self {
        Self {
            fence,
            sealed: Arc::new(RwLock::new(false)),
        }
    }

    /// Seal the step once the submissions in flight have committed.
    pub(crate) async fn seal(&self) {
        *self.sealed.write().await = true;
    }
}

impl Submission {
    /// The run `run_id` of this submission as an owner, on the runtime with the
    /// step queue `queue`.
    pub(crate) fn owner(&self, queue: &QueueName, run_id: &RunId) -> OwnerRef {
        OwnerRef {
            queue: queue.clone(),
            run_id: run_id.clone(),
            submission_id: self.submission_id,
        }
    }
}

/// The queues with owned runs of an owner's submission, and the compare of
/// their key as read.
pub(crate) struct OwnedQueues {
    pub(crate) owner: OwnerRef,
    queues: Vec<String>,
    compare: KvCompare,
}

impl RuntimeCore {
    /// The queues with owned runs of `owner`, and the stored value of their
    /// key.
    async fn read_owned_queues(&self, owner: &OwnerRef) -> Result<(Vec<String>, KvCompare)> {
        let key = owner.namespace().owner_queues(owner);
        Ok(match self.queue.view().kv_get(&key).await? {
            Some(stored) => (durable::decode(&stored)?, KvCompare::value(key, stored)),
            None => (Vec::new(), KvCompare::absent(key)),
        })
    }

    /// The queues with owned runs of `owner`.
    pub(crate) async fn owned_queues(&self, owner: OwnerRef) -> Result<OwnedQueues> {
        let (queues, compare) = self.read_owned_queues(&owner).await?;
        Ok(OwnedQueues {
            owner,
            queues,
            compare,
        })
    }

    /// Add the effects of the termination of an owner to `effects`: a cancel
    /// job on each queue of `owned`, under a compare of the key of the queues,
    /// so a termination fails its commit after a submission to a new queue.
    pub(crate) fn owner_termination_effects(
        &self,
        effects: SettlementEffects,
        owned: &OwnedQueues,
    ) -> SettlementEffects {
        let header = owned.owner.header_value();
        let effects = effects.kv_compare(owned.compare.clone());
        owned.queues.iter().fold(effects, |effects, queue| {
            effects.enqueue(EnqueueRequest {
                queue: queue.clone(),
                payload: Vec::new(),
                options: EnqueueOptions::default()
                    .headers([(HEADER_OWNED.to_string(), header.clone())].into())
                    .dedup_key(Some(owned.owner.cancel_dedup_key())),
            })
        })
    }

    /// Run `commit` while `guard` of [`Self::open_owned_submission`] is held,
    /// until the commit resolves. The committer of the queue commits a request
    /// that it has taken also after its caller is dropped, so a guarded commit
    /// runs in a task of its own, which keeps the guard after a drop of the
    /// caller. The seal of the owner's step then waits for the commit.
    pub(crate) async fn commit_owned<T: Send + 'static>(
        guard: Option<OwnedRwLockReadGuard<bool>>,
        commit: impl Future<Output = T> + Send + 'static,
    ) -> T {
        match guard {
            Some(guard) => tokio::spawn(async move {
                let committed = commit.await;
                drop(guard);
                committed
            })
            .await
            .expect("the commit of an owned submission does not panic"),
            None => commit.await,
        }
    }

    /// Open a submission with `owner`: a guard that the seal of the owner's
    /// step waits for, kept until the submission has committed. Fails with
    /// [`Error::OwnerOfAnotherQueue`] for an owner of another queue and with
    /// [`Error::OwnerStepEnded`] for an owner without a running step.
    pub(crate) async fn open_owned_submission(
        &self,
        owner: &Owner,
    ) -> Result<OwnedRwLockReadGuard<bool>> {
        if !owner
            .queue
            .as_ref()
            .is_some_and(|queue| Arc::ptr_eq(queue, &self.queue))
        {
            return Err(Error::OwnerOfAnotherQueue(owner.run.run_id.clone()));
        }
        let ended = || Error::OwnerStepEnded(owner.run.run_id.clone());
        let step = owner.step.as_ref().ok_or_else(ended)?;
        let sealed = step.sealed.clone().read_owned().await;
        if *sealed {
            return Err(ended());
        }
        Ok(sealed)
    }

    /// Add the effects of the submission of the run `run_id` owned by `owner`
    /// to `effects`: the effects of [`Self::owned_work_effects`] and the index
    /// entry of the run. A submission must open with
    /// [`Self::open_owned_submission`] first.
    pub(crate) async fn owned_submission_effects(
        &self,
        effects: SettlementEffects,
        owner: &Owner,
        run_id: &RunId,
    ) -> Result<SettlementEffects> {
        let effects = effects.kv_put(self.namespace.owned_run(&owner.run, run_id), Vec::new());
        self.owned_work_effects(effects, owner).await
    }

    /// Add the effects of owned work of `owner` on this runtime's queue to
    /// `effects`: the fence of the owner's step and, for the first owned work
    /// on the queue, the rewritten key of the owner's queues under a compare.
    pub(crate) async fn owned_work_effects(
        &self,
        effects: SettlementEffects,
        owner: &Owner,
    ) -> Result<SettlementEffects> {
        let step = owner
            .step
            .as_ref()
            .ok_or_else(|| Error::OwnerStepEnded(owner.run.run_id.clone()))?;
        let mut effects = effects.claim_fence(step.fence.clone());
        let (mut queues, compare) = self.read_owned_queues(&owner.run).await?;
        let queue = self.namespace.queue().as_str();
        if !queues.iter().any(|owned| owned == queue) {
            let key = compare.key.clone();
            queues.push(queue.to_string());
            effects = effects
                .kv_compare(compare)
                .kv_put(key, durable::encode(&queues));
        }
        Ok(effects)
    }

    /// Process a cancel job with [`HEADER_OWNED`]: cancel each run of the index
    /// entries of the owner on this runtime's queue. A failed cancel leaves the
    /// others to run, and the job returns the first error after the scan, so a
    /// retry cancels the rest.
    pub(crate) async fn cancel_owned(
        &self,
        job: &JobRecord,
        header: &str,
    ) -> std::result::Result<SettlementEffects, WorkerError> {
        let owner = OwnerRef::from_header(header).map_err(worker_error)?;
        let run_ids: Vec<RunId> = self
            .queue
            .view()
            .kv_entries(
                self.namespace.prefix(Section::Owned),
                self.namespace.owned_runs(&owner),
                KvOrder::Ascending,
                OWNED_PAGE_SIZE,
            )
            .map_ok(|(key, _)| key)
            .try_collect::<Vec<_>>()
            .await
            .map_err(|err| worker_error(Error::from(err)))?
            .iter()
            .filter_map(|key| {
                let run_id = key.rsplit(|b| *b == b'/').next()?;
                RunId::new(String::from_utf8_lossy(run_id).into_owned()).ok()
            })
            .collect();
        let mut first_error = None;
        let mut cancels = stream::iter(run_ids)
            .map(|run_id| async move {
                let result = self
                    .cancel_run_with(
                        &run_id,
                        Some(OWNER_TERMINATED.to_string()),
                        CancelOrigin::Owner,
                    )
                    .await;
                (run_id, result)
            })
            .buffer_unordered(CANCEL_CONCURRENCY);
        while let Some((run_id, result)) = cancels.next().await {
            if let Err(err) = result {
                warn!(job_id = %job.id, run_id = %run_id, "cancel of an owned run failed: {err}");
                first_error.get_or_insert(err);
            }
        }
        match first_error {
            Some(err) => Err(worker_error(err)),
            None => Ok(SettlementEffects::default()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::{Duration, UNIX_EPOCH};

    use taquba::object_store::ObjectStore;

    use super::*;
    use crate::group::{GroupMember, MemberResult};
    use crate::runner::{Delivery, Step, StepError, StepOutcome, StepRunner};
    use crate::runtime::{RunOptions, RunSpec, WorkflowRuntime};
    use crate::terminal::TerminalStatus;
    use crate::test_util::{open_queue_at, qn, rid};
    use crate::view::RunState;

    /// The index entries of the runs of the `members` runtime owned by `owner`.
    async fn owned_entries(queue: &Queue, owner: &Owner) -> Vec<(Vec<u8>, bytes::Bytes)> {
        let members = Namespace::new(qn("members"));
        queue
            .view()
            .kv_entries(
                members.prefix(Section::Owned),
                members.owned_runs(&owner.run),
                KvOrder::Ascending,
                OWNED_PAGE_SIZE,
            )
            .try_collect()
            .await
            .unwrap()
    }

    /// Continues each step to a step that waits an hour for a signal.
    struct Waits;

    impl StepRunner for Waits {
        async fn run_step(&self, _: &Step) -> std::result::Result<StepOutcome, StepError> {
            Ok(StepOutcome::continue_on_signal(
                Vec::new(),
                Duration::from_secs(3_600),
            ))
        }
    }

    /// The owned work of a step of [`Owning`].
    #[derive(Clone, Copy)]
    enum Work {
        /// The run `owned`.
        Run,
        /// The run `owned`, whose step 0 is claimable from its submission.
        RunNow,
        /// The group `g` with the members `a` and `b`.
        Group,
    }

    /// How step 0 of [`Owning`] ends.
    #[derive(Clone, Copy)]
    enum End {
        Succeed,
        /// Waits for the group `g`.
        WaitForGroup,
        /// Continues after an hour.
        Wait,
    }

    /// Submits `work` on `members` with the owner of step 0, keeps the owner
    /// and ends step 0 with `end`. Step 1 succeeds.
    struct Owning {
        members: WorkflowRuntime<Waits>,
        work: Work,
        end: End,
        kept: Arc<Mutex<Option<Owner>>>,
    }

    impl StepRunner for Owning {
        async fn run_step(&self, step: &Step) -> std::result::Result<StepOutcome, StepError> {
            if step.step_number > 0 {
                return Ok(StepOutcome::Succeed { result: Vec::new() });
            }
            *self.kept.lock().unwrap() = Some(step.owner.clone());
            let options = match self.work {
                Work::RunNow => RunOptions {
                    run_at: None,
                    ..owned(&step.owner)
                },
                Work::Run | Work::Group => owned(&step.owner),
            };
            match self.work {
                Work::Run | Work::RunNow => {
                    self.members
                        .submit(RunSpec {
                            run_id: rid("owned"),
                            options,
                            ..RunSpec::default()
                        })
                        .await?;
                }
                Work::Group => {
                    self.members
                        .owned_group(&step.owner, "g")
                        .submit(
                            vec![member("a"), member("b")],
                            &RunOptions {
                                owner: None,
                                ..options
                            },
                        )
                        .await?;
                }
            }
            let hour = Duration::from_secs(3_600);
            Ok(match self.end {
                End::Succeed => StepOutcome::Succeed { result: Vec::new() },
                End::WaitForGroup => StepOutcome::continue_on_group(
                    Vec::new(),
                    self.members.owned_group(&step.owner, "g").reference(),
                    hour,
                ),
                End::Wait => StepOutcome::continue_after(Vec::new(), hour),
            })
        }
    }

    fn members_runtime(queue: &Arc<Queue>, store: &Arc<dyn ObjectStore>) -> WorkflowRuntime<Waits> {
        WorkflowRuntime::builder(queue.clone(), store.clone(), Waits)
            .queue_name(qn("members"))
            .poll_interval(Duration::from_millis(10))
            .build()
            .unwrap()
    }

    /// The runtime of the owners on `queue`, whose runs submit `work` on
    /// `members`, and the owner that the step kept.
    fn owners_runtime(
        queue: &Arc<Queue>,
        store: &Arc<dyn ObjectStore>,
        members: &WorkflowRuntime<Waits>,
        work: Work,
        end: End,
    ) -> (WorkflowRuntime<Owning>, Arc<Mutex<Option<Owner>>>) {
        let kept = Arc::new(Mutex::new(None));
        let runner = Owning {
            members: members.clone(),
            work,
            end,
            kept: kept.clone(),
        };
        let owners = WorkflowRuntime::builder(queue.clone(), store.clone(), runner)
            .queue_name(qn("owners"))
            .poll_interval(Duration::from_millis(10))
            .memo_retention(Duration::from_secs(60))
            .build()
            .unwrap();
        (owners, kept)
    }

    /// Submit an owner and run its step 0, which ends with a wait.
    async fn run_owner_step(owners: &WorkflowRuntime<Owning>) -> RunId {
        let owner_id = owners.submit(RunSpec::default()).await.unwrap().run_id;
        let worker = owners.spawn(std::future::pending::<()>());
        tokio::time::timeout(Duration::from_secs(10), async {
            while owners.status(&owner_id).await.unwrap().unwrap().step.number == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("step 0 settled in time");
        worker.shutdown().await.unwrap();
        owner_id
    }

    /// The options of a run owned by `owner`, whose step 0 waits for an hour,
    /// so that only a cancel ends it.
    fn owned(owner: &Owner) -> RunOptions {
        RunOptions {
            owner: Some(owner.clone()),
            run_at: Some(UNIX_EPOCH + Duration::from_secs(3_600)),
            ..RunOptions::default()
        }
    }

    fn member(key: &str) -> GroupMember {
        GroupMember {
            key: key.to_string(),
            input: Vec::new(),
            max_attempts: None,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancel_of_an_owner_cancels_its_owned_group_on_another_queue() {
        let (queue, store, _clock) = open_queue_at(10_000).await;
        let members = members_runtime(&queue, &store);
        let (owners, kept) =
            owners_runtime(&queue, &store, &members, Work::Group, End::WaitForGroup);
        let owner_id = run_owner_step(&owners).await;

        owners.cancel(&owner_id, None).await.unwrap();
        let owner = kept.lock().unwrap().clone().unwrap();
        let group = members.owned_group(&owner, "g");
        let worker = members.spawn(std::future::pending::<()>());
        let results: Vec<MemberResult> = tokio::time::timeout(Duration::from_secs(10), async {
            group.results().await.unwrap().try_collect().await
        })
        .await
        .expect("the members terminated in time")
        .unwrap();
        worker.shutdown().await.unwrap();

        assert_eq!(results.len(), 2);
        for result in &results {
            let termination = &result.outcome.termination;
            assert_eq!(termination.status, TerminalStatus::Cancelled);
            assert_eq!(termination.cancelled_by, Some(CancelOrigin::Owner));
        }
        assert!(
            owned_entries(&queue, &owner).await.is_empty(),
            "each member deleted its index entry"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_owned_run_keeps_its_owner_across_its_steps() {
        let (queue, store, _clock) = open_queue_at(10_000).await;
        let members = members_runtime(&queue, &store);
        let (owners, kept) = owners_runtime(&queue, &store, &members, Work::RunNow, End::Wait);
        let owner_id = run_owner_step(&owners).await;
        let worker = members.spawn(std::future::pending::<()>());
        tokio::time::timeout(Duration::from_secs(10), async {
            while members.status(&rid("owned")).await.unwrap().unwrap().state
                != (RunState::Waiting {
                    timeout_at_ms: 10_000 + 3_600_000,
                })
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the owned run reached its wait at step 1 in time");

        owners.cancel(&owner_id, None).await.unwrap();
        let cancelled = tokio::time::timeout(Duration::from_secs(10), members.wait(&rid("owned")))
            .await
            .expect("the owned run terminated in time")
            .unwrap();
        worker.shutdown().await.unwrap();

        assert_eq!(cancelled.termination.final_step.number, 1);
        assert_eq!(
            cancelled.termination.cancelled_by,
            Some(CancelOrigin::Owner)
        );
        // Step 1 deletes the index entry only with the owner of its header.
        let owner = kept.lock().unwrap().clone().unwrap();
        assert!(owned_entries(&queue, &owner).await.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn an_owner_that_succeeds_cancels_its_owned_run_and_its_sweep_removes_its_queues() {
        let (queue, store, clock) = open_queue_at(10_000).await;
        let members = members_runtime(&queue, &store);
        let (owners, kept) = owners_runtime(&queue, &store, &members, Work::Run, End::Succeed);
        let owner_id = owners.submit(RunSpec::default()).await.unwrap().run_id;

        let worker = owners.spawn(std::future::pending::<()>());
        let ended = tokio::time::timeout(Duration::from_secs(10), owners.wait(&owner_id))
            .await
            .expect("the owner terminated in time")
            .unwrap();
        worker.shutdown().await.unwrap();
        assert_eq!(ended.termination.status, TerminalStatus::Succeeded);

        let worker = members.spawn(std::future::pending::<()>());
        let cancelled = tokio::time::timeout(Duration::from_secs(10), members.wait(&rid("owned")))
            .await
            .expect("the owned run terminated in time")
            .unwrap();
        worker.shutdown().await.unwrap();
        assert_eq!(
            cancelled.termination.cancelled_by,
            Some(CancelOrigin::Owner)
        );

        clock.advance(Duration::from_secs(60));
        assert_eq!(owners.inner.core.sweep_once().await.unwrap(), 1);
        let owner = kept.lock().unwrap().clone().unwrap();
        let queues_key = owner.run.namespace().owner_queues(&owner.run);
        assert!(queue.view().kv_get(&queues_key).await.unwrap().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_submission_requires_the_running_step_of_an_owner_of_its_queue() {
        let (queue, store, _clock) = open_queue_at(10_000).await;
        let (other_queue, other_store, _clock) = open_queue_at(10_000).await;
        let members = members_runtime(&queue, &store);
        let foreign = members_runtime(&other_queue, &other_store);
        let (owners, kept) = owners_runtime(&queue, &store, &members, Work::Group, End::Wait);
        let owner_id = run_owner_step(&owners).await;
        let owner = kept.lock().unwrap().clone().unwrap();
        let spec = |owner: &Owner| RunSpec {
            options: owned(owner),
            ..RunSpec::default()
        };

        // The step has returned, so its owner is sealed.
        let err = members.submit(spec(&owner)).await.unwrap_err();
        assert!(matches!(err, Error::OwnerStepEnded(id) if id == owner_id));
        // A stale attempt whose seal is open fails at the fence of its claim.
        let stale = Owner {
            step: owner
                .step
                .as_ref()
                .map(|step| OwnerStep::new(step.fence.clone())),
            ..owner.clone()
        };
        let err = members.submit(spec(&stale)).await.unwrap_err();
        assert!(matches!(err, Error::OwnerStepEnded(_)));
        // A group takes its owner from the owned handle alone.
        let err = members
            .group(rid("g"))
            .submit(vec![member("a")], &owned(&owner))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::OwnerInGroupOptions(_)));

        let err = foreign.submit(spec(&owner)).await.unwrap_err();
        assert!(matches!(err, Error::OwnerOfAnotherQueue(_)));
        let err = members
            .submit(spec(&Delivery::detached().owner))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::OwnerOfAnotherQueue(_)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_seal_waits_for_the_submissions_in_flight() {
        let (queue, store, _clock) = open_queue_at(10_000).await;
        let members = members_runtime(&queue, &store);
        queue.enqueue("owners", Vec::new()).await.unwrap();
        let claim = queue
            .claim("owners", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        let owner = Owner {
            run: OwnerRef {
                queue: qn("owners"),
                run_id: rid("owner"),
                submission_id: SubmissionId::detached(),
            },
            queue: Some(queue.clone()),
            step: claim.lease().fence().map(OwnerStep::new),
        };
        let core = &members.inner.core;

        let in_flight = core.open_owned_submission(&owner).await.unwrap();
        let step = owner.step.clone().unwrap();
        let sealing = tokio::spawn(async move { step.seal().await });
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!sealing.is_finished(), "the seal waits for the submission");

        drop(in_flight);
        sealing.await.unwrap();
        assert!(matches!(
            core.open_owned_submission(&owner).await,
            Err(Error::OwnerStepEnded(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn a_seal_waits_for_a_guarded_commit_whose_caller_is_dropped() {
        let (queue, store, _clock) = open_queue_at(10_000).await;
        let members = members_runtime(&queue, &store);
        queue.enqueue("owners", Vec::new()).await.unwrap();
        let claim = queue
            .claim("owners", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        let owner = Owner {
            run: OwnerRef {
                queue: qn("owners"),
                run_id: rid("owner"),
                submission_id: SubmissionId::detached(),
            },
            queue: Some(queue.clone()),
            step: claim.lease().fence().map(OwnerStep::new),
        };
        let guard = members.inner.core.open_owned_submission(&owner).await;
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let commit = RuntimeCore::commit_owned(Some(guard.unwrap()), async move {
            let _ = released.await;
        });

        // The caller is dropped while the commit is in flight.
        let dropped = tokio::time::timeout(Duration::from_millis(1), commit).await;
        assert!(dropped.is_err());
        let step = owner.step.clone().unwrap();
        let sealing = tokio::spawn(async move { step.seal().await });
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!sealing.is_finished(), "the seal waits for the commit");
        release.send(()).unwrap();
        sealing.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancel_job_of_an_earlier_submission_leaves_the_runs_of_a_later_one() {
        let (queue, store, _clock) = open_queue_at(10_000).await;
        let members = members_runtime(&queue, &store);
        let (owners, _) = owners_runtime(&queue, &store, &members, Work::Run, End::Wait);
        let owner_id = run_owner_step(&owners).await;

        // The cancel job of an earlier submission of the owner's run id.
        let owner = OwnerRef {
            queue: qn("owners"),
            run_id: owner_id,
            submission_id: SubmissionId::of_job(&queue.next_job_id()),
        };
        let earlier = OwnedQueues {
            compare: KvCompare::absent(owner.namespace().owner_queues(&owner)),
            owner,
            queues: vec!["members".to_string()],
        };
        let effects = owners
            .inner
            .core
            .owner_termination_effects(SettlementEffects::default(), &earlier);
        queue.commit_effects(effects).await.unwrap();

        let worker = members.spawn(std::future::pending::<()>());
        tokio::time::timeout(Duration::from_secs(10), async {
            while queue.view().stats("members").await.unwrap().pending > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the cancel job completed in time");
        worker.shutdown().await.unwrap();
        let status = members.status(&rid("owned")).await.unwrap().unwrap();
        assert!(matches!(status.state, RunState::Scheduled { .. }));
    }

    #[tokio::test(start_paused = true)]
    async fn a_termination_fails_after_a_submission_to_a_new_queue() {
        let (queue, store, _clock) = open_queue_at(10_000).await;
        let members = members_runtime(&queue, &store);
        let (owners, kept) = owners_runtime(&queue, &store, &members, Work::Run, End::Wait);
        run_owner_step(&owners).await;
        let owner = kept.lock().unwrap().clone().unwrap().run;
        let core = &owners.inner.core;
        let owned = core.owned_queues(owner.clone()).await.unwrap();

        // A submission of an attempt that is still running registers a queue.
        let key = owner.namespace().owner_queues(&owner);
        let queues = vec!["members".to_string(), "others".to_string()];
        let registered = SettlementEffects::default().kv_put(key, durable::encode(&queues));
        queue.commit_effects(registered).await.unwrap();

        let effects = core.owner_termination_effects(SettlementEffects::default(), &owned);
        let err = queue.commit_effects(effects).await.unwrap_err();
        assert!(matches!(err, taquba::Error::KvCompareFailed { .. }));
    }

    #[tokio::test(start_paused = true)]
    async fn an_owned_group_ends_at_the_first_pass_after_its_owner_without_an_active_member() {
        let (queue, store, clock) = open_queue_at(10_000).await;
        let members = members_runtime(&queue, &store);
        let (owners, kept) = owners_runtime(&queue, &store, &members, Work::Group, End::Succeed);
        let owner_id = owners.submit(RunSpec::default()).await.unwrap().run_id;
        let worker = owners.spawn(std::future::pending::<()>());
        tokio::time::timeout(Duration::from_secs(10), owners.wait(&owner_id))
            .await
            .expect("the owner terminated in time")
            .unwrap();
        worker.shutdown().await.unwrap();
        let owner = kept.lock().unwrap().clone().unwrap();
        let group = members.owned_group(&owner, "g");
        let core = &members.inner.core;
        let index = core.namespace.owned_group(&owner.run, group.id());
        let ended = core.namespace.ended_owner(&owner.run);
        let present = |key: Vec<u8>| {
            let queue = queue.clone();
            async move { queue.view().kv_get(&key).await.unwrap().is_some() }
        };
        assert!(present(index.clone()).await);
        clock.advance(Duration::from_secs(60));
        assert_eq!(owners.inner.core.sweep_once().await.unwrap(), 1);
        assert!(present(ended.clone()).await);

        // The cancel job of the owner has not run. Member `b` is running, so
        // its cancel waits for its step.
        let (_, record) = core.group_store.record(group.id()).await.unwrap().unwrap();
        let member_b = core
            .group_store
            .member(group.id(), &record.manifest_id, "b");
        let run_b = member_b.await.unwrap().unwrap().run_id;
        let step_b = core.view.current_step_if_active(&run_b).await.unwrap();
        let lease = Duration::from_secs(30);
        let claim = match queue.claim_by_id(&step_b.unwrap().job_id, lease).await {
            Ok(taquba::ClaimOutcome::Claimed(claim)) => claim,
            other => panic!("the step of `b` is claimable: {other:?}"),
        };
        core.group_collection_pass().await.unwrap();
        let status = group.status().await.unwrap();
        assert_eq!((status.pending, status.cancelled), (1, 1));
        assert!(present(ended.clone()).await);

        // The next attempt of the step of `b` sees the cancel request.
        queue.nack(&claim, "retried").await.unwrap();
        let worker = members.spawn(std::future::pending::<()>());
        tokio::time::timeout(Duration::from_secs(10), async {
            while group.status().await.unwrap().pending > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the member was cancelled in time");
        worker.shutdown().await.unwrap();
        core.group_collection_pass().await.unwrap();
        assert!(matches!(group.status().await, Err(Error::GroupNotFound(_))));
        assert!(!present(index).await);
        assert!(!present(ended).await);
    }

    #[tokio::test(start_paused = true)]
    async fn the_record_of_an_owned_group_commits_with_the_claim_of_its_owner() {
        let (queue, store, _clock) = open_queue_at(10_000).await;
        let members = members_runtime(&queue, &store);
        let (owners, kept) = owners_runtime(&queue, &store, &members, Work::Run, End::Wait);
        let owner_id = run_owner_step(&owners).await;
        let owner = kept.lock().unwrap().clone().unwrap();
        // An attempt whose seal is open and whose claim has ended.
        let stale = Owner {
            step: owner
                .step
                .as_ref()
                .map(|step| OwnerStep::new(step.fence.clone())),
            ..owner.clone()
        };

        let group = members.owned_group(&stale, "g");
        let err = group
            .submit(vec![member("a")], &RunOptions::default())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::OwnerStepEnded(id) if id == owner_id));
        assert!(matches!(group.status().await, Err(Error::GroupNotFound(_))));
        let namespace = &members.inner.core.namespace;
        let pending: Vec<_> = queue
            .view()
            .kv_entries(
                namespace.prefix(Section::PendingManifests),
                ..,
                KvOrder::Ascending,
                16,
            )
            .try_collect()
            .await
            .unwrap();
        assert!(
            pending.is_empty(),
            "the failed commit discarded its manifest"
        );
        let index = namespace.owned_group(&owner.run, group.id());
        assert!(queue.view().kv_get(&index).await.unwrap().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_removal_of_one_ended_owner_leaves_the_next_owner_to_the_pass() {
        let (queue, store, _clock) = open_queue_at(10_000).await;
        let members = members_runtime(&queue, &store);
        let core = &members.inner.core;
        let owner = |run_id: &str| OwnerRef {
            queue: qn("owners"),
            run_id: rid(run_id),
            submission_id: SubmissionId::of_job(&queue.next_job_id()),
        };
        let (first, second) = (owner("a"), owner("b"));
        // The group of the first owner has a record that fails to decode. A
        // forget removed the record of the group of the second owner.
        let (broken, removed) = (rid("broken"), rid("removed"));
        let namespace = &core.namespace;
        let effects = SettlementEffects::default()
            .kv_put(namespace.ended_owner(&first), Vec::new())
            .kv_put(namespace.owned_group(&first, &broken), Vec::new())
            .kv_put(namespace.group_record(&broken), b"not a record".to_vec())
            .kv_put(namespace.ended_owner(&second), Vec::new())
            .kv_put(namespace.owned_group(&second, &removed), Vec::new());
        queue.commit_effects(effects).await.unwrap();

        core.group_collection_pass().await.unwrap();

        let present = |key: Vec<u8>| {
            let queue = queue.clone();
            async move { queue.view().kv_get(&key).await.unwrap().is_some() }
        };
        assert!(present(namespace.ended_owner(&first)).await);
        assert!(!present(namespace.ended_owner(&second)).await);
        assert!(!present(namespace.owned_group(&second, &removed)).await);
    }
}
