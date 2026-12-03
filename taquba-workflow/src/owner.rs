//! Owned work: the runs submitted with [`RunOptions::owner`]. Every step job of
//! an owned run has the header [`HEADER_OWNER`]. An owned run ends at the claim
//! of a step whose owner has ended: the worker reads the owner's run record
//! before the runner, and a step that runs when its owner ends finishes its
//! attempt.
//!
//! [`RunOptions::owner`]: crate::RunOptions::owner

use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use taquba::{Queue, QueueName};

use crate::durable::{self, DurableRun, Submission};
use crate::error::{Error, Result};
use crate::keys::{Namespace, RunId};
use crate::runtime::RuntimeCore;

/// Header key identifying the owner of a run and its submission id, set on
/// every step job of an owned run.
pub(crate) const HEADER_OWNER: &str = "workflow.owner";

/// The reason of the cancel of an owned run whose owner terminated.
pub(crate) const OWNER_TERMINATED: &str = "the owner run terminated";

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

/// An owner run as the headers store it: the step queue of its runtime, its run
/// id and its submission id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct OwnerRef {
    pub(crate) queue: QueueName,
    pub(crate) run_id: RunId,
    pub(crate) submission_id: SubmissionId,
}

impl OwnerRef {
    /// The value of [`HEADER_OWNER`]: `{queue}:{run_id}:{ulid}`. A queue name
    /// and a run id do not contain `:`.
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
}

/// The run of a step as the owner of the runs submitted with it in
/// [`RunOptions::owner`](crate::RunOptions::owner), from
/// [`Delivery::owner`](crate::Delivery::owner). Once the owner has terminated,
/// an owned run ends as cancelled at the claim of its next step. An owner stays
/// valid for the life of its run, and a run submitted with an owner that has
/// ended ends at the claim of its first step. A submission with an owner of a
/// runtime over another [`Queue`] fails with [`Error::OwnerOfAnotherQueue`].
#[derive(Clone)]
pub struct Owner {
    pub(crate) run: OwnerRef,
    /// The queue of the owner's runtime, absent for a detached delivery.
    pub(crate) queue: Option<Arc<Queue>>,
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

impl RuntimeCore {
    /// Fails with [`Error::OwnerOfAnotherQueue`] for an owner of a runtime over
    /// another [`Queue`], whose run record this runtime cannot read.
    pub(crate) fn check_owner_queue(&self, owner: &Owner) -> Result<()> {
        if owner
            .queue
            .as_ref()
            .is_some_and(|queue| Arc::ptr_eq(queue, &self.queue))
        {
            Ok(())
        } else {
            Err(Error::OwnerOfAnotherQueue(owner.run.run_id.clone()))
        }
    }

    /// Whether the owner `owner` has ended: its run record is absent,
    /// terminated or of another submission of the run id.
    pub(crate) async fn owner_ended(&self, owner: &OwnerRef) -> Result<bool> {
        let key = owner.namespace().run(&owner.run_id);
        Ok(
            match durable::kv_record::<DurableRun>(self.queue.view(), &key).await? {
                Some(DurableRun::Active(record)) => record.submission_id != owner.submission_id,
                Some(DurableRun::Terminated(_)) | None => true,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    use futures_util::TryStreamExt;
    use taquba::object_store::ObjectStore;

    use super::*;
    use crate::group::{GroupMember, MemberResult};
    use crate::runner::{Delivery, Step, StepError, StepOutcome, StepRunner};
    use crate::runtime::{RunOptions, RunSpec, WorkflowRuntime};
    use crate::terminal::{CancelOrigin, TerminalStatus};
    use crate::test_util::{open_queue_at, qn, rid};
    use crate::view::RunState;

    /// Counts its calls, and continues once `release` is notified.
    #[derive(Clone, Default)]
    struct Blocks {
        calls: Arc<AtomicU32>,
        release: Arc<tokio::sync::Notify>,
    }

    impl StepRunner for Blocks {
        async fn run_step(&self, _: &Step) -> std::result::Result<StepOutcome, StepError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.release.notified().await;
            Ok(StepOutcome::continue_now(Vec::new()))
        }
    }

    /// The owned work of step 0 of [`Owning`].
    #[derive(Clone, Copy)]
    enum Work {
        /// The run `owned`.
        Run,
        /// The group `g` with the members `a` and `b`.
        Group,
    }

    /// How step 0 of [`Owning`] ends.
    #[derive(Clone, Copy)]
    enum End {
        Succeed,
        /// Continues after an hour.
        Wait,
    }

    /// Submits `work` on `members` with the owner of step 0, keeps the owner
    /// and ends step 0 with `end`. Step 1 succeeds.
    struct Owning {
        members: WorkflowRuntime<Blocks>,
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
            let options = owned(&step.owner);
            match self.work {
                Work::Run => {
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
                        .group(rid("g"))
                        .submit(vec![member("a"), member("b")], &options)
                        .await?;
                }
            }
            Ok(match self.end {
                End::Succeed => StepOutcome::Succeed { result: Vec::new() },
                End::Wait => StepOutcome::continue_after(Vec::new(), Duration::from_secs(3_600)),
            })
        }
    }

    fn members_runtime(
        queue: &Arc<Queue>,
        store: &Arc<dyn ObjectStore>,
    ) -> WorkflowRuntime<Blocks> {
        WorkflowRuntime::builder(queue.clone(), store.clone(), Blocks::default())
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
        members: &WorkflowRuntime<Blocks>,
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

    /// Submit an owner and run it until its step 0 has settled.
    async fn run_owner(owners: &WorkflowRuntime<Owning>) -> RunId {
        let spec = RunSpec::default();
        let owner_id = spec.run_id.clone();
        owners.submit(spec).await.unwrap();
        let worker = owners.spawn(std::future::pending::<()>());
        tokio::time::timeout(Duration::from_secs(10), async {
            while owners
                .status(&owner_id)
                .await
                .unwrap()
                .is_some_and(|status| {
                    status.step.number == 0 && !matches!(status.state, RunState::Terminated { .. })
                })
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("step 0 settled in time");
        worker.shutdown().await.unwrap();
        owner_id
    }

    fn owned(owner: &Owner) -> RunOptions {
        RunOptions {
            owner: Some(owner.clone()),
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

    /// Wait until the runner of `members` has been called `calls` times.
    async fn wait_for_calls(members: &WorkflowRuntime<Blocks>, calls: u32) {
        let counter = members.inner.runner.calls.clone();
        tokio::time::timeout(Duration::from_secs(10), async {
            while counter.load(Ordering::SeqCst) < calls {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the owned step started in time");
    }

    #[tokio::test(start_paused = true)]
    async fn an_owned_run_whose_owner_has_ended_ends_at_its_claim_without_running() {
        let (queue, store, _clock) = open_queue_at(10_000).await;
        let members = members_runtime(&queue, &store);
        let (owners, kept) = owners_runtime(&queue, &store, &members, Work::Group, End::Succeed);
        run_owner(&owners).await;
        let owner = kept.lock().unwrap().clone().unwrap();
        // A submission with an owner that has ended succeeds.
        let late = RunSpec {
            run_id: rid("late"),
            options: owned(&owner),
            ..RunSpec::default()
        };
        members.submit(late).await.unwrap();

        let worker = members.spawn(std::future::pending::<()>());
        let group = members.group(rid("g"));
        let results: Vec<MemberResult> = tokio::time::timeout(Duration::from_secs(10), async {
            group.results().await.unwrap().try_collect().await
        })
        .await
        .expect("the members terminated in time")
        .unwrap();
        let late = tokio::time::timeout(Duration::from_secs(10), members.wait(&rid("late")))
            .await
            .expect("the late run terminated in time")
            .unwrap();
        worker.shutdown().await.unwrap();

        let terminations = results
            .iter()
            .map(|result| &result.outcome.termination)
            .chain([&late.termination]);
        for termination in terminations {
            assert_eq!(termination.status, TerminalStatus::Cancelled);
            assert_eq!(termination.cancelled_by, Some(CancelOrigin::Owner));
        }
        assert_eq!(members.inner.runner.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_running_owned_step_finishes_its_attempt_and_its_run_ends_at_the_next_claim() {
        let (queue, store, _clock) = open_queue_at(10_000).await;
        let members = members_runtime(&queue, &store);
        let (owners, _) = owners_runtime(&queue, &store, &members, Work::Run, End::Wait);
        let owner_id = run_owner(&owners).await;
        let worker = members.spawn(std::future::pending::<()>());
        wait_for_calls(&members, 1).await;

        owners.cancel(&owner_id, None).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let status = members.status(&rid("owned")).await.unwrap().unwrap();
        assert_eq!(status.state, RunState::Running, "the attempt continues");
        members.inner.runner.release.notify_one();
        let ended = tokio::time::timeout(Duration::from_secs(10), members.wait(&rid("owned")))
            .await
            .expect("the owned run terminated in time")
            .unwrap();
        worker.shutdown().await.unwrap();

        let termination = ended.termination;
        assert_eq!(termination.status, TerminalStatus::Cancelled);
        assert_eq!(termination.cancelled_by, Some(CancelOrigin::Owner));
        assert_eq!(termination.final_step.number, 1);
        assert_eq!(members.inner.runner.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn an_owner_of_an_earlier_submission_of_its_run_id_has_ended() {
        let (queue, store, _clock) = open_queue_at(10_000).await;
        let members = members_runtime(&queue, &store);
        let (owners, kept) = owners_runtime(&queue, &store, &members, Work::Run, End::Wait);
        let owner_id = run_owner(&owners).await;
        let current = kept.lock().unwrap().clone().unwrap();
        let core = &members.inner.core;
        assert!(!core.owner_ended(&current.run).await.unwrap());

        let earlier = OwnerRef {
            submission_id: SubmissionId::of_job(&queue.next_job_id()),
            ..current.run.clone()
        };
        assert_eq!(earlier.run_id, owner_id);
        assert!(core.owner_ended(&earlier).await.unwrap());
        owners.cancel(&owner_id, None).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_submission_requires_an_owner_on_its_queue() {
        let (queue, store, _clock) = open_queue_at(10_000).await;
        let (other_queue, _other_store, _clock) = open_queue_at(10_000).await;
        let members = members_runtime(&queue, &store);
        let spec = |owner: Owner| RunSpec {
            options: owned(&owner),
            ..RunSpec::default()
        };
        let foreign = Owner {
            run: OwnerRef {
                queue: qn("owners"),
                run_id: rid("owner"),
                submission_id: SubmissionId::detached(),
            },
            queue: Some(other_queue),
        };

        let err = members.submit(spec(foreign)).await.unwrap_err();
        assert!(matches!(err, Error::OwnerOfAnotherQueue(_)));
        let detached = Delivery::detached().owner;
        let err = members.submit(spec(detached)).await.unwrap_err();
        assert!(matches!(err, Error::OwnerOfAnotherQueue(_)));
    }
}
