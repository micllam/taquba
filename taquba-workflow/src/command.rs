//! The commands of a runtime: a submit or a cancel that another process sends
//! as a job on the runtime's control queue, through the queue's inbox.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use taquba::{EnqueueEntry, JobRecord, LeaseHandle, PermanentFailure, Rejection, WorkerError};

use crate::durable;
use crate::error::worker_error;
use crate::keys::RunId;
use crate::runtime::{RunOptions, RunSpec, RuntimeCore};

/// A request to a runtime from another process: the payload of a job on the
/// runtime's control queue,
/// [`WorkflowRuntimeBuilder::control_queue`](crate::WorkflowRuntimeBuilder::control_queue).
/// A sender enqueues the [`EnqueueEntry`] of the command through a
/// [`taquba::InboxSender`] for that queue. The command job applies at least
/// once, and an error of the runtime retries or dead-letters it with the error
/// in [`JobRecord::last_error`].
///
/// The payload is a MessagePack map with one key, the variant as `submit` or
/// `cancel`, whose value is the map of the variant's fields by name. The input
/// of a submission is a binary string. In the notation of JSON, with `<hello>`
/// for the binary string of `hello`:
///
/// ```text
/// {"submit": {"run_id": "run-1", "input": <hello>, "headers": {"tenant": "a"},
///  "run_at": 1700000000000, "priority": 5, "max_attempts_per_step": 3}}
/// {"cancel": {"run_id": "run-1", "reason": "operator"}}
/// ```
///
/// Every field of a submission other than `run_id` and `input`, and the reason
/// of a cancellation, may be absent. A sender in another language writes the
/// inbox entry of the core kind `enqueue` for the control queue, with the
/// payload in its `payload` field. A process that signals a waiting run should
/// send a [`taquba::SignalEntry`], the core kind `signal`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Command {
    /// A submission of a run.
    Submit(SubmitCommand),
    /// A cancellation of a run.
    Cancel(CancelCommand),
}

/// The state of a command, as
/// [`WorkflowView::command`](crate::WorkflowView::command) reads it from the
/// record of its inbox entry and from its job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandState {
    /// The command job waits for the control worker, or for a retry after the
    /// error of its last attempt.
    Queued {
        /// The error of the last attempt.
        last_error: Option<String>,
    },
    /// The control worker applied the command.
    Applied,
    /// The inbox rejected the entry of the command for the reason.
    Rejected(Rejection),
    /// The command job was dead-lettered with the error of its last attempt.
    Failed(String),
}

impl From<Command> for EnqueueEntry {
    fn from(command: Command) -> Self {
        EnqueueEntry::new(durable::encode(&command))
    }
}

/// [`WorkflowRuntime::submit`](crate::WorkflowRuntime::submit) of a [`RunSpec`]
/// without effects. The run id identifies the run across the attempts of the
/// command, and a submission of an existing run id with another input fails the
/// command.
///
/// A sender should delay the first step of the run with [`Self::run_at`], and
/// the command creates the run at its application. A command job delayed with
/// the `run_at` of its [`EnqueueEntry`] applies at that time. It applies as a
/// duplicate while the terminal record of an earlier run of its id is retained,
/// and starts a new run after the memo sweep removes that record. A
/// cancellation of the run applies the command as cancelled when the command
/// job was enqueued at or before the job of the cancellation, until the memo
/// sweep removes the record of the cancellation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmitCommand {
    /// [`RunSpec::run_id`].
    pub run_id: RunId,
    /// [`RunSpec::input`].
    #[serde(with = "serde_bytes")]
    pub input: Vec<u8>,
    /// [`RunOptions::headers`].
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub headers: HashMap<String, String>,
    /// [`RunOptions::run_at`], as milliseconds from the Unix epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_at: Option<u64>,
    /// [`RunOptions::priority`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<u32>,
    /// [`RunOptions::max_attempts_per_step`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_attempts_per_step: Option<u32>,
}

impl SubmitCommand {
    /// A submission of `run_id` with `input` and every option unset.
    pub fn new(run_id: RunId, input: impl Into<Vec<u8>>) -> Self {
        Self {
            run_id,
            input: input.into(),
            headers: HashMap::new(),
            run_at: None,
            priority: None,
            max_attempts_per_step: None,
        }
    }

    fn into_spec(self) -> RunSpec {
        RunSpec {
            run_id: self.run_id,
            input: self.input,
            options: RunOptions {
                headers: self.headers,
                priority: self.priority,
                max_attempts_per_step: self.max_attempts_per_step,
                run_at: self.run_at.map(|ms| UNIX_EPOCH + Duration::from_millis(ms)),
                owner: None,
            },
            effects: Default::default(),
        }
    }
}

/// [`WorkflowRuntime::cancel`](crate::WorkflowRuntime::cancel) of a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelCommand {
    /// The run.
    pub run_id: RunId,
    /// The reason of the request: the `reason` of [`WorkflowRuntime::cancel`].
    ///
    /// [`WorkflowRuntime::cancel`]: crate::WorkflowRuntime::cancel
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl CancelCommand {
    /// A cancellation of `run_id` without a reason.
    pub fn new(run_id: RunId) -> Self {
        Self {
            run_id,
            reason: None,
        }
    }
}

/// The worker of the control queue: it applies each command job. A payload that
/// does not decode as a [`Command`] dead-letters the job.
///
/// A cancellation records the cancel under the run id. A submission of the run
/// whose job was enqueued before the cancellation applies as cancelled: it
/// creates the run as cancelled or applies against the existing run.
pub(crate) struct CommandWorker {
    pub(crate) core: Arc<RuntimeCore>,
}

impl taquba::Worker for CommandWorker {
    async fn process(
        &self,
        job: &JobRecord,
        payload: &[u8],
        _lease: &LeaseHandle,
    ) -> Result<(), WorkerError> {
        let command = decode(payload)
            .map_err(|err| PermanentFailure::new(format!("malformed command: {err}")))?;
        match command {
            Command::Submit(submit) => {
                self.core
                    .submit_command(submit.into_spec(), job.enqueued_at)
                    .await
                    .map_err(worker_error)?;
            }
            Command::Cancel(cancel) => self.cancel(job, cancel).await?,
        }
        Ok(())
    }
}

impl CommandWorker {
    /// Apply `cancel`, the command of `job`: record the cancel, then cancel the
    /// run.
    async fn cancel(&self, job: &JobRecord, cancel: CancelCommand) -> Result<(), WorkerError> {
        self.core
            .record_cancel(&cancel.run_id, cancel.reason.clone(), job.enqueued_at)
            .await
            .map_err(worker_error)?;
        // A submission that commits its run before the record leaves an active
        // run for this cancel, and one that commits after it reads the record.
        self.core
            .cancel_run(&cancel.run_id, cancel.reason)
            .await
            .map_err(worker_error)?;
        Ok(())
    }
}

/// The command of `payload`.
#[expect(
    clippy::disallowed_methods,
    reason = "a command is a job payload, and its failure dead-letters the job"
)]
fn decode(payload: &[u8]) -> Result<Command, rmp_serde::decode::Error> {
    rmp_serde::from_slice(payload)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use taquba::object_store::ObjectStore;
    use taquba::object_store::memory::InMemory;
    use taquba::object_store::throttle::{ThrottleConfig, ThrottledStore};
    use taquba::{
        CancelEntry, DEFAULT_INBOX_RECORD_RETENTION, EnqueueResult, InboxOptions, InboxOutcome,
        InboxSender, JobStatus, MockClock, OpenOptions, Queue, QueueConfig,
    };
    use tokio::sync::oneshot;

    use super::*;
    use crate::error::{ControlQueueError, Error};
    use crate::runner::{Step, StepError, StepOutcome, StepRunner};
    use crate::runtime::{DEFAULT_QUEUE_NAME, WorkflowRuntime};
    use crate::terminal::TerminalStatus;
    use crate::test_util::{advance, delete_payload_objects, open_queue_at_with, rid};

    const CONTROL: &str = "workflow-steps.control";
    const INITIAL: u64 = 1_700_000_000_000;

    /// A runner whose run with the input `wait` waits at step 0 for a minute,
    /// and whose other runs succeed with their payload.
    struct Echo;

    impl StepRunner for Echo {
        async fn run_step(&self, step: &Step) -> Result<StepOutcome, StepError> {
            match (step.step_number, step.payload.as_slice()) {
                (0, b"wait") => Ok(StepOutcome::continue_after(
                    step.payload.clone(),
                    Duration::from_secs(60),
                )),
                _ => Ok(StepOutcome::Succeed {
                    result: step.payload.clone(),
                }),
            }
        }
    }

    /// The config of a control queue that keeps its done jobs for the record
    /// retention of the inbox.
    fn control_config() -> QueueConfig {
        QueueConfig::default().keep_done_jobs(DEFAULT_INBOX_RECORD_RETENTION)
    }

    /// A queue with a mock clock and an inbox for [`CONTROL`], and a runtime
    /// with that control queue and a memo retention of a minute.
    async fn open() -> (Arc<Queue>, InboxSender, WorkflowRuntime<Echo>, MockClock) {
        open_with(OpenOptions::default()).await
    }

    /// [`open`] with `opts` as the base of the queue's options.
    async fn open_with(
        opts: OpenOptions,
    ) -> (Arc<Queue>, InboxSender, WorkflowRuntime<Echo>, MockClock) {
        let inbox = InboxOptions::new([CONTROL]).touch_poll_interval(None);
        let opts = opts.inbox(inbox).queue_config(CONTROL, control_config());
        let (queue, store, clock) = open_queue_at_with(INITIAL, opts).await;
        let runtime = WorkflowRuntime::builder(queue.clone(), store.clone(), Echo)
            .poll_interval(Duration::from_millis(20))
            .control_queue(CONTROL)
            .memo_retention(Duration::from_secs(60))
            .build()
            .unwrap();
        (queue, InboxSender::new(store, "test-inbox"), runtime, clock)
    }

    /// Run `runtime` until the returned sender fires.
    fn spawn(runtime: &WorkflowRuntime<Echo>) -> oneshot::Sender<()> {
        let (tx, rx) = oneshot::channel::<()>();
        let running = runtime.clone();
        tokio::spawn(async move {
            let _ = running
                .run(async move {
                    let _ = rx.await;
                })
                .await;
        });
        tx
    }

    /// Send `entry` to the control queue, apply the inbox and return the job of
    /// the command once the worker settled it, done or dead.
    async fn send(queue: &Queue, sender: &InboxSender, entry: EnqueueEntry) -> JobRecord {
        let id = sender.send(CONTROL, entry).await.unwrap();
        queue.apply_inbox_now().await.unwrap();
        let record = queue
            .view()
            .inbox_record(CONTROL, &id)
            .await
            .unwrap()
            .unwrap();
        let InboxOutcome::Enqueue(EnqueueResult::New(job_id)) = record.outcome else {
            panic!("the command was not enqueued: {:?}", record.outcome);
        };
        for _ in 0..500 {
            let job = queue.view().get_job(&job_id).await.unwrap().unwrap();
            if matches!(job.status, JobStatus::Done | JobStatus::Dead) {
                return job;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the command job {job_id} did not settle");
    }

    #[tokio::test(start_paused = true)]
    async fn a_submit_command_runs_the_run_and_a_command_that_cannot_apply_dead_letters() {
        let (queue, sender, runtime, _clock) = open().await;
        let shutdown = spawn(&runtime);
        let submit = |input: &[u8]| Command::Submit(SubmitCommand::new(rid("run-1"), input));
        let applied = send(&queue, &sender, submit(b"hello").into()).await;
        assert_eq!(applied.status, JobStatus::Done);
        let end = runtime.wait(&rid("run-1")).await.unwrap();
        assert_eq!(end.termination.status, TerminalStatus::Succeeded);
        assert_eq!(end.result.as_deref(), Some(b"hello".as_slice()));

        // A second submission of the run is a no-op, one with another input
        // fails permanently, and a payload that does not decode dead-letters.
        let again = send(&queue, &sender, submit(b"hello").into()).await;
        assert_eq!(again.status, JobStatus::Done);
        let other = send(&queue, &sender, submit(b"other").into()).await;
        assert_eq!(other.status, JobStatus::Dead);
        assert!(other.last_error.unwrap().contains("different input"));
        let malformed = send(&queue, &sender, EnqueueEntry::new(b"{}")).await;
        assert!(malformed.last_error.unwrap().contains("malformed command"));
        let _ = shutdown.send(());
    }

    #[tokio::test(start_paused = true)]
    async fn a_view_reads_the_state_of_a_command_from_its_record_and_its_job() {
        let (queue, sender, runtime, _clock) = open().await;
        let view = runtime.view();
        let submit = Command::Submit(SubmitCommand::new(rid("run-1"), b"x"));
        let applied = sender
            .send(CONTROL, EnqueueEntry::from(submit))
            .await
            .unwrap();
        let malformed = sender
            .send(CONTROL, EnqueueEntry::new(b"{}"))
            .await
            .unwrap();
        let cancel = Command::Cancel(CancelCommand::new(rid("run-1")));
        let outside = sender
            .send("other", EnqueueEntry::from(cancel))
            .await
            .unwrap();
        // The second entry of a key reads the job of the first, which fails.
        let keyed = |payload: Vec<u8>| EnqueueEntry {
            payload,
            options: taquba::EnqueueOptions::default().dedup_key(Some("key".to_string())),
        };
        let first_of_key = sender.send(CONTROL, keyed(b"{}".to_vec())).await.unwrap();
        let submit = Command::Submit(SubmitCommand::new(rid("run-2"), b"y"));
        let second_of_key = sender
            .send(CONTROL, keyed(EnqueueEntry::from(submit).payload))
            .await
            .unwrap();
        let existing = queue.enqueue("taken", Vec::new()).await.unwrap();
        let submit = Command::Submit(SubmitCommand::new(rid("run-3"), b"z"));
        let mut taken_entry = EnqueueEntry::from(submit);
        taken_entry.options.id_override = Some(existing);
        let taken = sender.send(CONTROL, taken_entry).await.unwrap();
        assert_eq!(view.command(CONTROL, &applied).await.unwrap(), None);

        // Without a worker, the command job waits on the control queue.
        queue.apply_inbox_now().await.unwrap();
        assert_eq!(
            view.command(CONTROL, &applied).await.unwrap(),
            Some(CommandState::Queued { last_error: None })
        );
        assert_eq!(
            view.command("other", &outside).await.unwrap(),
            Some(CommandState::Rejected(Rejection::QueueNotAccepted))
        );
        assert_eq!(
            view.command(CONTROL, &taken).await.unwrap(),
            Some(CommandState::Rejected(Rejection::DuplicateJobId))
        );

        let tx = spawn(&runtime);
        for _ in 0..500 {
            let states = (
                view.command(CONTROL, &applied).await.unwrap(),
                view.command(CONTROL, &malformed).await.unwrap(),
                view.command(CONTROL, &second_of_key).await.unwrap(),
            );
            if let (
                Some(CommandState::Applied),
                Some(CommandState::Failed(reason)),
                Some(CommandState::Failed(keyed_reason)),
            ) = states
            {
                assert!(reason.contains("malformed command"));
                assert!(keyed_reason.contains("malformed command"));
                assert_eq!(
                    view.command(CONTROL, &first_of_key).await.unwrap(),
                    Some(CommandState::Failed(keyed_reason))
                );
                let _ = tx.send(());
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the commands did not settle");
    }

    #[test]
    fn a_command_is_a_map_keyed_by_its_variant() {
        let submit = Command::Submit(SubmitCommand {
            run_at: Some(1),
            ..SubmitCommand::new(rid("run-1"), b"hi")
        });
        let mut expected = vec![0x81, 0xa6];
        expected.extend(b"submit");
        expected.extend([0x83, 0xa6]);
        expected.extend(b"run_id");
        expected.push(0xa5);
        expected.extend(b"run-1");
        expected.push(0xa5);
        expected.extend(b"input");
        expected.extend([0xc4, 2]);
        expected.extend(b"hi");
        expected.push(0xa6);
        expected.extend(b"run_at");
        expected.push(1);
        assert_eq!(EnqueueEntry::from(submit).payload, expected);

        let mut cancel = vec![0x81, 0xa6];
        cancel.extend(b"cancel");
        cancel.extend([0x81, 0xa6]);
        cancel.extend(b"run_id");
        cancel.push(0xa5);
        cancel.extend(b"run-1");
        assert_eq!(
            decode(&cancel).unwrap(),
            Command::Cancel(CancelCommand::new(rid("run-1")))
        );
    }

    #[tokio::test]
    async fn a_build_reports_the_requirement_that_a_control_queue_breaks() {
        let short = DEFAULT_INBOX_RECORD_RETENTION / 2;
        let inbox = InboxOptions::new([CONTROL, DEFAULT_QUEUE_NAME, "deleted", "short", "dead"]);
        let opts = OpenOptions::default()
            .inbox(inbox)
            .queue_config(CONTROL, control_config())
            .queue_config("short", QueueConfig::default().keep_done_jobs(short))
            .queue_config("dead", control_config().dead_retention(short));
        let (queue, store, _clock) = open_queue_at_with(INITIAL, opts).await;
        let retention = DEFAULT_INBOX_RECORD_RETENTION;
        for (control, expected) in [
            (DEFAULT_QUEUE_NAME, ControlQueueError::RuntimeQueue),
            ("unlisted", ControlQueueError::NotAccepted),
            ("deleted", ControlQueueError::DoneJobsNotKept { retention }),
            ("short", ControlQueueError::DoneJobsNotKept { retention }),
            ("dead", ControlQueueError::DeadRetentionShort { retention }),
        ] {
            let built = WorkflowRuntime::builder(queue.clone(), store.clone(), Echo)
                .control_queue(control)
                .build();
            assert!(
                matches!(
                    built,
                    Err(Error::InvalidControlQueue { ref queue, reason })
                        if queue == control && reason == expected
                ),
                "{control}"
            );
        }
        WorkflowRuntime::builder(queue.clone(), store.clone(), Echo)
            .control_queue(CONTROL)
            .build()
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_command_job_cancelled_through_the_inbox_reads_as_none() {
        let (queue, sender, runtime, _clock) = open().await;
        let submit = Command::Submit(SubmitCommand::new(rid("run-6"), b"x"));
        let id = sender
            .send(CONTROL, EnqueueEntry::from(submit))
            .await
            .unwrap();
        queue.apply_inbox_now().await.unwrap();
        let record = queue.view().inbox_record(CONTROL, &id).await.unwrap();
        let Some(InboxOutcome::Enqueue(EnqueueResult::New(job_id))) = record.map(|r| r.outcome)
        else {
            panic!("the command was not enqueued");
        };

        sender.send(CONTROL, CancelEntry { job_id }).await.unwrap();
        queue.apply_inbox_now().await.unwrap();
        assert_eq!(runtime.view().command(CONTROL, &id).await.unwrap(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancel_command_cancels_the_run_and_ignores_an_inactive_one() {
        let (queue, sender, runtime, _clock) = open().await;
        let shutdown = spawn(&runtime);
        runtime
            .submit(crate::RunSpec {
                run_id: rid("run-2"),
                input: b"wait".to_vec(),
                ..Default::default()
            })
            .await
            .unwrap();
        let cancel = Command::Cancel(CancelCommand {
            reason: Some("operator".to_string()),
            ..CancelCommand::new(rid("run-2"))
        });
        let cancelled = send(&queue, &sender, cancel.into()).await;
        assert_eq!(cancelled.status, JobStatus::Done);
        let end = runtime.wait(&rid("run-2")).await.unwrap();
        assert_eq!(end.termination.status, TerminalStatus::Cancelled);
        assert_eq!(end.termination.error.as_deref(), Some("operator"));

        let unknown = Command::Cancel(CancelCommand::new(rid("run-9")));
        let ignored = send(&queue, &sender, unknown.into()).await;
        assert_eq!(ignored.status, JobStatus::Done);
        let _ = shutdown.send(());
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancel_of_an_inactive_run_cancels_each_submission_enqueued_before_it() {
        let (queue, sender, runtime, clock) = open().await;
        let shutdown = spawn(&runtime);
        // The submissions are waiting on the control queue for their `run_at`,
        // within the memo retention, so the cancellation sent after them
        // applies first.
        let delayed = |input: &[u8]| {
            let mut submit =
                EnqueueEntry::from(Command::Submit(SubmitCommand::new(rid("run-3"), input)));
            submit.options.run_at = Some(UNIX_EPOCH + Duration::from_millis(INITIAL + 30_000));
            submit
        };
        let first = sender.send(CONTROL, delayed(b"x")).await.unwrap();
        let other = sender.send(CONTROL, delayed(b"y")).await.unwrap();
        queue.apply_inbox_now().await.unwrap();
        advance(&clock, Duration::from_millis(1)).await;
        let cancel = Command::Cancel(CancelCommand {
            reason: Some("operator".to_string()),
            ..CancelCommand::new(rid("run-3"))
        });
        let cancelled = send(&queue, &sender, cancel.into()).await;
        assert_eq!(cancelled.status, JobStatus::Done);
        assert!(runtime.status(&rid("run-3")).await.unwrap().is_none());

        advance(&clock, Duration::from_secs(30)).await;
        queue.promote_scheduled_now().await.unwrap();
        let mut states = (None, None);
        for _ in 0..500 {
            states = (
                runtime.view().command(CONTROL, &first).await.unwrap(),
                runtime.view().command(CONTROL, &other).await.unwrap(),
            );
            if matches!(states.1, Some(CommandState::Failed(_))) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let (Some(CommandState::Applied), Some(CommandState::Failed(reason))) = states else {
            panic!("the submissions did not settle: {states:?}");
        };
        assert!(reason.contains("different input"), "{reason}");
        let end = runtime
            .view()
            .terminated_run(&rid("run-3"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(end.termination.status, TerminalStatus::Cancelled);
        assert_eq!(end.termination.error.as_deref(), Some("operator"));
        assert_eq!(end.result, None);
        let _ = shutdown.send(());
    }

    #[tokio::test(start_paused = true)]
    async fn a_submission_enqueued_after_a_cancel_starts_its_run() {
        let (queue, sender, runtime, clock) = open().await;
        let shutdown = spawn(&runtime);
        let cancel = Command::Cancel(CancelCommand::new(rid("run-10")));
        send(&queue, &sender, cancel.into()).await;
        advance(&clock, Duration::from_millis(1)).await;

        let submit = Command::Submit(SubmitCommand::new(rid("run-10"), b"x"));
        let submitted = send(&queue, &sender, submit.into()).await;
        assert_eq!(submitted.status, JobStatus::Done);
        let end = runtime.wait(&rid("run-10")).await.unwrap();
        assert_eq!(end.termination.status, TerminalStatus::Succeeded);
        let _ = shutdown.send(());
    }

    #[tokio::test(start_paused = true)]
    async fn a_submission_applies_as_cancelled_when_a_cancel_is_recorded_before_its_commit() {
        // A write of a payload object takes ten seconds, so the cancel records
        // while the submission is writing the payload of its first step, after
        // its read of the absent record.
        let throttle = ThrottleConfig {
            wait_put_per_call: Duration::from_secs(10),
            ..ThrottleConfig::default()
        };
        let payloads: Arc<dyn ObjectStore> =
            Arc::new(ThrottledStore::new(InMemory::new(), throttle));
        let opts = OpenOptions::default()
            .payload_offload_threshold(Some(64))
            .payload_store(Some(payloads));
        let (_queue, _sender, runtime, _clock) = open_with(opts).await;
        let core = &runtime.inner.core;
        let run_id = rid("run-11");
        let spec = SubmitCommand::new(run_id.clone(), [7u8; 512]).into_spec();
        let cancel = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let reason = Some("operator".to_string());
            core.record_cancel(&run_id, reason, INITIAL).await.unwrap();
        };
        let (submitted, ()) = tokio::join!(core.submit_command(spec, INITIAL), cancel);

        assert!(submitted.unwrap().newly_submitted);
        let end = runtime.view().terminated_run(&run_id).await.unwrap();
        let end = end.unwrap();
        assert_eq!(end.termination.status, TerminalStatus::Cancelled);
        assert_eq!(end.termination.error.as_deref(), Some("operator"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_covered_submission_cancels_the_run_that_an_earlier_attempt_created() {
        let (_queue, _sender, runtime, _clock) = open().await;
        let core = &runtime.inner.core;
        let run_id = rid("run-13");
        let reason = Some("operator".to_string());
        // An earlier attempt created the run with the cancellation request and
        // ended before its cancel. The first step waits an hour.
        let mut spec = SubmitCommand::new(run_id.clone(), b"x").into_spec();
        spec.options.run_at = Some(UNIX_EPOCH + Duration::from_millis(INITIAL + 3_600_000));
        core.submit_cancelled(spec.clone(), reason.clone())
            .await
            .unwrap();
        core.record_cancel(&run_id, reason, INITIAL).await.unwrap();

        let outcome = core.submit_command(spec, INITIAL).await.unwrap();

        assert!(!outcome.newly_submitted);
        let end = runtime.view().terminated_run(&run_id).await.unwrap();
        assert_eq!(end.unwrap().termination.status, TerminalStatus::Cancelled);
    }

    #[tokio::test(start_paused = true)]
    async fn a_covered_submission_leaves_a_run_without_a_request_running() {
        let (_queue, _sender, runtime, _clock) = open().await;
        let core = &runtime.inner.core;
        let run_id = rid("run-15");
        let spec = SubmitCommand::new(run_id.clone(), b"x").into_spec();
        core.record_cancel(&run_id, None, INITIAL + 5)
            .await
            .unwrap();
        // A submission enqueued after the cancel starts the run.
        core.submit_command(spec.clone(), INITIAL + 10)
            .await
            .unwrap();

        let outcome = core.submit_command(spec, INITIAL).await.unwrap();

        assert!(!outcome.newly_submitted);
        let record = core.view.run_record(&run_id).await.unwrap().unwrap();
        assert_eq!(record.cancel_request, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancel_record_keeps_the_later_cancel_until_the_memo_retention_after_its_write() {
        let (queue, _sender, runtime, clock) = open().await;
        let core = &runtime.inner.core;
        let run_id = rid("run-12");
        let key = crate::keys::cancel_kv_key(&run_id);
        let record = async || {
            let bytes = queue.view().kv_get(&key).await.unwrap()?;
            Some(durable::decode::<durable::DurableCancelRecord>(&bytes).unwrap())
        };
        core.record_cancel(&run_id, None, INITIAL + 1)
            .await
            .unwrap();
        advance(&clock, Duration::from_secs(30)).await;
        // A cancel enqueued before the first applies after it.
        core.record_cancel(&run_id, None, INITIAL).await.unwrap();
        assert_eq!(record().await.unwrap().enqueued_at_ms, INITIAL + 1);

        // The marker of the first write expires and leaves the record.
        advance(&clock, Duration::from_secs(31)).await;
        core.sweep_once().await.unwrap();
        assert!(record().await.is_some());
        advance(&clock, Duration::from_secs(30)).await;
        core.sweep_once().await.unwrap();
        assert!(record().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_view_reads_the_state_of_a_dead_command_job_without_its_payload_object() {
        let payloads: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let opts = OpenOptions::default()
            .payload_offload_threshold(Some(64))
            .payload_store(Some(payloads.clone()));
        let (queue, sender, runtime, _clock) = open_with(opts).await;
        let submit = Command::Submit(SubmitCommand::new(rid("run-8"), [7u8; 512]));
        let submitted = sender
            .send(CONTROL, EnqueueEntry::from(submit))
            .await
            .unwrap();
        queue.apply_inbox_now().await.unwrap();
        delete_payload_objects(&payloads).await;
        let shutdown = spawn(&runtime);

        // The worker dead-letters the job at its first claim.
        let mut state = None;
        for _ in 0..500 {
            state = runtime.view().command(CONTROL, &submitted).await.unwrap();
            if matches!(state, Some(CommandState::Failed(_))) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let Some(CommandState::Failed(reason)) = state else {
            panic!("the command job is not dead: {state:?}");
        };
        assert!(reason.contains("offloaded payload missing"), "{reason}");
        let _ = shutdown.send(());
    }

    #[tokio::test(start_paused = true)]
    async fn a_submission_applied_for_a_cancellation_terminates_at_the_claim_of_its_first_step() {
        let (_queue, _sender, runtime, _clock) = open().await;
        // The step worker claims the first step before a cancellation removes
        // it.
        let spec = SubmitCommand::new(rid("run-4"), b"x").into_spec();
        runtime
            .inner
            .core
            .submit_cancelled(spec, Some("operator".to_string()))
            .await
            .unwrap();
        let shutdown = spawn(&runtime);
        let end = runtime.wait(&rid("run-4")).await.unwrap();
        assert_eq!(end.termination.status, TerminalStatus::Cancelled);
        assert_eq!(end.termination.error.as_deref(), Some("operator"));
        assert_eq!(end.result, None);
        let _ = shutdown.send(());
    }
}
