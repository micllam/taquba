use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use taquba::{EnqueueOptions, EnqueueRequest, EnqueueResult, KvCompare, SettlementEffects};
use tracing::{debug, instrument};

use super::{RunSpec, RuntimeCore, SubmitOutcome};
use crate::durable::{self, DurableCancelRequest, DurableRun, DurableRunRecord, DurableStepRef};
use crate::error::{Error, Result};
use crate::group::{Membership, pending_member};
use crate::keys::{
    DEDUP_PREFIX, HEADER_RUN_ID, HEADER_STEP, RunId, check_effects, check_headers, hash_input,
    next_step_job_id,
};
use crate::owner::{HEADER_OWNER, SubmissionId};
use crate::terminal::CancelOrigin;
use crate::worker::ClaimedStep;

/// The encoded current-step pointer for `job_id` at `step_number`.
fn current_step_bytes(step_number: u32, job_id: &str) -> Vec<u8> {
    durable::encode(&DurableStepRef {
        step_number,
        job_id: job_id.to_string(),
    })
}

/// Per-step enqueue options the runtime forwards through to Taquba. The runtime
/// always owns `headers` (it injects [`HEADER_RUN_ID`] and [`HEADER_STEP`]) and
/// `dedup_key` (it derives one from `(run_id, step_number)`), so callers choose
/// the fields below.
#[derive(Debug, Default)]
pub(crate) struct StepEnqueueOpts {
    /// Earliest claimable time for the step. `None` means immediate.
    pub(crate) run_at: Option<SystemTime>,
    /// Per-step priority override.
    pub(crate) priority: Option<u32>,
    /// Per-step `max_attempts` override.
    pub(crate) max_attempts: Option<u32>,
    /// The wake that the step waits for until `run_at`.
    pub(crate) wait: Option<StepWait>,
    /// Additional runtime-owned reserved headers for the step job.
    pub(crate) reserved_headers: Vec<(&'static str, String)>,
}

/// The wake of a scheduled step before its `run_at`.
#[derive(Debug)]
pub(crate) enum StepWait {
    /// A signal to the step's job id.
    Signal,
    /// The change that brings the named count to zero.
    Count(String),
}

impl RuntimeCore {
    /// [`WorkflowRuntime::submit`].
    ///
    /// [`WorkflowRuntime::submit`]: super::WorkflowRuntime::submit
    #[instrument(skip(self, spec), fields(run_id))]
    pub(crate) async fn submit(&self, spec: RunSpec) -> Result<SubmitOutcome> {
        let run_id = self.validate_spec(&spec)?;
        tracing::Span::current().record("run_id", run_id.as_str());
        self.enqueue_run(&run_id, spec, None, None).await
    }

    /// [`Self::submit`] of a member of a group: the run's step jobs hold the
    /// membership and its member record is written with the enqueue.
    pub(crate) async fn submit_member(
        &self,
        membership: &Membership,
        spec: RunSpec,
    ) -> Result<SubmitOutcome> {
        let run_id = self.validate_spec(&spec)?;
        self.enqueue_run(&run_id, spec, Some(membership), None)
            .await
    }

    /// [`Self::submit`] of a run whose run record contains a cancellation
    /// request for `reason`. A claim of its first step terminates the run
    /// without running the step.
    pub(crate) async fn submit_cancelled(
        &self,
        spec: RunSpec,
        reason: Option<String>,
    ) -> Result<SubmitOutcome> {
        let run_id = self.validate_spec(&spec)?;
        let request = DurableCancelRequest {
            reason,
            origin: CancelOrigin::Request.into(),
            requested_at_ms: self.clock.now_ms(),
        };
        self.enqueue_run(&run_id, spec, None, Some(request)).await
    }

    /// Check `spec`'s headers and effects, and return its run id.
    pub(super) fn validate_spec(&self, spec: &RunSpec) -> Result<RunId> {
        check_headers(&spec.options.headers)?;
        check_effects(&spec.effects, self.namespace.queue())?;
        Ok(spec.run_id.clone())
    }

    /// Enqueue step 0 of `run_id` unless the run is known. The run record is
    /// written with the step-0 enqueue and replaced by the terminal record at
    /// the termination, so it identifies a run whichever process submitted it.
    /// The enqueue compares the absence of the record, so of two submissions
    /// that both find it absent, one commits and the other reads the run again.
    /// A `membership` is set on the step job, and its pending member record and
    /// the increment of the count of its group commit with the enqueue. A
    /// `cancel_request` is written on the run record. The submission of an
    /// owned run compares the owner's set of queues, and a change of the set
    /// before the commit starts the submission again.
    async fn enqueue_run(
        &self,
        run_id: &RunId,
        spec: RunSpec,
        membership: Option<&Membership>,
        cancel_request: Option<DurableCancelRequest>,
    ) -> Result<SubmitOutcome> {
        loop {
            let attempt = self
                .enqueue_run_once(
                    run_id,
                    spec.clone(),
                    membership,
                    cancel_request.clone(),
                    None,
                )
                .await;
            match attempt {
                Err(err)
                    if membership.is_some_and(|membership| {
                        membership.record_changed(&self.namespace, &err)
                    }) =>
                {
                    return Err(err);
                }
                Err(Error::Queue(taquba::Error::KvCompareFailed { .. })) => continue,
                attempt => return attempt,
            }
        }
    }

    /// The job id of the current or the final step of the run `run_id` that
    /// `entry` read, or `None` without a run. Fails with
    /// [`Error::InputMismatch`] for a run of another input. A run read as
    /// active whose pointer is absent terminated after the read, so the call
    /// reads the run again once.
    pub(super) async fn known_step(
        &self,
        run_id: &RunId,
        mut entry: Option<DurableRun>,
        input_hash: [u8; 32],
    ) -> Result<Option<String>> {
        let check_input = |existing: [u8; 32]| {
            if existing == input_hash {
                Ok(())
            } else {
                Err(Error::InputMismatch(run_id.clone()))
            }
        };
        let mut read_again = true;
        loop {
            match entry {
                Some(DurableRun::Active(existing)) => {
                    check_input(existing.input_hash)?;
                    if let Some(current) = self.view.current_step_if_active(run_id).await? {
                        return Ok(Some(current.job_id));
                    }
                    if !std::mem::take(&mut read_again) {
                        return Err(Error::InconsistentRunState(run_id.clone()));
                    }
                    entry = self.view.run_entry(run_id).await?;
                }
                Some(DurableRun::Terminated(termination)) => {
                    check_input(termination.input_hash)?;
                    return Ok(Some(termination.final_step.job_id));
                }
                None => return Ok(None),
            }
        }
    }

    /// One attempt of [`Self::enqueue_run`]. The enqueue of a new run also
    /// tests `compare`.
    pub(super) async fn enqueue_run_once(
        &self,
        run_id: &RunId,
        spec: RunSpec,
        membership: Option<&Membership>,
        cancel_request: Option<DurableCancelRequest>,
        compare: Option<KvCompare>,
    ) -> Result<SubmitOutcome> {
        let input_hash = hash_input(&spec.input);
        let entry = self.view.run_entry(run_id).await?;
        if let Some(job_id) = self.known_step(run_id, entry, input_hash).await? {
            return Ok(SubmitOutcome {
                run_id: run_id.clone(),
                newly_submitted: false,
                job_id,
            });
        }

        let mut reserved_headers = membership
            .map(Membership::reserved_headers)
            .unwrap_or_default();
        if let Some(owner) = &spec.options.owner {
            reserved_headers.push((HEADER_OWNER, owner.run.header_value()));
        }
        let opts = StepEnqueueOpts {
            run_at: spec.options.run_at,
            priority: spec.options.priority,
            max_attempts: spec.options.max_attempts_per_step,
            wait: None,
            reserved_headers,
        };
        let job_id = self.queue.next_job_id();
        let request = self.step_enqueue_request(
            job_id.clone(),
            run_id,
            0,
            spec.input,
            &spec.options.headers,
            opts,
        );

        let record_bytes = durable::encode(&DurableRun::Active(DurableRunRecord {
            run_id: run_id.clone(),
            submission_id: SubmissionId::of_job(&job_id),
            submitted_at_ms: self.clock.now_ms(),
            input_hash,
            cancel_request,
        }));
        let mut effects = spec
            .effects
            .kv_compare(KvCompare::absent(self.namespace.run(run_id)))
            .kv_put(self.namespace.run(run_id), record_bytes)
            .kv_put(self.namespace.step(run_id), current_step_bytes(0, &job_id));
        if let Some(compare) = compare {
            effects = effects.kv_compare(compare);
        }
        if let Some(membership) = membership {
            effects = effects
                .kv_put(
                    membership.kv_key(&self.namespace),
                    durable::encode(&pending_member(run_id)),
                )
                .count_up(membership.count_name(&self.namespace));
            effects = membership.record_effects(effects, &self.namespace);
        }
        // The seal of the owner's step waits for the guard, which the enqueue
        // keeps until its commit.
        let guard = match &spec.options.owner {
            Some(owner) => {
                let guard = self.open_owned_submission(owner).await?;
                effects = self
                    .owned_submission_effects(effects, owner, run_id)
                    .await?;
                Some(guard)
            }
            None => None,
        };
        let submitted = SubmitOutcome {
            run_id: run_id.clone(),
            newly_submitted: true,
            job_id,
        };

        let queue = self.queue.clone();
        let enqueue = async move {
            queue
                .enqueue_with_effects(&request.queue, request.payload, request.options, effects)
                .await
        };
        let enqueued = RuntimeCore::commit_owned(guard, enqueue).await;
        let enqueued = match (enqueued, &spec.options.owner) {
            (Err(taquba::Error::ClaimLost), Some(owner)) => {
                return Err(Error::OwnerStepEnded(owner.run.run_id.clone()));
            }
            (enqueued, _) => enqueued?,
        };
        match enqueued.0 {
            EnqueueResult::New(_) => {}
            // A concurrent submission committed first, and its record contains
            // the input to check against. A dedup hit without a record is a
            // store this runtime did not write, reported as a duplicate.
            EnqueueResult::AlreadyEnqueued(existing) => {
                if let Some(record) = self.view.run_record(run_id).await?
                    && record.input_hash != input_hash
                {
                    return Err(Error::InputMismatch(run_id.clone()));
                }
                return Ok(SubmitOutcome {
                    run_id: run_id.clone(),
                    newly_submitted: false,
                    job_id: existing,
                });
            }
        }

        debug!(run_id = %run_id, job_id = %submitted.job_id, "run submitted");
        Ok(submitted)
    }

    /// Build the enqueue request for one step of a run with the pre-assigned
    /// job id `job_id`, which the current-step pointer written with the enqueue
    /// names.
    fn step_enqueue_request(
        &self,
        job_id: String,
        run_id: &RunId,
        step_number: u32,
        payload: Vec<u8>,
        user_headers: &HashMap<String, String>,
        opts: StepEnqueueOpts,
    ) -> EnqueueRequest {
        let mut headers = user_headers.clone();
        headers.insert(HEADER_RUN_ID.to_string(), run_id.to_string());
        headers.insert(HEADER_STEP.to_string(), step_number.to_string());
        for (key, value) in &opts.reserved_headers {
            headers.insert((*key).to_string(), value.clone());
        }
        let (signal_wait, count_wait) = match opts.wait {
            None => (false, None),
            Some(StepWait::Signal) => (true, None),
            Some(StepWait::Count(name)) => (false, Some(name)),
        };

        EnqueueRequest {
            queue: self.namespace.queue().to_string(),
            payload,
            options: EnqueueOptions::default()
                .headers(headers)
                .run_at(opts.run_at)
                .priority(opts.priority)
                .max_attempts(opts.max_attempts)
                .dedup_key(Some(format!("{DEDUP_PREFIX}{run_id}:{step_number}")))
                .id_override(Some(job_id))
                .signal_wait(signal_wait)
                .count_wait(count_wait),
        }
    }

    /// The instant `delay` after the runtime's clock now, as a [`SystemTime`]
    /// for an enqueue's `run_at`. The time saturates at `u64::MAX`
    /// milliseconds.
    pub(crate) fn run_at_after(&self, delay: Duration) -> SystemTime {
        let delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        // Panics on Windows, where `SystemTime` ends before `u64::MAX`
        // milliseconds, on a delay of `Duration::MAX`.
        UNIX_EPOCH + Duration::from_millis(self.clock.now_ms().saturating_add(delay_ms))
    }

    /// The compare of the current-step pointer of the run of `claimed` with the
    /// claimed step, which every settlement of the step requires. A settlement
    /// of a step that another transition replaced fails it.
    pub(crate) fn pointer_compare(&self, claimed: &ClaimedStep<'_>) -> KvCompare {
        KvCompare::value(
            self.namespace.step(&claimed.run_id),
            current_step_bytes(claimed.step_number, &claimed.job.id),
        )
    }

    /// Build the effects that advance the run of `claimed` to its next step,
    /// the job [`next_step_job_id`] of the claimed job: the next step's enqueue
    /// joins the current step's acknowledgement transaction, so the transition
    /// is atomic.
    pub(crate) fn advance(
        &self,
        claimed: &ClaimedStep<'_>,
        payload: Vec<u8>,
        opts: StepEnqueueOpts,
    ) -> SettlementEffects {
        let run_id = &claimed.run_id;
        let next_step = claimed.step_number + 1;
        let next_job_id = next_step_job_id(&claimed.job.id);
        let pointer = current_step_bytes(next_step, &next_job_id);
        let request = self.step_enqueue_request(
            next_job_id,
            run_id,
            next_step,
            payload,
            &claimed.headers,
            opts,
        );
        SettlementEffects::default()
            .kv_compare(self.pointer_compare(claimed))
            .enqueues(vec![request])
            .kv_writes(HashMap::from([(self.namespace.step(run_id), pointer)]))
    }
}
