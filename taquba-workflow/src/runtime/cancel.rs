use taquba::{JobStatus, KvCompare, QueueView, SettlementEffects};

use super::{CancelRunOutcome, RunSpec, RuntimeCore, SubmitOutcome};
use crate::durable::{self, DurableCancelRecord, DurableCancelRequest, DurableRun, Submission};
use crate::error::{Error, Result};
use crate::keys::{Namespace, RunId};
use crate::sweep::{Clearable, Cleared};
use crate::terminal::CancelOrigin;
use crate::worker::{ClaimedStep, Ending};

impl RuntimeCore {
    /// Record the cancel of `run_id` for `reason`, sent as a command whose job
    /// was enqueued at `enqueued_at_ms`. A record of an earlier cancel keeps
    /// the later of the two times and takes `reason`. The memo sweep removes
    /// the record after the memo retention, and without the retention the
    /// record stays.
    pub(crate) async fn record_cancel(
        &self,
        run_id: &RunId,
        reason: Option<String>,
        enqueued_at_ms: u64,
    ) -> Result<()> {
        let key = self.namespace.cancel(run_id);
        loop {
            let (read, earlier) = self.cancel_record(&key).await?;
            let marked_at_ms = self.clock.now_ms();
            let record = DurableCancelRecord {
                reason: reason.clone(),
                enqueued_at_ms: earlier.map_or(enqueued_at_ms, |earlier| {
                    earlier.enqueued_at_ms.max(enqueued_at_ms)
                }),
                marked_at_ms,
            };
            let mut effects = SettlementEffects::default()
                .kv_compare(compare_read(&key, read))
                .kv_put(key.clone(), durable::encode(&record));
            if let Some(sweep) = &self.cancel_sweep {
                effects = sweep.mark(effects, run_id, marked_at_ms);
            }
            match self.queue.commit_effects(effects).await {
                Err(taquba::Error::KvCompareFailed { .. }) => {}
                committed => return committed.map(drop).map_err(Error::from),
            }
        }
    }

    /// [`Self::submit`] of a submission command whose job was enqueued at
    /// `enqueued_at_ms`. When the cancel record of the run covers the job, the
    /// submission applies through [`Self::submit_cancelled`] without its
    /// `run_at`, and an active run with a cancellation request on its record is
    /// cancelled. Otherwise the enqueue of a new run compares the cancel record
    /// with the value read, and a cancel recorded before its commit starts the
    /// submission again.
    pub(crate) async fn submit_command(
        &self,
        spec: RunSpec,
        enqueued_at_ms: u64,
    ) -> Result<SubmitOutcome> {
        let run_id = self.validate_spec(&spec)?;
        let key = self.namespace.cancel(&run_id);
        loop {
            let (read, record) = self.cancel_record(&key).await?;
            if let Some(record) = record.filter(|record| enqueued_at_ms <= record.enqueued_at_ms) {
                // A run that an attempt creates and does not cancel ends at the
                // claim of its first step.
                let mut spec = spec;
                spec.options.run_at = None;
                let outcome = self.submit_cancelled(spec, record.reason.clone()).await?;
                // The record of a run that a covered submission created
                // contains the request, also after an attempt that ended before
                // this cancel.
                let requested = self
                    .view
                    .run_record(&run_id)
                    .await?
                    .is_some_and(|run| run.cancel_request.is_some());
                if requested {
                    self.cancel_run(&run_id, record.reason).await?;
                }
                return Ok(outcome);
            }
            let compare = compare_read(&key, read);
            let attempt = self
                .enqueue_run_once(&run_id, spec.clone(), None, None, Some(compare))
                .await;
            match attempt {
                Err(Error::Queue(taquba::Error::KvCompareFailed { .. })) => {}
                attempt => return attempt,
            }
        }
    }

    /// The value at the cancel record key `key`, with the record it contains.
    async fn cancel_record(
        &self,
        key: &[u8],
    ) -> Result<(Option<Vec<u8>>, Option<DurableCancelRecord>)> {
        let read = self
            .queue
            .view()
            .kv_get(key)
            .await?
            .map(|bytes| bytes.to_vec());
        let record = read.as_deref().map(durable::decode).transpose()?;
        Ok((read, record))
    }

    /// [`WorkflowRuntime::cancel`].
    ///
    /// [`WorkflowRuntime::cancel`]: super::WorkflowRuntime::cancel
    pub(crate) async fn cancel_run(
        &self,
        run_id: &RunId,
        reason: Option<String>,
    ) -> Result<CancelRunOutcome> {
        self.cancel_run_with(run_id, reason, CancelOrigin::Request)
            .await
    }

    /// [`Self::cancel_run`] with the origin `origin`, which the run's
    /// termination reports unless an earlier request was recorded.
    pub(crate) async fn cancel_run_with(
        &self,
        run_id: &RunId,
        reason: Option<String>,
        origin: CancelOrigin,
    ) -> Result<CancelRunOutcome> {
        let Some((submission, request)) = self.request_cancel(run_id, reason, origin).await? else {
            return Ok(CancelRunOutcome::NotActive);
        };
        self.cancel_current_step(run_id, submission, &request).await
    }

    /// Settle the current step of `run_id` for the recorded `request`: remove
    /// the step while it is queued, or fire the claim's cancellation token, the
    /// parent of `Delivery::cancel_token`, while it is running. A step that
    /// settles in between is followed to its successor. A step claimed after
    /// the request terminates the run on its own, and the call then returns
    /// [`CancelRunOutcome::NotActive`], as it does once the run record belongs
    /// to another submission. The removal compares the run record of each read.
    pub(super) async fn cancel_current_step(
        &self,
        run_id: &RunId,
        submission: Submission,
        request: &DurableCancelRequest,
    ) -> Result<CancelRunOutcome> {
        let run_key = self.namespace.run(run_id);
        loop {
            let Some(stored) = self.queue.view().kv_get(&run_key).await? else {
                return Ok(CancelRunOutcome::NotActive);
            };
            let DurableRun::Active(record) = durable::decode(&stored)? else {
                return Ok(CancelRunOutcome::NotActive);
            };
            if record.submission_id != submission.submission_id {
                return Ok(CancelRunOutcome::NotActive);
            }
            let Some((_, job)) = self.view.current_job(run_id).await? else {
                // Terminated on its own after the request was recorded.
                return Ok(CancelRunOutcome::NotActive);
            };
            if job.status == JobStatus::Dead {
                // Dead-lettered by the queue outside the worker. Reconciliation
                // terminates the run, and the request does not apply.
                return Ok(CancelRunOutcome::NotActive);
            }
            let claimed = ClaimedStep::parse(&job)?;
            // The effects are built before the outcome is known, and the queue
            // applies them only on `Removed`. The owned queues are read for
            // each step, because a step that settled in between can have
            // submitted owned work.
            let owned = self
                .owned_queues(submission.owner(self.namespace.queue(), run_id))
                .await?;
            let ending = Ending::cancelled(request.origin.into(), request.reason.clone());
            let effects = self
                .termination_effects(&claimed, ending, None, submission, &owned)
                .kv_compare(KvCompare::value(run_key.clone(), stored.to_vec()));
            match self.queue.cancel_with(&job.id, effects).await {
                Ok((taquba::CancelOutcome::Removed, _)) => return Ok(CancelRunOutcome::Removed),
                Ok((taquba::CancelOutcome::Requested, _)) => {
                    return Ok(CancelRunOutcome::Requested);
                }
                Ok((taquba::CancelOutcome::NotFound, _))
                | Err(taquba::Error::KvCompareFailed { .. }) => continue,
                Err(err) => return Err(err.into()),
            }
        }
    }

    /// Record a cancellation request for `reason` by `origin` on the run record
    /// of `run_id`. Returns the record's submission and the recorded request
    /// when the run is active, `None` otherwise. A run with a recorded request
    /// keeps the first request.
    pub(super) async fn request_cancel(
        &self,
        run_id: &RunId,
        reason: Option<String>,
        origin: CancelOrigin,
    ) -> Result<Option<(Submission, DurableCancelRequest)>> {
        let key = self.namespace.run(run_id);
        loop {
            let Some(current) = self.queue.view().kv_get(&key).await? else {
                return Ok(None);
            };
            let DurableRun::Active(mut record) = durable::decode(&current)? else {
                return Ok(None);
            };
            if let Some(request) = record.cancel_request.clone() {
                return Ok(Some((Submission::from(&record), request)));
            }
            let request = DurableCancelRequest {
                reason: reason.clone(),
                origin: origin.into(),
                requested_at_ms: self.clock.now_ms(),
            };
            record.cancel_request = Some(request.clone());
            let submission = Submission::from(&record);
            if self
                .queue
                .kv_compare_put(
                    &key,
                    Some(&current),
                    &durable::encode(&DurableRun::Active(record)),
                )
                .await?
            {
                return Ok(Some((submission, request)));
            }
        }
    }
}

/// A compare that requires `key` to contain `read`, or to be absent when `read`
/// is `None`.
fn compare_read(key: &[u8], read: Option<Vec<u8>>) -> KvCompare {
    match read {
        Some(value) => KvCompare::value(key, value),
        None => KvCompare::absent(key),
    }
}

/// The store of the cancel records, whose markers the memo sweep reads.
pub(crate) struct CancelStore {
    pub(crate) view: QueueView,
    pub(crate) namespace: Namespace,
}

impl Clearable for CancelStore {
    type Error = Error;

    /// A record of a later cancel supersedes the marker, also when it commits
    /// between the read and the removal.
    async fn clear(&self, run_id: &RunId, marked_at_ms: u64) -> Result<Cleared> {
        let key = self.namespace.cancel(run_id);
        let Some(read) = self.view.kv_get(&key).await? else {
            return Ok(Cleared::Superseded);
        };
        let record: DurableCancelRecord = durable::decode(&read)?;
        if record.marked_at_ms != marked_at_ms {
            return Ok(Cleared::Superseded);
        }
        Ok(Cleared::Removed {
            keys: vec![key.clone()],
            guard: Some(KvCompare::value(key, read.to_vec())),
        })
    }
}
