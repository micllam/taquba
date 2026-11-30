//! The control transitions of [`QueueCore`]: the cancel of a job and the early
//! wake of a scheduled job.

use tracing::debug;

use crate::effects::PreparedEffects;
use crate::error::Result;
use crate::job::JobStatus;
use crate::keys::QueueName;
use crate::queue::{CancelOutcome, EnqueueResult, WaitOutcome, WakeOutcome};
use crate::queue_core::QueueCore;
use crate::txn::{Attempt, Durability, Offloads, Transition, Txn, get_indexed_job};

/// What moves a scheduled job to pending in [`stage_wake`].
pub(crate) enum Wake {
    /// A signal with its payload, which wakes only a job waiting for a signal
    /// and is stored on [`JobRecord::signal`](crate::JobRecord::signal).
    Signal(Vec<u8>),
    /// The count of the name reached zero, which wakes only a job waiting for
    /// that count.
    Count(String),
    /// An early wake, which wakes any scheduled job and leaves its record
    /// unchanged otherwise.
    Early,
}

/// Why [`stage_wake`] left a job unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotWoken {
    /// No job has the id.
    Missing,
    /// The job is not scheduled.
    Unscheduled,
    /// The wake is a signal or a count, and the job is not waiting for it.
    NoWait,
}

/// Stage the `wake` of the scheduled job `job_id` in `txn`, and return its
/// queue. The transition reads the record, so a wake and a concurrent
/// transition of the job conflict and one of the two retries against the
/// other's commit.
pub(crate) async fn stage_wake(
    txn: &mut Txn,
    job_id: &str,
    wake: Wake,
) -> Result<std::result::Result<QueueName, NotWoken>> {
    let Some((_, current_key, mut job)) = get_indexed_job(txn, job_id).await? else {
        return Ok(Err(NotWoken::Missing));
    };
    if job.status != JobStatus::Scheduled {
        return Ok(Err(NotWoken::Unscheduled));
    }
    match wake {
        Wake::Signal(payload) => {
            if !job.signal_wait {
                return Ok(Err(NotWoken::NoWait));
            }
            job.signal = Some(payload);
        }
        Wake::Count(name) => {
            if job.count_wait.as_deref() != Some(name.as_str()) {
                return Ok(Err(NotWoken::NoWait));
            }
        }
        Wake::Early => {}
    }
    txn.stage_to_pending(&current_key, &mut job)?;
    Ok(Ok(job.queue))
}

/// What [`stage_cancel`] staged for a job.
pub(crate) enum StagedCancel {
    /// The pending or scheduled job is removed.
    Removed,
    /// The cancellation of the claimed job is recorded on its record.
    Requested,
    /// The record of the claimed job of `queue` contains the cancellation
    /// already. Nothing is staged.
    AlreadyRequested { queue: QueueName, id: String },
    /// The job is missing, done or dead. Nothing is staged.
    NotFound,
}

impl StagedCancel {
    /// The outcome of the cancel for its caller.
    pub(crate) fn outcome(&self) -> CancelOutcome {
        match self {
            Self::Removed => CancelOutcome::Removed,
            Self::Requested | Self::AlreadyRequested { .. } => CancelOutcome::Requested,
            Self::NotFound => CancelOutcome::NotFound,
        }
    }
}

/// Stage the cancel of the job `job_id` in `txn`: the removal of a pending or
/// scheduled job, or the cancellation flag on the record of a claimed job. The
/// commit fires the lease tokens of the job's claims. The tokens of a removed
/// job fire as well, for a claim of the job that is staged and not yet
/// committed. The durable task settles the completion waiters of a removed job
/// and deletes its payload object. A claimed job reaches its waiters at its
/// settlement.
pub(crate) async fn stage_cancel(txn: &mut Txn, job_id: &str) -> Result<StagedCancel> {
    let Some((_, current_key, mut job)) = get_indexed_job(txn, job_id).await? else {
        return Ok(StagedCancel::NotFound);
    };
    Ok(match job.status {
        JobStatus::Pending | JobStatus::Scheduled => {
            txn.stage_remove(&current_key, &job)?;
            txn.stage_settle(&job.id, WaitOutcome::Cancelled);
            txn.note_cancelled(&job.queue, &job.id);
            debug!(job_id = %job.id, "pending/scheduled job cancelled");
            StagedCancel::Removed
        }
        JobStatus::Claimed if job.cancel_requested => StagedCancel::AlreadyRequested {
            queue: job.queue,
            id: job.id,
        },
        JobStatus::Claimed => {
            job.cancel_requested = true;
            txn.move_job(&current_key, &mut job)?;
            txn.note_cancelled(&job.queue, &job.id);
            debug!(job_id = %job.id, "claimed job cancellation requested");
            StagedCancel::Requested
        }
        JobStatus::Done | JobStatus::Dead => StagedCancel::NotFound,
    })
}

impl QueueCore {
    /// Cancel the job `id` and apply `prepared` with its removal, as
    /// [`Queue::cancel_with`](crate::Queue::cancel_with) documents.
    pub(crate) async fn cancel(
        &self,
        id: &str,
        mut prepared: PreparedEffects,
    ) -> Result<(CancelOutcome, Vec<EnqueueResult>)> {
        let offloads = self.offload(prepared.jobs_mut()).await?;
        let prepared = &prepared;
        let (staged, results) = self
            .transition(Durability::Awaited, offloads, || async move {
                let mut txn = self.begin()?;
                let staged = stage_cancel(&mut txn, id).await?;
                Ok(match staged {
                    StagedCancel::Removed => {
                        let results = self.stage_effects(&mut txn, prepared).await?;
                        Attempt::Commit(txn, (staged, results))
                    }
                    StagedCancel::Requested => Attempt::Commit(txn, (staged, Vec::new())),
                    StagedCancel::AlreadyRequested { .. } | StagedCancel::NotFound => {
                        Attempt::Abort((staged, Vec::new()))
                    }
                })
            })
            .await?
            .into_value();
        self.fire_requested(&staged);
        Ok((staged.outcome(), results))
    }

    /// Fire the lease tokens of a job whose record contains the cancellation
    /// already. The cancel that wrote the flag fires them at its commit, which
    /// can follow this call.
    pub(crate) fn fire_requested(&self, staged: &StagedCancel) {
        if let StagedCancel::AlreadyRequested { queue, id } = staged {
            self.lease_registry.cancel(queue, id);
        }
    }

    /// Move the scheduled job `id` to pending before its `run_at`, as
    /// [`Queue::wake_scheduled`](crate::Queue::wake_scheduled) documents.
    pub(crate) async fn wake_scheduled(&self, id: &str) -> Result<WakeOutcome> {
        let woken = self
            .transition(Durability::Awaited, Offloads::none(), || async move {
                let mut txn = self.begin()?;
                let staged = stage_wake(&mut txn, id, Wake::Early).await?;
                Ok(match staged {
                    Ok(queue) => Attempt::Commit(txn, queue),
                    Err(NotWoken::Missing) => Attempt::Abort(WakeOutcome::NotFound),
                    Err(_) => Attempt::Abort(WakeOutcome::NotScheduled),
                })
            })
            .await?;
        match woken {
            Transition::Committed(queue, _) => {
                debug!(job_id = %id, queue = %queue, "scheduled job woken");
                Ok(WakeOutcome::Woken)
            }
            Transition::Aborted(outcome) => Ok(outcome),
        }
    }
}
