//! The settlement transitions of [`QueueCore`]: the end of a claim and the
//! revival of a dead job.

use tracing::debug;

use crate::claim::ClaimKey;
use crate::effects::PreparedEffects;
use crate::error::{Error, Result};
use crate::history::{AttemptOutcome, JobAttempt, append_attempt};
use crate::job::{JobRecord, JobStatus};
use crate::queue_core::QueueCore;
use crate::txn::{Attempt, ClaimEnd, Durability, Ended, Offloads, get_indexed_job};

impl QueueCore {
    /// The settlement of the claim `key`, durable on return. The payloads of
    /// `prepared` are offloaded once, and [`Self::end_claim`] chooses the
    /// transition with `end_for` and stages the effects of a terminal
    /// transition. Fails with [`Error::ClaimLost`] when the claim has ended.
    pub(crate) async fn settle_claim<'e>(
        &self,
        key: &ClaimKey,
        mut prepared: PreparedEffects,
        end_for: impl Fn(&JobRecord, u64) -> ClaimEnd<'e>,
    ) -> Result<Ended> {
        let offloads = self.offload(prepared.jobs_mut()).await?;
        let ended = self
            .end_claim(key, Durability::Awaited, &prepared, offloads, end_for)
            .await?;
        ended.map(|(ended, _)| ended).ok_or(Error::ClaimLost)
    }

    /// Move the dead-letter job `id` back to pending with a reset attempt
    /// count, as [`Queue::requeue_dead_job`](crate::Queue::requeue_dead_job)
    /// documents.
    pub(crate) async fn requeue_dead_job(&self, id: &str) -> Result<()> {
        let job: JobRecord = self
            .transition(Durability::Awaited, Offloads::none(), || async move {
                let mut txn = self.begin()?;
                let Some((_, current_key, mut job)) = get_indexed_job(&txn, id).await? else {
                    return Err(Error::JobNotFound(id.to_string()));
                };
                if job.status != JobStatus::Dead {
                    return Err(Error::InvalidState);
                }
                job.attempts = 0;
                job.last_error = None;
                job.claimed_at = None;
                job.failed_at = None;
                // Revival clears any prior cancel request: the operator chose
                // to start this job afresh.
                job.cancel_requested = false;
                txn.stage_to_pending(&current_key, &mut job)?;
                // The history is kept across the revival. The marker separates
                // entries recorded before it from the reset attempt counter.
                append_attempt(
                    &txn,
                    &job.id,
                    &JobAttempt {
                        attempt: 0,
                        claimed_at: None,
                        recorded_at: self.now_ms(),
                        outcome: AttemptOutcome::Requeued,
                        error: None,
                    },
                )?;
                Ok(Attempt::Commit(txn, job))
            })
            .await?
            .into_value();
        debug!(queue = %job.queue, job_id = %job.id, "dead job re-queued");
        Ok(())
    }
}
