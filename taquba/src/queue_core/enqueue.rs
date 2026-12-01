//! The transitions of [`QueueCore`] that write a new job, or commit settlement
//! effects without a job transition.

use crate::effects::{PreparedEffects, PreparedJob};
use crate::error::Result;
use crate::queue::EnqueueResult;
use crate::queue_core::QueueCore;
use crate::txn::{Attempt, Durability, Transition};

impl QueueCore {
    /// Body of `commit_effects`: the transition over the prepared effects.
    pub(crate) async fn commit_effects(
        &self,
        mut prepared: PreparedEffects,
    ) -> Result<Vec<EnqueueResult>> {
        let offloads = self.offload(prepared.jobs_mut()).await?;
        let prepared = &prepared;
        let committed = self
            .transition(Durability::Awaited, offloads, || async move {
                let mut txn = self.begin()?;
                self.test_compares(&mut txn, prepared).await?;
                let results = self.stage_effects(&mut txn, prepared).await?;
                Ok(Attempt::Commit(txn, results))
            })
            .await?;
        Ok(committed.into_value())
    }

    /// Persist a prepared [`JobRecord`](crate::JobRecord) with its prepared
    /// `effects` in a single transaction, checking the dedup index and, for a
    /// caller-supplied id, the job index. Retries on transaction conflict.
    ///
    /// Returns [`EnqueueResult::AlreadyEnqueued`] without the effects if
    /// `job.dedup_key` is set and a pending or scheduled job with the same
    /// dedup key already exists. Returns
    /// [`Error::DuplicateJobId`](crate::Error::DuplicateJobId) if `id_override`
    /// was used and the id is already indexed. Otherwise writes the record, the
    /// job index, the dedup index (when set) and the effects, and returns
    /// [`EnqueueResult::New`] with the results of the effects' enqueues.
    ///
    /// The count changes of the effects are staged before the job, so a job
    /// that waits for a count reads the changed count.
    pub(crate) async fn write_job(
        &self,
        mut prepared: PreparedJob,
        mut effects: PreparedEffects,
    ) -> Result<(EnqueueResult, Vec<EnqueueResult>)> {
        let mut jobs = effects.jobs_mut();
        jobs.push(&mut prepared.job);
        let offloads = self.offload(jobs).await?;
        let timer = crate::obs::start();
        let (prepared, effects) = (&prepared, &effects);
        let written = self
            .transition(Durability::Awaited, offloads, || async move {
                let mut txn = self.begin()?;
                self.test_compares(&mut txn, effects).await?;
                self.stage_effect_counts(&mut txn, effects).await?;
                let id = match self.stage_job_writes(&mut txn, prepared).await? {
                    Ok(id) => id,
                    Err(existing) => {
                        let hit = (EnqueueResult::AlreadyEnqueued(existing), Vec::new());
                        return Ok(Attempt::Abort(hit));
                    }
                };
                let results = self.stage_effect_writes(&mut txn, effects).await?;
                Ok(Attempt::Commit(txn, (EnqueueResult::New(id), results)))
            })
            .await?;
        if let Transition::Committed(..) = &written {
            crate::obs::enqueue_committed(&prepared.job.queue, timer);
        }
        Ok(written.into_value())
    }
}
