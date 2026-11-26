//! The claim on a job: the value a worker settles a delivery with, and its
//! staged form before the claim's commit is durable.

use tokio_util::sync::CancellationToken;

use crate::job::JobRecord;
use crate::keys::{QueueName, claimed_key};
use crate::txn::Durable;

/// The identity of a claim: its queue, its job id and its claim id. The lease
/// registry orders its entries by this key, and the range of a job's entries
/// requires the field order.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ClaimKey {
    pub(crate) queue: QueueName,
    pub(crate) id: String,
    pub(crate) claim_id: u64,
}

impl ClaimKey {
    pub(crate) fn new(queue: &QueueName, id: &str, claim_id: u64) -> Self {
        Self {
            queue: queue.clone(),
            id: id.to_string(),
            claim_id,
        }
    }

    /// The key of the claim of `job`, a claimed record.
    pub(crate) fn of(job: &JobRecord) -> Self {
        let claim_id = job.claim_id.expect("a claimed record has a claim_id");
        Self::new(&job.queue, &job.id, claim_id)
    }

    /// The key of the claimed record in the store.
    pub(crate) fn record_key(&self) -> Vec<u8> {
        claimed_key(&self.queue, &self.id, self.claim_id)
    }
}

/// A held claim on a job: the record as it was delivered, the claim id that
/// identifies this delivery and the delivery's cancellation token.
///
/// The record is in its stored form, so its [`Payload`](crate::Payload) has the
/// bytes of an inline payload and the object name of an offloaded payload.
/// [`QueueView::payload`](crate::QueueView::payload) reads the payload of
/// either form.
///
/// Produced only by the `Queue::claim*` calls, and required by
/// [`Queue::ack`](crate::Queue::ack),
/// [`Queue::ack_with`](crate::Queue::ack_with),
/// [`Queue::nack`](crate::Queue::nack),
/// [`Queue::dead_letter`](crate::Queue::dead_letter) and
/// [`Queue::lease_handle`](crate::Queue::lease_handle). A [`JobRecord`] read
/// through [`QueueView::get_job`](crate::QueueView::get_job) or
/// [`QueueView::list_jobs`](crate::QueueView::list_jobs) therefore cannot
/// settle a delivery the caller does not hold.
///
/// Dereferences to the claimed [`JobRecord`], so a caller reads `claim.id` and
/// `claim.headers` directly.
///
/// Not [`Clone`]: a claim is the sole handle able to settle its delivery. The
/// record itself is reachable through [`Claim::job`] and [`Claim::into_job`].
#[derive(Debug)]
pub struct Claim {
    /// The claimed record, with its `claim_id`.
    job: JobRecord,
    cancel: CancellationToken,
}

/// A claim committed in memory and not yet delivered. Only
/// [`StagedClaim::into_claim`] makes it a [`Claim`], with the proof that its
/// commit is durable.
#[derive(Debug)]
pub(crate) struct StagedClaim {
    /// The claimed record, with its `claim_id`.
    job: JobRecord,
    cancel: CancellationToken,
}

impl StagedClaim {
    /// Stage the claimed record `job`, which must have a `claim_id`.
    pub(crate) fn new(job: JobRecord, cancel: CancellationToken) -> Self {
        debug_assert!(job.claim_id.is_some(), "a claimed record has a claim_id");
        StagedClaim { job, cancel }
    }

    pub(crate) fn job(&self) -> &JobRecord {
        &self.job
    }

    /// The claim for delivery to a worker, once `_durable` shows that the
    /// claim's commit is durable.
    pub(crate) fn into_claim(self, _durable: &Durable) -> Claim {
        Claim {
            job: self.job,
            cancel: self.cancel,
        }
    }
}

impl Claim {
    pub(crate) fn key(&self) -> ClaimKey {
        ClaimKey::of(&self.job)
    }

    /// The delivery's cooperative cancellation token, fired by
    /// [`Queue::cancel`](crate::Queue::cancel) while this claim is live, and
    /// already fired when the job was re-claimed with
    /// [`JobRecord::cancel_requested`] persisted.
    ///
    /// A caller can `select!` on it to stop early and settle the job as usual.
    /// The token is in-process state and is not persisted.
    pub fn cancel_token(&self) -> &CancellationToken {
        &self.cancel
    }

    /// The claimed job.
    pub fn job(&self) -> &JobRecord {
        &self.job
    }

    /// Consume the claim and return its record.
    ///
    /// Settlement requires the claim, so the delivery cannot be settled after
    /// the call. The job returns to the queue when its lease expires.
    pub fn into_job(self) -> JobRecord {
        self.job
    }
}

impl std::ops::Deref for Claim {
    type Target = JobRecord;

    fn deref(&self) -> &JobRecord {
        &self.job
    }
}
