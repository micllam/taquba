//! Transaction helpers shared by the queue, reaper and scheduler.
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use slatedb::{DbTransaction, ErrorKind, IsolationLevel, WriteBatch};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::claim::ClaimKey;
use crate::claim_cursor::ClaimScanStart;
use crate::committer::{AtCommit, Write};
use crate::completion::CompletionWaiters;
use crate::durable_log::{DurableEffect, Resolution};
use crate::effects::PreparedEffects;
use crate::error::{Error, Result};
use crate::expiry::ExpiryIndex;
use crate::history::{AttemptOutcome, JobAttempt, append_attempt};
use crate::inbox::record::StagedRecord;
use crate::job::{JobRecord, JobStatus, Payload};
use crate::keys::{
    KeyTag, QueueName, attempt_history_key, dedup_index_key, inbox_expiry_key, inbox_record_key,
    job_index_key,
};
use crate::lease_registry::LeaseRegistry;
use crate::queue::{EnqueueResult, WaitOutcome};
use crate::queue_core::QueueCore;
use crate::stats::update_stats;

/// A store transaction that notes, for every job record and expiry entry it
/// writes and every job it enqueues, the process state that the commit updates.
/// [`QueueCore::commit`] applies the notes once the transaction commits. A
/// transaction that is dropped, rolled back or in conflict discards them.
///
/// The transaction counts the state change of every job it inserts, moves or
/// removes. [`QueueCore::commit`] writes the counters in the commit.
pub(crate) struct Txn {
    txn: DbTransaction,
    notes: CommitNotes,
    /// The change of each counter, by queue and state.
    stats: HashMap<(QueueName, JobStatus), i64>,
    /// The consequences that apply once the commit is durable, which the commit
    /// passes to the [`DurableLog`](crate::durable_log::DurableLog).
    effects: Vec<DurableEffect>,
    /// The payload objects of the offloaded records that the transaction
    /// inserts. A commit makes these objects live.
    offloaded: Vec<String>,
    /// The lease entries of the claims that the transaction stages.
    staged_leases: StagedLeases,
    /// The registry of the marks of the terminal transitions.
    waiters: Arc<CompletionWaiters>,
}

/// The lease entries of the claims that a [`Txn`] stages, each without an
/// expiry. A drop removes the entries, so a transaction that does not commit
/// leaves the lease registry as it found it.
struct StagedLeases {
    registry: LeaseRegistry,
    claims: Vec<ClaimKey>,
}

impl StagedLeases {
    /// Keep the entries: the store applied the claims, or it can have applied
    /// them.
    fn keep(mut self) {
        self.claims.clear();
    }
}

impl Drop for StagedLeases {
    fn drop(&mut self) {
        for claim in &self.claims {
            self.registry.remove(claim);
        }
    }
}

/// The payload objects that an operation wrote for the records of a transition,
/// from [`QueueCore::offload`]. [`QueueCore::transition`] deletes each object
/// that its commit does not make live.
#[derive(Default)]
pub(crate) struct Offloads(Vec<String>);

impl Offloads {
    /// The offloads of an operation that does not write a payload object.
    pub(crate) fn none() -> Self {
        Self::default()
    }

    /// Record the object `payload_ref`, written for a record.
    pub(crate) fn push(&mut self, payload_ref: String) {
        self.0.push(payload_ref);
    }

    /// Keep the objects of `live`, which a commit wrote into its records.
    fn keep(&mut self, live: &[String]) {
        self.0.retain(|payload_ref| !live.contains(payload_ref));
    }

    /// Take the objects that no record contains.
    pub(crate) fn take(&mut self) -> Vec<String> {
        std::mem::take(&mut self.0)
    }
}

/// The process state that the writes of a [`Txn`] update.
#[derive(Default)]
struct CommitNotes {
    /// Per queue, the smallest pending key written and the count of pending
    /// records written, for the claim cursor.
    pending: BTreeMap<QueueName, (Vec<u8>, usize)>,
    /// The scan of a claim transaction, for the claim cursor.
    claimed_scan: Option<ClaimedScan>,
    /// The earliest `run_at` of a scheduled record written.
    scheduled: Option<u64>,
    /// The earliest `completed_at` of a done record written.
    done: Option<u64>,
    /// The expiry entries written, for the bounds of their indexes.
    expiry: Vec<(ExpiryIndex, u64)>,
    /// The new jobs, as their queue and id, for the enqueue counter.
    enqueued: Vec<(QueueName, String)>,
    /// The earliest `applied_at` of an inbox record written.
    inbox: Option<u64>,
    /// The claims that the transaction ends, whose lease entries the commit
    /// removes.
    ended_claims: Vec<ClaimKey>,
    /// The jobs whose cancellation the transaction writes, as their queue and
    /// id. The commit fires the token of each of their claims.
    cancelled: Vec<(QueueName, String)>,
}

/// The scan of a claim transaction: the cursor state that the scan began with
/// and the last pending key that the transaction claims.
pub(crate) struct ClaimedScan {
    pub(crate) queue: QueueName,
    pub(crate) last_key: Bytes,
    pub(crate) scan: ClaimScanStart,
    /// Whether the scan ended without filling the batch.
    pub(crate) drained: bool,
}

impl Deref for Txn {
    type Target = DbTransaction;

    fn deref(&self) -> &DbTransaction {
        &self.txn
    }
}

impl Txn {
    /// Write the new job `job` and its index entry, and note it for the enqueue
    /// counter.
    pub(crate) fn insert_job(&mut self, job: &JobRecord) -> Result<()> {
        self.put_job(&job.stored_key(), job)?;
        if let Payload::Offloaded(payload_ref) = &job.payload {
            self.offloaded.push(payload_ref.clone());
        }
        self.count_move(&job.queue, None, Some(job.status));
        self.notes
            .enqueued
            .push((job.queue.clone(), job.id.clone()));
        Ok(())
    }

    /// Move `job` from its record at `from` to its record at
    /// [`JobRecord::stored_key`], and repoint its index entry to that key. A
    /// job that leaves the scheduled state leaves its signal wait and its count
    /// wait, and a job that leaves the claimed state leaves its claim id.
    pub(crate) fn move_job(&mut self, from: &[u8], job: &mut JobRecord) -> Result<()> {
        if job.status != JobStatus::Scheduled {
            job.signal_wait = false;
            job.count_wait = None;
        }
        if job.status != JobStatus::Claimed {
            job.claim_id = None;
        }
        let key = job.stored_key();
        if from == key.as_slice() {
            // The index entry already points to the key.
            self.txn.put(&key, job.stored_bytes())?;
            self.note_written(job, &key);
            return Ok(());
        }
        self.txn.delete(from)?;
        self.put_job(&key, job)?;
        self.count_move(&job.queue, Some(key_status(from)), Some(job.status));
        Ok(())
    }

    /// Stage the removal of a job's last record, stored at `key`: the record,
    /// its job index entry, its attempt history and, when the job has a dedup
    /// key, the dedup index entry. A `job` in the done state counts a
    /// completion. Every path that removes a job's last record stages it here,
    /// so the history shares the record's lifetime by construction. The payload
    /// object of an offloaded record is deleted once the commit is durable.
    pub(crate) fn stage_remove(&mut self, key: &[u8], job: &JobRecord) -> Result<()> {
        if let Payload::Offloaded(payload_ref) = &job.payload {
            self.effects.push(DurableEffect::DeleteObject {
                payload_ref: payload_ref.clone(),
            });
        }
        self.txn.delete(key)?;
        self.txn.delete(job_index_key(&job.id))?;
        self.txn.delete(attempt_history_key(&job.id))?;
        if let Some(dedup_key) = &job.dedup_key {
            self.txn.delete(dedup_index_key(&job.queue, dedup_key))?;
        }
        let completed = (job.status == JobStatus::Done).then_some(JobStatus::Done);
        self.count_move(&job.queue, Some(key_status(key)), completed);
        Ok(())
    }

    /// Mark the terminal transition of the job `id`, and deliver `outcome` to
    /// its completion waiters once the commit is durable. A transaction that
    /// does not become durable ends the mark without a settlement.
    pub(crate) fn stage_settle(&mut self, id: &str, outcome: WaitOutcome) {
        let mark = self.waiters.mark(id);
        self.effects.push(DurableEffect::Settle { mark, outcome });
    }

    /// Insert the lease entry of the staged claim `claim` with its token
    /// `cancel`, without an expiry. A cancel that races the commit therefore
    /// finds the token. The entry is removed when the claim does not commit.
    /// The lease of `lease` starts once the commit is durable.
    pub(crate) fn stage_lease(
        &mut self,
        claim: ClaimKey,
        cancel: CancellationToken,
        lease: Duration,
    ) {
        let leases = &mut self.staged_leases;
        leases.registry.insert_pending(claim.clone(), cancel);
        leases.claims.push(claim.clone());
        self.effects
            .push(DurableEffect::StartLease { claim, lease });
    }

    /// Note the cancellation of the job `id` of `queue`, written in this
    /// transaction. The commit fires the token of each claim of the job.
    pub(crate) fn note_cancelled(&mut self, queue: &QueueName, id: &str) {
        self.notes.cancelled.push((queue.clone(), id.to_string()));
    }

    /// Note the scan of this claim transaction. The commit advances the claim
    /// cursor past the last claimed key.
    pub(crate) fn note_claim_scan(&mut self, claimed: ClaimedScan) {
        self.notes.claimed_scan = Some(claimed);
    }

    /// Note the entry of `index` at `at_ms`, written in this transaction.
    pub(crate) fn note_expiry_entry(&mut self, index: &ExpiryIndex, at_ms: u64) {
        self.notes.expiry.push((index.clone(), at_ms));
    }

    /// Write the inbox record `record` and its expiry entry, and note the
    /// record for the bound of the inbox expiry key space.
    pub(crate) fn stage_inbox_record(&mut self, record: &StagedRecord) -> Result<()> {
        let (queue, id) = (&record.queue, record.id.as_str());
        self.txn.put(inbox_record_key(queue, id), &record.bytes)?;
        self.txn.put(
            inbox_expiry_key(record.applied_at_ms, queue, id),
            Vec::new(),
        )?;
        let at = record.applied_at_ms;
        self.notes.inbox = Some(self.notes.inbox.map_or(at, |b| b.min(at)));
        Ok(())
    }

    /// Write `job` at `key`, repoint its index entry to that key and note the
    /// record for the commit.
    fn put_job(&mut self, key: &[u8], job: &JobRecord) -> Result<()> {
        self.txn.put(key, job.stored_bytes())?;
        self.txn.put(job_index_key(&job.id), key)?;
        self.note_written(job, key);
        Ok(())
    }

    /// Count the move of a job of `queue` from the state `from` to the state
    /// `to`, where `None` is the absence of a record. The `Done` counter counts
    /// completions: a job that enters the done state increments it with or
    /// without a record. A job that leaves the done state does not decrement
    /// it.
    fn count_move(&mut self, queue: &QueueName, from: Option<JobStatus>, to: Option<JobStatus>) {
        if from == to {
            return;
        }
        if let Some(from) = from.filter(|from| *from != JobStatus::Done) {
            *self.stats.entry((queue.clone(), from)).or_default() -= 1;
        }
        if let Some(to) = to {
            *self.stats.entry((queue.clone(), to)).or_default() += 1;
        }
    }

    /// Note the record `job`, written at `key`, for the commit.
    fn note_written(&mut self, job: &JobRecord, key: &[u8]) {
        let notes = &mut self.notes;
        let earliest = |bound: &mut Option<u64>, at: Option<u64>| {
            if let Some(at) = at {
                *bound = Some(bound.map_or(at, |b| b.min(at)));
            }
        };
        match job.status {
            JobStatus::Pending => {
                let (min_key, count) = notes
                    .pending
                    .entry(job.queue.clone())
                    .or_insert_with(|| (key.to_vec(), 0));
                if key < min_key.as_slice() {
                    *min_key = key.to_vec();
                }
                *count += 1;
            }
            JobStatus::Scheduled => earliest(&mut notes.scheduled, job.run_at),
            JobStatus::Done => earliest(&mut notes.done, job.completed_at),
            JobStatus::Claimed | JobStatus::Dead => {}
        }
    }
}

/// The state of the job record stored at `key`.
fn key_status(key: &[u8]) -> JobStatus {
    KeyTag::of(key)
        .and_then(KeyTag::job_status)
        .expect("a job record key")
}

/// Resolve a job id through its index entry within `txn`: returns the index
/// key, the record's current key and the decoded record, or `None` when the id
/// is not indexed or the indexed key does not have a record.
pub(crate) async fn get_indexed_job(
    txn: &DbTransaction,
    id: &str,
) -> Result<Option<(Vec<u8>, Bytes, JobRecord)>> {
    let index_key = job_index_key(id);
    let Some(current_key) = txn.get(&index_key).await? else {
        return Ok(None);
    };
    let Some(bytes) = txn.get(&current_key).await? else {
        return Ok(None);
    };
    let job = JobRecord::decode(&current_key, &bytes)?;
    Ok(Some((index_key, current_key, job)))
}

/// The key and the record of the claim `claim` while the claim is live, or
/// `None` once it has ended. The claimed record joins the read set of `txn`, so
/// a commit that ends the claim before `txn` commits fails `txn` with a
/// conflict. The claimed key contains the claim id, so the record exists only
/// while the claim is live, and a settlement after a requeue, a reap or a
/// re-claim does not find it. A renewal changes neither the claim id nor the
/// record, so a claim held across a renewal still settles.
///
/// A settlement that writes a record must base it on the returned record, which
/// includes changes committed during the claim (a cancel's `cancel_requested`
/// flag). The claim's own copy predates them.
async fn find_claim(txn: &DbTransaction, claim: &ClaimKey) -> Result<Option<(Vec<u8>, JobRecord)>> {
    let key = claim.record_key();
    txn.mark_read([&key])?;
    let Some(raw) = txn.get(&key).await? else {
        return Ok(None);
    };
    let job = JobRecord::decode(&key, &raw)?;
    Ok(Some((key, job)))
}

/// Whether a commit waits for its WAL flush before returning.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Durability {
    /// The commit returns once the write is durable.
    Awaited,
    /// The commit returns once the write is applied in memory. A transition
    /// committed this way must be redone on recovery when the flush is lost.
    Deferred,
}

/// Outcome of a commit that reached the store. An error of
/// [`QueueCore::commit`] means that the store did not apply the transaction.
pub(crate) enum Commit {
    /// The transaction committed, with the state of its WAL flush.
    Committed(Flush),
    /// Another transaction committed a conflicting write, and the caller
    /// retries against fresh state. The store did not apply the transaction.
    Conflict,
    /// The store closed during the commit or before the awaited flush. The
    /// transaction can be applied, and a final flush can make it durable.
    Unknown(Error),
}

/// The WAL flush of a committed transaction, which only the committer creates
/// and the durable task resolves. The flush is outstanding while the receiver
/// is present. It is complete when the transaction wrote nothing or its commit
/// awaited the flush.
pub(crate) struct Flush(Option<oneshot::Receiver<Resolution>>);

impl Flush {
    /// Wait until the writes are durable, and return the proof. The durable
    /// task has applied the durable effects of the commit by then. Fails with
    /// the store's error when the store closes first, including a fence by a
    /// second writer. The commit can still be durable after that error.
    pub(crate) async fn wait(self) -> Result<Durable> {
        let Some(resolution) = self.0 else {
            return Ok(Durable(()));
        };
        match resolution.await {
            Ok(resolution) => resolution,
            // The durable task ended with the queue.
            Err(_) => Err(slatedb::Error::closed(
                "the queue ended before the commit was durable".to_string(),
                slatedb::CloseReason::Clean,
            )
            .into()),
        }
    }
}

/// The proof that the writes of a commit are durable, which only the durable
/// task and a [`Flush`] without a write create.
#[derive(Debug)]
pub(crate) struct Durable(());

impl Durable {
    /// The proof of the durable task, for an entry at or below the durable
    /// sequence number of the store.
    pub(crate) fn proof() -> Self {
        Durable(())
    }
}

/// The decision of one attempt of a body run by [`QueueCore::transition`].
#[expect(
    clippy::large_enum_variant,
    reason = "an attempt lives for one commit, and a boxed transaction adds an allocation to each"
)]
pub(crate) enum Attempt<C, A = C> {
    /// Commit the transaction, then return the value.
    Commit(Txn, C),
    /// Return the value without a commit. The body drops its transaction, which
    /// rolls it back.
    Abort(A),
}

/// The end of a [`QueueCore::transition`].
pub(crate) enum Transition<C, A = C> {
    /// The body committed, with its value and the flush of the commit.
    Committed(C, Flush),
    /// The body aborted with this value, without a write.
    Aborted(A),
}

impl<T> Transition<T, T> {
    /// The value of the body, whether it committed or aborted.
    pub(crate) fn into_value(self) -> T {
        match self {
            Self::Committed(value, _) | Self::Aborted(value) => value,
        }
    }
}

impl QueueCore {
    /// Begin a `Snapshot` transaction of the store.
    pub(crate) fn begin(&self) -> Result<Txn> {
        Ok(Txn {
            txn: self.db.begin(IsolationLevel::Snapshot)?,
            notes: CommitNotes::default(),
            stats: HashMap::new(),
            effects: Vec::new(),
            offloaded: Vec::new(),
            staged_leases: StagedLeases {
                registry: self.lease_registry.clone(),
                claims: Vec::new(),
            },
            waiters: self.completion_waiters.clone(),
        })
    }

    /// Commit `txn` through the committer and, for [`Durability::Awaited`],
    /// wait for the flush of the commit. A caller dropped before the committer
    /// takes the transaction leaves the store as it was. Once the committer has
    /// taken it, the commit runs to its end with its consequences, and a
    /// dropped caller loses only the outcome and the enqueue counter.
    pub(crate) async fn commit(&self, mut txn: Txn, durability: Durability) -> Result<Commit> {
        let enqueued = std::mem::take(&mut txn.notes.enqueued);
        let flush = match self.committer.commit(Write::Txn(txn)).await? {
            Commit::Committed(flush) => flush,
            other => return Ok(other),
        };
        count_enqueued(&enqueued);
        Ok(match durability {
            Durability::Deferred => Commit::Committed(flush),
            Durability::Awaited => match flush.wait().await {
                Ok(_) => Commit::Committed(Flush(None)),
                Err(e) => Commit::Unknown(e),
            },
        })
    }

    /// Commit `batch` through the committer and wait for its flush. A caller
    /// dropped before the committer takes the batch leaves the store as it was,
    /// and one dropped after it does not stop the commit. An error after the
    /// committer has taken the batch leaves its outcome unknown.
    pub(crate) async fn write(&self, batch: WriteBatch) -> Result<()> {
        match self.committer.commit(Write::Batch(batch)).await? {
            Commit::Committed(flush) => flush.wait().await.map(drop),
            Commit::Unknown(e) => Err(e),
            Commit::Conflict => unreachable!("a batch commits without a snapshot"),
        }
    }
}

impl QueueCore {
    /// Commit `batch` in the committer, and enter it in the durable log under
    /// the sequence number of the commit, without durable effects.
    pub(crate) async fn commit_batch(
        &self,
        at_commit: &AtCommit,
        batch: WriteBatch,
    ) -> Result<Commit> {
        let handle = match self.db.write(batch).await {
            Ok(handle) => handle,
            // The store rejects the batch before it applies a write.
            Err(e) if e.kind() == ErrorKind::Invalid => return Err(e.into()),
            Err(e) => return Ok(Commit::Unknown(e.into())),
        };
        let resolution = self.durable.push(at_commit, handle.seqnum(), Vec::new());
        Ok(Commit::Committed(Flush(Some(resolution))))
    }

    /// Write the counters of `txn`, commit it and apply its consequences, in
    /// the committer. The call applies the notes of `txn`: it updates the claim
    /// cursor and the time bounds for its writes, removes the lease entry of
    /// each claim that it ended and fires the tokens of each job that it
    /// cancelled. The durable effects of `txn` then enter the durable log under
    /// the sequence number of the commit. The call does not have an await point
    /// after the commit.
    pub(crate) async fn commit_txn(&self, at_commit: &AtCommit, txn: Txn) -> Result<Commit> {
        let Txn {
            txn,
            notes,
            stats,
            effects,
            offloaded: _,
            staged_leases,
            waiters: _,
        } = txn;
        for ((queue, status), delta) in &stats {
            if *delta != 0 {
                update_stats(&txn, queue, *status, *delta)?;
            }
        }
        // A return before the commit, a conflict and a rejection drop
        // `staged_leases`, which removes the entries of the staged claims. Each
        // return without a push to the durable log drops `effects`, which ends
        // each mark without a settlement.
        let handle = match txn.commit().await {
            Ok(handle) => handle,
            Err(e) => {
                return match e.kind() {
                    ErrorKind::Transaction => Ok(Commit::Conflict),
                    // The store rejects the batch before it applies a write.
                    // Its writer continues after a refused merge operand and
                    // ends after an `InvalidClockTick`.
                    ErrorKind::Invalid => Err(e.into()),
                    _ => {
                        staged_leases.keep();
                        Ok(Commit::Unknown(e.into()))
                    }
                };
            }
        };
        staged_leases.keep();
        #[cfg(test)]
        self.durable.panics.hit("committer");
        for claim in &notes.ended_claims {
            self.lease_registry.remove(claim);
        }
        for (queue, id) in &notes.cancelled {
            self.lease_registry.cancel(queue, id);
        }
        if let Some(claimed) = notes.claimed_scan {
            let cursor = &self.claim_cursor;
            cursor.advance(at_commit, &claimed.queue, claimed.last_key, &claimed.scan);
            if claimed.drained {
                cursor.mark_empty(&claimed.queue, &claimed.scan);
            }
        }
        for (queue, (min_key, count)) in &notes.pending {
            self.claim_cursor
                .note_pending_inserts(at_commit, queue, min_key, *count);
        }
        if let Some(run_at) = notes.scheduled {
            self.scheduled_bound.lower(at_commit, run_at);
        }
        if let Some(completed_at) = notes.done {
            self.done_bound.lower(at_commit, completed_at);
        }
        for (index, at_ms) in &notes.expiry {
            index.written(at_commit, *at_ms);
        }
        if let (Some(applied_at), Some(inbox)) = (notes.inbox, &self.inbox) {
            inbox.bound.lower(at_commit, applied_at);
        }
        // The durable effects enter the log after the notes, so the durable
        // task applies them to the process state that the notes left.
        Ok(Commit::Committed(match handle {
            Some(handle) => Flush(Some(self.durable.push(at_commit, handle.seqnum(), effects))),
            None => {
                debug_assert!(effects.is_empty(), "a durable effect follows a write");
                Flush(None)
            }
        }))
    }
}

/// Count the jobs of `enqueued` in the enqueue counter of their queues.
fn count_enqueued(enqueued: &[(QueueName, String)]) {
    let mut counts: BTreeMap<&QueueName, u64> = BTreeMap::new();
    for (queue, id) in enqueued {
        *counts.entry(queue).or_default() += 1;
        debug!(queue = %queue, job_id = %id, "job enqueued");
    }
    for (queue, count) in counts {
        crate::obs::enqueued(queue, count);
    }
}

impl Txn {
    /// The payload objects of the offloaded records that the transaction
    /// inserts.
    pub(crate) fn offloaded(&self) -> &[String] {
        &self.offloaded
    }
}

impl QueueCore {
    /// Offload the oversized payloads of `jobs`, in order, before the
    /// transaction that writes their records. Returns the objects written,
    /// which the caller passes to [`Self::transition`]. On a failure the call
    /// deletes each object that it wrote.
    pub(crate) async fn offload(&self, jobs: Vec<&mut JobRecord>) -> Result<Offloads> {
        let mut offloads = Offloads::none();
        for job in jobs {
            match self.payload_store.offload(job).await {
                Ok(Some(payload_ref)) => offloads.push(payload_ref),
                Ok(None) => {}
                Err(err) => {
                    self.payload_store.delete_all(offloads.take()).await;
                    return Err(err);
                }
            }
        }
        Ok(offloads)
    }

    /// Run `body` until its commit does not conflict, and return its value with
    /// the flush of the commit. `body` begins a transaction, stages its writes
    /// and returns the transaction with its decision, so its future does not
    /// borrow from the call and is `Send` wherever its captures are. A
    /// [`Commit::Conflict`] runs `body` again against fresh state. An
    /// [`Attempt::Abort`] ends the call with [`Transition::Aborted`].
    ///
    /// `offloads` are the payload objects written for the records of `body`.
    /// The call ends with one of three outcomes:
    ///
    /// - **Committed.** The objects that the commit wrote into its records
    ///   stay, and the call deletes the others.
    /// - **Not committed.** After an abort or an error before the commit, the
    ///   call deletes every object.
    /// - **Unknown.** After a [`Commit::Unknown`], every object stays, because
    ///   the record of each can still become durable.
    ///
    /// An awaited transition that ends without a commit, by an abort or an
    /// error of `body`, returns once the state that `body` read is durable.
    pub(crate) async fn transition<C, A, F, Fut>(
        &self,
        durability: Durability,
        mut offloads: Offloads,
        body: F,
    ) -> Result<Transition<C, A>>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<Attempt<C, A>>>,
    {
        let ended = self.attempt(durability, &mut offloads, body).await;
        let unreferenced = offloads.take();
        if !unreferenced.is_empty() {
            self.payload_store.delete_all(unreferenced).await;
        }
        ended
    }

    /// Wait, for an awaited transition, until the state of a fresh snapshot is
    /// durable. The snapshot follows the read of the transition, so its state
    /// contains what the transition read.
    pub(crate) async fn await_read(&self, durability: Durability) -> Result<()> {
        if matches!(durability, Durability::Awaited) {
            let seq = self.db.begin(IsolationLevel::Snapshot)?.seqnum();
            self.wait_durable(seq).await?;
        }
        Ok(())
    }

    /// The loop of [`Self::transition`]. On return, `offloads` has the objects
    /// that no record can contain.
    async fn attempt<C, A, F, Fut>(
        &self,
        durability: Durability,
        offloads: &mut Offloads,
        body: F,
    ) -> Result<Transition<C, A>>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<Attempt<C, A>>>,
    {
        loop {
            let attempt = match body().await {
                Ok(attempt) => attempt,
                Err(err) => {
                    self.await_read(durability).await?;
                    return Err(err);
                }
            };
            let (txn, value) = match attempt {
                Attempt::Abort(value) => {
                    self.await_read(durability).await?;
                    return Ok(Transition::Aborted(value));
                }
                Attempt::Commit(txn, value) => (txn, value),
            };
            let live = txn.offloaded.clone();
            match self.commit(txn, durability).await? {
                Commit::Committed(flush) => {
                    offloads.keep(&live);
                    return Ok(Transition::Committed(value, flush));
                }
                Commit::Conflict => {
                    debug!("transaction conflict, retrying against fresh state");
                }
                Commit::Unknown(err) => {
                    offloads.take();
                    return Err(err);
                }
            }
        }
    }

    /// End the claim `key` with the transition that `end_for` chooses from the
    /// stored record and the current time. A terminal transition stages
    /// `effects` in the same transaction. Returns `None` when the claim has
    /// ended, without a write.
    ///
    /// The record is read inside the transaction, so it includes a change
    /// committed during the claim, such as the flag of a cancel. The claimed
    /// key contains the claim id, so a claim that a settlement, the reaper or a
    /// new claim has ended does not have a record.
    pub(crate) async fn end_claim<'e>(
        &self,
        key: &ClaimKey,
        durability: Durability,
        effects: &PreparedEffects,
        offloads: Offloads,
        end_for: impl Fn(&JobRecord, u64) -> ClaimEnd<'e>,
    ) -> Result<Option<(Ended, Flush)>> {
        let end_for = &end_for;
        let ended = self
            .transition(durability, offloads, || async move {
                let mut txn = self.begin()?;
                let Some((from, mut job)) = find_claim(&txn, key).await? else {
                    return Ok(Attempt::Abort(()));
                };
                let now = self.now_ms();
                let end = end_for(&job, now);
                let terminal = end.is_terminal();
                if terminal {
                    self.test_compares(&mut txn, effects).await?;
                }
                txn.stage_claim_end(&from, &mut job, &end, now)?;
                let results = if terminal {
                    Some(self.stage_effects(&mut txn, effects).await?)
                } else {
                    None
                };
                let ended = Ended {
                    queue: job.queue,
                    id: job.id,
                    terminal,
                    results,
                };
                Ok(Attempt::Commit(txn, ended))
            })
            .await?;
        Ok(match ended {
            Transition::Committed(ended, flush) => Some((ended, flush)),
            Transition::Aborted(()) => None,
        })
    }
}

/// The committed end of a claim, from [`QueueCore::end_claim`].
pub(crate) struct Ended {
    pub(crate) queue: QueueName,
    pub(crate) id: String,
    /// Whether the transition ended the job.
    pub(crate) terminal: bool,
    /// The enqueue results of the effects, or `None` when the transition was
    /// not terminal and discarded them.
    pub(crate) results: Option<Vec<EnqueueResult>>,
}

/// The transition that ends a claim, chosen by the settling path from the
/// stored record read inside its transaction.
pub(crate) enum ClaimEnd<'a> {
    /// The job completed. With `keep` a done record is written. Otherwise the
    /// record, its index entry and its attempt history are removed.
    Done { keep: bool },
    /// The job returns to the queue: to pending immediately, or to the
    /// scheduled key space when `run_at` is set. `error`, when present, is
    /// recorded on the job and in its attempt history.
    Retry {
        run_at: Option<u64>,
        outcome: AttemptOutcome,
        error: Option<&'a str>,
    },
    /// The job is dead-lettered.
    Dead { error: &'a str },
}

impl ClaimEnd<'_> {
    /// Whether the transition ends the job, which every transition except a
    /// retry does.
    pub(crate) fn is_terminal(&self) -> bool {
        !matches!(self, Self::Retry { .. })
    }
}

impl Txn {
    /// Move `job` from its record at `from` into the pending key space.
    pub(crate) fn stage_to_pending(&mut self, from: &[u8], job: &mut JobRecord) -> Result<()> {
        job.status = JobStatus::Pending;
        job.run_at = None;
        self.move_job(from, job)
    }

    /// Stage the transition that ends the claim of `job`, the claimed record
    /// stored at `from`. On return `job` is the record as written. The commit
    /// removes the lease entry of the claim. A terminal transition delivers the
    /// record to the completion waiters of the job once the commit is durable.
    pub(crate) fn stage_claim_end(
        &mut self,
        from: &[u8],
        job: &mut JobRecord,
        end: &ClaimEnd<'_>,
        now: u64,
    ) -> Result<()> {
        self.notes.ended_claims.push(ClaimKey::of(job));
        match *end {
            ClaimEnd::Done { keep } => {
                job.status = JobStatus::Done;
                job.completed_at = Some(now);
                if keep {
                    append_attempt(
                        self,
                        &job.id,
                        &JobAttempt {
                            attempt: job.attempts,
                            claimed_at: job.claimed_at,
                            recorded_at: now,
                            outcome: AttemptOutcome::Completed,
                            error: None,
                        },
                    )?;
                    self.move_job(from, job)?;
                } else {
                    self.stage_remove(from, job)?;
                }
                self.stage_settle(&job.id, WaitOutcome::Done(Box::new(job.clone())));
                Ok(())
            }
            ClaimEnd::Retry {
                run_at,
                outcome,
                error,
            } => {
                let claimed_at = job.claimed_at.take();
                if let Some(error) = error {
                    job.last_error = Some(error.to_string());
                }
                append_attempt(
                    self,
                    &job.id,
                    &JobAttempt {
                        attempt: job.attempts,
                        claimed_at,
                        recorded_at: now,
                        outcome,
                        error: error.map(str::to_string),
                    },
                )?;
                match run_at {
                    None => self.stage_to_pending(from, job)?,
                    Some(run_at) => {
                        job.status = JobStatus::Scheduled;
                        job.run_at = Some(run_at);
                        self.move_job(from, job)?;
                    }
                }
                debug!(
                    queue = %job.queue,
                    job_id = %job.id,
                    attempts = job.attempts,
                    outcome = ?outcome,
                    run_at,
                    "job returned to the queue"
                );
                Ok(())
            }
            ClaimEnd::Dead { error } => self.stage_dead_letter(from, job, now, error),
        }
    }

    /// Move the claimed job `job` from its record at `from` to the dead-letter
    /// set, with `error` as its last error, and append a `DeadLettered`
    /// attempt.
    fn stage_dead_letter(
        &mut self,
        from: &[u8],
        job: &mut JobRecord,
        now: u64,
        error: &str,
    ) -> Result<()> {
        let claimed_at = job.claimed_at.take();
        job.status = JobStatus::Dead;
        job.last_error = Some(error.to_string());
        job.failed_at = Some(now);
        append_attempt(
            self,
            &job.id,
            &JobAttempt {
                attempt: job.attempts,
                claimed_at,
                recorded_at: now,
                outcome: AttemptOutcome::DeadLettered,
                error: Some(error.to_string()),
            },
        )?;
        self.move_job(from, job)?;
        self.stage_settle(&job.id, WaitOutcome::Dead(Box::new(job.clone())));
        warn!(
            queue = %job.queue,
            job_id = %job.id,
            attempts = job.attempts,
            error,
            "job dead-lettered"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::*;

    #[tokio::test]
    async fn a_commit_applies_the_notes_of_its_record_writes_and_a_drop_discards_them() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let core = &q.core;
        // An empty claim records the queue as known empty, until a pending
        // insert is noted.
        assert!(
            q.claim("work", Duration::from_secs(30))
                .await
                .unwrap()
                .is_none()
        );
        let job = JobRecord::new_pending("j".into(), qn("work"), b"p".to_vec(), 3, 0, 1);

        let mut txn = core.begin().unwrap();
        txn.insert_job(&job).unwrap();
        drop(txn);
        assert!(core.claim_cursor.known_empty("work"));

        let mut txn = core.begin().unwrap();
        txn.insert_job(&job).unwrap();
        let outcome = core.commit(txn, Durability::Awaited).await.unwrap();
        assert!(matches!(outcome, Commit::Committed(_)));
        assert!(!core.claim_cursor.known_empty("work"));

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_write_with_an_unknown_outcome_keeps_its_payload_object() {
        let faults = FaultStore::wrap();
        let store: Arc<dyn ObjectStore> = faults.clone();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();
        let q = Arc::new(q);

        faults.wal_put_gate.hold_next();
        let enqueue = tokio::spawn({
            let q = q.clone();
            async move {
                let opts = EnqueueOptions::default().id_override("job".to_string());
                q.enqueue_with("work", vec![7u8; 256], opts).await
            }
        });
        faults.wal_put_gate.reached().await;
        // A close sets its reason before its final flush. The wait of the
        // enqueue fails, and the store has applied its batch.
        let close = tokio::spawn({
            let db = q.core.db.clone();
            async move { db.close().await }
        });
        let enqueued = enqueue.await.unwrap();
        assert!(matches!(enqueued, Err(Error::Storage(_))), "{enqueued:?}");
        faults.wal_put_gate.release();
        close.await.unwrap().unwrap();
        drop(q);

        // The final flush made the record durable, and its object is in place.
        let q = Queue::open_with_options(store, "test", offload_opts())
            .await
            .unwrap();
        let job = q.view().get_job("job").await.unwrap();
        let job = job.expect("the final flush made the record durable");
        assert_eq!(
            q.view().payload(&job).await.unwrap().as_deref(),
            Some(&[7u8; 256][..])
        );
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_write_that_the_store_rejects_deletes_its_payload_object() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();
        let scope = &q.core;
        let mut prepared = scope
            .prepare_job_record("work", vec![7u8; 256], EnqueueOptions::default())
            .unwrap();
        let offloads = scope.offload(vec![&mut prepared.job]).await.unwrap();
        assert_eq!(object_count(&store, "test-payloads").await, 1);

        let prepared = &prepared;
        let rejected = scope
            .transition(Durability::Awaited, offloads, || async move {
                let mut txn = scope.begin()?;
                scope.stage_job_writes(&mut txn, prepared).await?.unwrap();
                // The store rejects two merge operands of a key outside the
                // merging key spaces with `Invalid`, before it applies a write.
                let key = crate::keys::user_scoped_key(b"k");
                txn.merge(&key, b"x")?;
                txn.merge(&key, b"y")?;
                Ok(Attempt::<(), ()>::Commit(txn, ()))
            })
            .await;

        let Err(Error::Storage(rejection)) = rejected else {
            panic!("the store committed the batch");
        };
        assert_eq!(rejection.kind(), ErrorKind::Invalid, "{rejection}");
        assert_eq!(object_count(&store, "test-payloads").await, 0);
        let id = &prepared.job.id;
        assert!(q.view().get_job(id).await.unwrap().is_none());
        // The store stays open after the rejection.
        q.enqueue("work", b"next".to_vec()).await.unwrap();
        q.close().await.unwrap();
    }
}
