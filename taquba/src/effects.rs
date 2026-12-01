//! The effects of a settlement and the preparation of new job records:
//! validation, payload offload before the transaction, staging inside it and
//! the work that follows its commit.

use std::collections::HashMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::count::{count_matches, stage_count_change, stage_count_wait};
use crate::error::{Error, Result};
use crate::expiry::ExpiryIndex;
use crate::job::{JobRecord, JobStatus};
use crate::keys::{QueueName, dedup_index_key, job_index_key, user_scoped_key};
use crate::kv::{kv_state_matches, validate_kv_value_size};
use crate::lease::ClaimFence;
use crate::options::EnqueueOptions;
use crate::queue::{EnqueueResult, validate_id_override};
use crate::queue_core::QueueCore;
use crate::txn::{Txn, job_status_matches, read_claim};

/// One enqueue contained in [`SettlementEffects`]. The serde form stores the
/// payload as bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnqueueRequest {
    /// Queue the job is enqueued on.
    pub queue: String,
    /// Job payload.
    #[serde(with = "serde_bytes")]
    pub payload: Vec<u8>,
    /// Per-job options. The commit applies `run_at`, `dedup_key`, `priority`
    /// and `id_override` as [`Queue::enqueue_with`](crate::Queue::enqueue_with)
    /// does.
    pub options: EnqueueOptions,
}

/// A condition of [`SettlementEffects`] on a user KV key: the value the key
/// must contain, or its absence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvCompare {
    /// The compared key.
    pub key: Vec<u8>,
    /// The value the key must contain, or `None` for an absent key.
    pub expected: Option<Vec<u8>>,
}

impl KvCompare {
    /// A compare that requires `key` to contain `value`.
    pub fn value(key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        Self {
            key: key.into(),
            expected: Some(value.into()),
        }
    }

    /// A compare that requires `key` to be absent.
    pub fn absent(key: impl Into<Vec<u8>>) -> Self {
        Self {
            key: key.into(),
            expected: None,
        }
    }
}

/// A condition of [`SettlementEffects`] on a count: the number of active items
/// that the count `name` must contain before the count changes of the effects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CountCompare {
    /// The compared count.
    pub name: String,
    /// The number of active items, zero for a count without a record.
    pub active: i64,
}

/// A condition of [`SettlementEffects`] on a job: the status that the job `id`
/// must have. The compare of a missing job fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobCompare {
    /// The compared job.
    pub id: String,
    /// The status that the job must have.
    pub status: JobStatus,
}

/// Effects applied in the same transaction as a settlement: an acknowledgement
/// via [`Queue::ack_with`](crate::Queue::ack_with), a dead-letter via
/// [`Queue::dead_letter_with`](crate::Queue::dead_letter_with) or
/// [`Queue::nack_with`](crate::Queue::nack_with), a pending-job removal via
/// [`Queue::cancel_with`](crate::Queue::cancel_with) or an enqueue via
/// [`Queue::enqueue_with_effects`](crate::Queue::enqueue_with_effects). Either
/// the settlement and every effect commit together or nothing does. A branch
/// that does not apply the effects
/// ([`Queue::nack_with`](crate::Queue::nack_with) while attempts remain,
/// [`Queue::cancel_with`](crate::Queue::cancel_with) other than
/// [`CancelOutcome::Removed`](crate::CancelOutcome::Removed), an enqueue on a
/// `dedup_key` hit) commits without them. A key named in both `kv_writes` and
/// `kv_deletes` is rejected with [`Error::ConflictingKvEffect`]. An entry added
/// with [`Self::expiry_entry`] is recorded on its [`ExpiryIndex`] once the
/// effects apply. The count changes of [`Self::count_up`] and
/// [`Self::count_down`] apply before the enqueues, so an enqueue that waits for
/// a count reads the changed count.
///
/// The settlement tests every compare of [`Self::kv_compares`],
/// [`Self::count_compares`] and [`Self::job_compares`] in its transaction
/// before it stages any write, on the branches that apply the effects, so a
/// compare reads the state before the settlement. A compare that does not match
/// fails the settlement with [`Error::KvCompareFailed`],
/// [`Error::CountCompareFailed`] or [`Error::JobCompareFailed`], and nothing
/// commits. A commit of a compared key, count or job by another transaction
/// before this one commits retries the settlement, which tests the compares
/// again. The effects can write or delete a compared key and change a compared
/// count.
#[derive(Debug, Clone, Default)]
pub struct SettlementEffects {
    /// The conditions on user KV keys under which the effects apply.
    pub kv_compares: Vec<KvCompare>,
    /// The claim that must be live for the effects to apply. A claim that has
    /// ended fails the settlement with [`Error::ClaimLost`], and a commit that
    /// ends the claim before this one commits retries the settlement.
    pub claim_fence: Option<ClaimFence>,
    /// Jobs enqueued atomically with the settlement.
    pub enqueues: Vec<EnqueueRequest>,
    /// Writes applied to the caller KV namespace. Values are size-capped at
    /// [`MAX_KV_VALUE_SIZE`](crate::MAX_KV_VALUE_SIZE).
    pub kv_writes: HashMap<Vec<u8>, Vec<u8>>,
    /// Keys deleted from the caller KV namespace.
    pub kv_deletes: Vec<Vec<u8>>,
    /// The index and the time of every entry added with [`Self::expiry_entry`].
    pub expiry_entries: Vec<(ExpiryIndex, u64)>,
    /// The net change of each count, by name, applied once at the commit.
    /// [`Self::count_up`] and [`Self::count_down`] change an entry by one.
    pub count_changes: HashMap<String, i64>,
    /// The conditions on counts under which the effects apply.
    pub count_compares: Vec<CountCompare>,
    /// The conditions on the status of jobs under which the effects apply.
    pub job_compares: Vec<JobCompare>,
}

impl SettlementEffects {
    /// Add one compare to [`Self::count_compares`]: the count `name` must
    /// contain `active` items before the count changes of the effects.
    #[must_use]
    pub fn count_compare(mut self, name: impl Into<String>, active: i64) -> Self {
        self.count_compares.push(CountCompare {
            name: name.into(),
            active,
        });
        self
    }

    /// Add one compare to [`Self::job_compares`]: the job `id` must have
    /// `status`.
    #[must_use]
    pub fn job_compare(mut self, id: impl Into<String>, status: JobStatus) -> Self {
        self.job_compares.push(JobCompare {
            id: id.into(),
            status,
        });
        self
    }

    /// Add one compare to [`Self::kv_compares`].
    #[must_use]
    pub fn kv_compare(mut self, compare: KvCompare) -> Self {
        self.kv_compares.push(compare);
        self
    }

    /// Set [`Self::claim_fence`].
    #[must_use]
    pub fn claim_fence(mut self, fence: ClaimFence) -> Self {
        self.claim_fence = Some(fence);
        self
    }

    /// Add one to the count `name`. A count is a number of active items in the
    /// store, which a job waits for with
    /// [`EnqueueOptions::count_wait`](crate::EnqueueOptions::count_wait).
    #[must_use]
    pub fn count_up(mut self, name: impl Into<String>) -> Self {
        *self.count_changes.entry(name.into()).or_default() += 1;
        self
    }

    /// Subtract one from the count `name`. The commit that leaves the count at
    /// zero wakes the job waiting for it. A decrement that precedes its
    /// increment takes the count below zero.
    #[must_use]
    pub fn count_down(mut self, name: impl Into<String>) -> Self {
        *self.count_changes.entry(name.into()).or_default() -= 1;
        self
    }

    /// Set [`Self::enqueues`].
    #[must_use]
    pub fn enqueues(mut self, enqueues: Vec<EnqueueRequest>) -> Self {
        self.enqueues = enqueues;
        self
    }

    /// Add one request to [`Self::enqueues`].
    #[must_use]
    pub fn enqueue(mut self, request: EnqueueRequest) -> Self {
        self.enqueues.push(request);
        self
    }

    /// Set [`Self::kv_writes`].
    #[must_use]
    pub fn kv_writes(mut self, kv_writes: HashMap<Vec<u8>, Vec<u8>>) -> Self {
        self.kv_writes = kv_writes;
        self
    }

    /// Add one write to [`Self::kv_writes`].
    #[must_use]
    pub fn kv_put(mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        self.kv_writes.insert(key.into(), value.into());
        self
    }

    /// Add the entry of `index` for an event at `at_ms` with `suffix` to
    /// [`Self::kv_writes`] with an empty value and to [`Self::expiry_entries`].
    #[must_use]
    pub fn expiry_entry(mut self, index: &ExpiryIndex, at_ms: u64, suffix: &[u8]) -> Self {
        self.kv_writes
            .insert(index.entry_key(at_ms, suffix), Vec::new());
        self.expiry_entries.push((index.clone(), at_ms));
        self
    }

    /// Set [`Self::kv_deletes`].
    #[must_use]
    pub fn kv_deletes(mut self, kv_deletes: Vec<Vec<u8>>) -> Self {
        self.kv_deletes = kv_deletes;
        self
    }

    /// Add one key to [`Self::kv_deletes`].
    #[must_use]
    pub fn kv_delete(mut self, key: impl Into<Vec<u8>>) -> Self {
        self.kv_deletes.push(key.into());
        self
    }
}

/// A job record prepared by [`QueueCore::prepare_job_record`], awaiting staging
/// into a transaction.
pub(crate) struct PreparedJob {
    pub(crate) job: JobRecord,
    pub(crate) id_override_used: bool,
}

/// [`SettlementEffects`] validated and prepared by
/// [`QueueCore::prepare_effects`], awaiting staging into a settlement
/// transaction.
#[derive(Default)]
pub(crate) struct PreparedEffects {
    pub(crate) kv_compares: Vec<KvCompare>,
    pub(crate) claim_fence: Option<ClaimFence>,
    pub(crate) prepared_jobs: Vec<PreparedJob>,
    pub(crate) kv_writes: HashMap<Vec<u8>, Vec<u8>>,
    pub(crate) kv_deletes: Vec<Vec<u8>>,
    /// Recorded on their indexes once the effects apply.
    pub(crate) expiry_entries: Vec<(ExpiryIndex, u64)>,
    pub(crate) count_changes: HashMap<String, i64>,
    pub(crate) count_compares: Vec<CountCompare>,
    pub(crate) job_compares: Vec<JobCompare>,
}

impl QueueCore {
    /// Generate a job id. Ids increase with call order and take their timestamp
    /// from the queue's clock.
    pub(crate) fn next_job_id(&self) -> String {
        let at = std::time::UNIX_EPOCH + Duration::from_millis(self.now_ms());
        self.id_gen.next(at).to_string()
    }

    /// Resolve [`EnqueueOptions`] against the queue's defaults and build the
    /// [`JobRecord`]. Shared by every path that writes a new record. The paths
    /// diverge only in how they persist the prepared record.
    pub(crate) fn prepare_job_record(
        &self,
        queue: &str,
        payload: Vec<u8>,
        opts: EnqueueOptions,
    ) -> Result<PreparedJob> {
        let queue = QueueName::new(queue)?;
        let cfg = self.configs.get(&queue);
        let max_attempts = opts.max_attempts.unwrap_or(cfg.max_attempts);
        let priority = opts.priority.unwrap_or(cfg.default_priority);

        // The enqueue writes a job with a `run_at` at or before now as pending.
        let run_at = opts.run_at.and_then(|when| {
            let ms = crate::clock::millis(
                when.duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default(),
            );
            (ms > self.now_ms()).then_some(ms)
        });

        let (id, id_override_used) = match opts.id_override {
            Some(supplied) => {
                validate_id_override(&supplied)?;
                (supplied, true)
            }
            None => (self.next_job_id(), false),
        };

        if opts.signal_wait && opts.run_at.is_none() {
            return Err(Error::SignalWaitWithoutRunAt);
        }
        if opts.count_wait.is_some() && opts.run_at.is_none() {
            return Err(Error::CountWaitWithoutRunAt);
        }

        let mut job =
            JobRecord::new_pending(id, queue, payload, max_attempts, priority, self.now_ms());
        job.headers = opts.headers;
        if run_at.is_some() {
            job.status = JobStatus::Scheduled;
        }
        job.run_at = run_at;
        job.dedup_key = opts.dedup_key;
        job.signal_wait = opts.signal_wait && job.status == JobStatus::Scheduled;
        job.count_wait = opts
            .count_wait
            .filter(|_| job.status == JobStatus::Scheduled);

        Ok(PreparedJob {
            job,
            id_override_used,
        })
    }
}

impl PreparedEffects {
    /// The records of the follow-up jobs, for the offload of their payloads.
    pub(crate) fn jobs_mut(&mut self) -> Vec<&mut JobRecord> {
        let jobs = self.prepared_jobs.iter_mut();
        jobs.map(|prepared| &mut prepared.job).collect()
    }
}

impl QueueCore {
    /// Validate `effects` and prepare them for staging: size-check the KV
    /// writes and build the follow-up job records. Runs once, before the
    /// transition of the settlement, so the follow-up ids stay stable across
    /// conflict retries. The settlement offloads the payloads with
    /// [`QueueCore::offload`](crate::queue_core::QueueCore::offload) before its
    /// transition.
    pub(crate) fn prepare_effects(&self, effects: SettlementEffects) -> Result<PreparedEffects> {
        for value in effects.kv_writes.values() {
            validate_kv_value_size(value)?;
        }
        if let Some(key) = effects
            .kv_deletes
            .iter()
            .find(|k| effects.kv_writes.contains_key(*k))
        {
            return Err(Error::ConflictingKvEffect { key: key.clone() });
        }
        let prepared_jobs = effects
            .enqueues
            .into_iter()
            .map(|r| self.prepare_job_record(&r.queue, r.payload, r.options))
            .collect::<Result<Vec<_>>>()?;
        Ok(PreparedEffects {
            kv_compares: effects.kv_compares,
            claim_fence: effects.claim_fence,
            prepared_jobs,
            kv_writes: effects.kv_writes,
            kv_deletes: effects.kv_deletes,
            expiry_entries: effects.expiry_entries,
            count_changes: effects.count_changes,
            count_compares: effects.count_compares,
            job_compares: effects.job_compares,
        })
    }

    /// Add prepared effects to a settlement transaction, and return one enqueue
    /// result per prepared enqueue, in order: [`Self::stage_effect_counts`],
    /// then [`Self::stage_effect_writes`]. Called inside every attempt of the
    /// settlement's transition.
    pub(crate) async fn stage_effects(
        &self,
        txn: &mut Txn,
        prepared: &PreparedEffects,
    ) -> Result<Vec<EnqueueResult>> {
        self.stage_effect_counts(txn, prepared).await?;
        self.stage_effect_writes(txn, prepared).await
    }

    /// Test every compare of `prepared` against `txn`. A transaction calls it
    /// before it stages a write, so each compare reads the state before the
    /// transaction. A compare that does not match returns
    /// [`Error::KvCompareFailed`], [`Error::CountCompareFailed`] or
    /// [`Error::JobCompareFailed`].
    pub(crate) async fn test_compares(
        &self,
        txn: &mut Txn,
        prepared: &PreparedEffects,
    ) -> Result<()> {
        for compare in &prepared.kv_compares {
            let scoped = user_scoped_key(&compare.key);
            if !kv_state_matches(txn, &scoped, compare.expected.as_deref()).await? {
                return Err(Error::KvCompareFailed {
                    key: compare.key.clone(),
                });
            }
        }
        for compare in &prepared.count_compares {
            if !count_matches(txn, &compare.name, compare.active).await? {
                return Err(Error::CountCompareFailed {
                    name: compare.name.clone(),
                });
            }
        }
        for compare in &prepared.job_compares {
            if !job_status_matches(txn, &compare.id, compare.status).await? {
                return Err(Error::JobCompareFailed {
                    id: compare.id.clone(),
                });
            }
        }
        Ok(())
    }

    /// Stage the count changes of `prepared`. The changes precede every enqueue
    /// of the transaction, so a job that waits for a count reads the changed
    /// count.
    pub(crate) async fn stage_effect_counts(
        &self,
        txn: &mut Txn,
        prepared: &PreparedEffects,
    ) -> Result<()> {
        for (name, delta) in &prepared.count_changes {
            stage_count_change(txn, name, *delta).await?;
        }
        Ok(())
    }

    /// Check the claim fence of `prepared` and stage its writes other than the
    /// count changes. A fence of a claim that has ended returns
    /// [`Error::ClaimLost`]. A dedup hit downgrades that enqueue to
    /// [`EnqueueResult::AlreadyEnqueued`] without affecting the rest.
    pub(crate) async fn stage_effect_writes(
        &self,
        txn: &mut Txn,
        prepared: &PreparedEffects,
    ) -> Result<Vec<EnqueueResult>> {
        if let Some(fence) = &prepared.claim_fence {
            read_claim(txn, &fence.0).await?;
        }
        let mut results = Vec::with_capacity(prepared.prepared_jobs.len());
        for prepared_job in &prepared.prepared_jobs {
            results.push(match self.stage_job_writes(txn, prepared_job).await? {
                Ok(id) => EnqueueResult::New(id),
                Err(existing) => EnqueueResult::AlreadyEnqueued(existing),
            });
        }
        for (k, v) in &prepared.kv_writes {
            txn.put(user_scoped_key(k), v)?;
        }
        for k in &prepared.kv_deletes {
            txn.delete(user_scoped_key(k))?;
        }
        for (index, at_ms) in &prepared.expiry_entries {
            txn.note_expiry_entry(index, *at_ms);
        }
        Ok(results)
    }

    /// Add one prepared job's writes (record, job index, dedup index, stats
    /// delta) to a caller-owned transaction and return the job's id. Returns
    /// `Ok(Err(existing_id))` on a dedup hit, in which case no writes were
    /// added and the caller decides whether to roll back. The outer `Err` is
    /// reserved for real failures.
    pub(crate) async fn stage_job_writes(
        &self,
        txn: &mut Txn,
        prepared: &PreparedJob,
    ) -> Result<std::result::Result<String, String>> {
        let PreparedJob {
            job,
            id_override_used,
        } = prepared;
        let dkey = job
            .dedup_key
            .as_ref()
            .map(|dk| dedup_index_key(&job.queue, dk));

        if let Some(ref dkey) = dkey
            && let Some(bytes) = txn.get(&dkey).await?
        {
            let existing = String::from_utf8(bytes.to_vec()).map_err(|_| Error::InvalidState)?;
            return Ok(Err(existing));
        }

        if *id_override_used && txn.get(job_index_key(&job.id)).await?.is_some() {
            return Err(Error::DuplicateJobId { id: job.id.clone() });
        }

        if job.count_wait.is_some() {
            let mut job = job.clone();
            stage_count_wait(txn, &mut job).await?;
            txn.insert_job(&job)?;
        } else {
            txn.insert_job(job)?;
        }
        if let Some(ref dkey) = dkey {
            txn.put(dkey, job.id.as_bytes())?;
        }
        Ok(Ok(job.id.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::*;

    #[tokio::test(start_paused = true)]
    async fn ack_with_applies_no_effects_when_a_crash_interrupts_a_stalled_settlement() {
        let store = FaultStore::wrap();
        let clock = MockClock::new(1_700_000_000_000);
        let opts = || OpenOptions {
            clock: Arc::new(clock.clone()),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(store.clone(), "test", opts())
            .await
            .unwrap();
        let effects = || SettlementEffects {
            enqueues: vec![EnqueueRequest {
                queue: "next".to_string(),
                payload: b"follow".to_vec(),
                options: EnqueueOptions::default(),
            }],
            kv_writes: HashMap::from([(b"runs/1".to_vec(), b"done".to_vec())]),
            ..SettlementEffects::default()
        };
        q.enqueue("work", b"job".to_vec()).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        // A durable barrier write, so the claim record is flushed before faults
        // are enabled and the crash loses only the settlement.
        q.kv_put(b"barrier", b"x").await.unwrap();

        // The settlement stalls on the unavailable store (SlateDB retries
        // transient put errors with backoff, which the paused runtime advances
        // virtually). The elapsed timeout drops the in-flight call and the
        // queue is dropped without a close, simulating a crash mid-outage.
        store.fail_puts(true);
        let stalled =
            tokio::time::timeout(Duration::from_secs(30), q.ack_with(&job, effects())).await;
        assert!(stalled.is_err());
        drop(q);

        store.fail_puts(false);
        let q = Queue::open_with_options(store, "test", opts())
            .await
            .unwrap();
        // None of the settlement's effects remain after the crash.
        assert!(q.view().kv_get(b"runs/1").await.unwrap().is_none());
        assert!(
            q.claim("next", Duration::from_secs(5))
                .await
                .unwrap()
                .is_none()
        );
        // The job is still owned by the crashed claim. Expire the lease and
        // redeliver.
        clock.advance(Duration::from_secs(60));
        q.reap_now().await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(job.payload, inline(b"job"));
        let results = q.ack_with(&job, effects()).await.unwrap();
        assert!(matches!(results[0], EnqueueResult::New(_)));
        assert_eq!(
            q.view().kv_get(b"runs/1").await.unwrap().as_deref(),
            Some(b"done".as_slice())
        );
        let follow = q
            .claim("next", Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(follow.payload, inline(b"follow"));
        assert!(
            q.claim("next", Duration::from_secs(5))
                .await
                .unwrap()
                .is_none()
        );
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn ack_with_applies_enqueue_and_kv_effects_atomically() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let lease = Duration::from_secs(5);
        q.enqueue_with_effects(
            "work",
            b"first".to_vec(),
            EnqueueOptions::default(),
            SettlementEffects::default().kv_put(b"runs/1", b"active"),
        )
        .await
        .unwrap();
        let job = q.claim("work", lease).await.unwrap().unwrap();

        let results = q
            .ack_with(
                &job,
                SettlementEffects {
                    enqueues: vec![EnqueueRequest {
                        queue: "next".to_string(),
                        payload: b"second".to_vec(),
                        options: EnqueueOptions::default(),
                    }],
                    kv_writes: HashMap::from([(b"runs/2".to_vec(), b"done".to_vec())]),
                    kv_deletes: vec![b"runs/1".to_vec()],
                    ..SettlementEffects::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
        assert!(matches!(results[0], EnqueueResult::New(_)));

        let follow_up = q.claim("next", lease).await.unwrap().unwrap();
        assert_eq!(follow_up.payload, inline(b"second"));
        q.ack(&follow_up).await.unwrap();
        assert!(q.view().kv_get(b"runs/1").await.unwrap().is_none());
        assert_eq!(
            q.view().kv_get(b"runs/2").await.unwrap().as_deref(),
            Some(b"done".as_slice()),
        );
        assert_eq!(q.view().stats("work").await.unwrap().done, 1);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_lost_claim_applies_no_effects() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let lease = Duration::from_secs(5);
        q.enqueue("work", b"job".to_vec()).await.unwrap();
        let job = q.claim("work", lease).await.unwrap().unwrap();
        q.ack(&job).await.unwrap();

        let effects = || SettlementEffects {
            enqueues: vec![EnqueueRequest {
                queue: "next".to_string(),
                payload: b"x".to_vec(),
                options: EnqueueOptions::default(),
            }],
            kv_writes: HashMap::from([(b"k".to_vec(), b"v".to_vec())]),
            ..SettlementEffects::default()
        };
        assert!(matches!(
            q.ack_with(&job, effects()).await,
            Err(Error::ClaimLost)
        ));
        assert!(matches!(
            q.nack_with(&job, "late", effects()).await,
            Err(Error::ClaimLost)
        ));
        assert!(matches!(
            q.dead_letter_with(&job, "late", effects()).await,
            Err(Error::ClaimLost)
        ));
        assert_eq!(q.view().stats("next").await.unwrap().pending, 0);
        assert!(q.view().kv_get(b"k").await.unwrap().is_none());
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn ack_with_dedup_hit_downgrades_one_request() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let lease = Duration::from_secs(5);
        let existing_id = q
            .enqueue_with(
                "next",
                b"existing".to_vec(),
                EnqueueOptions {
                    dedup_key: Some("dk".to_string()),
                    ..EnqueueOptions::default()
                },
            )
            .await
            .unwrap();
        q.enqueue("work", b"job".to_vec()).await.unwrap();
        let job = q.claim("work", lease).await.unwrap().unwrap();

        let results = q
            .ack_with(
                &job,
                SettlementEffects {
                    enqueues: vec![
                        EnqueueRequest {
                            queue: "next".to_string(),
                            payload: b"dup".to_vec(),
                            options: EnqueueOptions {
                                dedup_key: Some("dk".to_string()),
                                ..EnqueueOptions::default()
                            },
                        },
                        EnqueueRequest {
                            queue: "next".to_string(),
                            payload: b"fresh".to_vec(),
                            options: EnqueueOptions::default(),
                        },
                    ],
                    ..SettlementEffects::default()
                },
            )
            .await
            .unwrap();
        assert!(matches!(&results[0], EnqueueResult::AlreadyEnqueued(id) if *id == existing_id));
        assert!(matches!(&results[1], EnqueueResult::New(_)));
        assert_eq!(q.view().stats("next").await.unwrap().pending, 2);
        assert_eq!(q.view().stats("work").await.unwrap().done, 1);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn dead_letter_with_applies_enqueue_and_kv_effects_atomically() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let lease = Duration::from_secs(5);
        assert!(q.claim("notify", lease).await.unwrap().is_none());
        q.enqueue("work", b"job".to_vec()).await.unwrap();
        let job = q.claim("work", lease).await.unwrap().unwrap();

        let results = q
            .dead_letter_with(
                &job,
                "bad input",
                SettlementEffects {
                    enqueues: vec![EnqueueRequest {
                        queue: "notify".to_string(),
                        payload: b"failed".to_vec(),
                        options: EnqueueOptions::default(),
                    }],
                    kv_writes: HashMap::from([(b"runs/1".to_vec(), b"failed".to_vec())]),
                    ..SettlementEffects::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
        assert!(matches!(results[0], EnqueueResult::New(_)));

        assert_eq!(q.view().stats("work").await.unwrap().dead, 1);
        assert_eq!(q.view().stats("notify").await.unwrap().pending, 1);
        assert_eq!(
            q.view().kv_get(b"runs/1").await.unwrap().as_deref(),
            Some(b"failed".as_slice()),
        );
        let follow_up = q.claim("notify", lease).await.unwrap().unwrap();
        assert_eq!(follow_up.payload, inline(b"failed"));
        q.ack(&follow_up).await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn nack_with_discards_effects_while_attempts_remain() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let lease = Duration::from_secs(5);
        q.enqueue("work", b"job".to_vec()).await.unwrap();
        let job = q.claim("work", lease).await.unwrap().unwrap();

        let outcome = q
            .nack_with(
                &job,
                "transient",
                SettlementEffects {
                    enqueues: vec![EnqueueRequest {
                        queue: "notify".to_string(),
                        payload: b"x".to_vec(),
                        options: EnqueueOptions::default(),
                    }],
                    kv_writes: HashMap::from([(b"k".to_vec(), b"v".to_vec())]),
                    ..SettlementEffects::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(outcome, NackOutcome::Retried);

        let stats = q.view().stats("work").await.unwrap();
        assert_eq!(stats.scheduled, 1);
        assert_eq!(stats.dead, 0);
        assert_eq!(q.view().stats("notify").await.unwrap().pending, 0);
        assert!(q.view().kv_get(b"k").await.unwrap().is_none());
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn nack_with_applies_effects_when_it_dead_letters() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let lease = Duration::from_secs(5);
        assert!(q.claim("notify", lease).await.unwrap().is_none());
        q.enqueue_with(
            "work",
            b"job".to_vec(),
            EnqueueOptions {
                max_attempts: Some(1),
                ..EnqueueOptions::default()
            },
        )
        .await
        .unwrap();
        let job = q.claim("work", lease).await.unwrap().unwrap();

        let outcome = q
            .nack_with(
                &job,
                "final failure",
                SettlementEffects {
                    enqueues: vec![EnqueueRequest {
                        queue: "notify".to_string(),
                        payload: b"failed".to_vec(),
                        options: EnqueueOptions::default(),
                    }],
                    kv_writes: HashMap::from([(b"runs/1".to_vec(), b"failed".to_vec())]),
                    ..SettlementEffects::default()
                },
            )
            .await
            .unwrap();
        let NackOutcome::DeadLettered(results) = outcome else {
            panic!("expected a dead-lettering nack, got {outcome:?}");
        };
        assert!(matches!(results[0], EnqueueResult::New(_)));

        assert_eq!(q.view().stats("work").await.unwrap().dead, 1);
        assert_eq!(q.view().stats("notify").await.unwrap().pending, 1);
        assert_eq!(
            q.view().kv_get(b"runs/1").await.unwrap().as_deref(),
            Some(b"failed".as_slice()),
        );
        let follow_up = q.claim("notify", lease).await.unwrap().unwrap();
        assert_eq!(follow_up.payload, inline(b"failed"));
        q.ack(&follow_up).await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn cancel_with_applies_effects_with_the_removal() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let lease = Duration::from_secs(5);
        assert!(q.claim("notify", lease).await.unwrap().is_none());
        let id = q.enqueue("work", b"job".to_vec()).await.unwrap();

        let (outcome, results) = q
            .cancel_with(
                &id,
                SettlementEffects {
                    enqueues: vec![EnqueueRequest {
                        queue: "notify".to_string(),
                        payload: b"cancelled".to_vec(),
                        options: EnqueueOptions::default(),
                    }],
                    kv_deletes: vec![b"runs/1".to_vec()],
                    ..SettlementEffects::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(outcome, CancelOutcome::Removed);
        assert!(matches!(results[0], EnqueueResult::New(_)));

        assert_eq!(q.view().stats("work").await.unwrap().pending, 0);
        assert_eq!(q.view().stats("notify").await.unwrap().pending, 1);
        assert!(q.view().get_job(&id).await.unwrap().is_none());
        let follow_up = q.claim("notify", lease).await.unwrap().unwrap();
        assert_eq!(follow_up.payload, inline(b"cancelled"));
        q.ack(&follow_up).await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn cancel_with_discards_effects_on_a_claimed_job() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let lease = Duration::from_secs(5);
        let id = q.enqueue("work", b"job".to_vec()).await.unwrap();
        let job = q.claim("work", lease).await.unwrap().unwrap();

        let (outcome, results) = q
            .cancel_with(
                &id,
                SettlementEffects {
                    enqueues: vec![EnqueueRequest {
                        queue: "notify".to_string(),
                        payload: b"x".to_vec(),
                        options: EnqueueOptions::default(),
                    }],
                    kv_writes: HashMap::from([(b"k".to_vec(), b"v".to_vec())]),
                    ..SettlementEffects::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(outcome, CancelOutcome::Requested);
        assert!(results.is_empty());
        assert_eq!(q.view().stats("notify").await.unwrap().pending, 0);
        assert!(q.view().kv_get(b"k").await.unwrap().is_none());

        q.ack(&job).await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn cancel_with_discards_effects_on_an_unknown_job() {
        let q = Queue::open(make_store(), "test").await.unwrap();

        let (outcome, results) = q
            .cancel_with(
                "missing",
                SettlementEffects {
                    kv_writes: HashMap::from([(b"k".to_vec(), b"v".to_vec())]),
                    ..SettlementEffects::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(outcome, CancelOutcome::NotFound);
        assert!(results.is_empty());
        assert!(q.view().kv_get(b"k").await.unwrap().is_none());
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn cancel_with_deletes_the_payload_object_of_a_discarded_follow_up() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();
        let id = q.enqueue("work", b"job".to_vec()).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();

        let (outcome, _) = q
            .cancel_with(
                &id,
                SettlementEffects {
                    enqueues: vec![EnqueueRequest {
                        queue: "notify".to_string(),
                        payload: vec![1u8; 256],
                        options: EnqueueOptions::default(),
                    }],
                    ..SettlementEffects::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(outcome, CancelOutcome::Requested);
        assert_eq!(
            object_count(&store, "test-payloads").await,
            0,
            "the discarded follow-up's offloaded object is removed"
        );

        q.ack(&job).await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_key_both_written_and_deleted_is_rejected_before_the_settlement() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        q.enqueue("work", b"job".to_vec()).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();

        let effects = SettlementEffects {
            kv_writes: HashMap::from([(b"k".to_vec(), b"v".to_vec())]),
            kv_deletes: vec![b"k".to_vec()],
            ..SettlementEffects::default()
        };
        let err = q.ack_with(&job, effects.clone()).await.unwrap_err();
        assert!(matches!(err, Error::ConflictingKvEffect { ref key } if key == b"k"));
        assert!(q.view().kv_get(b"k").await.unwrap().is_none());
        assert_eq!(
            q.view().stats("work").await.unwrap().claimed,
            1,
            "the claim is untouched"
        );

        let err = q.nack_with(&job, "e", effects.clone()).await.unwrap_err();
        assert!(matches!(err, Error::ConflictingKvEffect { .. }));
        let err = q.dead_letter_with(&job, "e", effects).await.unwrap_err();
        assert!(matches!(err, Error::ConflictingKvEffect { .. }));

        q.ack(&job).await.unwrap();
        q.close().await.unwrap();
    }

    fn offloaded_follow_up() -> SettlementEffects {
        SettlementEffects {
            enqueues: vec![EnqueueRequest {
                queue: "notify".to_string(),
                payload: vec![1u8; 256],
                options: EnqueueOptions::default(),
            }],
            ..SettlementEffects::default()
        }
    }

    #[tokio::test]
    async fn nack_with_deletes_the_payload_object_of_a_discarded_follow_up() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();
        q.enqueue("work", b"job".to_vec()).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();

        let outcome = q
            .nack_with(&job, "transient", offloaded_follow_up())
            .await
            .unwrap();
        assert_eq!(outcome, NackOutcome::Retried);
        assert_eq!(object_count(&store, "test-payloads").await, 0);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_lost_claim_deletes_the_payload_object_of_a_prepared_follow_up() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();
        q.enqueue("work", b"job".to_vec()).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.ack(&job).await.unwrap();

        let err = q
            .dead_letter_with(&job, "late", offloaded_follow_up())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::ClaimLost));
        assert_eq!(object_count(&store, "test-payloads").await, 0);

        let err = q
            .nack_with(&job, "late", offloaded_follow_up())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::ClaimLost));
        assert_eq!(object_count(&store, "test-payloads").await, 0);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn cancel_with_deletes_the_payload_object_when_the_job_is_unknown() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();

        let (outcome, _) = q
            .cancel_with("no-such-job", offloaded_follow_up())
            .await
            .unwrap();
        assert_eq!(outcome, CancelOutcome::NotFound);
        assert_eq!(object_count(&store, "test-payloads").await, 0);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn ack_with_schedules_a_future_effect() {
        let initial = 1_700_000_000_000u64;
        let opts = OpenOptions {
            clock: Arc::new(MockClock::new(initial)),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();
        let lease = Duration::from_secs(5);
        q.enqueue("work", b"job".to_vec()).await.unwrap();
        let job = q.claim("work", lease).await.unwrap().unwrap();

        q.ack_with(
            &job,
            SettlementEffects {
                enqueues: vec![EnqueueRequest {
                    queue: "next".to_string(),
                    payload: b"later".to_vec(),
                    options: EnqueueOptions {
                        run_at: Some(
                            std::time::UNIX_EPOCH + Duration::from_millis(initial + 300_000),
                        ),
                        ..EnqueueOptions::default()
                    },
                }],
                ..SettlementEffects::default()
            },
        )
        .await
        .unwrap();

        assert_eq!(q.view().stats("next").await.unwrap().scheduled, 1);
        assert!(q.claim("next", lease).await.unwrap().is_none());
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn ack_effect_enqueues_offload_and_clean_up_on_dedup_downgrade() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();

        // An existing job owns the dedup key the follow-up enqueue will hit.
        q.enqueue_with(
            "next",
            vec![1u8; 16],
            EnqueueOptions {
                dedup_key: Some("once".to_string()),
                ..EnqueueOptions::default()
            },
        )
        .await
        .unwrap();

        q.enqueue("work", vec![2u8; 16]).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        let results = q
            .ack_with(
                &job,
                SettlementEffects {
                    enqueues: vec![
                        EnqueueRequest {
                            queue: "next".to_string(),
                            payload: vec![3u8; 256],
                            options: EnqueueOptions {
                                dedup_key: Some("once".to_string()),
                                ..EnqueueOptions::default()
                            },
                        },
                        EnqueueRequest {
                            queue: "next".to_string(),
                            payload: vec![4u8; 256],
                            options: EnqueueOptions::default(),
                        },
                    ],
                    ..SettlementEffects::default()
                },
            )
            .await
            .unwrap();

        assert!(matches!(results[0], EnqueueResult::AlreadyEnqueued(_)));
        assert!(matches!(results[1], EnqueueResult::New(_)));
        // The dedup-downgraded follow-up job's payload object is removed. The
        // committed follow-up job's object remains.
        assert_eq!(object_count(&store, "test-payloads").await, 1);

        let follow_up_ids = match &results[1] {
            EnqueueResult::New(id) => id.clone(),
            _ => unreachable!(),
        };
        let follow_up = q.view().get_job(&follow_up_ids).await.unwrap().unwrap();
        let payload = q.view().payload(&follow_up).await.unwrap();
        assert_eq!(payload.as_deref(), Some(&[4u8; 256][..]));
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_job_compare_fails_a_settlement_whose_job_moved_before_its_commit() {
        use crate::txn::{Commit, Durability};
        let q = Queue::open(make_store(), "test").await.unwrap();
        let once = EnqueueOptions::default().max_attempts(1);
        let id = q.enqueue_with("work", b"x".to_vec(), once).await.unwrap();
        let claim = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.nack(&claim, "fail").await.unwrap();
        let compared = || {
            SettlementEffects::default()
                .job_compare(id.clone(), JobStatus::Dead)
                .kv_put(b"applied".to_vec(), b"v".to_vec())
        };
        let core = &q.core;
        let prepared = core.prepare_effects(compared()).unwrap();
        // The transaction reads the job as dead before the requeue commits.
        let mut txn = core.begin().unwrap();
        core.test_compares(&mut txn, &prepared).await.unwrap();
        core.stage_effects(&mut txn, &prepared).await.unwrap();

        q.requeue_dead_job(&id).await.unwrap();

        let committed = core.commit(txn, Durability::Awaited).await.unwrap();
        assert!(matches!(committed, Commit::Conflict));
        let retried = q.commit_effects(compared()).await.unwrap_err();
        assert!(matches!(retried, Error::JobCompareFailed { id: failed } if failed == id));
        assert!(q.view().kv_get(b"applied").await.unwrap().is_none());
        q.close().await.unwrap();
    }
}
