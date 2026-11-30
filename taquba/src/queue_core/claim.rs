//! The claim transitions of [`QueueCore`]: the scan claim of a batch and the
//! claim of one job by id.

use std::ops::Bound;
use std::time::Duration;

use slatedb::IsolationLevel;
use slatedb::config::ScanOptions;
use tracing::debug;
use ulid::Ulid;

use crate::claim::{Claim, ClaimKey, StagedClaim};
use crate::error::Result;
use crate::job::{JobRecord, JobStatus};
use crate::keys::{QueueName, dedup_index_key, pending_prefix};
use crate::queue::ClaimOutcome;
use crate::queue_core::QueueCore;
use crate::txn::{
    Attempt, ClaimedScan, Durability, Flush, Offloads, Transition, Txn, get_indexed_job,
};

/// Generate a claim id. A ULID's low 64 bits fall inside its 80-bit random
/// component, so claim ids are distinct across claims of the same job.
fn new_claim_id() -> u64 {
    Ulid::new().0 as u64
}

impl QueueCore {
    /// Claim up to `max_jobs` pending jobs of `queue` in one transaction. The
    /// record of each claim is in its stored form, without the bytes of an
    /// offloaded payload. `max_jobs` must be at least 1.
    pub(crate) async fn claim_batch(
        &self,
        queue: &QueueName,
        max_jobs: usize,
        lease_duration: Duration,
    ) -> Result<Vec<Claim>> {
        // The empty checks report from in-process state, which outlives a close
        // of the store. A transaction reports the close.
        if self.closed.is_cancelled() {
            drop(self.db.begin(IsolationLevel::Snapshot)?);
        }
        // Empty check before taking the claim lock: a queue known to be empty
        // is reported from in-process state, without contention with claims
        // that have work to do. A stale value is safe in both directions.
        // Emptiness is revoked only by an insert, and a stale "not empty" falls
        // through to the locked scan.
        if self.claim_cursor.known_empty(queue) {
            return Ok(Vec::new());
        }
        let claimed = {
            let lock = self.claim_cursor.claim_lock_for(queue);
            let _guard = lock.lock().await;
            self.claim_batch_locked(queue, max_jobs, lease_duration)
                .await?
        };
        let Some((staged, flush)) = claimed else {
            return Ok(Vec::new());
        };
        // The claim lock is released before the wait for the flush, so other
        // claims on the queue proceed while the WAL flushes.
        self.deliver(staged, flush).await
    }

    /// The scan-and-claim transaction of [`Self::claim_batch`] with the flush
    /// of its commit. Returns `None` when the queue is empty. The caller must
    /// hold the queue's claim lock for the duration of the call.
    async fn claim_batch_locked(
        &self,
        queue: &QueueName,
        max_jobs: usize,
        lease_duration: Duration,
    ) -> Result<Option<(Vec<StagedClaim>, Flush)>> {
        let prefix = pending_prefix(queue);
        let prefix_bytes = prefix.as_slice();
        let timer = crate::obs::start();
        // The commit returns before the flush, and the caller waits for the
        // flush after releasing the claim lock.
        let attempt = || async move {
            // The scan state (and its pending-insert epoch) is read before the
            // transaction begins, so any insert the snapshot can miss bumps the
            // epoch after this read and revokes the emptiness recorded below.
            let scan = self.claim_cursor.begin_claim(queue);
            if scan.known_empty {
                return Ok(Attempt::Abort(()));
            }
            let mut txn = self.begin()?;

            let mut candidates = Vec::new();
            // Set when the scan ran out of pending keys before filling the
            // batch, proving nothing is live beyond the candidates.
            let mut drained = false;
            // SlateDB leaves block caching off for scans. This scan takes at
            // most `max_jobs` entries from one prefix and the next claim
            // resumes where it stopped, so uncached it re-reads the same block
            // once a compacted sorted run overlaps the prefix.
            let scan_options = ScanOptions::default().with_cache_blocks(true);
            let mut iter = match scan.scan_from.clone() {
                // Resume from the recorded bound (after the last claimed key,
                // or a key inserted before it). The subrange is relative to the
                // prefix, so scan_prefix ends at the prefix upper bound
                // natively and a drained queue is detected without scanning
                // beyond the prefix.
                Some(sf) => {
                    let suffix = sf.key.slice(prefix_bytes.len()..);
                    let start = if sf.inclusive {
                        Bound::Included(suffix)
                    } else {
                        Bound::Excluded(suffix)
                    };
                    txn.scan_prefix_with_options(
                        prefix_bytes,
                        (start, Bound::Unbounded),
                        &scan_options,
                    )
                    .await?
                }
                // Front scan: bound unknown (the first claim after the queue
                // opens), so pre-existing keys can be live anywhere in the
                // prefix.
                None => {
                    txn.scan_prefix_with_options(prefix_bytes, .., &scan_options)
                        .await?
                }
            };
            while candidates.len() < max_jobs {
                match iter.next().await? {
                    Some(c) => candidates.push(c),
                    None => {
                        drained = true;
                        break;
                    }
                }
            }
            if candidates.is_empty() {
                // Every live pending key sorts at or after a known bound (an
                // insert before it moves it back), so a bound scan that ends
                // without a key establishes that the queue is empty, without a
                // read of the tombstone band from the front.
                self.claim_cursor.mark_empty(queue, &scan);
                return Ok(Attempt::Abort(()));
            }

            let now = self.now_ms();
            let last_pending_key = candidates
                .last()
                .expect("candidates checked non-empty above")
                .key
                .clone();

            let mut staged = Vec::with_capacity(candidates.len());
            for kv in &candidates {
                let job = JobRecord::decode(&kv.key, &kv.value)?;
                staged.push(self.stage_claim(&mut txn, &kv.key, job, now, lease_duration)?);
            }
            // The commit advances the cursor past the last claimed key. A scan
            // that ran dry inside this snapshot left nothing after these jobs,
            // so the commit also records the queue as empty, and any insert
            // after the epoch read revokes that.
            txn.note_claim_scan(ClaimedScan {
                queue: queue.clone(),
                last_key: last_pending_key,
                scan,
                drained,
            });
            Ok(Attempt::Commit(txn, staged))
        };
        let claimed = self
            .transition(Durability::Deferred, Offloads::none(), attempt)
            .await?;
        let Transition::Committed(staged, flush) = claimed else {
            return Ok(None);
        };
        // The claim histogram measures the claim transaction. The flush happens
        // after the claim lock is released and is not included.
        crate::obs::claimed(queue, staged.len() as u64, timer);
        debug!(queue = %queue, count = staged.len(), "jobs claimed");
        Ok(Some((staged, flush)))
    }

    /// Claim one pending or scheduled job by id. The record of the claim is in
    /// its stored form, as in [`Self::claim_batch`]. An outcome without a claim
    /// returns once the state that it read is durable.
    pub(crate) async fn claim_by_id(
        &self,
        id: &str,
        lease_duration: Duration,
    ) -> Result<ClaimOutcome> {
        let timer = crate::obs::start();
        // The claim lock and the claim cursor are not touched, as in `cancel`:
        // removing a pending key keeps every live key at or after the scan
        // bound, and a concurrent scan claim conflicts on the key.
        let claimed = self
            .transition(Durability::Deferred, Offloads::none(), || async move {
                let mut txn = self.begin()?;
                let Some((_, current_key, job)) = get_indexed_job(&txn, id).await? else {
                    return Ok(Attempt::Abort(ClaimOutcome::NotFound));
                };
                if !matches!(job.status, JobStatus::Pending | JobStatus::Scheduled) {
                    return Ok(Attempt::Abort(ClaimOutcome::NotClaimable));
                }
                let now = self.now_ms();
                let staged = self.stage_claim(&mut txn, &current_key, job, now, lease_duration)?;
                Ok(Attempt::Commit(txn, staged))
            })
            .await?;
        let (staged, flush) = match claimed {
            Transition::Committed(staged, flush) => (staged, flush),
            Transition::Aborted(outcome) => {
                self.await_read(Durability::Awaited).await?;
                return Ok(outcome);
            }
        };
        // The claim histogram measures the claim transaction, as in the scan
        // claim.
        let queue = &staged.job().queue;
        crate::obs::claimed(queue, 1, timer);
        debug!(queue = %queue, job_id = %id, "job claimed by id");
        let claim = self
            .deliver(vec![staged], flush)
            .await?
            .pop()
            .expect("one claim was delivered");
        Ok(ClaimOutcome::Claimed(Box::new(claim)))
    }

    /// Stage the claim of `job`, read at `key`, in `txn`: the claimed record
    /// with its attempt counted, the release of its dedup key and a lease entry
    /// without an expiry. The lease of `lease_duration` starts once the commit
    /// is durable.
    fn stage_claim(
        &self,
        txn: &mut Txn,
        key: &[u8],
        mut job: JobRecord,
        now: u64,
        lease_duration: Duration,
    ) -> Result<StagedClaim> {
        job.status = JobStatus::Claimed;
        job.claimed_at = Some(now);
        job.attempts += 1;
        // The claim removes the dedup key from the record before it writes the
        // claimed copy. With the key kept, a later nack would return the record
        // to pending with the key set, and the next claim would delete a dedup
        // index entry that by then belongs to another job.
        let dedup_key_to_release = job.dedup_key.take();
        let claim_id = new_claim_id();
        job.claim_id = Some(claim_id);
        txn.move_job(key, &mut job)?;
        // A cancellation requested during an earlier claim of the job is
        // persisted on the record and fires this claim's token immediately.
        let cancel = tokio_util::sync::CancellationToken::new();
        if job.cancel_requested {
            cancel.cancel();
        }
        txn.stage_lease(ClaimKey::of(&job), cancel.clone(), lease_duration);
        if let Some(dk) = dedup_key_to_release.as_deref() {
            txn.delete(dedup_index_key(&job.queue, dk))?;
        }
        Ok(StagedClaim::new(job, cancel))
    }

    /// Wait for the flush that `staged` committed in, at which the durable task
    /// starts the lease of each claim, and return the claims for delivery. The
    /// next open after a crash therefore finds every delivered claim and counts
    /// its attempt.
    ///
    /// A failed wait means a closed store, or a durable task that has ended or
    /// panicked. The claims can be applied, and their jobs then stay claimed
    /// until the next open requeues them. Their lease entries stay without an
    /// expiry, so the reaper does not examine them, and their cancel tokens
    /// stay registered.
    async fn deliver(&self, staged: Vec<StagedClaim>, flush: Flush) -> Result<Vec<Claim>> {
        let durable = flush.wait().await?;
        Ok(staged
            .into_iter()
            .map(|claim| claim.into_claim(&durable, &self.lease_registry, &self.clock))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::*;
    use crate::txn::Commit;

    async fn open_at(clock: &MockClock) -> Queue {
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            ..OpenOptions::default()
        };
        Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap()
    }

    /// Stage two claims of the job `id`, the loser after the winner, then
    /// commit the winner and let the loser conflict. Returns the winning claim,
    /// delivered.
    async fn race(q: &Queue, id: &str, winner_lease: Duration, loser_lease: Duration) -> Claim {
        let core = &q.core;
        let stage = async |lease| {
            let mut txn = core.begin().unwrap();
            let (_, key, job) = get_indexed_job(&txn, id).await.unwrap().unwrap();
            let staged = core
                .stage_claim(&mut txn, &key, job, core.now_ms(), lease)
                .unwrap();
            (txn, staged)
        };
        let (winner_txn, winner) = stage(winner_lease).await;
        let (loser_txn, _) = stage(loser_lease).await;
        let Commit::Committed(flush) = core.commit(winner_txn, Durability::Deferred).await.unwrap()
        else {
            panic!("the winner conflicted");
        };
        assert!(matches!(
            core.commit(loser_txn, Durability::Deferred).await.unwrap(),
            Commit::Conflict
        ));
        core.deliver(vec![winner], flush)
            .await
            .unwrap()
            .pop()
            .unwrap()
    }

    #[tokio::test]
    async fn the_winner_of_a_claim_race_settles() {
        let q = open_at(&MockClock::new(1_700_000_000_000)).await;
        let id = q.enqueue("work", b"p".to_vec()).await.unwrap();
        let lease = Duration::from_secs(30);

        let claim = race(&q, &id, lease, lease).await;
        q.ack(&claim).await.unwrap();

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn the_lease_of_a_losing_claim_does_not_reap_the_winner() {
        let clock = MockClock::new(1_700_000_000_000);
        let q = open_at(&clock).await;
        let id = q.enqueue("work", b"p".to_vec()).await.unwrap();

        let _claim = race(&q, &id, Duration::from_secs(60), Duration::from_secs(1)).await;
        clock.advance(Duration::from_secs(2));
        q.reap_now().await.unwrap();
        let job = q.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Claimed);

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_cancel_fires_the_token_of_the_winner_of_a_claim_race() {
        let q = open_at(&MockClock::new(1_700_000_000_000)).await;
        let id = q.enqueue("work", b"p".to_vec()).await.unwrap();
        let lease = Duration::from_secs(30);

        let claim = race(&q, &id, lease, lease).await;
        q.cancel(&id).await.unwrap();
        assert!(claim.cancel_token().is_cancelled());

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_claim_that_does_not_commit_leaves_no_lease_entry() {
        let q = open_at(&MockClock::new(1_700_000_000_000)).await;
        let lease = Duration::from_secs(30);
        let registry = &q.core.lease_registry;

        // The loser of a race conflicts, and the entry of the winner stays.
        let raced = q.enqueue("work", b"p".to_vec()).await.unwrap();
        let claim = race(&q, &raced, lease, lease).await;
        assert_eq!(registry.len(), 1);
        assert!(q.lease_expiry(&claim).is_some());

        // The store rejects a commit with two merge operands of a key outside
        // the merging key spaces, and its writer continues.
        let rejected = q.enqueue("work", b"p".to_vec()).await.unwrap();
        let scope = &q.core;
        let mut txn = scope.begin().unwrap();
        let (_, key, job) = get_indexed_job(&txn, &rejected).await.unwrap().unwrap();
        scope
            .stage_claim(&mut txn, &key, job, scope.now_ms(), lease)
            .unwrap();
        let stray = crate::keys::user_scoped_key(b"k");
        txn.merge(&stray, b"x").unwrap();
        txn.merge(&stray, b"y").unwrap();
        assert_eq!(registry.len(), 2);
        assert!(scope.commit(txn, Durability::Deferred).await.is_err());
        assert_eq!(registry.len(), 1);

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_claim_dropped_before_its_commit_changes_nothing() {
        let q = open_at(&MockClock::new(1_700_000_000_000)).await;
        let id = q.enqueue("work", b"p".to_vec()).await.unwrap();
        let queue = QueueName::new("work").unwrap();
        let lock = q.core.claim_cursor.claim_lock_for(&queue);
        let guard = lock.lock().await;
        let taken = q.core.committer.taken();
        {
            let mut claim = std::pin::pin!(q.claim("work", Duration::from_secs(30)));
            assert!(poll_once(claim.as_mut()).is_pending());
        }
        drop(guard);

        assert!(q.core.committer.is_idle());
        assert_eq!(q.core.committer.taken(), taken);
        let job = q.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!((job.status, job.attempts), (JobStatus::Pending, 0));
        assert_eq!(q.core.lease_registry.len(), 0);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_dropped_claim_gets_its_lease_once_its_commit_is_durable() {
        let clock = MockClock::new(1_700_000_000_000);
        let faults = FaultStore::wrap();
        let store: Arc<dyn ObjectStore> = faults.clone();
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            reaper_interval: Duration::from_secs(3600),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(store, "test", opts).await.unwrap();
        let id = q.enqueue("work", b"p".to_vec()).await.unwrap();
        let lease = Duration::from_secs(10);

        faults.wal_put_gate.hold_next();
        drop_in_commit(&q, q.claim("work", lease)).await;
        faults.wal_put_gate.reached().await;
        let job = q.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(q.lease_expiry(&job), None);

        faults.wal_put_gate.release();
        while q.core.durable.len() > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(q.lease_expiry(&job), Some(clock.now_ms() + 10_000));
        clock.advance(Duration::from_secs(11));
        q.reap_now().await.unwrap();
        let job = q.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Pending);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_lease_starts_once_its_claim_is_durable() {
        let clock = MockClock::new(1_700_000_000_000);
        let faults = FaultStore::wrap();
        let store: Arc<dyn ObjectStore> = faults.clone();
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            reaper_interval: Duration::from_secs(3600),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(store, "test", opts).await.unwrap();
        let q = Arc::new(q);
        let id = q.enqueue("work", b"p".to_vec()).await.unwrap();
        let lease = Duration::from_secs(10);

        faults.wal_put_gate.hold_next();
        let claim = tokio::spawn({
            let q = q.clone();
            async move { q.claim("work", lease).await }
        });
        faults.wal_put_gate.reached().await;
        // The claim is applied and not delivered. The clock passes the duration
        // of its lease, and the reaper leaves the claim.
        clock.advance(Duration::from_secs(20));
        q.reap_now().await.unwrap();
        let job = q.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Claimed);
        assert_eq!(q.lease_expiry(&job), None);

        faults.wal_put_gate.release();
        let claim = claim.await.unwrap().unwrap().unwrap();
        assert_eq!(q.lease_expiry(&claim), Some(clock.now_ms() + 10_000));
        q.ack(&claim).await.unwrap();
        Arc::into_inner(q).unwrap().close().await.unwrap();
    }
}
