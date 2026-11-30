use std::ops::Bound;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use slatedb::config::ScanOptions;
use tracing::{debug, warn};

use crate::background::Periodic;
use crate::claim::ClaimKey;
use crate::effects::PreparedEffects;
use crate::error::{Error, Result};
use crate::history::AttemptOutcome;
use crate::inbox::InboxState;
use crate::job::{JobRecord, JobStatus};
use crate::keys::{
    KeyTag, inbox_record_key, parse_inbox_expiry_entry, parse_key_timestamp, tag_prefix,
};
use crate::queue_core::QueueCore;
use crate::txn::{Attempt, ClaimEnd, Durability, Offloads};

/// Target bytes fetched per object-store request by the recovery and retention
/// scans.
const SWEEP_READ_AHEAD_BYTES: usize = 256 * 1024;

/// Inbox records deleted per transaction by the inbox retention sweep.
const INBOX_SWEEP_BATCH: usize = 256;

/// [`ScanOptions`] for the recovery and retention scans. Both read their key
/// prefix sequentially in a single pass, so each fetch reads a large contiguous
/// span, amortising object-store round trips. Blocks are not cached: a swept
/// record is deleted or rewritten and never read again.
fn sweep_scan_options() -> ScanOptions {
    ScanOptions::default().with_read_ahead_bytes(SWEEP_READ_AHEAD_BYTES)
}

pub(crate) struct Reaper {
    core: Arc<QueueCore>,
}

impl Reaper {
    pub(crate) fn new(core: Arc<QueueCore>) -> Self {
        Self { core }
    }
}

impl Periodic for Reaper {
    const NAME: &'static str = "lease reaper";

    /// Reap expired leases, then run the done and dead retention sweeps of
    /// every queue with a retention configured. A sweep error is logged here,
    /// and the reap error is returned.
    async fn step(&mut self) -> Result<()> {
        let core = &self.core;
        let reaped = core.reap_expired().await;
        // The largest configured `keep_done_jobs`: no done record newer than
        // `now - max_keep_done` is expired on any queue, so the time-ordered
        // done scan stops at the first key past it.
        let max_keep_done = core.configs.iter().filter_map(|c| c.keep_done_jobs).max();
        if max_keep_done.is_some()
            && let Err(e) = core
                .sweep_expired(
                    JobStatus::Done,
                    &|queue| core.configs.get(queue).keep_done_jobs,
                    max_keep_done,
                )
                .await
        {
            warn!("done retention sweep error: {e}");
        }
        if core.configs.iter().any(|c| c.dead_retention.is_some())
            && let Err(e) = core
                .sweep_expired(
                    JobStatus::Dead,
                    &|queue| core.configs.get(queue).dead_retention,
                    None,
                )
                .await
        {
            warn!("dead retention sweep error: {e}");
        }
        if let Some(inbox) = &core.inbox
            && let Err(e) = core.sweep_inbox_records(inbox).await
        {
            warn!("inbox record retention sweep error: {e}");
        }
        reaped
    }
}

/// The transition for a claim that ends without a settlement: the job is
/// dead-lettered once its attempts are exhausted and otherwise returns to
/// pending without a backoff. Shared by the reaper and the open-time recovery
/// of interrupted claims. Metrics stay at the call sites, because the same
/// `Retry` counts as a nack on the worker path and as a reap here.
fn unsettled_claim_end<'a>(
    job: &JobRecord,
    outcome: AttemptOutcome,
    error: &'a str,
) -> ClaimEnd<'a> {
    if job.is_last_attempt() {
        ClaimEnd::Dead { error }
    } else {
        ClaimEnd::Retry {
            run_at: None,
            outcome,
            error: None,
        }
    }
}

impl QueueCore {
    /// Requeue or dead-letter every claim whose lease expired.
    pub(crate) async fn reap_expired(&self) -> Result<()> {
        let due = self.lease_registry.take_due(self.now_ms());

        // Due entries stay in the registry, marked, while they are examined.
        // Each is removed only after its reap commits. A tick that ends early
        // therefore leaves each unreaped entry in the registry, and the next
        // tick retries every entry that remains due.
        for lease in &due {
            match self.reap_job(lease).await {
                Ok(()) => {}
                // A storage failure applies to the remaining entries as well,
                // so the tick ends.
                Err(e @ Error::Storage(_)) => return Err(e),
                // Any other error, an undecodable record for example, is
                // specific to this job. Its entry stays marked for the next
                // tick and must not block the entries after it.
                Err(e) => {
                    warn!(queue = %lease.queue, job_id = %lease.id, "reaping expired lease failed: {e}");
                }
            }
        }

        Ok(())
    }

    async fn reap_job(&self, lease: &ClaimKey) -> Result<()> {
        // The commit does not await WAL durability: each expired claim has its
        // own transaction, so a commit that awaits the flush serialises the
        // sweep at one job per flush interval. A commit lost in a crash is
        // redone by the requeue of claimed records at the next open.
        let reaped = self
            .end_claim(
                lease,
                Durability::Deferred,
                &PreparedEffects::default(),
                Offloads::none(),
                |job, _| unsettled_claim_end(job, AttemptOutcome::LeaseExpired, "lease expired"),
            )
            .await?;
        match reaped {
            Some((ended, _)) if ended.terminal => crate::obs::dead_lettered(&ended.queue),
            Some((ended, _)) => crate::obs::reaped(&ended.queue, 1),
            // A due entry belongs to a durable claim. Without a claimed record
            // at its claim's key, the end of the claim committed before its
            // entry removal ran, so the entry is dropped.
            None => {
                self.lease_registry.remove(lease);
                debug!(queue = %lease.queue, job_id = %lease.id, "dropped lease entry with no claimed record");
            }
        }
        Ok(())
    }

    /// Re-queue every claimed record found in the store. Called at open, before
    /// workers or the reaper start: the queue is single-process and
    /// single-writer, so a claim present at open belongs to a process that no
    /// longer runs and is lost. The requeue itself does not consume an attempt.
    /// Attempts count claims, so `max_attempts` still bounds a crash-looping
    /// job.
    ///
    /// Runs after the claim cursor is restored, so the commit of each requeue
    /// notes its pending key, which sorts before the restored clean-close
    /// bound.
    pub(crate) async fn requeue_interrupted_claims(&self) -> Result<()> {
        let mut interrupted: Vec<ClaimKey> = Vec::new();
        let mut iter = self
            .db
            .scan_prefix_with_options(tag_prefix(KeyTag::Claimed), .., &sweep_scan_options())
            .await?;
        while let Some(kv) = iter.next().await? {
            match JobRecord::decode(&kv.key, &kv.value) {
                Ok(job) => interrupted.push(ClaimKey::of(&job)),
                // Re-queueing needs the record, so the key is left in place for
                // later inspection.
                Err(e) => warn!(key = ?kv.key, "undecodable claimed record at open: {e}"),
            }
        }
        drop(iter);

        for claim in &interrupted {
            // The commit does not await WAL durability: a commit that awaits
            // the flush serialises the open at one job per flush interval. A
            // requeue lost in a crash is redone by the next open from the
            // claimed record it left in place. A storage error fails the open.
            self.end_claim(
                claim,
                Durability::Deferred,
                &PreparedEffects::default(),
                Offloads::none(),
                |job, _| {
                    unsettled_claim_end(
                        job,
                        AttemptOutcome::Interrupted,
                        "claim interrupted by process exit",
                    )
                },
            )
            .await?;
        }
        Ok(())
    }

    /// Delete the records of `status` (`Done` or `Dead`) whose retention window
    /// ended. The window is resolved per record from the job's queue via
    /// `retention_for`. Records on queues without a window are skipped.
    ///
    /// Done keys lead with `completed_at` (see [`crate::keys::done_key`]), so
    /// `max_retention`, the largest window configured on any queue, ends the
    /// done scan at the first key newer than `now - max_retention`: no later
    /// record can be expired for any queue. Dead keys group by queue, so the
    /// dead scan reads the whole key space and ignores `max_retention`.
    async fn sweep_expired(
        &self,
        status: JobStatus,
        retention_for: &(dyn Fn(&str) -> Option<Duration> + Sync),
        max_retention: Option<Duration>,
    ) -> Result<()> {
        let (tag, min_cutoff) = match status {
            JobStatus::Done => (KeyTag::Done, max_retention),
            JobStatus::Dead => (KeyTag::Dead, None),
            _ => return Err(Error::InvalidState),
        };
        let now = self.now_ms();

        // The done scan runs from the done bound: a key at or after
        // `now - max_retention` ends it, and a key the sweep leaves in place is
        // retained, so the bound does not pass it.
        let mut scan = None;
        let mut iter = match min_cutoff {
            Some(max_retention) => {
                let retention_ms = crate::clock::millis(max_retention);
                let Some(started) = self.done_bound.begin(now, retention_ms) else {
                    return Ok(());
                };
                let start = Bytes::copy_from_slice(&started.from().to_be_bytes());
                scan = Some(started);
                self.db
                    .scan_prefix_with_options(
                        tag_prefix(tag),
                        (Bound::Included(start), Bound::Unbounded),
                        &sweep_scan_options(),
                    )
                    .await?
            }
            None => {
                self.db
                    .scan_prefix_with_options(tag_prefix(tag), .., &sweep_scan_options())
                    .await?
            }
        };
        let mut victims = Vec::new();
        while let Some(kv) = iter.next().await? {
            let at_in_key = parse_key_timestamp(&kv.key, tag);
            if let Some(scan) = &mut scan {
                let Some(at_in_key) = at_in_key else {
                    continue;
                };
                if !scan.due(at_in_key) {
                    scan.retain(at_in_key);
                    break;
                }
            }

            let Ok(job) = JobRecord::decode(&kv.key, &kv.value) else {
                continue;
            };
            let terminal_at = match status {
                JobStatus::Done => job.completed_at,
                _ => job.failed_at,
            };
            let Some(terminal_at) = terminal_at else {
                continue;
            };
            let retained = match retention_for(&job.queue) {
                Some(retention) => {
                    terminal_at >= now.saturating_sub(crate::clock::millis(retention))
                }
                None => true,
            };
            if retained {
                if let (Some(scan), Some(at_in_key)) = (&mut scan, at_in_key) {
                    scan.retain(at_in_key);
                }
                continue;
            }
            victims.push(Victim {
                key: kv.key.to_vec(),
                value: kv.value,
                job,
                at_in_key,
            });
        }
        drop(iter);

        for victim in victims {
            if !self.sweep_victim(&victim).await?
                && let (Some(scan), Some(at_in_key)) = (&mut scan, victim.at_in_key)
            {
                scan.retain(at_in_key);
            }
        }
        if let Some(scan) = scan {
            scan.complete();
        }
        Ok(())
    }

    /// Delete the inbox records whose retention window ended, with their expiry
    /// entries. The expiry keys lead with `applied_at`, so the scan runs from
    /// the bound of the inbox and ends at the first key newer than
    /// `now - retention`. The deletes commit in transactions of at most
    /// [`INBOX_SWEEP_BATCH`] records, without awaiting WAL durability: a commit
    /// lost in a crash leaves the records for the next sweep.
    pub(crate) async fn sweep_inbox_records(&self, inbox: &InboxState) -> Result<()> {
        let now = self.now_ms();
        let retention_ms = crate::clock::millis(inbox.retention);
        let Some(mut scan) = inbox.bound.begin(now, retention_ms) else {
            return Ok(());
        };
        let start = Bytes::copy_from_slice(&scan.from().to_be_bytes());
        let mut iter = self
            .db
            .scan_prefix_with_options(
                tag_prefix(KeyTag::InboxExpiry),
                (Bound::Included(start), Bound::Unbounded),
                &sweep_scan_options(),
            )
            .await?;
        let mut expired: Vec<Vec<u8>> = Vec::new();
        while let Some(kv) = iter.next().await? {
            let Some(applied_at) = parse_key_timestamp(&kv.key, KeyTag::InboxExpiry) else {
                continue;
            };
            if !scan.due(applied_at) {
                scan.retain(applied_at);
                break;
            }
            expired.push(kv.key.to_vec());
        }
        drop(iter);

        for batch in expired.chunks(INBOX_SWEEP_BATCH) {
            self.transition(Durability::Deferred, Offloads::none(), || async move {
                let txn = self.begin()?;
                for key in batch {
                    txn.delete(key)?;
                    if let Some((queue, id)) = parse_inbox_expiry_entry(key) {
                        txn.delete(inbox_record_key(&queue, id))?;
                    }
                }
                Ok(Attempt::<(), ()>::Commit(txn, ()))
            })
            .await?;
        }
        scan.complete();
        Ok(())
    }

    /// Delete one expired record in its own transaction: re-check that the
    /// value of the key is still the value that the scan read, then stage its
    /// removal, which decrements the dead counter of a dead record so
    /// `QueueStats::dead` reflects the live size of the dead-letter set. A dead
    /// key does not contain a time, so a job revived and dead-lettered again
    /// after the scan writes a new value to the key, and the sweep keeps it.
    ///
    /// The commit does not await WAL durability: a commit lost in a crash
    /// leaves the record in place for the next sweep and the re-check keeps the
    /// rerun idempotent, including the counter decrement. A conflicting commit
    /// runs the check again. The durable task deletes the payload object of a
    /// removed record after the flush of its commit. Returns `false` when a new
    /// record left the key in place.
    async fn sweep_victim(&self, victim: &Victim) -> Result<bool> {
        let swept = self
            .transition(Durability::Deferred, Offloads::none(), || async move {
                let mut txn = self.begin()?;
                match txn.get(&victim.key).await? {
                    Some(current) if current != victim.value => Ok(Attempt::Abort(false)),
                    None => Ok(Attempt::Abort(true)),
                    Some(_) => {
                        txn.stage_remove(&victim.key, &victim.job)?;
                        Ok(Attempt::Commit(txn, true))
                    }
                }
            })
            .await?;
        Ok(swept.into_value())
    }
}

/// An expired record that a retention scan read, with its key, its stored value
/// and the time of a done key.
struct Victim {
    key: Vec<u8>,
    value: Bytes,
    job: JobRecord,
    at_in_key: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::*;

    #[tokio::test]
    async fn reaping_leaves_no_claim_state() {
        let clock = MockClock::new(1_700_000_000_000);
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();

        // Two jobs, one with retries left and one out of attempts, so the
        // requeue and dead-letter branches are both covered.
        q.enqueue("work", b"a".to_vec()).await.unwrap();
        q.enqueue_with(
            "work",
            b"b".to_vec(),
            EnqueueOptions {
                max_attempts: Some(1),
                ..EnqueueOptions::default()
            },
        )
        .await
        .unwrap();
        let claimed = q
            .claim_batch("work", 2, Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(claimed.len(), 2);

        clock.advance(Duration::from_secs(31));
        q.reap_now().await.unwrap();

        for claim in &claimed {
            assert!(
                q.core
                    .lease_registry
                    .leases(&qn("work"), &claim.id)
                    .is_empty()
            );
            let key = claim.key().record_key();
            assert!(q.core.db.get(&key).await.unwrap().is_none());
        }
        let stats = q.view().stats("work").await.unwrap();
        assert_eq!(stats.claimed, 0);
        assert_eq!(stats.pending, 1);
        assert_eq!(stats.dead, 1);

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn stale_settlement_after_reaper_requeue_is_rejected() {
        let clock = MockClock::new(1_700_000_000_000);
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();

        let id = q.enqueue("work", b"payload".to_vec()).await.unwrap();
        let stale = q
            .claim("work", Duration::from_millis(1))
            .await
            .unwrap()
            .unwrap();

        clock.advance(Duration::from_millis(2));
        q.reap_now().await.unwrap();

        let stats = q.view().stats("work").await.unwrap();
        assert_eq!(stats.pending, 1);
        assert_eq!(stats.claimed, 0);

        assert!(matches!(q.ack(&stale).await, Err(Error::ClaimLost)));
        assert!(matches!(
            q.nack(&stale, "late failure").await,
            Err(Error::ClaimLost)
        ));
        assert!(matches!(
            q.dead_letter(&stale, "late permanent failure").await,
            Err(Error::ClaimLost)
        ));

        assert!(matches!(
            stale.lease().ensure_at_least(Duration::from_secs(30)),
            Err(Error::ClaimLost)
        ));

        let stats = q.view().stats("work").await.unwrap();
        assert_eq!(stats.pending, 1);
        assert_eq!(stats.claimed, 0);
        assert_eq!(stats.done, 0);
        assert_eq!(stats.dead, 0);

        let fresh = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fresh.id, id);
        assert_eq!(fresh.attempts, 2);
        q.ack(&fresh).await.unwrap();

        let stats = q.view().stats("work").await.unwrap();
        assert_eq!(stats.pending, 0);
        assert_eq!(stats.claimed, 0);
        assert_eq!(stats.done, 1);
        assert_eq!(stats.dead, 0);

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_settlement_after_a_reaper_dead_letter_is_rejected_without_its_effects() {
        let clock = MockClock::new(1_700_000_000_000);
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();

        let id = q
            .enqueue_with(
                "work",
                b"payload".to_vec(),
                EnqueueOptions {
                    max_attempts: Some(1),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let stale = q
            .claim("work", Duration::from_millis(1))
            .await
            .unwrap()
            .unwrap();

        clock.advance(Duration::from_millis(2));
        q.reap_now().await.unwrap();

        let dead = q.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(dead.status, JobStatus::Dead);
        let stats = q.view().stats("work").await.unwrap();
        assert_eq!(stats.pending, 0);
        assert_eq!(stats.claimed, 0);
        assert_eq!(stats.dead, 1);

        let effects = || crate::SettlementEffects::default().kv_put(b"k".to_vec(), b"v".to_vec());
        assert!(matches!(q.ack(&stale).await, Err(Error::ClaimLost)));
        assert!(matches!(
            q.nack_with(&stale, "late failure", effects()).await,
            Err(Error::ClaimLost)
        ));
        assert!(matches!(
            q.dead_letter_with(&stale, "late permanent failure", effects())
                .await,
            Err(Error::ClaimLost)
        ));
        assert!(q.view().kv_get(b"k").await.unwrap().is_none());

        assert!(matches!(
            stale.lease().ensure_at_least(Duration::from_secs(30)),
            Err(Error::ClaimLost)
        ));

        let stats = q.view().stats("work").await.unwrap();
        assert_eq!(stats.pending, 0);
        assert_eq!(stats.claimed, 0);
        assert_eq!(stats.done, 0);
        assert_eq!(stats.dead, 1);
        assert!(
            q.claim("work", Duration::from_secs(30))
                .await
                .unwrap()
                .is_none()
        );

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn ack_succeeds_on_expired_lease_before_reaper_runs() {
        // Settlement is fenced on the claim id. The claim stays settleable past
        // its lease expiry until the reaper requeues the job.
        let clock = MockClock::new(1_700_000_000_000);
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();

        q.enqueue("work", b"payload".to_vec()).await.unwrap();
        let job = q
            .claim("work", Duration::from_millis(1))
            .await
            .unwrap()
            .unwrap();

        clock.advance(Duration::from_secs(5));

        q.ack(&job).await.unwrap();

        let stats = q.view().stats("work").await.unwrap();
        assert_eq!(stats.pending, 0);
        assert_eq!(stats.claimed, 0);
        assert_eq!(stats.done, 1);
        assert_eq!(stats.dead, 0);
        assert!(
            q.claim("work", Duration::from_secs(30))
                .await
                .unwrap()
                .is_none()
        );

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_cancel_persists_across_reaper_requeue() {
        // Claim -> cancel -> drop the job back to pending via the reaper (lease
        // elapsed) -> re-claim sees cancel_requested and a pre-fired token.
        //
        // Disable the auto-reaper so the cancel definitely happens while the
        // job is Claimed, and trigger the requeue manually with reap_now.
        let clock = MockClock::new(1_700_000_000_000);
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            reaper_interval: Duration::from_secs(3600),
            ..no_backoff_opts()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();

        q.enqueue("work", b"payload".to_vec()).await.unwrap();
        let job1 = q
            .claim("work", Duration::from_millis(50))
            .await
            .unwrap()
            .unwrap();
        let first_token = job1.cancel_token().clone();
        assert_eq!(q.cancel(&job1.id).await.unwrap(), CancelOutcome::Requested,);
        assert!(first_token.is_cancelled());
        assert!(
            q.view()
                .get_job(&job1.id)
                .await
                .unwrap()
                .unwrap()
                .cancel_requested,
            "cancel_requested must persist on the claimed record",
        );

        // Force lease expiry, then trigger the reaper.
        clock.advance(Duration::from_millis(100));
        q.reap_now().await.unwrap();

        let job2 = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(job1.id, job2.id);
        assert!(job2.cancel_requested);
        assert!(
            job2.cancel_token().is_cancelled(),
            "re-claim should surface a pre-cancelled token",
        );

        q.ack(&job2).await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_reaped_claim_leaves_no_cancel_token_entry() {
        let clock = MockClock::new(1_700_000_000_000);
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            reaper_interval: Duration::from_secs(3600),
            ..no_backoff_opts()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();

        let id = q.enqueue("work", b"payload".to_vec()).await.unwrap();
        let claim = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        let token = claim.cancel_token().clone();

        clock.advance(Duration::from_secs(31));
        q.reap_now().await.unwrap();
        assert!(q.core.lease_registry.leases(&qn("work"), &id).is_empty());
        assert!(!q.core.lease_registry.cancel(&qn("work"), &id));
        assert!(!token.is_cancelled());

        // The requeued job does not have an entry to fire.
        assert_eq!(q.cancel(&id).await.unwrap(), CancelOutcome::Removed);
        assert_eq!(q.core.lease_registry.len(), 0);
        q.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn test_retention_is_per_queue_on_ack_and_sweep() {
        // Two queues sharing one Queue instance, with very different retention
        // policies. The default-config queue ("transient") drops jobs on ack,
        // and the per-queue override ("kept") retains them. Then the same
        // background reaper sweep must respect each queue's window.
        let clock = MockClock::new(1_700_000_000_000);
        let reaper_interval = Duration::from_millis(10);
        let kept_retention = Duration::from_millis(50);

        let opts = OpenOptions {
            reaper_interval,
            default_queue_config: QueueConfig {
                keep_done_jobs: None,
                ..QueueConfig::default()
            },
            queue_configs: HashMap::from([(
                "kept".to_string(),
                QueueConfig {
                    keep_done_jobs: Some(kept_retention),
                    ..QueueConfig::default()
                },
            )]),
            clock: Arc::new(clock.clone()),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();

        let kept_id = q.enqueue("kept", b"a".to_vec()).await.unwrap();
        let transient_id = q.enqueue("transient", b"b".to_vec()).await.unwrap();

        let kept_job = q
            .claim("kept", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        let transient_job = q
            .claim("transient", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.ack(&kept_job).await.unwrap();
        q.ack(&transient_job).await.unwrap();

        // The "transient" queue does not have a retention: ack dropped the
        // record.
        assert!(
            q.view().get_job(&transient_id).await.unwrap().is_none(),
            "queues without keep_done_jobs must drop on ack"
        );
        // The "kept" queue has retention: ack preserved the record.
        assert!(
            q.view().get_job(&kept_id).await.unwrap().is_some(),
            "queues with keep_done_jobs must retain on ack"
        );

        // Fire a reaper tick before the retention window elapses: the kept
        // record must stay.
        tokio::time::sleep(reaper_interval * 2).await;
        assert!(
            q.view().get_job(&kept_id).await.unwrap().is_some(),
            "reaper sweep before retention elapses must not purge"
        );

        // Advance the test clock past the retention window. The next reaper
        // tick purges the record.
        clock.advance(kept_retention + Duration::from_millis(10));
        tokio::time::sleep(reaper_interval * 2).await;
        assert!(
            q.view().get_job(&kept_id).await.unwrap().is_none(),
            "reaper sweep after retention elapses must purge"
        );

        q.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn test_dead_retention_is_per_queue() {
        // Two queues with different dead-letter retention windows. The same
        // reaper sweep purges the short-window queue's record while leaving the
        // long-window one intact.
        let clock = MockClock::new(1_700_000_000_000);
        let reaper_interval = Duration::from_millis(10);
        let ephemeral_retention = Duration::from_millis(50);

        let opts = OpenOptions {
            reaper_interval,
            default_queue_config: QueueConfig {
                dead_retention: Some(Duration::from_secs(3600)),
                ..QueueConfig::default()
            },
            queue_configs: HashMap::from([(
                "ephemeral".to_string(),
                QueueConfig {
                    dead_retention: Some(ephemeral_retention),
                    ..QueueConfig::default()
                },
            )]),
            clock: Arc::new(clock.clone()),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();

        for queue in ["ephemeral", "durable"] {
            q.enqueue_with(
                queue,
                b"x".to_vec(),
                EnqueueOptions {
                    max_attempts: Some(1),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let job = q
                .claim(queue, Duration::from_secs(30))
                .await
                .unwrap()
                .unwrap();
            q.nack(&job, "fatal").await.unwrap();
        }

        assert_eq!(
            q.view()
                .dead_jobs("ephemeral", None, 100)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            q.view()
                .dead_jobs("durable", None, 100)
                .await
                .unwrap()
                .len(),
            1
        );

        clock.advance(ephemeral_retention + Duration::from_millis(10));
        tokio::time::sleep(reaper_interval * 2).await;

        assert_eq!(
            q.view()
                .dead_jobs("ephemeral", None, 100)
                .await
                .unwrap()
                .len(),
            0,
            "short-retention queue must be purged"
        );
        assert_eq!(
            q.view()
                .dead_jobs("durable", None, 100)
                .await
                .unwrap()
                .len(),
            1,
            "long-retention queue must be untouched by the same sweep"
        );

        q.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn sweep_victim_keeps_a_job_dead_lettered_again_after_the_scan() {
        let clock = MockClock::new(1_700_000_000_000);
        let retention = Duration::from_millis(50);
        let opts = OpenOptions {
            reaper_interval: Duration::from_secs(3600),
            default_queue_config: QueueConfig {
                dead_retention: Some(retention),
                ..QueueConfig::default()
            },
            clock: Arc::new(clock.clone()),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();
        let fail_once = || async {
            let job = q
                .claim("work", Duration::from_secs(30))
                .await
                .unwrap()
                .unwrap();
            q.nack(&job, "fatal").await.unwrap();
        };
        let options = EnqueueOptions {
            max_attempts: Some(1),
            ..Default::default()
        };
        let id = q
            .enqueue_with("work", b"x".to_vec(), options)
            .await
            .unwrap();
        fail_once().await;

        // The record that the sweep's scan reads once its retention has ended.
        let key = crate::keys::dead_key(&qn("work"), &id);
        let value = q.core.db.get(&key).await.unwrap().unwrap();
        let victim = Victim {
            job: JobRecord::decode(&key, &value).unwrap(),
            key,
            value,
            at_in_key: None,
        };
        clock.advance(retention * 2);

        // Before the sweep reaches the victim, the job is revived and fails
        // again.
        q.requeue_dead_job(&id).await.unwrap();
        fail_once().await;
        let history = q.view().attempt_history(&id).await.unwrap();
        q.core.sweep_victim(&victim).await.unwrap();

        let job = q.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Dead);
        assert_eq!(job.failed_at, Some(clock.now_ms()));
        assert_eq!(q.view().attempt_history(&id).await.unwrap(), history);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn an_ack_kept_after_an_empty_done_sweep_is_swept_at_its_expiry() {
        let initial = 1_700_000_000_000_u64;
        let clock = MockClock::new(initial);
        let retention = Duration::from_millis(50);
        let opts = OpenOptions {
            default_queue_config: QueueConfig {
                keep_done_jobs: Some(retention),
                ..QueueConfig::default()
            },
            clock: Arc::new(clock.clone()),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();
        let mut reaper = Reaper::new(q.core.clone());

        // A sweep over an empty done key space leaves the bound at the maximum,
        // and the ack that follows lowers it.
        reaper.step().await.unwrap();
        q.enqueue("work", b"x".to_vec()).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.ack(&job).await.unwrap();

        clock.advance(retention);
        reaper.step().await.unwrap();
        assert!(q.view().get_job(&job.id).await.unwrap().is_some());

        clock.advance(Duration::from_millis(1));
        reaper.step().await.unwrap();
        assert!(q.view().get_job(&job.id).await.unwrap().is_none());
        q.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn test_done_retention_uses_completion_time_not_enqueue_time() {
        // Both the scheduler (`run_at < now_ms`) and the retention sweep
        // (`completed_at < now_ms - retention`) compare against the queue's
        // clock, so virtualising it via `MockClock` is enough to run both
        // deterministically.
        let initial = 1_700_000_000_000_u64;
        let clock = MockClock::new(initial);
        let reaper_interval = Duration::from_millis(10);
        let retention = Duration::from_millis(50);
        let schedule_delay = Duration::from_millis(220);
        let opts = OpenOptions {
            reaper_interval,
            default_queue_config: QueueConfig {
                keep_done_jobs: Some(retention),
                ..QueueConfig::default()
            },
            clock: Arc::new(clock.clone()),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();

        // Construct `run_at` from the mock clock so it is comparable to the
        // queue's `now_ms` without relying on the system clock.
        let run_at = std::time::UNIX_EPOCH + Duration::from_millis(initial) + schedule_delay;
        let id = q
            .enqueue_with(
                "work",
                b"weekly".to_vec(),
                EnqueueOptions {
                    run_at: Some(run_at),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        // Advance past the schedule, promote, claim, ack.
        clock.advance(schedule_delay + Duration::from_millis(20));
        q.promote_scheduled_now().await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();

        let elapsed_since_enqueue = q.clock().now_ms().saturating_sub(job.enqueued_at);
        assert!(
            elapsed_since_enqueue > schedule_delay.as_millis() as u64,
            "enqueued_at should be well over {}ms old (was {elapsed_since_enqueue}ms)",
            schedule_delay.as_millis(),
        );
        q.ack(&job).await.unwrap();

        // Fire a reaper tick right after ack: completion is fresh relative to
        // the retention window, so the record stays even though `enqueued_at`
        // is now far older than the retention.
        tokio::time::sleep(reaper_interval * 2).await;
        let kept = q.view().get_job(&id).await.unwrap().expect(
            "fresh completion must survive the sweep regardless of how long ago the job was enqueued",
        );
        assert!(
            kept.completed_at.is_some(),
            "ack must stamp completed_at when keep_done_jobs is set"
        );

        // Advance past the retention window. The next reaper tick purges the
        // record.
        clock.advance(retention + Duration::from_millis(10));
        tokio::time::sleep(reaper_interval * 2).await;
        assert!(q.view().get_job(&id).await.unwrap().is_none());

        q.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn test_dead_retention_sweep_boundary() {
        // Move a job to dead-letter, then exercise both sides of the retention
        // cutoff with a single configured window. A reaper tick before the
        // cutoff elapses must leave the job alone, and one after it elapses
        // must purge it (along with its index pointer and the `dead` counter).
        let clock = MockClock::new(1_700_000_000_000);
        let reaper_interval = Duration::from_millis(10);
        let retention = Duration::from_millis(50);
        let opts = OpenOptions {
            reaper_interval,
            default_queue_config: QueueConfig {
                dead_retention: Some(retention),
                ..QueueConfig::default()
            },
            clock: Arc::new(clock.clone()),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();

        q.enqueue_with(
            "work",
            b"payload".to_vec(),
            EnqueueOptions {
                max_attempts: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        let id = job.id.clone();
        q.nack(&job, "fatal").await.unwrap();

        let dead = q.view().dead_jobs("work", None, 100).await.unwrap();
        assert_eq!(dead.len(), 1);
        assert!(dead[0].failed_at.is_some(), "failed_at must be stamped");
        assert_eq!(q.view().stats("work").await.unwrap().dead, 1);

        // Fire a reaper tick before the retention cutoff elapses: the dead
        // record must stay.
        tokio::time::sleep(reaper_interval * 2).await;
        assert_eq!(
            q.view().dead_jobs("work", None, 100).await.unwrap().len(),
            1
        );

        // Advance the test clock past the cutoff. The next reaper tick purges
        // the record, and the counter and index pointer must also be cleaned
        // up.
        clock.advance(retention + Duration::from_millis(10));
        tokio::time::sleep(reaper_interval * 2).await;
        assert!(
            q.view()
                .dead_jobs("work", None, 100)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            q.view().stats("work").await.unwrap().dead,
            0,
            "dead counter must reflect the sweep"
        );
        assert!(q.view().get_job(&id).await.unwrap().is_none());

        q.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn test_requeue_dead_rejects_stale_record_after_retention_sweep() {
        let clock = MockClock::new(1_700_000_000_000);
        let reaper_interval = Duration::from_millis(10);
        let retention = Duration::from_millis(50);
        let q = Queue::open_with_options(
            make_store(),
            "test",
            OpenOptions {
                reaper_interval,
                default_queue_config: QueueConfig {
                    dead_retention: Some(retention),
                    ..Default::default()
                },
                clock: Arc::new(clock.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        q.enqueue_with(
            "work",
            b"payload".to_vec(),
            EnqueueOptions {
                max_attempts: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.nack(&job, "fatal").await.unwrap();

        let dead = q
            .view()
            .dead_jobs("work", None, 100)
            .await
            .unwrap()
            .pop()
            .unwrap();
        clock.advance(retention + Duration::from_millis(10));
        tokio::time::sleep(reaper_interval * 2).await;

        assert!(
            q.view()
                .dead_jobs("work", None, 100)
                .await
                .unwrap()
                .is_empty()
        );
        let err = q.requeue_dead_job(&dead.id).await.unwrap_err();
        assert!(matches!(err, Error::JobNotFound(_)));
        assert_eq!(q.view().stats("work").await.unwrap().pending, 0);
        assert_eq!(q.view().stats("work").await.unwrap().dead, 0);

        q.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn done_retention_keeps_the_payload_object_until_the_sweep() {
        let clock = MockClock::new(1_700_000_000_000);
        let reaper_interval = Duration::from_millis(10);
        let retention = Duration::from_millis(20);
        let store = make_store();
        let opts = OpenOptions {
            reaper_interval,
            default_queue_config: QueueConfig {
                keep_done_jobs: Some(retention),
                ..QueueConfig::default()
            },
            clock: Arc::new(clock.clone()),
            payload_offload_threshold: Some(64),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(store.clone(), "test", opts)
            .await
            .unwrap();

        let payload = vec![9u8; 256];
        let id = q.enqueue("work", payload.clone()).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.ack(&job).await.unwrap();

        // The done record is kept, so the payload object stays and a payload
        // read fetches it.
        assert_eq!(object_count(&store, "test-payloads").await, 1);
        let done = q.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(
            q.view().payload(&done).await.unwrap().as_deref(),
            Some(payload.as_slice())
        );

        clock.advance(retention + Duration::from_millis(10));
        tokio::time::sleep(reaper_interval * 2).await;

        assert!(q.view().get_job(&id).await.unwrap().is_none());
        wait_for_object_count(&store, "test-payloads", 0).await;
        q.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn dead_retention_sweep_deletes_the_payload_object() {
        let clock = MockClock::new(1_700_000_000_000);
        let reaper_interval = Duration::from_millis(10);
        let retention = Duration::from_millis(20);
        let store = make_store();
        let opts = OpenOptions {
            reaper_interval,
            default_queue_config: QueueConfig {
                dead_retention: Some(retention),
                ..QueueConfig::default()
            },
            clock: Arc::new(clock.clone()),
            payload_offload_threshold: Some(64),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(store.clone(), "test", opts)
            .await
            .unwrap();

        q.enqueue("work", vec![5u8; 256]).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.dead_letter(&job, "permanent").await.unwrap();
        assert_eq!(object_count(&store, "test-payloads").await, 1);

        clock.advance(retention + Duration::from_millis(10));
        tokio::time::sleep(reaper_interval * 2).await;

        assert!(
            q.view()
                .dead_jobs("work", None, 10)
                .await
                .unwrap()
                .is_empty()
        );
        wait_for_object_count(&store, "test-payloads", 0).await;
        q.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_swept_record_keeps_its_payload_object_until_its_removal_is_durable() {
        let clock = MockClock::new(1_700_000_000_000);
        let reaper_interval = Duration::from_millis(10);
        let retention = Duration::from_millis(20);
        let faults = FaultStore::wrap();
        let store: Arc<dyn ObjectStore> = faults.clone();
        let opts = |dead_retention| OpenOptions {
            reaper_interval,
            default_queue_config: QueueConfig {
                dead_retention,
                ..QueueConfig::default()
            },
            clock: Arc::new(clock.clone()),
            payload_offload_threshold: Some(64),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(store.clone(), "test", opts(Some(retention)))
            .await
            .unwrap();
        let id = q.enqueue("work", vec![5u8; 256]).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.dead_letter(&job, "permanent").await.unwrap();

        // The sweep removes the record without awaiting durability, and its
        // flush stalls on the unavailable store. The queue is dropped without a
        // close, which simulates a crash before the removal is durable.
        faults.fail_puts(true);
        clock.advance(retention + Duration::from_millis(10));
        tokio::time::sleep(reaper_interval * 2).await;
        assert_eq!(object_count(&store, "test-payloads").await, 1);
        drop(q);

        faults.fail_puts(false);
        let q = Queue::open_with_options(store, "test", opts(None))
            .await
            .unwrap();
        let dead = q.view().get_job(&id).await.unwrap().unwrap();
        let payload = q.view().payload(&dead).await.unwrap();
        assert_eq!(payload.as_deref(), Some(&[5u8; 256][..]));
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn reaper_dead_letter_preserves_the_payload_object() {
        let clock = MockClock::new(1_700_000_000_000);
        let store = make_store();
        let opts = OpenOptions {
            default_queue_config: QueueConfig {
                max_attempts: 1,
                ..QueueConfig::default()
            },
            clock: Arc::new(clock.clone()),
            payload_offload_threshold: Some(64),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(store.clone(), "test", opts)
            .await
            .unwrap();

        let payload = vec![2u8; 256];
        let id = q.enqueue("work", payload.clone()).await.unwrap();
        let job = q
            .claim("work", Duration::from_millis(10))
            .await
            .unwrap()
            .unwrap();
        drop(job);
        clock.advance(Duration::from_millis(20));
        q.reap_now().await.unwrap();

        let dead = q.view().dead_jobs("work", None, 10).await.unwrap();
        assert_eq!(dead.len(), 1);
        assert_eq!(dead[0].id, id);
        assert_eq!(
            q.view().payload(&dead[0]).await.unwrap().as_deref(),
            Some(payload.as_slice())
        );
        assert_eq!(
            object_count(&store, "test-payloads").await,
            1,
            "reaper-driven dead-letter must preserve the payload object"
        );
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_reaper_dead_letter_settles_its_waiter_after_the_flush() {
        let clock = MockClock::new(1_700_000_000_000);
        let faults = FaultStore::wrap();
        let store: Arc<dyn ObjectStore> = faults.clone();
        let opts = OpenOptions {
            default_queue_config: QueueConfig {
                max_attempts: 1,
                ..QueueConfig::default()
            },
            clock: Arc::new(clock.clone()),
            reaper_interval: Duration::from_secs(3600),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(store, "test", opts).await.unwrap();
        let q = Arc::new(q);
        let id = q.enqueue("work", b"p".to_vec()).await.unwrap();
        let lease = Duration::from_millis(10);
        q.claim("work", lease).await.unwrap().unwrap();
        let waiter = tokio::spawn({
            let (q, id) = (q.clone(), id.clone());
            async move { q.wait_for_completion(&id).await }
        });
        while !q.core.completion_waiters.has_waiter() {
            tokio::task::yield_now().await;
        }

        faults.wal_put_gate.hold_next();
        clock.advance(Duration::from_millis(20));
        q.reap_now().await.unwrap();
        faults.wal_put_gate.reached().await;
        // The dead record is applied, and its flush has not completed.
        let job = q.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Dead);
        assert!(!waiter.is_finished());

        faults.wal_put_gate.release();
        let outcome = waiter.await.unwrap().unwrap();
        assert!(matches!(outcome, WaitOutcome::Dead(_)), "{outcome:?}");
        Arc::into_inner(q).unwrap().close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn dead_retention_sweep_removes_attempt_history() {
        let clock = MockClock::new(1_700_000_000_000);
        let reaper_interval = Duration::from_millis(10);
        let retention = Duration::from_millis(20);
        let opts = OpenOptions {
            reaper_interval,
            clock: Arc::new(clock.clone()),
            default_queue_config: QueueConfig {
                dead_retention: Some(retention),
                ..QueueConfig::default()
            },
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();
        let id = q.enqueue("work", b"x".to_vec()).await.unwrap();

        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.dead_letter(&job, "failed").await.unwrap();
        assert_eq!(q.view().attempt_history(&id).await.unwrap().len(), 1);

        clock.advance(retention + Duration::from_millis(10));
        tokio::time::sleep(reaper_interval * 2).await;

        assert!(q.view().get_job(&id).await.unwrap().is_none());
        assert!(q.view().attempt_history(&id).await.unwrap().is_empty());
        q.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn done_retention_sweep_removes_attempt_history() {
        let clock = MockClock::new(1_700_000_000_000);
        let reaper_interval = Duration::from_millis(10);
        let retention = Duration::from_millis(20);
        let opts = OpenOptions {
            reaper_interval,
            clock: Arc::new(clock.clone()),
            default_queue_config: QueueConfig {
                keep_done_jobs: Some(retention),
                ..QueueConfig::default()
            },
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();
        let id = q.enqueue("work", b"x".to_vec()).await.unwrap();

        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.ack(&job).await.unwrap();
        assert_eq!(q.view().attempt_history(&id).await.unwrap().len(), 1);

        clock.advance(retention + Duration::from_millis(10));
        tokio::time::sleep(reaper_interval * 2).await;

        assert!(q.view().get_job(&id).await.unwrap().is_none());
        assert!(q.view().attempt_history(&id).await.unwrap().is_empty());
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn attempt_history_records_lease_expiries() {
        let clock = MockClock::new(1_700_000_000_000);
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            default_queue_config: QueueConfig {
                max_attempts: 2,
                ..QueueConfig::default()
            },
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();
        let id = q.enqueue("work", b"x".to_vec()).await.unwrap();
        let lease = Duration::from_secs(10);

        q.claim("work", lease).await.unwrap().unwrap();
        clock.advance(lease + Duration::from_secs(1));
        q.reap_now().await.unwrap();

        q.claim("work", lease).await.unwrap().unwrap();
        clock.advance(lease + Duration::from_secs(1));
        q.reap_now().await.unwrap();

        let history = q.view().attempt_history(&id).await.unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].outcome, AttemptOutcome::LeaseExpired);
        assert_eq!(history[0].attempt, 1);
        assert_eq!(history[0].error, None);
        assert_eq!(history[1].outcome, AttemptOutcome::DeadLettered);
        assert_eq!(history[1].attempt, 2);
        assert_eq!(history[1].error.as_deref(), Some("lease expired"));
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn an_unreapable_job_does_not_block_the_leases_behind_it() {
        let clock = MockClock::new(1_700_000_000_000);
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();

        let poison = q.enqueue("work", b"a".to_vec()).await.unwrap();
        let healthy = q.enqueue("work", b"b".to_vec()).await.unwrap();
        let claims = q
            .claim_batch("work", 2, Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(claims.len(), 2);

        // The poisoned record sorts first, both jobs sharing an expiry.
        let poisoned = claims.iter().find(|c| c.id == poison).unwrap();
        q.core
            .db
            .put(poisoned.key().record_key(), b"not messagepack")
            .await
            .unwrap();

        clock.advance(Duration::from_secs(31));
        q.reap_now().await.unwrap();

        assert_eq!(
            q.view().get_job(&healthy).await.unwrap().unwrap().status,
            JobStatus::Pending
        );
        // The poisoned job's entry is kept for a later tick, and the healthy
        // job's was removed by its requeue.
        assert_eq!(q.core.lease_registry.len(), 1);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_claim_held_at_close_is_requeued_at_open() {
        let clock = MockClock::new(1_700_000_000_000);
        let opts = || OpenOptions {
            clock: Arc::new(clock.clone()),
            ..OpenOptions::default()
        };
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", opts())
            .await
            .unwrap();
        let id = q.enqueue("work", b"payload".to_vec()).await.unwrap();
        let claim = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        // Drop the claim without settling it, as a crashed worker does.
        drop(claim);
        q.close().await.unwrap();

        // A claim present at open belongs to a process that no longer has the
        // store open, so it is requeued immediately, before its lease expires.
        let q = Queue::open_with_options(store, "test", opts())
            .await
            .unwrap();
        let job = q.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Pending);
        let stats = q.view().stats("work").await.unwrap();
        assert_eq!(stats.pending, 1);
        assert_eq!(stats.claimed, 0);
        let history = q.view().attempt_history(&id).await.unwrap();
        assert_eq!(history.last().unwrap().outcome, AttemptOutcome::Interrupted);

        // The requeued job is claimable at once: its pending insert is recorded
        // against the restored clean-close bound. The next attempt is consumed
        // by the re-claim.
        let reclaim = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reclaim.id, id);
        assert_eq!(reclaim.attempts, 2);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_claim_out_of_attempts_is_dead_lettered_at_open() {
        let clock = MockClock::new(1_700_000_000_000);
        let opts = || OpenOptions {
            clock: Arc::new(clock.clone()),
            ..OpenOptions::default()
        };
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", opts())
            .await
            .unwrap();
        let id = q
            .enqueue_with(
                "work",
                b"payload".to_vec(),
                EnqueueOptions {
                    max_attempts: Some(1),
                    ..EnqueueOptions::default()
                },
            )
            .await
            .unwrap();
        let claim = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        drop(claim);
        q.close().await.unwrap();

        let q = Queue::open_with_options(store, "test", opts())
            .await
            .unwrap();
        let job = q.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Dead);
        let stats = q.view().stats("work").await.unwrap();
        assert_eq!(stats.dead, 1);
        assert_eq!(stats.claimed, 0);
        q.close().await.unwrap();
    }
}
