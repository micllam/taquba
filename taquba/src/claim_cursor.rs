use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use tokio::sync::Notify;

use crate::committer::AtCommit;
use crate::keys::QueueName;

/// Upper bound on wakeups issued for one batch of inserts. Beyond the cap,
/// woken workers drain the backlog by looping on claim, and
/// `Notify::notify_one` stores at most one permit when no task is waiting, so
/// further calls do not wake a task.
const MAX_INSERT_WAKEUPS: usize = 64;

/// Per-queue in-process claim state: a scan-start bound, a pending-insert
/// epoch, the insert wakeup and the claim lock.
///
/// The scan-start bound is the position the next claim scans from, skipping the
/// tombstone band left by previously claimed (and deleted) pending entries.
/// After a claim it excludes the claimed key. After an insert at or before it,
/// it moves back to include the inserted key. The invariant is that every live
/// pending key sorts at or after the bound, so the claim path only falls back
/// to a front prefix scan when the bound is unknown (after a process start or
/// restart).
///
/// The epoch counts committed pending inserts. When a claim's full prefix scan
/// ends without a live key, it records the epoch it observed before its
/// transaction began. Until the next insert bumps the epoch, subsequent claims
/// return `None` without scanning. Without this, every poll of an empty queue
/// re-scans the tombstone band from the front, which grows with every job
/// claimed after the last compaction.
///
/// The state lives in the process only. After each open the first claim of a
/// queue scans its pending prefix from the front and sets the bound.
#[derive(Default)]
pub(crate) struct ClaimCursor {
    inner: Arc<Mutex<HashMap<QueueName, QueueClaimState>>>,
}

/// Where the next claim scan starts.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct ScanFrom {
    pub(crate) key: Bytes,
    /// `true` when `key` itself can be live (it was inserted at or before the
    /// previous bound), and `false` when `key` was claimed and the scan starts
    /// strictly after it.
    pub(crate) inclusive: bool,
}

#[derive(Default)]
struct QueueClaimState {
    scan_from: Option<ScanFrom>,
    /// Bumped after every committed pending insert.
    epoch: u64,
    /// The epoch observed by a claim whose full prefix scan ended without a
    /// key. While it equals `epoch`, the queue is known empty.
    empty_as_of: Option<u64>,
    /// Smallest key inserted at or after the bound, among the inserts recorded
    /// after [`ClaimCursor::advance`] last consumed it. Because job ids are
    /// generated before their enqueue transaction commits, a key can sort below
    /// keys an in-flight claim is about to advance past while still sorting
    /// after the bound when its insert is recorded. `advance` clamps to this
    /// key so the bound never jumps over an insert that the claim's snapshot
    /// can miss.
    min_insert_ahead: Option<Bytes>,
    /// Queue-scoped wakeup for tasks waiting in `claim_with_wait` or
    /// `wait_for_jobs_on`. Each recorded insert issues one `notify_one`, which
    /// wakes one waiting worker per job and leaves the rest of the pool
    /// waiting.
    wakeup: Arc<Notify>,
    /// Held across the queue's claim transaction, so same-queue claim attempts
    /// serialise here in place of a transaction-conflict retry. Per queue, so
    /// different queues' claims run in parallel.
    claim_lock: Arc<tokio::sync::Mutex<()>>,
}

impl QueueClaimState {
    /// Whether a full scan ended without a live key and no insert followed.
    fn known_empty(&self) -> bool {
        self.empty_as_of == Some(self.epoch)
    }
}

/// Snapshot of one queue's claim-scan state, taken at the start of a claim
/// attempt.
pub(crate) struct ClaimScanStart {
    pub(crate) scan_from: Option<ScanFrom>,
    pub(crate) epoch: u64,
    pub(crate) known_empty: bool,
}

impl ClaimCursor {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Snapshot the scan state for one claim attempt. The epoch must be read
    /// before the claim's transaction begins: emptiness recorded against it is
    /// then revoked by any insert that the transaction's snapshot can miss.
    pub(crate) fn begin_claim(&self, queue: &str) -> ClaimScanStart {
        let map = self.inner.lock().unwrap();
        match map.get(queue) {
            Some(s) => ClaimScanStart {
                scan_from: s.scan_from.clone(),
                epoch: s.epoch,
                known_empty: s.known_empty(),
            },
            None => ClaimScanStart {
                scan_from: None,
                epoch: 0,
                known_empty: false,
            },
        }
    }

    /// Advance the scan start past `claimed`, without ever moving it past a key
    /// that the claim's snapshot can miss. The advance is dropped entirely if
    /// an insert moved the bound back while the claim was in flight (the next
    /// claim scans from the moved bound instead). Otherwise it is clamped to
    /// the smallest key inserted after the bound in the interval after the
    /// previous advance. Such a key can commit after the claim's snapshot and
    /// still sort at or below `claimed` (a key equal to `claimed` is a reinsert
    /// of the job the claim took, requeued after its lease expired within the
    /// claim).
    pub(crate) fn advance(
        &self,
        _at_commit: &AtCommit,
        queue: &QueueName,
        claimed: Bytes,
        observed: &ClaimScanStart,
    ) {
        let mut map = self.inner.lock().unwrap();
        let s = map.entry(queue.clone()).or_default();
        if s.scan_from != observed.scan_from {
            return;
        }
        s.scan_from = match s.min_insert_ahead.take() {
            Some(min) if min.as_ref() <= claimed.as_ref() => Some(ScanFrom {
                key: min,
                inclusive: true,
            }),
            _ => Some(ScanFrom {
                key: claimed,
                inclusive: false,
            }),
        };
    }

    /// Record that a full scan of the pending prefix ended without a live key,
    /// as of the `observed` snapshot the attempt began with. The scan-start
    /// bound is kept: nothing is live before it, and an insert before it moves
    /// it. Claims short-circuit to `None` until the next insert bumps the epoch
    /// past the snapshot's.
    pub(crate) fn mark_empty(&self, queue: &QueueName, observed: &ClaimScanStart) {
        let mut map = self.inner.lock().unwrap();
        let s = map.entry(queue.clone()).or_default();
        s.empty_as_of = Some(observed.epoch);
    }

    /// Whether a full scan of `queue` ended without a live key and no insert
    /// followed. Read without a claim attempt, before the claim lock is taken.
    pub(crate) fn known_empty(&self, queue: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .get(queue)
            .is_some_and(QueueClaimState::known_empty)
    }

    /// Record `count` committed pending inserts whose smallest key is
    /// `min_key`: bump the epoch, revoking any emptiness recorded against an
    /// earlier one, update the scan state so no claim can miss the key, and
    /// issue one queue-scoped wakeup per insert (capped) so waiting workers
    /// wake one per job.
    ///
    /// The scan-start bound moves back to include `min_key` when a scan from it
    /// skips the key. When no bound exists, one is set only if a prior scan
    /// ended without a live key and no insert was recorded after it. Otherwise
    /// keys from before this process can be live, and claims must keep falling
    /// back to the front scan. A key that a scan from the bound already yields
    /// is recorded for [`Self::advance`] to clamp to, because an in-flight
    /// claim can otherwise advance the bound past it.
    ///
    /// Every site that writes pending keys (enqueue, batch enqueue,
    /// nack-requeue, dead-job requeue, reaper-requeue, scheduler promotion)
    /// calls this *after* its transaction commits. A call before the commit
    /// lets a concurrent claim scan miss the job and record emptiness at the
    /// already-bumped epoch, and the job then waits for the next insert.
    pub(crate) fn note_pending_inserts(
        &self,
        _at_commit: &AtCommit,
        queue: &QueueName,
        min_key: &[u8],
        count: usize,
    ) {
        let wakeup = {
            let mut map = self.inner.lock().unwrap();
            let s = map.entry(queue.clone()).or_default();
            let was_known_empty = s.known_empty();
            s.epoch += 1;
            let include_min_key = match &s.scan_from {
                // Move the bound back when a scan from it skips the key.
                Some(sf) => {
                    min_key < sf.key.as_ref() || (min_key == sf.key.as_ref() && !sf.inclusive)
                }
                // Bound unknown (process start or restart): a bound is set only
                // when a scan ended without a live key. Otherwise keys from
                // before this process can be live, and claims keep falling back
                // to the front scan.
                None => was_known_empty,
            };
            if include_min_key {
                s.scan_from = Some(ScanFrom {
                    key: Bytes::copy_from_slice(min_key),
                    inclusive: true,
                });
                s.min_insert_ahead = None;
            } else {
                // A scan from the bound already yields the key (or no bound is
                // set yet), but an in-flight claim can advance the bound past
                // it. Record the key so that the advance clamps.
                let key = Bytes::copy_from_slice(min_key);
                let is_new_min = s
                    .min_insert_ahead
                    .as_ref()
                    .is_none_or(|min| key.as_ref() < min.as_ref());
                if is_new_min {
                    s.min_insert_ahead = Some(key);
                }
            }
            s.wakeup.clone()
        };
        for _ in 0..count.min(MAX_INSERT_WAKEUPS) {
            wakeup.notify_one();
        }
    }

    /// The queue-scoped wakeup that [`Self::note_pending_inserts`] notifies,
    /// one `notify_one` per recorded insert. `notify_one` leaves a permit when
    /// no task is waiting, so a waiter that subscribes after an insert still
    /// wakes immediately.
    ///
    /// A name over the key encoding's bound cannot receive an insert, so the
    /// returned wakeup for such a name is never notified.
    pub(crate) fn wakeup_for(&self, queue: &str) -> Arc<Notify> {
        let mut map = self.inner.lock().unwrap();
        if let Some(s) = map.get(queue) {
            return s.wakeup.clone();
        }
        match QueueName::new(queue) {
            Ok(queue) => map.entry(queue).or_default().wakeup.clone(),
            Err(_) => Arc::new(Notify::new()),
        }
    }

    /// The mutex that a claim on `queue` keeps locked across its scan and
    /// commit.
    pub(crate) fn claim_lock_for(&self, queue: &QueueName) -> Arc<tokio::sync::Mutex<()>> {
        self.inner
            .lock()
            .unwrap()
            .entry(queue.clone())
            .or_default()
            .claim_lock
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn qn(name: &str) -> QueueName {
        name.parse().unwrap()
    }

    fn scan_from(key: &'static [u8], inclusive: bool) -> Option<ScanFrom> {
        Some(ScanFrom {
            key: Bytes::from_static(key),
            inclusive,
        })
    }

    #[test]
    fn begin_claim_on_unknown_queue_is_not_known_empty() {
        let state = ClaimCursor::new();
        let scan = state.begin_claim("q");
        assert!(scan.scan_from.is_none());
        assert!(!scan.known_empty);
    }

    #[test]
    fn mark_empty_short_circuits_until_next_insert() {
        let state = ClaimCursor::new();
        let scan = state.begin_claim("q");
        state.mark_empty(&qn("q"), &scan);

        assert!(state.begin_claim("q").known_empty);

        state.note_pending_inserts(
            &AtCommit::for_test(),
            &qn("q"),
            b"pending:q:00000000:job-1",
            1,
        );
        assert!(!state.begin_claim("q").known_empty);
    }

    #[test]
    fn insert_between_begin_and_mark_revokes_emptiness() {
        let state = ClaimCursor::new();
        let scan = state.begin_claim("q");
        state.note_pending_inserts(
            &AtCommit::for_test(),
            &qn("q"),
            b"pending:q:00000000:job-1",
            1,
        );
        state.mark_empty(&qn("q"), &scan);

        assert!(!state.begin_claim("q").known_empty);
    }

    #[test]
    fn mark_empty_keeps_the_scan_bound() {
        let state = ClaimCursor::new();
        let scan = state.begin_claim("q");
        state.advance(
            &AtCommit::for_test(),
            &qn("q"),
            Bytes::from_static(b"pending:q:00000000:job-5"),
            &scan,
        );
        let scan = state.begin_claim("q");
        state.mark_empty(&qn("q"), &scan);

        assert_eq!(
            state.begin_claim("q").scan_from,
            scan_from(b"pending:q:00000000:job-5", false),
        );
    }

    #[test]
    fn insert_behind_the_bound_moves_it_back_inclusively() {
        let state = ClaimCursor::new();
        let scan = state.begin_claim("q");
        state.advance(
            &AtCommit::for_test(),
            &qn("q"),
            Bytes::from_static(b"pending:q:00000000:job-5"),
            &scan,
        );

        state.note_pending_inserts(
            &AtCommit::for_test(),
            &qn("q"),
            b"pending:q:00000000:job-9",
            1,
        );
        assert_eq!(
            state.begin_claim("q").scan_from,
            scan_from(b"pending:q:00000000:job-5", false),
        );

        state.note_pending_inserts(
            &AtCommit::for_test(),
            &qn("q"),
            b"pending:q:00000000:job-3",
            1,
        );
        assert_eq!(
            state.begin_claim("q").scan_from,
            scan_from(b"pending:q:00000000:job-3", true),
        );
    }

    #[test]
    fn reinsert_of_the_claimed_key_becomes_inclusive() {
        let state = ClaimCursor::new();
        let scan = state.begin_claim("q");
        state.advance(
            &AtCommit::for_test(),
            &qn("q"),
            Bytes::from_static(b"pending:q:00000000:job-5"),
            &scan,
        );

        state.note_pending_inserts(
            &AtCommit::for_test(),
            &qn("q"),
            b"pending:q:00000000:job-5",
            1,
        );
        assert_eq!(
            state.begin_claim("q").scan_from,
            scan_from(b"pending:q:00000000:job-5", true),
        );
    }

    #[test]
    fn insert_while_known_empty_sets_the_bound_without_a_prior_one() {
        let state = ClaimCursor::new();
        let scan = state.begin_claim("q");
        state.mark_empty(&qn("q"), &scan);

        state.note_pending_inserts(
            &AtCommit::for_test(),
            &qn("q"),
            b"pending:q:00000000:job-1",
            1,
        );
        assert_eq!(
            state.begin_claim("q").scan_from,
            scan_from(b"pending:q:00000000:job-1", true),
        );
    }

    #[test]
    fn insert_with_unknown_bound_keeps_the_front_scan_fallback() {
        let state = ClaimCursor::new();
        state.note_pending_inserts(
            &AtCommit::for_test(),
            &qn("q"),
            b"pending:q:00000000:job-1",
            1,
        );
        assert!(state.begin_claim("q").scan_from.is_none());
    }

    #[test]
    fn advance_clamps_to_key_inserted_ahead_during_the_claim() {
        let state = ClaimCursor::new();
        let scan = state.begin_claim("q");
        state.advance(
            &AtCommit::for_test(),
            &qn("q"),
            Bytes::from_static(b"pending:q:00000000:job-2"),
            &scan,
        );

        // While a claim that observed the bound at job-2 is in flight, job-3
        // commits. It sorts after the bound, so it does not move it, but it
        // sorts below the keys the claim is about to advance past.
        let observed = state.begin_claim("q");
        state.note_pending_inserts(
            &AtCommit::for_test(),
            &qn("q"),
            b"pending:q:00000000:job-3",
            1,
        );
        state.advance(
            &AtCommit::for_test(),
            &qn("q"),
            Bytes::from_static(b"pending:q:00000000:job-5"),
            &observed,
        );

        assert_eq!(
            state.begin_claim("q").scan_from,
            scan_from(b"pending:q:00000000:job-3", true),
        );
    }

    #[test]
    fn advance_clamp_is_consumed_by_one_advance() {
        let state = ClaimCursor::new();
        let scan = state.begin_claim("q");
        state.advance(
            &AtCommit::for_test(),
            &qn("q"),
            Bytes::from_static(b"pending:q:00000000:job-2"),
            &scan,
        );

        let observed = state.begin_claim("q");
        state.note_pending_inserts(
            &AtCommit::for_test(),
            &qn("q"),
            b"pending:q:00000000:job-3",
            1,
        );
        state.advance(
            &AtCommit::for_test(),
            &qn("q"),
            Bytes::from_static(b"pending:q:00000000:job-5"),
            &observed,
        );

        let observed = state.begin_claim("q");
        state.advance(
            &AtCommit::for_test(),
            &qn("q"),
            Bytes::from_static(b"pending:q:00000000:job-5"),
            &observed,
        );
        assert_eq!(
            state.begin_claim("q").scan_from,
            scan_from(b"pending:q:00000000:job-5", false),
        );
    }

    #[test]
    fn advance_clamps_to_a_reinsert_of_the_claimed_key() {
        let state = ClaimCursor::new();
        let scan = state.begin_claim("q");
        state.advance(
            &AtCommit::for_test(),
            &qn("q"),
            Bytes::from_static(b"pending:q:00000000:job-2"),
            &scan,
        );

        // The claim takes job-5, whose lease expires within the claim, and the
        // reaper requeues it at its original key before the claim's bound
        // update runs.
        let observed = state.begin_claim("q");
        state.note_pending_inserts(
            &AtCommit::for_test(),
            &qn("q"),
            b"pending:q:00000000:job-5",
            1,
        );
        state.advance(
            &AtCommit::for_test(),
            &qn("q"),
            Bytes::from_static(b"pending:q:00000000:job-5"),
            &observed,
        );

        assert_eq!(
            state.begin_claim("q").scan_from,
            scan_from(b"pending:q:00000000:job-5", true),
        );
    }

    #[test]
    fn advance_ignores_clamp_keys_past_the_claimed_key() {
        let state = ClaimCursor::new();
        let scan = state.begin_claim("q");
        state.advance(
            &AtCommit::for_test(),
            &qn("q"),
            Bytes::from_static(b"pending:q:00000000:job-2"),
            &scan,
        );

        let observed = state.begin_claim("q");
        state.note_pending_inserts(
            &AtCommit::for_test(),
            &qn("q"),
            b"pending:q:00000000:job-9",
            1,
        );
        state.advance(
            &AtCommit::for_test(),
            &qn("q"),
            Bytes::from_static(b"pending:q:00000000:job-5"),
            &observed,
        );

        assert_eq!(
            state.begin_claim("q").scan_from,
            scan_from(b"pending:q:00000000:job-5", false),
        );
    }

    #[test]
    fn advance_clamps_to_key_inserted_during_a_cold_start_claim() {
        let state = ClaimCursor::new();

        // A claim after a process start finds the bound unset and front-scans.
        // While it runs, a reaper requeue inserts a key that sorts below the
        // keys the claim will advance past.
        let observed = state.begin_claim("q");
        state.note_pending_inserts(
            &AtCommit::for_test(),
            &qn("q"),
            b"pending:q:00000000:job-1",
            1,
        );
        state.advance(
            &AtCommit::for_test(),
            &qn("q"),
            Bytes::from_static(b"pending:q:00000000:job-5"),
            &observed,
        );

        assert_eq!(
            state.begin_claim("q").scan_from,
            scan_from(b"pending:q:00000000:job-1", true),
        );
    }

    #[test]
    fn advance_is_dropped_when_the_bound_moved_during_the_claim() {
        let state = ClaimCursor::new();
        let scan = state.begin_claim("q");
        state.advance(
            &AtCommit::for_test(),
            &qn("q"),
            Bytes::from_static(b"pending:q:00000000:job-5"),
            &scan,
        );

        let observed = state.begin_claim("q");
        state.note_pending_inserts(
            &AtCommit::for_test(),
            &qn("q"),
            b"pending:q:00000000:job-3",
            1,
        );
        state.advance(
            &AtCommit::for_test(),
            &qn("q"),
            Bytes::from_static(b"pending:q:00000000:job-7"),
            &observed,
        );

        assert_eq!(
            state.begin_claim("q").scan_from,
            scan_from(b"pending:q:00000000:job-3", true),
        );
    }

    use crate::test_util::*;

    #[tokio::test]
    async fn claim_finds_job_enqueued_after_empty_polls() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let lease = Duration::from_secs(5);
        assert!(q.claim("work", lease).await.unwrap().is_none());
        assert!(q.claim("work", lease).await.unwrap().is_none());

        q.enqueue("work", b"job".to_vec()).await.unwrap();

        let job = q.claim("work", lease).await.unwrap().unwrap();
        assert_eq!(job.payload, inline(b"job"));
        q.ack(&job).await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn claim_finds_batch_enqueued_after_queue_drained() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let lease = Duration::from_secs(5);
        q.enqueue("work", b"first".to_vec()).await.unwrap();
        let first = q.claim("work", lease).await.unwrap().unwrap();
        q.ack(&first).await.unwrap();
        assert!(q.claim("work", lease).await.unwrap().is_none());
        assert!(q.claim("work", lease).await.unwrap().is_none());

        q.enqueue_batch("work", vec![b"second".to_vec()])
            .await
            .unwrap();

        let second = q.claim("work", lease).await.unwrap().unwrap();
        assert_eq!(second.payload, inline(b"second"));
        q.ack(&second).await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn enqueue_wakes_one_waiting_worker_per_job() {
        let q = Arc::new(Queue::open(make_store(), "test").await.unwrap());
        let lease = Duration::from_secs(5);
        let max_wait = Duration::from_secs(60);

        let mut waiters = Vec::new();
        for _ in 0..3 {
            let q = q.clone();
            waiters.push(tokio::spawn(async move {
                q.claim_with_wait("work", lease, max_wait).await.unwrap()
            }));
        }
        tokio::task::yield_now().await;

        q.enqueue("work", b"job".to_vec()).await.unwrap();

        let mut claimed = 0;
        for handle in waiters {
            if let Some(job) = handle.await.unwrap() {
                claimed += 1;
                q.ack(&job).await.unwrap();
            }
        }
        assert_eq!(claimed, 1, "exactly one waiter wakes with the job");
    }

    #[tokio::test(start_paused = true)]
    async fn batch_enqueue_wakes_one_waiting_worker_per_job() {
        let q = Arc::new(Queue::open(make_store(), "test").await.unwrap());
        let lease = Duration::from_secs(5);
        let max_wait = Duration::from_secs(60);

        let mut waiters = Vec::new();
        for _ in 0..3 {
            let q = q.clone();
            waiters.push(tokio::spawn(async move {
                q.claim_with_wait("work", lease, max_wait).await.unwrap()
            }));
        }
        tokio::task::yield_now().await;

        q.enqueue_batch("work", vec![b"a".to_vec(), b"b".to_vec()])
            .await
            .unwrap();

        let mut claimed = 0;
        for handle in waiters {
            if let Some(job) = handle.await.unwrap() {
                claimed += 1;
                q.ack(&job).await.unwrap();
            }
        }
        assert_eq!(claimed, 2, "one waiter wakes per inserted job");
    }

    #[tokio::test(start_paused = true)]
    async fn claim_with_wait_waits_full_deadline_despite_stale_permit() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let lease = Duration::from_secs(5);

        // A successful claim_with_wait passes the wakeup on and leaves a stale
        // permit when no task is waiting.
        q.enqueue("work", b"job".to_vec()).await.unwrap();
        let job = q
            .claim_with_wait("work", lease, Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        q.ack(&job).await.unwrap();

        let start = tokio::time::Instant::now();
        let next = q
            .claim_with_wait("work", lease, Duration::from_secs(5))
            .await
            .unwrap();
        assert!(next.is_none());
        assert!(
            start.elapsed() >= Duration::from_secs(5),
            "stale permit must not end the wait early",
        );
        q.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_jobs_on_consumes_permit_from_earlier_insert() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        q.enqueue("work", b"job".to_vec()).await.unwrap();

        let start = tokio::time::Instant::now();
        q.wait_for_jobs_on("work", Duration::from_secs(60)).await;
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "insert before the wait must wake it via the stored permit",
        );

        let job = q.claim("work", Duration::from_secs(5)).await.unwrap();
        q.ack(&job.unwrap()).await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn claim_batch_claims_in_order_up_to_max() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let lease = Duration::from_secs(5);
        for payload in [b"a", b"b", b"c", b"d", b"e"] {
            q.enqueue("work", payload.to_vec()).await.unwrap();
        }

        let first = q.claim_batch("work", 3, lease).await.unwrap();
        assert_eq!(
            first.iter().map(|j| j.payload.clone()).collect::<Vec<_>>(),
            [inline(b"a"), inline(b"b"), inline(b"c")],
        );
        for job in &first {
            assert_eq!(job.status, JobStatus::Claimed);
            assert_eq!(job.attempts, 1);
            assert!(q.lease_expiry(job).is_some());
        }

        let rest = q.claim_batch("work", 3, lease).await.unwrap();
        assert_eq!(
            rest.iter().map(|j| j.payload.clone()).collect::<Vec<_>>(),
            [inline(b"d"), inline(b"e")],
        );

        for job in first.iter().chain(rest.iter()) {
            q.ack(job).await.unwrap();
        }
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn claim_batch_zero_max_claims_nothing() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        q.enqueue("work", b"job".to_vec()).await.unwrap();

        assert!(
            q.claim_batch("work", 0, Duration::from_secs(5))
                .await
                .unwrap()
                .is_empty(),
        );

        let job = q
            .claim("work", Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        q.ack(&job).await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn partial_claim_batch_marks_empty_until_next_enqueue() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let lease = Duration::from_secs(5);
        q.enqueue("work", b"only".to_vec()).await.unwrap();

        let batch = q.claim_batch("work", 8, lease).await.unwrap();
        assert_eq!(batch.len(), 1);
        assert!(q.claim("work", lease).await.unwrap().is_none());

        q.enqueue("work", b"next".to_vec()).await.unwrap();
        let next = q.claim("work", lease).await.unwrap().unwrap();
        assert_eq!(next.payload, inline(b"next"));

        q.ack(&batch[0]).await.unwrap();
        q.ack(&next).await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn claim_finds_job_requeued_by_nack_after_empty_poll() {
        let q = Queue::open_with_options(make_store(), "test", no_backoff_opts())
            .await
            .unwrap();
        let lease = Duration::from_secs(5);
        q.enqueue("work", b"job".to_vec()).await.unwrap();
        let job = q.claim("work", lease).await.unwrap().unwrap();
        assert!(q.claim("work", lease).await.unwrap().is_none());

        q.nack(&job, "retry").await.unwrap();

        let retried = q.claim("work", lease).await.unwrap().unwrap();
        assert_eq!(retried.payload, inline(b"job"));
        assert_eq!(retried.attempts, 2);
        q.ack(&retried).await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_clean_reopen_scans_each_queue_from_the_front() {
        let store = make_store();
        let lease = Duration::from_secs(5);
        let q = Queue::open(store.clone(), "test").await.unwrap();
        q.enqueue("work", b"first".to_vec()).await.unwrap();
        q.enqueue("work", b"second".to_vec()).await.unwrap();
        let first = q.claim("work", lease).await.unwrap().unwrap();
        q.ack(&first).await.unwrap();
        assert!(q.core.claim_cursor.begin_claim("work").scan_from.is_some());
        q.close().await.unwrap();

        let q = Queue::open(store, "test").await.unwrap();
        let scan = q.core.claim_cursor.begin_claim("work");
        assert!(scan.scan_from.is_none());
        assert!(!scan.known_empty);
        let second = q.claim("work", lease).await.unwrap().unwrap();
        assert_eq!(second.payload, inline(b"second"));
        q.ack(&second).await.unwrap();
        q.close().await.unwrap();
    }
}
