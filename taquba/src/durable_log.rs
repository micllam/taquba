//! The consequences of a commit that are waiting for its WAL flush, and the
//! task that applies them.
//!
//! A commit records its durable effects in the [`DurableLog`] under its
//! sequence number. The durable task reads the durable sequence number of the
//! store and applies the effects of each commit at or below it, so no waiter
//! receives an outcome and no payload object is deleted before the record that
//! justifies it is durable. A commit that does not await its flush therefore
//! leaves its consequences to the task, and many such commits share the wait
//! for a single flush.
//!
//! The task takes the entries of a flush in sequence order. A commit enters the
//! log after it returns. An entry that arrives after the task has passed its
//! sequence number is applied at its arrival.
//!
//! The task deletes the payload objects of the records that a commit removed.
//! It starts the deletes of each pass in a task of its own and waits for them
//! before it ends. A transition deletes the objects of a write that does not
//! commit, because no record contains them.
//!
//! [`Queue::close`](crate::Queue::close) drains the log once the committer has
//! ended and the store has flushed. The task then applies each entry, waits for
//! its deletes and ends.
//!
//! A panic of the task closes the store. Once the store has its close reason,
//! the task fails each entry of the log and each later one, and ends the queue.
//!
//! The task alone ends the queue, with [`QueueCore::end`]: at a close reason of
//! the store, such as a fence or the close after its panic, and when it ends,
//! which a drain or a drop of the queue causes.
//!
//! Once the store reports a close reason, a commit above the durable sequence
//! number has an unknown outcome: the final flush of a clean close can still
//! make it durable. The task then drops the effects of the entry and fails its
//! [`Flush`](crate::txn::Flush), and the next open recovers the state from the
//! store.

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures_util::FutureExt;
use slatedb::{CloseReason, DbStatus};
use tokio::sync::{Notify, oneshot, watch};
use tokio::task::JoinSet;
use tracing::error;

use crate::WaitOutcome;
use crate::background::Shutdown;
use crate::claim::ClaimKey;
use crate::committer::AtCommit;
use crate::completion::Mark;
use crate::error::Error;
use crate::queue_core::QueueCore;
use crate::txn::Durable;

/// A consequence of a commit that applies once the commit is durable.
#[derive(Debug)]
pub(crate) enum DurableEffect {
    /// Settle `mark`, the terminal transition of a job, with `outcome`.
    Settle { mark: Mark, outcome: WaitOutcome },
    /// Delete the payload object of a removed record.
    DeleteObject { payload_ref: String },
    /// Start the lease of `lease` of the claim `claim`.
    StartLease { claim: ClaimKey, lease: Duration },
}

/// What a commit receives through its [`Flush`](crate::txn::Flush): the proof
/// that the commit is durable, or the error of a commit whose outcome is
/// unknown.
pub(crate) type Resolution = Result<Durable, Error>;

struct LogEntry {
    effects: Vec<DurableEffect>,
    flush: oneshot::Sender<Resolution>,
}

#[derive(Default)]
struct LogInner {
    entries: BTreeMap<u64, LogEntry>,
    /// The highest durable sequence number that the task has read.
    durable_seq: u64,
    /// Set once the task has read a close reason or has ended. An entry above
    /// `durable_seq` then resolves as unknown at its push.
    closed: bool,
    /// Set by [`DurableLog::drain`].
    draining: bool,
    /// The payload objects of the transactions that the store did not apply,
    /// from [`DurableLog::delete_unused`].
    unused: Vec<String>,
}

/// The durable effects of the commits that are not yet durable.
#[derive(Default)]
pub(crate) struct DurableLog {
    inner: Mutex<LogInner>,
    pushed: Notify,
    /// The panics that a test arms in the committer and the durable task.
    #[cfg(test)]
    pub(crate) panics: crate::test_util::PanicPoints,
}

impl DurableLog {
    /// Record the effects of the commit `seq` and return the receiver of its
    /// resolution.
    pub(crate) fn push(
        &self,
        _at_commit: &AtCommit,
        seq: u64,
        effects: Vec<DurableEffect>,
    ) -> oneshot::Receiver<Resolution> {
        let (flush, resolution) = oneshot::channel();
        let entry = LogEntry { effects, flush };
        let mut inner = self.lock();
        if inner.closed && seq > inner.durable_seq {
            drop(inner);
            resolve_unknown(entry);
            return resolution;
        }
        inner.entries.insert(seq, entry);
        drop(inner);
        self.pushed.notify_one();
        resolution
    }

    /// Delete `objects` in the next pass of the durable task. No record of the
    /// store contains them.
    pub(crate) fn delete_unused(&self, objects: Vec<String>) {
        if objects.is_empty() {
            return;
        }
        self.lock().unused.extend(objects);
        self.pushed.notify_one();
    }

    /// End the durable task after a last pass over the log. The caller must
    /// have ended the committer, so no entry follows.
    pub(crate) fn drain(&self) {
        self.lock().draining = true;
        self.pushed.notify_one();
    }

    /// Resolve each entry as unknown, and each later one at its push.
    fn fail(&self) {
        let entries = {
            let mut inner = self.lock();
            inner.durable_seq = 0;
            inner.closed = true;
            std::mem::take(&mut inner.entries)
        };
        for entry in entries.into_values() {
            resolve_unknown(entry);
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.lock().entries.len()
    }

    /// Take the entries at or below `durable_seq`, in sequence order. When
    /// `closed`, also take every other entry, whose outcome is unknown.
    fn take(&self, durable_seq: u64, closed: bool) -> (Vec<LogEntry>, Vec<LogEntry>) {
        let mut inner = self.lock();
        inner.durable_seq = inner.durable_seq.max(durable_seq);
        let above = inner.entries.split_off(&durable_seq.saturating_add(1));
        let durable = std::mem::replace(&mut inner.entries, above);
        let unknown = if closed {
            inner.closed = true;
            std::mem::take(&mut inner.entries).into_values().collect()
        } else {
            Vec::new()
        };
        (durable.into_values().collect(), unknown)
    }

    /// The state of the log. A panic never leaves the state half-written, so a
    /// poisoned lock is taken as it is.
    fn lock(&self) -> MutexGuard<'_, LogInner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Drop the effects of `entry` and fail its flush with the end of the queue.
/// Each mark of the entry wakes its waiters to read again, and the payload
/// objects of the entry stay in the payload store.
fn resolve_unknown(entry: LogEntry) {
    drop(entry.effects);
    let _ = entry.flush.send(Err(Error::QueueEnded));
}

/// The task that applies the durable effects of each commit of `core` and ends
/// the queue.
pub(crate) struct DurableTask {
    pub(crate) core: Arc<QueueCore>,
}

impl DurableTask {
    /// Apply the effects of the durable `entry`, then send the proof to its
    /// flush. The payload objects of the entry go to `deletes`.
    fn apply(&self, entry: LogEntry, deletes: &mut Vec<String>) {
        #[cfg(test)]
        self.core.durable.panics.hit("durable task");
        let proof = Durable::proof();
        for effect in entry.effects {
            match effect {
                DurableEffect::Settle { mark, outcome } => mark.settle(&proof, outcome),
                DurableEffect::DeleteObject { payload_ref } => deletes.push(payload_ref),
                DurableEffect::StartLease { claim, lease } => {
                    let expires_at = crate::clock::after(self.core.now_ms(), lease);
                    self.core.lease_registry.activate(&claim, expires_at);
                }
            }
        }
        let _ = entry.flush.send(Ok(proof));
    }

    /// Apply each entry of the log once the durable sequence number of the
    /// store reaches it, and resolve the other entries as unknown at a close
    /// reason. Ends at `shutdown` at once, and after a last pass and its
    /// deletes once [`DurableLog::drain`] is called. The log fails and the
    /// queue ends at the end of the task.
    pub(crate) async fn run(self, shutdown: Shutdown) {
        let core = self.core.clone();
        let status = core.db.subscribe();
        let ended = AssertUnwindSafe(self.apply_entries(status, shutdown)).catch_unwind();
        match ended.await {
            Ok(()) => {
                core.durable.fail();
                core.end(CloseReason::Clean);
            }
            Err(panic) => {
                let panic = crate::committer::message(&*panic);
                error!("the durable task panicked: {panic}");
                // The end follows the close reason, so the store refuses each
                // write of a caller that the end or the failed log reaches.
                let mut status = core.db.subscribe();
                let ending = async {
                    let _ = status.wait_for(|s| s.close_reason.is_some()).await;
                    core.durable.fail();
                    core.end(CloseReason::Panic);
                };
                tokio::join!(crate::queue_core::end_after_panic(&core.db), ending);
            }
        }
    }

    async fn apply_entries(self, mut status: watch::Receiver<DbStatus>, shutdown: Shutdown) {
        let log = self.core.durable.clone();
        let mut deleting = JoinSet::new();
        loop {
            let pushed = log.pushed.notified();
            let draining = log.lock().draining;
            let (durable_seq, close_reason) = {
                let status = status.borrow_and_update();
                (status.durable_seq, status.close_reason)
            };
            // A drain follows the last commit and the flush of the store, so an
            // entry above the durable sequence number has an unknown outcome.
            let closed = close_reason.is_some() || draining;
            let (durable, unknown) = log.take(durable_seq, closed);
            let mut deletes = std::mem::take(&mut log.lock().unused);
            for entry in durable {
                self.apply(entry, &mut deletes);
            }
            if !deletes.is_empty() {
                let payload_store = self.core.payload_store.clone();
                deleting.spawn(async move { payload_store.delete_all(deletes).await });
            }
            for entry in unknown {
                resolve_unknown(entry);
            }
            // After the durable entries, so a wait receives the outcome of a
            // durable settle and not the end.
            if let Some(reason) = close_reason {
                self.core.end(reason);
            }
            if draining {
                while deleting.join_next().await.is_some() {}
                return;
            }
            tokio::select! {
                biased;
                _ = shutdown.signalled() => return,
                // The status ends only with the store, and the core of the task
                // contains the store.
                changed = status.changed() => if changed.is_err() {
                    return;
                },
                _ = pushed => {}
                // Free the result of each finished delete.
                Some(_) = deleting.join_next() => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::error::Error;
    use crate::keys::user_scoped_key;
    use crate::queue_core::control::{StagedCancel, stage_cancel};
    use crate::test_util::*;
    use crate::txn::{Commit, Durability};

    /// A fault store with the handle that a queue opens.
    fn fault_store() -> (Arc<FaultStore>, Arc<dyn ObjectStore>) {
        let faults = FaultStore::wrap();
        let store: Arc<dyn ObjectStore> = faults.clone();
        (faults, store)
    }

    #[tokio::test]
    async fn the_durable_task_applies_the_entries_of_a_flush_in_sequence_order() {
        let (faults, store) = fault_store();
        let q = Queue::open(store, "test").await.unwrap();
        let scope = &q.core;
        let mut wait = q.core.completion_waiters.register("job");

        // Three commits in one flush settle the same job. The waiter receives
        // the outcome of the first settle that the task applies.
        faults.wal_put_gate.hold_next();
        let mut flushes = Vec::new();
        let outcomes = [
            WaitOutcome::Cancelled,
            WaitOutcome::NotFound,
            WaitOutcome::NotFound,
        ];
        for (key, outcome) in ["a", "b", "c"].into_iter().zip(outcomes) {
            let mut txn = scope.begin().unwrap();
            txn.put(user_scoped_key(key.as_bytes()), b"v").unwrap();
            txn.stage_settle("job", outcome);
            let committed = scope.commit(txn, Durability::Deferred).await.unwrap();
            let Commit::Committed(flush) = committed else {
                panic!("the commit of {key} conflicted");
            };
            flushes.push(flush);
        }
        faults.wal_put_gate.reached().await;
        // The commits are applied, and their flush has not completed.
        assert_eq!(q.core.durable.len(), 3);
        assert!(wait.try_outcome().is_none());

        faults.wal_put_gate.release();
        for flush in flushes {
            flush.wait().await.unwrap();
        }
        let outcome = wait.try_outcome();
        assert!(
            matches!(outcome, Some(WaitOutcome::Cancelled)),
            "{outcome:?}"
        );
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_pass_with_a_close_reason_settles_its_durable_entries_before_the_end() {
        let (faults, store) = fault_store();
        let q = Queue::open(store, "test").await.unwrap();
        let scope = &q.core;
        let mut wait = q.core.completion_waiters.register("job");

        // The gate keeps the settle above the durable sequence number of the
        // store, so the durable task of the queue does not apply it.
        faults.wal_put_gate.hold_next();
        let mut txn = scope.begin().unwrap();
        txn.put(user_scoped_key(b"a"), b"v").unwrap();
        txn.stage_settle("job", WaitOutcome::Cancelled);
        let committed = scope.commit(txn, Durability::Deferred).await.unwrap();
        let Commit::Committed(flush) = committed else {
            panic!("the settle conflicted");
        };
        faults.wal_put_gate.reached().await;

        // The close sets its reason in its first poll, and the released flush
        // completes before the durable task reads the status.
        let db = q.core.db.clone();
        let mut close = std::pin::pin!(db.close());
        faults.wal_put_gate.release();
        assert!(poll_once(close.as_mut()).is_pending());
        assert!(q.core.db.status().close_reason.is_some());
        assert_eq!(q.core.durable.len(), 1);
        assert!(!q.core.closed.is_cancelled());

        flush.wait().await.unwrap();
        let outcome = wait.try_outcome();
        assert!(
            matches!(outcome, Some(WaitOutcome::Cancelled)),
            "{outcome:?}"
        );
        assert!(q.core.closed.is_cancelled());
        close.await.unwrap();
    }

    #[tokio::test]
    async fn the_durable_task_deletes_the_objects_of_a_dropped_flush_after_the_flush() {
        let (faults, store) = fault_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();
        let scope = &q.core;
        let id = q.enqueue("work", vec![7u8; 256]).await.unwrap();

        faults.wal_put_gate.hold_next();
        let mut txn = scope.begin().unwrap();
        let staged = stage_cancel(&mut txn, &id).await.unwrap();
        assert!(matches!(staged, StagedCancel::Removed));
        let committed = scope.commit(txn, Durability::Deferred).await.unwrap();
        let Commit::Committed(flush) = committed else {
            panic!("the cancel conflicted");
        };
        drop(flush);
        faults.wal_put_gate.reached().await;
        assert_eq!(object_count(&store, "test-payloads").await, 1);

        faults.wal_put_gate.release();
        wait_for_object_count(&store, "test-payloads", 0).await;
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_close_applies_the_durable_effects_of_a_commit_without_a_wait_for_its_flush() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();
        let id = q.enqueue("work", vec![7u8; 256]).await.unwrap();

        let scope = &q.core;
        let mut txn = scope.begin().unwrap();
        let staged = stage_cancel(&mut txn, &id).await.unwrap();
        assert!(matches!(staged, StagedCancel::Removed));
        let committed = scope.commit(txn, Durability::Deferred).await.unwrap();
        assert!(matches!(committed, Commit::Committed(_)));
        assert_eq!(object_count(&store, "test-payloads").await, 1);

        q.close().await.unwrap();
        assert_eq!(object_count(&store, "test-payloads").await, 0);
    }

    #[tokio::test]
    async fn a_close_reason_resolves_each_remaining_entry_as_unknown() {
        let (faults, store) = fault_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();
        let q = Arc::new(q);
        let id = q.enqueue("work", vec![7u8; 256]).await.unwrap();
        let mut wait = q.core.completion_waiters.register(&id);

        faults.wal_put_gate.hold_next();
        let cancel = tokio::spawn({
            let (q, id) = (q.clone(), id.clone());
            async move { q.cancel(&id).await }
        });
        faults.wal_put_gate.reached().await;
        // A close sets its reason before its final flush, which the gate stops.
        let close = tokio::spawn({
            let db = q.core.db.clone();
            async move { db.close().await }
        });
        let cancelled = cancel.await.unwrap();
        assert!(matches!(cancelled, Err(Error::QueueEnded)), "{cancelled:?}");
        assert!(wait.try_outcome().is_none());
        assert_eq!(q.core.durable.len(), 0);

        faults.wal_put_gate.release();
        close.await.unwrap().unwrap();
        // The final flush can make the removal durable or lose it, so the
        // payload object of the job stays.
        assert_eq!(object_count(&store, "test-payloads").await, 1);
    }
}
