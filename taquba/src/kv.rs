//! The user KV namespace of a [`Queue`]: the value-size cap, the standalone and
//! compare operations and the page type for scans. Caller-supplied keys are
//! scoped under a reserved internal key tag, so they cannot collide with the
//! queue's own layout. Writes coupled to a queue transition are the KV fields
//! of [`SettlementEffects`](crate::SettlementEffects).

use std::ops::{Bound, Range, RangeFrom, RangeFull, RangeInclusive, RangeTo, RangeToInclusive};

use bytes::Bytes;
use slatedb::{DbTransaction, WriteBatch};

use crate::error::{Error, Result};
use crate::keys::user_scoped_key;
use crate::queue::Queue;
use crate::txn::{Attempt, Durability, Offloads};

/// Maximum size of a single value in the user KV namespace.
///
/// The KV namespace is sized for coordination state (pointers, status markers,
/// dedup records, small lifecycle records), and bulk payload does not belong in
/// it. Values exceeding this cap return [`Error::KvValueTooLarge`].
///
/// Store large blobs in the underlying
/// [`ObjectStore`](crate::object_store::ObjectStore) under a content-addressed
/// key and put only the pointer in KV.
pub const MAX_KV_VALUE_SIZE: usize = 256 * 1024;

/// Validate a user KV value against [`MAX_KV_VALUE_SIZE`].
pub(crate) fn validate_kv_value_size(value: &[u8]) -> Result<()> {
    if value.len() > MAX_KV_VALUE_SIZE {
        return Err(Error::KvValueTooLarge {
            size: value.len(),
            max: MAX_KV_VALUE_SIZE,
        });
    }
    Ok(())
}

/// Whether the state of the stored key `scoped` within `txn` matches
/// `expected`: the value it must hold, or `None` for absence. The key joins the
/// read set of `txn`, so another transaction's commit of the key after `txn`
/// began fails the commit of `txn`.
pub(crate) async fn kv_state_matches(
    txn: &DbTransaction,
    scoped: &[u8],
    expected: Option<&[u8]>,
) -> Result<bool> {
    txn.mark_read([scoped])?;
    Ok(match (txn.get(scoped).await?, expected) {
        (Some(current), Some(expected)) => current.as_ref() == expected,
        (None, None) => true,
        _ => false,
    })
}

/// The key order of a [`QueueView::kv_scan`](crate::QueueView::kv_scan)
/// listing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KvOrder {
    /// Ascending byte order of the keys.
    Ascending,
    /// Descending byte order of the keys, so a listing of time-ordered keys
    /// starts at the latest.
    Descending,
}

/// A range of keys within a prefix, for the `range` parameter of
/// [`QueueView::kv_scan`](crate::QueueView::kv_scan). The standard range forms
/// over any byte string implement it: `..`, `key..`, `..key`, `..=key`, `a..b`
/// and `a..=b`. A pair of [`Bound`]s implements it, which is the form of an
/// exclusive start.
pub trait KvRange {
    /// The lower bound of the range.
    fn start_bound(&self) -> Bound<&[u8]>;
    /// The upper bound of the range.
    fn end_bound(&self) -> Bound<&[u8]>;
}

impl<K: AsRef<[u8]>> KvRange for Range<K> {
    fn start_bound(&self) -> Bound<&[u8]> {
        Bound::Included(self.start.as_ref())
    }
    fn end_bound(&self) -> Bound<&[u8]> {
        Bound::Excluded(self.end.as_ref())
    }
}

impl<K: AsRef<[u8]>> KvRange for RangeInclusive<K> {
    fn start_bound(&self) -> Bound<&[u8]> {
        Bound::Included(self.start().as_ref())
    }
    fn end_bound(&self) -> Bound<&[u8]> {
        Bound::Included(self.end().as_ref())
    }
}

impl<K: AsRef<[u8]>> KvRange for RangeFrom<K> {
    fn start_bound(&self) -> Bound<&[u8]> {
        Bound::Included(self.start.as_ref())
    }
    fn end_bound(&self) -> Bound<&[u8]> {
        Bound::Unbounded
    }
}

impl<K: AsRef<[u8]>> KvRange for RangeTo<K> {
    fn start_bound(&self) -> Bound<&[u8]> {
        Bound::Unbounded
    }
    fn end_bound(&self) -> Bound<&[u8]> {
        Bound::Excluded(self.end.as_ref())
    }
}

impl<K: AsRef<[u8]>> KvRange for RangeToInclusive<K> {
    fn start_bound(&self) -> Bound<&[u8]> {
        Bound::Unbounded
    }
    fn end_bound(&self) -> Bound<&[u8]> {
        Bound::Included(self.end.as_ref())
    }
}

impl KvRange for RangeFull {
    fn start_bound(&self) -> Bound<&[u8]> {
        Bound::Unbounded
    }
    fn end_bound(&self) -> Bound<&[u8]> {
        Bound::Unbounded
    }
}

impl<K: AsRef<[u8]>> KvRange for (Bound<K>, Bound<K>) {
    fn start_bound(&self) -> Bound<&[u8]> {
        self.0.as_ref().map(AsRef::as_ref)
    }
    fn end_bound(&self) -> Bound<&[u8]> {
        self.1.as_ref().map(AsRef::as_ref)
    }
}

/// One page of a user KV listing. Returned by
/// [`QueueView::kv_scan`](crate::QueueView::kv_scan).
#[derive(Debug, Clone)]
pub struct KvPage {
    /// Entries on this page as `(key, value)` pairs, in the [`KvOrder`] of the
    /// scan. Keys are in the caller namespace, without the internal user key
    /// tag.
    pub entries: Vec<(Vec<u8>, Bytes)>,
    /// Whether an entry within the range followed the last entry of this page
    /// at scan time. An ascending listing continues with the range from
    /// `Bound::Excluded` of that entry's key to the same end. A descending
    /// listing continues with the range from the same start to
    /// `Bound::Excluded` of that key.
    pub more: bool,
}

impl Queue {
    /// Write a value to the user KV namespace.
    ///
    /// Caller-supplied keys are internally scoped under a reserved user key tag
    /// and cannot collide with Taquba's internal layout. Values above
    /// [`MAX_KV_VALUE_SIZE`] return [`Error::KvValueTooLarge`]. Unlike job
    /// payloads, user KV values are never offloaded to the payload store, so
    /// the cap is a hard error. Store larger values as objects under
    /// caller-owned keys and keep only the pointer in KV. The write is durable
    /// before the call returns.
    ///
    /// This is the standalone form. To couple a KV write with a queue
    /// transition in one transaction, pass it in the
    /// [`SettlementEffects`](crate::SettlementEffects) of
    /// [`Self::enqueue_with_effects`] or [`Self::ack_with`].
    pub async fn kv_put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        validate_kv_value_size(value)?;
        let mut batch = WriteBatch::new();
        batch.put(user_scoped_key(key), value);
        self.core.write(batch).await
    }

    /// Delete a value from the user KV namespace.
    ///
    /// Caller-supplied keys are internally scoped under a reserved user key tag
    /// and cannot collide with Taquba's internal layout.
    pub async fn kv_delete(&self, key: &[u8]) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.delete(user_scoped_key(key));
        self.core.write(batch).await
    }

    /// Delete a value from the user KV namespace only if its current value
    /// equals `expected`.
    ///
    /// Returns `true` when the value matched and was deleted, `false` when the
    /// key was absent or held a different value (nothing is changed in that
    /// case). The read and the delete execute in one transaction, so no
    /// concurrent write can be interleaved between the compare and the delete:
    /// either this call deletes the value it compared against, or it reports
    /// `false`. The delete is durable before the call returns `true`.
    ///
    /// Use this to consume a value that a concurrent writer can replace. An
    /// unconditional [`Self::kv_delete`] can delete a newer value than the one
    /// read.
    pub async fn kv_compare_delete(&self, key: &[u8], expected: &[u8]) -> Result<bool> {
        self.kv_compare_then(key, Some(expected), None).await
    }

    /// Write a value to the user KV namespace only if its current state matches
    /// `expected`.
    ///
    /// `expected` is the compare arm: `Some(v)` requires the key to contain
    /// exactly `v`, and `None` requires the key to be absent. Returns `true`
    /// when the state matched and the write was applied, `false` when it did
    /// not (nothing is changed in that case). The read and the write execute in
    /// one transaction, so no concurrent write can be interleaved between the
    /// compare and the write: either this call replaces the state it compared
    /// against, or it reports `false`. The write is durable before the call
    /// returns `true`.
    ///
    /// Values above [`MAX_KV_VALUE_SIZE`] return [`Error::KvValueTooLarge`].
    ///
    /// This is the read-modify-write primitive for the namespace: read a value,
    /// compute its successor and call `kv_compare_put(key, Some(&read), &next)`
    /// in a retry loop, or claim a key exclusively with
    /// `kv_compare_put(key, None, &init)`. Transaction conflicts with
    /// concurrent writers are retried internally, but a contended key
    /// serializes its writers. State with many independent writers scales
    /// better split across multiple keys than concentrated in one key.
    pub async fn kv_compare_put(
        &self,
        key: &[u8],
        expected: Option<&[u8]>,
        value: &[u8],
    ) -> Result<bool> {
        validate_kv_value_size(value)?;
        self.kv_compare_then(key, expected, Some(value)).await
    }

    /// Compare the current state of the user KV key against `expected` (`None`
    /// requires absence) and, when it matches, write `value` or delete the key
    /// for `None` in the same transaction and commit durably. Returns whether
    /// the state matched, and retries conflicts.
    async fn kv_compare_then(
        &self,
        key: &[u8],
        expected: Option<&[u8]>,
        value: Option<&[u8]>,
    ) -> Result<bool> {
        let scoped = &user_scoped_key(key);
        let scope = &self.core;
        let matched = scope
            .transition(Durability::Awaited, Offloads::none(), || async move {
                let txn = scope.begin()?;
                if !kv_state_matches(&txn, scoped, expected).await? {
                    return Ok(Attempt::Abort(false));
                }
                match value {
                    Some(value) => txn.put(scoped, value)?,
                    None => txn.delete(scoped)?,
                }
                Ok(Attempt::Commit(txn, true))
            })
            .await?;
        Ok(matched.into_value())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::pending_key;
    use crate::test_util::*;
    use crate::txn::Commit;

    #[tokio::test(start_paused = true)]
    async fn test_kv_compare_put_stalls_during_store_outage_without_partial_state() {
        let store = FaultStore::wrap();
        let q = Queue::open(store.clone(), "test").await.unwrap();
        q.kv_put(b"slot", b"v1").await.unwrap();

        store.fail_puts(true);
        // The compare-miss arm is read-only and completes despite the write
        // fault.
        assert!(!q.kv_compare_put(b"slot", Some(b"v0"), b"v2").await.unwrap());
        // The matched arm awaits durability. SlateDB retries a transient store
        // error with backoff and does not fail the flush, so the call must
        // stall without reporting success. Paused runtime time advances the
        // retry backoff virtually. The elapsed timeout drops the in-flight
        // call, which simulates a crash mid-outage.
        let stalled = tokio::time::timeout(
            Duration::from_secs(30),
            q.kv_compare_put(b"slot", Some(b"v1"), b"v2"),
        )
        .await;
        assert!(stalled.is_err());
        drop(q);

        store.fail_puts(false);
        let q = Queue::open(store, "test").await.unwrap();
        assert_eq!(
            q.view().kv_get(b"slot").await.unwrap().as_deref(),
            Some(b"v1".as_slice())
        );
        assert!(q.kv_compare_put(b"slot", Some(b"v1"), b"v2").await.unwrap());
        assert_eq!(
            q.view().kv_get(b"slot").await.unwrap().as_deref(),
            Some(b"v2".as_slice())
        );
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_kv_put_roundtrip_and_size_cap() {
        let q = Queue::open(make_store(), "test").await.unwrap();

        q.kv_put(b"config", b"v1").await.unwrap();
        assert_eq!(
            q.view().kv_get(b"config").await.unwrap().as_deref(),
            Some(b"v1".as_slice())
        );

        let oversized = vec![0u8; MAX_KV_VALUE_SIZE + 1];
        assert!(matches!(
            q.kv_put(b"blob", &oversized).await,
            Err(Error::KvValueTooLarge { .. })
        ));

        q.kv_delete(b"config").await.unwrap();
        assert!(q.view().kv_get(b"config").await.unwrap().is_none());

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_kv_compare_delete() {
        let q = Queue::open(make_store(), "test").await.unwrap();

        q.kv_put(b"latch", b"v1").await.unwrap();

        assert!(!q.kv_compare_delete(b"latch", b"v2").await.unwrap());
        assert_eq!(
            q.view().kv_get(b"latch").await.unwrap().as_deref(),
            Some(b"v1".as_slice())
        );

        assert!(q.kv_compare_delete(b"latch", b"v1").await.unwrap());
        assert!(q.view().kv_get(b"latch").await.unwrap().is_none());

        assert!(!q.kv_compare_delete(b"latch", b"v1").await.unwrap());

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_kv_compare_put() {
        let q = Queue::open(make_store(), "test").await.unwrap();

        assert!(!q.kv_compare_put(b"slot", Some(b"v1"), b"v2").await.unwrap());
        assert!(q.view().kv_get(b"slot").await.unwrap().is_none());

        assert!(q.kv_compare_put(b"slot", None, b"v1").await.unwrap());
        assert_eq!(
            q.view().kv_get(b"slot").await.unwrap().as_deref(),
            Some(b"v1".as_slice())
        );

        assert!(!q.kv_compare_put(b"slot", None, b"v2").await.unwrap());
        assert_eq!(
            q.view().kv_get(b"slot").await.unwrap().as_deref(),
            Some(b"v1".as_slice())
        );

        assert!(!q.kv_compare_put(b"slot", Some(b"v0"), b"v2").await.unwrap());
        assert_eq!(
            q.view().kv_get(b"slot").await.unwrap().as_deref(),
            Some(b"v1".as_slice())
        );

        assert!(q.kv_compare_put(b"slot", Some(b"v1"), b"v2").await.unwrap());
        assert_eq!(
            q.view().kv_get(b"slot").await.unwrap().as_deref(),
            Some(b"v2".as_slice())
        );

        let oversized = vec![0u8; MAX_KV_VALUE_SIZE + 1];
        assert!(matches!(
            q.kv_compare_put(b"slot", Some(b"v2"), &oversized).await,
            Err(Error::KvValueTooLarge { .. })
        ));

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_kv_compare_conflicts_with_a_later_commit_of_its_key() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        let (a, b) = (user_scoped_key(b"a"), user_scoped_key(b"b"));

        // Each transaction requires the absence of the key the other writes, so
        // both commits would be a write skew.
        let scope = &q.core;
        let first = scope.begin().unwrap();
        let second = scope.begin().unwrap();
        assert!(kv_state_matches(&first, &a, None).await.unwrap());
        assert!(kv_state_matches(&second, &b, None).await.unwrap());
        first.put(&b, b"1").unwrap();
        second.put(&a, b"2").unwrap();

        let first = scope.commit(first, Durability::Awaited).await.unwrap();
        let second = scope.commit(second, Durability::Awaited).await.unwrap();
        assert!(matches!(
            (first, second),
            (Commit::Committed(_), Commit::Conflict)
        ));

        q.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_kv_compare_put_loses_no_updates_under_contention() {
        let q = Arc::new(Queue::open(make_store(), "test").await.unwrap());
        q.kv_put(b"counter", &0u64.to_be_bytes()).await.unwrap();

        let mut handles = Vec::new();
        for _ in 0..4 {
            let q = Arc::clone(&q);
            handles.push(tokio::spawn(async move {
                for _ in 0..25 {
                    loop {
                        let current = q.view().kv_get(b"counter").await.unwrap().unwrap();
                        let n = u64::from_be_bytes(current.as_ref().try_into().unwrap());
                        let next = (n + 1).to_be_bytes();
                        if q.kv_compare_put(b"counter", Some(current.as_ref()), &next)
                            .await
                            .unwrap()
                        {
                            break;
                        }
                    }
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }

        let total = q.view().kv_get(b"counter").await.unwrap().unwrap();
        assert_eq!(u64::from_be_bytes(total.as_ref().try_into().unwrap()), 100);

        let q = Arc::try_unwrap(q).unwrap_or_else(|_| panic!("queue still shared"));
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_kv_scan_pages_and_filters_by_prefix() {
        let q = Queue::open(make_store(), "test").await.unwrap();

        for i in 0..5u8 {
            q.kv_put(&[b"runs/".as_slice(), &[b'0' + i]].concat(), &[i])
                .await
                .unwrap();
        }
        q.kv_put(b"config", b"c").await.unwrap();

        let page = q
            .view()
            .kv_scan(b"runs/", .., KvOrder::Ascending, 3)
            .await
            .unwrap();
        assert_eq!(page.entries.len(), 3);
        assert_eq!(page.entries[0].0, b"runs/0");
        assert!(page.more);

        let last = page.entries[2].0.as_slice();
        let rest = q
            .view()
            .kv_scan(
                b"runs/",
                (Bound::Excluded(last), Bound::Unbounded),
                KvOrder::Ascending,
                10,
            )
            .await
            .unwrap();
        assert_eq!(rest.entries.len(), 2);
        assert_eq!(rest.entries[1].0, b"runs/4");
        assert!(!rest.more);

        let all = q
            .view()
            .kv_scan(b"", .., KvOrder::Ascending, 100)
            .await
            .unwrap();
        assert_eq!(all.entries.len(), 6);
        assert_eq!(all.entries[0].0, b"config");

        let empty = q
            .view()
            .kv_scan(b"", .., KvOrder::Ascending, 0)
            .await
            .unwrap();
        assert!(empty.entries.is_empty() && !empty.more);

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn kv_scan_reads_the_keys_within_the_range() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        for i in 0..5u8 {
            q.kv_put(&[b"runs/".as_slice(), &[b'0' + i]].concat(), &[i])
                .await
                .unwrap();
        }
        let keys = |page: KvPage| page.entries.into_iter().map(|(k, _)| k).collect::<Vec<_>>();
        let key = |i: u8| [b"runs/".as_slice(), &[b'0' + i]].concat();

        // Each bound form, with a bound that is not a stored key.
        assert_eq!(
            keys(
                q.view()
                    .kv_scan(b"runs/", b"runs/2".., KvOrder::Ascending, 10)
                    .await
                    .unwrap()
            ),
            [key(2), key(3), key(4)]
        );
        assert_eq!(
            keys(
                q.view()
                    .kv_scan(b"runs/", b"runs/25".., KvOrder::Ascending, 10)
                    .await
                    .unwrap()
            ),
            [key(3), key(4)]
        );
        assert_eq!(
            keys(
                q.view()
                    .kv_scan(b"runs/", ..b"runs/2", KvOrder::Ascending, 10)
                    .await
                    .unwrap()
            ),
            [key(0), key(1)]
        );
        assert_eq!(
            keys(
                q.view()
                    .kv_scan(b"runs/", ..=b"runs/2", KvOrder::Ascending, 10)
                    .await
                    .unwrap()
            ),
            [key(0), key(1), key(2)]
        );
        assert_eq!(
            keys(
                q.view()
                    .kv_scan(b"runs/", b"runs/1"..b"runs/3", KvOrder::Ascending, 10)
                    .await
                    .unwrap()
            ),
            [key(1), key(2)]
        );

        // A bound outside the prefix is before every key or after every key.
        assert_eq!(
            q.view()
                .kv_scan(b"runs/", b"a".., KvOrder::Ascending, 10)
                .await
                .unwrap()
                .entries
                .len(),
            5
        );
        assert_eq!(
            q.view()
                .kv_scan(b"runs/", ..b"z", KvOrder::Ascending, 10)
                .await
                .unwrap()
                .entries
                .len(),
            5
        );
        assert!(
            q.view()
                .kv_scan(b"runs/", b"z".., KvOrder::Ascending, 10)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
        assert!(
            q.view()
                .kv_scan(b"runs/", ..b"a", KvOrder::Ascending, 10)
                .await
                .unwrap()
                .entries
                .is_empty()
        );

        // A range without a key within it, including an inverted one.
        let inverted = q
            .view()
            .kv_scan(b"runs/", b"runs/3"..b"runs/1", KvOrder::Ascending, 10)
            .await
            .unwrap();
        assert!(inverted.entries.is_empty() && !inverted.more);
        let point = (Bound::Excluded(b"runs/2"), Bound::Excluded(b"runs/2"));
        assert!(
            q.view()
                .kv_scan(b"runs/", point, KvOrder::Ascending, 10)
                .await
                .unwrap()
                .entries
                .is_empty()
        );

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn kv_scan_descending_reads_the_range_from_its_end() {
        let q = Queue::open(make_store(), "test").await.unwrap();
        for i in 0..5u8 {
            q.kv_put(&[b"runs/".as_slice(), &[b'0' + i]].concat(), &[i])
                .await
                .unwrap();
        }
        q.kv_put(b"config", b"c").await.unwrap();
        let keys =
            |page: KvPage| -> Vec<Vec<u8>> { page.entries.into_iter().map(|(k, _)| k).collect() };

        let page = q
            .view()
            .kv_scan(b"runs/", b"runs/1".., KvOrder::Descending, 2)
            .await
            .unwrap();
        assert!(page.more);
        let first = keys(page);
        assert_eq!(first, [b"runs/4".to_vec(), b"runs/3".to_vec()]);

        // The page after it ends before the last key of the first page.
        let rest = q
            .view()
            .kv_scan(
                b"runs/",
                (
                    Bound::Included(b"runs/1".as_slice()),
                    Bound::Excluded(b"runs/3".as_slice()),
                ),
                KvOrder::Descending,
                10,
            )
            .await
            .unwrap();
        assert!(!rest.more);
        assert_eq!(keys(rest), [b"runs/2".to_vec(), b"runs/1".to_vec()]);

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_kv_scan_excludes_internal_keys() {
        let initial = 1_700_000_000_000u64;
        let opts = OpenOptions {
            clock: Arc::new(MockClock::new(initial)),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(make_store(), "test", opts)
            .await
            .unwrap();

        q.enqueue("jobs", b"payload".to_vec()).await.unwrap();
        q.enqueue_with(
            "jobs",
            b"later".to_vec(),
            EnqueueOptions {
                run_at: Some(std::time::UNIX_EPOCH + Duration::from_millis(initial + 3_600_000)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        q.kv_put(b"only", b"entry").await.unwrap();

        let page = q
            .view()
            .kv_scan(b"", .., KvOrder::Ascending, 100)
            .await
            .unwrap();
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].0, b"only");

        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_kv_state_survives_crash_reopen() {
        let store = make_store();
        let q = Queue::open(store.clone(), "test").await.unwrap();
        q.kv_put(b"standalone", b"v1").await.unwrap();
        q.enqueue_with_effects(
            "jobs",
            b"p".to_vec(),
            EnqueueOptions::default(),
            SettlementEffects::default().kv_put(b"coupled", b"v2"),
        )
        .await
        .unwrap();
        drop(q);

        let q = Queue::open(store, "test").await.unwrap();
        assert_eq!(
            q.view().kv_get(b"standalone").await.unwrap().as_deref(),
            Some(b"v1".as_slice())
        );
        assert_eq!(
            q.view().kv_get(b"coupled").await.unwrap().as_deref(),
            Some(b"v2".as_slice())
        );
        assert_eq!(q.view().stats("jobs").await.unwrap().pending, 1);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_kv_keys_cannot_collide_with_internal_layout() {
        let q = Queue::open(make_store(), "test").await.unwrap();

        // Enqueue a real job so the internal pending key space is in use.
        q.enqueue("work", b"payload".to_vec()).await.unwrap();

        // A user key that matches a real internal key byte-for-byte is scoped
        // with the user tag and cannot interfere with queue state.
        q.enqueue_with_effects(
            "other",
            b"sentinel".to_vec(),
            EnqueueOptions::default(),
            SettlementEffects::default()
                .kv_put(pending_key(&qn("work"), 1, 0, "fake-id"), b"trickery"),
        )
        .await
        .unwrap();

        // The original job is still claimable from the original queue.
        let s = q.view().stats("work").await.unwrap();
        assert_eq!(s.pending, 1);
        let claimed = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claimed.payload, inline(b"payload"));

        // The user-visible key still reads back fine.
        let v = q
            .view()
            .kv_get(&pending_key(&qn("work"), 1, 0, "fake-id"))
            .await
            .unwrap();
        assert_eq!(v.as_deref(), Some(b"trickery".as_slice()));

        q.close().await.unwrap();
    }
}
