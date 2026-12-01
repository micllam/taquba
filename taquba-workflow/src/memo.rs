//! Per-step durable key-value store for memoizing within-step side effects,
//! backed by object storage.
//!
//! [`Memo`] makes within-step side effects retry-safe. Taquba delivers
//! at-least-once, and a step runs more than once if its lease expires before
//! the ack. Without a durable record of intermediate results, slow or paid
//! operations (LLM calls, paid external APIs, multi-step side effects) re-run
//! silently on each retry.
//!
//! Each per-step memo entry uses `(run_id, submission, step_number, user_key)`
//! as its key, so distinct steps and runs see independent namespaces. The
//! submission tells apart two runs of one run id, so a run id submitted again
//! starts with empty memos. A run-scoped memo drops the step dimension and is
//! shared by every step of its run. User keys are SHA-256-hashed before
//! becoming object-store path segments so any string is a valid key regardless
//! of length or characters.
//!
//! # Layout
//!
//! [`MemoStore`] owns a single object-store prefix and partitions it into these
//! sub-prefixes, where `<submission>` is the ULID of the first step job of the
//! run:
//!
//! - `<prefix>/memos/<run_id>/<submission>/<step_number>/<sha256(user_key)>`:
//!   per-step memo entries written by [`Memo::put`]. A content-addressed entry
//!   ([`Memo::content_put`]) is stored with the user key
//!   `content:<sha256(msgpack(input))>`, so its path segment is the digest of
//!   that key.
//! - `<prefix>/memos/<run_id>/<submission>/run/<sha256(user_key)>`: run-scoped
//!   memo entries. The `run` segment is a sibling of the numeric step segments,
//!   so [`MemoStore::clear_memos_for_run`] removes both kinds together.
//! - `<prefix>/step-outputs/<run_id>/<submission>/<step_number>/<sha256(step_payload)>`:
//!   step-output replay entries written by the workflow runtime when enabled.
//! - `<prefix>/results/<run_id>/<submission>/<job_id>/<attempt>`: the result of
//!   a run that succeeded, written by the attempt `attempt` of its final step's
//!   job `job_id` before the settlement that terminates the run.
//! - `<prefix>/groups/<group_id>/<manifest_id>`: the manifest of a run group,
//!   written by the group module, whose KV record names `<manifest_id>`.
//!
//! # Cleanup
//!
//! The [`Memo`] primitive does not manage its own lifecycle.
//! [`MemoStore::clear_memos_for_run`] removes every memo entry, step-output
//! replay entry and result object of a run id, for every submission of it.
//! Deciding *which* runs are eligible is the caller's concern. The retention
//! sweep of the runtime removes the objects of the submission that a terminal
//! record names.

use std::future::Future;
use std::sync::Arc;

use futures_util::StreamExt;
use serde::Serialize;
use serde::de::DeserializeOwned;
use taquba::object_store::{ObjectStore, path::Path};

use crate::blob::ObjectPrefix;
use crate::durable::decode_or_absent;
use crate::error::{Error, Result};
use crate::keys::{RunId, hex_sha256};
use crate::owner::SubmissionId;

/// Backing store for [`Memo`] entries, parametrised by an [`ObjectStore`] and a
/// path prefix. The runtime builds the [`Memo`] views of each step from it.
///
/// The prefix contains the memo entries of each run, the step-output replay
/// records, the results of succeeded runs and the manifests of run groups.
#[derive(Clone)]
pub struct MemoStore {
    objects: ObjectPrefix,
}

impl std::fmt::Debug for MemoStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The object store does not implement Debug. The output shows the
        // prefix (the operationally interesting part) and elides the rest.
        f.debug_struct("MemoStore")
            .field("prefix", &self.objects.prefix())
            .finish_non_exhaustive()
    }
}

impl MemoStore {
    /// Build a `MemoStore` over the given object store and path prefix. The
    /// prefix must not overlap with the queue's SlateDB path or with any other
    /// consumer of the same store.
    pub fn new(store: Arc<dyn ObjectStore>, prefix: impl Into<String>) -> Self {
        Self {
            objects: ObjectPrefix::new(store, prefix),
        }
    }

    /// The object store and prefix of the memo store, which the group manifests
    /// share.
    pub(crate) fn objects(&self) -> &ObjectPrefix {
        &self.objects
    }

    /// Build a [`Memo`] bound to the step `step_number` of the submission
    /// `submission` of `run_id`.
    pub(crate) fn new_memo(
        &self,
        run_id: &RunId,
        submission: SubmissionId,
        step_number: u32,
    ) -> Memo {
        Memo::new(
            self.clone(),
            run_id,
            submission,
            MemoScope::Step(step_number),
        )
    }

    /// Build a [`Memo`] scoped to the submission `submission` of `run_id` as a
    /// whole, shared by every step of the run.
    pub(crate) fn new_run_memo(&self, run_id: &RunId, submission: SubmissionId) -> Memo {
        Memo::new(self.clone(), run_id, submission, MemoScope::Run)
    }

    /// Delete every memo entry, runtime step-output replay entry and result
    /// object for `run_id`, of every submission of it. Returns the number of
    /// entries removed. Errors during individual deletes are logged
    /// (best-effort cleanup) but do not stop the sweep. An aggregated error is
    /// returned only if a list operation fails.
    ///
    /// A custom cleanup should select the terminated runs with
    /// [`WorkflowView::runs`](crate::WorkflowView::runs) and
    /// [`RunFilter::Terminated`](crate::RunFilter::Terminated). The terminal
    /// records and the run KV entries of those runs remain.
    pub async fn clear_memos_for_run(&self, run_id: &RunId) -> Result<usize> {
        let memo_deleted = self
            .clear_prefix(run_id, self.memos_run_prefix(run_id), "memo")
            .await?;
        let step_output_deleted = self
            .clear_prefix(run_id, self.step_outputs_run_prefix(run_id), "step output")
            .await?;
        let result_deleted = self
            .clear_prefix(run_id, self.results_run_prefix(run_id), "result")
            .await?;
        Ok(memo_deleted + step_output_deleted + result_deleted)
    }

    async fn clear_prefix(
        &self,
        run_id: &RunId,
        prefix: Path,
        kind: &'static str,
    ) -> Result<usize> {
        let mut stream = self.objects.list(&prefix);
        let mut deleted = 0usize;
        while let Some(item) = stream.next().await {
            let meta = item.map_err(Error::Store)?;
            match self.objects.delete(&meta.location).await {
                Ok(true) => deleted += 1,
                Ok(false) => {}
                Err(err) => {
                    tracing::warn!(
                        run_id = %run_id,
                        path = %meta.location,
                        error = %err,
                        "failed to delete {kind} entry",
                    );
                }
            }
        }
        Ok(deleted)
    }

    pub(crate) async fn get_step_output(
        &self,
        run_id: &RunId,
        submission: SubmissionId,
        step_number: u32,
        step_payload: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        let path = self.step_output_path(run_id, submission, step_number, step_payload);
        self.objects.get(&path).await
    }

    pub(crate) async fn put_step_output(
        &self,
        run_id: &RunId,
        submission: SubmissionId,
        step_number: u32,
        step_payload: &[u8],
        value: &[u8],
    ) -> Result<()> {
        let path = self.step_output_path(run_id, submission, step_number, step_payload);
        self.objects.put(&path, value).await
    }

    /// The submissions of `run_id` with an object in the store.
    pub(crate) async fn submissions(&self, run_id: &RunId) -> Result<Vec<SubmissionId>> {
        let mut found = Vec::new();
        for prefix in [
            self.memos_run_prefix(run_id),
            self.step_outputs_run_prefix(run_id),
            self.results_run_prefix(run_id),
        ] {
            for name in self.objects.children(&prefix).await? {
                if let Some(submission) = SubmissionId::parse(&name)
                    && !found.contains(&submission)
                {
                    found.push(submission);
                }
            }
        }
        Ok(found)
    }

    /// Delete every memo entry, runtime step-output replay entry and result
    /// object of the submission `submission` of `run_id`, as
    /// [`Self::clear_memos_for_run`] does for every submission. The objects of
    /// another submission of the run id stay.
    pub(crate) async fn clear_submission(
        &self,
        run_id: &RunId,
        submission: SubmissionId,
    ) -> Result<usize> {
        let submission = submission.to_string();
        let mut deleted = 0;
        for (prefix, kind) in [
            (self.memos_run_prefix(run_id), "memo"),
            (self.step_outputs_run_prefix(run_id), "step output"),
            (self.results_run_prefix(run_id), "result"),
        ] {
            deleted += self
                .clear_prefix(run_id, prefix.join(submission.as_str()), kind)
                .await?;
        }
        Ok(deleted)
    }

    /// The result object of `run_id` written by the attempt `attempt` of the
    /// job `job_id`, `None` when it is absent.
    pub(crate) async fn get_result(
        &self,
        run_id: &RunId,
        submission: SubmissionId,
        job_id: &str,
        attempt: u32,
    ) -> Result<Option<Vec<u8>>> {
        let path = self.result_path(run_id, submission, job_id, attempt);
        self.objects.get(&path).await
    }

    /// Write `result` as the result object of `run_id` for the attempt
    /// `attempt` of the job `job_id`.
    pub(crate) async fn put_result(
        &self,
        run_id: &RunId,
        submission: SubmissionId,
        job_id: &str,
        attempt: u32,
        result: &[u8],
    ) -> Result<()> {
        let path = self.result_path(run_id, submission, job_id, attempt);
        self.objects.put(&path, result).await
    }

    fn memo_path(
        &self,
        run_id: &RunId,
        submission: SubmissionId,
        scope: MemoScope,
        key: &str,
    ) -> Path {
        let segment = match scope {
            MemoScope::Step(step_number) => step_number.to_string(),
            MemoScope::Run => "run".to_string(),
        };
        self.memos_run_prefix(run_id)
            .join(submission.to_string())
            .join(segment)
            .join(hex_sha256(&[key.as_bytes()]))
    }

    fn memos_run_prefix(&self, run_id: &RunId) -> Path {
        self.objects.path(&format!("memos/{run_id}"))
    }

    fn step_outputs_run_prefix(&self, run_id: &RunId) -> Path {
        self.objects.path(&format!("step-outputs/{run_id}"))
    }

    fn results_run_prefix(&self, run_id: &RunId) -> Path {
        self.objects.path(&format!("results/{run_id}"))
    }

    fn result_path(
        &self,
        run_id: &RunId,
        submission: SubmissionId,
        job_id: &str,
        attempt: u32,
    ) -> Path {
        self.results_run_prefix(run_id)
            .join(submission.to_string())
            .join(job_id)
            .join(attempt.to_string())
    }

    fn step_output_path(
        &self,
        run_id: &RunId,
        submission: SubmissionId,
        step_number: u32,
        step_payload: &[u8],
    ) -> Path {
        self.step_outputs_run_prefix(run_id)
            .join(submission.to_string())
            .join(step_number.to_string())
            .join(hex_sha256(&[step_payload]))
    }
}

/// The namespace a [`Memo`] is bound to within its run: one step, or the run as
/// a whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MemoScope {
    Step(u32),
    Run,
}

/// A view onto a [`MemoStore`] scoped to a `(run_id, step_number)` pair, or to
/// a run as a whole.
///
/// A memo is a retry-safety cache, and its readers must tolerate an absent
/// entry by running the work again. The durable channel between steps is the
/// payload of [`StepOutcome::Continue`](crate::StepOutcome::Continue).
#[derive(Clone)]
pub struct Memo {
    store: MemoStore,
    run_id: RunId,
    submission: SubmissionId,
    scope: MemoScope,
}

impl Memo {
    fn new(store: MemoStore, run_id: &RunId, submission: SubmissionId, scope: MemoScope) -> Self {
        Self {
            store,
            run_id: run_id.clone(),
            submission,
            scope,
        }
    }

    fn path(&self, key: &str) -> Path {
        self.store
            .memo_path(&self.run_id, self.submission, self.scope, key)
    }

    /// The run identifier this memo is bound to.
    pub fn run_id(&self) -> &RunId {
        &self.run_id
    }

    /// The step number this memo is bound to, or `None` for a run-scoped memo.
    pub fn step_number(&self) -> Option<u32> {
        match self.scope {
            MemoScope::Step(step_number) => Some(step_number),
            MemoScope::Run => None,
        }
    }

    /// Read the value stored for `key`, or `Ok(None)` if no value was written
    /// for it.
    pub async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.store.objects.get(&self.path(key)).await
    }

    /// Store `value` for `key`, overwriting any prior value.
    ///
    /// Overwrite is intentional: a retry that produces the same value is
    /// idempotent. A retry that produces a *different* value indicates that the
    /// handler is not fully idempotent, and the memo contains the value of the
    /// most recent attempt.
    pub async fn put(&self, key: &str, value: &[u8]) -> Result<()> {
        self.store.objects.put(&self.path(key), value).await
    }

    /// Return the value stored under `key`, or run `compute`, store its value
    /// under `key` and return it.
    ///
    /// The value is encoded as MessagePack with named fields. An entry that
    /// fails to decode as `R` is treated as absent: `compute` runs and its
    /// value overwrites the entry. An error from `compute` is returned without
    /// storing anything, so a later call runs `compute` again.
    ///
    /// A side effect inside `compute` runs again when the process terminates
    /// after `compute` returns and before the value is stored.
    ///
    /// ```rust,ignore
    /// let draft: Draft = step
    ///     .memo
    ///     .memoized("draft", async { expensive_call(&step.payload).await })
    ///     .await?;
    /// ```
    pub async fn memoized<R, F, E>(&self, key: &str, compute: F) -> std::result::Result<R, E>
    where
        R: Serialize + DeserializeOwned,
        F: Future<Output = std::result::Result<R, E>>,
        E: From<Error>,
    {
        if let Some(bytes) = self.get(key).await?
            && let Some(value) =
                decode_or_absent::<R>(&bytes, "memo entry", &format_args!("{}/{key}", self.run_id))
        {
            return Ok(value);
        }
        let value = compute.await?;
        let bytes = rmp_serde::to_vec_named(&value).map_err(Error::Serialization)?;
        self.put(key, &bytes).await?;
        Ok(value)
    }

    /// [`Self::memoized`] under [`Self::content_key`] of `input`. The entry
    /// stays scoped to the run and step of the memo, and other runs do not
    /// share it.
    ///
    /// ```rust,ignore
    /// #[derive(serde::Serialize)]
    /// struct DraftInput<'a> {
    ///     operation: &'static str,
    ///     payload: &'a [u8],
    /// }
    ///
    /// let input = DraftInput { operation: "draft", payload: &step.payload };
    /// let draft: Draft = step
    ///     .memo
    ///     .memoized_by_content(&input, async { expensive_call(&step.payload).await })
    ///     .await?;
    /// ```
    pub async fn memoized_by_content<K, R, F, E>(
        &self,
        input: &K,
        compute: F,
    ) -> std::result::Result<R, E>
    where
        K: Serialize + ?Sized,
        R: Serialize + DeserializeOwned,
        F: Future<Output = std::result::Result<R, E>>,
        E: From<Error>,
    {
        let key = Self::content_key(input)?;
        self.memoized(&key, compute).await
    }

    /// Derive the memo key for a content-addressed entry: `content:` followed
    /// by the hex SHA-256 digest of `input` encoded as MessagePack with named
    /// fields.
    ///
    /// The key is stable only when `input` serializes deterministically. Types
    /// with unordered iteration, such as `HashMap`, can serialize the same
    /// logical content into different bytes and therefore different keys. If
    /// several logical operations can receive identical inputs, include an
    /// operation name in the serialized input.
    ///
    /// The key is for [`Self::get`] and [`Self::put`], and it locates an entry
    /// from outside the runtime.
    pub fn content_key<T>(input: &T) -> Result<String>
    where
        T: Serialize + ?Sized,
    {
        let bytes = rmp_serde::to_vec_named(input)?;
        Ok(format!("content:{}", hex_sha256(&[&bytes])))
    }

    /// Read the memo entry stored under [`Self::content_key`] of `input`.
    pub async fn content_get<T>(&self, input: &T) -> Result<Option<Vec<u8>>>
    where
        T: Serialize + ?Sized,
    {
        let key = Self::content_key(input)?;
        self.get(&key).await
    }

    /// Store `value` under [`Self::content_key`] of `input`.
    pub async fn content_put<T>(&self, input: &T, value: &[u8]) -> Result<()>
    where
        T: Serialize + ?Sized,
    {
        let key = Self::content_key(input)?;
        self.put(&key, value).await
    }
}

impl std::fmt::Debug for Memo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Memo")
            .field("run_id", &self.run_id)
            .field("scope", &self.scope)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;
    use crate::test_util::rid;
    use serde::Serialize;
    use taquba::object_store::memory::InMemory;

    #[derive(Serialize)]
    struct ContentInput<'a> {
        operation: &'static str,
        payload: &'a [u8],
    }

    fn make_memo() -> Memo {
        MemoStore::new(Arc::new(InMemory::new()), "memo").new_memo(
            &rid("run-1"),
            SubmissionId::detached(),
            0,
        )
    }

    #[tokio::test]
    async fn put_get_round_trips() {
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let memo = MemoStore::new(backing.clone(), "memo").new_memo(
            &rid("run-1"),
            SubmissionId::detached(),
            0,
        );
        assert_eq!(memo.get("missing").await.unwrap(), None);
        memo.put("k", b"first").await.unwrap();
        assert_eq!(memo.get("k").await.unwrap(), Some(b"first".to_vec()));
        memo.put("k", b"second").await.unwrap();
        assert_eq!(memo.get("k").await.unwrap(), Some(b"second".to_vec()));
        memo.put("k2", b"").await.unwrap();
        assert_eq!(memo.get("k2").await.unwrap(), Some(Vec::new()));
        assert_eq!(memo.get("k").await.unwrap(), Some(b"second".to_vec()));
        // A memo of another store over the same storage reads the entry.
        let reader =
            MemoStore::new(backing, "memo").new_memo(&rid("run-1"), SubmissionId::detached(), 0);
        assert_eq!(reader.get("k").await.unwrap(), Some(b"second".to_vec()));
    }

    #[tokio::test]
    async fn run_and_step_namespaces_are_isolated() {
        let store = MemoStore::new(Arc::new(InMemory::new()), "memo");
        let in_run_a = store.new_memo(&rid("run-a"), SubmissionId::detached(), 0);
        let in_run_a_step_1 = store.new_memo(&rid("run-a"), SubmissionId::detached(), 1);
        let in_run_b = store.new_memo(&rid("run-b"), SubmissionId::detached(), 0);
        in_run_a.put("k", b"a-0").await.unwrap();
        in_run_a_step_1.put("k", b"a-1").await.unwrap();
        in_run_b.put("k", b"b-0").await.unwrap();
        assert_eq!(in_run_a.get("k").await.unwrap(), Some(b"a-0".to_vec()));
        assert_eq!(
            in_run_a_step_1.get("k").await.unwrap(),
            Some(b"a-1".to_vec()),
        );
        assert_eq!(in_run_b.get("k").await.unwrap(), Some(b"b-0".to_vec()));
    }

    #[tokio::test]
    async fn a_run_memo_is_scoped_beside_the_step_memos() {
        let store = MemoStore::new(Arc::new(InMemory::new()), "memo");
        let at_step_0 = store.new_memo(&rid("run-1"), SubmissionId::detached(), 0);
        let for_run = store.new_run_memo(&rid("run-1"), SubmissionId::detached());
        assert_eq!(
            (at_step_0.run_id().as_str(), at_step_0.step_number()),
            ("run-1", Some(0))
        );
        assert_eq!(
            store
                .new_memo(&rid("run-1"), SubmissionId::detached(), 1)
                .step_number(),
            Some(1)
        );
        assert_eq!(
            (for_run.run_id().as_str(), for_run.step_number()),
            ("run-1", None)
        );
        at_step_0.put("k", b"step-0").await.unwrap();
        for_run.put("k", b"run").await.unwrap();
        assert_eq!(at_step_0.get("k").await.unwrap(), Some(b"step-0".to_vec()));
        assert_eq!(for_run.get("k").await.unwrap(), Some(b"run".to_vec()));
        assert_eq!(
            store
                .new_run_memo(&rid("run-1"), SubmissionId::detached())
                .get("k")
                .await
                .unwrap(),
            Some(b"run".to_vec()),
        );
        assert_eq!(
            store
                .new_run_memo(&rid("run-2"), SubmissionId::detached())
                .get("k")
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn memoized_runs_the_computation_once() {
        let memo = make_memo();
        let calls = AtomicU32::new(0);
        let compute = || async {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok::<_, Error>(7u32)
        };

        assert_eq!(memo.memoized("k", compute()).await.unwrap(), 7);
        assert_eq!(memo.memoized("k", compute()).await.unwrap(), 7);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            memo.get("k").await.unwrap(),
            Some(rmp_serde::to_vec_named(&7u32).unwrap()),
        );
    }

    #[tokio::test]
    async fn memoized_stores_nothing_for_a_failed_computation() {
        let memo = make_memo();
        let failed = memo
            .memoized("k", async { Err::<u32, Error>(Error::EffectsSealed) })
            .await;

        assert!(matches!(failed, Err(Error::EffectsSealed)));
        assert_eq!(memo.get("k").await.unwrap(), None);
        assert_eq!(
            memo.memoized("k", async { Ok::<_, Error>(7u32) })
                .await
                .unwrap(),
            7,
        );
    }

    #[tokio::test]
    async fn a_memo_entry_that_fails_to_decode_is_recomputed() {
        let memo = make_memo();
        memo.put("k", b"not msgpack for a string").await.unwrap();

        let value: String = memo
            .memoized("k", async { Ok::<_, Error>("fresh".to_string()) })
            .await
            .unwrap();

        assert_eq!(value, "fresh");
        assert_eq!(
            memo.get("k").await.unwrap(),
            Some(rmp_serde::to_vec_named("fresh").unwrap()),
        );
    }

    #[tokio::test]
    async fn memoized_by_content_stores_under_the_content_key() {
        let memo = make_memo();
        let input = ContentInput {
            operation: "draft",
            payload: b"hello",
        };
        let calls = AtomicU32::new(0);
        let compute = || async {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok::<_, Error>(7u32)
        };

        assert_eq!(
            memo.memoized_by_content(&input, compute()).await.unwrap(),
            7
        );
        assert_eq!(
            memo.memoized_by_content(&input, compute()).await.unwrap(),
            7
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            memo.content_get(&input).await.unwrap(),
            Some(rmp_serde::to_vec_named(&7u32).unwrap()),
        );
    }

    #[tokio::test]
    async fn awkward_user_keys_round_trip() {
        // Keys with `/`, spaces and non-ASCII characters work because they are
        // hashed before becoming a path segment.
        let memo = make_memo();
        let keys = [
            "",
            "with/slash",
            "with spaces",
            "üñíçødé",
            &"a".repeat(10_000),
        ];
        for (i, key) in keys.iter().enumerate() {
            let expected = format!("v{i}").into_bytes();
            memo.put(key, &expected).await.unwrap();
            assert_eq!(memo.get(key).await.unwrap(), Some(expected));
        }
    }

    #[tokio::test]
    async fn content_key_distinguishes_serialized_inputs() {
        let memo = make_memo();
        let first = ContentInput {
            operation: "draft",
            payload: b"hello",
        };
        let second = ContentInput {
            operation: "review",
            payload: b"hello",
        };

        memo.content_put(&first, b"first").await.unwrap();

        assert_eq!(
            memo.content_get(&first).await.unwrap(),
            Some(b"first".to_vec()),
        );
        assert!(memo.content_get(&second).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn step_output_entries_are_scoped_by_payload_hash() {
        let store = MemoStore::new(Arc::new(InMemory::new()), "memo");

        store
            .put_step_output(
                &rid("run-1"),
                SubmissionId::detached(),
                0,
                b"payload-a",
                b"out-a",
            )
            .await
            .unwrap();

        assert_eq!(
            store
                .get_step_output(&rid("run-1"), SubmissionId::detached(), 0, b"payload-a")
                .await
                .unwrap(),
            Some(b"out-a".to_vec()),
        );
        assert!(
            store
                .get_step_output(&rid("run-1"), SubmissionId::detached(), 0, b"payload-b")
                .await
                .unwrap()
                .is_none(),
        );
    }

    #[tokio::test]
    async fn entries_are_stored_at_the_documented_paths() {
        let backing = Arc::new(InMemory::new());
        let store = MemoStore::new(backing.clone(), "memo");
        store
            .new_memo(&rid("run-1"), SubmissionId::detached(), 0)
            .put("k", b"step")
            .await
            .unwrap();
        store
            .new_run_memo(&rid("run-1"), SubmissionId::detached())
            .put("k", b"run")
            .await
            .unwrap();
        store
            .new_memo(&rid("run-1"), SubmissionId::detached(), 0)
            .content_put("hello", b"content")
            .await
            .unwrap();
        store
            .put_step_output(
                &rid("run-1"),
                SubmissionId::detached(),
                0,
                b"payload",
                b"out",
            )
            .await
            .unwrap();
        store
            .put_result(
                &rid("run-1"),
                SubmissionId::detached(),
                "job-1",
                2,
                b"result",
            )
            .await
            .unwrap();

        let mut paths = Vec::new();
        let mut listing = backing.list(None);
        while let Some(item) = listing.next().await {
            paths.push(item.unwrap().location.to_string());
        }
        paths.sort();

        // Digests are, in order: sha256("content:" + hex sha256 of the
        // MessagePack encoding of "hello"), sha256("k") twice and
        // sha256("payload").
        assert_eq!(
            paths,
            [
                "memo/memos/run-1/00000000000000000000000000/0/1adc4f8ba16f15ba2172dab9b84bb9ba73f5cf4f156f50df4dda663b4f9c61ba",
                "memo/memos/run-1/00000000000000000000000000/0/8254c329a92850f6d539dd376f4816ee2764517da5e0235514af433164480d7a",
                "memo/memos/run-1/00000000000000000000000000/run/8254c329a92850f6d539dd376f4816ee2764517da5e0235514af433164480d7a",
                "memo/results/run-1/00000000000000000000000000/job-1/2",
                "memo/step-outputs/run-1/00000000000000000000000000/0/239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5",
            ],
        );
    }

    #[tokio::test]
    async fn clear_memos_for_run_removes_step_output_run_memo_and_result_entries() {
        let store = MemoStore::new(Arc::new(InMemory::new()), "memo");
        store
            .new_memo(&rid("run-1"), SubmissionId::detached(), 0)
            .put("k", b"memo")
            .await
            .unwrap();
        store
            .new_run_memo(&rid("run-1"), SubmissionId::detached())
            .put("k", b"run")
            .await
            .unwrap();
        store
            .put_step_output(
                &rid("run-1"),
                SubmissionId::detached(),
                0,
                b"payload",
                b"out",
            )
            .await
            .unwrap();
        store
            .put_result(
                &rid("run-1"),
                SubmissionId::detached(),
                "job-1",
                1,
                b"result",
            )
            .await
            .unwrap();

        let deleted = store.clear_memos_for_run(&rid("run-1")).await.unwrap();

        assert_eq!(deleted, 4);
        assert!(
            store
                .get_result(&rid("run-1"), SubmissionId::detached(), "job-1", 1)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .new_memo(&rid("run-1"), SubmissionId::detached(), 0)
                .get("k")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .new_run_memo(&rid("run-1"), SubmissionId::detached())
                .get("k")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .get_step_output(&rid("run-1"), SubmissionId::detached(), 0, b"payload")
                .await
                .unwrap()
                .is_none(),
        );
    }

    #[tokio::test]
    async fn content_key_reports_serialization_errors() {
        struct BadSerialize;

        impl Serialize for BadSerialize {
            fn serialize<S>(&self, _serializer: S) -> std::result::Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                Err(serde::ser::Error::custom("serialization failed"))
            }
        }

        let memo = make_memo();
        assert!(matches!(
            memo.content_get(&BadSerialize).await,
            Err(Error::Serialization(_)),
        ));
    }

    #[tokio::test]
    async fn clear_memos_for_run_removes_only_that_runs_entries() {
        let store = MemoStore::new(Arc::new(InMemory::new()), "memo");
        let at_step_0 = store.new_memo(&rid("run"), SubmissionId::detached(), 0);
        let at_step_1 = store.new_memo(&rid("run"), SubmissionId::detached(), 1);
        // A run id that starts with the cleared one.
        let other = store.new_memo(&rid("run-suffix"), SubmissionId::detached(), 0);
        at_step_0.put("k", b"step-0").await.unwrap();
        at_step_1.put("k", b"step-1").await.unwrap();
        other.put("k", b"other").await.unwrap();

        assert_eq!(store.clear_memos_for_run(&rid("run")).await.unwrap(), 2);
        assert_eq!(at_step_0.get("k").await.unwrap(), None);
        assert_eq!(at_step_1.get("k").await.unwrap(), None);
        assert_eq!(other.get("k").await.unwrap(), Some(b"other".to_vec()));
        assert_eq!(store.clear_memos_for_run(&rid("run")).await.unwrap(), 0);
    }
}
