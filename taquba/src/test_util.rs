//! Helpers shared by the test modules of the crate.

pub(crate) use std::collections::HashMap;
pub(crate) use std::sync::Arc;
pub(crate) use std::time::Duration;

pub(crate) use slatedb::object_store::ObjectStore;
pub(crate) use slatedb::object_store::memory::InMemory;

pub(crate) use slatedb::object_store::Error as StoreError;

pub(crate) use crate::claim::Claim;
pub(crate) use crate::clock::{Clock, MockClock};
pub(crate) use crate::effects::SettlementEffects;
pub(crate) use crate::job::{JobRecord, JobStatus, Payload};
pub(crate) use crate::keys::{KeyTag, QueueName, tag_prefix};
pub(crate) use crate::lease::LeaseHandle;
pub(crate) use crate::options::{
    EnqueueOptions, OpenOptions, PRIORITY_HIGH, PRIORITY_LOW, QueueConfig,
};
pub(crate) use crate::queue::{CancelOutcome, NackOutcome, Queue, WaitOutcome, WakeOutcome};

/// The validated form of a literal queue name.
pub(crate) fn qn(name: &str) -> QueueName {
    name.parse().unwrap()
}

/// The inline payload of `bytes`.
pub(crate) fn inline(bytes: &[u8]) -> Payload {
    Payload::Inline(bytes.to_vec())
}

pub(crate) fn make_store() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

/// OpenOptions that disable retry backoff so nack tests can re-claim
/// immediately. Production defaults are exponential, so the "claim straight
/// after nack" assertion needs an explicit opt-out.
pub(crate) fn no_backoff_opts() -> OpenOptions {
    OpenOptions {
        default_queue_config: QueueConfig {
            retry_backoff_base: Duration::ZERO,
            retry_backoff_max: Duration::ZERO,
            ..QueueConfig::default()
        },
        ..OpenOptions::default()
    }
}

/// OpenOptions with a small offload threshold so tests exercise the offload
/// path.
pub(crate) fn offload_opts() -> OpenOptions {
    OpenOptions {
        payload_offload_threshold: Some(64),
        default_queue_config: QueueConfig {
            retry_backoff_base: Duration::ZERO,
            retry_backoff_max: Duration::ZERO,
            ..QueueConfig::default()
        },
        ..OpenOptions::default()
    }
}

/// Poll `future` once, as a caller does that then drops its call.
pub(crate) fn poll_once<F: Future + ?Sized>(
    future: std::pin::Pin<&mut F>,
) -> std::task::Poll<F::Output> {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    future.poll(&mut cx)
}

/// Poll `call` until the committer of `q` has taken its commit, then drop it,
/// as a caller does whose call ends during its commit.
pub(crate) async fn drop_in_commit<F: Future>(q: &Queue, call: F) {
    let taken = q.core.committer.taken();
    let mut call = std::pin::pin!(call);
    while q.core.committer.taken() == taken {
        assert!(poll_once(call.as_mut()).is_pending());
        tokio::task::yield_now().await;
    }
}

/// The points of the commit path where a test makes the next pass panic.
#[derive(Default)]
pub(crate) struct PanicPoints(std::sync::Mutex<Option<&'static str>>);

impl PanicPoints {
    /// Make the next pass of `point` panic.
    pub(crate) fn arm(&self, point: &'static str) {
        *self.0.lock().unwrap() = Some(point);
    }

    /// Panic when `point` is armed, and disarm it.
    pub(crate) fn hit(&self, point: &'static str) {
        let mut armed = self.0.lock().unwrap();
        if *armed == Some(point) {
            *armed = None;
            drop(armed);
            panic!("a test panic at {point}");
        }
    }
}

/// Number of objects under `prefix` in `store`. Payload objects for a queue
/// opened at `"test"` live under `"test-payloads"`.
pub(crate) async fn object_count(store: &Arc<dyn ObjectStore>, prefix: &str) -> usize {
    store
        .list_with_delimiter(Some(&slatedb::object_store::path::Path::from(prefix)))
        .await
        .unwrap()
        .objects
        .len()
}

/// Wait until `store` has `count` objects under `prefix`. The durable task
/// deletes the payload object of a removed record after the flush of its
/// commit, so the delete follows the write that caused it.
pub(crate) async fn wait_for_object_count(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    count: usize,
) {
    for _ in 0..400 {
        if object_count(store, prefix).await == count {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let found = object_count(store, prefix).await;
    panic!("{found} objects under {prefix} after four seconds, expected {count}");
}

/// A copy of every object of `store`: the state that a crash leaves.
pub(crate) async fn crash_copy(store: &Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    use futures_util::TryStreamExt;
    use slatedb::object_store::ObjectStoreExt;

    let copy: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let objects: Vec<_> = store.list(None).try_collect().await.unwrap();
    for object in objects {
        let bytes = store.get(&object.location).await.unwrap();
        let bytes = bytes.bytes().await.unwrap();
        copy.put(&object.location, bytes.into()).await.unwrap();
    }
    copy
}

/// Delete every payload object of the queue opened at `"test"` on `store`.
pub(crate) async fn delete_payload_objects(store: &Arc<dyn ObjectStore>) {
    use slatedb::object_store::ObjectStoreExt;

    let prefix = slatedb::object_store::path::Path::from("test-payloads");
    let objects = store
        .list_with_delimiter(Some(&prefix))
        .await
        .unwrap()
        .objects;
    for object in objects {
        store.delete(&object.location).await.unwrap();
    }
}

use futures_core::stream::BoxStream;
use futures_util::StreamExt;
use slatedb::object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as StoreResult,
    path::Path as StorePath,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// In-memory object store whose `put` and `delete` requests fail with a
/// synthetic service-unavailable error while the corresponding flag is set. A
/// read fails only at a path that ends with the suffix of
/// [`Self::fail_reads_ending`], and a list is held only after
/// [`Self::hold_next_list`]. A put of a WAL object fails with an error that
/// SlateDB does not retry while [`Self::reject_wal_puts`] is set.
#[derive(Debug)]
pub(crate) struct FaultStore {
    inner: Arc<dyn ObjectStore>,
    fail_puts: AtomicBool,
    reject_wal_puts: AtomicBool,
    fail_deletes: AtomicBool,
    fail_reads: std::sync::Mutex<Option<String>>,
    /// Puts permitted before every later put fails. `usize::MAX` disables the
    /// countdown, and `fail_puts` is then the only cause of failure.
    puts_before_failure: AtomicUsize,
    /// Whether the next list is waiting for [`Self::release_list`].
    hold_list: AtomicBool,
    list_release: Arc<tokio::sync::Notify>,
    lists: AtomicUsize,
    deletes: Arc<AtomicUsize>,
    /// Stops a put of a WAL object before the store applies it.
    pub(crate) wal_put_gate: Gate,
}

/// A point of a [`FaultStore`] that stops the next request until its release.
#[derive(Debug, Default)]
pub(crate) struct Gate {
    hold_next: AtomicBool,
    reached: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl Gate {
    /// Hold the next request that passes the gate.
    pub(crate) fn hold_next(&self) {
        self.hold_next.store(true, Ordering::SeqCst);
    }

    /// Wait until a request has reached the gate and is held.
    pub(crate) async fn reached(&self) {
        self.reached.notified().await;
    }

    /// Release the held request.
    pub(crate) fn release(&self) {
        self.release.notify_one();
    }

    async fn pass(&self) {
        if self.hold_next.swap(false, Ordering::SeqCst) {
            self.reached.notify_one();
            self.release.notified().await;
        }
    }
}

impl FaultStore {
    pub(crate) fn wrap() -> Arc<Self> {
        Self::over(Arc::new(InMemory::new()))
    }

    /// A fault store over the objects of `inner`.
    pub(crate) fn over(inner: Arc<dyn ObjectStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            fail_puts: AtomicBool::new(false),
            reject_wal_puts: AtomicBool::new(false),
            fail_deletes: AtomicBool::new(false),
            fail_reads: std::sync::Mutex::new(None),
            puts_before_failure: AtomicUsize::new(usize::MAX),
            hold_list: AtomicBool::new(false),
            list_release: Arc::new(tokio::sync::Notify::new()),
            lists: AtomicUsize::new(0),
            deletes: Arc::new(AtomicUsize::new(0)),
            wal_put_gate: Gate::default(),
        })
    }

    /// The number of deletes requested, with the deletes that failed.
    pub(crate) fn deletes(&self) -> usize {
        self.deletes.load(Ordering::SeqCst)
    }

    /// Hold the next list until [`Self::release_list`].
    pub(crate) fn hold_next_list(&self) {
        self.hold_list.store(true, Ordering::SeqCst);
    }

    /// Release the held list, also before the list starts.
    pub(crate) fn release_list(&self) {
        self.list_release.notify_one();
    }

    /// The number of lists started.
    pub(crate) fn lists(&self) -> usize {
        self.lists.load(Ordering::SeqCst)
    }

    pub(crate) fn fail_puts(&self, fail: bool) {
        self.fail_puts.store(fail, Ordering::SeqCst);
    }

    pub(crate) fn reject_wal_puts(&self, reject: bool) {
        self.reject_wal_puts.store(reject, Ordering::SeqCst);
    }

    pub(crate) fn fail_deletes(&self, fail: bool) {
        self.fail_deletes.store(fail, Ordering::SeqCst);
    }

    /// Fail every read of a path that ends with `suffix`, or no read for
    /// `None`.
    pub(crate) fn fail_reads_ending(&self, suffix: Option<&str>) {
        *self.fail_reads.lock().unwrap() = suffix.map(str::to_string);
    }

    /// Permit `n` further puts, then fail every put after them.
    pub(crate) fn fail_puts_after(&self, n: usize) {
        self.puts_before_failure.store(n, Ordering::SeqCst);
    }

    /// Whether this put fails, consuming one permitted put when it does not.
    /// Callers of the payload store issue puts sequentially, so a read followed
    /// by a store is sufficient.
    pub(crate) fn put_fails(&self) -> bool {
        if self.fail_puts.load(Ordering::SeqCst) {
            return true;
        }
        match self.puts_before_failure.load(Ordering::SeqCst) {
            usize::MAX => false,
            0 => true,
            remaining => {
                self.puts_before_failure
                    .store(remaining - 1, Ordering::SeqCst);
                false
            }
        }
    }

    pub(crate) fn synthetic_503() -> StoreError {
        StoreError::Generic {
            store: "FaultStore",
            source: "synthetic 503 Service Unavailable".into(),
        }
    }
}

impl std::fmt::Display for FaultStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FaultStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        // A held put fails at its release when the puts fail by then.
        if location.as_ref().contains("/wal/") {
            self.wal_put_gate.pass().await;
            if self.reject_wal_puts.load(Ordering::SeqCst) {
                return Err(StoreError::NotSupported {
                    source: "synthetic rejection of a WAL put".into(),
                });
            }
        }
        if self.put_fails() {
            return Err(Self::synthetic_503());
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        if self.put_fails() {
            return Err(Self::synthetic_503());
        }
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &StorePath, options: GetOptions) -> StoreResult<GetResult> {
        let failing = self.fail_reads.lock().unwrap().clone();
        if failing.is_some_and(|suffix| location.as_ref().ends_with(&suffix)) {
            return Err(Self::synthetic_503());
        }
        self.inner.get_opts(location, options).await
    }

    // Deletion reaches the trait through `delete_stream`, so the fault is
    // injected by replacing each location's result with an error.
    fn delete_stream(
        &self,
        locations: BoxStream<'static, StoreResult<StorePath>>,
    ) -> BoxStream<'static, StoreResult<StorePath>> {
        let deletes = self.deletes.clone();
        let locations = locations
            .inspect(move |_| {
                deletes.fetch_add(1, Ordering::SeqCst);
            })
            .boxed();
        if self.fail_deletes.load(Ordering::SeqCst) {
            return locations
                .map(|location| location.and(Err(Self::synthetic_503())))
                .boxed();
        }
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&StorePath>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        let listing = self.inner.list(prefix);
        if !self.hold_list.swap(false, Ordering::SeqCst) {
            return listing;
        }
        let release = self.list_release.clone();
        futures_util::stream::once(async move {
            release.notified().await;
            listing
        })
        .flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&StorePath>) -> StoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> StoreResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
