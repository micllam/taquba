//! Read-only, cross-process observation of a queue's store.
//!
//! [`QueueReader`] opens the same object-store path as a live
//! [`Queue`](crate::Queue) and provides the queue's read-only API to a second
//! process: dashboards, CLIs and health checks that must observe a queue they
//! do not own. The reader is observation only: it does not write, does not keep
//! a clock and does not offer a lease view, and its view lags the writer by the
//! writer's flush interval plus the reader's
//! [`ReaderOptions::manifest_poll_interval`].

use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use slatedb::config::DbReaderOptions;
use slatedb::object_store::ObjectStore;
use slatedb::{DbReader, DbReaderMode};

use crate::error::{Error, Result};
use crate::liveness::{StoreActivity, WriterHeartbeat};
use crate::payload_store::{PayloadStore, default_payload_path};
use crate::stats::QueueMergeOperator;
use crate::view::{Handle, QueueView};

/// How a [`QueueReader`] follows the writer's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReaderMode {
    /// Maintain a checkpoint against the latest store state, refreshed on every
    /// manifest poll, so the objects the reader's view references are protected
    /// from garbage collection while it pages through them. Checkpoint
    /// refreshes are manifest writes, so this mode requires write credentials
    /// to the bucket. It never touches the writer's epoch and does not fence
    /// the writer.
    #[default]
    ManagedCheckpoint,
    /// Follow the latest manifest without a checkpoint. This mode does not
    /// write to the object store, so read-only credentials suffice, but nothing
    /// protects the view from garbage collection: a read against an aged view
    /// can fail on a collected object and must be retried.
    FollowLatest,
}

/// Options for [`QueueReader::open_with_options`].
#[derive(Clone)]
pub struct ReaderOptions {
    /// How the reader follows the writer's state. Defaults to
    /// [`ReaderMode::ManagedCheckpoint`].
    pub mode: ReaderMode,
    /// How often the reader polls for new manifest and WAL data. Defaults to 10
    /// seconds. Together with the writer's flush interval this bounds the
    /// reader's lag behind the writer.
    pub manifest_poll_interval: Duration,
    /// Expiry granted to the managed checkpoint on each refresh. Defaults to 10
    /// minutes, and must be at least twice [`Self::manifest_poll_interval`].
    /// Ignored under [`ReaderMode::FollowLatest`].
    pub checkpoint_lifetime: Duration,
    /// Object store for offloaded payloads. Must match the writer's
    /// [`OpenOptions::payload_store`](crate::OpenOptions::payload_store).
    /// `None` (the default) uses the object store the reader is opened on.
    pub payload_store: Option<Arc<dyn ObjectStore>>,
    /// Path prefix for offloaded payload objects. Must match the writer's
    /// [`OpenOptions::payload_path`](crate::OpenOptions::payload_path). `None`
    /// (the default) uses `"{path}-payloads"`.
    pub payload_path: Option<String>,
    /// Object store for the write-ahead log. Must match the writer's
    /// [`OpenOptions::wal_object_store`](crate::OpenOptions::wal_object_store).
    /// `None` (the default) uses the object store the reader is opened on.
    /// Without it a reader of a writer with a separate WAL store cannot see
    /// transitions not yet flushed to the primary store.
    pub wal_object_store: Option<Arc<dyn ObjectStore>>,
    /// When `true`, the reader does not read the WAL at open or on refresh and
    /// observes only state flushed to the primary store. Lowers the cost of
    /// opening and refreshing a reader, for deployments with many readers whose
    /// queries tolerate the additional lag. Defaults to `false`.
    pub skip_wal_replay: bool,
}

impl ReaderOptions {
    /// Set [`Self::mode`].
    #[must_use]
    pub fn mode(mut self, mode: ReaderMode) -> Self {
        self.mode = mode;
        self
    }

    /// Set [`Self::manifest_poll_interval`].
    #[must_use]
    pub fn manifest_poll_interval(mut self, manifest_poll_interval: Duration) -> Self {
        self.manifest_poll_interval = manifest_poll_interval;
        self
    }

    /// Set [`Self::checkpoint_lifetime`].
    #[must_use]
    pub fn checkpoint_lifetime(mut self, checkpoint_lifetime: Duration) -> Self {
        self.checkpoint_lifetime = checkpoint_lifetime;
        self
    }

    /// Set [`Self::payload_store`].
    #[must_use]
    pub fn payload_store(mut self, payload_store: impl Into<Option<Arc<dyn ObjectStore>>>) -> Self {
        self.payload_store = payload_store.into();
        self
    }

    /// Set [`Self::payload_path`].
    #[must_use]
    pub fn payload_path(mut self, payload_path: impl Into<Option<String>>) -> Self {
        self.payload_path = payload_path.into();
        self
    }

    /// Set [`Self::wal_object_store`].
    #[must_use]
    pub fn wal_object_store(
        mut self,
        wal_object_store: impl Into<Option<Arc<dyn ObjectStore>>>,
    ) -> Self {
        self.wal_object_store = wal_object_store.into();
        self
    }

    /// Set [`Self::skip_wal_replay`].
    #[must_use]
    pub fn skip_wal_replay(mut self, skip_wal_replay: bool) -> Self {
        self.skip_wal_replay = skip_wal_replay;
        self
    }
}

impl Default for ReaderOptions {
    fn default() -> Self {
        Self {
            mode: ReaderMode::default(),
            manifest_poll_interval: Duration::from_secs(10),
            checkpoint_lifetime: Duration::from_secs(10 * 60),
            payload_store: None,
            payload_path: None,
            wal_object_store: None,
            skip_wal_replay: false,
        }
    }
}

/// A read-only view of a queue store, openable from a process other than the
/// writer's.
///
/// Provides the same read-only API as [`Queue`](crate::Queue): job counts,
/// queue and job listings, job lookup, attempt histories and the user KV
/// namespace. The two surfaces share their implementations, so a query returns
/// the same result through either, up to the reader's lag.
///
/// # Semantics of a lagging view
///
/// The reader observes whole commits or nothing: a transaction's writes become
/// visible together. The view lags the writer by up to the writer's flush
/// interval plus [`ReaderOptions::manifest_poll_interval`].
///
/// A job reported `Claimed` means a claim was taken and a settlement is not
/// visible yet. It does not indicate liveness: the lease is state inside the
/// writer process, so the reader does not offer a lease view, and a claimed
/// record can belong to a process that no longer runs.
///
/// [`Error::PayloadMissing`] from a reader is ambiguous: a job removal deletes
/// the payload object after its record, so a reader whose view still contains
/// the record can find the object gone. [`QueueView::payload`] therefore never
/// reports a removed job through a reader. A caller tells the two cases apart
/// by reading the record again after the reader's lag: a removed job is gone
/// from the view, and a record that the view still contains has an object that
/// was deleted externally.
///
/// # Compatibility and failure modes
///
/// Reader and writer must run the same taquba minor version: the on-disk layout
/// can change between minors, and the store does not record a layout version.
/// Opening a reader against a path that a writer never created fails with
/// [`Error::StoreNotInitialized`]. A health check racing the first deployment
/// must expect that error. A path with an unreadable manifest fails with
/// [`Error::Storage`].
///
/// The reader runs its tasks on the Tokio runtime of its open. It is a logic
/// error to call this reader during or after a shutdown of that runtime. The
/// behaviour of such a call is not specified, but it stays within this reader
/// and is not undefined behaviour: the call can return an error or a stale
/// result, panic or never return. [`QueueReader::close`] then cannot release
/// the managed checkpoint, which stays until its
/// [`ReaderOptions::checkpoint_lifetime`] expires.
///
/// # Observable outcomes
///
/// The queue's own records are swept by retention, so a consumer keeps its
/// outcomes readable across processes by settling them into the user KV
/// namespace: [`Queue::ack_with`](crate::Queue::ack_with) writes outcome
/// entries atomically with the settlement (and
/// [`Queue::enqueue_with_effects`](crate::Queue::enqueue_with_effects) maps
/// caller identifiers to job ids at submit), and
/// [`QueueView::kv_get`](crate::QueueView::kv_get) /
/// [`QueueView::kv_scan`](crate::QueueView::kv_scan) read them here.
pub struct QueueReader {
    reader: Arc<DbReader>,
    view: QueueView,
}

impl QueueReader {
    /// Open a reader with default options.
    pub async fn open(object_store: Arc<dyn ObjectStore>, path: &str) -> Result<Self> {
        Self::open_with_options(object_store, path, ReaderOptions::default()).await
    }

    /// Open a reader with explicit options.
    pub async fn open_with_options(
        object_store: Arc<dyn ObjectStore>,
        path: &str,
        opts: ReaderOptions,
    ) -> Result<Self> {
        let payload_store = Arc::new(PayloadStore::new(
            opts.payload_store.unwrap_or_else(|| object_store.clone()),
            opts.payload_path
                .unwrap_or_else(|| default_payload_path(path)),
            None,
        ));
        let mode = match opts.mode {
            ReaderMode::ManagedCheckpoint => DbReaderMode::ManagedCheckpoint,
            ReaderMode::FollowLatest => DbReaderMode::FollowLatest,
        };
        let mut builder = DbReader::builder(path, object_store.clone())
            .with_reader_mode(mode)
            // Stats counters and attempt histories are merge operands. Without
            // the operator their reads fail.
            .with_merge_operator(Arc::new(QueueMergeOperator))
            .with_options(DbReaderOptions {
                manifest_poll_interval: opts.manifest_poll_interval,
                checkpoint_lifetime: opts.checkpoint_lifetime,
                skip_wal_replay: opts.skip_wal_replay,
                ..DbReaderOptions::default()
            });
        if let Some(wal_object_store) = opts.wal_object_store {
            builder = builder.with_wal_object_store(wal_object_store);
        }
        let reader = builder.build().await;
        let reader = match reader {
            Ok(reader) => reader,
            // A missing manifest and a corrupt one share an error kind. An
            // empty path identifies the never-written store.
            Err(e)
                if e.kind() == slatedb::ErrorKind::Data
                    && store_path_is_empty(&object_store, path).await =>
            {
                return Err(Error::StoreNotInitialized {
                    path: path.to_string(),
                });
            }
            Err(e) => return Err(e.into()),
        };
        let reader = Arc::new(reader);
        Ok(Self {
            view: QueueView::new(Handle::Reader(reader.clone()), payload_store),
            reader,
        })
    }

    /// Return store-level activity read from this reader's view of the manifest
    /// and the durable sequence number.
    ///
    /// [`StoreActivity::last_flush_at_ms`] and [`StoreActivity::writer_epoch`]
    /// return a value for a display query without waiting. A destructive
    /// operation judges liveness by reading [`StoreActivity::durable_seq`] more
    /// than once, a few [`ReaderOptions::manifest_poll_interval`]s apart, and
    /// treating an advance as evidence of live commits. That judgement does not
    /// compare clocks.
    pub fn last_store_activity(&self) -> StoreActivity {
        let status = self.reader.status();
        let manifest = &status.current_manifest;
        // L0 SSTs are written by the writer's memtable flusher, newest at the
        // front. Their ids embed the writer clock's timestamp.
        let last_flush_at_ms = manifest
            .l0()
            .front()
            .map(|view| view.sst.id.value().timestamp_ms());
        StoreActivity {
            last_flush_at_ms,
            writer_epoch: manifest.writer_epoch(),
            durable_seq: status.durable_seq,
        }
    }

    /// Return the most recent liveness beat committed by a writer with
    /// [`OpenOptions::liveness_heartbeat`][heartbeat] enabled, or `None` when a
    /// writer never wrote one.
    ///
    /// See [`WriterHeartbeat`] for what a beat establishes and how to judge its
    /// staleness.
    ///
    /// [heartbeat]: crate::OpenOptions::liveness_heartbeat
    pub async fn writer_heartbeat(&self) -> Result<Option<WriterHeartbeat>> {
        self.view.writer_heartbeat().await
    }

    /// The reader's lagging view of the store: the read-only queries over the
    /// flushed state the reader's manifest poll last observed.
    pub fn view(&self) -> &QueueView {
        &self.view
    }

    /// Close the reader, stopping its manifest polling and releasing its
    /// managed checkpoint.
    pub async fn close(&self) -> Result<()> {
        self.reader.close().await?;
        Ok(())
    }
}

/// Whether the store path is without objects. Consulted only after an open
/// failure, to separate a never-written store from one whose manifest cannot be
/// read.
async fn store_path_is_empty(store: &Arc<dyn ObjectStore>, path: &str) -> bool {
    let prefix = slatedb::object_store::path::Path::from(path);
    let mut listing = store.list(Some(&prefix));
    listing.next().await.is_none()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;
    use crate::job::JobStatus;
    use crate::kv::KvOrder;
    use crate::options::OpenOptions;
    use crate::queue::Queue;
    use slatedb::object_store::ObjectStoreExt;
    use slatedb::object_store::path::Path;

    use crate::test_util::make_store;

    #[tokio::test]
    async fn a_reader_sees_the_store_a_writer_flushed() {
        let store = make_store();
        let q = Queue::open(store.clone(), "test").await.unwrap();
        let id = q.enqueue("work", b"payload".to_vec()).await.unwrap();
        q.kv_put(b"outcome/1", b"ok").await.unwrap();

        let reader = QueueReader::open(store, "test").await.unwrap();
        let job = reader.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(job.id, id);
        assert_eq!(job.payload.inline(), Some(&b"payload"[..]));
        assert_eq!(job.status, JobStatus::Pending);

        let page = reader
            .view()
            .list_jobs("work", JobStatus::Pending, None, 10)
            .await
            .unwrap();
        assert_eq!(page.jobs.len(), 1);
        assert_eq!(page.jobs[0].id, id);

        assert_eq!(reader.view().list_queues().await.unwrap(), vec!["work"]);
        assert_eq!(
            reader
                .view()
                .kv_get(b"outcome/1")
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            b"ok"
        );
        let kv_page = reader
            .view()
            .kv_scan(b"outcome/", .., KvOrder::Ascending, 10)
            .await
            .unwrap();
        assert_eq!(kv_page.entries.len(), 1);

        reader.close().await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn reader_stats_apply_the_merge_operator() {
        let store = make_store();
        let q = Queue::open(store.clone(), "test").await.unwrap();
        for _ in 0..3 {
            q.enqueue("work", b"x".to_vec()).await.unwrap();
        }

        let reader = QueueReader::open(store, "test").await.unwrap();
        let stats = reader.view().stats("work").await.unwrap();
        assert_eq!(stats.pending, 3);
        assert_eq!(stats.claimed, 0);
        assert_eq!(stats.done, 0);

        reader.close().await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_reader_reads_the_wal_from_the_writers_wal_store() {
        let store = make_store();
        let wal_store = make_store();
        let q = Queue::open_with_options(
            store.clone(),
            "test",
            OpenOptions::default().wal_object_store(wal_store.clone()),
        )
        .await
        .unwrap();
        // Durable but not yet flushed to the primary store: the record is only
        // readable through the WAL store.
        let id = q.enqueue("work", b"payload".to_vec()).await.unwrap();

        let reader = QueueReader::open_with_options(
            store,
            "test",
            ReaderOptions::default().wal_object_store(wal_store),
        )
        .await
        .unwrap();
        let job = reader.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Pending);

        reader.close().await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_reader_skipping_wal_replay_observes_only_flushed_state() {
        let store = make_store();
        let q = Queue::open(store.clone(), "test").await.unwrap();
        // Durable in the WAL and unflushed to the primary store.
        let id = q.enqueue("work", b"payload".to_vec()).await.unwrap();

        let skipping = ReaderOptions::default().skip_wal_replay(true);
        let reader = QueueReader::open_with_options(store.clone(), "test", skipping.clone())
            .await
            .unwrap();
        assert!(reader.view().get_job(&id).await.unwrap().is_none());
        reader.close().await.unwrap();

        // The close flushes the memtable, so a new reader observes the job
        // without reading the WAL.
        q.close().await.unwrap();
        let reader = QueueReader::open_with_options(store, "test", skipping)
            .await
            .unwrap();
        let job = reader.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Pending);
        reader.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_reader_does_not_fence_the_writer() {
        let store = make_store();
        let q = Queue::open(store.clone(), "test").await.unwrap();
        q.enqueue("work", b"a".to_vec()).await.unwrap();

        let reader = QueueReader::open(store, "test").await.unwrap();
        assert_eq!(reader.view().stats("work").await.unwrap().pending, 1);

        // The writer keeps writing after the reader opened and refreshed its
        // checkpoint: claims, settlements and enqueues all succeed.
        q.enqueue("work", b"b".to_vec()).await.unwrap();
        let claim = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.ack(&claim).await.unwrap();
        let stats = q.view().stats("work").await.unwrap();
        assert_eq!(stats.pending, 1);
        assert_eq!(stats.done, 1);

        reader.close().await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn opening_a_reader_on_a_never_written_store_is_store_not_initialized() {
        let store = make_store();
        let err = match QueueReader::open(store, "test").await {
            Err(e) => e,
            Ok(_) => panic!("open succeeded on a never-written store"),
        };
        assert!(matches!(err, Error::StoreNotInitialized { ref path } if path == "test"));
        assert!(!err.is_permanent());
    }

    #[tokio::test]
    async fn an_unreadable_store_with_objects_is_a_storage_error() {
        let store = make_store();
        store
            .put(&Path::from("test/unrelated"), b"x".to_vec().into())
            .await
            .unwrap();
        let err = match QueueReader::open(store, "test").await {
            Err(e) => e,
            Ok(_) => panic!("open succeeded on an unreadable store"),
        };
        assert!(matches!(err, Error::Storage(_)));
    }

    #[tokio::test]
    async fn a_writer_heartbeat_is_visible_to_a_reader() {
        let store = make_store();
        let clock = crate::MockClock::new(1_700_000_000_000);
        let opts = OpenOptions {
            clock: Arc::new(clock.clone()),
            liveness_heartbeat: Some(Duration::from_secs(3600)),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(store.clone(), "test", opts)
            .await
            .unwrap();

        let reader = QueueReader::open(store, "test").await.unwrap();
        let beat = reader.writer_heartbeat().await.unwrap().unwrap();
        assert_eq!(beat.counter, 1);
        assert_eq!(beat.at_ms, 1_700_000_000_000);
        assert_eq!(beat.interval, Duration::from_secs(3600));
        assert!(!beat.closed);

        reader.close().await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_reopened_writer_continues_the_heartbeat_counter() {
        let store = make_store();
        let opts = || OpenOptions {
            clock: Arc::new(crate::MockClock::new(1_700_000_000_000)),
            liveness_heartbeat: Some(Duration::from_secs(3600)),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(store.clone(), "test", opts())
            .await
            .unwrap();
        let reader = QueueReader::open(store.clone(), "test").await.unwrap();
        let first = reader.writer_heartbeat().await.unwrap().unwrap();
        reader.close().await.unwrap();
        q.close().await.unwrap();

        let q = Queue::open_with_options(store.clone(), "test", opts())
            .await
            .unwrap();
        let reader = QueueReader::open(store, "test").await.unwrap();
        let second = reader.writer_heartbeat().await.unwrap().unwrap();
        assert_eq!(first.counter, 1);
        // The first close's closing beat took counter 2.
        assert_eq!(second.counter, 3);
        assert!(!second.closed);
        assert!(second.writer_epoch > first.writer_epoch);

        reader.close().await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_clean_close_writes_a_closed_beat() {
        let store = make_store();
        let opts = OpenOptions {
            clock: Arc::new(crate::MockClock::new(1_700_000_000_000)),
            liveness_heartbeat: Some(Duration::from_secs(3600)),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(store.clone(), "test", opts)
            .await
            .unwrap();
        q.close().await.unwrap();

        let reader = QueueReader::open(store, "test").await.unwrap();
        let beat = reader.writer_heartbeat().await.unwrap().unwrap();
        assert!(beat.closed);
        assert_eq!(beat.counter, 2);

        reader.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_read_of_a_closed_reader_reports_the_end_of_the_queue() {
        let store = make_store();
        let q = Queue::open(store.clone(), "test").await.unwrap();
        let id = q.enqueue("work", b"x".to_vec()).await.unwrap();

        let reader = QueueReader::open(store, "test").await.unwrap();
        reader.close().await.unwrap();
        let read = reader.view().get_job(&id).await;
        assert!(matches!(read, Err(Error::QueueEnded)), "{read:?}");
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn no_heartbeat_is_reported_when_not_configured() {
        let store = make_store();
        let q = Queue::open(store.clone(), "test").await.unwrap();
        q.enqueue("work", b"x".to_vec()).await.unwrap();

        let reader = QueueReader::open(store, "test").await.unwrap();
        assert!(reader.writer_heartbeat().await.unwrap().is_none());

        reader.close().await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn store_activity_reports_the_epoch_and_advances_with_commits() {
        let store = make_store();
        let q = Queue::open(store.clone(), "test").await.unwrap();
        q.enqueue("work", b"a".to_vec()).await.unwrap();

        let reader_a = QueueReader::open(store.clone(), "test").await.unwrap();
        let before = reader_a.last_store_activity();
        assert!(before.writer_epoch >= 1);

        for _ in 0..3 {
            q.enqueue("work", b"b".to_vec()).await.unwrap();
        }
        let reader_b = QueueReader::open(store, "test").await.unwrap();
        let after = reader_b.last_store_activity();
        assert!(after.durable_seq > before.durable_seq);
        assert_eq!(after.writer_epoch, before.writer_epoch);

        reader_a.close().await.unwrap();
        reader_b.close().await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_reader_reads_an_offloaded_payload_and_reports_a_removed_job_as_a_missing_object() {
        let store = make_store();
        let opts = OpenOptions {
            payload_offload_threshold: Some(64),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(store.clone(), "test", opts)
            .await
            .unwrap();
        let payload = vec![7u8; 512];
        let id = q.enqueue("work", payload.clone()).await.unwrap();

        let reader = QueueReader::open(store.clone(), "test").await.unwrap();
        let job = reader.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(
            reader.view().payload(&job).await.unwrap().as_deref(),
            Some(payload.as_slice())
        );

        // The writer reports the removal. The reader reports the missing
        // object, whether or not its view has advanced past the removal.
        q.cancel(&id).await.unwrap();
        assert_eq!(q.view().payload(&job).await.unwrap(), None);
        assert!(matches!(
            reader.view().payload(&job).await,
            Err(Error::PayloadMissing { .. })
        ));

        reader.close().await.unwrap();
        q.close().await.unwrap();
    }
}
