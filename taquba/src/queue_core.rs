//! The state of an open queue that its handle and background tasks operate on.

use std::collections::HashMap;
use std::sync::Arc;

use slatedb::{CloseReason, Db};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

use crate::background::Shutdown;
use crate::claim_cursor::ClaimCursor;
use crate::clock::Clock;
use crate::committer::Committer;
use crate::completion::CompletionWaiters;
use crate::durable_log::DurableLog;
use crate::error::Result;
use crate::inbox::InboxState;
use crate::lease_registry::LeaseRegistry;
use crate::options::QueueConfig;
use crate::payload_store::PayloadStore;
use crate::time_bound::TimeBound;
use crate::ulids::MonotonicUlids;
use crate::view::QueueView;

mod claim;
pub(crate) mod control;
mod enqueue;
mod settle;
pub(crate) mod signal;

/// The per-queue configurations of an open queue: a default and the overrides,
/// with the queue name as their key.
pub(crate) struct QueueConfigs {
    default: QueueConfig,
    per_queue: HashMap<String, QueueConfig>,
}

impl QueueConfigs {
    pub(crate) fn new(default: QueueConfig, per_queue: HashMap<String, QueueConfig>) -> Self {
        Self { default, per_queue }
    }

    /// The configuration of `queue`: its override, or the default.
    pub(crate) fn get(&self, queue: &str) -> &QueueConfig {
        self.per_queue.get(queue).unwrap_or(&self.default)
    }

    /// The default and every override.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &QueueConfig> {
        std::iter::once(&self.default).chain(self.per_queue.values())
    }
}

/// The handles every component of an open queue operates on: the store, the
/// clock, the configurations and the in-process registries. Held as one `Arc`
/// by the [`Queue`](crate::Queue) and by each background task. Its methods
/// begin each transaction, commit each write and run each transition of the
/// store. A write runs in its caller, and [`QueueCore::commit`] and
/// [`QueueCore::write`] send it to the committer.
pub(crate) struct QueueCore {
    pub(crate) db: Arc<Db>,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) configs: QueueConfigs,
    pub(crate) claim_cursor: ClaimCursor,
    /// The bound of the scheduled key space: the earliest `run_at` of a live
    /// scheduled key, lowered after every commit that writes one.
    pub(crate) scheduled_bound: TimeBound,
    /// The bound of the done key space: the earliest `completed_at` of a live
    /// done key, lowered after every commit that writes one.
    pub(crate) done_bound: TimeBound,
    pub(crate) lease_registry: LeaseRegistry,
    pub(crate) completion_waiters: Arc<CompletionWaiters>,
    pub(crate) payload_store: Arc<PayloadStore>,
    /// The writer's live view of the store, which
    /// [`Queue::view`](crate::Queue::view) returns.
    pub(crate) view: QueueView,
    /// Source of job ids, which increase with call order inside one millisecond
    /// as well, so the ids of one enqueue time order its pending keys. One
    /// generator per store suffices: a store has a single writer process.
    pub(crate) id_gen: MonotonicUlids,
    /// Fired by [`watch_store_close`] once the store has a close reason, which
    /// a close sets before its final flush. It fires before the lease registry
    /// closes, so a claim's fired token never precedes it.
    pub(crate) closed: CancellationToken,
    /// The inbox, when [`OpenOptions::inbox`](crate::OpenOptions::inbox) is
    /// set.
    pub(crate) inbox: Option<Arc<InboxState>>,
    /// The committer, which commits each write of the queue.
    pub(crate) committer: Committer,
    /// Fired when the [`Queue`](crate::Queue) is dropped without a close. The
    /// committer and the durable task then end at their next await point.
    pub(crate) abandoned: CancellationToken,
    /// The durable effects of the commits that are not yet durable.
    pub(crate) durable: Arc<DurableLog>,
}

impl QueueCore {
    /// Current time as a Unix timestamp in milliseconds, read from the
    /// configured [`Clock`].
    pub(crate) fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    /// Wait until the durable sequence number of the store reaches `seq`. Fails
    /// with the close reason of the store when it closes first.
    pub(crate) async fn wait_durable(&self, seq: u64) -> Result<()> {
        let mut status = self.db.subscribe();
        let reason = match status
            .wait_for(|s| s.durable_seq >= seq || s.close_reason.is_some())
            .await
        {
            Ok(status) if status.durable_seq >= seq => return Ok(()),
            Ok(status) => status.close_reason.unwrap_or(CloseReason::Clean),
            Err(_) => CloseReason::Clean,
        };
        let closed = "the store closed before the read was durable".to_string();
        Err(slatedb::Error::closed(closed, reason).into())
    }
}

/// End the claims and the background tasks of `core` and wake each wait once
/// the store reports a close reason: a fence, a close of [`Queue::close`] or of
/// [`end_after_panic`], or a failure of SlateDB. A close sets the reason before
/// its final flush, so this ends the queue during that flush. Returns without
/// effect when `shutdown` is signalled first.
///
/// [`Queue::close`]: crate::Queue::close
pub(crate) async fn watch_store_close(core: Arc<QueueCore>, shutdown: Shutdown) {
    let mut status = core.db.subscribe();
    let reason = tokio::select! {
        // A close that precedes the shutdown signal is still applied.
        biased;
        status = status.wait_for(|s| s.close_reason.is_some()) => match status {
            Ok(status) => status.close_reason,
            Err(_) => return,
        },
        _ = shutdown.signalled() => return,
    };
    match reason {
        Some(CloseReason::Clean) => debug!("store closed; in-flight claims are lost"),
        Some(CloseReason::Fenced) => {
            warn!("another process opened this store as its writer; in-flight claims are lost")
        }
        other => error!("store closed ({other:?}); in-flight claims are lost"),
    }
    core.closed.cancel();
    core.lease_registry.close();
    core.completion_waiters.wake_all();
}

/// Close the store after a panic of a task that applies the consequences of the
/// commits. The close sets its reason before its final flush, so the store
/// refuses each later write at once and [`watch_store_close`] ends the queue
/// during the flush, which lasts as long as an outage of the store. The flush
/// keeps each commit that the store applied.
///
/// After a panic of the committer, a write in flight can report an unknown
/// outcome although the final flush makes it durable.
pub(crate) async fn end_after_panic(db: &Db) {
    if let Err(e) = db.close().await {
        error!("the close of the store after a panic failed: {e}");
    }
}
