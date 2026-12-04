//! The committer: the task that commits each write of the queue and applies the
//! consequences of the commit. No other code of the queue writes to the store.
//!
//! A write is a [`Txn`] that its caller staged, or a batch of puts and deletes
//! without reads. The caller sends it to the committer through a bounded
//! channel. The committer takes one request at a time. It commits the write,
//! applies the notes of a transaction, enters its durable effects in the
//! [`DurableLog`](crate::durable_log::DurableLog) and replies. The consequences
//! of the commits therefore apply in commit order, and a caller that is dropped
//! after its request is taken does not lose them.
//!
//! The committer does not wait for the WAL flush of a commit, and the caller of
//! an awaited commit waits for its [`Flush`](crate::txn::Flush) after the
//! reply. A commit still waits in the backpressure of SlateDB while its write
//! buffers are full.
//!
//! A request whose caller has gone before the committer takes it is dropped
//! without a commit. A caller that is waiting for room in the channel has not
//! sent its request: its drop leaves the store unchanged and the payload
//! objects that it offloaded in the payload store. The committer passes the
//! payload objects of a request to the durable task for deletion when the
//! caller has gone and the store has not applied the transaction.
//!
//! A panic of a commit or of its consequences can leave a commit in the store
//! without its notes in the process state. The committer then fails each queued
//! request and closes the store, and the next open rebuilds the process state
//! from the store.

use std::any::Any;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::FutureExt;
use slatedb::{CloseReason, WriteBatch};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Span, error};

use crate::background::Shutdown;
use crate::error::{Error, Result};
use crate::queue_core::QueueCore;
use crate::txn::{Commit, Txn};

/// The bound on the writes that are waiting for the committer. A caller beyond
/// the bound waits to send its request.
const QUEUED_COMMITS: usize = 256;

/// The proof that its holder is running in the committer, which alone applies
/// the consequences of a commit. Only the committer creates it.
pub(crate) struct AtCommit(());

#[cfg(test)]
impl AtCommit {
    pub(crate) fn for_test() -> Self {
        AtCommit(())
    }
}

/// A write that the committer commits.
#[expect(
    clippy::large_enum_variant,
    reason = "a write lives for one commit, and a boxed transaction adds an allocation to each"
)]
pub(crate) enum Write {
    /// A transaction that its caller staged.
    Txn(Txn),
    /// Puts and deletes without reads. A batch commits without a snapshot and
    /// never conflicts. SlateDB checks its keys against the transactions that
    /// commit after it.
    Batch(WriteBatch),
}

impl Write {
    /// The payload objects that the write makes live.
    fn offloaded(&self) -> &[String] {
        match self {
            Write::Txn(txn) => txn.offloaded(),
            Write::Batch(_) => &[],
        }
    }
}

struct Request {
    write: Write,
    reply: oneshot::Sender<Result<Commit>>,
    span: Span,
}

/// The handle of the committer, which sends it the writes to commit.
pub(crate) struct Committer {
    requests: mpsc::Sender<Request>,
    /// Fired by [`Self::close`]. The committer then refuses new requests and
    /// ends after the queued ones.
    closing: CancellationToken,
    #[cfg(test)]
    counts: Arc<Counts>,
}

/// The counts of the requests that the committer has taken and has ended.
#[cfg(test)]
#[derive(Default)]
struct Counts {
    taken: AtomicUsize,
    ended: AtomicUsize,
}

/// The receiving half of a [`Committer`], which [`run`] consumes.
pub(crate) struct Requests {
    requests: mpsc::Receiver<Request>,
    closing: CancellationToken,
    #[cfg(test)]
    counts: Arc<Counts>,
}

impl Committer {
    pub(crate) fn new() -> (Self, Requests) {
        let (sender, receiver) = mpsc::channel(QUEUED_COMMITS);
        let closing = CancellationToken::new();
        #[cfg(test)]
        let counts = Arc::new(Counts::default());
        let committer = Self {
            requests: sender,
            closing: closing.clone(),
            #[cfg(test)]
            counts: counts.clone(),
        };
        let requests = Requests {
            requests: receiver,
            closing,
            #[cfg(test)]
            counts,
        };
        (committer, requests)
    }

    /// Commit `write` in the committer and return the outcome. An error means
    /// that the store did not apply the write.
    pub(crate) async fn commit(&self, write: Write) -> Result<Commit> {
        let (reply, outcome) = oneshot::channel();
        let request = Request {
            write,
            reply,
            span: Span::current(),
        };
        if self.requests.send(request).await.is_err() {
            return Err(ended(CloseReason::Clean));
        }
        match outcome.await {
            Ok(outcome) => outcome,
            // The committer ended with the queue, during the commit or before
            // it.
            Err(_) => Ok(Commit::Unknown(ended(CloseReason::Clean))),
        }
    }

    /// Refuse new requests. The committer ends after the queued ones.
    pub(crate) fn close(&self) {
        self.closing.cancel();
    }

    /// The count of requests that the committer has taken.
    #[cfg(test)]
    pub(crate) fn taken(&self) -> usize {
        self.counts.taken.load(Ordering::SeqCst)
    }

    /// The count of requests that are waiting in the channel.
    #[cfg(test)]
    pub(crate) fn queued(&self) -> usize {
        self.requests.max_capacity() - self.requests.capacity()
    }

    /// Whether no request is waiting in the channel or running in the
    /// committer.
    #[cfg(test)]
    pub(crate) fn is_idle(&self) -> bool {
        self.queued() == 0 && self.taken() == self.counts.ended.load(Ordering::SeqCst)
    }
}

fn ended(reason: CloseReason) -> Error {
    let message = match reason {
        CloseReason::Panic => "the committer of the queue panicked",
        _ => "the queue ended before the commit",
    };
    slatedb::Error::closed(message.to_string(), reason).into()
}

/// Commit each request of `requests` in turn, and apply its consequences. Ends
/// at once at `shutdown`, which a drop of the queue signals, as a crash does.
/// Ends after the queued requests once [`Committer::close`] is called.
pub(crate) async fn run(core: Arc<QueueCore>, mut requests: Requests, shutdown: Shutdown) {
    let at_commit = &AtCommit(());
    let mut closing = Some(requests.closing.clone());
    loop {
        let request = tokio::select! {
            biased;
            _ = shutdown.signalled() => return,
            _ = wait(&closing) => {
                closing = None;
                requests.requests.close();
                continue;
            }
            request = requests.requests.recv() => match request {
                Some(request) => request,
                None => return,
            },
        };
        let Request { write, reply, span } = request;
        // The caller has gone, and nothing is committed for it.
        if reply.is_closed() {
            core.durable.delete_unused(write.offloaded().to_vec());
            continue;
        }
        #[cfg(test)]
        requests.counts.taken.fetch_add(1, Ordering::SeqCst);
        let offloaded = write.offloaded().to_vec();
        let commit = async {
            match write {
                Write::Txn(txn) => core.commit_txn(at_commit, txn).await,
                Write::Batch(batch) => core.commit_batch(at_commit, batch).await,
            }
        };
        let commit = AssertUnwindSafe(commit.instrument(span));
        let outcome = tokio::select! {
            biased;
            _ = shutdown.signalled() => return,
            outcome = commit.catch_unwind() => outcome,
        };
        #[cfg(test)]
        requests.counts.ended.fetch_add(1, Ordering::SeqCst);
        match outcome {
            Ok(outcome) => {
                let applied = matches!(outcome, Ok(Commit::Committed(_) | Commit::Unknown(_)));
                // A caller that has gone cannot retry the transaction or delete
                // the objects of its records.
                if reply.send(outcome).is_err() && !applied {
                    core.durable.delete_unused(offloaded);
                }
            }
            Err(panic) => {
                error!("the committer panicked: {}", message(&*panic));
                let _ = reply.send(Ok(Commit::Unknown(ended(CloseReason::Panic))));
                fail(&core, requests).await;
                return;
            }
        }
    }
}

async fn wait(closing: &Option<CancellationToken>) {
    match closing {
        Some(closing) => closing.cancelled().await,
        None => std::future::pending().await,
    }
}

/// End the queue after a panic of the committer: fail each queued request,
/// whose write is not committed, then close the store with
/// [`end_after_panic`](crate::queue_core::end_after_panic).
async fn fail(core: &QueueCore, mut requests: Requests) {
    requests.requests.close();
    while let Some(request) = requests.requests.recv().await {
        let _ = request.reply.send(Err(ended(CloseReason::Panic)));
    }
    crate::queue_core::end_after_panic(&core.db).await;
}

/// The message of a panic payload.
pub(crate) fn message(panic: &(dyn Any + Send)) -> &str {
    if let Some(message) = panic.downcast_ref::<&str>() {
        message
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message
    } else {
        "a panic without a message"
    }
}
