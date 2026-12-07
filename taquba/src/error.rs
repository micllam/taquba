use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Errors returned by Taquba's public API.
#[derive(Debug, Error)]
pub enum Error {
    /// The underlying [SlateDB] storage layer reported a failure, such as a
    /// failed transaction commit or an object-store I/O error.
    ///
    /// [SlateDB]: https://github.com/slatedb/slatedb
    #[error("storage error: {0}")]
    Storage(#[source] slatedb::Error),

    /// The queue has ended at its close, a fence by a second writer or a panic
    /// of one of its tasks, so every later call on it fails. A
    /// [`crate::QueueReader`] reports it after its close, and
    /// [`crate::Queue::open`] when a concurrent open fences it. A write that
    /// fails with it has an unknown outcome: the final flush of the store can
    /// still make the write durable, and the next open reads it.
    ///
    /// SlateDB also closes the store at a failure, such as a write of its
    /// write-ahead log that fails with an error that SlateDB does not retry, or
    /// a manifest that does not decode. A write awaiting its flush then reports
    /// [`Self::QueueEnded`], and so do [`crate::Queue::claim`],
    /// [`crate::Queue::claim_batch`] and [`crate::Queue::claim_with_wait`] once
    /// the queue has ended. A call that reaches the store reports
    /// [`Self::Storage`] with the error of that failure, because SlateDB
    /// returns that error from each later call.
    #[error("the queue has ended")]
    QueueEnded,

    /// Failed to decode a job record read back from the store. Usually means
    /// the on-disk schema is from an incompatible Taquba version.
    #[error("deserialization error: {0}")]
    Deserialization(#[from] rmp_serde::decode::Error),

    /// A job lookup by ID found no matching record.
    #[error("job not found: {0}")]
    JobNotFound(String),

    /// An operation was issued against a job in the wrong state, for example
    /// `requeue_dead_job` on a record that is not in the dead state. Settlement
    /// cannot report this: it takes a `Claim`, so a record read through
    /// `get_job` or `list_jobs` cannot be settled at all.
    #[error("job is not in the expected state")]
    InvalidState,

    /// A settlement or lease operation found no claim under the record it was
    /// given: the lease expired and the reaper requeued the job, the job was
    /// settled already or the queue ended. Retrying with the same record cannot
    /// succeed, and a redelivered attempt settles the job. A record taken
    /// before a lease renewal is not stale, because the renewal leaves the
    /// claim id unchanged.
    #[error("job claim is no longer held")]
    ClaimLost,

    /// A lease renewal was refused because cancellation of the job was
    /// requested. The claim is still held and settleable. With renewal refused,
    /// the lease expires unless the delivery settles first.
    #[error("job cancellation has been requested")]
    CancelRequested,

    /// A [`crate::SettlementEffects`] value includes the same key in both
    /// `kv_writes` and `kv_deletes`. The effects are rejected before the
    /// settlement transaction begins.
    #[error("kv key {key:?} is both written and deleted by one settlement")]
    ConflictingKvEffect {
        /// The key named on both sides.
        key: Vec<u8>,
    },

    /// A [`crate::KvCompare`] of a [`crate::SettlementEffects`] value did not
    /// match the stored state, so neither the settlement nor its effects
    /// committed. The state can match on a later attempt.
    #[error("kv key {key:?} does not match the compare of the settlement")]
    KvCompareFailed {
        /// The compared key.
        key: Vec<u8>,
    },

    /// A [`crate::CountCompare`] of a [`crate::SettlementEffects`] did not
    /// match the count, so neither the settlement nor its effects committed.
    /// The count can match on a later attempt.
    #[error("count {name:?} does not match the compare of the settlement")]
    CountCompareFailed {
        /// The compared count.
        name: String,
    },

    /// A value written to the user KV namespace exceeded the configured maximum
    /// size. The cap is enforced at the API boundary to keep bulk payload out
    /// of the LSM tree. Store large blobs in the underlying object store and
    /// put only the pointer in KV. See [`crate::MAX_KV_VALUE_SIZE`].
    #[error("kv value too large: {size} bytes (max {max})")]
    KvValueTooLarge {
        /// The value size that was rejected.
        size: usize,
        /// The configured maximum.
        max: usize,
    },

    /// A caller-supplied [`crate::EnqueueOptions::id_override`] or inbox entry
    /// id is outside its form. It is rejected before any state is written.
    #[error("invalid id `{id}`: {reason}")]
    InvalidId {
        /// The id that was rejected.
        id: String,
        /// The rule that the id breaks.
        reason: FormError,
    },

    /// A caller-supplied [`crate::EnqueueOptions::id_override`] matched an
    /// existing indexed job id. Duplicate caller-supplied ids are rejected
    /// before any queue state or user KV writes are applied.
    #[error("duplicate job id `{id}`")]
    DuplicateJobId {
        /// The duplicate id that was rejected.
        id: String,
    },

    /// An enqueue set [`crate::EnqueueOptions::signal_wait`] without a
    /// `run_at`. The enqueue is rejected before any state is written.
    #[error("a signal wait requires run_at")]
    SignalWaitWithoutRunAt,

    /// An enqueue set [`crate::EnqueueOptions::count_wait`] without a `run_at`.
    /// The enqueue is rejected before any state is written.
    #[error("a count wait requires run_at")]
    CountWaitWithoutRunAt,

    /// An enqueue set [`crate::EnqueueOptions::count_wait`] for a count whose
    /// waiting job is still waiting. The enqueue is rejected before any state
    /// is written.
    #[error("the count `{count}` has the waiting job `{waiter}`")]
    CountWaiterExists {
        /// The name of the count.
        count: String,
        /// The id of the job waiting for the count.
        waiter: String,
    },

    /// A queue name is outside the form of [`crate::QueueName`]. It is rejected
    /// at the API boundary before any state is written.
    #[error("invalid queue name `{queue}`: {reason}")]
    InvalidQueueName {
        /// The rejected queue name.
        queue: String,
        /// The rule that the name breaks.
        reason: FormError,
    },

    /// The payload object store reported a failure while writing, reading or
    /// deleting an offloaded payload. See
    /// [`crate::OpenOptions::payload_offload_threshold`].
    #[error("payload store error: {0}")]
    PayloadStore(#[from] slatedb::object_store::Error),

    /// An offloaded payload object was absent when
    /// [`QueueView::payload`](crate::QueueView::payload) tried to fetch it. On
    /// the writing [`crate::Queue`], the record still has the object's name, so
    /// the error reports an external deletion of the payload object. Through a
    /// [`crate::QueueReader`] the error also reports a removed job: a job
    /// removal deletes the payload object after its record, so a reader whose
    /// lagging view still contains the record can find the object gone. A read
    /// of the record after the view advances past the removal returns `None`.
    #[error("offloaded payload missing for job `{id}`")]
    PayloadMissing {
        /// The job whose payload object was absent.
        id: String,
    },

    /// [`crate::QueueReader::open`] found no store at the path: the open failed
    /// on the missing manifest and the path contains zero objects, so no writer
    /// ever created the store there. A store whose path contains objects but
    /// whose manifest cannot be read reports [`Self::Storage`].
    #[error("no store exists at `{path}`")]
    StoreNotInitialized {
        /// The empty store path.
        path: String,
    },

    /// [`crate::open_url`] could not open a store from the URL.
    #[error("invalid store URL `{url}`: {source}")]
    InvalidStoreUrl {
        /// The URL as passed.
        url: String,
        /// Why the URL was rejected.
        #[source]
        source: StoreUrlError,
    },

    /// The inbox object store reported a failure while listing, reading,
    /// writing or deleting an entry. See [`crate::OpenOptions::inbox`].
    #[error("inbox store error: {0}")]
    InboxStore(#[source] slatedb::object_store::Error),

    /// The custom path of the inbox, in the object store of the queue, is the
    /// path of the queue or a path inside it.
    #[error("inbox path `{path}` overlaps the queue's path `{queue_path}`")]
    InboxPathWithinQueue {
        /// The path of the inbox.
        path: String,
        /// The path of the queue.
        queue_path: String,
    },
}

/// A closed store ends the queue, so its error is the end of the queue.
impl From<slatedb::Error> for Error {
    fn from(error: slatedb::Error) -> Self {
        match error.kind() {
            slatedb::ErrorKind::Closed(_) => Self::QueueEnded,
            _ => Self::Storage(error),
        }
    }
}

/// The cause of an [`Error::InvalidStoreUrl`].
#[derive(Debug, Error)]
pub enum StoreUrlError {
    /// The URL does not parse.
    #[error("{0}")]
    Url(#[source] url::ParseError),
    /// The object store rejected the URL: its scheme is unknown or requires a
    /// backend feature that is not enabled, or the provider rejected an option.
    #[error("{0}")]
    Store(#[source] slatedb::object_store::Error),
}

/// The rule of a name or an id that a value breaks: the reason of
/// [`Error::InvalidQueueName`] and [`Error::InvalidId`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error, Serialize, Deserialize)]
pub enum FormError {
    /// The value is empty.
    #[error("must not be empty")]
    Empty,
    /// The value is longer than `max` bytes.
    #[error("exceeds the maximum length of {max} bytes")]
    TooLong {
        /// The maximum length in bytes.
        max: usize,
    },
    /// The first character is outside the characters that may start the value.
    #[error("starts with {character:?}")]
    InvalidStart {
        /// The first character.
        character: char,
    },
    /// A character is outside the characters of the form.
    #[error("contains {character:?}")]
    InvalidCharacter {
        /// The first character outside the form.
        character: char,
    },
}

/// The form of a name or an id: a maximum length in bytes, the test of the
/// characters that may start it and the test of the characters it may contain.
pub(crate) struct Form {
    pub(crate) max: usize,
    pub(crate) start: Option<fn(char) -> bool>,
    pub(crate) characters: fn(char) -> bool,
}

impl Form {
    /// The form of an id of up to `max` bytes of `[A-Za-z0-9_-]`.
    pub(crate) const fn id(max: usize) -> Self {
        Self {
            max,
            start: None,
            characters: |c| c.is_ascii_alphanumeric() || "_-".contains(c),
        }
    }

    /// The first rule of the form that `value` breaks, in the order of the
    /// variants of [`FormError`].
    pub(crate) fn check(&self, value: &str) -> std::result::Result<(), FormError> {
        let Some(first) = value.chars().next() else {
            return Err(FormError::Empty);
        };
        if value.len() > self.max {
            return Err(FormError::TooLong { max: self.max });
        }
        if let Some(start) = self.start
            && !start(first)
        {
            return Err(FormError::InvalidStart { character: first });
        }
        match value.chars().find(|&c| !(self.characters)(c)) {
            Some(character) => Err(FormError::InvalidCharacter { character }),
            None => Ok(()),
        }
    }
}

impl Error {
    /// True if retrying the operation will not change the outcome, and a
    /// backoff before a retry does not help.
    ///
    /// [`Self::Storage`] is conservatively treated as transient, as is
    /// [`Self::StoreNotInitialized`]: a health check racing the first
    /// deployment observes it until the writer creates the store, and a later
    /// retry can succeed. [`Self::QueueEnded`] is permanent, because an ended
    /// queue does not run again. The remaining variants report incorrect usage
    /// or malformed data, which retrying cannot change.
    pub fn is_permanent(&self) -> bool {
        match self {
            Self::QueueEnded
            | Self::Deserialization(_)
            | Self::JobNotFound(_)
            | Self::InvalidState
            | Self::ClaimLost
            | Self::CancelRequested
            | Self::KvValueTooLarge { .. }
            | Self::ConflictingKvEffect { .. }
            | Self::InvalidId { .. }
            | Self::DuplicateJobId { .. }
            | Self::SignalWaitWithoutRunAt
            | Self::CountWaitWithoutRunAt
            | Self::CountWaiterExists { .. }
            | Self::InvalidQueueName { .. }
            | Self::PayloadMissing { .. }
            | Self::InvalidStoreUrl { .. }
            | Self::InboxPathWithinQueue { .. } => true,
            Self::Storage(_)
            | Self::KvCompareFailed { .. }
            | Self::CountCompareFailed { .. }
            | Self::PayloadStore(_)
            | Self::StoreNotInitialized { .. }
            | Self::InboxStore(_) => false,
        }
    }
}

/// Convenience alias for `Result<T, Error>` returned throughout the crate.
pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_shape_and_state_variants_are_permanent() {
        assert!(Error::QueueEnded.is_permanent());
        assert!(Error::JobNotFound("job-1".into()).is_permanent());
        assert!(Error::InvalidState.is_permanent());
        assert!(Error::ClaimLost.is_permanent());
        assert!(Error::CancelRequested.is_permanent());
        assert!(Error::KvValueTooLarge { size: 10, max: 5 }.is_permanent());
        assert!(Error::ConflictingKvEffect { key: b"k".to_vec() }.is_permanent());
        assert!(
            Error::InvalidId {
                id: "bad:id".into(),
                reason: FormError::Empty,
            }
            .is_permanent()
        );
        assert!(Error::DuplicateJobId { id: "job-1".into() }.is_permanent());
        assert!(Error::SignalWaitWithoutRunAt.is_permanent());
        assert!(Error::CountWaitWithoutRunAt.is_permanent());
        assert!(
            Error::CountWaiterExists {
                count: "batch".into(),
                waiter: "job-1".into(),
            }
            .is_permanent()
        );
        assert!(
            Error::InvalidStoreUrl {
                url: "x".into(),
                source: StoreUrlError::Url(url::ParseError::EmptyHost),
            }
            .is_permanent()
        );
    }

    #[test]
    fn a_storage_error_has_the_error_of_slatedb_as_its_source() {
        let error = Error::from(slatedb::Error::unavailable("down".into()));
        assert!(std::error::Error::source(&error).is_some());
    }

    #[test]
    fn a_closed_store_is_the_end_of_the_queue() {
        let closed = slatedb::Error::closed("closed".into(), slatedb::CloseReason::Fenced);
        assert!(matches!(Error::from(closed), Error::QueueEnded));
    }
}
