use std::time::Duration;

use thiserror::Error;

use crate::keys::RunId;

/// Errors returned by the runtime's submission and worker paths.
#[derive(Debug, Error)]
pub enum Error {
    /// A step job is missing the [`crate::HEADER_RUN_ID`] or the
    /// [`crate::HEADER_STEP`] header, and the field contains the name of that
    /// header. Permanent: a misconfigured job will not become valid on retry.
    #[error("step job is missing header `{0}`")]
    MissingHeader(&'static str),

    /// A step job's [`crate::HEADER_STEP`] header is not a valid `u32`.
    /// Permanent: the header value does not change across retries.
    #[error("step job has invalid `{header}` header `{value}`")]
    InvalidStepHeader {
        /// Header name.
        header: &'static str,
        /// Offending value.
        value: String,
    },

    /// A header of a submission, or of an enqueue among the effects of a
    /// caller, starts with the reserved `workflow.*` prefix. The runtime owns
    /// that prefix. A caller must use another key.
    #[error("header `{0}` uses the reserved `workflow.*` prefix")]
    ReservedHeader(String),

    /// A run id or group id is empty, longer than [`crate::MAX_RUN_ID_LEN`]
    /// bytes or contains a character outside `[A-Za-z0-9_-]`. See
    /// [`crate::RunId`].
    #[error("invalid run id `{run_id}`: {reason}")]
    InvalidRunId {
        /// The rejected run id.
        run_id: String,
        /// Which rule the run id broke.
        reason: &'static str,
    },

    /// A re-submission of `run_id` contained `spec.input` bytes that differ
    /// from the original submission's: the run is active, or it terminated and
    /// its terminal record is retained. Reusing a `run_id` with new input is
    /// treated as a programmer error: a new run requires a fresh `run_id`.
    #[error("run `{0}` exists with a different input; pick a fresh run_id")]
    InputMismatch(RunId),

    /// The durable records of a run disagree with one another. The runtime
    /// writes and deletes them together, so the error reports a store the
    /// runtime did not write.
    #[error("run `{0}` has inconsistent durable state")]
    InconsistentRunState(RunId),

    /// An enqueue among the effects of a caller targets the queue of the
    /// runtime. The runtime owns that queue, and a job reaches it through a
    /// submission.
    #[error("enqueue targets the reserved queue `{0}` of the runtime")]
    ReservedQueue(String),

    /// A caller KV key passed via [`crate::RunSpec::effects`] or staged through
    /// an [`crate::EffectsHandle`] or a [`crate::TerminalEffects`] starts with
    /// the reserved `workflow/` prefix. The runtime owns that prefix. A caller
    /// must use another key.
    #[error("kv key `{0}` uses the reserved `workflow/` prefix")]
    ReservedKvKey(String),

    /// A count changed through [`crate::RunSpec::effects`] starts with the
    /// reserved `workflow/` prefix. The runtime owns the counts with that
    /// prefix. A caller must use another name.
    #[error("count `{0}` uses the reserved `workflow/` prefix")]
    ReservedCountName(String),

    /// A submission named an [`crate::Owner`] whose step has returned or lost
    /// its claim. A submission with an owner must happen during the owner's
    /// step.
    #[error("the step of owner run `{0}` has ended")]
    OwnerStepEnded(RunId),

    /// A submission named an [`crate::Owner`] of a runtime over another
    /// [`taquba::Queue`], or of [`crate::Delivery::detached`]. The owned
    /// runtime must share the owner's queue to read the owner's record.
    #[error("owner run `{0}` belongs to another queue")]
    OwnerOfAnotherQueue(RunId),

    /// [`crate::RunSpec::effects`] contains a [`taquba::KvCompare`], a
    /// [`taquba::CountCompare`] or a [`taquba::JobCompare`]. A failed compare
    /// reruns a step, which the runtime does not define for the effects of a
    /// caller.
    #[error("the effects of a run spec contain a compare")]
    CompareInEffects,

    /// A key was staged through an [`crate::EffectsHandle`] for both a write
    /// and a delete within one step. The combination does not have a defined
    /// order in the settlement transaction and is rejected when the second
    /// operation is staged.
    #[error("kv key `{0}` is staged for both a write and a delete")]
    ConflictingKvEffect(String),

    /// An effect was staged through an [`crate::EffectsHandle`] or
    /// [`crate::TerminalEffects`] clone after its delivery returned. Effects
    /// are collected when the runner or hook returns. An effect staged after
    /// that point cannot join the settlement.
    #[error("the effects handle is sealed; its delivery has returned")]
    EffectsSealed,

    /// Underlying error from a Taquba queue operation.
    #[error(transparent)]
    Queue(#[from] taquba::Error),

    /// Reading or writing a blob in object storage failed.
    #[error("object store error: {0}")]
    Store(#[from] taquba::object_store::Error),

    /// Serializing a value for workflow storage failed.
    #[error("serialization error: {0}")]
    Serialization(#[from] rmp_serde::encode::Error),

    /// Deserializing a stored value, a typed input or a typed output failed.
    #[error("deserialization error: {0}")]
    Deserialization(#[from] rmp_serde::decode::Error),

    /// A wait named a run that the runtime does not have a record of: the run
    /// was never submitted, or it terminated and its record was not retained.
    #[error("run `{0}` not found")]
    RunNotFound(RunId),

    /// A group operation waited on a member of the manifest that was not
    /// submitted. [`RunGroup::resume`](crate::RunGroup::resume) submits it.
    #[error("member `{key}` of group `{group_id}` was not submitted")]
    MemberNotSubmitted {
        /// The group id.
        group_id: RunId,
        /// The member's key.
        key: String,
    },

    /// A read of one member named a key outside the group's manifest.
    #[error("group `{group_id}` has no member `{key}`")]
    MemberNotFound {
        /// The group id.
        group_id: RunId,
        /// The key.
        key: String,
    },

    /// Two members of one group have the same key.
    #[error("duplicate member key `{0}` in group")]
    DuplicateMemberKey(String),

    /// A submission to an existing group supplied a different member set than
    /// the group's manifest.
    #[error("group `{0}` exists with a different member set")]
    GroupMismatch(RunId),

    /// A group operation or a [`Trigger::OnGroup`](crate::Trigger::OnGroup)
    /// named a group without a record, or without the manifest that its record
    /// identifies.
    #[error("group `{0}` not found")]
    GroupNotFound(RunId),

    /// [`RunGroup::forget`](crate::RunGroup::forget) was called for a group
    /// with an active member.
    #[error("group `{0}` has an active member")]
    GroupActive(RunId),

    /// A group submission set [`RunOptions::owner`](crate::RunOptions::owner).
    /// The owner of a group is part of its identity, so an owned group must
    /// come from [`WorkflowRuntime::owned_group`](crate::WorkflowRuntime::owned_group),
    /// whose submission sets the owner of the members.
    #[error("the submission of group `{0}` sets an owner in its options")]
    OwnerInGroupOptions(RunId),

    /// The queue of [`crate::WorkflowRuntimeBuilder::control_queue`] breaks a
    /// requirement of a control queue.
    #[error("invalid control queue `{queue}`: {reason}")]
    InvalidControlQueue {
        /// The rejected control queue.
        queue: String,
        /// The requirement that the queue breaks.
        reason: ControlQueueError,
    },
}

/// The requirement of a control queue that a queue breaks: the reason of
/// [`Error::InvalidControlQueue`]. `retention` is the
/// [`taquba::InboxOptions::record_retention`] of the inbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ControlQueueError {
    /// The queue is the queue name of the runtime.
    #[error("is the runtime's queue")]
    RuntimeQueue,
    /// The inbox of the queue does not accept the queue.
    #[error("is outside the inbox allow-list")]
    NotAccepted,
    /// The queue keeps its done jobs for less than `retention`, or deletes
    /// them.
    #[error("must keep done jobs for at least {retention:?}")]
    DoneJobsNotKept {
        /// The record retention of the inbox.
        retention: Duration,
    },
    /// The queue keeps its dead jobs for less than `retention`.
    #[error("must keep dead jobs for at least {retention:?}")]
    DeadRetentionShort {
        /// The record retention of the inbox.
        retention: Duration,
    },
}

impl Error {
    /// True if retrying the operation will not change the outcome. A permanent
    /// error calls for a fast failure, such as a dead-lettered step or a
    /// submission marked as failed, without a backoff and retry.
    ///
    /// [`Self::Queue`] delegates to [`taquba::Error::is_permanent`].
    pub fn is_permanent(&self) -> bool {
        match self {
            Self::MissingHeader(_)
            | Self::InvalidStepHeader { .. }
            | Self::ReservedHeader(_)
            | Self::InvalidRunId { .. }
            | Self::InputMismatch(_)
            | Self::InconsistentRunState(_)
            | Self::ReservedKvKey(_)
            | Self::ReservedCountName(_)
            | Self::CompareInEffects
            | Self::OwnerStepEnded(_)
            | Self::OwnerOfAnotherQueue(_)
            | Self::ReservedQueue(_)
            | Self::ConflictingKvEffect(_)
            | Self::EffectsSealed
            | Self::Serialization(_)
            | Self::Deserialization(_)
            | Self::RunNotFound(_)
            | Self::MemberNotSubmitted { .. }
            | Self::MemberNotFound { .. }
            | Self::DuplicateMemberKey(_)
            | Self::GroupMismatch(_)
            | Self::GroupNotFound(_)
            | Self::OwnerInGroupOptions(_)
            | Self::InvalidControlQueue { .. } => true,
            Self::Queue(e) => e.is_permanent(),
            Self::Store(_) | Self::GroupActive(_) => false,
        }
    }
}

/// The worker error reporting `err` from a step's delivery: a
/// [`taquba::PermanentFailure`] (which dead-letters the step) for a permanent
/// error and a retrying error otherwise.
pub(crate) fn worker_error(err: impl Into<Error>) -> taquba::WorkerError {
    crate::runner::StepError::from(err.into()).into_worker_error()
}

/// Result alias used throughout the crate.
pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::rid;

    struct BadSerialize;

    impl serde::Serialize for BadSerialize {
        fn serialize<S>(&self, _serializer: S) -> std::result::Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            Err(serde::ser::Error::custom("serialization failed"))
        }
    }

    #[test]
    fn is_permanent_classifies_every_variant() {
        let store_err = taquba::object_store::Error::NotFound {
            path: "x".into(),
            source: "missing".into(),
        };
        for (error, permanent) in [
            (Error::MissingHeader("workflow.run_id"), true),
            (
                Error::InvalidStepHeader {
                    header: "workflow.step",
                    value: "not-a-u32".into(),
                },
                true,
            ),
            (Error::ReservedHeader("workflow.foo".into()), true),
            (
                Error::InvalidRunId {
                    run_id: String::new(),
                    reason: "run id must not be empty",
                },
                true,
            ),
            (Error::InputMismatch(rid("run-1")), true),
            (Error::InconsistentRunState(rid("run-1")), true),
            (Error::ReservedKvKey("workflow/x".into()), true),
            (Error::ReservedCountName("workflow/x".into()), true),
            (Error::CompareInEffects, true),
            (Error::OwnerStepEnded(rid("owner")), true),
            (Error::OwnerOfAnotherQueue(rid("owner")), true),
            (Error::ReservedQueue("workflow-steps".into()), true),
            (Error::ConflictingKvEffect("k".into()), true),
            (Error::EffectsSealed, true),
            (
                Error::Queue(taquba::Error::JobNotFound("job-1".into())),
                true,
            ),
            (Error::Queue(taquba::Error::InvalidState), true),
            (
                Error::Queue(taquba::Error::KvValueTooLarge { size: 10, max: 5 }),
                true,
            ),
            (
                Error::Queue(taquba::Error::StoreNotInitialized { path: "x".into() }),
                false,
            ),
            (Error::Store(store_err), false),
            (
                Error::Serialization(rmp_serde::to_vec_named(&BadSerialize).unwrap_err()),
                true,
            ),
            (crate::durable::decode::<u32>(b"").unwrap_err(), true),
            (Error::DuplicateMemberKey("k".into()), true),
            (Error::GroupMismatch(rid("b")), true),
            (Error::GroupNotFound(rid("b")), true),
            (Error::GroupActive(rid("b")), false),
            (Error::OwnerInGroupOptions(rid("b")), true),
            (Error::RunNotFound(rid("run-1")), true),
            (
                Error::InvalidControlQueue {
                    queue: "control".into(),
                    reason: ControlQueueError::NotAccepted,
                },
                true,
            ),
            (
                Error::MemberNotSubmitted {
                    group_id: rid("b"),
                    key: "k".into(),
                },
                true,
            ),
            (
                Error::MemberNotFound {
                    group_id: rid("b"),
                    key: "k".into(),
                },
                true,
            ),
        ] {
            assert_eq!(error.is_permanent(), permanent, "{error}");
        }
    }
}
