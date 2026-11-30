use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::codec::encode;
use crate::keys::{
    KeyTag, QueueName, claimed_key, dead_key, done_key, parse_claim_id, pending_key, scheduled_key,
};

/// A single job stored in a Taquba queue.
///
/// Returned by [`Queue::claim`](crate::Queue::claim),
/// [`QueueView::get_job`](crate::QueueView::get_job),
/// [`QueueView::dead_jobs`](crate::QueueView::dead_jobs) and the worker trait.
/// Mostly read-only from the caller's perspective. Fields are mutated by Taquba
/// as the job moves through its lifecycle (see [`JobStatus`]).
///
/// All timestamp fields (`enqueued_at`, `claimed_at`, `run_at`, `completed_at`,
/// `failed_at`) are wall-clock Unix timestamps in milliseconds.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobRecord {
    /// Unique [ULID](https://github.com/ulid/spec) assigned at enqueue time.
    /// Lexicographically sorted by enqueue time within the same millisecond.
    pub id: String,
    /// Logical queue this job belongs to.
    pub queue: QueueName,
    /// Application-defined payload, in the form the record stores it. Every
    /// read of a record returns this form, and
    /// [`QueueView::payload`](crate::QueueView::payload) reads the bytes of
    /// either form.
    pub payload: Payload,
    /// Optional string-keyed metadata stored alongside the payload. Useful for
    /// data that benefits from being separable from the opaque body, such as
    /// HTTP headers or a target URL for a webhook delivery, or a schedule name
    /// and nominal run time for a cron-style job. Set via
    /// [`EnqueueOptions::headers`](crate::EnqueueOptions::headers), and empty
    /// by default.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub headers: HashMap<String, String>,
    /// Current lifecycle state. Derived from the key space the record is read
    /// from, and the stored value does not contain a copy of it.
    #[serde(skip, default = "JobStatus::initial")]
    pub status: JobStatus,
    /// The id of the claim of a claimed record, which identifies a delivery.
    /// Derived from the key the record is read from, and `None` in every other
    /// state.
    #[serde(skip)]
    pub claim_id: Option<u64>,
    /// How many delivery attempts started so far. Incremented on each
    /// [`Queue::claim`](crate::Queue::claim).
    pub attempts: u32,
    /// Maximum delivery attempts before the job is dead-lettered. Defaults to
    /// the queue's configured value (see
    /// [`QueueConfig::max_attempts`](crate::QueueConfig)).
    pub max_attempts: u32,
    /// When the job was first enqueued. Preserved across
    /// [`Queue::requeue_dead_job`](crate::Queue::requeue_dead_job) so the
    /// original enqueue time persists across a re-fail cycle.
    pub enqueued_at: u64,
    /// When the most recent claim happened, if the job has ever been claimed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claimed_at: Option<u64>,
    /// Earliest time at which a scheduled job becomes claimable. `Some` only
    /// while `status == Scheduled`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_at: Option<u64>,
    /// The payload of the signal that ended the job's wait, set by
    /// [`Queue::signal`](crate::Queue::signal). `None` for a job that never
    /// waited and when the wait ended at its `run_at` or by
    /// [`Queue::wake_scheduled`](crate::Queue::wake_scheduled). A job receives
    /// at most one signal, and the payload persists across later transitions,
    /// so a worker observes it on every delivery of the job.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "serde_bytes")]
    pub signal: Option<Vec<u8>>,
    /// Whether the job is waiting for a signal, set from
    /// [`EnqueueOptions::signal_wait`](crate::EnqueueOptions::signal_wait).
    /// `true` only while the job is scheduled for its wait: a signal to the
    /// job's id moves it to pending with [`Self::signal`] set, and every
    /// transition out of the scheduled state clears the flag.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub signal_wait: bool,
    /// The name of the count the job is waiting for, set from
    /// [`EnqueueOptions::count_wait`](crate::EnqueueOptions::count_wait).
    /// `Some` only while the job is scheduled for its wait: the change that
    /// brings the count to zero moves the job to pending, and every transition
    /// out of the scheduled state clears the name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count_wait: Option<String>,
    /// Priority bucket. Lower numbers are claimed first. See
    /// [`PRIORITY_HIGH`](crate::PRIORITY_HIGH),
    /// [`PRIORITY_NORMAL`](crate::PRIORITY_NORMAL), and
    /// [`PRIORITY_LOW`](crate::PRIORITY_LOW).
    pub priority: u32,
    /// The most recent error message reported via
    /// [`Queue::nack`](crate::Queue::nack), or a Taquba-generated message such
    /// as `"lease expired"` when the reaper dead-letters a job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// Set when [`EnqueueOptions::dedup_key`](crate::EnqueueOptions::dedup_key)
    /// was supplied at enqueue. Cleared when the job is first claimed so the
    /// same key can be re-used for a new job after the current one starts
    /// processing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedup_key: Option<String>,
    /// When the job was successfully acked. `Some` only when the record was
    /// kept (see
    /// [`QueueConfig::keep_done_jobs`](crate::QueueConfig::keep_done_jobs)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<u64>,
    /// When the job entered the dead-letter state. Used by the background
    /// retention sweep to age out old dead jobs without depending on
    /// `enqueued_at` (which is stale after a requeue / re-fail cycle).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_at: Option<u64>,
    /// Whether [`Queue::cancel`](crate::Queue::cancel) was called while this
    /// job was `Claimed`. Persisted so that a re-claim after lease expiry
    /// surfaces a pre-cancelled [`Claim::cancel_token`], without a silent reset
    /// of the state.
    ///
    /// Workers do not read this directly. They observe cancellation through
    /// [`Claim::cancel_token`] or
    /// [`LeaseHandle::cancel_token`](crate::LeaseHandle::cancel_token).
    ///
    /// [`Claim::cancel_token`]: crate::Claim::cancel_token
    #[serde(default, skip_serializing_if = "is_false")]
    pub cancel_requested: bool,
}

impl JobRecord {
    /// Whether the current attempt is the job's last: a transient failure of it
    /// dead-letters the job, without a retry.
    pub fn is_last_attempt(&self) -> bool {
        self.attempts >= self.max_attempts
    }

    /// Construct a fresh record in the pending state with every other field at
    /// its initial value.
    pub(crate) fn new_pending(
        id: String,
        queue: QueueName,
        payload: Vec<u8>,
        max_attempts: u32,
        priority: u32,
        enqueued_at: u64,
    ) -> Self {
        JobRecord {
            id,
            queue,
            payload: Payload::Inline(payload),
            headers: HashMap::new(),
            status: JobStatus::Pending,
            claim_id: None,
            attempts: 0,
            max_attempts,
            enqueued_at,
            claimed_at: None,
            run_at: None,
            signal: None,
            signal_wait: false,
            count_wait: None,
            priority,
            last_error: None,
            dedup_key: None,
            completed_at: None,
            failed_at: None,
            cancel_requested: false,
        }
    }

    /// Decode a record stored under `key`. The key gives the record its state
    /// and, for a claimed record, its claim id. Fails with a decode error for a
    /// key outside the job-state key spaces.
    pub(crate) fn decode(key: &[u8], bytes: &[u8]) -> crate::error::Result<JobRecord> {
        let no_record = || {
            let message = format!("key {key:02x?} is not the key of a job record");
            rmp_serde::decode::Error::Syntax(message)
        };
        let status = KeyTag::of(key)
            .and_then(KeyTag::job_status)
            .ok_or_else(no_record)?;
        let mut job: JobRecord = rmp_serde::from_slice(bytes)?;
        job.status = status;
        if status == JobStatus::Claimed {
            job.claim_id = Some(parse_claim_id(key).ok_or_else(no_record)?);
        }
        Ok(job)
    }

    /// The key the record is stored under, in the key space of its state:
    /// [`Self::decode`] reads the state back from it. A scheduled record must
    /// have a `run_at`, a claimed record a `claim_id` and a done record a
    /// `completed_at`.
    pub(crate) fn stored_key(&self) -> Vec<u8> {
        let (queue, id) = (&self.queue, self.id.as_str());
        match self.status {
            JobStatus::Pending => pending_key(queue, self.priority, self.enqueued_at, id),
            JobStatus::Scheduled => {
                let run_at = self.run_at.expect("a scheduled record has a run_at");
                scheduled_key(queue, run_at, id)
            }
            JobStatus::Claimed => {
                let claim_id = self.claim_id.expect("a claimed record has a claim_id");
                claimed_key(queue, id, claim_id)
            }
            JobStatus::Done => {
                let completed_at = self.completed_at.expect("a done record has a completed_at");
                done_key(completed_at, queue, id)
            }
            JobStatus::Dead => dead_key(queue, id),
        }
    }

    /// Serialize the record in its stored form. Every record write serializes
    /// through this method.
    pub(crate) fn stored_bytes(&self) -> Vec<u8> {
        encode(self)
    }
}

fn is_false(v: &bool) -> bool {
    !*v
}

impl JobStatus {
    /// The state of a record before [`JobRecord::decode`] sets it.
    fn initial() -> JobStatus {
        JobStatus::Pending
    }
}

/// The payload of a [`JobRecord`], in the form the record stores it.
///
/// The queue offloads a payload above
/// [`OpenOptions::payload_offload_threshold`](crate::OpenOptions::payload_offload_threshold)
/// at enqueue, and the record of the job then contains the name of the payload
/// object without the bytes. A reader of the bytes must therefore match on the
/// form or call [`QueueView::payload`](crate::QueueView::payload):
///
/// ```
/// # fn bytes(job: &taquba::JobRecord) -> Option<&[u8]> {
/// job.payload.inline()
/// # }
/// ```
///
/// The field does not dereference to the bytes:
///
/// ```compile_fail,E0308
/// # fn bytes(job: &taquba::JobRecord) -> &[u8] {
/// &job.payload
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Payload {
    /// The bytes of a payload that the record contains.
    Inline(#[serde(with = "serde_bytes")] Vec<u8>),
    /// The name of the object of an offloaded payload in the payload object
    /// store. The queue writes the object at enqueue and deletes it with the
    /// record.
    Offloaded(String),
}

impl Payload {
    /// The bytes of an inline payload, or `None` for an offloaded payload.
    pub fn inline(&self) -> Option<&[u8]> {
        match self {
            Payload::Inline(bytes) => Some(bytes),
            Payload::Offloaded(_) => None,
        }
    }
}

/// The lifecycle state of a [`JobRecord`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum JobStatus {
    /// Waiting in the queue, ready to be claimed by the next worker.
    Pending,
    /// Waiting for its `run_at` time. Promoted to `Pending` by the background
    /// scheduler. Also used while a nacked job sits in the retry-backoff
    /// window.
    Scheduled,
    /// Held under a lease by a worker. Will be re-queued by the reaper if the
    /// lease expires before [`Queue::ack`](crate::Queue::ack) or
    /// [`Queue::nack`](crate::Queue::nack).
    Claimed,
    /// Successfully completed. Only persisted if
    /// [`QueueConfig::keep_done_jobs`](crate::QueueConfig::keep_done_jobs) is
    /// set on the job's queue. Otherwise the record is deleted on ack.
    Done,
    /// Exhausted all retry attempts and was moved to the dead-letter queue.
    /// Inspected via [`QueueView::dead_jobs`](crate::QueueView::dead_jobs) and
    /// revived via [`Queue::requeue_dead_job`](crate::Queue::requeue_dead_job).
    Dead,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::{dead_key, job_index_key, pending_key};
    use crate::test_util::qn;

    #[test]
    fn payload_bytes_are_stored_as_a_binary_string() {
        // A binary string stores the bytes as they are, so the stored record
        // contains the payload as one contiguous window. An integer array
        // prefixes every byte at or above `0x80`.
        let payload: Vec<u8> = (0..=255).collect();
        let mut job = JobRecord::new_pending("j".into(), qn("q"), payload.clone(), 3, 0, 1);
        job.signal = Some(payload.iter().rev().copied().collect());
        let stored = job.stored_bytes();
        assert!(
            stored
                .windows(payload.len())
                .any(|w| w == payload.as_slice())
        );
        let signal: Vec<u8> = payload.iter().rev().copied().collect();
        assert!(stored.windows(signal.len()).any(|w| w == signal.as_slice()));
        let decoded = JobRecord::decode(&pending_key(&qn("q"), 0, 0, "j"), &stored).unwrap();
        assert_eq!(decoded.payload, Payload::Inline(payload));
        assert_eq!(decoded.signal.as_deref(), Some(signal.as_slice()));
    }

    #[test]
    fn inline_returns_the_bytes_of_an_inline_payload_alone() {
        assert_eq!(Payload::Inline(b"p".to_vec()).inline(), Some(&b"p"[..]));
        assert_eq!(Payload::Offloaded("01JOBJECT".into()).inline(), None);
    }

    #[test]
    fn a_payload_is_stored_as_a_map_of_its_variant() {
        let mut inline = vec![0xa7];
        inline.extend(b"payload");
        inline.extend([0x81, 0xa6]);
        inline.extend(b"Inline");
        inline.extend([0xc4, 8]);
        inline.extend(b"inline \xff");
        let mut offloaded = vec![0xa7];
        offloaded.extend(b"payload");
        offloaded.extend([0x81, 0xa9]);
        offloaded.extend(b"Offloaded");
        offloaded.extend([0xb0]);
        offloaded.extend(b"01JPAYLOADOBJECT");
        let key = pending_key(&qn("work"), 100, 1_700_000_000_000, "01J");
        for (payload, expected) in [
            (Payload::Inline(b"inline \xff".to_vec()), inline),
            (Payload::Offloaded("01JPAYLOADOBJECT".into()), offloaded),
        ] {
            let mut job = record();
            job.payload = payload.clone();
            let stored = job.stored_bytes();
            assert!(
                stored.windows(expected.len()).any(|w| w == expected),
                "{stored:x?}"
            );
            assert_eq!(JobRecord::decode(&key, &stored).unwrap().payload, payload);
        }
    }

    fn record() -> JobRecord {
        JobRecord::new_pending("j".into(), qn("q"), b"p".to_vec(), 3, 0, 1)
    }

    #[test]
    fn the_stored_value_carries_no_status() {
        let bytes = record().stored_bytes();
        assert!(!bytes.windows(6).any(|w| w == b"status"));
    }

    #[test]
    fn decode_takes_the_status_from_the_key() {
        let bytes = record().stored_bytes();
        let dead = JobRecord::decode(&dead_key(&qn("q"), "j"), &bytes).unwrap();
        assert_eq!(dead.status, JobStatus::Dead);
        let pending = JobRecord::decode(&pending_key(&qn("q"), 0, 0, "j"), &bytes).unwrap();
        assert_eq!(pending.status, JobStatus::Pending);
        assert!(JobRecord::decode(&job_index_key("j"), &bytes).is_err());
    }

    #[test]
    fn decode_reads_the_state_and_the_claim_id_back_from_the_stored_key() {
        for status in [
            JobStatus::Pending,
            JobStatus::Scheduled,
            JobStatus::Claimed,
            JobStatus::Done,
            JobStatus::Dead,
        ] {
            let mut job = record();
            job.status = status;
            job.run_at = Some(10);
            job.completed_at = Some(20);
            job.claim_id = Some(30);
            let decoded = JobRecord::decode(&job.stored_key(), &job.stored_bytes()).unwrap();
            let claim_id = (status == JobStatus::Claimed).then_some(30);
            assert_eq!((decoded.status, decoded.claim_id), (status, claim_id));
        }
    }
}
