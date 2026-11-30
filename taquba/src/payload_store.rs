//! Object-store storage for offloaded job payloads.
//!
//! Payloads larger than [`crate::OpenOptions::payload_offload_threshold`] are
//! written here as one object per payload, outside the job record. The record
//! stores the object's name in [`Payload::Offloaded`]. The object name is a
//! ULID generated at enqueue, so two enqueue attempts never write the same
//! object and a rejected duplicate-id enqueue cannot overwrite a live job's
//! payload.
//!
//! Ordering invariant: the payload object is written before the transaction
//! that writes the record, and deleted only after the removal of the record is
//! durable. A crash between the two steps leaves an orphaned object, never a
//! live record whose payload is gone.

use std::sync::Arc;

use slatedb::object_store::{Error as ObjectStoreError, ObjectStore, ObjectStoreExt, path::Path};
use ulid::Ulid;

use crate::error::{Error, Result};
use crate::job::{JobRecord, Payload};
use crate::objects::delete_objects;

/// The payload prefix of a queue opened at `path` without a payload path:
/// `"{path}-payloads"`, a sibling of the queue's path in its object store.
pub(crate) fn default_payload_path(path: &str) -> String {
    format!("{path}-payloads")
}

/// Storage for offloaded payload objects within a dedicated prefix.
///
/// If the payload store and the queue's SlateDB store share an object store,
/// the prefix must not overlap the path the queue was opened at, so payload
/// objects never collide with SlateDB's internal layout. The prefix of
/// [`default_payload_path`] satisfies this.
pub(crate) struct PayloadStore {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    /// Payload size above which [`Self::offload`] offloads. `None` keeps every
    /// payload inline.
    offload_threshold: Option<usize>,
}

impl PayloadStore {
    pub(crate) fn new(
        store: Arc<dyn ObjectStore>,
        prefix: String,
        offload_threshold: Option<usize>,
    ) -> Self {
        Self {
            store,
            prefix,
            offload_threshold,
        }
    }

    fn object_path(&self, payload_ref: &str) -> Path {
        Path::from(format!("{}/{}", self.prefix, payload_ref))
    }

    /// Write a payload object. Overwrites are impossible in practice because
    /// every offload generates a new ULID as the object name.
    pub(crate) async fn put(&self, payload_ref: &str, payload: Vec<u8>) -> Result<()> {
        self.store
            .put(&self.object_path(payload_ref), payload.into())
            .await?;
        Ok(())
    }

    /// Fetch a payload object. An absent object returns
    /// [`Error::PayloadMissing`] for `job_id`: the caller has a record that
    /// points at the object, so absence is unrecoverable.
    pub(crate) async fn get(&self, payload_ref: &str, job_id: &str) -> Result<Vec<u8>> {
        match self.store.get(&self.object_path(payload_ref)).await {
            Ok(result) => Ok(result.bytes().await.map_err(Error::PayloadStore)?.to_vec()),
            Err(ObjectStoreError::NotFound { .. }) => Err(Error::PayloadMissing {
                id: job_id.to_string(),
            }),
            Err(err) => Err(Error::PayloadStore(err)),
        }
    }

    /// Delete a payload object. A missing object is treated as success so
    /// deletion retries after a partial failure complete cleanly.
    pub(crate) async fn delete(&self, payload_ref: &str) -> Result<()> {
        match self.store.delete(&self.object_path(payload_ref)).await {
            Ok(()) | Err(ObjectStoreError::NotFound { .. }) => Ok(()),
            Err(err) => Err(Error::PayloadStore(err)),
        }
    }

    /// Offload `job`'s payload when it exceeds the threshold: the payload is
    /// written once as an object named by a new ULID, and
    /// [`JobRecord::payload`] becomes [`Payload::Offloaded`] with that name.
    /// Runs before the transaction that writes the record, so a committed
    /// record never points at an unwritten object. The object name is unique to
    /// this call, so it cannot overwrite another job's object, including when a
    /// duplicate-id enqueue is later rejected.
    pub(crate) async fn offload(&self, job: &mut JobRecord) -> Result<()> {
        let Some(threshold) = self.offload_threshold else {
            return Ok(());
        };
        let Payload::Inline(bytes) = &mut job.payload else {
            return Ok(());
        };
        if bytes.len() <= threshold {
            return Ok(());
        }
        let payload_ref = Ulid::new().to_string();
        self.put(&payload_ref, std::mem::take(bytes)).await?;
        job.payload = Payload::Offloaded(payload_ref);
        Ok(())
    }

    /// Offload every oversized payload in `jobs`, in order. On a failure the
    /// objects already written for earlier entries are deleted (no record
    /// points at them yet) and the error is returned.
    pub(crate) async fn offload_all<'a, I>(&self, jobs: I) -> Result<()>
    where
        I: IntoIterator<Item = &'a mut JobRecord>,
    {
        let mut jobs: Vec<&mut JobRecord> = jobs.into_iter().collect();
        for i in 0..jobs.len() {
            if let Err(err) = self.offload(&mut *jobs[i]).await {
                for job in &jobs[..i] {
                    self.delete_for(job).await;
                }
                return Err(err);
            }
        }
        Ok(())
    }

    /// Delete the payload object of `job` when its payload is offloaded, and
    /// log any failure. Called only after the transaction that removed (or
    /// declined to write) the record: an earlier deletion can leave a live
    /// record whose payload is gone.
    pub(crate) async fn delete_for(&self, job: &JobRecord) {
        if let Payload::Offloaded(payload_ref) = &job.payload {
            self.delete_best_effort(payload_ref, &job.id).await;
        }
    }

    /// Delete a payload object, and log any failure without returning it. Used
    /// after a record-removing transaction commits, where an error misreports
    /// an operation that already took effect. A failed deletion leaves an
    /// orphaned object.
    pub(crate) async fn delete_best_effort(&self, payload_ref: &str, job_id: &str) {
        if let Err(err) = self.delete(payload_ref).await {
            tracing::warn!(
                job_id,
                payload_ref,
                "failed to delete payload object: {err}"
            );
        }
    }

    /// Delete the objects of `payload_refs` through the bulk delete of the
    /// object store, and log one warning for the failed deletes. The caller
    /// must make the removals of their records durable first.
    pub(crate) async fn delete_all(&self, payload_refs: Vec<String>) {
        let paths = payload_refs
            .iter()
            .map(|payload_ref| self.object_path(payload_ref))
            .collect();
        if let Some((failed, err)) = delete_objects(&*self.store, paths).await {
            tracing::warn!(failed, %err, "failed to delete payload objects");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::*;

    #[tokio::test]
    async fn offloaded_payload_round_trips_through_a_claim_and_a_payload_read() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();

        let payload = vec![7u8; 1024];
        let id = q.enqueue("work", payload.clone()).await.unwrap();
        assert_eq!(object_count(&store, "test-payloads").await, 1);

        let read = q.view().get_job(&id).await.unwrap().unwrap();
        assert!(matches!(read.payload, Payload::Offloaded(_)));
        assert_eq!(
            q.view().payload(&read).await.unwrap().as_deref(),
            Some(payload.as_slice())
        );

        let job = q.claim("work", Duration::from_secs(30)).await.unwrap();
        let job = job.unwrap();
        assert_eq!(job.payload, read.payload);
        assert_eq!(
            q.view().payload(&job).await.unwrap().as_deref(),
            Some(payload.as_slice())
        );

        q.ack(&job).await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn offloaded_payload_survives_nack_and_reclaim() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();

        let payload = vec![3u8; 512];
        q.enqueue("work", payload.clone()).await.unwrap();

        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.nack(&job, "retry").await.unwrap();
        assert_eq!(
            object_count(&store, "test-payloads").await,
            1,
            "a nack must not rewrite or remove the payload object"
        );

        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            q.view().payload(&job).await.unwrap().as_deref(),
            Some(payload.as_slice())
        );
        q.ack(&job).await.unwrap();
        q.close().await.unwrap();
    }

    /// OpenOptions offloading to `payloads`. The queue's own store stays
    /// healthy, so only payload-object requests are subject to faults.
    fn faulty_payload_opts(payloads: Arc<dyn ObjectStore>) -> OpenOptions {
        OpenOptions {
            payload_store: Some(payloads),
            ..offload_opts()
        }
    }

    #[tokio::test]
    async fn enqueue_writes_no_record_when_the_payload_object_write_fails() {
        let payloads = FaultStore::wrap();
        let payload_store: Arc<dyn ObjectStore> = payloads.clone();
        let q = Queue::open_with_options(
            make_store(),
            "test",
            faulty_payload_opts(payload_store.clone()),
        )
        .await
        .unwrap();

        payloads.fail_puts(true);
        let err = q.enqueue("work", vec![9u8; 256]).await.unwrap_err();

        assert!(
            matches!(err, Error::PayloadStore(StoreError::Generic { store, .. }) if store == "FaultStore"),
            "unexpected error: {err:?}"
        );
        assert_eq!(
            q.view().stats("work").await.unwrap().pending,
            0,
            "a record must not be written when its payload object was not"
        );
        assert_eq!(object_count(&payload_store, "test-payloads").await, 0);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn enqueue_batch_removes_earlier_payload_objects_when_a_later_write_fails() {
        let payloads = FaultStore::wrap();
        let payload_store: Arc<dyn ObjectStore> = payloads.clone();
        let q = Queue::open_with_options(
            make_store(),
            "test",
            faulty_payload_opts(payload_store.clone()),
        )
        .await
        .unwrap();

        // The third payload write fails, after two objects are written.
        payloads.fail_puts_after(2);
        let err = q
            .enqueue_batch("work", vec![vec![1u8; 256], vec![2u8; 256], vec![3u8; 256]])
            .await
            .unwrap_err();

        assert!(
            matches!(err, Error::PayloadStore(StoreError::Generic { store, .. }) if store == "FaultStore"),
            "unexpected error: {err:?}"
        );
        assert_eq!(
            object_count(&payload_store, "test-payloads").await,
            0,
            "objects written before the failure must be removed, since no record points at them"
        );
        assert_eq!(q.view().stats("work").await.unwrap().pending, 0);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn ack_settles_the_job_when_the_payload_object_delete_fails() {
        let payloads = FaultStore::wrap();
        let payload_store: Arc<dyn ObjectStore> = payloads.clone();
        let q = Queue::open_with_options(
            make_store(),
            "test",
            faulty_payload_opts(payload_store.clone()),
        )
        .await
        .unwrap();

        let id = q.enqueue("work", vec![4u8; 256]).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();

        payloads.fail_deletes(true);
        q.ack(&job).await.unwrap();

        assert!(
            q.view().get_job(&id).await.unwrap().is_none(),
            "the payload delete is best-effort and must not prevent settlement"
        );
        assert_eq!(
            object_count(&payload_store, "test-payloads").await,
            1,
            "a failed delete leaves an unreferenced object, the record having been removed first"
        );
        // A read that finds the object does not read the record.
        assert_eq!(
            q.view().payload(&job).await.unwrap().as_deref(),
            Some(&[4u8; 256][..])
        );
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn dead_lettered_payload_survives_requeue_and_redelivery() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();

        let payload = vec![8u8; 512];
        q.enqueue("work", payload.clone()).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        q.dead_letter(&job, "permanent").await.unwrap();

        let dead = q.view().dead_jobs("work", None, 10).await.unwrap();
        assert_eq!(dead.len(), 1);
        let read = q.view().payload(&dead[0]).await.unwrap();
        assert_eq!(
            read.as_deref(),
            Some(payload.as_slice()),
            "the object survives dead-lettering"
        );

        q.requeue_dead_job(&dead[0].id).await.unwrap();
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            q.view().payload(&job).await.unwrap().as_deref(),
            Some(payload.as_slice())
        );
        q.ack(&job).await.unwrap();
        assert_eq!(object_count(&store, "test-payloads").await, 0);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn duplicate_id_rejection_preserves_the_existing_payload_object() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();

        let payload = vec![1u8; 256];
        let opts_with_id = || EnqueueOptions {
            id_override: Some("fixed-id".to_string()),
            ..EnqueueOptions::default()
        };
        q.enqueue_with("work", payload.clone(), opts_with_id())
            .await
            .unwrap();
        let err = q
            .enqueue_with("work", vec![2u8; 256], opts_with_id())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::DuplicateJobId { .. }));

        // The rejected enqueue's object is removed. The live job's object is
        // untouched and still readable.
        assert_eq!(object_count(&store, "test-payloads").await, 1);
        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            q.view().payload(&job).await.unwrap().as_deref(),
            Some(payload.as_slice())
        );
        q.ack(&job).await.unwrap();
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn dedup_hit_removes_the_new_payload_object() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();

        let opts_with_dedup = || EnqueueOptions {
            dedup_key: Some("once".to_string()),
            ..EnqueueOptions::default()
        };
        let first = q
            .enqueue_with("work", vec![1u8; 256], opts_with_dedup())
            .await
            .unwrap();
        let second = q
            .enqueue_with("work", vec![2u8; 256], opts_with_dedup())
            .await
            .unwrap();
        assert_eq!(first, second, "dedup returns the existing job's id");
        assert_eq!(object_count(&store, "test-payloads").await, 1);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn payloads_at_or_below_the_threshold_stay_inline() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();

        let id = q.enqueue("work", vec![0u8; 64]).await.unwrap();
        assert_eq!(object_count(&store, "test-payloads").await, 0);
        let job = q.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(job.payload, Payload::Inline(vec![0u8; 64]));
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn disabled_offload_keeps_large_payloads_inline() {
        let store = make_store();
        let opts = OpenOptions {
            payload_offload_threshold: None,
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(store.clone(), "test", opts)
            .await
            .unwrap();

        let id = q.enqueue("work", vec![0u8; 1024 * 1024]).await.unwrap();
        assert_eq!(object_count(&store, "test-payloads").await, 0);
        let job = q.view().get_job(&id).await.unwrap().unwrap();
        assert!(job.payload.inline().is_some());
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn cancel_of_a_pending_job_deletes_the_payload_object() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();

        let id = q.enqueue("work", vec![4u8; 256]).await.unwrap();
        assert_eq!(object_count(&store, "test-payloads").await, 1);
        assert_eq!(q.cancel(&id).await.unwrap(), CancelOutcome::Removed);
        assert_eq!(object_count(&store, "test-payloads").await, 0);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn separate_payload_store_receives_the_payload_objects() {
        let queue_store = make_store();
        let payload_store = make_store();
        let opts = OpenOptions {
            payload_offload_threshold: Some(64),
            payload_store: Some(payload_store.clone()),
            payload_path: Some("blobs".to_string()),
            ..OpenOptions::default()
        };
        let q = Queue::open_with_options(queue_store.clone(), "test", opts)
            .await
            .unwrap();

        let payload = vec![6u8; 256];
        q.enqueue("work", payload.clone()).await.unwrap();
        assert_eq!(object_count(&payload_store, "blobs").await, 1);
        assert_eq!(object_count(&queue_store, "test-payloads").await, 0);

        let job = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            q.view().payload(&job).await.unwrap().as_deref(),
            Some(payload.as_slice())
        );
        q.ack(&job).await.unwrap();
        assert_eq!(object_count(&payload_store, "blobs").await, 0);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn batch_enqueue_offloads_each_oversized_payload() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();

        let payloads = vec![vec![1u8; 256], vec![2u8; 16], vec![3u8; 256]];
        q.enqueue_batch("work", payloads.clone()).await.unwrap();
        assert_eq!(
            object_count(&store, "test-payloads").await,
            2,
            "only the two oversized payloads offload"
        );

        for expected in payloads {
            let job = q
                .claim("work", Duration::from_secs(30))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                q.view().payload(&job).await.unwrap().as_deref(),
                Some(expected.as_slice())
            );
            q.ack(&job).await.unwrap();
        }
        assert_eq!(object_count(&store, "test-payloads").await, 0);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_missing_payload_object_fails_the_payload_read_of_a_claim() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();
        let id = q.enqueue("work", vec![1u8; 256]).await.unwrap();
        delete_payload_objects(&store).await;

        // The job read does not fetch the object.
        let read = q.view().get_job(&id).await.unwrap().unwrap();
        assert!(matches!(read.payload, Payload::Offloaded(_)));

        let claim = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        let err = q.view().payload(&claim).await.unwrap_err();
        assert!(matches!(err, Error::PayloadMissing { id: ref e } if *e == id));

        // The failed read leaves the claim with its holder.
        q.nack(&claim, &err.to_string()).await.unwrap();
        let job = q.view().get_job(&id).await.unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Pending);
        assert_eq!(job.last_error, Some(err.to_string()));
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn the_payload_read_of_a_removed_job_returns_none() {
        let store = make_store();
        let q = Queue::open_with_options(store.clone(), "test", offload_opts())
            .await
            .unwrap();
        let with_id = || EnqueueOptions {
            id_override: Some("fixed-id".to_string()),
            ..EnqueueOptions::default()
        };
        q.enqueue_with("work", vec![1u8; 256], with_id())
            .await
            .unwrap();
        let listed = q.view().get_job("fixed-id").await.unwrap().unwrap();
        assert_eq!(q.cancel("fixed-id").await.unwrap(), CancelOutcome::Removed);
        assert_eq!(q.view().payload(&listed).await.unwrap(), None);

        // A later job of the same id has another payload object.
        q.enqueue_with("work", vec![2u8; 256], with_id())
            .await
            .unwrap();
        assert_eq!(q.view().payload(&listed).await.unwrap(), None);
        q.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_payload_store_failure_fails_the_payload_read_of_a_claim() {
        let payloads = FaultStore::wrap();
        let q =
            Queue::open_with_options(make_store(), "test", faulty_payload_opts(payloads.clone()))
                .await
                .unwrap();
        let payload = vec![1u8; 256];
        q.enqueue("work", payload.clone()).await.unwrap();

        // Every path ends with the empty suffix.
        payloads.fail_reads_ending(Some(""));
        let claim = q
            .claim("work", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        let err = q.view().payload(&claim).await.unwrap_err();
        assert!(
            matches!(err, Error::PayloadStore(StoreError::Generic { store, .. }) if store == "FaultStore"),
            "unexpected error: {err:?}"
        );

        // The claim stays with its holder, which reads the payload once the
        // store recovers.
        payloads.fail_reads_ending(None);
        assert_eq!(
            q.view().payload(&claim).await.unwrap().as_deref(),
            Some(payload.as_slice())
        );
        q.ack(&claim).await.unwrap();
        q.close().await.unwrap();
    }
}
