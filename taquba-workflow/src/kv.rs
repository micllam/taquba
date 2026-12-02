use std::sync::Arc;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use taquba::{KvCompare, KvOrder, Queue, QueueName, SettlementEffects};

use crate::durable;
use crate::error::Result;
use crate::keys::{Namespace, RunId, Section};

/// Read access to Taquba's caller KV namespace and to the run KV space of the
/// delivery's run during a step.
///
/// Obtained through [`Delivery::kv`](crate::Delivery::kv). [`get`](Self::get)
/// reads from committed state: a value written by an earlier settlement (a
/// previous step's [`EffectsHandle`](crate::EffectsHandle) writes, a
/// [`RunSpec::effects`](crate::RunSpec::effects) write, a direct
/// [`taquba::Queue::kv_put`]) is visible, and an effect staged by the current
/// step becomes visible only once this step's settlement commits it. The read
/// is also not transactional with that settlement: a value read here can change
/// before the step's outcome commits. Delivery is at-least-once, so a read that
/// misses (for example a marker a crashed settlement never committed)
/// re-executes work that must be idempotent downstream.
///
/// Outside a step, [`taquba::QueueView::kv_get`] and a [`taquba::QueueReader`]
/// read the caller KV namespace.
///
/// A clone of the handle increments a reference count. The handle does not
/// expose a write or settlement operation. Use [`KvReadHandle::detached`] when
/// constructing a [`Step`](crate::Step) in tests.
#[derive(Clone)]
pub struct KvReadHandle {
    queue: Option<(Arc<Queue>, Namespace, RunId)>,
}

impl std::fmt::Debug for KvReadHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.queue {
            Some(_) => f.debug_struct("KvReadHandle").finish_non_exhaustive(),
            None => f.write_str("KvReadHandle::detached"),
        }
    }
}

impl KvReadHandle {
    /// Build a handle that is not bound to a queue, for constructing a
    /// [`Step`](crate::Step) in tests. [`get`](Self::get) and
    /// [`get_run_kv`](Self::get_run_kv) on a detached handle return `Ok(None)`
    /// for every key.
    pub fn detached() -> Self {
        Self { queue: None }
    }

    /// A handle for a delivery of the run `run_id` of the runtime with the
    /// namespace `namespace` over `queue`.
    pub(crate) fn for_delivery(queue: Arc<Queue>, namespace: Namespace, run_id: RunId) -> Self {
        Self {
            queue: Some((queue, namespace, run_id)),
        }
    }

    /// Read the committed value under `key` from the caller KV namespace,
    /// `None` when no value exists.
    ///
    /// # Errors
    ///
    /// [`Error::Queue`](crate::Error::Queue) when the underlying read fails.
    pub async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        match &self.queue {
            Some((queue, ..)) => Ok(queue.view().kv_get(key).await?),
            None => Ok(None),
        }
    }

    /// Read the committed value under `key` from the run KV space of the
    /// delivery's run, `None` when no value exists.
    ///
    /// # Errors
    ///
    /// [`Error::Queue`](crate::Error::Queue) when the underlying read fails.
    pub async fn get_run_kv(&self, key: &[u8]) -> Result<Option<Bytes>> {
        match &self.queue {
            Some((queue, namespace, run_id)) => Ok(queue
                .view()
                .kv_get(&namespace.run_kv_entry(run_id, key))
                .await?),
            None => Ok(None),
        }
    }
}

/// Delete the run KV entries and the queues of the owned work of the run
/// `run_id` of the runtime with the namespace `namespace`, besides its record,
/// in transactions of at most [`RUN_KV_PAGE_SIZE`] keys. The transaction that
/// deletes the queues of an owner writes the owner's entry of the ended owners
/// in the namespace of each queue, whose collection pass removes the owner's
/// groups. Each transaction compares `guard`, so the deletion stops once a
/// later submission of the run id can exist, which writes to the same ranges.
/// Returns `false` when the guard failed. A caller without a guard must exclude
/// a later submission otherwise, as the run ids of an ended group incarnation
/// do.
pub(crate) async fn delete_run_state(
    queue: &Queue,
    namespace: &Namespace,
    run_id: &RunId,
    guard: Option<&KvCompare>,
) -> Result<bool> {
    for (section, range) in [
        (Section::RunKv, namespace.run_kv_entries(run_id)),
        (Section::OwnerQueues, namespace.owner_queues_of(run_id)),
    ] {
        loop {
            let page: Vec<(Vec<u8>, Bytes)> = queue
                .view()
                .kv_entries(
                    namespace.prefix(section),
                    range.clone(),
                    KvOrder::Ascending,
                    RUN_KV_PAGE_SIZE,
                )
                .take(RUN_KV_PAGE_SIZE)
                .try_collect()
                .await?;
            if page.is_empty() {
                break;
            }
            let mut effects = SettlementEffects::default();
            for (key, value) in page {
                if let Some(owner) = namespace.owner_of_queues(&key) {
                    let id = owner.header_value();
                    let queues: Vec<String> =
                        durable::decode_or_absent(&value, "owner queues", &id).unwrap_or_default();
                    for owned in queues.into_iter().filter_map(|q| QueueName::new(q).ok()) {
                        let owned = Namespace::new(owned);
                        effects = effects.kv_put(owned.ended_owner(&owner), Vec::new());
                    }
                }
                effects = effects.kv_delete(key);
            }
            if let Some(guard) = guard {
                effects = effects.kv_compare(guard.clone());
            }
            match queue.commit_effects(effects).await {
                Ok(_) => {}
                Err(taquba::Error::KvCompareFailed { .. }) => return Ok(false),
                Err(err) => return Err(err.into()),
            }
        }
    }
    Ok(true)
}

/// The page size of [`delete_run_state`].
const RUN_KV_PAGE_SIZE: usize = 256;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_detached_handle_reads_no_value() {
        let handle = KvReadHandle::detached();
        assert_eq!(handle.get(b"any").await.unwrap(), None);
        assert_eq!(handle.get_run_kv(b"any").await.unwrap(), None);
    }
}
