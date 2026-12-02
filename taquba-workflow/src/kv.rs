use futures_util::{StreamExt, TryStreamExt};
use taquba::{KvCompare, KvOrder, Queue, SettlementEffects};

use crate::error::Result;
use crate::keys::{Namespace, RunId, Section};

/// Delete the run KV entries of the run `run_id` of the runtime with the
/// namespace `namespace`, besides its record, in transactions of at most
/// [`RUN_KV_PAGE_SIZE`] keys. Each transaction compares `guard`, so the
/// deletion stops once a later submission of the run id can exist, which writes
/// to the same ranges. Returns `false` when the guard failed. A caller without
/// a guard must exclude a later submission otherwise, as the run ids of an
/// ended group incarnation do.
pub(crate) async fn delete_run_state(
    queue: &Queue,
    namespace: &Namespace,
    run_id: &RunId,
    guard: Option<&KvCompare>,
) -> Result<bool> {
    for (section, range) in [(Section::RunKv, namespace.run_kv_entries(run_id))] {
        loop {
            let page: Vec<Vec<u8>> = queue
                .view()
                .kv_entries(
                    namespace.prefix(section),
                    range.clone(),
                    KvOrder::Ascending,
                    RUN_KV_PAGE_SIZE,
                )
                .map_ok(|(key, _)| key)
                .take(RUN_KV_PAGE_SIZE)
                .try_collect()
                .await?;
            if page.is_empty() {
                break;
            }
            let mut effects = SettlementEffects::default().kv_deletes(page);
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
