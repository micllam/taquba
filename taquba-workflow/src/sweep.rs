//! Retention sweeps. A [`Sweep`] is the [`ExpiryIndex`] of the markers of one
//! kind of entity (a terminated run, a group, the cancel record of a run), the
//! window after an entity's marker during which its state is retained and the
//! store that removes one entity's state ([`Clearable`]). A marker is an entry
//! of the index with the id of the entity as its suffix and an empty value. For
//! each expired entity, a pass has its store remove the state, and then removes
//! the keys that the store returns and the marker in one transaction. A store
//! can delete part of the state in transactions of its own before that, such as
//! the state of a removed group. A marker that its entity superseded is removed
//! alone. A store removes an entity's state while its records are those of the
//! marker, read before the transaction. A guard of the transaction can test a
//! record again. The removal of the object-store state is unguarded: every
//! consumer of a swept memo or step-output entry tolerates its absence and
//! re-executes the step.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use taquba::{Clock, Expired, ExpiryIndex, KvCompare, Queue, SettlementEffects};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::error::Result;
use crate::keys::RunId;

type ClearError = Box<dyn std::error::Error + Send + Sync>;
type ClearFuture<'a> =
    Pin<Box<dyn Future<Output = std::result::Result<Cleared, ClearError>> + Send + 'a>>;

/// The outcome of [`Clearable::clear`] for one marker.
pub(crate) enum Cleared {
    /// The object-store state of the entity is removed. The pass deletes the KV
    /// keys `keys` with the marker in one transaction while the compare `guard`
    /// matches, and the marker alone otherwise.
    Removed {
        keys: Vec<Vec<u8>>,
        guard: Option<KvCompare>,
    },
    /// The entity changed after the marker, so its state is retained and the
    /// pass deletes the marker alone.
    Superseded,
}

/// The store of one kind of entity's retained state, able to remove the state
/// of the entity a terminal marker names.
pub(crate) trait Clearable: Send + Sync + 'static {
    /// The store's own error, which a pass only logs.
    type Error: Into<ClearError>;

    /// Remove the state of the entity `id`, whose marker is dated
    /// `marked_at_ms`.
    fn clear(
        &self,
        id: &RunId,
        marked_at_ms: u64,
    ) -> impl Future<Output = std::result::Result<Cleared, Self::Error>> + Send;
}

/// [`Clearable`] with a boxed future, so sweeps over different stores share one
/// type.
trait DynClearable: Send + Sync {
    fn clear_dyn<'a>(&'a self, id: &'a RunId, marked_at_ms: u64) -> ClearFuture<'a>;
}

impl<C: Clearable> DynClearable for C {
    fn clear_dyn<'a>(&'a self, id: &'a RunId, marked_at_ms: u64) -> ClearFuture<'a> {
        Box::pin(async move { self.clear(id, marked_at_ms).await.map_err(Into::into) })
    }
}

/// One retention sweep: the index of the markers it reads, how long an entity
/// is retained after its marker and the store that removes an entity's state.
pub(crate) struct Sweep {
    index: ExpiryIndex,
    retention: Duration,
    store: Box<dyn DynClearable>,
}

impl Sweep {
    /// A sweep over the markers with `prefix`, clearing an entity from `store`
    /// once its marker is `retention` old.
    pub(crate) fn new(prefix: Vec<u8>, retention: Duration, store: impl Clearable) -> Self {
        Self {
            index: ExpiryIndex::new(prefix),
            retention,
            store: Box::new(store),
        }
    }

    /// The key of the marker of the entity `id`, terminated at `at_ms`.
    #[cfg(test)]
    pub(crate) fn marker_key(&self, id: &RunId, at_ms: u64) -> Vec<u8> {
        self.index.entry_key(at_ms, id.as_str().as_bytes())
    }

    /// `effects` with the marker of the entity `id`, terminated at `at_ms`.
    pub(crate) fn mark(
        &self,
        effects: SettlementEffects,
        id: &RunId,
        at_ms: u64,
    ) -> SettlementEffects {
        effects.expiry_entry(&self.index, at_ms, id.as_str().as_bytes())
    }

    /// The sweep loop: the first pass runs immediately so a fresh process
    /// catches the markers that remain from an earlier one, then one pass every
    /// `interval` until `stop` is cancelled. A pass before a marker can be
    /// expired does not read the index. A failed pass is logged, and the next
    /// pass retries.
    pub(crate) async fn run(
        &self,
        queue: &Queue,
        clock: &dyn Clock,
        interval: Duration,
        stop: CancellationToken,
    ) {
        run_periodically(interval, &stop, (), |()| async move {
            if let Err(err) = self.pass(queue, clock).await {
                warn!("retention sweep failed: {err}");
            }
        })
        .await;
    }

    /// One pass: clear every entity whose marker is `retention` or more before
    /// the clock's current time, then remove the marker. Returns the number of
    /// markers removed. A marker whose suffix is not a run id, or that its
    /// entity superseded, is removed without clearing anything. A failure to
    /// clear one entity leaves its marker for a later pass, and the pass
    /// continues.
    pub(crate) async fn pass(&self, queue: &Queue, clock: &dyn Clock) -> Result<usize> {
        let now_ms = clock.now_ms();
        let store = &self.store;
        let removed = self
            .index
            .pass(queue, now_ms, self.retention, |at_ms, suffix| async move {
                let id = std::str::from_utf8(&suffix)
                    .ok()
                    .and_then(|id| RunId::new(id).ok());
                let Some(id) = id else {
                    warn!(
                        suffix = %String::from_utf8_lossy(&suffix),
                        "marker without a run id; deleting without clearing",
                    );
                    return Expired::Delete(SettlementEffects::default());
                };
                match store.clear_dyn(&id, at_ms).await {
                    Ok(Cleared::Removed { keys, guard }) => {
                        let effects = SettlementEffects::default().kv_deletes(keys);
                        match guard {
                            None => Expired::Delete(effects),
                            Some(KvCompare { key, expected }) => Expired::DeleteIf {
                                key,
                                expected,
                                effects,
                            },
                        }
                    }
                    Ok(Cleared::Superseded) => Expired::Delete(SettlementEffects::default()),
                    Err(err) => {
                        warn!(id = %id, "clear failed during sweep: {err}");
                        Expired::Keep
                    }
                }
            })
            .await?;
        Ok(removed)
    }
}

/// Run `pass` immediately and then once per `interval`, until `stop` is
/// cancelled. Each pass receives the state the previous one returned, `state`
/// for the first.
pub(crate) async fn run_periodically<S, Fut>(
    interval: Duration,
    stop: &CancellationToken,
    mut state: S,
    mut pass: impl FnMut(S) -> Fut,
) where
    Fut: Future<Output = S>,
{
    loop {
        state = pass(state).await;
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = tokio::time::sleep(interval) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;
    use crate::test_util::{open_queue_at, rid};

    /// A store whose removal deletes `key` under the guard that `key` contains
    /// `b"read"`.
    struct Guarded {
        key: Vec<u8>,
    }

    impl Clearable for Guarded {
        type Error = Error;

        async fn clear(&self, _id: &RunId, _marked_at_ms: u64) -> Result<Cleared> {
            Ok(Cleared::Removed {
                keys: vec![self.key.clone()],
                guard: Some(KvCompare::value(self.key.clone(), b"read".to_vec())),
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_pass_deletes_the_keys_of_a_guarded_removal_only_while_the_guard_matches() {
        let (queue, _store, clock) = open_queue_at(10_000).await;
        let retention = Duration::from_secs(60);
        for (value, kept) in [(&b"read"[..], false), (&b"written"[..], true)] {
            let key = b"app/state".to_vec();
            let sweep = Sweep::new(
                b"app/markers/".to_vec(),
                retention,
                Guarded { key: key.clone() },
            );
            queue.kv_put(&key, value).await.unwrap();
            let marked = sweep.mark(SettlementEffects::default(), &rid("r"), clock.now_ms());
            queue.commit_effects(marked).await.unwrap();

            clock.advance(retention);
            assert_eq!(sweep.pass(&queue, &clock).await.unwrap(), 1);
            let state = queue.view().kv_get(&key).await.unwrap();
            assert_eq!(state.is_some(), kept, "{value:?}");
            let markers = queue
                .view()
                .kv_scan(b"app/markers/", .., taquba::KvOrder::Ascending, 10)
                .await
                .unwrap();
            assert!(markers.entries.is_empty(), "{value:?}");
        }
    }
}
