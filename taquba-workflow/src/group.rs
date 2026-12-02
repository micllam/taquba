//! Run groups: a durable set of runs of one runtime, identified by a group id.
//! The record of a group identifies its incarnation, the id of a manifest in
//! the object store, and each member of the incarnation has a record in the
//! runtime's namespace. [`RunGroup`] submits the members, yields their results,
//! cancels them and removes the group's state.
//! [`jobs::JobGroup`](crate::jobs::JobGroup) is the typed presentation of a run
//! group.
//!
//! Each member enqueue compares the record and the member record and raises the
//! count of the group, and each termination lowers it. A forget removes the
//! record in one transaction that compares it and a count of zero, and writes
//! an entry for the collection of the incarnation, which deletes its state by
//! exact name. A first submission writes its manifest under a pending entry,
//! which the record commit removes, so the collection pass deletes the manifest
//! of a submission that ended before its record.
//!
//! An [`OwnedRunGroup`] has an id derived from its owner and its name. Its
//! record commits with the fence of the owner's step, the owner's queue and an
//! index entry under the owner. The removal of the owner's state writes an
//! entry for the owner in this runtime's namespace, and the collection pass
//! removes each group of the index once no member is active.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream::{self, FuturesUnordered, Stream, StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use taquba::object_store::path::Path;
use taquba::{KvCompare, KvOrder, Queue, QueueView, SettlementEffects};
use tokio::sync::OwnedRwLockReadGuard;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::blob::ObjectPrefix;
use crate::durable::{
    self, DurableGroupRecord, DurableMember, DurablePendingManifest, DurableTermination,
};
use crate::error::{Error, Result};
use crate::keys::{
    GroupRef, HEADER_GROUP, HEADER_GROUP_KEY, HEADER_GROUP_MANIFEST, Namespace, RunId, Section,
    owned_group_id,
};
use crate::kv::delete_run_state;
use crate::memo::MemoStore;
use crate::owner::{OWNER_TERMINATED, Owner, OwnerRef};
use crate::runtime::{
    CancelRunOutcome, RunOptions, RunSpec, RuntimeCore, StepEnqueueOpts, StepWait,
};
use crate::sweep::{Clearable, Cleared, Sweep, run_periodically};
use crate::terminal::{CancelOrigin, TerminalStatus, TerminatedRun};
use crate::worker::ClaimedStep;

/// Member submissions and cancellations in flight at once. Each blocks on a
/// durable commit, and concurrent commits share WAL flushes.
const SUBMIT_CONCURRENCY: usize = 100;
/// Member records read per page, and members removed per transaction by
/// [`GroupStore::collect`].
const MEMBER_PAGE_SIZE: usize = 1000;
/// The age at which the collection pass discards a pending manifest, and the
/// interval of the pass after the one at the start of the worker. A first
/// submission that takes longer fails its record commit and starts again.
pub(crate) const PENDING_MANIFEST_AGE: Duration = Duration::from_secs(3_600);

/// The run id of run `rerun` of the member `key` of the incarnation
/// `manifest_id` of group `group_id`. The id of run 0 is the hex SHA-256 digest
/// of `{group_id}/{manifest_id}/{key}`, and a later run appends `-r{rerun}` to
/// it. A key with characters that a run id rejects still maps to a valid run
/// id, and two groups or two incarnations never share run state.
pub(crate) fn member_run_id(group_id: &RunId, manifest_id: &str, key: &str, rerun: u32) -> RunId {
    let first = RunId::digest(&[
        group_id.as_bytes(),
        b"/",
        manifest_id.as_bytes(),
        b"/",
        key.as_bytes(),
    ]);
    if rerun == 0 {
        return first;
    }
    RunId::new(format!("{}-r{rerun}", first.as_str()))
        .expect("a digest with a rerun suffix is a valid run id")
}

/// The rerun number of the member run `run_id` that [`member_run_id`] derived.
fn rerun_of(run_id: &RunId) -> u32 {
    run_id
        .rsplit_once("-r")
        .and_then(|(_, rerun)| rerun.parse().ok())
        .unwrap_or(0)
}

/// The run id under which a submission runs the member `key` with the member
/// record `record`: run 0 without a record, the run of an active member and the
/// next run after a termination that is not a success. It is `None` after a
/// success.
fn submission_run_id(
    group_id: &RunId,
    manifest_id: &str,
    key: &str,
    record: Option<&DurableMember>,
) -> Option<RunId> {
    let Some(record) = record else {
        return Some(member_run_id(group_id, manifest_id, key, 0));
    };
    match &record.terminated {
        None => Some(record.run_id.clone()),
        Some(termination)
            if TerminalStatus::from(termination.status) == TerminalStatus::Succeeded =>
        {
            None
        }
        Some(_) => Some(member_run_id(
            group_id,
            manifest_id,
            key,
            rerun_of(&record.run_id) + 1,
        )),
    }
}

/// The group membership of a run, set on every step job of the run in the
/// [`HEADER_GROUP`], [`HEADER_GROUP_MANIFEST`] and [`HEADER_GROUP_KEY`]
/// headers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Membership {
    pub(crate) group_id: RunId,
    /// The incarnation of the group.
    pub(crate) manifest_id: String,
    pub(crate) key: String,
    /// The record of the group as the submission of the member read it. The
    /// enqueue of the member compares it, so a removal after the read fails the
    /// enqueue.
    pub(crate) record: Option<Vec<u8>>,
    /// The record without its terminal time, which the enqueue of the first
    /// member after a marking writes.
    pub(crate) unmarked: Option<Vec<u8>>,
    /// The compare of the member record as the submission read it, so a
    /// submission of the member after the read fails the enqueue.
    pub(crate) member: Option<KvCompare>,
}

/// A run of a member that a submission enqueues: the member, the run id and the
/// compare of its member record.
struct MemberRun {
    member: GroupMember,
    run_id: RunId,
    compare: KvCompare,
}

impl Membership {
    /// The membership named by `headers`, when the three headers are present.
    pub(crate) fn from_headers(headers: &HashMap<String, String>) -> Result<Option<Self>> {
        let (Some(group_id), Some(manifest_id), Some(key)) = (
            headers.get(HEADER_GROUP),
            headers.get(HEADER_GROUP_MANIFEST),
            headers.get(HEADER_GROUP_KEY),
        ) else {
            return Ok(None);
        };
        Ok(Some(Self {
            group_id: RunId::new(group_id.as_str())?,
            manifest_id: manifest_id.clone(),
            key: key.clone(),
            record: None,
            unmarked: None,
            member: None,
        }))
    }

    /// The reserved headers that hold this membership on a step job.
    pub(crate) fn reserved_headers(&self) -> Vec<(&'static str, String)> {
        vec![
            (HEADER_GROUP, self.group_id.to_string()),
            (HEADER_GROUP_MANIFEST, self.manifest_id.clone()),
            (HEADER_GROUP_KEY, self.key.clone()),
        ]
    }

    /// `effects` with the compares of the record of the group in `namespace`
    /// and of the member record that the submission of this member read, and
    /// with the write of the unmarked record.
    pub(crate) fn record_effects(
        &self,
        effects: SettlementEffects,
        namespace: &Namespace,
    ) -> SettlementEffects {
        let key = namespace.group_record(&self.group_id);
        let effects = match &self.record {
            Some(record) => effects.kv_compare(KvCompare::value(key.clone(), record.clone())),
            None => effects,
        };
        let effects = match &self.member {
            Some(member) => effects.kv_compare(member.clone()),
            None => effects,
        };
        match &self.unmarked {
            Some(unmarked) => effects.kv_put(key, unmarked.clone()),
            None => effects,
        }
    }

    /// Whether `error` reports a change of the record of the group in
    /// `namespace` after the read of the submission.
    pub(crate) fn record_changed(&self, namespace: &Namespace, error: &Error) -> bool {
        self.record.is_some() && record_changed(namespace, &self.group_id, error)
    }

    /// The KV key of this member's record in `namespace`.
    pub(crate) fn kv_key(&self, namespace: &Namespace) -> Vec<u8> {
        namespace.group_member(&self.group_id, &self.manifest_id, &self.key)
    }

    /// The name of the count of the active members of the group in `namespace`.
    pub(crate) fn count_name(&self, namespace: &Namespace) -> String {
        namespace.group_count_name(&self.group_id)
    }
}

/// One member of a [`RunGroup`]: the input of its run and its key, which is
/// unique within the group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupMember {
    /// The member's key.
    pub key: String,
    /// The input of the member's step 0.
    pub input: Vec<u8>,
    /// The attempt limit of each step of the member's run.
    /// [`RunOptions::max_attempts_per_step`] takes precedence, and the queue's
    /// limit applies when neither is set.
    pub max_attempts: Option<u32>,
}

impl GroupMember {
    /// The key and the input, which identify the member in the member set. The
    /// attempt limit can change between two submissions of a group.
    fn identity(&self) -> (&str, &[u8]) {
        (&self.key, &self.input)
    }
}

/// The identities of `members` in key order, which compare as a member set.
fn member_set(members: &[GroupMember]) -> Vec<(&str, &[u8])> {
    let mut identities: Vec<_> = members.iter().map(GroupMember::identity).collect();
    identities.sort_unstable();
    identities
}

/// The members of one group in submission order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Manifest {
    pub(crate) group_id: RunId,
    pub(crate) members: Vec<GroupMember>,
}

/// The durable state of a group, read from its manifest and member records by
/// [`WorkflowView::group_status`](crate::WorkflowView::group_status).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupStatus {
    /// The group id.
    pub group_id: RunId,
    /// Number of members in the group's manifest.
    pub total: usize,
    /// Members submitted and not yet terminated.
    pub pending: usize,
    /// Members whose last recorded termination is a success.
    pub succeeded: usize,
    /// Members whose last recorded termination is a failure.
    pub failed: usize,
    /// Members whose last recorded termination is a cancellation.
    pub cancelled: usize,
}

/// A terminated member of a group, yielded by [`RunGroup::results`].
#[derive(Debug, Clone)]
pub struct MemberResult {
    /// The member's key.
    pub key: String,
    /// The outcome of the member's last run.
    pub outcome: TerminatedRun,
}

/// A member record as read back, with the key it is stored under.
pub(crate) struct MemberState {
    pub(crate) key: String,
    pub(crate) record: DurableMember,
}

impl MemberState {
    /// The member's terminal status, `None` while it is active.
    pub(crate) fn status(&self) -> Option<TerminalStatus> {
        self.record
            .terminated
            .as_ref()
            .map(|termination| termination.status.into())
    }
}

/// Whether `error` reports a change of the record of `group_id` in `namespace`,
/// or of one of its member records, after the read of a submission.
fn record_changed(namespace: &Namespace, group_id: &RunId, error: &Error) -> bool {
    matches!(
        error,
        Error::Queue(taquba::Error::KvCompareFailed { key })
            if *key == namespace.group_record(group_id)
                || key.starts_with(&namespace.group_member_records(group_id))
    )
}

/// The prefix of the manifest objects of `group_id`.
fn manifests_prefix(objects: &ObjectPrefix, group_id: &RunId) -> Path {
    objects.path(&format!("groups/{group_id}"))
}

/// The path of the manifest object `manifest_id` of `group_id`.
fn manifest_path(objects: &ObjectPrefix, group_id: &RunId, manifest_id: &str) -> Path {
    manifests_prefix(objects, group_id).join(manifest_id)
}

/// The record of `group_id` in `namespace`, with its stored bytes, when one
/// exists.
async fn group_record(
    queue: &QueueView,
    namespace: &Namespace,
    group_id: &RunId,
) -> Result<Option<(Vec<u8>, DurableGroupRecord)>> {
    match queue.kv_get(&namespace.group_record(group_id)).await? {
        Some(bytes) => Ok(Some((bytes.to_vec(), durable::decode(&bytes)?))),
        None => Ok(None),
    }
}

/// The manifest of the incarnation `manifest_id` of `group_id`, `None` when the
/// object is absent.
async fn manifest_object(
    memos: &MemoStore,
    group_id: &RunId,
    manifest_id: &str,
) -> Result<Option<Manifest>> {
    let objects = memos.objects();
    match objects
        .get(&manifest_path(objects, group_id, manifest_id))
        .await?
    {
        Some(bytes) => durable::decode(&bytes).map(Some),
        None => Ok(None),
    }
}

/// The incarnation of a group that its record identifies: the id of its
/// manifest and the manifest.
pub(crate) struct Incarnation {
    pub(crate) manifest_id: String,
    pub(crate) manifest: Manifest,
}

/// The incarnation that the record of `group_id` in `namespace` identifies,
/// when the record and the manifest exist.
pub(crate) async fn read_incarnation(
    queue: &QueueView,
    namespace: &Namespace,
    memos: &MemoStore,
    group_id: &RunId,
) -> Result<Option<Incarnation>> {
    let Some((_, record)) = group_record(queue, namespace, group_id).await? else {
        return Ok(None);
    };
    Ok(manifest_object(memos, group_id, &record.manifest_id)
        .await?
        .map(|manifest| Incarnation {
            manifest_id: record.manifest_id,
            manifest,
        }))
}

/// Every member record of the incarnation `manifest_id` of `group_id` in
/// `namespace` as stored, in key order.
async fn member_entries(
    queue: &QueueView,
    namespace: &Namespace,
    group_id: &RunId,
    manifest_id: &str,
) -> Result<Vec<MemberEntry>> {
    let prefix = namespace.group_members(group_id, manifest_id);
    let mut members = Vec::new();
    let mut entries =
        std::pin::pin!(queue.kv_entries(&prefix, .., KvOrder::Ascending, MEMBER_PAGE_SIZE));
    while let Some((kv_key, stored)) = entries.try_next().await? {
        let key = String::from_utf8_lossy(&kv_key[prefix.len()..]).into_owned();
        let record = durable::decode_or_absent(
            &stored,
            "group member record",
            &format_args!("{group_id}/{manifest_id}/{key}"),
        );
        members.push(MemberEntry {
            kv_key,
            key,
            stored,
            record,
        });
    }
    Ok(members)
}

/// A member record as stored, with its KV key and the member's key, and the
/// record, `None` for a record that fails to decode.
struct MemberEntry {
    kv_key: Vec<u8>,
    key: String,
    stored: Bytes,
    record: Option<DurableMember>,
}

/// Every member record of the incarnation `manifest_id` of `group_id` in
/// `namespace`, in key order. A record that fails to decode is skipped.
pub(crate) async fn read_members(
    queue: &QueueView,
    namespace: &Namespace,
    group_id: &RunId,
    manifest_id: &str,
) -> Result<Vec<MemberState>> {
    Ok(member_entries(queue, namespace, group_id, manifest_id)
        .await?
        .into_iter()
        .filter_map(|entry| {
            Some(MemberState {
                key: entry.key,
                record: entry.record?,
            })
        })
        .collect())
}

/// The durable state of the groups of a runtime. The manifests are under
/// `<memo_prefix>/groups/<group_id>/<manifest_id>` in the object store of the
/// memo store. In the runtime's namespace, the record of each group identifies
/// the manifest of its incarnation, and the member records are under
/// `workflow/<queue>/groups/<group_id>/<manifest_id>/`.
#[derive(Clone)]
pub(crate) struct GroupStore {
    memo_store: MemoStore,
    queue: Arc<Queue>,
    namespace: Namespace,
}

impl GroupStore {
    pub(crate) fn new(memo_store: MemoStore, queue: Arc<Queue>, namespace: Namespace) -> Self {
        Self {
            memo_store,
            queue,
            namespace,
        }
    }

    /// The record of `group_id`, with its stored bytes, when one exists.
    pub(crate) async fn record(
        &self,
        group_id: &RunId,
    ) -> Result<Option<(Vec<u8>, DurableGroupRecord)>> {
        group_record(self.queue.view(), &self.namespace, group_id).await
    }

    /// The incarnation that the record of `group_id` identifies.
    pub(crate) async fn incarnation(&self, group_id: &RunId) -> Result<Option<Incarnation>> {
        read_incarnation(
            self.queue.view(),
            &self.namespace,
            &self.memo_store,
            group_id,
        )
        .await
    }

    /// The manifest of the incarnation `manifest_id` of `group_id`.
    pub(crate) async fn manifest(
        &self,
        group_id: &RunId,
        manifest_id: &str,
    ) -> Result<Option<Manifest>> {
        manifest_object(&self.memo_store, group_id, manifest_id).await
    }

    /// Write `manifest` as a new incarnation of its group, at `now_ms`: a
    /// pending entry, the manifest object, then the record with a compare of
    /// its absence and of the pending entry, which the commit removes. The
    /// record commit of an owned group also applies the effects of `owned`,
    /// under its guard of the owner's step until the commit resolves. Returns
    /// the record with its stored bytes, or `None` when another record exists,
    /// the collection pass discarded the pending entry or the owner's queues
    /// changed. No record identifies the manifest of a record commit that
    /// failed a compare or the fence of the owner's claim, which deletes the
    /// object and then the pending entry. The manifest of a submission that
    /// ends before its record stays until the collection pass.
    async fn first_submission(
        &self,
        manifest: &Manifest,
        now_ms: u64,
        owned: Option<(SettlementEffects, OwnedRwLockReadGuard<bool>)>,
    ) -> Result<Option<(Vec<u8>, DurableGroupRecord)>> {
        let group_id = &manifest.group_id;
        let manifest_id = ulid::Ulid::new().to_string();
        let pending = self.namespace.pending_manifest(group_id, &manifest_id);
        let marked = durable::encode(&DurablePendingManifest::Writing {
            marked_at_ms: now_ms,
        });
        let entry = SettlementEffects::default().kv_put(pending.clone(), marked.clone());
        self.queue.commit_effects(entry).await?;
        let objects = self.memo_store.objects();
        let path = manifest_path(objects, group_id, &manifest_id);
        objects.put(&path, &durable::encode(manifest)).await?;
        let key = self.namespace.group_record(group_id);
        let record = DurableGroupRecord {
            manifest_id: manifest_id.clone(),
            terminal_at_ms: None,
        };
        let stored = durable::encode(&record);
        let (effects, guard) = owned.unzip();
        let effects = effects
            .unwrap_or_default()
            .kv_compare(KvCompare::absent(key.clone()))
            .kv_compare(KvCompare::value(pending.clone(), marked.clone()))
            .kv_delete(pending.clone())
            .kv_put(key, stored.clone());
        let queue = self.queue.clone();
        let commit = async move { queue.commit_effects(effects).await };
        match RuntimeCore::commit_owned(guard, commit).await {
            Ok(_) => Ok(Some((stored, record))),
            Err(err @ (taquba::Error::KvCompareFailed { .. } | taquba::Error::ClaimLost)) => {
                objects.delete(&path).await?;
                let entry = SettlementEffects::default()
                    .kv_compare(KvCompare::value(pending.clone(), marked))
                    .kv_delete(pending);
                match self.queue.commit_effects(entry).await {
                    Ok(_) | Err(taquba::Error::KvCompareFailed { .. }) => {}
                    Err(err) => return Err(err.into()),
                }
                match err {
                    taquba::Error::ClaimLost => Err(err.into()),
                    _ => Ok(None),
                }
            }
            Err(err) => Err(err.into()),
        }
    }

    /// Discard the pending manifest `manifest_id` of `group_id` whose entry
    /// contains `marked`: rewrite the entry as discarding, which fails the
    /// record commit of its submission, delete the manifest object, then delete
    /// the entry. An entry that another call changed first stays to that call.
    async fn discard_pending(
        &self,
        group_id: &RunId,
        manifest_id: &str,
        marked: Vec<u8>,
    ) -> Result<()> {
        let pending = self.namespace.pending_manifest(group_id, manifest_id);
        let discarding = durable::encode(&DurablePendingManifest::Discarding);
        if marked != discarding {
            let effects = SettlementEffects::default()
                .kv_compare(KvCompare::value(pending.clone(), marked))
                .kv_put(pending.clone(), discarding);
            match self.queue.commit_effects(effects).await {
                Ok(_) => {}
                Err(taquba::Error::KvCompareFailed { .. }) => return Ok(()),
                Err(err) => return Err(err.into()),
            }
        }
        let objects = self.memo_store.objects();
        objects
            .delete(&manifest_path(objects, group_id, manifest_id))
            .await?;
        let effects = SettlementEffects::default().kv_delete(pending);
        self.queue.commit_effects(effects).await?;
        Ok(())
    }

    /// The member record of `key` in the incarnation `manifest_id` of
    /// `group_id`, when one exists.
    pub(crate) async fn member(
        &self,
        group_id: &RunId,
        manifest_id: &str,
        key: &str,
    ) -> Result<Option<DurableMember>> {
        durable::kv_record(
            self.queue.view(),
            &self.namespace.group_member(group_id, manifest_id, key),
        )
        .await
    }

    /// Every member record of the incarnation `manifest_id` of `group_id`, in
    /// key order.
    pub(crate) async fn members(
        &self,
        group_id: &RunId,
        manifest_id: &str,
    ) -> Result<Vec<MemberState>> {
        read_members(self.queue.view(), &self.namespace, group_id, manifest_id).await
    }

    /// Removes the state of `group_id`. Fails with [`Error::GroupActive`] when
    /// a member is active at the commit of the removal. A group without a
    /// record has its removed incarnations collected.
    pub(crate) async fn forget(&self, group_id: &RunId) -> Result<()> {
        if self.remove_idle(group_id, None).await? {
            Ok(())
        } else {
            Err(Error::GroupActive(group_id.clone()))
        }
    }

    /// Remove the state of `group_id` while no member is active. The removal
    /// deletes `owned`, the index entry of an owned group, in its transaction.
    /// Returns `false` when a member is active at the commit of the removal. A
    /// group without a record has its removed incarnations collected and its
    /// index entry deleted.
    pub(crate) async fn remove_idle(
        &self,
        group_id: &RunId,
        owned: Option<Vec<u8>>,
    ) -> Result<bool> {
        loop {
            let Some((stored, record)) = self.record(group_id).await? else {
                self.collect_removed(group_id).await?;
                if let Some(index) = owned {
                    let effects = SettlementEffects::default().kv_delete(index);
                    self.queue.commit_effects(effects).await?;
                }
                return Ok(true);
            };
            let count = self.namespace.group_count_name(group_id);
            let mut removal = SettlementEffects::default().count_compare(count, 0);
            if let Some(index) = &owned {
                removal = removal.kv_delete(index.clone());
            }
            match self.remove(group_id, stored, &record, removal).await {
                Ok(()) => return Ok(true),
                Err(Error::Queue(taquba::Error::CountCompareFailed { .. })) => return Ok(false),
                Err(Error::Queue(taquba::Error::KvCompareFailed { .. })) => {}
                Err(err) => return Err(err),
            }
        }
    }

    /// Remove the record `stored` of `group_id` under its compare and the
    /// conditions of `effects`, in one transaction with the collection entry of
    /// its incarnation, then collect the incarnation. A member enqueue that
    /// read `stored` fails its compare after the removal.
    async fn remove(
        &self,
        group_id: &RunId,
        stored: Vec<u8>,
        record: &DurableGroupRecord,
        effects: SettlementEffects,
    ) -> Result<()> {
        let key = self.namespace.group_record(group_id);
        let collection = self.namespace.collection(group_id, &record.manifest_id);
        let effects = effects
            .kv_compare(KvCompare::value(key.clone(), stored))
            .kv_delete(key)
            .kv_put(collection, Vec::new());
        self.queue.commit_effects(effects).await?;
        self.collect(group_id, &record.manifest_id).await
    }

    /// Mark the incarnation `manifest_id` of `group_id` as terminated at
    /// `now_ms` with the terminal marker of `sweep`, when its record is not
    /// marked and its count is zero. After a change of the record or with an
    /// active member, the record stays as read.
    pub(crate) async fn mark_terminated(
        &self,
        group_id: &RunId,
        manifest_id: &str,
        sweep: &Sweep,
        now_ms: u64,
    ) -> Result<()> {
        let Some((stored, record)) = self.record(group_id).await? else {
            return Ok(());
        };
        if record.manifest_id != manifest_id || record.terminal_at_ms.is_some() {
            return Ok(());
        }
        let key = self.namespace.group_record(group_id);
        let marked = DurableGroupRecord {
            terminal_at_ms: Some(now_ms),
            ..record
        };
        let effects = SettlementEffects::default()
            .kv_compare(KvCompare::value(key.clone(), stored))
            .count_compare(self.namespace.group_count_name(group_id), 0)
            .kv_put(key, durable::encode(&marked));
        match self
            .queue
            .commit_effects(sweep.mark(effects, group_id, now_ms))
            .await
        {
            Ok(_)
            | Err(taquba::Error::KvCompareFailed { .. })
            | Err(taquba::Error::CountCompareFailed { .. }) => Ok(()),
            Err(err) => Err(err.into()),
        }
    }

    /// The keys and values of the entries of `section`, or of the entries of
    /// `group_id` within it.
    async fn incarnation_entries(
        &self,
        section: Section,
        group_id: Option<&RunId>,
    ) -> Result<Vec<(Vec<u8>, Bytes)>> {
        let prefix = self.namespace.prefix(section);
        let range = match group_id {
            Some(group_id) => self.namespace.entries_of(section, group_id),
            None => self.namespace.section_range(section),
        };
        Ok(self
            .queue
            .view()
            .kv_entries(prefix, range, KvOrder::Ascending, MEMBER_PAGE_SIZE)
            .try_collect()
            .await?)
    }

    /// Collect each removed incarnation of `group_id` whose collection entry
    /// remains.
    async fn collect_removed(&self, group_id: &RunId) -> Result<()> {
        for (key, _) in self
            .incarnation_entries(Section::Collections, Some(group_id))
            .await?
        {
            if let Some((group_id, manifest_id)) =
                self.namespace.incarnation_of(Section::Collections, &key)
            {
                self.collect(&group_id, &manifest_id).await?;
            }
        }
        Ok(())
    }

    /// The collection pass at `now_ms`: collect each removed incarnation of
    /// every group and discard each pending manifest older than
    /// [`PENDING_MANIFEST_AGE`].
    pub(crate) async fn collection_pass(&self, now_ms: u64) -> Result<()> {
        for (key, _) in self.incarnation_entries(Section::Collections, None).await? {
            if let Some((group_id, manifest_id)) =
                self.namespace.incarnation_of(Section::Collections, &key)
            {
                self.collect(&group_id, &manifest_id).await?;
            }
        }
        let age = PENDING_MANIFEST_AGE.as_millis() as u64;
        for (key, marked) in self
            .incarnation_entries(Section::PendingManifests, None)
            .await?
        {
            let Some((group_id, manifest_id)) = self
                .namespace
                .incarnation_of(Section::PendingManifests, &key)
            else {
                continue;
            };
            let entry: Option<DurablePendingManifest> = durable::decode_or_absent(
                &marked,
                "pending manifest",
                &format_args!("{group_id}/{manifest_id}"),
            );
            if let Some(DurablePendingManifest::Writing { marked_at_ms }) = entry
                && marked_at_ms.saturating_add(age) > now_ms
            {
                continue;
            }
            self.discard_pending(&group_id, &manifest_id, marked.to_vec())
                .await?;
        }
        Ok(())
    }

    /// Delete the state of the removed incarnation `manifest_id` of `group_id`:
    /// the run records, run KV entries and objects of every run of its members,
    /// its member records, its manifest object and then its collection entry. A
    /// run id of a member contains the incarnation, so the objects of every
    /// submission of the run id belong to it. Each step repeats without harm.
    async fn collect(&self, group_id: &RunId, manifest_id: &str) -> Result<()> {
        let entries =
            member_entries(self.queue.view(), &self.namespace, group_id, manifest_id).await?;
        let run_ids: Vec<RunId> = entries
            .iter()
            .filter_map(|entry| Some((&entry.key, entry.record.as_ref()?)))
            .flat_map(|(key, record)| {
                (0..=rerun_of(&record.run_id))
                    .map(move |rerun| member_run_id(group_id, manifest_id, key, rerun))
            })
            .collect();
        for run_id in &run_ids {
            delete_run_state(&self.queue, &self.namespace, run_id, None).await?;
        }
        for page in run_ids.chunks(MEMBER_PAGE_SIZE) {
            let deletes = page.iter().map(|run_id| self.namespace.run(run_id));
            let effects = SettlementEffects::default().kv_deletes(deletes.collect());
            self.queue.commit_effects(effects).await?;
        }
        for run_id in &run_ids {
            for submission in self.memo_store.submissions(run_id).await? {
                self.memo_store.clear_submission(run_id, submission).await?;
            }
        }
        let member_keys: Vec<Vec<u8>> = entries.into_iter().map(|entry| entry.kv_key).collect();
        for page in member_keys.chunks(MEMBER_PAGE_SIZE) {
            let effects = SettlementEffects::default().kv_deletes(page.to_vec());
            self.queue.commit_effects(effects).await?;
        }
        let objects = self.memo_store.objects();
        objects
            .delete(&manifest_path(objects, group_id, manifest_id))
            .await?;
        let effects = SettlementEffects::default()
            .kv_delete(self.namespace.collection(group_id, manifest_id));
        self.queue.commit_effects(effects).await?;
        Ok(())
    }
}

impl Clearable for GroupStore {
    type Error = Error;

    /// A record without the terminal time of the marker belongs to a member
    /// enqueue after the marking, or to a later marking with its own marker. A
    /// group without a record has its removed incarnations collected.
    async fn clear(&self, group_id: &RunId, marked_at_ms: u64) -> Result<Cleared> {
        let removed = Cleared::Removed {
            keys: Vec::new(),
            guard: None,
        };
        let Some((stored, record)) = self.record(group_id).await? else {
            self.collect_removed(group_id).await?;
            return Ok(removed);
        };
        if record.terminal_at_ms != Some(marked_at_ms) {
            return Ok(Cleared::Superseded);
        }
        let effects = SettlementEffects::default();
        match self.remove(group_id, stored, &record, effects).await {
            Ok(()) => Ok(removed),
            Err(Error::Queue(taquba::Error::KvCompareFailed { .. })) => Ok(Cleared::Superseded),
            Err(err) => Err(err),
        }
    }
}

/// A group of runs of one runtime, identified by a group id. Obtained from
/// [`WorkflowRuntime::group`](crate::WorkflowRuntime::group) or
/// [`WorkflowRuntime::new_group`](crate::WorkflowRuntime::new_group). A clone
/// copies an `Arc` and the group id.
///
/// The group's members are identified by key. A member's run id is derived from
/// the group's incarnation, its key and its count of earlier runs, so the same
/// input submitted to two groups, or to a group again after a
/// [`forget`](Self::forget), runs twice. A second [`submit`](Self::submit) of
/// the group runs every member that did not succeed again under a new run id,
/// which does not share the state of the earlier run. The group's membership is
/// a durable manifest, so [`results`](Self::results), [`status`](Self::status),
/// [`cancel`](Self::cancel) and [`forget`](Self::forget) work after a restart.
/// The state of the group belongs to its runtime, and a runtime with another
/// queue name does not read it.
#[derive(Clone)]
pub struct RunGroup {
    runtime: Arc<RuntimeCore>,
    id: RunId,
    /// The owner of an owned group, which owns each member.
    owner: Option<Owner>,
}

impl RunGroup {
    pub(crate) fn new(runtime: Arc<RuntimeCore>, id: RunId) -> Self {
        Self {
            runtime,
            id,
            owner: None,
        }
    }

    /// The group `name` of `owner`, under the id that [`owned_group_id`]
    /// derives.
    pub(crate) fn owned(runtime: Arc<RuntimeCore>, owner: Owner, name: &str) -> Self {
        Self {
            runtime,
            id: owned_group_id(&owner.run, name),
            owner: Some(owner),
        }
    }

    /// The group id.
    pub fn id(&self) -> &RunId {
        &self.id
    }

    /// The reference of the group, which a run of any runtime on the same
    /// [`Queue`] waits for with
    /// [`StepOutcome::continue_on_group`](crate::StepOutcome::continue_on_group).
    pub fn reference(&self) -> GroupRef {
        GroupRef::new(self.core().namespace.queue().clone(), self.id.clone())
    }

    fn core(&self) -> &RuntimeCore {
        &self.runtime
    }

    fn store(&self) -> &GroupStore {
        &self.core().group_store
    }

    /// The group's incarnation, or [`Error::GroupNotFound`] without a record or
    /// a manifest.
    pub(crate) async fn incarnation(&self) -> Result<Incarnation> {
        self.store()
            .incarnation(&self.id)
            .await?
            .ok_or_else(|| Error::GroupNotFound(self.id.clone()))
    }

    /// The group's manifest, or [`Error::GroupNotFound`] when the manifest is
    /// absent.
    pub(crate) async fn manifest(&self) -> Result<Manifest> {
        Ok(self.incarnation().await?.manifest)
    }

    /// Every member record of the group's incarnation in key order, empty for a
    /// group without a record.
    pub(crate) async fn members(&self) -> Result<Vec<MemberState>> {
        match self.store().record(&self.id).await? {
            Some((_, record)) => self.store().members(&self.id, &record.manifest_id).await,
            None => Ok(Vec::new()),
        }
    }

    /// Submit `members` as the group's members. The first submission writes the
    /// group's manifest. A later submission with a different member set is
    /// rejected with [`Error::GroupMismatch`], and a later submission with the
    /// same set submits every member whose last recorded termination is not a
    /// success, so a group is re-submitted after a crash or to run its failed
    /// members again. The member set compares keys and inputs in any order, and
    /// a later submission applies its own attempt limits. Two members with one
    /// key are rejected with [`Error::DuplicateMemberKey`]. `options` applies
    /// to every member, and an owner in it is rejected with
    /// [`Error::OwnerInGroupOptions`]. A submission that fails returns after
    /// the members submitted so far, and a repeat of the call submits the rest.
    pub async fn submit(&self, members: Vec<GroupMember>, options: &RunOptions) -> Result<()> {
        if options.owner.is_some() {
            return Err(Error::OwnerInGroupOptions(self.id.clone()));
        }
        let mut seen = std::collections::HashSet::new();
        for member in &members {
            if !seen.insert(member.key.as_str()) {
                return Err(Error::DuplicateMemberKey(member.key.clone()));
            }
        }
        let manifest = Manifest {
            group_id: self.id.clone(),
            members,
        };
        let options = RunOptions {
            owner: self.owner.clone(),
            ..options.clone()
        };
        let options = &options;
        loop {
            let (stored, record) = match self.store().record(&self.id).await? {
                None => match self.first_submission(&manifest).await? {
                    Some(written) => written,
                    None => continue,
                },
                Some((stored, record)) => {
                    let existing = self
                        .store()
                        .manifest(&self.id, &record.manifest_id)
                        .await?
                        .ok_or_else(|| Error::GroupNotFound(self.id.clone()))?;
                    if member_set(&existing.members) != member_set(&manifest.members) {
                        return Err(Error::GroupMismatch(self.id.clone()));
                    }
                    (stored, record)
                }
            };
            let members = manifest.members.clone();
            match self
                .submit_members(&record, members, options, &stored)
                .await
            {
                Err(err) if record_changed(&self.core().namespace, &self.id, &err) => {}
                submitted => return submitted,
            }
        }
    }

    /// The first submission of `manifest`: the effects of the owner for an
    /// owned group, under the guard of the owner's step, then
    /// [`GroupStore::first_submission`]. Fails with [`Error::OwnerStepEnded`]
    /// once the owner's step has ended.
    async fn first_submission(
        &self,
        manifest: &Manifest,
    ) -> Result<Option<(Vec<u8>, DurableGroupRecord)>> {
        let core = self.core();
        let owned = match &self.owner {
            Some(owner) => {
                let guard = core.open_owned_submission(owner).await?;
                let index = core.namespace.owned_group(&owner.run, &self.id);
                let effects = SettlementEffects::default().kv_put(index, Vec::new());
                Some((core.owned_work_effects(effects, owner).await?, guard))
            }
            None => None,
        };
        let now_ms = core.clock.now_ms();
        let written = self.store().first_submission(manifest, now_ms, owned).await;
        match (written, &self.owner) {
            (Err(Error::Queue(taquba::Error::ClaimLost)), Some(owner)) => {
                Err(Error::OwnerStepEnded(owner.run.run_id.clone()))
            }
            (written, _) => written,
        }
    }

    /// Submit the members of the group's manifest whose last recorded
    /// termination is not a success: a member still active continues, and the
    /// rest run, with the attempt limits of the first submission. Returns
    /// [`Error::GroupNotFound`] for a group never submitted. `options` applies
    /// as in [`submit`](Self::submit).
    pub async fn resume(&self, options: &RunOptions) -> Result<()> {
        if options.owner.is_some() {
            return Err(Error::OwnerInGroupOptions(self.id.clone()));
        }
        loop {
            let Some((stored, record)) = self.store().record(&self.id).await? else {
                return Err(Error::GroupNotFound(self.id.clone()));
            };
            let manifest = self
                .store()
                .manifest(&self.id, &record.manifest_id)
                .await?
                .ok_or_else(|| Error::GroupNotFound(self.id.clone()))?;
            match self
                .submit_members(&record, manifest.members, options, &stored)
                .await
            {
                Err(err) if record_changed(&self.core().namespace, &self.id, &err) => {}
                resumed => return resumed,
            }
        }
    }

    /// Submit each of `members` without an active or a succeeded run in the
    /// incarnation of `record`, under the record of the group as `stored`
    /// contains it. After a marking, the first enqueue alone clears the
    /// terminal time, and the other enqueues compare the cleared record.
    async fn submit_members(
        &self,
        record: &DurableGroupRecord,
        members: Vec<GroupMember>,
        options: &RunOptions,
        stored: &[u8],
    ) -> Result<()> {
        let manifest_id = &record.manifest_id;
        let namespace = &self.core().namespace;
        let mut entries: HashMap<String, MemberEntry> =
            member_entries(self.core().queue.view(), namespace, &self.id, manifest_id)
                .await?
                .into_iter()
                .map(|entry| (entry.key.clone(), entry))
                .collect();
        let mut runs = members.into_iter().filter_map(|member| {
            let entry = entries.remove(&member.key);
            let current = entry.as_ref().and_then(|entry| entry.record.as_ref());
            let run_id = submission_run_id(&self.id, manifest_id, &member.key, current)?;
            let key = namespace.group_member(&self.id, manifest_id, &member.key);
            let compare = match entry {
                Some(entry) => KvCompare::value(key, entry.stored.to_vec()),
                None => KvCompare::absent(key),
            };
            Some(MemberRun {
                member,
                run_id,
                compare,
            })
        });
        let mut stored = stored.to_vec();
        if record.terminal_at_ms.is_some() {
            let Some(run) = runs.next() else {
                return Ok(());
            };
            let unmarked = durable::encode(&DurableGroupRecord {
                terminal_at_ms: None,
                ..record.clone()
            });
            self.submit_run(manifest_id, run, options, &stored, Some(&unmarked))
                .await?;
            stored = unmarked;
        }
        let stored = &stored;
        let mut submissions = stream::iter(runs)
            .map(|run| self.submit_run(manifest_id, run, options, stored, None))
            .buffer_unordered(SUBMIT_CONCURRENCY);
        while submissions.try_next().await?.is_some() {}
        Ok(())
    }

    /// Submit `run` in the incarnation `manifest_id`, with a compare of the
    /// group record `stored`, a compare of the member record and the write of
    /// `unmarked`.
    async fn submit_run(
        &self,
        manifest_id: &str,
        run: MemberRun,
        options: &RunOptions,
        stored: &[u8],
        unmarked: Option<&[u8]>,
    ) -> Result<()> {
        let MemberRun {
            member,
            run_id,
            compare,
        } = run;
        let membership = Membership {
            group_id: self.id.clone(),
            manifest_id: manifest_id.to_string(),
            key: member.key,
            record: Some(stored.to_vec()),
            unmarked: unmarked.map(<[u8]>::to_vec),
            member: Some(compare),
        };
        let spec = RunSpec {
            run_id,
            input: member.input,
            options: RunOptions {
                max_attempts_per_step: options.max_attempts_per_step.or(member.max_attempts),
                ..options.clone()
            },
            effects: SettlementEffects::default(),
        };
        self.runtime.submit_member(&membership, spec).await?;
        Ok(())
    }

    /// The members of the manifest as each one terminates, in completion order.
    /// A member already terminated is yielded at once. Every member must be
    /// submitted before the call. After the last member is yielded without an
    /// error, the record of the incarnation is marked as terminated while no
    /// member is active and the record is not marked, and the group retention
    /// sweep counts the window from the mark. A failed marking is logged.
    async fn terminations(&self) -> Result<impl Stream<Item = Result<MemberState>> + use<>> {
        let Incarnation {
            manifest_id,
            manifest,
        } = self.incarnation().await?;
        let failed = Arc::new(AtomicBool::new(false));
        let waits: FuturesUnordered<_> = manifest
            .members
            .into_iter()
            .map(|member| {
                let group = self.clone();
                let manifest_id = manifest_id.clone();
                let failed = failed.clone();
                async move {
                    let record = group.wait_member(&manifest_id, &member.key).await;
                    if record.is_err() {
                        failed.store(true, Ordering::Relaxed);
                    }
                    Ok(MemberState {
                        key: member.key,
                        record: record?,
                    })
                }
            })
            .collect();
        let group = self.clone();
        let marker = stream::once(async move {
            if failed.load(Ordering::Relaxed) {
                return;
            }
            if let Err(err) = group.mark_terminated(&manifest_id).await {
                warn!(group_id = %group.id, "group terminal marker write failed: {err}");
            }
        })
        .filter_map(|()| async { None::<Result<MemberState>> });
        Ok(waits.chain(marker))
    }

    /// The members' results as each one terminates, in completion order. A
    /// member already terminated is yielded at once. Returns
    /// [`Error::GroupNotFound`] for a group never submitted.
    pub async fn results(&self) -> Result<impl Stream<Item = Result<MemberResult>> + use<>> {
        let terminations = self.terminations().await?;
        let group = self.clone();
        Ok(terminations.then(move |member| {
            let group = group.clone();
            async move { group.member_result(member?).await }
        }))
    }

    /// The result of the member `key` once it terminates. A member already
    /// terminated is returned at once. Returns [`Error::GroupNotFound`] for a
    /// group never submitted and [`Error::MemberNotFound`] for a key outside
    /// the group's manifest.
    pub async fn result(&self, key: &str) -> Result<MemberResult> {
        let Incarnation {
            manifest_id,
            manifest,
        } = self.incarnation().await?;
        let record = match self.wait_member(&manifest_id, key).await {
            Err(Error::MemberNotSubmitted { .. }) => {
                return Err(self.missing_member(&manifest, key));
            }
            record => record?,
        };
        self.member_result(MemberState {
            key: key.to_string(),
            record,
        })
        .await
    }

    /// The error for the member `key` of `manifest` without a member record:
    /// [`Error::MemberNotFound`] for a key outside the manifest and
    /// [`Error::MemberNotSubmitted`] otherwise.
    fn missing_member(&self, manifest: &Manifest, key: &str) -> Error {
        let id = self.id.clone();
        let key = key.to_string();
        if manifest.members.iter().any(|member| member.key == key) {
            Error::MemberNotSubmitted { group_id: id, key }
        } else {
            Error::MemberNotFound { group_id: id, key }
        }
    }

    /// The result of the terminated member `member`.
    async fn member_result(&self, member: MemberState) -> Result<MemberResult> {
        let run_id = member.record.run_id;
        let termination = member
            .record
            .terminated
            .ok_or_else(|| Error::InconsistentRunState(run_id.clone()))?;
        let outcome = self
            .core()
            .view
            .outcome_of(&run_id, termination)
            .await?
            .ok_or(Error::RunNotFound(run_id))?;
        Ok(MemberResult {
            key: member.key,
            outcome,
        })
    }

    /// The group's durable state, as
    /// [`WorkflowView::group_status`](crate::WorkflowView::group_status) reads
    /// it. Returns [`Error::GroupNotFound`] for a group never submitted.
    pub async fn status(&self) -> Result<GroupStatus> {
        self.core()
            .view
            .group_status(&self.id)
            .await?
            .ok_or_else(|| Error::GroupNotFound(self.id.clone()))
    }

    /// Request cancellation of every active member for `reason`, as
    /// [`WorkflowRuntime::cancel`](crate::WorkflowRuntime::cancel) does for one
    /// run. Returns the number of members whose request was recorded.
    pub async fn cancel(&self, reason: Option<String>) -> Result<usize> {
        let reason = &reason;
        let mut cancellations = stream::iter(
            self.members()
                .await?
                .into_iter()
                .filter(|member| member.status().is_none()),
        )
        .map(|member| async move {
            self.runtime
                .cancel_run(&member.record.run_id, reason.clone())
                .await
        })
        .buffer_unordered(SUBMIT_CONCURRENCY);
        let mut cancelled = 0;
        while let Some(outcome) = cancellations.try_next().await? {
            cancelled += usize::from(outcome != CancelRunOutcome::NotActive);
        }
        Ok(cancelled)
    }

    /// Wait until the member `key` of the incarnation `manifest_id` terminates
    /// and return its record. Returns [`Error::MemberNotSubmitted`] for a
    /// member without a record.
    async fn wait_member(&self, manifest_id: &str, key: &str) -> Result<DurableMember> {
        let member = |member: Option<DurableMember>| {
            member.ok_or_else(|| Error::MemberNotSubmitted {
                group_id: self.id.clone(),
                key: key.to_string(),
            })
        };
        let record = member(self.store().member(&self.id, manifest_id, key).await?)?;
        if record.terminated.is_some() {
            return Ok(record);
        }
        let run_id = record.run_id;
        self.core().wait_run(&run_id).await?;
        // The pointer and the member record change in one transaction, so the
        // record of a run without a pointer is terminated.
        let record = member(self.store().member(&self.id, manifest_id, key).await?)?;
        if record.terminated.is_none() {
            return Err(Error::InconsistentRunState(run_id));
        }
        Ok(record)
    }

    /// Mark the incarnation `manifest_id` of the group as terminated, with its
    /// terminal marker, while no member is active. No marker is written without
    /// [`group_retention`](crate::WorkflowRuntimeBuilder::group_retention) on
    /// the builder.
    async fn mark_terminated(&self, manifest_id: &str) -> Result<()> {
        let core = self.core();
        match &core.group_sweep {
            Some(sweep) => {
                let now_ms = core.clock.now_ms();
                self.store()
                    .mark_terminated(&self.id, manifest_id, sweep, now_ms)
                    .await
            }
            None => Ok(()),
        }
    }

    /// Remove the group's state: its manifest, member records and the memo
    /// entries, result objects and terminal records of its members. A later
    /// [`submit`](Self::submit) with the same id starts a new incarnation of
    /// the group. Returns [`Error::GroupActive`] and keeps the group's state
    /// for a group with an active member, also for a member submitted during
    /// the call. The removal is one transaction, and a call that ends after it
    /// leaves the deletion of the state to a repeat of the call or to the
    /// collection pass of the runtime. A transaction deletes the records of
    /// 1,000 members.
    pub async fn forget(&self) -> Result<()> {
        self.store().forget(&self.id).await
    }
}

/// A group of runs owned by the run of a step, identified by the owner and a
/// name. Obtained from
/// [`WorkflowRuntime::owned_group`](crate::WorkflowRuntime::owned_group). A
/// clone copies an `Arc`, the owner and the group id.
///
/// Each member is an owned run of the owner, which the owner's termination
/// cancels. A later step of the owner's run gets the same group from its own
/// [`Delivery::owner`](crate::Delivery::owner) and the name. A new submission
/// of the owner's run id has its own groups. The group lives as long as the
/// owner's run, and the removal of the owner's state removes the group, so the
/// type omits `forget` and `resume`. An owner on a runtime without
/// [`memo_retention`](crate::WorkflowRuntimeBuilder::memo_retention) keeps its
/// groups, and an owner that never terminates keeps every group it submits.
/// Apart from the owner, the group behaves as a [`RunGroup`].
#[derive(Clone)]
pub struct OwnedRunGroup {
    group: RunGroup,
}

impl OwnedRunGroup {
    pub(crate) fn new(group: RunGroup) -> Self {
        Self { group }
    }

    /// The group id, which the runtime derives from the owner and the name.
    pub fn id(&self) -> &RunId {
        self.group.id()
    }

    /// The reference of the group, as [`RunGroup::reference`] returns it.
    pub fn reference(&self) -> GroupRef {
        self.group.reference()
    }

    /// Submit `members` as the group's members, as [`RunGroup::submit`] submits
    /// them, with the owner of the group as the owner of each member. A
    /// submission that writes the group or runs a member must happen during a
    /// step of the owner's run and fails with [`Error::OwnerStepEnded`]
    /// otherwise. An owner in `options` is rejected with
    /// [`Error::OwnerInGroupOptions`].
    pub async fn submit(&self, members: Vec<GroupMember>, options: &RunOptions) -> Result<()> {
        self.group.submit(members, options).await
    }

    /// The members' results as each one terminates. See [`RunGroup::results`].
    pub async fn results(&self) -> Result<impl Stream<Item = Result<MemberResult>> + use<>> {
        self.group.results().await
    }

    /// The result of the member `key` once it terminates. See
    /// [`RunGroup::result`].
    pub async fn result(&self, key: &str) -> Result<MemberResult> {
        self.group.result(key).await
    }

    /// The group's durable state. See [`RunGroup::status`].
    pub async fn status(&self) -> Result<GroupStatus> {
        self.group.status().await
    }

    /// Request cancellation of every active member for `reason`. See
    /// [`RunGroup::cancel`].
    pub async fn cancel(&self, reason: Option<String>) -> Result<usize> {
        self.group.cancel(reason).await
    }
}

impl RuntimeCore {
    /// The collection loop of the groups: a pass when the worker starts, then
    /// one every [`PENDING_MANIFEST_AGE`], until `stop` is cancelled. A failed
    /// pass is logged, and the next pass retries.
    pub(crate) async fn run_group_collection(&self, stop: CancellationToken) {
        run_periodically(PENDING_MANIFEST_AGE, &stop, (), |()| async {
            if let Err(err) = self.group_collection_pass().await {
                warn!("group collection pass failed: {err}");
            }
        })
        .await;
    }

    /// One collection pass of the groups: the pass of the group store, then the
    /// removal of the groups of each ended owner. A failure of one owner is
    /// logged, and the pass continues with the next owner.
    pub(crate) async fn group_collection_pass(&self) -> Result<()> {
        let stored = self.group_store.collection_pass(self.clock.now_ms()).await;
        let owners = self.remove_ended_owners().await;
        stored.and(owners)
    }

    /// Remove the groups of each owner of [`Section::EndedOwners`], and then
    /// the entry of an owner without a group left. A group with an active
    /// member after the cancel of its members stays for the next pass.
    async fn remove_ended_owners(&self) -> Result<()> {
        let namespace = &self.namespace;
        let prefix = namespace.prefix(Section::EndedOwners);
        let range = namespace.section_range(Section::EndedOwners);
        let mut entries = std::pin::pin!(self.queue.view().kv_entries(
            prefix,
            range,
            KvOrder::Ascending,
            MEMBER_PAGE_SIZE
        ));
        while let Some((key, _)) = entries.try_next().await? {
            let Some(owner) = namespace.owner_of_ended(&key) else {
                warn!(key = %String::from_utf8_lossy(&key), "ended owner entry without an owner");
                continue;
            };
            match self.remove_owned(&owner).await {
                Ok(true) => {
                    let effects = SettlementEffects::default().kv_delete(key);
                    self.queue.commit_effects(effects).await?;
                }
                Ok(false) => {}
                Err(err) => {
                    let owner = owner.header_value();
                    warn!(owner = %owner, "removal of the groups of an ended owner failed: {err}");
                }
            }
        }
        Ok(())
    }

    /// Remove each group of `owner`. Returns whether every group is removed.
    async fn remove_owned(&self, owner: &OwnerRef) -> Result<bool> {
        let prefix = self.namespace.prefix(Section::OwnedGroups);
        let range = self.namespace.owned_groups(owner);
        let mut index = std::pin::pin!(self.queue.view().kv_entries(
            prefix,
            range,
            KvOrder::Ascending,
            MEMBER_PAGE_SIZE
        ));
        let mut removed = true;
        while let Some((key, _)) = index.try_next().await? {
            let Some(group_id) = self.namespace.group_of_owned(&key) else {
                continue;
            };
            removed &= self.remove_owned_group(&group_id, key).await?;
        }
        Ok(removed)
    }

    /// Remove the group `group_id` of an ended owner with its index entry
    /// `index`. The active members of a group are cancelled, as the cancel job
    /// of the owner does, and the removal runs again. Returns whether the group
    /// is removed.
    async fn remove_owned_group(&self, group_id: &RunId, index: Vec<u8>) -> Result<bool> {
        let store = &self.group_store;
        if store.remove_idle(group_id, Some(index.clone())).await? {
            return Ok(true);
        }
        if let Some((_, record)) = store.record(group_id).await? {
            let members = store.members(group_id, &record.manifest_id).await?;
            let mut cancels = stream::iter(members.into_iter().filter(|m| m.status().is_none()))
                .map(|member| async move {
                    self.cancel_run_with(
                        &member.record.run_id,
                        Some(OWNER_TERMINATED.to_string()),
                        CancelOrigin::Owner,
                    )
                    .await
                })
                .buffer_unordered(SUBMIT_CONCURRENCY);
            while cancels.try_next().await?.is_some() {}
        }
        store.remove_idle(group_id, Some(index)).await
    }

    /// Build the effects that advance the run of `claimed` to a step that waits
    /// for the count of `group` until `timeout` from now. The group can belong
    /// to any runtime on the queue, and a group without a record is
    /// [`Error::GroupNotFound`].
    pub(crate) async fn advance_on_group(
        &self,
        claimed: &ClaimedStep<'_>,
        payload: Vec<u8>,
        group: &GroupRef,
        timeout: Duration,
    ) -> Result<SettlementEffects> {
        let namespace = group.namespace();
        let record = namespace.group_record(group.id());
        if self.queue.view().kv_get(&record).await?.is_none() {
            return Err(Error::GroupNotFound(group.id().clone()));
        }
        let opts = StepEnqueueOpts {
            run_at: Some(self.run_at_after(timeout)),
            wait: Some(StepWait::Count(namespace.group_count_name(group.id()))),
            ..claimed.next_step_opts()
        };
        Ok(self.advance(claimed, payload, opts))
    }
}

/// The member record written with a member's submission.
pub(crate) fn pending_member(run_id: &RunId) -> DurableMember {
    DurableMember {
        run_id: run_id.clone(),
        terminated: None,
    }
}

/// The member record written by the settlement that terminates a member.
pub(crate) fn terminated_member(run_id: &RunId, termination: DurableTermination) -> DurableMember {
    DurableMember {
        run_id: run_id.clone(),
        terminated: Some(termination),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    use super::*;
    use crate::runner::{Step, StepError, StepOutcome, StepRunner};
    use crate::runtime::{RunSpec, WorkflowRuntime};
    use crate::terminal::{CancelOrigin, RunTermination};
    use taquba::Clock;
    use taquba::object_store::ObjectStore;
    use taquba::object_store::memory::InMemory;
    use taquba::object_store::throttle::{ThrottleConfig, ThrottledStore};

    use crate::test_util::{ns, open_queue, open_queue_at, qn, rid};
    use crate::view::{RunState, StepRef};

    /// Continues once, then succeeds with the step number.
    struct TwoSteps;

    impl StepRunner for TwoSteps {
        async fn run_step(&self, step: &Step) -> std::result::Result<StepOutcome, StepError> {
            if step.step_number == 0 {
                Ok(StepOutcome::continue_now(step.payload.clone()))
            } else {
                Ok(StepOutcome::Succeed {
                    result: step.step_number.to_string().into_bytes(),
                })
            }
        }
    }

    fn member(key: &str) -> GroupMember {
        GroupMember {
            key: key.to_string(),
            input: key.as_bytes().to_vec(),
            max_attempts: None,
        }
    }

    /// The run id of run `rerun` of the member `key` of the incarnation of
    /// `group`.
    async fn member_run(group: &RunGroup, key: &str, rerun: u32) -> RunId {
        let manifest_id = group.incarnation().await.unwrap().manifest_id;
        member_run_id(group.id(), &manifest_id, key, rerun)
    }

    /// Fails each run, and counts the runs.
    struct Failing(Arc<AtomicU32>);

    impl StepRunner for Failing {
        async fn run_step(&self, _: &Step) -> std::result::Result<StepOutcome, StepError> {
            let run = self.0.fetch_add(1, Ordering::SeqCst);
            Ok(StepOutcome::Fail {
                reason: format!("run {run}"),
            })
        }
    }

    #[test]
    fn rerun_of_reads_the_rerun_number_of_a_member_run_id() {
        for rerun in [0, 1, 12] {
            assert_eq!(
                rerun_of(&member_run_id(&rid("g"), "m", "a/b", rerun)),
                rerun
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_member_run_again_does_not_replay_the_step_outputs_of_its_earlier_run() {
        let (queue, store) = open_queue().await;
        let runs = Arc::new(AtomicU32::new(0));
        let runtime = WorkflowRuntime::builder(queue, store, Failing(runs.clone()))
            .step_output_replay()
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        let worker = runtime.spawn(std::future::pending::<()>());
        let mut results = Vec::new();
        for _ in 0..2 {
            group
                .submit(vec![member("a")], &RunOptions::default())
                .await
                .unwrap();
            let mut member: Vec<MemberResult> =
                tokio::time::timeout(Duration::from_secs(10), async {
                    group.results().await.unwrap().try_collect().await
                })
                .await
                .expect("results finished in time")
                .unwrap();
            results.push(member.remove(0));
        }
        worker.shutdown().await.unwrap();

        assert_eq!(runs.load(Ordering::SeqCst), 2);
        assert_eq!(results[0].outcome.run_id, member_run(&group, "a", 0).await);
        assert_eq!(results[1].outcome.run_id, member_run(&group, "a", 1).await);
        let termination = &results[1].outcome.termination;
        assert_eq!(termination.error.as_deref(), Some("run 1"));
    }

    #[tokio::test(start_paused = true)]
    async fn membership_holds_across_steps_and_terminations_wait_for_the_last_one() {
        let (queue, store) = open_queue().await;
        let runtime = WorkflowRuntime::builder(queue.clone(), store, TwoSteps)
            .poll_interval(Duration::from_millis(10))
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        group
            .submit(vec![member("a"), member("b")], &RunOptions::default())
            .await
            .unwrap();
        let pending = group.members().await.unwrap();
        assert_eq!(pending.len(), 2);
        assert!(pending.iter().all(|m| m.status().is_none()));
        assert_eq!(pending[0].record.run_id, member_run(&group, "a", 0).await);

        assert!(matches!(
            group.submit(vec![member("a"), member("a")], &RunOptions::default()).await,
            Err(Error::DuplicateMemberKey(key)) if key == "a"
        ));

        let worker = runtime.spawn(std::future::pending::<()>());
        let terminated: Vec<MemberResult> = tokio::time::timeout(Duration::from_secs(10), async {
            group.results().await.unwrap().try_collect().await
        })
        .await
        .expect("results finished in time")
        .unwrap();
        assert_eq!(terminated.len(), 2);
        for m in &terminated {
            let termination = &m.outcome.termination;
            assert_eq!(termination.status, TerminalStatus::Succeeded);
            assert_eq!(
                termination.final_step.number, 1,
                "the member terminated at its second step"
            );
            assert_eq!(m.outcome.result.as_deref(), Some(b"1".as_slice()));
        }
        let status = group.status().await.unwrap();
        assert_eq!((status.total, status.succeeded, status.pending), (2, 2, 0));

        // A member already terminated is yielded again at once.
        let again: Vec<MemberResult> = group.results().await.unwrap().try_collect().await.unwrap();
        assert_eq!(again.len(), 2);
        worker.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_member_result_waits_for_the_member_and_names_what_is_missing() {
        let (queue, store) = open_queue().await;
        let runtime = WorkflowRuntime::builder(queue, store, TwoSteps)
            .poll_interval(Duration::from_millis(10))
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        group
            .submit(vec![member("a"), member("b")], &RunOptions::default())
            .await
            .unwrap();

        let worker = runtime.spawn(std::future::pending::<()>());
        let result = tokio::time::timeout(Duration::from_secs(10), group.result("b"))
            .await
            .expect("result finished in time")
            .unwrap();
        assert_eq!(result.key, "b");
        assert_eq!(result.outcome.run_id, member_run(&group, "b", 0).await);
        assert_eq!(result.outcome.result.as_deref(), Some(b"1".as_slice()));
        worker.shutdown().await.unwrap();

        assert!(matches!(
            group.result("c").await,
            Err(Error::MemberNotFound { key, .. }) if key == "c"
        ));
        assert!(matches!(
            runtime.group(rid("none")).result("a").await,
            Err(Error::GroupNotFound(id)) if id == "none"
        ));
        // A manifest written without its members, as a crash leaves it.
        let unsubmitted = runtime.group(rid("h"));
        let manifest = Manifest {
            group_id: rid("h"),
            members: vec![member("a")],
        };
        unsubmitted
            .store()
            .first_submission(&manifest, 0, None)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            unsubmitted.result("a").await,
            Err(Error::MemberNotSubmitted { key, .. }) if key == "a"
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn the_run_options_apply_to_every_member() {
        let (queue, store) = open_queue().await;
        let runtime = WorkflowRuntime::builder(queue.clone(), store, TwoSteps)
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        let options = RunOptions {
            priority: Some(3),
            max_attempts_per_step: Some(5),
            headers: HashMap::from([("tenant".to_string(), "acme".to_string())]),
            ..Default::default()
        };
        let limited = GroupMember {
            max_attempts: Some(2),
            ..member("a")
        };
        group
            .submit(vec![limited, member("b")], &options)
            .await
            .unwrap();

        for _ in 0..2 {
            let job = queue
                .claim("workflow-steps", Duration::from_secs(30))
                .await
                .unwrap()
                .expect("a member's step job");
            assert_eq!(job.priority, 3);
            assert_eq!(job.max_attempts, 5);
            assert_eq!(job.headers.get("tenant").map(String::as_str), Some("acme"));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_submission_applies_its_attempt_limits_and_a_resume_those_of_the_manifest() {
        let (queue, store) = open_queue().await;
        let runtime = WorkflowRuntime::builder(queue, store, TwoSteps)
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        let limited = |max_attempts| GroupMember {
            max_attempts: Some(max_attempts),
            ..member("a")
        };
        let limit_of_run = |run| {
            let runtime = runtime.clone();
            let group = group.clone();
            async move {
                let run_id = member_run(&group, "a", run).await;
                let (_, job) = runtime
                    .inner
                    .core
                    .view
                    .current_job(&run_id)
                    .await
                    .unwrap()
                    .unwrap();
                job.max_attempts
            }
        };
        let options = RunOptions::default();

        group.submit(vec![limited(2)], &options).await.unwrap();
        assert_eq!(limit_of_run(0).await, 2);

        // A changed limit is not a different member set.
        group.cancel(None).await.unwrap();
        group.submit(vec![limited(4)], &options).await.unwrap();
        assert_eq!(limit_of_run(1).await, 4);

        group.cancel(None).await.unwrap();
        group.resume(&options).await.unwrap();
        assert_eq!(limit_of_run(2).await, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_group_cancellation_records_the_member_cancelled() {
        let (queue, store, _clock) = open_queue_at(10_000).await;
        let runtime = WorkflowRuntime::builder(queue.clone(), store, TwoSteps)
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        group
            .submit(vec![member("a")], &RunOptions::default())
            .await
            .unwrap();
        let run_id = member_run(&group, "a", 0).await;
        let job_id = runtime.status(&run_id).await.unwrap().unwrap().step.job_id;
        assert_eq!(group.cancel(None).await.unwrap(), 1);
        assert_eq!(group.cancel(None).await.unwrap(), 0, "no member is active");

        let results: Vec<MemberResult> =
            group.results().await.unwrap().try_collect().await.unwrap();
        assert_eq!(results[0].outcome.run_id, run_id);
        assert_eq!(
            results[0].outcome.termination,
            RunTermination {
                status: TerminalStatus::Cancelled,
                error: None,
                cancelled_by: Some(CancelOrigin::Request),
                error_kind: None,
                final_step: StepRef { number: 0, job_id },
                terminated_at_ms: 10_000,
            }
        );
        assert_eq!(results[0].outcome.result, None);

        // The cancelled member runs again under the next run id, and a plain
        // submission of that run id finds the member's run active.
        group
            .submit(vec![member("a")], &RunOptions::default())
            .await
            .unwrap();
        let members = group.members().await.unwrap();
        assert!(members[0].status().is_none());
        let rerun_id = member_run(&group, "a", 1).await;
        assert_eq!(members[0].record.run_id, rerun_id);
        let plain = runtime
            .submit(RunSpec {
                run_id: rerun_id,
                input: b"a".to_vec(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!plain.newly_submitted);
    }

    #[tokio::test(start_paused = true)]
    async fn forget_refuses_a_group_with_an_active_member() {
        let (queue, store) = open_queue().await;
        let runtime = WorkflowRuntime::builder(queue, store, TwoSteps)
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        group
            .submit(vec![member("a")], &RunOptions::default())
            .await
            .unwrap();

        assert!(matches!(
            group.forget().await,
            Err(Error::GroupActive(id)) if id == "g"
        ));
        assert_eq!(group.status().await.unwrap().pending, 1);

        assert_eq!(group.cancel(None).await.unwrap(), 1);
        group.forget().await.unwrap();
        assert!(group.members().await.unwrap().is_empty());
        assert!(matches!(
            group.manifest().await,
            Err(Error::GroupNotFound(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_view_reads_the_group_status_of_the_runtime() {
        let (queue, store) = open_queue().await;
        let runtime = WorkflowRuntime::builder(queue, store.clone(), TwoSteps)
            .memo_prefix("memo")
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        // The worker loop is not spawned, so both members stay pending.
        group
            .submit(vec![member("a"), member("b")], &RunOptions::default())
            .await
            .unwrap();

        let reader = taquba::QueueReader::open(store.clone(), "test")
            .await
            .unwrap();
        let view = crate::WorkflowView::new(
            reader.view().clone(),
            ns().queue().clone(),
            MemoStore::new(store, "memo"),
        );
        let status = view
            .group_status(&rid("g"))
            .await
            .unwrap()
            .expect("submitted");
        assert_eq!((status.total, status.pending), (2, 2));
        assert_eq!(status, group.status().await.unwrap());
        assert!(view.group_status(&rid("unknown")).await.unwrap().is_none());
        assert!(matches!(
            runtime.group(rid("unknown")).status().await,
            Err(Error::GroupNotFound(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn the_group_sweep_retains_a_group_submitted_again_after_its_marker() {
        let (queue, store, clock) = open_queue_at(10_000).await;
        let runtime = WorkflowRuntime::builder(queue.clone(), store, TwoSteps)
            .group_retention(Duration::from_secs(1))
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        let sweep = runtime.inner.core.group_sweep.as_ref().unwrap();
        let options = RunOptions::default();
        let submit = || group.submit(vec![member("a")], &options);
        let observe = || async {
            let results: Vec<MemberResult> =
                group.results().await.unwrap().try_collect().await.unwrap();
            assert_eq!(results.len(), 1);
        };

        submit().await.unwrap();
        assert_eq!(group.cancel(None).await.unwrap(), 1);
        observe().await;

        // The member is active when the first marker expires.
        clock.advance(Duration::from_millis(500));
        submit().await.unwrap();
        clock.advance(Duration::from_millis(500));
        assert_eq!(runtime.inner.core.sweep_once().await.unwrap(), 1);
        let first = sweep.marker_key(&rid("g"), 10_000);
        assert!(queue.view().kv_get(&first).await.unwrap().is_none());
        assert_eq!(group.status().await.unwrap().pending, 1);

        // The member terminated after the second marker and its termination is
        // not observed when that marker expires.
        assert_eq!(group.cancel(None).await.unwrap(), 1);
        observe().await;
        clock.advance(Duration::from_millis(500));
        submit().await.unwrap();
        assert_eq!(group.cancel(None).await.unwrap(), 1);
        clock.advance(Duration::from_millis(500));
        assert_eq!(runtime.inner.core.sweep_once().await.unwrap(), 1);
        let second = sweep.marker_key(&rid("g"), 11_000);
        assert!(queue.view().kv_get(&second).await.unwrap().is_none());
        assert_eq!(group.status().await.unwrap().cancelled, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_submissions_of_a_marked_group_clear_its_mark_once() {
        let (queue, store, clock) = open_queue_at(10_000).await;
        let runtime = WorkflowRuntime::builder(queue, store, TwoSteps)
            .group_retention(Duration::from_secs(1))
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        let options = RunOptions::default();
        let members = || vec![member("a"), member("b"), member("c")];
        group.submit(members(), &options).await.unwrap();
        assert_eq!(group.cancel(None).await.unwrap(), 3);
        let results: Vec<MemberResult> =
            group.results().await.unwrap().try_collect().await.unwrap();
        assert_eq!(results.len(), 3);
        let (_, record) = group.store().record(&rid("g")).await.unwrap().unwrap();
        assert_eq!(record.terminal_at_ms, Some(10_000));

        let (first, resumed, second) = tokio::join!(
            group.submit(members(), &options),
            group.resume(&options),
            group.submit(members(), &options),
        );

        first.unwrap();
        resumed.unwrap();
        second.unwrap();
        let (_, record) = group.store().record(&rid("g")).await.unwrap().unwrap();
        assert_eq!(record.terminal_at_ms, None);
        assert_eq!(group.status().await.unwrap().pending, 3);
        assert!(matches!(group.forget().await, Err(Error::GroupActive(_))));
        clock.advance(Duration::from_secs(1));
        assert_eq!(runtime.inner.core.sweep_once().await.unwrap(), 1);
        assert_eq!(group.status().await.unwrap().pending, 3);
    }

    #[tokio::test(start_paused = true)]
    async fn the_group_sweep_removes_the_records_of_every_run_of_a_member() {
        let (queue, store, clock) = open_queue_at(10_000).await;
        let runtime = WorkflowRuntime::builder(queue.clone(), store.clone(), TwoSteps)
            .group_retention(Duration::from_secs(1))
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        let memos = crate::memo::MemoStore::new(store, "workflow-steps-memo");
        // The second submission runs the cancelled member again under the next
        // run id.
        let mut run_ids = Vec::new();
        let mut submissions = Vec::new();
        for rerun in 0..2 {
            group
                .submit(vec![member("a")], &RunOptions::default())
                .await
                .unwrap();
            assert_eq!(group.cancel(None).await.unwrap(), 1);
            run_ids.push(member_run(&group, "a", rerun).await);
            let run_id = &run_ids[rerun as usize];
            let termination = runtime.inner.core.view.terminal_record(run_id).await;
            let submission = termination.unwrap().unwrap().submission_id;
            submissions.push(submission);
            let memo = memos.new_run_memo(run_id, submission);
            memo.put("k", b"v").await.unwrap();
            queue
                .commit_effects(
                    SettlementEffects::default().kv_put(ns().run_kv_entry(run_id, b"k"), "v"),
                )
                .await
                .unwrap();
            let results: Vec<MemberResult> =
                group.results().await.unwrap().try_collect().await.unwrap();
            assert_eq!(results[0].outcome.run_id, *run_id);
            assert!(
                queue
                    .view()
                    .kv_get(&ns().run(run_id))
                    .await
                    .unwrap()
                    .is_some()
            );
        }
        let sweep = runtime.inner.core.group_sweep.as_ref().unwrap();
        let marker = sweep.marker_key(&rid("g"), 10_000);
        assert!(
            queue.view().kv_get(&marker).await.unwrap().is_some(),
            "the marker is written when the last termination is observed"
        );

        clock.advance(Duration::from_millis(999));
        assert_eq!(
            runtime.inner.core.sweep_once().await.unwrap(),
            0,
            "the marker is not yet expired"
        );
        clock.advance(Duration::from_millis(1));
        assert_eq!(runtime.inner.core.sweep_once().await.unwrap(), 1);
        assert!(queue.view().kv_get(&marker).await.unwrap().is_none());
        assert!(group.members().await.unwrap().is_empty());
        assert!(matches!(
            group.manifest().await,
            Err(Error::GroupNotFound(_))
        ));
        for (run_id, submission) in run_ids.iter().zip(submissions) {
            assert!(
                queue
                    .view()
                    .kv_get(&ns().run(run_id))
                    .await
                    .unwrap()
                    .is_none(),
                "the terminal record of every run is removed with the group"
            );
            let memo = memos.new_run_memo(run_id, submission);
            assert!(memo.get("k").await.unwrap().is_none());
            assert!(
                queue
                    .view()
                    .kv_get(&ns().run_kv_entry(run_id, b"k"))
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                runtime.status(run_id).await.unwrap().is_none(),
                "nothing of the member remains"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_submission_after_forget_runs_its_members_under_new_run_ids() {
        let (queue, store, clock) = open_queue_at(10_000).await;
        let runtime = WorkflowRuntime::builder(queue, store, TwoSteps)
            .memo_retention(Duration::from_secs(60))
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        group
            .submit(vec![member("a")], &RunOptions::default())
            .await
            .unwrap();
        let earlier = member_run(&group, "a", 0).await;
        assert_eq!(group.cancel(None).await.unwrap(), 1);
        // The removal leaves the marker of the cancelled run.
        group.forget().await.unwrap();
        clock.advance(Duration::from_secs(1));
        group
            .submit(vec![member("a")], &RunOptions::default())
            .await
            .unwrap();
        let later = member_run(&group, "a", 0).await;
        assert_ne!(later, earlier);

        clock.advance(Duration::from_secs(60));
        assert_eq!(runtime.inner.core.sweep_once().await.unwrap(), 1);
        assert!(runtime.view().run_record(&later).await.unwrap().is_some());
    }

    /// A runtime over a memo store whose delays a test sets, with the group `g`
    /// of one member `a` submitted and cancelled `runs` times, and a run memo
    /// of each run.
    async fn forgettable_group(
        runs: u32,
    ) -> (
        WorkflowRuntime<TwoSteps>,
        RunGroup,
        Arc<ThrottledStore<InMemory>>,
        Vec<crate::memo::Memo>,
    ) {
        let memos = Arc::new(ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig::default(),
        ));
        let (queue, _store, _clock) = open_queue_at(10_000).await;
        let objects: Arc<dyn ObjectStore> = memos.clone();
        let runtime = WorkflowRuntime::builder(queue, objects, TwoSteps)
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        let mut run_memos = Vec::new();
        for rerun in 0..runs {
            group
                .submit(vec![member("a")], &RunOptions::default())
                .await
                .unwrap();
            assert_eq!(group.cancel(None).await.unwrap(), 1);
            let run_id = member_run(&group, "a", rerun).await;
            let core = &runtime.inner.core;
            let termination = core.view.terminal_record(&run_id).await.unwrap().unwrap();
            let memo = core
                .memo_store
                .new_run_memo(&run_id, termination.submission_id);
            memo.put("k", b"v").await.unwrap();
            run_memos.push(memo);
        }
        (runtime, group, memos, run_memos)
    }

    #[tokio::test(start_paused = true)]
    async fn a_member_enqueue_fails_once_its_member_record_changed_after_the_read() {
        let (_runtime, group, _memos, _run_memos) = forgettable_group(1).await;
        let manifest_id = group.incarnation().await.unwrap().manifest_id;
        let (stored, _) = group.store().record(&rid("g")).await.unwrap().unwrap();
        let key = ns().group_member(&rid("g"), &manifest_id, "a");
        let read = group.core().queue.view().kv_get(&key).await.unwrap();
        // Another submission runs the cancelled member again after the read.
        group
            .submit(vec![member("a")], &RunOptions::default())
            .await
            .unwrap();

        let run = MemberRun {
            member: member("a"),
            run_id: member_run_id(&rid("g"), &manifest_id, "a", 5),
            compare: KvCompare::value(key, read.unwrap().to_vec()),
        };
        let options = RunOptions::default();
        let enqueued = group.submit_run(&manifest_id, run, &options, &stored, None);

        let err = enqueued.await.unwrap_err();
        assert!(record_changed(&ns(), &rid("g"), &err), "{err:?}");
        let current = group.store().member(&rid("g"), &manifest_id, "a").await;
        let rerun = member_run(&group, "a", 1).await;
        assert_eq!(current.unwrap().unwrap().run_id, rerun);
    }

    #[tokio::test(start_paused = true)]
    async fn a_results_stream_with_a_member_not_submitted_does_not_mark_the_group() {
        let (queue, store) = open_queue().await;
        let runtime = WorkflowRuntime::builder(queue, store, TwoSteps)
            .group_retention(Duration::from_secs(1))
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        // A manifest written without its members, as a crash leaves it.
        let manifest = Manifest {
            group_id: rid("g"),
            members: vec![member("a")],
        };
        group
            .store()
            .first_submission(&manifest, 0, None)
            .await
            .unwrap()
            .unwrap();

        let results: Vec<Result<MemberResult>> = group.results().await.unwrap().collect().await;

        assert!(matches!(
            results[..],
            [Err(Error::MemberNotSubmitted { .. })]
        ));
        let (_, record) = group.store().record(&rid("g")).await.unwrap().unwrap();
        assert_eq!(record.terminal_at_ms, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_member_enqueue_after_the_removal_of_its_incarnation_fails() {
        let (_runtime, group, _memos, _run_memos) = forgettable_group(1).await;
        let incarnation = group.incarnation().await.unwrap();
        let (stored, record) = group.store().record(&rid("g")).await.unwrap().unwrap();
        group.forget().await.unwrap();

        let options = RunOptions::default();
        let members = incarnation.manifest.members;
        let enqueued = group.submit_members(&record, members, &options, &stored);

        let err = enqueued.await.unwrap_err();
        assert!(record_changed(&ns(), &rid("g"), &err), "{err:?}");
        assert!(group.members().await.unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_results_stream_marks_a_group_only_without_an_active_member() {
        let (queue, store, clock) = open_queue_at(10_000).await;
        let runtime = WorkflowRuntime::builder(queue.clone(), store, TwoSteps)
            .group_retention(Duration::from_secs(1))
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        let core = &runtime.inner.core;
        let options = RunOptions::default();
        group
            .submit(vec![member("a"), member("b")], &options)
            .await
            .unwrap();
        let first_a = member_run(&group, "a", 0).await;
        core.cancel_run(&first_a, None).await.unwrap();
        let mut results = Box::pin(group.results().await.unwrap());
        assert_eq!(results.next().await.unwrap().unwrap().key, "a");

        // The rerun of `a` is active when the stream ends.
        group.resume(&options).await.unwrap();
        let first_b = member_run(&group, "b", 0).await;
        core.cancel_run(&first_b, None).await.unwrap();
        assert_eq!(results.next().await.unwrap().unwrap().key, "b");
        assert!(results.next().await.is_none());
        let (_, record) = group.store().record(&rid("g")).await.unwrap().unwrap();
        assert_eq!(record.terminal_at_ms, None);

        let rerun = member_run(&group, "a", 1).await;
        core.cancel_run(&rerun, None).await.unwrap();
        let again: Vec<MemberResult> = group.results().await.unwrap().try_collect().await.unwrap();
        assert_eq!(again.len(), 2);
        let (_, record) = group.store().record(&rid("g")).await.unwrap().unwrap();
        assert_eq!(record.terminal_at_ms, Some(clock.now_ms()));
    }

    #[tokio::test(start_paused = true)]
    async fn two_concurrent_forgets_of_a_group_both_remove_it() {
        let (_runtime, group, _memos, run_memos) = forgettable_group(1).await;

        let (first, second) = tokio::join!(group.forget(), group.forget());

        first.unwrap();
        second.unwrap();
        assert!(run_memos[0].get("k").await.unwrap().is_none());
        assert!(matches!(
            group.manifest().await,
            Err(Error::GroupNotFound(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn a_forget_dropped_after_its_removal_completes_at_a_repeat_or_the_collection_pass() {
        for repeat in [true, false] {
            let (runtime, group, memos, run_memos) = forgettable_group(2).await;

            // The first forget ends during the list of the objects of the runs,
            // after the commit of its removal.
            memos.config_mut(|config| config.wait_list_per_call = Duration::from_secs(10));
            let first = tokio::time::timeout(Duration::from_secs(1), group.forget()).await;
            assert!(first.is_err());
            memos.config_mut(|config| config.wait_list_per_call = Duration::ZERO);
            let core = &runtime.inner.core;
            if repeat {
                group.forget().await.unwrap();
            } else {
                let now_ms = core.clock.now_ms();
                core.group_store.collection_pass(now_ms).await.unwrap();
            }

            for memo in &run_memos {
                assert!(memo.get("k").await.unwrap().is_none());
            }
            let objects = core.memo_store.objects();
            let mut listing = objects.list(&manifests_prefix(objects, &rid("g")));
            assert!(listing.next().await.is_none(), "a manifest object remains");
            let collections = core
                .group_store
                .incarnation_entries(Section::Collections, None);
            assert!(collections.await.unwrap().is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn two_first_submissions_with_other_members_leave_one_manifest() {
        let (queue, store) = open_queue().await;
        let runtime = WorkflowRuntime::builder(queue, store, TwoSteps)
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        let options = RunOptions::default();

        let (first, second) = tokio::join!(
            group.submit(vec![member("a")], &options),
            group.submit(vec![member("b")], &options),
        );

        let (won, lost) = match (&first, &second) {
            (Ok(()), Err(lost)) => ("a", lost),
            (Err(lost), Ok(())) => ("b", lost),
            outcomes => panic!("one submission must win: {outcomes:?}"),
        };
        assert!(matches!(lost, Error::GroupMismatch(_)), "{lost:?}");
        assert_eq!(group.manifest().await.unwrap().members, [member(won)]);
        let objects = runtime.inner.core.memo_store.objects();
        let listing = objects.list(&manifests_prefix(objects, &rid("g")));
        assert_eq!(listing.count().await, 1, "one manifest object");
        let store = &runtime.inner.core.group_store;
        let pending = store.incarnation_entries(Section::PendingManifests, None);
        assert!(pending.await.unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn the_collection_pass_discards_the_manifest_of_a_submission_ended_before_its_record() {
        let (queue, store, clock) = open_queue_at(10_000).await;
        let runtime = WorkflowRuntime::builder(queue.clone(), store, TwoSteps)
            .build()
            .unwrap();
        let core = &runtime.inner.core;
        let objects = core.memo_store.objects();
        // The submission wrote its pending entry and its manifest object, and
        // ended before the record commit.
        let path = manifest_path(objects, &rid("g"), "01ENDED0000000000000000000");
        objects.put(&path, b"manifest").await.unwrap();
        let marked = DurablePendingManifest::Writing {
            marked_at_ms: 10_000,
        };
        let entry = ns().pending_manifest(&rid("g"), "01ENDED0000000000000000000");
        queue
            .kv_put(&entry, &durable::encode(&marked))
            .await
            .unwrap();
        // A discard that ended before the delete of its entry, and an entry
        // that fails to decode, both go at the next pass.
        let mut immediate = Vec::new();
        for (group_id, value) in [
            ("h", durable::encode(&DurablePendingManifest::Discarding)),
            ("i", b"not a pending entry".to_vec()),
        ] {
            let path = manifest_path(objects, &rid(group_id), "01ENDED0000000000000000000");
            objects.put(&path, b"manifest").await.unwrap();
            let entry = ns().pending_manifest(&rid(group_id), "01ENDED0000000000000000000");
            queue.kv_put(&entry, &value).await.unwrap();
            immediate.push((path, entry));
        }

        let age = PENDING_MANIFEST_AGE - Duration::from_millis(1);
        clock.advance(age);
        core.group_store
            .collection_pass(clock.now_ms())
            .await
            .unwrap();
        assert!(objects.get(&path).await.unwrap().is_some());
        for (path, entry) in &immediate {
            assert!(objects.get(path).await.unwrap().is_none());
            assert!(queue.view().kv_get(entry).await.unwrap().is_none());
        }
        clock.advance(Duration::from_millis(1));
        core.group_store
            .collection_pass(clock.now_ms())
            .await
            .unwrap();

        assert!(objects.get(&path).await.unwrap().is_none());
        assert!(queue.view().kv_get(&entry).await.unwrap().is_none());
        // A later submission of the group starts it.
        let group = runtime.group(rid("g"));
        group
            .submit(vec![member("a")], &RunOptions::default())
            .await
            .unwrap();
        assert_eq!(group.manifest().await.unwrap().members, [member("a")]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_first_submission_whose_pending_entry_was_discarded_deletes_its_manifest() {
        let memos = Arc::new(ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig::default(),
        ));
        let (queue, _store, clock) = open_queue_at(10_000).await;
        let objects: Arc<dyn ObjectStore> = memos.clone();
        let runtime = WorkflowRuntime::builder(queue, objects, TwoSteps)
            .build()
            .unwrap();
        let group = runtime.group(rid("g"));
        let core = runtime.inner.core.clone();
        // The put of the manifest outlasts the collection pass, which reads the
        // queue's clock.
        let slow_put = Duration::from_secs(1);
        memos.config_mut(|config| config.wait_put_per_call = slow_put);
        let submitting = {
            let group = group.clone();
            tokio::spawn(async move {
                group
                    .submit(vec![member("a")], &RunOptions::default())
                    .await
            })
        };
        let pending = || {
            core.group_store
                .incarnation_entries(Section::PendingManifests, None)
        };
        while pending().await.unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        clock.advance(PENDING_MANIFEST_AGE);
        core.group_store
            .collection_pass(clock.now_ms())
            .await
            .unwrap();
        assert!(pending().await.unwrap().is_empty());
        tokio::time::sleep(slow_put).await;
        memos.config_mut(|config| config.wait_put_per_call = Duration::ZERO);

        submitting.await.unwrap().unwrap();

        let objects = core.memo_store.objects();
        let listing = objects.list(&manifests_prefix(objects, &rid("g")));
        assert_eq!(listing.count().await, 1, "one manifest object");
    }

    /// Submits any `members` as the group `g` of `members_runtime` and
    /// continues on the group `group_id`. The next step succeeds with the count
    /// of the members of `g` that succeeded.
    struct WaitsForGroup<R: StepRunner> {
        members_runtime: WorkflowRuntime<R>,
        members: Vec<GroupMember>,
        group_id: RunId,
    }

    impl<R: StepRunner> StepRunner for WaitsForGroup<R> {
        async fn run_step(&self, step: &Step) -> std::result::Result<StepOutcome, StepError> {
            let group = self.members_runtime.group(rid("g"));
            if step.step_number == 1 {
                let succeeded = group.status().await?.succeeded;
                return Ok(StepOutcome::Succeed {
                    result: succeeded.to_string().into_bytes(),
                });
            }
            if !self.members.is_empty() {
                group
                    .submit(self.members.clone(), &RunOptions::default())
                    .await?;
            }
            Ok(StepOutcome::continue_on_group(
                Vec::new(),
                self.members_runtime
                    .group(self.group_id.clone())
                    .reference(),
                Duration::from_secs(3_600),
            ))
        }
    }

    /// The runtime of the members on `queue` with `runner`, and the runtime of
    /// the run `waiter`, which waits for the group `group_id`. The run is
    /// submitted.
    async fn waiting_runtimes<R: StepRunner>(
        queue: Arc<Queue>,
        store: Arc<dyn taquba::object_store::ObjectStore>,
        runner: R,
        members: Vec<GroupMember>,
        group_id: &str,
    ) -> (WorkflowRuntime<R>, WorkflowRuntime<WaitsForGroup<R>>) {
        let members_runtime = WorkflowRuntime::builder(queue.clone(), store.clone(), runner)
            .queue_name(qn("members"))
            .build()
            .unwrap();
        let runner = WaitsForGroup {
            members_runtime: members_runtime.clone(),
            members,
            group_id: rid(group_id),
        };
        let waiting = WorkflowRuntime::builder(queue, store, runner)
            .queue_name(qn("waiting"))
            .build()
            .unwrap();
        waiting
            .submit(RunSpec {
                run_id: rid("waiter"),
                ..RunSpec::default()
            })
            .await
            .unwrap();
        (members_runtime, waiting)
    }

    /// Polls the status of `run_id` until its state matches `expected`.
    async fn until_state<R: StepRunner>(
        runtime: &WorkflowRuntime<R>,
        run_id: &str,
        expected: impl Fn(&RunState) -> bool,
    ) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let status = runtime.status(&rid(run_id)).await.unwrap();
                if status.is_some_and(|status| expected(&status.state)) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the run reaches the state");
    }

    fn waits_for_g(state: &RunState) -> bool {
        matches!(
            state,
            RunState::WaitingForGroup { group, .. }
                if *group.id() == "g" && group.queue().as_str() == "members"
        )
    }

    #[tokio::test(start_paused = true)]
    async fn a_step_that_continues_on_its_group_runs_once_the_last_member_terminates() {
        let (queue, store) = open_queue().await;
        let members = vec![member("a"), member("b")];
        let (members_runtime, waiting) =
            waiting_runtimes(queue, store, TwoSteps, members, "g").await;
        let waiting_worker = waiting.spawn(std::future::pending::<()>());
        until_state(&waiting, "waiter", waits_for_g).await;

        // The members run only now, so their terminations wake the wait, which
        // ends an hour of the queue's clock later otherwise.
        let members_worker = members_runtime.spawn(std::future::pending::<()>());
        let end = tokio::time::timeout(Duration::from_secs(10), waiting.wait(&rid("waiter")))
            .await
            .expect("the last termination woke the waiter")
            .unwrap();
        assert_eq!(end.termination.status, TerminalStatus::Succeeded);
        assert_eq!(end.result.as_deref(), Some(b"2".as_slice()));
        waiting_worker.shutdown().await.unwrap();
        members_worker.shutdown().await.unwrap();
    }

    /// Runs the step of a member once its key has a permit, and fails the first
    /// run of `a`.
    #[derive(Clone)]
    struct Gated {
        gates: Arc<HashMap<Vec<u8>, tokio::sync::Semaphore>>,
        failed_a: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Gated {
        fn new(keys: &[&str]) -> Self {
            let gates = keys
                .iter()
                .map(|key| (key.as_bytes().to_vec(), tokio::sync::Semaphore::new(0)))
                .collect();
            Self {
                gates: Arc::new(gates),
                failed_a: Arc::default(),
            }
        }

        fn release(&self, key: &str) {
            self.gates[key.as_bytes()].add_permits(1);
        }
    }

    impl StepRunner for Gated {
        async fn run_step(&self, step: &Step) -> std::result::Result<StepOutcome, StepError> {
            self.gates[&step.payload].acquire().await.unwrap().forget();
            if step.payload == b"a" && !self.failed_a.swap(true, Ordering::SeqCst) {
                return Ok(StepOutcome::Fail {
                    reason: "first run".to_string(),
                });
            }
            Ok(StepOutcome::Succeed { result: Vec::new() })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_submit_of_the_group_while_a_step_waits_raises_the_count_and_delays_the_wake() {
        let (queue, store) = open_queue().await;
        let gated = Gated::new(&["a", "b"]);
        let members = vec![member("a"), member("b")];
        let (members_runtime, waiting) =
            waiting_runtimes(queue, store, gated.clone(), members.clone(), "g").await;
        let workers = [
            waiting.spawn(std::future::pending::<()>()),
            members_runtime.spawn(std::future::pending::<()>()),
        ];
        until_state(&waiting, "waiter", waits_for_g).await;
        let group = members_runtime.group(rid("g"));
        let until_group = |done: fn(&GroupStatus) -> bool| {
            let group = group.clone();
            async move {
                tokio::time::timeout(Duration::from_secs(10), async {
                    while !done(&group.status().await.unwrap()) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("the group reaches the status");
            }
        };

        gated.release("a");
        until_group(|status| status.failed == 1).await;
        group.submit(members, &RunOptions::default()).await.unwrap();
        gated.release("b");
        until_group(|status| status.succeeded == 1).await;
        let state = waiting.status(&rid("waiter")).await.unwrap().unwrap().state;
        assert!(
            waits_for_g(&state),
            "the rerun of `a` keeps the wait: {state:?}"
        );

        gated.release("a");
        let end = tokio::time::timeout(Duration::from_secs(10), waiting.wait(&rid("waiter")))
            .await
            .expect("the termination of the rerun woke the waiter")
            .unwrap();
        assert_eq!(end.result.as_deref(), Some(b"2".as_slice()));
        for worker in workers {
            worker.shutdown().await.unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_step_that_continues_on_a_group_without_a_record_fails_the_run() {
        let (queue, store) = open_queue().await;
        let (_, waiting) = waiting_runtimes(queue, store, TwoSteps, Vec::new(), "unknown").await;
        let worker = waiting.spawn(std::future::pending::<()>());
        let end = tokio::time::timeout(Duration::from_secs(10), waiting.wait(&rid("waiter")))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(end.termination.status, TerminalStatus::Failed);
        assert_eq!(
            end.termination.error,
            Some(Error::GroupNotFound(rid("unknown")).to_string())
        );
        worker.shutdown().await.unwrap();
    }
}
