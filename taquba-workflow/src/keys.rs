//! The runtime's reserved namespaces: the `workflow.` header keys, the
//! `workflow/` prefix in the caller KV namespace, the [`Namespace`] of each
//! runtime within it, the step dedup-key prefix and the validated [`RunId`].

use std::borrow::Borrow;
use std::collections::HashMap;
use std::fmt;
use std::ops::{Deref, Range};
use std::str::FromStr;
use std::sync::Arc;

use serde::{Deserialize, Deserializer, Serialize};
use taquba::{EnqueueRequest, Queue, QueueName, SettlementEffects};

use crate::error::{Error, Result};
use crate::owner::{OwnerRef, SubmissionId};

/// Header key carrying the run identifier on every step job.
pub const HEADER_RUN_ID: &str = "workflow.run_id";
/// Header key carrying the zero-based step number on every step job.
pub const HEADER_STEP: &str = "workflow.step";
/// Reserved prefix the runtime owns on job headers. A header of a submission,
/// or of an enqueue among the effects of a caller, must not start with this
/// prefix. Such a header is rejected with [`Error::ReservedHeader`].
pub const RESERVED_HEADER_PREFIX: &str = "workflow.";

/// Reserved prefix the runtime owns in the caller KV namespace. Keys passed via
/// [`RunSpec::effects`](crate::RunSpec::effects) or staged through an
/// [`crate::EffectsHandle`] must not start with this prefix. Such a key is
/// rejected with [`Error::ReservedKvKey`].
pub const RESERVED_KV_PREFIX: &str = "workflow/";

/// Fails with [`Error::ReservedKvKey`] for a caller KV key with the reserved
/// prefix.
pub(crate) fn check_kv_key(key: &[u8]) -> Result<()> {
    if key.starts_with(RESERVED_KV_PREFIX.as_bytes()) {
        return Err(Error::ReservedKvKey(
            String::from_utf8_lossy(key).into_owned(),
        ));
    }
    Ok(())
}

/// Reserved prefix the runtime owns in the count names of the queue. The name
/// of a count changed through [`RunSpec::effects`](crate::RunSpec::effects)
/// must not start with this prefix, and such a count is rejected with
/// [`Error::ReservedCountName`].
pub const RESERVED_COUNT_PREFIX: &str = "workflow/";

/// Fails with [`Error::ReservedCountName`] for a caller count name with the
/// reserved prefix.
fn check_count_name(name: &str) -> Result<()> {
    if name.starts_with(RESERVED_COUNT_PREFIX) {
        return Err(Error::ReservedCountName(name.to_string()));
    }
    Ok(())
}

/// The headers that the submitter set on a step job: `headers` without those
/// with [`RESERVED_HEADER_PREFIX`].
pub(crate) fn submitter_headers(headers: &HashMap<String, String>) -> HashMap<String, String> {
    headers
        .iter()
        .filter(|(name, _)| !name.starts_with(RESERVED_HEADER_PREFIX))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

/// Fails with [`Error::ReservedHeader`] for a caller header with the reserved
/// prefix.
pub(crate) fn check_headers(headers: &HashMap<String, String>) -> Result<()> {
    match headers
        .keys()
        .find(|name| name.starts_with(RESERVED_HEADER_PREFIX))
    {
        Some(name) => Err(Error::ReservedHeader(name.clone())),
        None => Ok(()),
    }
}

/// Checks an enqueue of a caller: its headers, and its queue against
/// `runtime_queue`, the queue of the runtime. Fails with
/// [`Error::ReservedHeader`] or [`Error::ReservedQueue`].
pub(crate) fn check_enqueue(request: &EnqueueRequest, runtime_queue: Option<&str>) -> Result<()> {
    if runtime_queue == Some(request.queue.as_str()) {
        return Err(Error::ReservedQueue(request.queue.clone()));
    }
    check_headers(&request.options.headers)
}

/// Checks every KV key and every enqueue of the effects of a caller of the
/// runtime with the queue `runtime_queue`, and rejects a compare.
pub(crate) fn check_effects(effects: &SettlementEffects, runtime_queue: &str) -> Result<()> {
    if !effects.kv_compares.is_empty()
        || !effects.count_compares.is_empty()
        || !effects.job_compares.is_empty()
    {
        return Err(Error::CompareInEffects);
    }
    let deletes = effects.kv_deletes.iter();
    for key in effects.kv_writes.keys().chain(deletes) {
        check_kv_key(key)?;
    }
    for name in effects.count_changes.keys() {
        check_count_name(name)?;
    }
    for request in &effects.enqueues {
        check_enqueue(request, Some(runtime_queue))?;
    }
    Ok(())
}

/// Header key identifying the group a run is a member of, set on every step job
/// of a grouped run.
pub const HEADER_GROUP: &str = "workflow.group";
/// Header key identifying a grouped run's member key within its group, set
/// together with [`HEADER_GROUP`].
pub const HEADER_GROUP_KEY: &str = "workflow.group_key";
/// Header key identifying the incarnation of the group of a grouped run, the id
/// of its manifest, set together with [`HEADER_GROUP`].
pub(crate) const HEADER_GROUP_MANIFEST: &str = "workflow.group_manifest";

pub(crate) const DEDUP_PREFIX: &str = "run:";

/// Maximum byte length of a [`RunId`], the limit Taquba applies to a
/// caller-supplied job id.
pub const MAX_RUN_ID_LEN: usize = 128;

/// The section of a runtime's [`Namespace`] for one kind of state. The key of
/// an entry is `workflow/{queue}/{section}/{suffix}`. A run id, a group id and
/// a queue name do not contain `/`, so the prefix of one entity contains its
/// entries alone.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Section {
    /// The run record of an active run and the terminal record of a terminated
    /// one: `runs/{run_id}`.
    Runs,
    /// The current-step pointer of an active run, `run id -> (step, job id)` of
    /// the queue job representing the run: `steps/{run_id}`. The step-0 enqueue
    /// writes it, every advance rewrites it and the termination deletes it.
    Steps,
    /// The terminal markers of runs, read by the memo retention sweep: entries
    /// of a [`taquba::ExpiryIndex`] with the run id as the suffix.
    Terminals,
    /// The cancel records of runs, read by each submission command of the run:
    /// `cancels/{run_id}`.
    Cancels,
    /// The markers of the cancel records, read by the memo retention sweep:
    /// entries of a [`taquba::ExpiryIndex`] with the run id as the suffix.
    CancelMarkers,
    /// The run KV entries: `run-kv/{run_id}/{key}`, staged through
    /// [`EffectsHandle::put_run_kv`](crate::EffectsHandle::put_run_kv) and
    /// removed with the run by the memo sweep and the group sweep.
    RunKv,
    /// The records of run groups: `group-records/{group_id}`, which identifies
    /// the manifest of the incarnation of the group.
    GroupRecords,
    /// The member records of the incarnations of run groups:
    /// `groups/{group_id}/{manifest_id}/{key}`, one per member, written with
    /// the member's submission and rewritten in the settlement that terminates
    /// it. The count of a group has the name `groups/{group_id}`.
    Groups,
    /// The manifests that a first submission writes before the record of its
    /// group: `pending-manifests/{group_id}/{manifest_id}`, with the time of
    /// the entry.
    PendingManifests,
    /// The incarnations of groups that a forget removed and whose state is
    /// waiting for its collection: `collections/{group_id}/{manifest_id}`.
    Collections,
    /// The terminal markers of run groups, read by the group retention sweep:
    /// entries of a [`taquba::ExpiryIndex`] with the group id as the suffix.
    GroupTerminals,
    /// The index of the runs of this runtime owned by a run of any runtime:
    /// `owned/{owner}/{run_id}`, written with the submission of each owned run
    /// and deleted with its termination.
    Owned,
    /// The queues with owned runs of each owner of this runtime:
    /// `owner-queues/{run_id}/{submission_id}`, written by the runtime of each
    /// owned run and removed with the owner by the memo sweep and the group
    /// sweep.
    OwnerQueues,
    /// The index of the groups of this runtime owned by a run of any runtime:
    /// `owned-groups/{owner}/{group_id}`, written with the record of each owned
    /// group and deleted with its removal.
    OwnedGroups,
    /// The owners of groups of this runtime whose state their runtime removed:
    /// `ended-owners/{owner}`, written in the transaction that deletes the
    /// owner's queues. The collection pass removes the owner's groups and then
    /// the entry.
    EndedOwners,
}

impl Section {
    const ALL: [Self; 15] = [
        Self::Runs,
        Self::Steps,
        Self::Terminals,
        Self::Cancels,
        Self::CancelMarkers,
        Self::RunKv,
        Self::GroupRecords,
        Self::Groups,
        Self::PendingManifests,
        Self::Collections,
        Self::GroupTerminals,
        Self::Owned,
        Self::OwnerQueues,
        Self::OwnedGroups,
        Self::EndedOwners,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Runs => "runs",
            Self::Steps => "steps",
            Self::Terminals => "terminals",
            Self::Cancels => "cancels",
            Self::CancelMarkers => "cancel-markers",
            Self::RunKv => "run-kv",
            Self::GroupRecords => "group-records",
            Self::Groups => "groups",
            Self::PendingManifests => "pending-manifests",
            Self::Collections => "collections",
            Self::GroupTerminals => "group-terminals",
            Self::Owned => "owned",
            Self::OwnerQueues => "owner-queues",
            Self::OwnedGroups => "owned-groups",
            Self::EndedOwners => "ended-owners",
        }
    }
}

/// The KV namespace of a runtime: the keys with the prefix `workflow/{queue}/`,
/// where `queue` is the name of the runtime's step queue, and the counts whose
/// names have that prefix. Each runtime on a [`Queue`] reads and removes the
/// state of its own namespace. The runtime of an owned run writes the owner's
/// queues in the owner's namespace, and a run waits for the count of a group in
/// the group's namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Namespace {
    queue: QueueName,
    /// The prefix of each section, in the order of [`Section::ALL`].
    prefixes: Arc<[Vec<u8>]>,
}

impl Namespace {
    /// The namespace of the runtime with the step queue `queue`.
    pub(crate) fn new(queue: QueueName) -> Self {
        let prefixes = Section::ALL
            .iter()
            .map(|section| {
                format!("{RESERVED_KV_PREFIX}{}/{}/", queue.as_str(), section.name()).into_bytes()
            })
            .collect();
        Self { queue, prefixes }
    }

    /// The namespace of a runtime with the step queue
    /// [`DEFAULT_QUEUE_NAME`](crate::DEFAULT_QUEUE_NAME).
    pub(crate) fn default_runtime() -> Self {
        Self::new(
            QueueName::new(crate::DEFAULT_QUEUE_NAME).expect("the default queue name is valid"),
        )
    }

    /// The name of the runtime's step queue.
    pub(crate) fn queue(&self) -> &QueueName {
        &self.queue
    }

    /// The prefix of the entries of `section`: `workflow/{queue}/{section}/`.
    pub(crate) fn prefix(&self, section: Section) -> &[u8] {
        &self.prefixes[section as usize]
    }

    /// The key `suffix` in `section`.
    fn key(&self, section: Section, suffix: &str) -> Vec<u8> {
        prefixed(self.prefix(section), suffix)
    }

    /// The range of the keys in `section` that start with `{entity}/`, from
    /// that prefix to the prefix with `0`, the byte after `/`, in its place.
    fn entity_range(&self, section: Section, entity: &str) -> Range<Vec<u8>> {
        self.key(section, &format!("{entity}/"))..self.key(section, &format!("{entity}0"))
    }

    pub(crate) fn run(&self, run_id: &RunId) -> Vec<u8> {
        self.key(Section::Runs, run_id)
    }

    pub(crate) fn step(&self, run_id: &RunId) -> Vec<u8> {
        self.key(Section::Steps, run_id)
    }

    pub(crate) fn cancel(&self, run_id: &RunId) -> Vec<u8> {
        self.key(Section::Cancels, run_id)
    }

    pub(crate) fn group_record(&self, group_id: &RunId) -> Vec<u8> {
        self.key(Section::GroupRecords, group_id)
    }

    /// The range of the run KV entries of `run_id` within [`Section::RunKv`].
    pub(crate) fn run_kv_entries(&self, run_id: &RunId) -> Range<Vec<u8>> {
        self.entity_range(Section::RunKv, run_id)
    }

    /// The key of the run KV entry `key` of `run_id`.
    pub(crate) fn run_kv_entry(&self, run_id: &RunId, key: &[u8]) -> Vec<u8> {
        [
            self.key(Section::RunKv, &format!("{run_id}/")).as_slice(),
            key,
        ]
        .concat()
    }

    /// The prefix of the member records of every incarnation of the group
    /// `group_id`.
    pub(crate) fn group_member_records(&self, group_id: &RunId) -> Vec<u8> {
        self.key(Section::Groups, &format!("{group_id}/"))
    }

    /// The prefix of the member records of the incarnation `manifest_id` of the
    /// group `group_id`.
    pub(crate) fn group_members(&self, group_id: &RunId, manifest_id: &str) -> Vec<u8> {
        self.key(Section::Groups, &format!("{group_id}/{manifest_id}/"))
    }

    /// The key of the member record of `key` in the incarnation `manifest_id`
    /// of the group `group_id`.
    pub(crate) fn group_member(&self, group_id: &RunId, manifest_id: &str, key: &str) -> Vec<u8> {
        prefixed(&self.group_members(group_id, manifest_id), key)
    }

    /// The key of the pending manifest `manifest_id` of the group `group_id`.
    pub(crate) fn pending_manifest(&self, group_id: &RunId, manifest_id: &str) -> Vec<u8> {
        self.key(
            Section::PendingManifests,
            &format!("{group_id}/{manifest_id}"),
        )
    }

    /// The key of the collection of the incarnation `manifest_id` of the group
    /// `group_id`.
    pub(crate) fn collection(&self, group_id: &RunId, manifest_id: &str) -> Vec<u8> {
        self.key(Section::Collections, &format!("{group_id}/{manifest_id}"))
    }

    /// The range of the keys in `section`.
    pub(crate) fn section_range(&self, section: Section) -> Range<Vec<u8>> {
        let mut end = self.prefix(section).to_vec();
        end.pop();
        end.push(b'0');
        self.prefix(section).to_vec()..end
    }

    /// The range of the entries of the group `group_id` in `section`, whose
    /// keys start with `{group_id}/`.
    pub(crate) fn entries_of(&self, section: Section, group_id: &RunId) -> Range<Vec<u8>> {
        self.entity_range(section, group_id)
    }

    /// The group id and the manifest id of `key`, an entry of `section` that
    /// [`Self::pending_manifest`] or [`Self::collection`] built.
    pub(crate) fn incarnation_of(&self, section: Section, key: &[u8]) -> Option<(RunId, String)> {
        let suffix = std::str::from_utf8(key.strip_prefix(self.prefix(section))?).ok()?;
        let (group_id, manifest_id) = suffix.split_once('/')?;
        Some((RunId::new(group_id).ok()?, manifest_id.to_string()))
    }

    /// The name of the count of the active members of the group `group_id`.
    pub(crate) fn group_count_name(&self, group_id: &RunId) -> String {
        let key = self.key(Section::Groups, group_id);
        String::from_utf8(key).expect("a key of names and ids is UTF-8")
    }

    /// The index entry of the run `run_id` of this runtime, owned by `owner`.
    pub(crate) fn owned_run(&self, owner: &OwnerRef, run_id: &RunId) -> Vec<u8> {
        self.key(
            Section::Owned,
            &format!("{}/{run_id}", owner.header_value()),
        )
    }

    /// The range of the index entries of the runs of this runtime owned by
    /// `owner`.
    pub(crate) fn owned_runs(&self, owner: &OwnerRef) -> Range<Vec<u8>> {
        self.entity_range(Section::Owned, &owner.header_value())
    }

    /// The range of the keys of the queues of every submission of `run_id` as
    /// an owner.
    pub(crate) fn owner_queues_of(&self, run_id: &RunId) -> Range<Vec<u8>> {
        self.entity_range(Section::OwnerQueues, run_id)
    }

    /// The key of the queues with owned runs of `owner`, a run of this runtime.
    pub(crate) fn owner_queues(&self, owner: &OwnerRef) -> Vec<u8> {
        self.key(
            Section::OwnerQueues,
            &format!("{}/{}", owner.run_id, owner.submission_id),
        )
    }

    /// The owner of `key`, a key of the owner's queues in this namespace that
    /// [`Self::owner_queues`] built.
    pub(crate) fn owner_of_queues(&self, key: &[u8]) -> Option<OwnerRef> {
        let suffix =
            std::str::from_utf8(key.strip_prefix(self.prefix(Section::OwnerQueues))?).ok()?;
        let (run_id, submission_id) = suffix.split_once('/')?;
        Some(OwnerRef {
            queue: self.queue.clone(),
            run_id: RunId::new(run_id).ok()?,
            submission_id: SubmissionId::parse(submission_id)?,
        })
    }

    /// The index entry of the group `group_id` of this runtime, owned by
    /// `owner`.
    pub(crate) fn owned_group(&self, owner: &OwnerRef, group_id: &RunId) -> Vec<u8> {
        self.key(
            Section::OwnedGroups,
            &format!("{}/{group_id}", owner.header_value()),
        )
    }

    /// The range of the index entries of the groups of this runtime owned by
    /// `owner`.
    pub(crate) fn owned_groups(&self, owner: &OwnerRef) -> Range<Vec<u8>> {
        self.entity_range(Section::OwnedGroups, &owner.header_value())
    }

    /// The group id of `key`, an index entry that [`Self::owned_group`] built.
    pub(crate) fn group_of_owned(&self, key: &[u8]) -> Option<RunId> {
        let suffix =
            std::str::from_utf8(key.strip_prefix(self.prefix(Section::OwnedGroups))?).ok()?;
        RunId::new(suffix.rsplit_once('/')?.1).ok()
    }

    /// The entry of `owner`, an owner of groups of this runtime whose state its
    /// runtime removed.
    pub(crate) fn ended_owner(&self, owner: &OwnerRef) -> Vec<u8> {
        self.key(Section::EndedOwners, &owner.header_value())
    }

    /// The owner of `key`, an entry that [`Self::ended_owner`] built.
    pub(crate) fn owner_of_ended(&self, key: &[u8]) -> Option<OwnerRef> {
        let suffix =
            std::str::from_utf8(key.strip_prefix(self.prefix(Section::EndedOwners))?).ok()?;
        OwnerRef::from_header(suffix).ok()
    }
}

/// The id of the group `name` of `owner`: the hex SHA-256 digest of the owner
/// and the name, so each submission of the owner's run id has its own groups.
pub(crate) fn owned_group_id(owner: &OwnerRef, name: &str) -> RunId {
    RunId::digest(&[
        b"owned-group/",
        owner.header_value().as_bytes(),
        b"/",
        name.as_bytes(),
    ])
}

/// The group of the count name `name`, when [`Namespace::group_count_name`]
/// built it in the namespace of any runtime.
pub(crate) fn group_of_count_name(name: &str) -> Option<GroupRef> {
    let (queue, rest) = name.strip_prefix(RESERVED_COUNT_PREFIX)?.split_once('/')?;
    let group_id = rest
        .strip_prefix(Section::Groups.name())?
        .strip_prefix('/')?;
    Some(GroupRef::new(
        QueueName::new(queue).ok()?,
        RunId::new(group_id).ok()?,
    ))
}

/// The SHA-256 digest of `input`.
pub(crate) fn hash_input(input: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(input).into()
}

/// The job id of the step that follows the step job `job_id`: 32 lower-case hex
/// characters of a digest of the id, the same on every attempt of the step.
pub(crate) fn next_step_job_id(job_id: &str) -> String {
    let mut id = hex_sha256(&[b"workflow/next-step/", job_id.as_bytes()]);
    id.truncate(32);
    id
}

/// The lower-case hex SHA-256 digest of `parts` concatenated.
pub(crate) fn hex_sha256(parts: &[&[u8]]) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write;
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part);
    }
    let mut hex = String::with_capacity(64);
    for byte in hasher.finalize() {
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

/// A run id: 1 to [`MAX_RUN_ID_LEN`] bytes of `[A-Za-z0-9_-]`. A run id is a
/// path segment in the memo store and a key segment in the queue's KV
/// namespace, so it is restricted to the characters Taquba accepts in a
/// caller-supplied job id. `RunId` is the parameter type of every key and path
/// builder, so a key over an unvalidated id does not compile. An id is
/// validated by [`RunId::new`], by [`str::parse`] and by deserialization. A
/// group id is a `RunId` as well, because keys store it in the positions that
/// hold a run id. The type dereferences to `str` and implements
/// `PartialEq<str>`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(transparent)]
pub struct RunId(String);

impl RunId {
    /// Validate `id`. An empty id, an id over [`MAX_RUN_ID_LEN`] bytes or one
    /// with a character outside `[A-Za-z0-9_-]` is [`Error::InvalidRunId`].
    pub fn new(id: impl Into<String>) -> Result<Self> {
        let id = id.into();
        // An empty id is the memo prefix itself, and the sweep then clears
        // every run's entries.
        let reason = if id.is_empty() {
            "run id must not be empty"
        } else if id.len() > MAX_RUN_ID_LEN {
            "run id exceeds maximum length of 128 bytes"
        } else if !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            "run id must contain only `[A-Za-z0-9_-]`"
        } else {
            return Ok(Self(id));
        };
        Err(Error::InvalidRunId { run_id: id, reason })
    }

    /// A generated id: a ULID from [`Queue::next_job_id`] of `queue`.
    pub(crate) fn generate(queue: &Queue) -> Self {
        Self(queue.next_job_id())
    }

    /// The id that is the lower-case hex SHA-256 digest of `parts`
    /// concatenated, valid by construction.
    pub(crate) fn digest(parts: &[&[u8]]) -> Self {
        Self(hex_sha256(parts))
    }

    /// The id as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The id as an owned string.
    pub fn into_string(self) -> String {
        self.0
    }
}

impl Deref for RunId {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for RunId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for RunId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RunId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for RunId {
    type Err = Error;

    fn from_str(id: &str) -> Result<Self> {
        Self::new(id)
    }
}

impl PartialEq<str> for RunId {
    fn eq(&self, other: &str) -> bool {
        self.0 == other
    }
}

impl PartialEq<&str> for RunId {
    fn eq(&self, other: &&str) -> bool {
        self.0 == *other
    }
}

impl PartialEq<String> for RunId {
    fn eq(&self, other: &String) -> bool {
        &self.0 == other
    }
}

impl From<RunId> for String {
    fn from(id: RunId) -> Self {
        id.0
    }
}

impl<'de> Deserialize<'de> for RunId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let id = String::deserialize(deserializer)?;
        Self::new(id).map_err(serde::de::Error::custom)
    }
}

/// `{prefix}{suffix}`.
fn prefixed(prefix: &[u8], suffix: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(prefix.len() + suffix.len());
    k.extend_from_slice(prefix);
    k.extend_from_slice(suffix.as_bytes());
    k
}

/// A run group of any runtime on a [`Queue`]: the name of the runtime's step
/// queue and the group id. [`RunGroup::reference`](crate::RunGroup::reference)
/// and [`JobGroup::reference`](crate::jobs::JobGroup::reference) return the
/// reference of a group, which
/// [`StepOutcome::continue_on_group`](crate::StepOutcome::continue_on_group)
/// takes.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct GroupRef {
    queue: QueueName,
    id: RunId,
}

impl GroupRef {
    /// The group `id` of the runtime with the step queue `queue`.
    pub fn new(queue: QueueName, id: RunId) -> Self {
        Self { queue, id }
    }

    /// The name of the step queue of the group's runtime.
    pub fn queue(&self) -> &QueueName {
        &self.queue
    }

    /// The group id.
    pub fn id(&self) -> &RunId {
        &self.id
    }

    /// The namespace of the group's runtime.
    pub(crate) fn namespace(&self) -> Namespace {
        Namespace::new(self.queue.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_section_has_its_own_prefix() {
        let namespace = Namespace::new(QueueName::new("jobs").unwrap());
        for (index, section) in Section::ALL.into_iter().enumerate() {
            assert_eq!(section as usize, index, "{section:?}");
            let expected = format!("workflow/jobs/{}/", section.name());
            assert_eq!(namespace.prefix(section), expected.as_bytes());
        }
    }

    #[test]
    fn a_group_count_name_identifies_the_group_and_its_runtime() {
        let group = GroupRef::new(
            QueueName::new("jobs.v2").unwrap(),
            RunId::new("g-1").unwrap(),
        );
        let name = group.namespace().group_count_name(group.id());
        assert!(name.starts_with(RESERVED_COUNT_PREFIX));
        assert_eq!(group_of_count_name(&name), Some(group));
        assert_eq!(group_of_count_name("workflow/jobs/runs/g-1"), None);
        assert_eq!(group_of_count_name("orders/g-1"), None);
    }

    #[test]
    fn an_owned_group_id_belongs_to_one_submission_of_its_owner_and_one_name() {
        let owner = |job_id: &str| OwnerRef {
            queue: QueueName::new("owners").unwrap(),
            run_id: RunId::new("o").unwrap(),
            submission_id: SubmissionId::of_job(job_id),
        };
        let first = owner(&ulid::Ulid::new().to_string());
        let second = owner(&ulid::Ulid::new().to_string());
        assert_eq!(owned_group_id(&first, "g"), owned_group_id(&first, "g"));
        assert_ne!(owned_group_id(&first, "g"), owned_group_id(&second, "g"));
        assert_ne!(owned_group_id(&first, "g"), owned_group_id(&first, "h"));
    }

    #[test]
    fn run_id_rejects_empty_long_and_unsafe_ids() {
        for bad in [
            "",
            "run/1",
            "run 1",
            "run:1",
            &"a".repeat(MAX_RUN_ID_LEN + 1),
        ] {
            assert!(
                matches!(RunId::new(bad), Err(Error::InvalidRunId { .. })),
                "`{bad}` must be rejected",
            );
        }
        assert!(RunId::new("a".repeat(MAX_RUN_ID_LEN)).is_ok());
        assert!(matches!(
            "run/1".parse::<RunId>(),
            Err(Error::InvalidRunId { .. })
        ));
        assert_eq!("run-1".parse::<RunId>().unwrap(), "run-1");
        assert!(crate::durable::decode::<RunId>(&rmp_serde::to_vec("").unwrap()).is_err());
        assert_eq!(
            crate::durable::decode::<RunId>(&rmp_serde::to_vec("run-1").unwrap()).unwrap(),
            "run-1"
        );
    }
}
