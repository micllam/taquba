# Changelog

All notable changes to the `taquba` crate will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `JobRecord::claim_id`: the id of the claim of a claimed record, which
  identifies a delivery, and `None` in every other state. A struct literal of
  `JobRecord` must now add `claim_id: None`.
- `QueueView::payload`: reads the payload bytes of a record that a claim, a
  listing or a job read returned, and fetches an offloaded payload from the
  payload store. The writer's view returns `None` for a job that was removed
  after the read of the record.
- `SettlementEffects::count_compare` and `CountCompare`: the effects apply only
  while a count contains a number of active items, and a settlement fails with
  `Error::CountCompareFailed` otherwise. A struct literal of `SettlementEffects`
  must now add `count_compares: Vec::new()`, and a match on `Error` needs the
  new variant.
- `QueueStats::dead_lettered`: the cumulative count of the dead-letters of a
  queue, which a requeue does not lower, so a change reports a dead-letter that
  `QueueStats::dead` hides. A struct literal of `QueueStats` must now add the
  field.
- `Error::QueueEnded`: the error of each call on a queue that has ended at its
  close, a fence by a second writer or a panic of one of its tasks. An
  exhaustive match on `Error` must now add the variant.

### Changed

- `Queue::lease_expiry` takes the record of a claimed job and returns the expiry
  of the lease of its claim. A caller that previously passed a queue and an id
  must now pass the `Claim` of the job, or its record from `QueueView::get_job`
  or `QueueView::list_jobs`.
- The key of a claimed record contains its claim id after the job id, so the
  `Claimed` key space has a new on-disk layout. Every claimed job of a store
  must be settled before the upgrade.
- A claim now returns once it is durable, so every delivery counts toward
  `max_attempts` across a crash, and its lease starts at that return. A caller
  must now raise the timeout around a claim above one
  `OpenOptions::flush_interval` plus the write latency of the store.
- Updated slatedb from 0.18.0 to 0.18.1.
- `JobRecord::payload` is a `Payload`, which has the bytes of an inline payload
  or the object name of an offloaded payload, and `JobRecord::payload_ref` is
  removed. A reader of `job.payload` must now match on the `Payload`, call
  `Payload::inline` or read the bytes of either form with `QueueView::payload`.
- `Queue::claim`, `Queue::claim_batch`, `Queue::claim_with_wait`,
  `Queue::claim_by_id`, `QueueView::get_job`, `WaitOutcome::Done` and
  `WaitOutcome::Dead` return a record without the bytes of an offloaded payload.
  A caller that previously read the payload of such a record must now read it
  with `QueueView::payload` while the queue keeps the record.
- `Worker::process` and `Worker::process_with_effects` receive the payload bytes
  of the job as the parameter `payload`, after the record. An implementation
  must now add the parameter `payload: &[u8]` and read it in place of
  `job.payload`.
- A stored job record has its payload in the single key `payload`, so this
  release cannot read a record that 0.17.0 wrote. An upgrade must open a new
  store and enqueue in it each job of the old store that must still run.
- Each write of `Queue`, including `Queue::kv_put` and `Queue::kv_delete`, goes
  to a task of the queue, so a call that is dropped at a timeout after the task
  took its write still commits it. A caller that retries an enqueue after a
  dropped call must now pass `EnqueueOptions::dedup_key` or
  `EnqueueOptions::id_override`.
- An awaited write of `Queue` that ends without a commit, such as an enqueue
  whose dedup key exists, returns once the state that it read is durable, up to
  one `OpenOptions::flush_interval` later than in 0.17.0. A caller that bounds
  such a call with a timeout must now allow for that interval.
- `Queue::wait_for_completion` returns the outcome of a dead letter by lease
  expiry and of a cancel through the inbox once the transition is durable, up to
  one `OpenOptions::flush_interval` later than in 0.17.0. A caller that bounds
  the wait with a timeout must now allow for that interval.
- The `Cursor` key space is removed, and the first claim of each queue after an
  open scans its pending prefix from the front, as after a crash. A caller that
  bounds the first claim after a restart with a timeout must now allow for a
  scan of the jobs claimed after the last compaction.
- A call on a fenced `Queue`, on the view of a closed `Queue` or on a closed
  `QueueReader`, and a `Queue::open` that a concurrent open fences, fail with
  `Error::QueueEnded`, which `Error::is_permanent` reports as permanent, in
  place of `Error::Storage`. A caller that retries such an error, or that
  matches the close of the store in `Error::Storage`, must now handle
  `Error::QueueEnded`.
- A write awaiting its flush when the store fails, and `Queue::claim`,
  `Queue::claim_batch` and `Queue::claim_with_wait` after that failure, report
  `Error::QueueEnded` in place of the error of the failure in `Error::Storage`.
  A caller that retries such an error must now handle `Error::QueueEnded`.

### Removed

- `Queue::renew_lease` is removed, so `LeaseHandle::ensure_at_least` is the only
  call that extends a lease. A caller that claims jobs directly must now extend
  the lease through `Claim::lease` and read the new expiry with
  `Queue::lease_expiry`.
- `QueueView::job_record` is removed, because `QueueView::get_job` returns the
  same record without a fetch of the payload. A caller must now call `get_job`.
- `Queue::lease_handle` is removed, and `Claim::lease` returns the `LeaseHandle`
  of a claim, so a handle refers to the lease of its own queue. A caller must
  now call `claim.lease()` in place of `queue.lease_handle(&claim)`.
- `ClaimFence`, `LeaseHandle::fence` and `SettlementEffects::claim_fence` are
  removed, with the condition of effects on a live claim. A caller that needs
  the condition must apply the effects in the settlement of the claim.

### Fixed

- A claim by id that races another claim of the same job keeps the lease of the
  winning claim. In 0.17.0, the losing claim replaced it: the winner's
  settlement failed with `Error::ClaimLost`, a cancel fired the loser's token,
  and the reaper requeued the job at the loser's expiry.
- `run_worker_concurrent` lets its in-flight jobs finish after a claim error and
  then returns the error. In 0.17.0 it dropped them, and each job lost an
  attempt at the expiry of its lease.
- The dead retention sweep keeps a job that `Queue::requeue_dead_job` revived
  and that was dead-lettered again during the sweep. In 0.17.0 the sweep removed
  its new dead record, its attempt history and its payload object.
- A lease, a renewal, a retry backoff and the wait of `Queue::claim_with_wait`
  of `Duration::MAX` last indefinitely. In 0.17.0 `claim_with_wait` panicked,
  and the others panicked or ended immediately.
- `Queue::wait_for_completion` on a claimed job with an offloaded payload
  returns the `Done` outcome of an ack that does not keep the record. In 0.17.0
  a wait that read the claimed record before the ack returned
  `WaitOutcome::NotFound` when the ack deleted the payload object before the
  wait fetched it.
- `LeaseHandle::ensure_at_least` fails with `Error::ClaimLost` for a cancelled
  job whose claim ended or whose lease the reaper took. In 0.17.0 it failed with
  `Error::CancelRequested`, which reports the claim as still held.
- A missing payload object or a failure of the payload store fails only the
  payload read of its job. In 0.17.0 it failed the claim call, and every job of
  the batch stayed claimed until its lease expired.
- `run_worker` and `run_worker_concurrent` dead-letter a job whose payload
  object is missing, nack a job whose payload read the payload store fails, and
  claim the next job. In 0.17.0 the loop ended with the error of the read.
- `QueueView::get_job` returns a job whose payload object is missing, and
  `Queue::wait_for_completion` returns `WaitOutcome::Dead` for such a dead job.
  In 0.17.0 both failed with `Error::PayloadMissing`.
- An enqueue or a settlement whose store closes during its flush keeps the
  payload objects that it wrote. In 0.17.0 it deleted them, and the final flush
  of the close could make the record durable without its payload object.
- A job of `Queue::enqueue_with_effects` that waits for a count reads the count
  changes of its effects. In 0.17.0 it read the count before them, so a job that
  waited for a count that its own effects raised started at once.
- `Queue::wait_for_completion` that starts during the flush of an ack, a dead
  letter or a cancel returns the outcome of that transition once it is durable.
  In 0.17.0 it returned `WaitOutcome::NotFound` for a removed record, and the
  outcome of a kept record before the record was durable.
- `Queue::wait_for_completion_timeout` applies its timeout to the read of the
  record as well. In 0.17.0 the read was outside the timeout.
- `Queue::wait_for_completion` fails when the store closes, such as at a fence
  by a second writer. In 0.17.0 it waited without a bound.
- `Queue::wait_for_jobs_on` returns at the end of the queue, including a fence,
  and `Queue::claim_with_wait` fails then. In 0.17.0 each of them waited for the
  whole `max_wait`.
- A drop of a `Queue` without `Queue::close` fires the cancellation token of
  each claim, whose settlement can no longer succeed. In 0.17.0 the token never
  fired, and a handler ran until it ended on its own.

## [0.17.0] - 2026-11-06

### Added

- Count waits: a scheduled job enqueued with `EnqueueOptions::count_wait` waits
  for a named count to reach zero, which `SettlementEffects::count_up` and
  `count_down` change. A struct literal of either type needs the new field or
  `..Default::default()`.
- `SettlementEffects::kv_compares` with `KvCompare`: a settlement and
  `commit_effects` apply the effects only when each compared user KV key has its
  expected state, and fail with `Error::KvCompareFailed` otherwise, which makes
  `run_worker` and `run_worker_concurrent` run the job again. A struct literal
  of `SettlementEffects` needs the new field or `..Default::default()`, and a
  match on `Error` needs the new variant.
- `SettlementEffects::claim_fence` with `LeaseHandle::fence`: effects that a
  handler commits during its claim apply only while the claim is live, and fail
  with `Error::ClaimLost` once it has ended. A struct literal of
  `SettlementEffects` needs the new field or `..Default::default()`.

### Changed

- Updated slatedb from 0.17.0 to 0.18.0. The `object_store` re-export remains
  object_store 0.14.2. A store written with 0.16.0 opens without a migration
  step.

### Removed

- `Queue::kv_compare_commit`, which `commit_effects` with the compares of
  `SettlementEffects::kv_compares` replaces. After the upgrade, a caller must
  move its compares into the effects and match `Error::KvCompareFailed` where it
  read `None`.

### Fixed

- `QueueView::list_jobs` and `QueueView::kv_scan` allocate for the entries they
  read, so a `limit` such as `usize::MAX` returns its page, where it panicked
  with a capacity overflow or aborted the process.
- `run_worker` and `run_worker_concurrent` dead-letter a job whose settlement
  the queue rejects with a permanent error, with that error and without the
  effects. In 0.16.0, the job stayed claimed until its lease expired, and it was
  dead-lettered with "lease expired" after its attempts.

## [0.16.0] - 2026-10-29

### Added

- `EnqueueOptions::signal_wait`: a scheduled job waits for a signal, stored in
  `JobRecord::signal_wait` while the job is waiting, and `Queue::signal` wakes
  it by its id before its `run_at`, with the payload on `JobRecord::signal`. A
  signal to a job that is not waiting returns `SignalOutcome::NotWaiting`
  without a change. A wait without `run_at` fails with
  `Error::SignalWaitWithoutRunAt`.
- The inbox: `OpenOptions::inbox` with `InboxOptions::new` opens the queue with
  a prefix of objects through which another process enqueues, cancels and
  signals. The writer applies each entry once within
  `InboxOptions::record_retention`, and the key layout gains the `InboxRecord`,
  `InboxExpiry` and `InboxFailure` spaces. See ADR-0005.
- `InboxSender` writes an `InboxEntry` as a MessagePack body of at most
  `MAX_INBOX_ENTRY_SIZE` bytes: an `EnqueueEntry`, a `CancelEntry` or a
  `SignalEntry`. `InboxSender::pending` lists the entries of a queue that are
  awaiting a pass, with their `EntryKind` and size, without a read of an entry.
  `InboxSender::read` reads one listed entry as an `EntryRead`: the entry, an
  entry deleted after the listing or the `Rejection` that a pass would commit.
- `QueueView::inbox_record` reads the `InboxRecord` of an applied entry, with
  its `InboxOutcome`: the outcome of its operation or the `Rejection` that
  states the reason of its rejection. `EnqueueResult`, `CancelOutcome`,
  `SignalOutcome` and `FormError` implement `Serialize` and `Deserialize`.
- `Queue::apply_inbox_now` runs a pass of the inbox, and `Queue::inbox_accepts`
  reports whether the inbox accepts a queue. `Queue::inbox_record_retention`
  returns the record retention of the inbox. `default_inbox_path` returns the
  path of an inbox opened without `InboxOptions::path`.
- `EnqueueOptions` and `EnqueueRequest` implement `Serialize`, `Deserialize`,
  `PartialEq` and `Eq`, with `run_at` as milliseconds from the Unix epoch.

### Changed

- Claims within a priority follow the enqueue time of a job before its id, so a
  job with an `EnqueueOptions::id_override` keeps its place in FIFO order. Drain
  the pending jobs of a store written with 0.15.0 before the upgrade.
- `Error::InvalidQueueName` and `Error::InvalidId` give their reason as a
  `FormError`, which identifies the broken rule and the character at fault.
  Match the variants of `FormError` in place of the text of the reason.
- `QueueName` accepts 1 to 255 bytes of `[A-Za-z0-9._-]` with a letter or a
  digit first, so a queue name is a single segment of an object path. Drain a
  queue whose name has another form, and rename it, before the upgrade.
- `Queue::wake_scheduled` takes the job id alone, and `JobRecord::woken_at` and
  `JobRecord::wake_payload` are removed, so the bytes of a job woken in 0.15.0
  are unreadable. Deliver bytes with `Queue::signal` to a job enqueued with
  `EnqueueOptions::signal_wait`, and read them from `JobRecord::signal`.
- `Queue::queue_config` returns the `QueueConfig` of a queue and replaces
  `Queue::queue_lease_duration`, `Queue::queue_keep_done_jobs` and
  `Queue::queue_dead_retention`. Read the field of the returned config in place
  of each removed method.

### Removed

- `Error::Serialization` is removed, as the crate encodes only its own records,
  whose encoding cannot fail. Remove the match arm of the variant.

### Fixed

- The retention sweep of done and dead records deletes their payload objects
  after one flush at its end, so a crash before the flush no longer restores a
  record whose payload is gone. A record that an earlier crash left without its
  payload is removed at the next sweep, as before.

## [0.15.0] - 2026-10-14

### Added

- `OpenOptions::in_process_compactor` and
  `OpenOptions::in_process_garbage_collector`: whether the writer process runs
  SlateDB's compactor and garbage collector, so a store maintained outside the
  process opens without them. Both default to `true`, and an existing open is
  unchanged.
- `open_url`: the object store of a URL with the path that the URL gives, with
  the provider options from the variables whose name starts with `AWS_`,
  `GOOGLE_` or `AZURE_`. A URL that does not open fails with the new
  `Error::InvalidStoreUrl`, whose `StoreUrlError` source is the parse error of
  the URL or the error of the object store.

### Changed

- `Queue::kv_compare_commit` takes a list of compares and applies the effects
  when every compare matches, so a commit depends on every record that a caller
  read. A compare is a key with the expected state of that key: pass
  `&[(key, expected)]` in place of `key, expected`.
- The crate depends on slatedb 0.17.0, and the `object_store` re-export is
  object_store 0.14.2. A store written with 0.16.0 opens without a migration
  step.
- `kv_scan` and `kv_entries` on `QueueView` take a `KvOrder`, so a listing of
  time-ordered keys reads its latest entries in one page. Pass
  `KvOrder::Ascending` after the range for the order of 0.14.0.
- Once its store closes, `Queue` fires each claim's token and fails each renewal
  with `ClaimLost`, so a watching handler stops at a fence. A caller that claims
  directly and ignores its token must watch it to stop before its settlement
  fails.
- `run_worker` and `run_worker_concurrent` drop in-flight `process` futures once
  the store closes, so a handler stops at its next await point. A handler must
  tolerate a stop at an await point, which a crash of its process also requires.
- `Queue::claim` and `claim_batch` fail with the store's error once the store
  closes, so a worker loop on an idle fenced queue returns. A caller that polls
  an empty queue must stop on that error.
- The background tasks of a `Queue` end once its store closes, so a fenced
  process logs the close once and stops logging a failure at every tick. A
  process must reopen the store to resume its work.

<!-- vale off -->

## [0.14.0] - 2026-09-25

### Added

- `Queue::kv_compare_commit`: `commit_effects` conditional on the value
  or the absence of one user KV key, so a record and the state written
  with it commit against the value a caller read. A failed compare does
  not apply the effects and returns `None`.
- `QueueView::job_record`: one job by id in the stored form of
  `list_jobs`, so a read of its state does not fetch an offloaded
  payload object.
- `ExpiryIndex`: a time-ordered index over one prefix of the caller KV
  namespace, whose due entries a pass removes in one transaction with
  the state they refer to, so a crate over the queue does not keep its
  own retention sweep. An entry is written with
  `SettlementEffects::expiry_entry`, listed in `expiry_entries`. A pass
  returns without a read until an entry can be due and starts its scan
  at that entry.

### Changed

- `kv_scan` and `kv_entries` on `Queue` and `QueueReader` take a
  `KvRange` over the keys within the prefix, so a listing of time-ordered
  keys begins and ends at a bound. `KvPage::next_cursor` becomes
  `KvPage::more`: pass `..` for the whole prefix, and continue a page
  from `Bound::Excluded` of its last key.
- The read-only queries of `Queue` and `QueueReader` (`stats`,
  `list_queues`, `list_jobs`, `jobs`, `dead_jobs`, `get_job`,
  `attempt_history`, `kv_get`, `kv_scan` and `kv_entries`) are the
  methods of `QueueView`, returned by `Queue::view` and
  `QueueReader::view`, so one function reads through the writer or
  through a reader in another process. Call the reads on `view()`.
- `QueueView::list_jobs`, `jobs` and `dead_jobs` return an offloaded
  record without its payload bytes and with `payload_ref` set, so a page
  does not read an object and does not fail on a payload object removed
  after the scan. Fetch one job with its payload through
  `QueueView::get_job`.
- The scheduler reads the scheduled key space only when a job can be
  due, from the earliest such job, so an idle queue does not read from
  the store at the scheduler interval. The done retention sweep reads
  the done key space the same way, at the reaper interval.
- `Queue::enqueue_with_kv` becomes `Queue::enqueue_with_effects`, which takes a
  `SettlementEffects` in place of the map of KV writes and returns the job's
  `EnqueueResult` paired with the results of the effects' enqueues, so the
  enqueues, the KV deletes and the expiry entries of a submission commit with a
  new job and are dropped on a `dedup_key` hit as the KV writes are. Pass
  `SettlementEffects::default().kv_writes(map)` and read the job's result from
  the first value of the pair.

## [0.13.0] - 2026-09-16

### Added

- `QueueName`: a queue name validated against the key encoding's bound
  of `MAX_QUEUE_NAME_LEN` bytes, built by `QueueName::new` or
  `str::parse`. It dereferences to `str` and implements `PartialEq<str>`.
- `JobRecord::is_last_attempt`: whether a transient failure of the
  current attempt dead-letters the job.
- `Queue::kv_entries` and `Queue::jobs`, with the same methods on
  `QueueReader`: the `kv_scan` and `list_jobs` listings as streams
  that fetch one page at a time and no further page once the consumer
  stops reading.
- `WorkerHandle`: a loop spawned as a Tokio task, stopped through
  `shutdown` or the shutdown future given to `spawn` and joined with
  `wait`.
- `Queue::claim_by_id` and `ClaimOutcome`: claim one pending or scheduled
  job by ID without the scan, with the attempt, the dedup release and the
  lease of a scan claim.

### Changed

- **Breaking (storage):** `JobRecord::payload` and `wake_payload` are
  stored as MessagePack binary strings. Stored as integer arrays before,
  a byte at or above `0x80` took two bytes.
- **Breaking (source):** `Queue::requeue_dead_job` takes the job's id
  and reads the stored record inside its transaction, as `Queue::cancel`
  and `Queue::wake_scheduled` do. A caller that passed a record passes
  its id.
- **Breaking (storage):** the claim-scan record that `Queue::close`
  writes has a new layout. The first claim after opening a store written
  by an earlier version scans from the front of the pending prefix.
- **Breaking (source):** `JobRecord::queue` is a `QueueName`. A caller
  that reads the field as a `str` is unchanged. One that moves it into
  a `String` converts it with `into_string` or `to_string`.
- `Queue::open` rejects a `queue_configs` key over `MAX_QUEUE_NAME_LEN`
  bytes with `Error::InvalidQueueName`. Such a configuration did not
  apply to any job before.
- **Breaking (source):** `Queue::wait_for_completion(id)` waits without
  a bound. The bounded wait is `Queue::wait_for_completion_timeout(id,
  timeout)`, which returns `None` when the timeout elapses first, and
  `WaitOutcome::TimedOut` is removed.
- A struct literal builds `OpenOptions`, `QueueConfig`, `EnqueueOptions`,
  `ReaderOptions` and `SettlementEffects` outside the crate, and a new field
  breaks a literal that lists every field. A literal that ends in
  `..Default::default()` compiles after a field is added, and the setters
  are unchanged.

### Fixed

- `Queue::close` closes the database when the write of the claim-scan
  state fails, and logs the failure. The next open then scans from the
  front of the pending prefix.
- `Queue::open` deletes a claim-scan record that does not decode, with a
  warning, where it failed the open before.
- `taquba_jobs_enqueued_total` counts a job enqueued through
  `SettlementEffects` (`ack_with`, `nack_with`, `dead_letter_with`,
  `cancel_with` and `commit_effects`), which the counter missed. The
  enqueue-latency histogram is unchanged and still measures the enqueue
  calls only.
- `Queue::requeue_dead_job` awaits the durability of its commit and
  retries a transaction conflict. A crash after the call returned left
  the job dead, and a conflict with the dead-retention sweep was
  reported as `Error::Storage` in place of `Error::JobNotFound`.

## [0.12.0] - 2026-09-02

### Added

- `Queue::commit_effects`: applies a `SettlementEffects` (enqueues, KV
  writes and deletes) as one transaction with no job transition and
  returns one `EnqueueResult` per enqueue; a dedup hit downgrades that
  enqueue while the rest of the effects still apply.
- Settlement effects on the failure and cancellation transitions.
  `Queue::dead_letter_with` applies `SettlementEffects` atomically
  with the dead-letter transition, exactly as `Queue::ack_with` does
  with the acknowledgement. `Queue::nack_with` returns the new
  `NackOutcome` and applies its effects only when the nack exhausts
  the job's attempts and dead-letters it; a retried nack discards them.
  `Queue::cancel_with` applies its effects only with a
  `CancelOutcome::Removed` removal. The worker loops route an error
  wrapped in the new `FailWith` to `dead_letter_with` or `nack_with`,
  so a `Worker` can attach effects to a failure without access to the
  claim.
- Writer-liveness observables on `QueueReader`, for admin tooling that
  must judge whether a writer process is alive before a destructive
  act. `QueueReader::last_store_activity` returns a `StoreActivity`:
  the manifest's newest L0 flush timestamp and writer epoch for
  display, plus the durable sequence number, which a destructive
  operation watches for advance over a few poll intervals so the
  judgment involves no clock comparison.
- `OpenOptions::liveness_heartbeat` (default `None`): the writer
  commits a liveness beat on the interval, the first during open, and
  `QueueReader::writer_heartbeat` returns the latest as a
  `WriterHeartbeat` (counter, writer clock time, interval, writer
  epoch, closed marker). A beat is an ordinary store commit, so a
  writer that lost the store to a successor stops producing observable
  beats at its next flush; a fresh beat proves the process that owns
  the store is alive and proves nothing about its workers. A clean
  `Queue::close` commits a final beat marked closed, distinguishing a
  deliberate shutdown from a writer that stopped beating. A failed
  beat is logged at error level and counted as
  `taquba_heartbeat_failures_total` (`metrics` feature).
- `Error::StoreNotInitialized`: `QueueReader::open` against a path
  holding no objects at all reports the typed variant; a path holding
  objects whose manifest cannot be read still reports
  `Error::Storage`.
- `Error::ConflictingKvEffect`: a `SettlementEffects` value naming the
  same key in both `kv_writes` and `kv_deletes` is rejected before the
  settlement transaction begins. The delete silently took precedence.
- `Queue::lease_handle` builds the `LeaseHandle` for a held `Claim`,
  for callers that run `Worker::process` from their own claim loop.
- `EnqueueResult::into_id`, the by-value form of `EnqueueResult::id`.
- `OpenOptions::wal_object_store` and `ReaderOptions::wal_object_store`
  (default `None`): place the write-ahead log on a separate object
  store from the manifest and compacted data.
- `ReaderOptions::skip_wal_replay` (default `false`): the reader reads
  no WAL at open or on refresh and observes only state flushed to the
  primary store, which lowers the cost of opening and refreshing a
  reader.

### Changed

- **Breaking:** `OpenOptions`, `QueueConfig`, `EnqueueOptions`,
  `ReaderOptions` and `SettlementEffects` are `#[non_exhaustive]`, so
  they can no longer be built with struct-literal syntax outside the
  crate; each gains chainable setters (one per field, taking the field's
  type or, for `Option` fields, anything `Into<Option<T>>`), plus
  `OpenOptions::queue_config`, `EnqueueOptions::header`,
  `SettlementEffects::enqueue`, `SettlementEffects::kv_put` and
  `SettlementEffects::kv_delete` for single entries. Fields stay public
  for reads and assignment. A field added later is no longer a breaking
  change.
- **Breaking (storage):** `JobRecord::status` is no longer part of the
  stored record value; it is derived from the key space a record is
  read from, which was already the authoritative state.
- **Breaking:** `WaitOutcome` names the terminal transition instead of
  wrapping an optional record: `Completed(Option<Box<JobRecord>>)` is
  replaced by `Done(Box<JobRecord>)` (acknowledged),
  `Dead(Box<JobRecord>)` (dead-lettered by a worker, an exhausted nack
  or the reaper) and `Cancelled` (removed by `cancel` before it was
  claimed). Under the default configuration `Completed(None)` could
  not distinguish an acknowledged job from a cancelled one.
  `Queue::wait_for_completion` now receives the outcome from the
  settlement itself rather than re-reading the job after a wake-up, so
  a transition observed while waiting always delivers the final record
  with its payload inline, whether or not the queue retains it; the
  retention matrix governs only a job that was terminal before the
  call. A terminal transition wakes only the tasks waiting on that
  job. `WaitOutcome` is `Clone`.
- `AckEffects` is renamed `SettlementEffects`, the effects now riding
  the dead-letter, exhausted-nack and cancellation transitions as well
  as the acknowledgement. Fields and behaviour are unchanged.
- `JobRecord::cancel_token` is removed. The cooperative cancellation
  token is exposed as `Claim::cancel_token` for callers holding a claim
  and as `LeaseHandle::cancel_token` inside `Worker::process`, both
  non-optional. The token of a `LeaseHandle::detached` handle is never
  fired.
- Metrics: `Queue::renew_lease` increments
  `taquba_lease_renewals_total{queue}` only when the call changes the
  expiry; a renewal to the current expiry is not counted, matching
  `LeaseHandle::ensure_at_least`.
- A settlement reads the clock once: the attempt-history entry's
  `recorded_at` equals the `completed_at` of the done record, the
  `failed_at` of the dead record or the base of the retry `run_at`,
  where it was previously read separately and could trail them.
- `Queue::ack` writes the retained done record from the stored claimed
  record, as every other settlement does, so a `cancel_requested`
  persisted during the delivery appears on the done record; it was
  previously written from the claim's copy and lost the flag.
- Upgraded the SlateDB dependency to 0.16.0 (from 0.15.0).
- The claim-recovery scan at open and the retention sweeps set
  `ScanOptions::read_ahead_bytes`, so one object-store request fetches
  many blocks; each block previously required its own request.

### Fixed

- A nack that exhausts the job's attempts, and the reaper's dead-letter
  of an expired lease, clear `claimed_at` on the dead record, as
  `dead_letter` does.
- `enqueue_batch` retries its transaction on a commit conflict, as
  every other writing call does; it previously reported the conflict
  as `Error::Storage`.
- A job re-claimed between a settlement's commit and its cleanup lost
  its cancellation token, so a later `Queue::cancel` persisted the
  request without firing it and the worker observed the cancellation
  only after its lease expired. The reaper retained the token of every
  claim it requeued.

## [0.11.0] - 2026-08-12

### Added

- `LeaseHandle`: the lease capability passed to `Worker::process`.
  `LeaseHandle::ensure_at_least(remaining)` extends the lease when it
  would end sooner than `remaining` from now (plus an internal
  settlement margin), never shortens it, and fails with
  `Error::ClaimLost` once the claim has ended. `LeaseHandle::detached`
  builds a no-op handle so worker types stay constructible in unit
  tests.
- `Queue::lease_expiry`: the current lease expiry of a claimed job, read
  synchronously from the in-memory lease state. Returns `None` when this
  process holds no live lease for the job.
- `Error::CancelRequested`: `Queue::renew_lease` and
  `LeaseHandle::ensure_at_least` refuse renewal once `Queue::cancel` has
  requested cancellation of the job, leaving the lease to expire. The
  claim is still held and settleable, so a delivery that observes its
  cancellation token settles as usual.
- Metrics: the new `taquba_lease_renewals_total{queue}` counter counts
  lease renewals, incremented by `Queue::renew_lease` and by a
  `LeaseHandle::ensure_at_least` call that extends the lease (`metrics`
  feature).
- `QueueReader`: a read-only view of a queue store, openable from a
  process other than the writer's. Serves the queue's read-only API
  (`stats`, `list_queues`, `list_jobs`, `dead_jobs`, `get_job`,
  `attempt_history`, `kv_get`, `kv_scan`) against a view that lags the
  writer by its flush interval plus the reader's manifest poll
  interval, observing whole commits or nothing. `ReaderOptions` selects
  a `ReaderMode`: the default `ManagedCheckpoint` maintains a
  garbage-collection-protected checkpoint and requires write
  credentials to the bucket; `FollowLatest` performs no object-store
  writes but must tolerate reads failing on collected objects. A
  reader offers no lease view, and `Error::PayloadMissing` through a
  reader can be transient (see its docs). Reader and writer must run
  the same taquba minor version.

### Changed

- **Breaking (on-disk):** a claimed job's record now lives under a
  `Claimed` key that is stable for the life of the claim, and the lease
  itself (current expiry and claim token) is in-memory process state
  rather than stored. A lease renewal is a synchronous memory operation
  with no durable write. Drain a store of claimed jobs before upgrading:
  jobs left claimed under the old layout are not migrated.
- **Breaking (behaviour):** every claimed job found when the queue is
  opened is re-queued immediately (or dead-lettered if out of attempts),
  rather than waiting out its recorded lease: a claim present at open
  belongs to a process that no longer holds the store. If that process
  is in fact still running (a fenced writer, for example), its side
  effects can overlap the requeued job's as soon as the store opens.
  The requeue appends the new `AttemptOutcome::Interrupted` history
  entry; the next claim consumes an attempt as usual, so `max_attempts`
  still bounds a crash-looping job.
- **Breaking (source):** `Queue::renew_lease` is now synchronous (no
  longer `async`), since renewal writes nothing durable.
- **Breaking (source):** the `Queue::claim*` calls return a new `Claim`
  type instead of `JobRecord`, and `Queue::ack`, `Queue::ack_with`,
  `Queue::nack`, `Queue::dead_letter` and `Queue::renew_lease` take one by
  shared reference. `Claim` dereferences to the claimed record, so
  `claim.payload` and `claim.id` read as before; `Claim::job` borrows the
  record and `Claim::into_job` takes it by value. A claim survives a lease
  renewal and settles afterwards; a claim held across a reaper requeue is
  still rejected with `Error::ClaimLost`. Inside a `Worker`, renewal goes
  through the `LeaseHandle` instead; `Queue::renew_lease` serves callers
  that call `claim`/`claim_batch` directly.
- **Breaking (source):** `Worker::process` and `Worker::process_with_effects`
  take `&JobRecord` plus `&LeaseHandle`. The claim never reaches user
  code: the worker loop keeps it and settles the job when `process`
  returns, and the handle extends the lease without being able to
  settle, so a handler cannot settle its own job mid-execution even if
  it holds the queue.
- `Queue::get_job` and `Queue::list_jobs` return `JobRecord`, which the
  settlement calls no longer accept, so settling a record without holding
  its claim is a compile error rather than `Error::InvalidState` at run
  time.
- **`Queue::renew_lease` returns the new expiry** (epoch milliseconds)
  instead of updating the record in place.
- **Breaking (behaviour):** `Queue::list_jobs` with `JobStatus::Claimed`
  returns jobs in enqueue order rather than lease-expiry order, and scans
  only the requested queue. Lease-expiry order is not stable under renewal.
- **Breaking (source):** `JobRecord::lease_expires_at` is removed; the
  lease expiry is process state, read with `Queue::lease_expiry`.

### Fixed

- A `Queue::cancel` request persisted while the job was claimed is no
  longer lost when the delivery settles with `Queue::nack` or
  `Queue::dead_letter`: the settlement bases the record it writes on the
  record stored at settlement time rather than the claim's copy.

## [0.10.0] - 2026-08-07

### Added

- `Queue::wake_scheduled`: move a scheduled job to pending before its
  `run_at`, optionally attaching bytes that the worker observes on delivery
  via the new `JobRecord::wake_payload` field. The wake stamps the new
  `JobRecord::woken_at` field, so an early wake is distinguishable from
  ordinary promotion at `run_at` regardless of whether bytes were attached.
  The targeted counterpart of the scheduler's due-job promotion; returns a
  `WakeOutcome`.
- `Queue::kv_put`: standalone durable write to the user KV namespace, for
  coordination state whose lifecycle is not tied to a single queue
  transition. Writes coupled to a queue transition should continue to use
  `enqueue_with_kv` / `ack_with`.
- `Queue::kv_compare_delete`: delete a user KV entry only if it still holds
  the expected value, so a concurrently replaced value is never deleted by
  mistake.
- Automatic payload offload: payloads larger than
  `OpenOptions::payload_offload_threshold` (default 256 KiB, the new
  `DEFAULT_PAYLOAD_OFFLOAD_THRESHOLD`) are written once as objects in a
  payload object store instead of inline in the job record, so state
  transitions no longer rewrite large payloads. The record stores the new
  `JobRecord::payload_ref` field; claims and job reads fetch the object
  transparently, and the object is deleted when the record leaves the queue.
  The payload store defaults to `"{path}-payloads"` in the queue's own
  object store and is separately configurable via
  `OpenOptions::payload_store` and `OpenOptions::payload_path`. New error
  variants `Error::PayloadStore` and `Error::PayloadMissing`. Setting the
  threshold to `None` disables offloading.
- `QueueStats` implements `Serialize` and `Deserialize`, so stats snapshots
  can be serialized directly (for example by a JSON admin endpoint) without
  a caller-defined intermediate type.
- `Queue::list_jobs`: page through one queue's jobs in one lifecycle state,
  returning the new `JobPage` (jobs plus an opaque resume cursor). Jobs are
  returned in the state's scan order: pending in claim order, scheduled by
  `run_at`, claimed by lease expiry, done by completion time and dead in
  enqueue order. Complements `Queue::dead_jobs`, which remains the
  ID-cursor listing of the dead-letter set.
- Per-attempt history: every settlement of a claim (ack on a queue with
  `keep_done_jobs`, nack, dead-letter, lease expiry) appends one entry to a
  durable per-job history, read back via the new
  `Queue::attempt_history` as a `Vec<JobAttempt>` (attempt number, claim
  and settlement times, an `AttemptOutcome` and the reported error), so a
  job that failed multiple times exposes every error rather than only
  `last_error`. `Queue::requeue_dead_job` appends a `Requeued` marker and
  keeps prior entries. The history is written through a merge operator
  (one write per settlement, no read-modify-write) and is removed in the
  same transaction that removes the job's last record.
- `Queue::kv_compare_put`: write a user KV entry only if it still holds an
  expected value (`Some`) or is still absent (`None`), in one transaction.
  The read-modify-write primitive for the namespace; concurrent updates of
  one entry lose no writes.
- `Queue::kv_scan`: paged listing of the user KV namespace under a key
  prefix, in ascending key order with an opaque resume cursor (returned as
  the new `KvPage`). The enumeration and export primitive for the
  namespace; internal key spaces are never visible in the results.
- `Queue::next_job_id`: take a job id without enqueuing, for callers that
  need it before the enqueue commits and pass it back as
  `EnqueueOptions::id_override`. Ids come from the queue's own generator,
  so an override taken this way preserves claim order where an
  independently generated one need not.

### Changed

- **Breaking (on-disk):** internal keys use a binary encoding. Every key is
  `[tag, version, fields...]`: a one-byte key-space tag, a one-byte format
  version and order-preserving binary fields (big-endian timestamps and
  priorities, length-prefixed queue names), replacing the string prefixes
  and zero-padded ASCII fields. Queue names are now limited to
  `MAX_QUEUE_NAME_LEN` (255) bytes; longer names return the new
  `Error::InvalidQueueName`.
- A job id's timestamp component is taken from the queue's `Clock` rather
  than from the system clock. When that clock repeats or goes backwards
  the id keeps the preceding id's timestamp and increments its random
  component, so ids still ascend and a timestamp never moves backwards.
  Under the default clock the timestamp is the system time in
  milliseconds, as before.
- Upgraded the SlateDB dependency to 0.15.0 (from 0.13.1).
- The claim scan opts in to block caching, which SlateDB leaves off for
  scans. Without it a claim re-read the same block from object storage
  every time, once the compacted level held a sorted run the scan had to
  consult, so an unbatched queue was limited to one claim per
  object-store read. Claim throughput now holds across that transition.

### Removed

- **Breaking:** `Queue::wait_for_jobs`, the queue-agnostic wait. Use
  the queue-scoped `Queue::wait_for_jobs_on`, which wakes one waiter
  per inserted job; to wait on several queues at once, `select!` over
  one call per queue. The internal queue-agnostic notify channel is
  removed with it.
- **Breaking:** `CancelOutcome::acted`. Match on the enum instead:
  `!matches!(outcome, CancelOutcome::NotFound)`.
- **Breaking:** `MockClock::set`. Construct with `MockClock::new` and
  move time forward with `MockClock::advance`; tests should not move a
  shared clock backwards.

## [0.9.0] - 2026-06-23

### Added

- Optional `metrics` feature emitting queue health metrics through the
  [`metrics`](https://docs.rs/metrics) facade: counters
  `taquba_jobs_{enqueued,claimed,completed,nacked,dead_lettered,reaped}_total`
  and latency histograms `taquba_{enqueue,claim,ack}_duration_seconds`, all
  labelled by queue. No exporter is pulled in; the host process installs a
  recorder (for example Prometheus or an OTLP bridge), and emission is a
  no-op until one is installed. With the feature off, all emission compiles
  to nothing.
- `OpenOptions::metrics_sample_interval` (defaults to `None`): when set and
  the `metrics` feature is on, a background sampler periodically emits the
  depth gauges `taquba_pending_jobs` / `taquba_claimed_jobs` and
  `taquba_oldest_pending_age_seconds` (age of the job at the front of the
  claim order), per queue.
- With the `metrics` feature, SlateDB's own storage metrics (write, flush,
  compaction, and cache, with dot-separated names such as
  `slatedb.db.write_ops`) are forwarded into the same `metrics` recorder, so
  storage and queue metrics appear together in one scrape.

### Fixed

- Job ids now increase with enqueue order even when generated inside one
  millisecond, so jobs of equal priority are claimed in enqueue order as
  documented. Ids come from one monotonic ULID generator per store rather
  than from `Ulid::new()`, which ordered ids of the same millisecond
  arbitrarily; pending keys sort by id within a priority, so those jobs
  could be claimed out of order, which concurrent producers made reachable
  in ordinary use. `enqueue_batch` was already monotonic within one call
  and is now monotonic across calls as well. Ids remain ULIDs and the key
  layout is unchanged; a caller-supplied `EnqueueOptions::id_override`
  still determines its own ordering.
- `Queue::claim` and `Queue::claim_batch` now bound the cursor-resumed
  scan to the queue's `pending:` prefix instead of scanning unbounded to
  the end of the keyspace. When a claim resumed from the recorded cursor
  bound, the step that detects a drained queue continued past the last
  live `pending:` key into the remainder of the keyspace before
  terminating, so on a shallow or near-empty queue nearly every claim
  incurred that traversal and claim latency increased as tombstones
  accumulated between compactions. The scan now ends at the prefix upper
  bound, within which every live pending key sorts. The front prefix scan
  taken on cold start or restart was already bounded and is unchanged. No
  API or on-disk change.

## [0.8.0] - 2026-06-15

### Added

- `Queue::claim_batch` claims up to `max_jobs` pending jobs in one
  transaction, sharing one claim-lock hold and one commit across the
  batch. Jobs are returned in claim order and share one lease.
  `Queue::claim` is now a batch of one.
- `Queue::wait_for_jobs_on` blocks until a job becomes claimable on
  one queue. Unlike `Queue::wait_for_jobs`, the wakeup is queue-scoped
  and delivered to one waiter per inserted job.
- `Queue::ack_with` acknowledges a job and applies a set of effects in
  the same transaction: follow-up enqueues (`AckEffects::enqueues`,
  honouring `run_at`, `dedup_key`, `priority`, and `id_override` per
  request) and caller KV writes and deletes. Either the ack and every
  effect land together or nothing does; when the claim is gone the
  call fails with `ClaimLost` and applies nothing, so a chained job
  exists only if the settlement that created it won. `Queue::ack` is
  now `ack_with` with empty effects.
- `Error::ClaimLost`: returned by `ack`, `ack_with`, `nack`,
  `dead_letter`, and `renew_lease` when the record's claim is no
  longer present (the lease expired and the reaper requeued the job,
  or the record is a stale copy from before a lease renewal rotated
  the claimed key). These cases previously returned the catch-all
  `Error::InvalidState`, which remains for genuine misuse (a record
  missing `lease_expires_at`, `requeue_dead_job` on a non-dead
  record).
- `Worker::process_with_effects`: workers can return `AckEffects`
  from processing, which `run_worker` and `run_worker_concurrent`
  apply atomically with the job's acknowledgement via
  `Queue::ack_with`. `process` and `process_with_effects` default to
  each other; implement exactly one. Existing `Worker`
  implementations are unaffected.
- `Queue::close` persists each queue's claim-scan state (scan bound
  and emptiness marker) under a new `cursor:` key prefix; the next
  open restores the in-memory state from it and deletes the record. The
  first claim after a clean restart resumes at the recorded bound
  instead of re-scanning the tombstone band left by previously claimed
  jobs, whose cost grows with the band and the store's latency. After
  a crash the record is absent and the first claim falls back to the
  front prefix scan as before.

### Changed

- `run_worker` no longer exits when settling a job fails. Settlement
  failures (including `ClaimLost` when a job outlives its lease and
  the reaper requeues it) are logged and the loop continues, matching
  `run_worker_concurrent`; the redelivered attempt settles the job.
  Claim-path errors still terminate both loops. Both loops log a lost
  claim distinctly from other settlement failures.
- `run_worker_concurrent` claims jobs in batches sized to its free
  capacity via `Queue::claim_batch`, costing one claim transaction
  per batch instead of per job under a backlog. Jobs are still
  processed concurrently and acked individually.
- `Queue::claim_with_wait` and the `run_worker` / `run_worker_concurrent`
  loops wait on a queue-scoped wakeup that wakes one waiter per
  inserted job, instead of the process-wide notification that woke
  every waiting worker on every insert. A pool of idle workers no
  longer contends on the claim path when a single job arrives, and a
  worker claiming a job passes one wakeup on so a backlog keeps waking
  further workers. `Queue::claim_with_wait` now also keeps waiting out
  its full `max_wait` after losing a claim race instead of returning
  `None` early.
- `Queue::claim` commits without awaiting WAL durability. Claims
  serialise per queue through the claim lock, which excluded them from
  WAL group commit: the lock holder awaited its flush before the next
  claim could start, making the flush round trip the queue's claim
  throughput ceiling.
  Losing an unflushed claim in a crash leaves the job pending, so it
  is redelivered immediately on recovery instead of after its lease
  expires; at-least-once delivery is unaffected, and a settled job's
  claim is always durable because later durable commits flush
  preceding WAL entries.
- The scheduler promotes due jobs without awaiting WAL durability,
  for the same reasons and with the same crash behaviour as the
  reaper change below: a lost promotion leaves the scheduled key in
  place with its `run_at` in the past, and the next tick re-promotes
  it. A backlog of due jobs (a retry-backoff wave, or scheduled jobs
  accumulated during downtime) no longer promotes at one job per
  flush interval.
- The reaper requeues and dead-letters expired claims without awaiting
  WAL durability. Each expired claim is processed in its own
  transaction, and awaiting the flush serialised the sweep at one job
  per flush interval (about ten per second at the default 100 ms
  flush). A commit lost in a crash leaves the expired claim in place
  for the next sweep, which re-processes it without consuming an
  attempt, and later durable commits flush preceding WAL entries, so
  a settled job's requeue is durable by ordering.
- The done and dead-letter retention sweeps delete expired records
  without awaiting WAL durability, for the same reasons as the reaper
  and scheduler changes above: a delete lost in a crash leaves the
  record in place for the next sweep, whose existence re-check keeps
  the rerun idempotent. With this, no background sweep awaits the
  flush; only caller-driven operations do. A retention backlog no
  longer delays the lease reaping that shares its tick.
- `Queue::claim` tracks per-queue emptiness and a scan bound in
  process memory. Polling an empty queue answers without a storage
  scan or the claim lock, and the pending tombstone band is never
  re-walked from the front while the process stays up; a full prefix
  scan now happens only on cold start or process restart.
- Queue stats counter merges are excluded from transaction conflict
  detection. The merges are commutative, so concurrent job-state
  transitions on the same queue no longer abort and retry each other
  over the shared stats keys.

### Fixed

- A `pending:` insert landing behind the claim cursor while a claim
  was in flight could have its cursor invalidation overwritten by
  that claim's cursor update, hiding the job from cursor scans until
  the queue next drained. The scan bound now moves back to include
  such inserts, and a claim drops its bound advance when the bound
  moved while it ran.
- A `pending:` key could be hidden from claims indefinitely when its
  insert committed while a claim was in flight and the key sorted at
  or below the keys that claim advanced the scan bound past. Job ids
  are generated before the enqueue transaction commits, so commit
  order can invert key order under concurrent producers, and a
  requeue (reaper or nack) restores a job at its original key. The
  next claim then recorded emptiness at a valid epoch and the queue
  answered `None` while live jobs were pending. Bound advances now
  clamp to the smallest key recorded since the bound was observed,
  including when no bound exists yet (the first claim after a
  process restart) and when the key equals the claimed one (the
  claimed job requeued after its lease expired within the claim).
- Duplicate `EnqueueOptions::id_override` values are now rejected
  transactionally with `Error::DuplicateJobId` instead of overwriting
  `jobindex:{id}` and leaving older queue-state records behind.
- `Queue::ack`, `Queue::nack`, `Queue::dead_letter`, and
  `Queue::renew_lease` now check that the expected `claimed:` record
  still exists before settling a job. A worker finishing after its
  lease was reaped now gets `Error::ClaimLost` instead of being
  able to ack, retry, dead-letter, renew, or corrupt stats from a
  stale `JobRecord`.
- `Queue::nack` and `Queue::renew_lease` now retry on transaction
  conflict like `Queue::ack` and `Queue::dead_letter` already did.
  A reaper committing the expired-lease delete concurrently with a
  late settlement is now retried (and resolves to `Error::ClaimLost`
  on the next attempt) instead of surfacing a raw SlateDB transaction
  error to the caller.
- `Queue::requeue_dead_job` now checks that the dead-letter record
  still exists before reviving it. Requeueing a stale record after
  dead-letter retention swept it now returns `Error::JobNotFound`
  instead of recreating the job and corrupting queue stats.

## [0.7.0] - 2026-05-28

### Added

- `EnqueueOptions::id_override` lets callers supply the job id instead
  of receiving a generated ULID. Useful when the id must be known before
  the enqueue returns. Ids are validated at the API boundary (1-128 bytes
  of `[A-Za-z0-9_-]`) and bad inputs return the new
  `Error::InvalidId { id, reason }` variant. Callers should prefer
  ULID-shaped ids when FIFO-within-priority claim order matters:
  `pending`/`scheduled` keys end with the id, so claim order follows
  id sort.
- `Queue::clock()` accessor returns the `Arc<dyn Clock>` the queue
  was opened with (or the default `SystemClock`). Lets downstream
  crates share the queue's time source for their own timestamp work
  so virtualising time with `MockClock` advances the whole stack
  in lockstep.
- `OpenOptions::flush_interval: Option<Duration>` exposes SlateDB's
  WAL flush interval. `None` keeps SlateDB's own default (100ms).
  Every taquba state transition (`enqueue`, `claim`, `ack`, `nack`,
  `dead_letter`) blocks on `txn.commit()` which waits for the next
  flush tick, so this value is the lower bound on per-operation
  latency.

### Changed

- **Breaking on-disk layout:** the `done:` keyspace is reordered from
  `done:{queue}:{id}` to `done:{completed_at:020}:{queue}:{id}`,
  mirroring the existing time-first layout of `claimed:` and
  `scheduled:`. The retention sweep can now early-exit on the first
  unexpired record instead of walking the full prefix. Public API is
  unchanged; in-flight runs from prior versions must be drained
  before upgrading because the old keys will not be observed by the
  reaper.
- `Queue::claim` (and therefore `claim_next` / `claim_with_wait`)
  serialises same-queue claim attempts through an in-process
  `tokio::sync::Mutex`. Same-queue attempts no longer rely on
  SlateDB's transaction-conflict retry to resolve which worker
  takes the head of `pending:`. The lock is per-queue, so different
  queues' claims still run in parallel. Per-claim wall-clock latency
  under high single-queue concurrency drops from seconds to roughly
  one commit interval. Public API unchanged.
- `Queue::claim` now maintains an in-memory per-queue cursor that
  records the most recently claimed `pending:` key, and starts the
  next claim's scan from immediately after it. This skips the
  tombstone band left by previously claimed (and deleted) `pending:`
  entries that the SlateDB iterator would otherwise walk. The
  cursor is invalidated whenever a `pending:` key is written at or
  before it (nack-requeue, dead-job requeue, reaper-requeue,
  scheduler promotion, and any enqueue at a lower-numbered
  priority); when this happens the next claim falls back to a full
  prefix scan. The cursor is not persisted: on process restart the
  first claim falls back to the prefix scan and re-warms naturally.
  Public API unchanged.
- Bumped minimum `slatedb` version from 0.13 to 0.13.1.

### Fixed

- `enqueue_with`'s non-dedup path (`write_new`) now retries on
  transaction conflict, matching the dedup path (`write_unique`),
  `enqueue_with_kv`, `ack`, `dead_letter`, and every other write path
  in the crate. Previously a conflict during a non-dedup enqueue would
  surface as `Error::Storage` to the caller; under normal contention
  this would have manifested as spurious enqueue failures that a retry
  could resolve.

## [0.6.0] - 2026-05-20

### Added

- `Error::is_permanent()`: classifies each variant as transient or
  permanent so downstream crates can decide whether to retry or
  fast-fail. `Serialization`, `Deserialization`, `JobNotFound`,
  `InvalidState`, and `KvValueTooLarge` are permanent; `Storage(_)` is
  conservatively treated as transient.
- New `Clock` trait + `SystemClock` (default) + `MockClock` types for
  virtualising taquba's time source. Every state-transition timestamp
  (`enqueued_at`, `completed_at`, `failed_at`, `lease_expires_at`) and
  every time-based comparison (retention cutoffs, scheduled-job
  promotion, lease-expiry detection) reads through
  `OpenOptions::clock`. Production callers leave the default; tests can
  pass a `MockClock` and call `MockClock::advance(Duration)` to move
  time deterministically without `std::thread::sleep`.
- Per-queue retention via new `QueueConfig::keep_done_jobs` and
  `QueueConfig::dead_retention` fields. Different queues sharing one
  `Queue` instance can now pick different retention windows (e.g.
  short for ephemeral deliveries, longer for workflow runs).
  `Queue::ack` and the background reaper consult the per-queue value
  via the new `Queue::queue_keep_done_jobs` /
  `Queue::queue_dead_retention` resolvers.

### Changed

- Updated `slatedb` dependency from 0.12 to 0.13. `taquba`'s public API is
  unchanged.
- **Breaking:** `OpenOptions` gained a `clock: Arc<dyn Clock>` field.
  Code using `..OpenOptions::default()` is unaffected; explicit struct
  literals must set it (`clock: Arc::new(SystemClock)` reproduces the
  prior behaviour).
- **Breaking:** `keep_done_jobs` and `dead_retention` have moved from
  `OpenOptions` to `QueueConfig`. Migration: set them on
  `OpenOptions::default_queue_config` for an instance-wide default, or
  per queue in `OpenOptions::queue_configs`. The previous defaults
  (`None` for `keep_done_jobs`, `Some(7 days)` for `dead_retention`)
  now live on `QueueConfig::default()` and apply unchanged when
  unspecified.
### Removed

- **Breaking:** `Queue::sweep_done_now(retention)` and
  `Queue::sweep_dead_now(retention)` removed.

### Fixed

- `Queue::ack` and `Queue::dead_letter` now retry on transaction conflict,
  matching every other write path in the crate. Previously, a conflict
  during ack or dead-letter would surface the error to the caller and
  leave the job in `Claimed` until the lease expired and the reaper
  requeued or dead-lettered it, adding up to
  `lease_duration + reaper_interval` of wall-clock latency to the job's
  terminal state.

## [0.5.0] - 2026-05-15

### Added

- `Queue::enqueue_with_kv(queue, payload, opts, kv_writes)` enqueues a
  job *and* applies a set of writes to a caller-owned KV namespace in
  a single SlateDB transaction. Returns the new
  `EnqueueResult::{New, AlreadyEnqueued}` enum: on a `dedup_key` hit,
  the existing job's id is returned and **no KV writes are applied**.
  Enables downstream crates to keep durable coordination state
  (status markers, dedup records, pointers to externally-stored blobs)
  consistent with the queue across crashes.
- `Queue::kv_get(key)` and `Queue::kv_delete(key)` for reading and
  cleanup of entries in the user KV namespace. There is no standalone
  `kv_put` by design: the namespace mutates only as a side effect of
  queue operations.
- `MAX_KV_VALUE_SIZE` (256 KiB) constant, enforced at the API
  boundary. Values exceeding the cap return the new
  `Error::KvValueTooLarge { size, max }` variant.
- Reserved `usr:` key prefix for the user KV namespace. Caller keys
  are internally scoped under this prefix so they cannot collide
  with Taquba's internal layout (`pending:`, `claimed:`, `dead:`,
  `done:`, `scheduled:`, `jobindex:`, `dedup:`, `stats:`).

## [0.4.0] - 2026-05-14

### Added

- Cooperative cancellation of `Claimed` jobs. `Queue::cancel` now
  handles every lifecycle state and returns a `CancelOutcome` enum
  (`Removed` | `Requested` | `NotFound`). For `Claimed` jobs it
  persists a new `cancel_requested` flag and fires the in-process
  `CancellationToken` exposed on the new `JobRecord::cancel_token`
  field. Workers receive the token on every `claim*` path and can
  `select!` on it to short-circuit. The persisted flag ensures that if
  the lease expires and the reaper requeues the job, the next claim's
  token starts pre-cancelled. `requeue_dead_job` clears the flag:
  reviving a dead job is an operator decision to give it a fresh start.
- `Queue::wait_for_completion(id, timeout) -> WaitOutcome`. Notify-based:
  every terminal transition in the queue (`ack`, `nack`-to-dead,
  `dead_letter`, `cancel`-Removed, reaper dead-letter) fires a shared
  `Notify` that the call listens on, so there is no per-job polling.
  Returns one of:
  - `WaitOutcome::Completed(Some(Box<JobRecord>))` when taquba kept a
    terminal record (`Dead` always; `Done` only when `keep_done_jobs`
    is set).
  - `WaitOutcome::Completed(None)` when the job terminated but no
    record was retained (default `ack`, or a `cancel` of a
    Pending/Scheduled job).
  - `WaitOutcome::TimedOut` if `timeout` elapsed first.
  - `WaitOutcome::NotFound` if the job ID was not present at call
    time. With the default config, `Completed(None)` is ambiguous
    between "success" and "cancelled before claim"; see the
    `WaitOutcome` docs for the full retention matrix.

### Changed

- **Breaking:** `Queue::cancel` now returns `Result<CancelOutcome>`
  instead of `Result<bool>`. Migration: existing call sites that
  matched on `true` for "removed from queue" should match on
  `CancelOutcome::Removed`; sites that distinguish "Claimed (worker
  has it)" from "Pending/Scheduled" should match on
  `CancelOutcome::Requested` vs `Removed`. `CancelOutcome::acted()`
  is a `bool` helper covering the previous "any cancellation happened"
  semantics.
- `JobRecord` gained two fields:
  - `cancel_requested: bool` (persisted; defaults to `false` on
    records written by earlier versions, so the on-disk layout is
    backward-compatible).
  - `cancel_token: Option<CancellationToken>` (skipped from serde;
    populated by `claim*`, `None` everywhere else).

  Code that constructs `JobRecord` directly via a struct literal now
  has to set both fields.

## [0.3.0] - 2026-05-06

### Added

- `PermanentFailure` marker error type. Returning it from `Worker::process`
  routes the job to a new `Queue::dead_letter` exit instead of `nack`,
  skipping retry/backoff for failures known to be permanent (e.g. an HTTP
  410 Gone, a malformed input that won't change). `run_worker` and
  `run_worker_concurrent` downcast the worker error and route accordingly.
- `Queue::dead_letter` for moving a claimed job to the dead-letter set
  unconditionally, without bumping `attempts`.

## [0.2.0] - 2026-05-05

### Added

- `headers: HashMap<String, String>` on `JobRecord` and `EnqueueOptions`
  for application-defined per-job metadata (target URLs, signing key ids,
  schedule names, etc.). Serialized only when non-empty.

### Changed

- `Option` fields on `JobRecord` (`claimed_at`, `lease_expires_at`,
  `run_at`, `last_error`, `dedup_key`, `completed_at`, `failed_at`) skip
  serialization when `None`, reducing on-disk size for typical jobs.
  Backwards-compatible with records written by 0.1.0.

## [0.1.0] - 2026-05-01

Initial release.

<!-- vale on -->
