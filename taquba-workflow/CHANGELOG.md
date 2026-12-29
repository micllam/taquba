# Changelog

All notable changes to the `taquba-workflow` crate will be documented in this
file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- A submission whose call is dropped at a timeout can still start its run,
  because `taquba` commits a write that its task has taken. A caller that
  retries `WorkflowRuntime::submit` must pass the same `RunSpec::run_id`, and a
  job that a caller submits again must return a `Job::idempotency_key`.
- `RunSpec::run_id` is a `RunId` that every spec requires, and `RunSpec::new`
  builds a spec from a run id and an input, so a retry cannot start a second
  run. After the upgrade, a caller must pass a run id, which
  `taquba::Queue::next_job_id` can generate, and must end a struct literal with
  `..RunSpec::new(run_id, input)`.
- A `CancelCommand` cancels the run that is active when the command applies, so
  a `SubmitCommand` enqueued before it and applied after it starts its run. In
  0.16.0 the cancel claimed each waiting submission of the run, after a scan of
  the control queue and of every scheduled job. A sender must cancel the command
  job of a waiting submission with a `CancelEntry`.
- The memo entries and the result of a run are stored under its submission, so a
  run id submitted again starts with empty memos. The KV record of a group
  contains the count and a digest of its member set, which replace the manifest
  object of the group. In 0.16.0 the memo entries and the result were stored
  under the run id alone, and the manifest of a group under the group id. An
  upgrade needs a new store, as the new layout of `taquba` does.
- A runtime stores its runs and its groups in the KV namespace under its queue
  name, so two runtimes on one `Queue` keep apart the runs and the groups of one
  id. In 0.16.0 a run id or a group id named one run or one group for every
  runtime on the queue. A caller must pass a `taquba::QueueName` to the
  `queue_name` of `WorkflowRuntimeBuilder` and `JobRunnerBuilder`, and the
  runtime's queue name to `WorkflowView::new`. `StepOutcome::continue_on_group`,
  `Trigger::OnGroup` and `RunState::WaitingForGroup` take the `GroupRef` that
  `RunGroup::reference` and `JobGroup::reference` return. An upgrade needs a new
  store.
- `Error::KvCompareInEffects` is renamed `Error::CompareInEffects`, which
  `RunSpec::effects` also returns for a `taquba::CountCompare`. A match on the
  variant must now use the new name.
- An owned run ends as cancelled at the claim of its next step after the
  termination of its owner, without a call of the runner, so a running step
  finishes its attempt. An `Owner` stays valid for the life of its run, so a
  submission with it succeeds after its step. In 0.16.0 the termination
  cancelled every owned run at once, which fired the token of a running step,
  and a submission after the step failed with `Error::OwnerStepEnded`. Owned
  work that must stop sooner must be cancelled with `WorkflowRuntime::cancel` or
  `RunGroup::cancel`.
- `JobGroup::join` returns the results in key order, so the positional keys
  `item-{i}` come in lexicographic order, with `item-10` before `item-2`. In
  0.16.0 it returned them in the order of the submission. A caller that needs
  another order must sort the results.
- `Error::MemberNotFound` replaces `Error::MemberNotSubmitted`, and its key is
  an `Option`. `RunGroup::result` returns it for a key outside the member set
  and for a member not submitted, and `RunGroup::results` returns it without a
  key, before its stream, for a group with a member not submitted. A match on
  `Error::MemberNotSubmitted` must match `Error::MemberNotFound` instead.
- The window of `WorkflowRuntimeBuilder::group_retention` and
  `JobRunnerBuilder::group_retention` starts at the first submission of a group,
  and the sweep removes the group once no member is active. In 0.16.0 the window
  started at a read of the results and never started for a group without a
  reader. A caller should set a window above the life of the group's runs.
- `SubmitOutcome` is an enum of `New` and `Existing`, without `Serialize` and
  `Deserialize`. In 0.16.0 it was a struct of `run_id`, `newly_submitted` and
  `job_id`. A caller must keep the run id of its `RunSpec`, compare the outcome
  with `SubmitOutcome::New` and read the job of the current step from
  `WorkflowRuntime::status`.
- `jobs::JobHandle::outcome` returns the `SubmitOutcome` of the submission and
  replaces `JobHandle::newly_submitted`. A caller must compare the outcome with
  `SubmitOutcome::New`.

### Removed

- `MemoStore::new_memo` and `MemoStore::new_run_memo`. A test must take its
  memos from `Delivery::detached`, and clone the delivery to share them between
  two attempts.
- `RunGroup::resume`, `JobGroup::resume` and `JobGroup::resume_with`, which ran
  the members of the stored manifest that did not succeed. A caller must submit
  the group again with its members.
- `Error::OwnerStepEnded`, which a submission with the `Owner` of an ended step
  returned. A match on `Error` must drop the variant.
- `WorkflowRuntimeBuilder::step_output_replay`, which stored each outcome of a
  runner and replayed it after a crash before the settlement. A step whose work
  must not run twice must record that work in its memo.
- `KvReadHandle` and `Delivery::kv`, the reads of committed KV state in a step.
  A step must read through a `taquba::QueueView` of its runner, and the run KV
  through `WorkflowView::run_kv`.
- `WorkflowRuntime::wait_timeout` and `jobs::JobHandle::join_timeout`, the
  bounded forms of `wait` and `join`. A caller must wrap `wait` or `join` in
  `tokio::time::timeout`, which returns `Err(Elapsed)` where they returned
  `Ok(None)`.
- The `webhooks` feature and `WebhookTerminalHook`, which enqueued a delivery of
  `taquba-webhooks` at the termination of a run. An application that sends a
  callback must implement `TerminalHook` and enqueue a job for its own worker.
- `TerminalHook::check_runtime`, so `WorkflowRuntimeBuilder::build` no longer
  checks a hook, and an enqueue of a hook to the runtime's queue fails at each
  termination with `Error::ReservedQueue`. A hook whose target depends on the
  runtime's queue must take the queue name in its constructor and check it
  there.

### Fixed

- `StepOutcome::continue_after`, `StepOutcome::continue_on_signal` and
  `StepOutcome::continue_on_group` with a duration of `Duration::MAX` keep the
  next step scheduled indefinitely. In 0.16.0 the worker panicked on the
  overflow of the time.
- `RunGroup::submit` and `JobGroup::submit` accept a later submission with the
  members of the group in another order. In 0.16.0 the submission failed with
  `Error::GroupMismatch`.
- `WorkflowRuntime::run` dead-letters a step job or a command job whose payload
  object is missing, and nacks one whose read of the payload store fails. The
  dead letter of a step fails its run. In 0.16.0 `run` ended with the error of
  the read.
- `WorkflowView::command` returns the state of a command job whose payload
  object is missing. In 0.16.0 it failed with `Error::Queue` of
  `taquba::Error::PayloadMissing`.
- The memo sweep keeps the state of a run whose id a submission reuses while it
  removes the earlier run of the id. In 0.16.0 it deleted the objects, the run
  record and the run KV entries of the later run.
- `RunGroup::forget` removes a group without an active member in one transaction
  and then deletes its state. A later call or the collection pass of
  `WorkflowRuntime::run` completes the deletion after an interruption. A member
  that is active at the removal makes the forget fail with `Error::GroupActive`,
  and a submission after it starts a new incarnation of the group, whose members
  run under new run ids. Of two concurrent first submissions with other members,
  one fails with `Error::GroupMismatch`. In 0.16.0 a forget could delete the
  manifest of a group submitted during it, fail after a partial removal or leave
  objects after an interruption, and both first submissions succeeded.
- A run terminates once, also when two calls of `run` on one runtime reconcile
  its dead step together or a worker settles the step after a
  `Queue::requeue_dead_job`. In 0.16.0 both terminated it, which applied the
  effects of the terminal hook twice and took the count of its group below zero.
- Two submissions of one run id start one run, also when the second read the run
  as absent before the claim of the first step. In 0.16.0 the second enqueued
  another first step, and the run ran twice.
- The reconciliation of `WorkflowRuntime::run` terminates a run whose step was
  dead-lettered outside the worker also when a requeue of another dead job in
  the same poll interval leaves `QueueStats::dead` unchanged. In 0.16.0 the run
  stayed active until the next change of the dead count.
- A step job that the current step of its run does not name, such as a requeued
  step of an ended submission, does not run. In 0.16.0 it ran with the state of
  the current submission of the run id.
- The memo sweep deletes the run KV entries of a run in transactions of at most
  256 keys. In 0.16.0 it deleted them in one transaction, whose size grew with
  the entries that the run wrote.
- The memo sweep leaves the members of a group, which the removal of the group
  removes, so `RunGroup::results` and `JobGroup::join` read every member until
  then. In 0.16.0 the sweep deleted the result of a member after the memo
  retention, and a read of it failed with `Error::RunNotFound`.
- `RunGroup::results`, `RunGroup::result` and `JobGroup::join` wait for the new
  run of a member that a submission runs again during the wait. In 0.16.0 the
  read failed with `Error::InconsistentRunState` once the earlier run ended.
- A submission of a run id whose run terminates during the submission returns
  `SubmitOutcome::Existing`. In 0.16.0 it failed with
  `Error::InconsistentRunState`, a permanent error.

## [0.16.0] - 2026-11-06

### Added

- `StepOutcome::continue_on_group` and `Trigger::OnGroup`: a step waits for a
  group, and the termination of its last active member makes the next step
  claimable without a worker during the wait, which `RunState::WaitingForGroup`
  reports. A match on `Trigger` or `RunState` needs the new variant, and a wait
  for a group with a member submitted by 0.15.0 or an earlier version lasts
  until its timeout.
- `RESERVED_COUNT_PREFIX`: `RunSpec::effects` rejects a count change whose name
  starts with the prefix, with `Error::ReservedCountName`, so that only the
  runtime changes the counts of its groups. A match on `Error` needs the new
  variant.
- `RunGroup::result` and `JobGroup::result` read the result of one member by
  key, with the member record and the result object of that member alone, and
  return `Error::MemberNotFound` for a key outside the group. A match on `Error`
  needs the new variant.
- `RunSpec::effects` rejects a `taquba::KvCompare` with
  `Error::KvCompareInEffects`, because a failed compare would run a step again.
  A match on `Error` needs the new variant.
- `RunOptions::owner`, set to `Delivery::owner` during the step, makes a run, a
  group or a job the owned work of the step's run, and the termination of the
  owner cancels it with `CancelOrigin::Owner`. A struct literal of `RunOptions`
  or `Delivery` needs the new field, and a match on `CancelOrigin` or `Error`
  needs the new variants.

### Changed

- The setters of `WorkflowRuntimeBuilder`, `JobRunnerBuilder` and
  `WebhookTerminalHook` are `#[must_use]`, as the setters of `taquba` are, so
  the compiler generates a warning for a dropped result.
- `RunGroup::submit`, `RunGroup::resume` and `RunGroup::cancel` keep up to 100
  member runs in flight, which shortens the submit of a large group. In 0.15.0,
  they kept up to 32 in flight.
- `TerminalHook` stages effects into the terminating settlement only, with
  `stage_effects` as its required method, and a run terminates without a
  notification job. After the upgrade, an implementation must drop
  `on_termination` and `observes`, and a reaction after the termination should
  stage an enqueue to a queue of the application or await
  `WorkflowRuntime::wait`.
- `WorkflowRuntime::builder` takes the queue, the object store and the runner,
  and `WorkflowRuntimeBuilder::terminal_hook` sets the hook, so the runtime
  types lose their hook parameter. After the upgrade, a caller must move the
  hook to `terminal_hook`, drop `NoopTerminalHook` and write
  `WorkflowRuntime<R>`.
- `RunOutcome` is renamed `TerminatedRun` and contains the `RunTermination`, the
  result and the headers, so the hook and `WorkflowRuntime::wait` report the
  time of the termination. After the upgrade, a caller must read `status`,
  `error`, `cancelled_by` and `final_step` through `termination` and replace
  `RunEnd` and `WorkflowView::run_end` with `TerminatedRun` and
  `WorkflowView::terminated_run`.
- `MemberResult` contains the key and the `TerminatedRun` of a member. After the
  upgrade, a caller must read the run id and the termination through `outcome`.
- `JobHandle::fetch_result` returns the `JobError` of a job that terminated
  without a worker, where 0.15.0 returned `None`. After the upgrade, a caller
  that read `None` as a cancellation must match the `JobError`.
- The runtime writes the result of a succeeded run as an object under `results/`
  of the memo prefix, and the terminal record refers to it, so the result
  commits with the termination. Before the upgrade, a store written with 0.15.0
  must be drained: its runs must terminate, its notification jobs must complete
  and memo retention must remove their terminal records.
- `GroupMember::max_attempts` sets the attempt limit of a member, and `JobGroup`
  fills it from `Job::max_attempts`, so a member takes the limit of its job as
  `JobRunner::submit` does. After the upgrade, a construction of `GroupMember`
  must set the field.
- Raised the minimum `taquba` requirement to 0.17 and, for the `webhooks`
  feature, the `taquba-webhooks` requirement to 0.13.

### Removed

- `HEADER_TERMINAL`, the header of the notification job. After the upgrade, a
  caller that filters the jobs of the runtime's queue by the header must drop
  the filter.

## [0.15.0] - 2026-10-29

### Added

- `WorkflowView::run_end`: the `RunEnd` of a terminated run, which
  `WorkflowRuntime::wait` reports, so a process without a runtime reads it
  through a `taquba::QueueReader`. It returns `None` for an active run.
- `WorkflowRuntimeBuilder::control_queue`: a queue on which the runtime's worker
  applies each job as a `Command`, a `SubmitCommand` or a `CancelCommand`, so
  another process submits and cancels runs through a `taquba::InboxSender`. The
  control queue must keep done and dead jobs for the record retention of the
  inbox, and the build fails with `Error::InvalidControlQueue` and the
  `ControlQueueError` of a queue that breaks a requirement.
- `WorkflowView::command` reads the `CommandState` of a command from the record
  of its inbox entry and from its job. `SubmitOutcome` implements `Serialize`,
  `Deserialize` and `PartialEq`.
- `EffectsHandle::enqueue` and `Delivery::next_job_id`: a step stages an enqueue
  that commits with its settlement, and `next_job_id` is the job id of the next
  step, the same on every attempt of the step.
- `CancelOrigin`: the origin of a cancellation, the runner or a request, on
  `RunOutcome::cancelled_by` and `RunTermination::cancelled_by`.
  `WebhookTerminalHook` sends it in the `Workflow-Run-Cancelled-By` header.
- `WorkflowView::runs`: the runs in run-id order as a stream of `ListedRun`,
  with the status, the submission time and the headers of each run, and
  `RunFilter` selects the active runs, the terminated runs or both. A run lists
  once, in the state of its read. `WorkflowView::run` reads the `ListedRun` of
  one run id. The terminal record of a run contains its submission time and
  headers and replaces the run record at its key, so a store written with 0.14.0
  needs a drain: let the runs terminate and memo retention remove their terminal
  records before the upgrade.
- The run KV space: `EffectsHandle::put_run_kv` and
  `EffectsHandle::delete_run_kv` stage an entry of the delivery's run,
  `KvReadHandle::get_run_kv` reads it during a step, and `WorkflowView::run_kv`
  and `WorkflowView::run_kv_entries` read the entries of a run from another
  process. The memo sweep and the group sweep delete the entries of a run with
  the run.
- `DEFAULT_QUEUE_NAME`: the queue name of a runtime built without
  `WorkflowRuntimeBuilder::queue_name`, so another process sends a
  `taquba::SignalEntry` to the queue of such a runtime.

### Changed

- `WorkflowRuntime::submit` of a terminated run id reports the terminated run
  with `newly_submitted = false`, or fails with `InputMismatch` for another
  input, until memo retention removes the terminal record of the run. To run an
  input again, submit it under a new run id.
- A waiting step waits for a signal to its job id in the queue, through
  `taquba::EnqueueOptions::signal_wait`, and the queue rejects a signal sent
  before the wait commits or after it ends, so the step jobs of a store written
  with 0.14.0 need a drain. Drop the key of `continue_on_signal` and of
  `Trigger::OnSignal` and the `correlation_key` of `RunState::Waiting`, read the
  id of a waiting step from `RunStatus::step`, and stage the request that leads
  to a signal with `EffectsHandle::enqueue`, with the id of
  `Delivery::next_job_id` in it.
- `WorkflowRuntime::cancel` takes the reason of the request and returns a
  `CancelRunOutcome`, which states whether the call removed the queued step or
  the request reached a running step, and `RunGroup::cancel` takes the reason
  for its members. Pass `None` for a request without a reason, and test for
  `CancelRunOutcome::NotActive` where the code tested for `false`.
- `RunOutcome::error` and `RunTermination::error` contain the reason of a
  request that cancelled the run, and `RunState::Cancelling` contains the reason
  and the time of the request. The run record, the terminal record, the member
  record, the run result record and the notification payload store the request
  and the origin, so a record written by 0.14.0 fails to decode. Read
  `cancelled_by` in place of a test of `error` for `None`, and match
  `RunState::Cancelling { .. }`.
- Raised the minimum `taquba` requirement to 0.16 and, for the `webhooks`
  feature, the `taquba-webhooks` requirement to 0.12.

### Removed

- `WorkflowView::outcome` and `WorkflowRuntime::outcome`, whose `None` did not
  distinguish an active run from a run terminated without a recorded outcome.
  Read `RunEnd::outcome` from `WorkflowView::run_end` in their place.
- `WorkflowRuntime::signal`, `WorkflowRuntime::clear_signal`, `SignalOutcome`,
  `HEADER_SIGNAL_WAIT` and `HEADER_SIGNAL_DELIVERED`, with the signal entries of
  the `workflow/` KV prefix. Use `taquba::Queue::signal` to the job id of the
  waiting step and `taquba::SignalOutcome`.

### Fixed

- `RunGroup::submit` and `RunGroup::resume` rerun failed or cancelled members
  under a new run id, with step outputs and memo entries apart from those of the
  earlier run. A caller that keeps a member's run id reads the id of a later run
  from `MemberResult::run_id`.
- The memo sweep keeps the state of a member run submitted again after
  `RunGroup::forget`. 0.14 removed the memo entries of the later run a window
  after the marker of the earlier one, so its steps ran their work again.
- A run id that the runtime generates comes from `Queue::next_job_id`, so runs
  submitted within one millisecond list in submission order. The time of a
  generated run id is the time of the queue's clock, as `submitted_at_ms` is.

## [0.14.0] - 2026-10-14

### Added

- `WorkflowView::group_status`: the member counts of a run group, so a process
  without a runtime reads them through a `taquba::QueueReader`. It returns
  `None` for an unknown group, where `RunGroup::status` fails with
  `GroupNotFound`.
- `TerminalHook::stage_effects`: effects that commit in the settlement that
  terminates a run, on every termination path, so a hook that only writes
  records does not need a notification job. Return `false` from `observes` in
  such a hook.

### Changed

- `RunGroup::forget` and `JobGroup::forget` fail with the new
  `Error::GroupActive` for a group with an active member (whose state stays) and
  for a group whose member is submitted before the removal commits. 0.13 removed
  the member records, so the results of a later submission failed with
  `MemberNotSubmitted`. Call `RunGroup::cancel` and read `RunGroup::results` to
  the end before `forget`.
- `RunSpec::effects` and `TerminalEffects::enqueue` reject an enqueue with a
  header of the reserved `workflow.*` prefix, so a caller cannot enqueue a job
  that a runtime reads as a step or a notification. Use another header prefix.
- `RunSpec::effects` and `TerminalEffects::enqueue` reject an enqueue to the
  queue of the runtime with the new `Error::ReservedQueue`. 0.13 committed the
  job, and the worker dead-lettered it for the missing `workflow.run_id` header.
  Submit a run, or enqueue to another queue.
- `Error::ReservedHeaderInSubmit` becomes `Error::ReservedHeader`, because it is
  also returned for the header of an enqueue. Rename the variant in a match.
- `WorkflowRuntimeBuilder::build` returns `Result` and fails with the error of
  the new `TerminalHook::check_runtime`, which checks a hook's configuration
  against the runtime's queue. `WebhookTerminalHook` fails with
  `Error::ReservedQueue` when its target queue is the runtime's queue, where
  0.13 dead-lettered the notification of each run. Add `?` to each call of
  `build`.
- `WebhookTerminalHook` stages its delivery in the settlement that terminates
  the run and does not enqueue a notification job, so a host that stops its
  worker on `wait` does not leave a delivery pending.
- `StepRef`: a step of a run with its queue job. `RunStatus::step` replaces
  `current_step`, and `RunTermination::final_step` and `RunOutcome::final_step`
  are a `StepRef`, so a reader passes the job of the current or final step, the
  dead job of a dead-lettered run included, to `taquba::QueueView::job_record`
  without a scan of the queue. Read `step.number` and `final_step.number` for
  the step numbers. The terminal record, the member record, the run result
  record and the notification payload store the job id, and a record written by
  0.13 fails to decode: drain the queue and let memo and group retention remove
  the records of 0.13 before the upgrade.
- `RunState::Scheduled`, `RunState::Waiting` and `RunState::DeadLettered`:
  `status` reports a delayed step, a step that waits for a signal and a step
  that the queue dead-lettered outside the worker, which 0.13 reported as
  `Pending`. A dead-lettered step takes precedence over a cancellation request:
  `cancel` returns `false` for the run, and the reconciliation of the worker
  terminates it as `Failed`. Add the three variants to a match on `RunState`.
- Raised the minimum `taquba` requirement to 0.15 and, for the `webhooks`
  feature, the `taquba-webhooks` requirement to 0.11.

### Fixed

- The group retention sweep retains a group that is submitted again after its
  terminal marker. 0.13 removed the group a window after the first marker, while
  the members of the later submission were active.

<!-- vale off -->

## [0.13.0] - 2026-09-25

### Added

- `WorkflowView`: the status and the outcome of a run, read through a
  `taquba::QueueView` and a `MemoStore`, so a process without a runtime reads
  them through a `taquba::QueueReader`. `WorkflowRuntime::view` returns the
  runtime's view, and `WorkflowRuntime::status` and `WorkflowRuntime::outcome`
  read through it.

### Changed

- The terminal markers of runs and groups are entries of a
  `taquba::ExpiryIndex`: the time is 8 bytes big-endian after the prefix and
  the run id follows without a separator, so a marker of 0.12 sorts after
  every new marker and is never swept. Delete the keys with the prefixes
  `workflow/terminals/0` and `workflow/group-terminals/0`, remove each run's
  memos with `MemoStore::clear_memos_for_run` and its outcome record at
  `workflow/outcomes/{run_id}` with `Queue::kv_delete`, and call
  `RunGroup::forget` for each group.
- A marker of a run or a group expires at exactly the retention window.
  0.12 expired it one millisecond later.
- The retention sweeps run at the runtime's poll interval, and a pass reads
  the markers only when one can be expired, so the state of a run or a group
  is removed within a poll interval of the end of its window. 0.12 swept once
  per retention window.
- `WorkflowRuntimeBuilder::memo_retention` and
  `WorkflowRuntimeBuilder::group_retention` accept a window shorter than one
  millisecond, so a zero window removes the state at the next pass. 0.12
  panicked on such a window.
- `RunSpec::kv_writes` becomes `RunSpec::effects`, a
  `taquba::SettlementEffects`, so a submission commits enqueues, KV deletes and
  expiry entries with the step-0 enqueue and drops them on a duplicate
  submission as it drops the KV writes. Build the field with
  `SettlementEffects::default().kv_writes(map)`.
- Raised the minimum `taquba` requirement to 0.14 and, for the
  `webhooks` feature, the `taquba-webhooks` requirement to 0.10.

## [0.12.0] - 2026-09-16

### Added

- `jobs::JobRunner` implements `Clone`, so a handler that submits jobs
  keeps a clone in its state.
- `Delivery`: the run identity, attempt count and handles a handler runs
  under. `Step` and `jobs::JobContext` dereference to it.
  `Delivery::detached()` builds one bound to no queue and
  `Step::detached(payload)` step 0 over it, for tests.
- `Delivery::is_last_attempt`: whether a transient `StepError` from this
  attempt dead-letters the step.
- `RunState::Terminated(RunTermination)`: the status, error, error kind,
  final step and time of termination of a terminated run, reported by
  `WorkflowRuntime::status` and `jobs::JobHandle::status` from a terminal
  record under `workflow/outcomes/{run_id}`. The record, which also holds
  the run's input hash, is written in every terminating settlement and
  removed by the memo sweep with the run's memo entries under
  `WorkflowRuntimeBuilder::memo_retention`. `RunState` no longer
  implements `Copy`.
- `StepError` implements `Clone`.
- `jobs::JobGroup`: many jobs of one type submitted as one durable set
  (`JobRunner::group`, `JobRunner::new_group`, `JobGroup::submit`,
  `submit_with` and `resume`), with their results yielded as they
  terminate by `JobGroup::results` or returned in submission order by
  `JobGroup::join`, plus `status` and `forget`;
  `JobRunnerBuilder::group_retention` removes a group's state a window
  after a consumer observed its last termination. Members are keyed by the job's
  idempotency key or `item-{i}`, and a member's job id is derived from
  the group id and its key. It fails with `Error::DuplicateMemberKey`,
  `GroupMismatch` or `GroupNotFound`.
- `HEADER_GROUP` and `HEADER_GROUP_KEY`: the reserved headers naming a
  grouped run's group and member key on its step jobs.
- `RunGroup`: many runs of one runtime submitted as one durable set
  (`WorkflowRuntime::group`, `WorkflowRuntime::new_group`,
  `RunGroup::submit` with `GroupMember` and `RunOptions`, `resume`,
  `results` yielding a `MemberResult` per member as it terminates,
  `status` as a `GroupStatus`, `cancel` and `forget`), the mechanism
  under `jobs::JobGroup`, which gains `cancel`;
  `WorkflowRuntimeBuilder::group_retention` removes a group's state a
  window after a `results` consumer observed its last termination.
- `RunOptions`: the settings of a run's steps (headers, priority,
  attempt limit and earliest run time), carried by `RunSpec::options`
  and taken by `RunGroup::submit`, `RunGroup::resume`,
  `jobs::JobRunner::submit_with`, `jobs::JobGroup::submit_with` and
  `jobs::JobGroup::resume_with`.
- `WorkflowRuntime::wait` and `wait_timeout`: wait until a run
  terminates, following its current step across steps, and report a
  `RunEnd` (its `RunTermination` from the terminal record and the
  committed `RunOutcome` of that termination, when the worker recorded
  one); `Error::RunNotFound` for a run the runtime has no record of.
  `jobs::JobHandle::join` and `join_timeout` are this wait.
- `Error::MemberNotSubmitted`: a group's results were read while a
  member of the manifest had no record; `resume` submits it.
- `WorkflowRuntime::outcome`: the committed `RunOutcome` of a terminated
  run, read from the run result record the worker writes to the run's
  memo under the reserved key `workflow.outcome` before every
  terminating settlement it performs; a cancellation of a pending step
  and a dead-letter outside the worker write none. The record holds the
  result or error, the submitter's headers, the final step, the input
  hash and the termination it belongs to; a record of an earlier
  termination of the same run id is not reported. The record is removed
  with the run's memo entries by the memo sweep.

### Removed

- **Breaking (source):** `jobs::SubmitOptions`; `jobs::JobRunner::submit_with`
  takes `RunOptions`, whose `max_attempts_per_step` is the former
  `max_attempts`.
- **Breaking (source):** `jobs::JobContext::submit`. A handler that
  submits further jobs holds a `JobRunner` in its registered state, as
  the fan-out example does.
- **Breaking (source):** the accessors `jobs::JobContext::{id, attempt,
  cancel_token, lease, memo, effects, kv_get}`. The context dereferences
  to `Delivery`, which holds them as fields: `ctx.run_id`,
  `ctx.attempts`, `ctx.memo`, `ctx.effects`, `ctx.kv.get(..)`.
- **Breaking (source):** the `bulk` module, with `Error::{Io, Json,
  DuplicateItemKey, BatchMismatch, BatchNotFound, BatchRunning,
  InvalidBatchId, FailureThresholdExceeded}` and the `serde_json`
  dependency. A batch is a `jobs::JobGroup`: a `Pipeline` becomes a
  `Job` whose handler state is read through `JobContext::state`,
  `Batch::run` is `JobGroup::submit` followed by `JobGroup::results` or
  `join`, `Batch::resume` is `JobGroup::resume`, `Batch::status` is
  `JobGroup::status`, `Batch::forget` is `JobGroup::forget` and
  `BulkBuilder::batch_retention` is `JobRunnerBuilder::group_retention`.
  The output sink, progress snapshot, fail threshold and cost rollup
  are folds the caller writes over the results, as
  `examples/group_document_pipeline.rs` does.

### Fixed

- `WorkflowRuntime::cancel`, `RunGroup::results` and
  `jobs::JobGroup::results` no longer spin on a step the queue
  dead-lettered outside the worker: `cancel` returns `false` for such a
  run and the waits poll for its reconciliation at the poll interval.
- Dead-step reconciliation identifies a step dead-lettered outside the
  worker by the run's current-step pointer naming the dead job, rather
  than by the run record's existence. A run id submitted again while
  the earlier run's dead job was retained was terminated at once with
  that job's error.

### Changed

- Raised the minimum `taquba` requirement to 0.13 and, for the
  `webhooks` feature, the `taquba-webhooks` requirement to 0.9.
- `Trigger`, `StepOutcome`, `StepErrorKind`, `Error`, `TerminalStatus` and
  `RunState` are exhaustive enums.
- A struct literal builds `SubmitOutcome` outside the crate, and a new field
  breaks a literal that lists every field.
- **Breaking (source):** `RunId`, a validated run id of 1 to
  `MAX_RUN_ID_LEN` bytes of `[A-Za-z0-9_-]`, is the type of every run id
  and group id on the crate's surface: the `run_id` and `group_id`
  fields, the id parameters of the run and group methods, the ids the
  accessors return and the ids the `Error` variants name.
  `RunSpec::run_id` is an `Option<RunId>`. Construct one with
  `RunId::new` or `str::parse`, which raise `Error::InvalidRunId`. The
  type dereferences to `str`. `WorkflowRuntime::group` and
  `jobs::JobRunner::group` no longer return a `Result`.
- **Breaking (storage):** the step payload and result in a step-output
  replay record, the result in a run result record and a
  terminal-notification payload, and the serialized job in a typed job's
  run payload are stored as MessagePack binary strings. Stored as
  integer arrays before, a byte at or above `0x80` took two bytes.
- **Breaking (storage):** `WorkflowRuntimeBuilder::memo_prefix` defaults
  to `"{queue_name}-memo"`, `"workflow-steps-memo"` for the default queue
  name, so runtimes with distinct queue names on one object store do not
  share memo entries by default. A store written with the old default
  needs `memo_prefix("workflow-memo")`.
- `jobs::JobRunnerBuilder::poll_interval` defaults to 250 ms, the
  runtime's default, in place of 100 ms.
- **Breaking (source):** `jobs::JobRunner::spawn` takes `&self` and no
  longer panics on a second call. Every call spawns one more worker over
  the same queue, as `WorkflowRuntime::spawn` does.
- **Breaking (source):** `WorkflowRuntimeBuilder::build` requires a
  `'static` terminal hook, as `spawn` and `run` already did.
- **Breaking (source):** `RunSpec::{headers, priority,
  max_attempts_per_step, run_at}` moved into `RunSpec::options`, a
  `RunOptions`.
- **Breaking (source):** `Error::JobNotFound` is `Error::RunNotFound`,
  reported by `WorkflowRuntime::wait` and `jobs::JobHandle::join` for a
  run the runtime has no record of.
- **Breaking (source and storage):** run status and cancellation are
  durable. `WorkflowRuntime::status` and `jobs::JobHandle::status`
  return `Result<Option<RunStatus>>`, read from the run record, the
  current-step pointer and the step's queue job, so they answer after
  a restart and from any runtime over the same queue; a pointer over a
  missing job is `Error::InconsistentRunState`.
  `WorkflowRuntime::cancel` records the request on the run record
  (a new `cancel_requested` field, which changes the record's layout),
  reaches a run after a restart, and a step claimed after the request
  is settled as cancelled without running. The in-process run registry
  is gone.
- `RunnerHandle` is `taquba::WorkerHandle<Result<()>>`.
- **Breaking (storage):** a typed job's outcome record is the runtime's
  run result record, written by the worker for every run under the same
  run-memo key with a different layout; `jobs::JobHandle::fetch_result`,
  `jobs::JobHandle::join` and `jobs::JobGroup::results` read it.
- **Breaking (behaviour):** a keyed `jobs::JobRunner::submit` after the
  job terminated answers from the terminal record, for every
  termination: a job cancelled while pending or dead-lettered outside
  its handler is no longer run again, and joins as its recorded
  termination until retention removes the record.
- **Breaking (source):** the delivery fields of `Step` (`run_id`, `headers`,
  `job_id`, `attempts`, `max_attempts`, `cancel_token`, `lease`, `memo`,
  `run_memo`, `effects`, `kv`) move to `Step::delivery`, reachable through the
  dereference. A struct literal nests these fields in a `Delivery`, or starts
  from `Step::detached` and assigns them.
- The terminal-notification job of a run terminated by a dead-lettered
  step (a permanent step error, a transient one on the last attempt, a
  second waiter on a correlation key, or a step the queue dead-lettered
  outside the worker) inherits the step's `max_attempts` as well as its
  priority. It inherited only the priority before, so a transiently
  failing hook retried under the queue default.

## [0.11.0] - 2026-09-02

### Added

- The `bulk` module: bulk multi-step processing, moved from the
  `taquba-bulk` crate and re-founded on durable batches. Relative to
  taquba-bulk 0.6:
  - The worker is spawned once by `Bulk::spawn`, which returns a
    `RunnerHandle`, and runs the items of every batch, so batches run
    concurrently on one runner. `Batch::run` waits for its items and
    stops waiting when dropped; `Batch::progress` replaces
    `Bulk::progress`; `Bulk::run_with_shutdown` and
    `Batch::run_with_shutdown` are removed; a batch already running in
    the process is rejected with `Error::BatchRunning`.
  - Every run is a batch: `Bulk::batch(id)`, `Bulk::new_batch`, or a
    generated id through `Bulk::run`. Items are identified by key
    (`BulkBuilder::key_fn` accepts any string) and their run ids are the
    SHA-256 digest of `{batch_id}/{key}`, so batches never share run
    state.
  - A run writes the batch's manifest (keys and serialized inputs) to
    `<memo_prefix>/batches/<batch_id>/manifest` before submitting,
    rejects a different item set for an existing batch and rejects
    duplicate keys; `Batch::resume` drives a batch from its manifest
    alone.
  - Each item writes an outcome record to its run memo. A second run of
    the same batch skips the items that succeeded and runs the failed
    ones again; every submitted item counts toward the expected total,
    including a run still queued from an earlier run of the batch.
  - The settlement that commits an item's terminal outcome writes the
    item's marker (status, error, cost) to
    `workflow/bulk/batches/<batch_id>/items/<key>`, and `Batch::status`
    reads the manifest and the markers into a `BatchStatus`.
  - An item runs as one queue job with no terminal notification job. A
    batch run observes each item's termination through the queue's
    completion notification and reads its outcome record, so an
    `OutputSink` receives each item once per run.
  - `Batch::forget` removes a batch's manifest, markers, memo entries and
    outcome records; `BulkBuilder::batch_retention` removes them a window
    after the batch's completion, through a terminal marker under
    `workflow/bulk/terminals/` and a sweep when the worker starts and on
    every retention interval after that.
  - `BulkCtx::effects` stages application KV effects applied with the
    item's successful completion; `BulkCtx::kv_get` reads a committed
    value; `BulkCtx::memoized` and `memoized_by_content` are replaced by
    `BulkCtx::memo`, the item's `Memo`, and the two cost-recording
    variants take an error type convertible from `taquba_workflow::Error`;
    `BulkBuilder::clock` overrides the queue's clock.
  - `OutputRecord::run_id` is `OutputRecord::key` (the JSONL field is
    `key`), `BulkReport::failed_run_ids` is `failed_keys`, `BulkReport`
    gains `batch_id`, and `BulkCtx` gains `batch_id` and `key`.
  - An item's batch id and key are carried in its run's input rather
    than in `bulk.*` headers, so `BulkBuilder::headers` reserves only the
    runtime's `workflow.` prefix.
  - The module has no error type of its own: its operations return
    `taquba_workflow::Error`, whose new variants are listed below.
  - `serde_json` is a dependency.
- The `jobs` module: typed single-function jobs, moved from the
  `taquba-jobs` crate and re-founded on the runtime.
  - A job is one run whose input carries the job's name and serialized
    fields, with a single step routed by that name to the handler
    registered on `JobRunnerBuilder::register`.
  - The outcome record is stored in the run's memo under the runner's
    memo prefix (default `"{queue_name}-memo"`) and removed by the
    runtime's memo retention through `JobRunnerBuilder::retention`.
  - Job ids are run ids: a ULID, or the SHA-256 digest of the
    idempotency key.
  - `JobContext` exposes `memo`, `effects` and `kv_get` beside state,
    lease, cancellation token and `submit`.
  - Relative to taquba-jobs 0.7: registration moved to the builder;
    `result_prefix` is `memo_prefix` and `result_retention` is
    `retention`; `JobHandle::status` returns the in-process `RunStatus`;
    `JobContext::job_id` is `JobContext::id`; `JobContext::queue` is
    removed; `Job::classify` returns the crate's `StepErrorKind`, which
    `JobError::kind` holds; `RunnerHandle` is the crate's, so its
    methods return the crate's `Result`.
  - The `jobs.type` header is gone with the payload-carried name, so
    `SubmitOptions::headers` reserves only the runtime's `workflow.`
    prefix.
  - The module has no error type of its own: its operations and
    `JoinError::Infra` carry `taquba_workflow::Error`, and
    `InputMismatch` names the job id.
- `Error` gains the variants of the `jobs` and `bulk` modules:
  `Deserialization`, `Io`, `Json`, `JobNotFound`, `DuplicateItemKey`,
  `BatchMismatch`, `BatchNotFound`, `BatchRunning`, `InvalidBatchId` and
  `FailureThresholdExceeded`, with `is_permanent` covering them;
  `InputMismatch` also reports a typed job re-submitted with a different
  payload after its outcome record was written.
- Dead-step reconciliation: `WorkflowRuntime::run` terminates every
  run whose step job the queue dead-lettered outside the worker (a
  lease expired past the attempt limit, or crash recovery at open) as
  `Failed` with the queue record's last error, deleting the run record
  and enqueueing the terminal notification in one transaction through
  `taquba::Queue::commit_effects`. A pass runs when the worker starts
  and whenever the queue's dead count changes.
- `WorkflowRuntime::spawn`: spawns the worker loop as a task and returns
  a `RunnerHandle` for shutting it down or waiting on it; the `jobs`
  and `bulk` workers are spawned through it and `jobs::RunnerHandle`
  is a re-export.
- `RunSpec::run_at`: the earliest time the first step may run. The
  step-0 job waits in the queue's scheduled state until the queue's
  clock passes it.
- `SubmitOutcome::job_id`: the id of the queue job currently
  representing the run, its first step for a new submission and the
  step the run has reached for a duplicate. The runtime writes a
  current-step pointer under `workflow/steps/{run_id}` with the step-0
  enqueue, rewrites it in the settlement that enqueues each next step
  and deletes it with the run's termination; `Error::InconsistentRunState`
  reports a run record without one.
- **Breaking (source):** `Step::max_attempts`, the attempt limit of the
  step. A `Step` built by struct literal in tests must set it.
- `Memo::content_key`, the key derivation used by `Memo::content_get`
  and `Memo::content_put`: `content:` followed by the hex SHA-256
  digest of the input encoded as MessagePack with named fields.
- `Memo::memoized` and `Memo::memoized_by_content`: return the value
  stored under a key, or run a computation, store its value under that
  key and return it. Values are encoded as MessagePack with named
  fields; an entry that fails to decode is treated as absent and
  overwritten by the recomputed value, and an error from the
  computation stores nothing.
- `Step` gains the `kv` field, a `KvReadHandle` reading committed
  values from Taquba's caller KV namespace during a step; `get` is the
  only operation. The read answers from committed state, so effects
  staged by the running step become readable once their settlement
  commits, and it is not transactional with that settlement.
  `KvReadHandle::detached` builds a handle for constructing a `Step` in
  tests, whose `get` returns `Ok(None)` for every key.
- `Step` gains the `run_memo` field, a run-scoped `Memo` shared by
  every step of the run, built by the new `MemoStore::new_run_memo`.
  Entries live under a `run` segment beside the numeric step segments
  (`<prefix>/memos/<run_id>/run/`), so `clear_memos_for_run` and the
  retention sweep remove them with the run's per-step entries.
- `MAX_RUN_ID_LEN` (128) and `Error::InvalidRunId`: a caller-supplied
  `RunSpec::run_id` must be 1 to 128 bytes of `[A-Za-z0-9_-]`, the same
  rule Taquba applies to a caller-supplied job id. The run id becomes an
  object-store path segment under the memo prefix and a key segment in
  the queue's key-value namespace, and an empty one resolved to the memo
  prefix itself, so the retention sweep removed every run's memo and
  step-output entries once that run's marker expired. Generated run ids
  are unaffected.

### Fixed

- An external cancellation is no longer lost when the run's in-process
  registry entry is rebuilt, which happens on every restart. The
  runtime read cancellation from its own registry entry and created its
  own token for `Step::cancel_token`, so a run cancelled before a
  restart resumed and completed normally, discarding the request the
  queue still held on the job record. The runtime now reads the
  claim's cancellation token, which `Queue::cancel` fires and a
  re-claim re-fires from the job's persisted `cancel_requested`, and
  the runner receives a child of that token so that a runner
  cancelling its own token is not treated as an external cancellation.

### Changed

- Raised the minimum `taquba` requirement to 0.12 and, for the
  `webhooks` feature, the `taquba-webhooks` requirement to 0.8.
- `Memo::step_number` returns `Option<u32>`: `Some` for a per-step
  memo, `None` for a run-scoped one.
- Built against the `taquba` option setters: `OpenOptions`,
  `QueueConfig`, `EnqueueOptions` and `SettlementEffects` are
  `#[non_exhaustive]` in `taquba` and are constructed through their
  setters here and in the documentation examples. Callers that build
  these types for a queue shared with this crate migrate the same way.
- Run termination is atomic. Every path that settles a run now commits
  the terminal marker, the durable run record's delete and the terminal
  notification's enqueue in the same transaction as the settlement,
  through the `SettlementEffects` that `taquba` applies with a
  dead-letter, an exhausted nack or a `cancel` that removes a pending
  job. Previously the three arms that do not acknowledge (a permanent
  step error, a transient error on the final attempt and a `cancel`
  that removed a pending step) applied them best-effort after the
  transition committed, so a crash in that window could lose a
  notification or leave a run record behind. Exactly-once enqueue of
  the notification now holds on every worker and cancel path; the
  reaper and open-time crash recovery settle inside the queue without a
  worker and apply no effects, and the dead-step reconciliation above
  terminates those runs afterwards.
- Terminal markers move from the object store to the queue's key-value
  namespace, under the reserved `workflow/terminals/` prefix, keyed by
  the terminating timestamp ahead of the run id. The retention sweep
  reads them with `Queue::kv_scan` and its expired set is the start of
  the range; a marker under the prefix that does not parse, or whose
  run id is not a valid run id, is deleted without clearing any
  entries. With retention enabled this removes an object-store round
  trip from every terminating settlement, and it makes markers readable
  through `QueueReader::kv_scan`, which requires no access to the memo
  store that previously held them. Markers written by 0.10 and earlier
  remain in the object store under `<memo prefix>/terminals/` and are
  not read: after upgrading, delete that prefix manually, and clear the
  memo and step-output entries of any run that terminated before the
  upgrade, since no marker remains to select them for sweeping.
- `MemoStore::clear_memos_for_run` fails with `Error::InvalidRunId` for
  an invalid run id. An empty run id resolved to the memo prefix itself
  and cleared every run's entries.

### Removed

- `MemoStore::write_terminal_marker`, `MemoStore::list_terminal_markers`,
  `MemoStore::list_expired_terminal_markers`,
  `MemoStore::delete_terminal_marker` and the `TerminalMarker` type.
  Terminal markers are no longer object-store entries. Custom retention
  policies read them with `Queue::kv_scan` over `workflow/terminals/`
  and still clear entries with `MemoStore::clear_memos_for_run`.

## [0.10.0] - 2026-08-17

### Added

- Application KV effects. `RunSpec` gains the `kv_writes` field: writes
  applied to the caller KV namespace in the same transaction as the
  step-0 enqueue, dropped on a duplicate submission. `Step` gains the
  `effects` field, an `EffectsHandle` that stages caller KV writes and
  deletes during a step; everything staged is applied in the settlement
  transaction that commits the outcome the runner returned (`Continue`,
  `Succeed`, `Fail` or `Cancel`). No effects are applied on `StepError`
  paths, and an external `WorkflowRuntime::cancel` that overrides the
  runner's outcome discards the staged effects. Keys must not start
  with the reserved `workflow/` prefix (the new `RESERVED_KV_PREFIX`
  constant); staging validates at the call site. New error variants
  `ReservedKvKey`, `ConflictingKvEffect` and `EffectsSealed`.

- Terminal notifications as queue jobs. The settlement that commits a
  run's terminal outcome atomically enqueues a notification job (new
  reserved header `workflow.terminal`, dedup key `run:{run_id}:terminal`,
  priority and `max_attempts` inherited from the terminal step) whose
  payload is the committed outcome, and the `TerminalHook` runs as that
  job's worker. The hook observes only outcomes that committed, delivery
  is at-least-once and a failing hook retries per the queue's backoff or
  dead-letters on a permanent error. The new `TerminalEffects` handle
  stages KV writes, deletes and follow-up enqueues that commit with the
  notification's acknowledgement, and the new defaulted
  `TerminalHook::observes` skips the notification per outcome.

### Changed

- Raised the minimum `taquba-webhooks` requirement to 0.7 (the
  `webhooks` feature).
- **Breaking:** `TerminalHook::on_termination` takes a `TerminalEffects`
  parameter and returns `Result<(), StepError>`; every implementation
  updates its signature. `NoopTerminalHook` now observes nothing, so
  runs terminate without enqueueing a notification.
- **Breaking:** `WebhookTerminalHook::new` no longer takes a `Queue`;
  the hook stages its delivery enqueue as a notification effect, so the
  webhook job is created exactly once with the acknowledgement, and
  runs without a callback header enqueue no notification.
- `WorkflowRuntime::cancel` of a pending step enqueues the notification
  job and returns without waiting for the hook to run. Runs terminated
  without an acknowledging settlement (pending-step cancel, a step that
  dead-letters) enqueue the notification best-effort after the terminal
  transition commits.
- **Breaking:** `Step` gains the public field `effects`. Code
  constructing a `Step` in tests adds
  `effects: taquba_workflow::EffectsHandle::detached()`. `RunSpec`
  gains the public field `kv_writes`; constructions using
  `..Default::default()` are unaffected.
- The stored step-output replay record now includes the effects staged
  during the recorded delivery, so a replayed outcome applies them.
  Records written by earlier versions deserialize with no effects.

## [0.9.0] - 2026-08-12

### Changed

- Raised the minimum `taquba` requirement to 0.11.
- **Breaking:** `Step` gains the public field `lease`, the delivery's
  `taquba::LeaseHandle`. A long-running runner calls `ensure_at_least`
  at progress points (or once, with a slow call's timeout, before
  issuing it) so the step is not re-queued while it still runs. Code
  constructing a `Step` in tests adds
  `lease: taquba::LeaseHandle::detached()`.

## [0.8.0] - 2026-08-07

### Added

- Durable signals: `Trigger::OnSignal { correlation_key, timeout }` (built
  by `StepOutcome::continue_on_signal`) defers the next step until
  `WorkflowRuntime::signal` delivers a payload for the correlation key, or
  until the timeout elapses. The next step reads the new `Step::signal`
  field: `Some(payload)` when a signal arrived, `None` on timeout. A signal
  with no registered waiter is buffered durably and consumed by the next
  waiter for its key; `WorkflowRuntime::clear_signal` discards a buffered
  signal. One buffered signal is held per key (a later signal replaces an
  unconsumed one) and one waiter is allowed per key (a second registration
  fails its run). New reserved headers `workflow.signal_wait` and
  `workflow.signal_delivered`; new `SignalOutcome` enum.

### Changed

- Raised the minimum `taquba` requirement to 0.10.
- **Breaking:** `StepOutcome::Continue` and `StepOutcome::ContinueAfter` are
  unified into `StepOutcome::Continue { payload, when }`, where `when` is the
  new `Trigger` enum (`Trigger::Immediate` or `Trigger::After(delay)`). The
  constructors `StepOutcome::continue_now(payload)` and
  `StepOutcome::continue_after(payload, delay)` build the two forms. This
  prepares for additional trigger kinds without further variant growth. The
  stored step-output replay record format changes accordingly.
- The `object_store` types in the public API are now `object_store` 0.14.
- A failure to serialize the durable run record during submit now surfaces
  as `Error::Serialization` instead of `Error::Queue`. Both classify as
  permanent; only the variant changed.

### Fixed

- Step enqueues take their job id from `Queue::next_job_id` rather than
  generating one independently, so steps enqueued in sequence inside one
  millisecond are claimed in that order instead of arbitrarily. Steps
  whose enqueues overlap are ordered by when each took its id, as for a
  direct enqueue. The id is still taken before the request is built and
  passed as `id_override`.

## [0.7.0] - 2026-06-23

### Changed

- Raised the minimum `taquba` requirement to 0.9.

## [0.6.0] - 2026-06-15

### Changed

- Terminal marker filenames lead with an inverted timestamp, and the
  memo-retention sweep lists only expired markers (via the
  object-store `list_with_offset` contract) instead of every retained
  marker on every tick, so a sweep's listing cost is proportional to
  the expired set. `MemoStore::list_expired_terminal_markers` is the
  new sweeper building block; `list_terminal_markers` remains for
  inspection. Markers written by earlier versions are not recognised
  by the sweeper: when upgrading a store that ran with
  `memo_retention` enabled, clear the `<memo_prefix>/terminals/`
  prefix out-of-band.
- Step transitions settle atomically. The next step's enqueue (for
  `Continue` / `ContinueAfter`) and the terminal run-record delete
  (for terminal outcomes) now join the current step's acknowledgement
  transaction via Taquba's `ack_with`, halving the durable commits
  per transition and removing the crash window between enqueuing the
  next step and acking the current one: a step's successor exists if
  and only if the step's settlement committed. The terminal hook now
  fires before the settlement commits rather than after the run-record
  delete; hooks remain at-least-once as before.

### Fixed

- `WorkflowRuntime::submit` no longer serialises every submission on a
  process-wide lock held across queue I/O. The duplicate-check lock is
  now per run id, so concurrent submissions of distinct runs proceed in
  parallel and share WAL group commits. Previously a batch of
  submissions completed at one run per flush interval regardless of
  submission concurrency (about ten runs per second at SlateDB's
  default 100 ms flush); same-run-id submissions keep their existing
  duplicate and input-mismatch semantics.

### Added

- `WorkflowRuntimeBuilder::step_output_replay`: opt-in
  content-addressed replay of runner-returned step outcomes, keyed by
  `(run_id, step_number, SHA-256(step payload))`. When enabled, the
  runtime persists every `StepOutcome` the runner returns (including
  `Fail` and `Cancel`) before applying it; if the same step is delivered
  again after a crash before ack, the stored outcome is replayed without
  invoking the runner again. Step errors are not recorded, so retries
  still invoke the runner. A replayed `ContinueAfter` reduces its delay
  by the time already elapsed since the outcome was stored, preserving
  the original schedule.
- `Memo::content_get` and `Memo::content_put` derive per-step memo keys
  from a MessagePack serialization of caller-supplied input hashed with
  SHA-256.

## [0.5.0] - 2026-05-28

### Added

- `Memo`: per-step durable key-value store for memoizing within-step
  side effects, backed by object storage. Bound to a specific
  `(run_id, step_number)`; `get(key)` / `put(key, value)` take only
  the user key. Strictly per-step; the durable channel between steps
  is `StepOutcome::Continue`'s payload, not memo.
- `MemoStore`: the backing store `Memo` views are derived from
  (`Arc<dyn ObjectStore>` + path prefix). Used internally by the
  runtime builder; users construct one directly mainly in tests.
- `Step::memo`: every step receives a `Memo` scoped to its own
  `(run_id, step_number)`. Runners use it to cache results of
  expensive within-step side effects (LLM calls, paid APIs) so
  at-least-once retries don't re-pay for work the prior attempt
  already did.
- `WorkflowRuntimeBuilder::memo_prefix`: configures the object-store
  prefix `Step::memo` entries live under. Defaults to `"workflow-memo"`;
  set a distinct prefix when multiple runtimes share one store.
- `Error::Store(taquba::object_store::Error)`: surfaced from memo
  read/write failures. Classified as transient by `is_permanent`.
- `WorkflowRuntimeBuilder::memo_retention(Duration)`: opts the runtime
  into writing a terminal marker via `MemoStore::write_terminal_marker`
  on every terminal state (Succeeded, Failed, Cancelled). Markers
  outlive the run record and provide the input a memo-retention sweep
  consumes to decide when a run's memo entries are eligible for
  deletion. Without this setter no marker is written and memo entries
  are retained indefinitely (appropriate for short-lived runs or
  external cleanup).
- Memo-retention sweeper: when `memo_retention` is set,
  `WorkflowRuntime::run` spawns a background task that periodically
  scans terminal markers and, for each marker older than the
  configured window, deletes the run's memo entries and then the
  marker itself. The first sweep fires on startup so a fresh process
  catches markers left behind by an earlier one. The sweeper shuts
  down with the caller-supplied shutdown future.
- `WorkflowRuntime` now reads every timestamp it writes
  (`DurableRunRecord::submitted_at_ms`, the `ContinueAfter` `run_at`,
  and the terminal-marker timestamp) through a `taquba::Clock`. By
  default the runtime shares the clock its `Queue` was opened with
  (via `Queue::clock`), so passing a `MockClock` to `OpenOptions`
  virtualises time for the queue and the workflow runtime together.
- `WorkflowRuntimeBuilder::clock(Arc<dyn Clock>)` overrides the
  defaulted-from-queue clock when a test or specialised setup needs a
  separate time source.

### Changed

- **Breaking:** `WorkflowRuntime::builder` now takes an additional
  required `object_store: Arc<dyn ObjectStore>` argument between the
  queue and the runner. The store backs `Step::memo` and need not be
  the same store the queue was opened with, though sharing one (just
  cloning the `Arc`) is the common case. Existing call sites must add
  the store argument:

  ```rust,ignore
  // Before:
  let runtime = WorkflowRuntime::builder(queue, runner, hook).build();
  // After:
  let runtime = WorkflowRuntime::builder(queue, store, runner, hook).build();
  ```

## [0.4.0] - 2026-05-20

### Added

- `Error::is_permanent()` is now public (previously `pub(crate)`) and
  classifies every variant. `Queue(_)` delegates to
  `taquba::Error::is_permanent` so classification stays consistent
  across crates that wrap the underlying taquba error.
- `Error::InputMismatch(run_id)`: returned when a re-submission of an
  active `run_id` carries `spec.input` bytes that differ from the
  original submission's. Classified `is_permanent() == true`.
  `WorkflowRuntime::submit` is now idempotent on `(run_id, spec.input)`
  rather than `run_id` alone; reusing a `run_id` with new content is
  surfaced as a programmer error instead of silently no-op-ing.

### Changed

- **Breaking on-disk layout:** the durable per-run record
  (`usr:workflow/runs/{run_id}`) now carries a `SHA-256` of the original
  `spec.input` to power the `InputMismatch` check. In-flight runs from
  prior versions must be drained before upgrading; records written by
  older versions will fail to deserialize.

### Changed

- **Breaking:** `WorkflowRuntime::submit` now returns `SubmitOutcome`
  (struct with `run_id: String` and `newly_submitted: bool`) instead of
  `RunHandle`. Idempotent re-submissions of an active `run_id` are now
  surfaced as `Ok(SubmitOutcome { newly_submitted: false, .. })` rather
  than `Err(Error::DuplicateRun(_))`; they are no-ops, not failures.
  Callers that distinguish first-time submits from retries should branch
  on `outcome.newly_submitted`.

### Removed

- **Breaking:** `Error::DuplicateRun` removed. The duplicate-run case is
  no longer modelled as an error; see `SubmitOutcome` above.
- **Breaking:** `RunHandle` removed. It carried `run_id` (now on
  `SubmitOutcome`) and `first_job_id`, which had no consumers in the
  workspace or examples.

## [0.3.0] - 2026-05-15

### Added

- Cross-restart duplicate-submission rejection. `WorkflowRuntime::submit`
  now writes a durable per-run record (key `usr:workflow/runs/{run_id}`,
  carrying `run_id` and `submitted_at_ms`) atomically with the step-0
  enqueue via Taquba's new `Queue::enqueue_with_kv`. A resubmit of the
  same `run_id` after a process restart is rejected with
  `Error::DuplicateRun` even if the registry has been wiped and the
  step's dedup key released. The record is cleaned up via `kv_delete`
  when the run reaches a terminal state.

### Changed

- **Breaking:** now requires `taquba` 0.5 (for the new
  `enqueue_with_kv` / `kv_get` / `kv_delete` methods).
  `taquba-workflow`'s own signatures are unchanged.

## [0.2.0] - 2026-05-13

### Added

- Run cancellation, surfaced as a new `TerminalStatus::Cancelled`
  terminal state (wire form `"cancelled"`). Reachable via
  `WorkflowRuntime::cancel(run_id)` (external) or
  `StepOutcome::Cancel { reason }` (runner-issued). External
  cancellation suppresses any pending transient retry and never
  dead-letters: a pending step's queue job is removed and the hook
  fires from the `cancel` call; a running step's outcome is discarded
  and the hook fires from the worker once the step returns. While
  termination is in flight, `WorkflowRuntime::status` reports a new
  `RunState::Cancelling` overlay. `RunOutcome::error` is `None` for
  external cancellation and `Some(reason)` for runner-issued, so
  consumers can distinguish the two without an extra field.
  In-process only; `cancel` returns `Ok(false)` for runs not owned by
  this runtime instance.
- Cooperative mid-step cancellation via `Step::cancel_token` (a
  `tokio_util::sync::CancellationToken`). Runners that `select!` on it
  short-circuit slow work like LLM calls instead of running to
  completion before the worker terminates the run.
- `WebhookTerminalHook` delivers `Cancelled` outcomes, using the same
  body shape as `Failed` (UTF-8 cancellation reason).

## [0.1.0] - 2026-05-11

Initial release.

<!-- vale on -->
