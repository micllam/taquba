# Leases and cancellation

This chapter describes what a worker receives when it claims a job, and the
in-memory state, separate from the store, that records when a claim expires and
how it is cancelled. The code is in `taquba/src/claim.rs` ([source][claim]),
`taquba/src/lease_registry.rs` ([source][lease_registry]) and
`taquba/src/lease.rs` ([source][lease]).

## The `Claim` value

A worker calls [`Queue::claim`][claim-method] to claim one job and receives a
[`Claim`][claim-struct], or [`claim_batch`][claim_batch] to claim several and
receives one `Claim` per job.

A `Claim` is the worker's side of the delivery. It contains three things:

- The job record, as it was at the moment of the claim. The `Claim` dereferences
  to it, so a caller that only reads the id and the headers treats it as a
  `JobRecord`. [The payload](claiming.md#the-payload) describes the read of the
  payload.
- The claim id, which identifies this one delivery.
- The cancellation token, through which the queue cancels the processing of a
  claimed job.

The claim id and the cancellation token are described in turn.

The claim id is 64 random bits that identify this one delivery. The queue
generates it at claim time and writes the claimed record at a key that contains
it. A settlement reads the record at that key, and finds it only while the claim
is live. [The settlement fence](claiming.md#the-settlement-fence) describes the
check.

Every settlement takes a `&Claim`, and the `Claim` contains the
[`LeaseHandle`][lease-handle] of its lease. Only the claim calls of `Queue`
create a `Claim`. A `JobRecord` contains the claim id, but no settlement call
takes a `JobRecord`. A worker can therefore settle only the claims it owns. A
settlement that fails on a transient storage error keeps the `Claim` intact, so
the caller retries with the same value.

The cancellation token is the handle for cancelling the processing of a claimed
job. [`Queue::cancel`][cancel] fires it while the claim is live, and a worker
that watches it stops early and settles as usual.

There is no cancelled state in the queue. Its terminal states are done and dead,
so a cancelled job ends as one of those. The `cancel_requested` flag retained on
the record marks the end as a cancellation. The worker chooses the settlement:

```text
the token fires and the worker stops
  │
  ├─ ack           done, with cancel_requested retained
  ├─ dead_letter   dead, with the reason given, cancel_requested retained
  └─ nack          scheduled for a retry, and the next claim fires the
                   token again at once
```

An ack is the right settlement when stopping early is an acceptable end, and a
dead-letter when the job must stay visible for inspection. A nack only cycles
the job through its remaining attempts, because every later claim begins
cancelled. In the worker loop, `process` returns `Ok` for the ack and a
`PermanentFailure` for the dead-letter.

A requested cancel also refuses lease renewal, with `Error::CancelRequested`. A
worker that ignores the token therefore cannot keep extending its lease, and the
reaper ends the claim at the expiry.

A cancel outlives the claim it was aimed at. On a claimed job `Queue::cancel`
first sets `cancel_requested` on the stored record, then fires the token. The
flag stays on every record the job is written to afterwards.

```text
Queue::cancel(id), while the job is claimed
  1. sets cancel_requested on the stored record
  2. fires the claim's cancellation token

the worker watches the token       the worker ignores the token
  it stops early and settles         an ack ends the job, flag retained
  the flag stays on the record       a nack or an expired lease returns it
                                     to pending, flag set, and the next
                                     claim fires its own token
```

On that next claim the token is already fired when the worker receives the job.
A worker that selects on it stops at once, and one that checks it before
starting skips the work. It then settles as described, without having processed
anything.

The `Claim` does not include the lease expiry. Renewal changes the expiry, so
the queue reads it from the registry on request.

In the worker loop the `Claim` stays with the loop. `Worker::process` receives
the record, the payload bytes and a `LeaseHandle` for renewal, and the loop
settles the claim when `process` returns. User code therefore cannot settle the
delivery mid-`process`, and the claim protocol of
[Claiming and settling](claiming.md) is the loop's concern.

## The lease registry

The key of a claimed record contains its claim id, so the store records which
claim of a job is current. It does not record when the claim expires, or how to
interrupt the work while it runs. `LeaseRegistry`
([lease_registry.rs][lease_registry]) records both, in one entry per claim.

The `Claim` and the registry entry are the two parts of one lease. The worker
task owns the `Claim`, which is the proof that this claim of the job belongs to
this task. The queue owns the entry, which records when the claim expires and
how to stop it.

The reaper and `Queue::cancel` reach a lease through the entry, because neither
has the `Claim`. A settlement reaches it through the `Claim`, and the claim id
joins the two parts.

```text
worker task                          queue
┌─ Claim ─────────────────┐          ┌─ LeaseRegistry entry ─────────────┐
│ record                  │          │ key: queue, id, claim id          │
│ claim id ───────────────┼──────────┼ expiry                            │
│ ┌─ LeaseHandle ───────┐ │          │                                   │
│ │ cancellation token ─┼─┼──────────┼ cancellation token                │
│ └─────────────────────┘ │          │ reaping mark                      │
└─────────────────────────┘          └───────────────────────────────────┘

reached through the Claim:           reached through the entry:
ack, nack, dead_letter, renewal      the reaper, Queue::cancel
```

The claim id is part of the entry's key, so each claim of a job has its own
entry. When two claims of a job race, both have an entry until the loser's
transaction conflicts, which removes the loser's entry.

Each field of the entry has its writer and its reader:

| Field | Written by | Read by |
| --- | --- | --- |
| expiry | The durable task sets it at the flush of the claim's commit, and renewal extends it. | The reaper, which takes the entries that are due, soonest first, through a second index of the entries that orders them by expiry. It reads the claimed record at the entry's claim id. |
| cancellation token | The claim creates it. | `Queue::cancel` fires the token of every entry of the job, the end of the queue fires every token, and the worker stops early when its token fires. |
| reaping mark | The reaper sets it when the entry is due. | Renewal, which refuses a marked entry. |

The reaper marks each due entry and leaves it in place. Renewal and the reaper
do not share a durable key, so the mark orders them. A reap that fails leaves
its mark for the next tick, so one unreapable job does not block the entries due
after it.

Nothing in the registry is written to the store, because a lease matters only to
the process that owns it. Recovery when the queue opens returns every claim it
finds, regardless of its expiry.

Three rules keep the registry coherent with the store:

- The queue inserts the entry without an expiry before the claim's transaction
  commits, so a cancellation that arrives during the commit finds a token to
  fire. A transaction that does not commit removes the entry.
- The durable task gives the entry its expiry at the flush of the claim's
  commit, before the call delivers the claim. The lease therefore starts at the
  flush, also for a claim call that its caller dropped, and the reaper takes
  only a durable claim as due.
- The queue removes the entry only after the transaction that ends the claim
  commits. The removal leaves the entries of other claims of the job in place.

The third rule makes the registry lag the store. Between an ending commit and
its removal, the entry still refers to a claim that already ended.

## When the queue ends

Every lease is lost once the queue ends, because every settlement then fails.
The queue ends in five cases:

- Another process opened the store as its writer and fenced this one.
- SlateDB closed the store at a failure, such as a write of its write-ahead log
  that failed with an error that SlateDB does not retry.
- A SlateDB task or a task of the queue panicked.
- `Queue::close` ended the durable task before it closed the store.
- The `Queue` was dropped without a close.

The durable task of the queue, which applies the consequences of each durable
commit, ends the queue: at the first close reason of the store and when the task
ends. After its own panic, the task closes the store and ends the queue at the
close reason. At the end, it marks the registry closed and fires the token of
every entry. A closed registry refuses each renewal with `Error::ClaimLost`,
before it checks for a requested cancel, so the error tells the worker that the
job might already be owned by another claim.

The worker loops drop the `process` future of each in-flight job at the end, so
a handler stops at its next await point. Blocking code and a task that the
handler spawned continue to run, as does a caller that claims directly and
ignores its token. Meanwhile, the process that fenced this one has re-queued the
job at open and can deliver it again.

SlateDB detects the fence at the next write of the fenced process or at its next
manifest poll, whichever comes first. The poll runs every second.

[claim-method]: https://docs.rs/taquba/latest/taquba/struct.Queue.html#method.claim
[claim_batch]: https://docs.rs/taquba/latest/taquba/struct.Queue.html#method.claim_batch
[claim-struct]: https://docs.rs/taquba/latest/taquba/struct.Claim.html
[lease-handle]: https://docs.rs/taquba/latest/taquba/struct.LeaseHandle.html
[cancel]: https://docs.rs/taquba/latest/taquba/struct.Queue.html#method.cancel
[lease_registry]: https://github.com/micllam/taquba/blob/master/taquba/src/lease_registry.rs
[claim]: https://github.com/micllam/taquba/blob/master/taquba/src/claim.rs
[lease]: https://github.com/micllam/taquba/blob/master/taquba/src/lease.rs
