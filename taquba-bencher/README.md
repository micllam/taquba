# taquba-bencher

Benchmark binaries for the taquba workspace. This crate is an internal workspace
member (`publish = false`): it consumes `taquba`, `taquba-workflow` as normal
dependencies, so the published crates do not contain bench targets or bench-only
dependencies.

Each benchmark is a self-contained `#[tokio::main]` binary that exercises a
workload and emits a CSV time series to `stdout`. Status and progress prints go
to `stderr` so the data stream stays clean. The `[[bench]]` entries in
`Cargo.toml` set `harness = false`, so each file runs as a plain binary:
`cargo bench` discovers them but does not wrap them in libtest's bench harness.
Bench files are grouped under `benches/<crate>` by the crate they exercise. The
grouping does not affect target names or invocations.

Parameters are env vars. Each benchmark's full parameter list is documented in
the header comment of its source file.

## Available benchmarks

### taquba (core queue)

| Benchmark | Workload | Measurement |
|---|---|---|
| `claim_drain` | Pre-fill `N_JOBS` jobs, drain with `N_WORKERS` workers, record per-claim latency | Whether claim latency stays flat across a drain or grows with `pending:` tombstone density. |
| `steady_state` | Producers enqueue at `RATE` jobs/sec (or a time-varying `RATE_SCHEDULE`) for `DURATION_SEC` while `N_WORKERS` claim and ack concurrently, then drain | Whether throughput and end-to-end latency hold over a sustained run or degrade as compaction and tombstones accumulate, and whether the backlog stays bounded at the offered rate. |
| `cold_start` | Build a history of `N_HISTORY` acked jobs plus `N_LIVE` pending jobs, then reopen the same store and measure the reopen and the claims that follow. `PHASE=build`/`measure` split the build and reopen across processes. `GRACEFUL_CLOSE=0` crashes without a checkpoint for the arm that replays a long unflushed WAL | The duration of the reopen (cold open), dominated by the WAL replay after the last checkpoint, and the latency of the first claim after the in-memory scan bound is gone. A comparison of the graceful and crash reopens quantifies the force-flush lever. |
| `reaper_storm` | Abandon `N_EXPIRED` claims with expired leases (a simulated crash), reopen and let the reaper requeue them while live traffic runs on a second queue | The duration of a mass lease-expiry sweep, and its effect on claim and end-to-end latency on a concurrently active queue. |
| `sharding` | Open `N_SHARDS` independent stores in one process and saturate each with `PRODUCERS_PER_SHARD` durable-enqueue producers | Whether throughput scales with shard count. SlateDB serializes WAL flushes per store (one PUT in flight at a time), so each store is one PUT stream. The expected result for N stores is ~N independent streams, up to the object store's PUT capacity. |
| `payload_sweep` | For each size in `PAYLOAD_SIZES`, saturate concurrent enqueue/ack on its own store for `DURATION_SEC`, recording object-store PUT bytes through a counting wrapper | The change in throughput, latency and object-store write volume (PUT bytes per payload byte) as payload size grows. |

### taquba-workflow

| Benchmark | Workload | Measurement |
|---|---|---|
| `step_transitions` | Submit `N_RUNS` runs of `N_STEPS` steps each. The runner returns `Continue` immediately, so only the runtime's own overhead is measured | The latency of a step transition (persisting the transition, enqueuing the next step, the claim / dispatch round trip), and whether it stays constant while many runs progress concurrently. |

### taquba-workflow job groups (`jobs` module)

| Benchmark | Workload | Measurement |
|---|---|---|
| `group_throughput` | Run `N_ITEMS` jobs of one group through `N_PHASES` memoized phases that do no work | The per-item orchestration overhead (run submission, the single workflow step, one memo write per phase, terminal accounting, the result read), the item throughput that it bounds and the duration of the group submit. |
| `resume_replay` | Each job of a group fails transiently on its first attempt after completing `FAIL_AT` phases of `PHASE_WORK_MS` simulated work. The retry re-enters the handler. `MEMO=0` runs the identical workload without memoization | The completed work that `Memo::memoized` saves a retried item. The expected result is zero re-executed completed phases for the memoized run, and the `MEMO=0` run executes them again. |

### taquba-workflow typed jobs (`jobs` module)

| Benchmark | Workload | Measurement |
|---|---|---|
| `fanout` | Submit `N_JOBS` jobs concurrently with idempotency keys and await every handle, then submit the identical batch again | The throughput that a typed-job fan-out sustains cold (run record, enqueue, claim, run, result-object write, completion notification, result read), and the throughput of the idempotent short-circuit that crash-resume relies on. |

## Running

```bash
# Run with defaults (5K jobs, 50 workers, 64-byte payload, 1ms flush).
cargo bench -p taquba-bencher --bench claim_drain > drain.csv

# Override parameters via env vars.
N_JOBS=100000 N_WORKERS=200 \
    cargo bench -p taquba-bencher --bench claim_drain > drain.csv

# Sustain 500 jobs/sec for a minute.
cargo bench -p taquba-bencher --bench steady_state > steady.csv

# Varying offered load via seconds:rate segments (idle, then ramp, then
# burst), e.g. a soak that mimics real traffic. Mutually exclusive with
# RATE and DURATION_SEC.
RATE_SCHEDULE=300:0,1800:500,600:2000 \
    cargo bench -p taquba-bencher --bench steady_state > soak.csv

# Same, bounding the drain that follows the last segment, so an undrainable
# backlog exits non-zero with the CSV written instead of running unbounded.
DRAIN_TIMEOUT_SEC=600 RATE_SCHEDULE=300:0,1800:500,600:2000 \
    cargo bench -p taquba-bencher --bench steady_state > soak.csv

# Same, with 20ms of injected object-store latency per call to
# approximate an S3-class backend instead of the in-memory store.
STORE_LATENCY_MS=20 RATE=200 \
    cargo bench -p taquba-bencher --bench steady_state > steady.csv

# Study PUT tail latency locally: a 10ms latency floor plus up to 400ms of
# random tail latency per write makes slow writes stall the WAL flush, so
# backlog builds and e2e rises.
STORE_LATENCY_MS=10 STORE_JITTER_MS=400 RATE=300 \
    cargo bench -p taquba-bencher --bench steady_state > steady.csv

# Workers claim in batches of 16 via Queue::claim_batch, amortizing
# the per-claim lock hold and commit while draining a backlog.
CLAIM_BATCH=16 RATE=3000 N_PRODUCERS=12 \
    cargo bench -p taquba-bencher --bench steady_state > steady.csv

# Restart cost: 20K acked jobs of history, then measure the reopen
# and the first claims against the cold claim cursor (short-replay arm: a
# graceful close checkpoints the memtable, so the reopen replays little).
cargo bench -p taquba-bencher --bench cold_start > cold.csv

# Long-replay cold-open arm: build then crash (no checkpoint), then
# measure the reopen against the long unflushed WAL. Both phases need a
# shared persistent store, so set STORE_URL and STORE_PREFIX.
STORE_URL=file:///tmp/taquba-bench STORE_PREFIX=coldopen \
    PHASE=build GRACEFUL_CLOSE=0 \
    cargo bench -p taquba-bencher --bench cold_start
STORE_URL=file:///tmp/taquba-bench STORE_PREFIX=coldopen PHASE=measure \
    cargo bench -p taquba-bencher --bench cold_start > cold.csv

# Crash recovery: 5K abandoned claims swept by the reaper while a
# live queue sustains 500 jobs/sec.
cargo bench -p taquba-bencher --bench reaper_storm > storm.csv

# In-process sharding: sweep shard count with injected latency to see
# the per-store flush serialization and the throughput multiplier (the
# multiplier appears only with real PUT latency, here simulated).
STORE_LATENCY_MS=10 N_SHARDS=4 DURATION_SEC=30 \
    cargo bench -p taquba-bencher --bench sharding > sharding.csv

# Payload-size sweep: throughput and write amplification across sizes.
# Run on real storage (STORE_URL) for meaningful PUT-byte and bytes/s numbers.
# CLAIM_BATCH (default 64) batches claims so the drain rate matches the
# saturating enqueue rate; on a high-latency store single claims (CLAIM_BATCH=1)
# would drain far more slowly than enqueue and build a large backlog.
# LEASE_SEC (default 60) must exceed the time a worker takes to ack a full
# CLAIM_BATCH on the target store; if it does not, leases expire mid-batch, the
# reaper reclaims jobs and acks fail with ClaimLost, double-processing jobs and
# inflating the byte counts.
PAYLOAD_SIZES=64,1024,16384,262144 DURATION_SEC=20 CLAIM_BATCH=64 LEASE_SEC=60 \
    cargo bench -p taquba-bencher --bench payload_sweep > payload_sweep.csv

# Spread the load across 100 queues (one worker each), exercising the
# global reaper / scheduler prefix scans and per-queue claim state.
N_QUEUES=100 N_WORKERS=100 RATE=1000 \
    cargo bench -p taquba-bencher --bench steady_state > steady.csv

# Workflow step transitions with the library-default flush interval
# and injected object-store latency.
FLUSH_INTERVAL_MS=100 STORE_LATENCY_MS=20 \
    cargo bench -p taquba-bencher --bench step_transitions > steps.csv

# Longer workflow chains at higher worker concurrency.
N_RUNS=200 N_STEPS=20 MAX_CONCURRENT_STEPS=32 \
    cargo bench -p taquba-bencher --bench step_transitions > steps.csv

# Job group per-item overhead (500 items, 3 no-op phases).
cargo bench -p taquba-bencher --bench group_throughput > group.csv

# Job group resume: every item retries after 2 of 4 phases; compare the
# phase execution count against the same run with MEMO=0.
cargo bench -p taquba-bencher --bench resume_replay > resume.csv
MEMO=0 cargo bench -p taquba-bencher --bench resume_replay > resume_bare.csv

# Typed-job fan-out with simulated per-job work.
N_JOBS=2000 JOB_WORK_MS=50 MAX_CONCURRENT=200 \
    cargo bench -p taquba-bencher --bench fanout > fanout.csv
```

`STORE_LATENCY_MS` wraps the in-memory store in `object_store`'s
`ThrottledStore`, so every get, put, list and delete sleeps that long before
running. It is available on every benchmark.

`DRAIN_TIMEOUT_SEC` (`steady_state`) bounds the backlog drain that follows the
last schedule segment. A backlog the workers cannot clear otherwise drains
without limit, outlasting any enclosing job timeout and leaving an empty CSV. On
expiry the workers stop, the CSV is written and the process exits non-zero
reporting the undrained depth.

An enqueue, claim or ack error stops the producer or worker that returned it.
`steady_state` writes the CSV and then exits non-zero reporting the first such
error.

`STORE_JITTER_MS` adds, on top of any `STORE_LATENCY_MS` floor, a random tail
latency in `[0, STORE_JITTER_MS]` (right-skewed, so most writes are delayed
little and a few by close to the maximum) to each write. It injects object-store
PUT tail latency as a controllable variable: a slow write stalls SlateDB's
serialized WAL flush, which can build backlog and raise e2e. Use it to study how
PUT tail latency affects e2e and backlog locally, without cloud resources. It is
available on every benchmark.

## Running against real object storage

By default every benchmark runs on an in-memory store. Set `STORE_URL` to run
against a real backend instead:

```bash
# Local filesystem (no cargo feature needed).
STORE_URL=file:///tmp/taquba-bench \
    cargo bench -p taquba-bencher --bench steady_state > steady.csv

# S3: requires the `aws` feature. Credentials, region, and endpoint
# are read from the standard env vars (AWS_ACCESS_KEY_ID,
# AWS_SECRET_ACCESS_KEY, AWS_REGION, AWS_ENDPOINT for S3-compatible
# stores).
STORE_URL=s3://my-bench-bucket/taquba \
    cargo bench -p taquba-bencher --features aws \
    --bench steady_state > steady.csv
```

`gs://` URLs (feature `gcp`, `GOOGLE_*` env vars) and `az://` URLs (feature
`azure`, `AZURE_*` env vars) work the same way.

Each run is placed under a fresh `bench-<unix-millis>` prefix inside the URL's
path, printed to stderr at startup, so a rerun never observes a previous run's
state. Set `STORE_PREFIX` to use a fixed prefix instead, which several processes
can share (the `cold_start` `build` and `measure` phases require this). Bench
data is left in place on exit. Delete the run prefixes afterwards, or configure
an object-lifecycle rule on the parent prefix. `STORE_LATENCY_MS` and
`STORE_JITTER_MS` apply only to the in-memory store and are rejected when
`STORE_URL` is set. Run from compute in the bucket's region. Over a longer
network path, the round trip to the store dominates every number.

Summarised numbers from cloud runs, each tied to the commit and environment that
produced it, are recorded in [`RESULTS.md`](RESULTS.md), the single source of
truth for published taquba performance figures. The Terraform under
[`terraform/`](terraform/) provisions a reproducible host and bucket for those
runs.

## Output format

Each benchmark prints CSV to `stdout`. The header row lists the column names.
For `claim_drain`, the columns are:

```
window_sec,n_claims,p50_us,p95_us,p99_us
```

One row per drain second. `window_sec` is the number of seconds after the
workers started (drain begins after the pre-fill completes), `n_claims` is the
number of successful claims in that second, and the percentile columns are claim
wall-clock latency in microseconds.

For `steady_state`:

```
window_sec,n_enq,enq_p99_us,n_done,e2e_p50_us,e2e_p95_us,e2e_p99_us,claim_p99_us,ack_p99_us,pending
```

One row per second of the run, including the drain after producers stop. `n_enq`
and `n_done` count enqueues and acks completed in that second. `e2e_*` is
enqueue-call start to ack completion, `claim_p99_us` and `ack_p99_us` are
per-operation latencies, all in microseconds. `pending` is the queue depth
sampled once that second. A depth that grows across windows means the offered
rate exceeds what the queue sustains.

A worker fetches a payload above the offload threshold of the queue after its
claim. `e2e_*` then includes the fetch, and `claim_p99_us` does not.

For `cold_start`:

```
claim_idx,claim_us
```

One row per post-restart claim, in claim order (emitted by the `full` and
`measure` phases, while the `build` phase does not produce a CSV). Row 0 is the
first claim after the reopen, which re-establishes the claim cursor's scan bound
with a front prefix scan across the history's tombstone band. Later rows show
the warm path. The reopen time (`open_ms`) and a summary (first claim versus
warm percentiles) print to stderr.

For `reaper_storm`:

```
window_sec,storm_claimed,storm_pending,n_done,e2e_p50_us,e2e_p99_us,claim_p99_us
```

One row per second of the measured phase. `storm_claimed` counts abandoned
claims the sweep has not yet requeued and `storm_pending` counts requeued ones,
so the sweep's progress and rate read directly off those two columns. The
remaining columns describe the live queue: acks completed in that second,
enqueue-to-ack latency and per-claim latency, all in microseconds. Rows before
the first reaper tick give the undisturbed baseline to compare against. The
latencies count the fetch of an offloaded payload as in `steady_state`.

For `sharding`:

```
window_sec,enq_per_sec
```

One row per second with the aggregate enqueues completed across all shards. The
final window can be partial. Per-shard totals and a summary (aggregate per
second, per-shard mean and shard min / max to show balance) print to stderr.

For `payload_sweep`:

```
payload_bytes,enq_per_s,enq_mbps,enq_p50_us,enq_p99_us,done_per_s,e2e_p50_us,e2e_p99_us,ack_p99_us,bytes_per_job,puts_per_job,store_amp
```

One row per payload size. `enq_per_s` is the saturating durable-enqueue rate and
`enq_mbps` is `enq_per_s * payload`. Together they show how durable-enqueue
throughput and the byte rate change with payload size. `bytes_per_job` is
object-store PUT bytes per fully-processed job. `store_amp` is
`bytes_per_job / payload`: end-to-end object-store bytes written per logical
payload byte, combining taquba's per-transition rewrites and the engine's WAL,
flush and compaction. It is not the storage engine's LSM write amplification in
isolation, and a short run can end before compaction runs, so large-payload
values are a lower bound. Load is saturating, so the `e2e_*` columns reflect
backlog under that load and do not measure clean round-trip latency. For that
latency, use `steady_state` with `PAYLOAD_BYTES`. Per size, a cumulative
`store_amp` is logged to stderr each second, in addition to the final per-size
value, so its convergence (compaction amortising over a long run) is visible.
The `e2e_*` columns include the fetch of an offloaded payload, which a worker
makes after its claim.

For `step_transitions`:

```
window_sec,n_steps,transition_p50_us,transition_p99_us
```

One row per second. `n_steps` counts step starts in that second. The percentile
columns describe the transition latencies that ended in it, in microseconds. The
transition latency of step k is the time between the starts of step k-1 and step
k of the same run in the runner. A summary prints to stderr: the steps per
second and the percentiles of the time from the submission of a run to the start
of its terminal step.

For `group_throughput` and `resume_replay`:

```
window_sec,completed
```

One row per second with the cumulative number of terminal items. The summary
printed to stderr reports the duration of the group submit, items/s and
succeeded / failed counts for `group_throughput`. For `resume_replay` it reports
items/s and the phase execution count against the no-retry floor, and the
executions above the floor are phases that a retry executed again.

For `fanout`:

```
phase,jobs,secs,jobs_per_sec
```

One row per phase. The `cold` row measures the full submit-to-result round trip
for a fresh batch. The `resubmit` row measures the same batch submitted again,
where every handle short-circuits to its cached result blob without re-running
the job.

## When to add a new benchmark here

New entries are warranted when:

- A user-visible perf claim in a README or CHANGELOG needs a reproducible
  measurement.
- A code change is plausibly perf-sensitive, and its regression check needs a
  numeric output in place of a reading of the diff.
