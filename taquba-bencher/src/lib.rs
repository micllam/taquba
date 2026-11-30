//! Shared setup for the taquba workspace's benchmark binaries, which live under
//! `benches/`. This crate is an internal workspace member and is never
//! published. `README.md` has the benchmark catalogue and conventions.

use std::sync::Arc;
use std::time::Duration;

use taquba::object_store::ObjectStore;
use taquba::object_store::memory::InMemory;
use taquba::object_store::prefix::PrefixStore;
use taquba::object_store::throttle::{ThrottleConfig, ThrottledStore};

mod counting;
pub use counting::CountingStore;

mod jitter;
use jitter::JitterStore;

/// Parse an env var, falling back to `default` when unset or unparsable.
pub fn env_var<T: std::str::FromStr>(key: &str, default: T) -> T {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse::<T>().ok())
        .unwrap_or(default)
}

/// Nearest-rank percentile of an ascending-sorted, non-empty slice.
pub fn pct(sorted: &[u64], p: usize) -> u64 {
    let last = sorted.len() - 1;
    sorted[(sorted.len() * p / 100).min(last)]
}

/// The enqueue timestamp, in microseconds, that a producer wrote into the first
/// 8 bytes of the payload of the claimed `job`. An offloaded payload is fetched
/// from the payload store, and a job removed before the fetch fails with
/// [`taquba::Error::JobNotFound`].
pub async fn enqueue_stamp_us(
    queue: &taquba::Queue,
    job: &taquba::JobRecord,
) -> taquba::Result<u64> {
    let removed = || taquba::Error::JobNotFound(job.id.clone());
    let payload = queue.view().payload(job).await?.ok_or_else(removed)?;
    Ok(u64::from_le_bytes(
        payload[..8].try_into().expect("a slice of 8 bytes"),
    ))
}

/// Object store for a bench run, selected by env vars.
///
/// With `STORE_URL` set (`s3://bucket/prefix`, `gs://...`, `az://...`,
/// `file:///abs/path`), opens that store and places each run under a fresh
/// `bench-<unix-millis>` prefix so a rerun never observes a previous run's
/// state. The prefix is printed to stderr. Cloud schemes require the matching
/// cargo feature on this crate and read provider configuration from the `AWS_*`
/// / `GOOGLE_*` / `AZURE_*` env vars. `STORE_LATENCY_MS` (fixed per-call
/// latency) and `STORE_JITTER_MS` (random tail latency added to writes)
/// throttle the in-memory store only, so combining either with `STORE_URL` is
/// an error.
///
/// Without `STORE_URL`, the in-memory store from `store_with_latency`.
pub fn store_from_env(latency_ms: u64) -> Result<Arc<dyn ObjectStore>, Box<dyn std::error::Error>> {
    let jitter_ms: u64 = env_var("STORE_JITTER_MS", 0);
    let Ok(raw) = std::env::var("STORE_URL") else {
        return Ok(store_with_latency(latency_ms, jitter_ms));
    };
    if latency_ms > 0 || jitter_ms > 0 {
        return Err(
            "STORE_LATENCY_MS and STORE_JITTER_MS throttle the in-memory store only; unset them when STORE_URL is set"
                .into(),
        );
    }
    let (store, path) = taquba::open_url(&raw, std::env::vars())?;
    // Each run goes to a unique prefix so concurrent or repeated runs do not
    // collide. STORE_PREFIX overrides it with a fixed value, which lets several
    // processes (such as cold_start's build and measure phases) share one
    // store.
    let run_prefix = match std::env::var("STORE_PREFIX") {
        Ok(prefix) => path.join(prefix),
        Err(_) => {
            let millis = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis();
            path.join(format!("bench-{millis}"))
        }
    };
    eprintln!("store: {raw}, run prefix: {run_prefix}");
    Ok(Arc::new(PrefixStore::new(store, run_prefix)))
}

/// In-memory object store, wrapped in `object_store`'s `ThrottledStore` when
/// `latency_ms` is above 0 so every get, put, list and delete sleeps that long
/// before running, approximating an S3-class backend, and in a `JitterStore`
/// when `jitter_ms` is above 0 so each write also pays a random tail latency in
/// `[0, jitter_ms]` on top of the fixed floor, injecting object-store PUT tail
/// latency.
fn store_with_latency(latency_ms: u64, jitter_ms: u64) -> Arc<dyn ObjectStore> {
    let base: Arc<dyn ObjectStore> = if latency_ms > 0 {
        let wait = Duration::from_millis(latency_ms);
        let config = ThrottleConfig {
            wait_delete_per_call: wait,
            wait_get_per_call: wait,
            wait_list_per_call: wait,
            wait_put_per_call: wait,
            ..ThrottleConfig::default()
        };
        Arc::new(ThrottledStore::new(InMemory::new(), config))
    } else {
        Arc::new(InMemory::new())
    };
    if jitter_ms > 0 {
        Arc::new(JitterStore::new(base, Duration::from_millis(jitter_ms)))
    } else {
        base
    }
}

/// Install a stderr tracing subscriber filtered by `RUST_LOG` (for example
/// `RUST_LOG=taquba=warn`) so queue warnings such as transaction-conflict
/// retries are visible during runs.
pub fn init_tracing() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
}

/// Metrics gauge-sampler interval from `METRICS_SAMPLE_MS` (default 1000 ms),
/// or `None` when the `metrics` feature is off so the sampler stays disabled.
/// Set it on `OpenOptions::metrics_sample_interval` unconditionally.
pub fn metrics_sample_interval() -> Option<Duration> {
    #[cfg(feature = "metrics")]
    {
        Some(Duration::from_millis(env_var("METRICS_SAMPLE_MS", 1000)))
    }
    #[cfg(not(feature = "metrics"))]
    {
        None
    }
}

/// Install a Prometheus recorder (no HTTP server) so taquba's metric emission
/// runs under load. The `metrics` facade macros are no-ops without a recorder.
/// Returns the handle for a shutdown snapshot via [`report_metrics`]. Only the
/// `metrics`-feature build exercises the emission path under load.
#[cfg(feature = "metrics")]
pub fn install_metrics_recorder() -> metrics_exporter_prometheus::PrometheusHandle {
    metrics_exporter_prometheus::PrometheusBuilder::new()
        .install_recorder()
        .expect("install prometheus recorder")
}

/// Render `handle` and report how many `taquba_`/`slatedb_` metric series were
/// captured, confirming the emission path produced data under load.
#[cfg(feature = "metrics")]
pub fn report_metrics(handle: &metrics_exporter_prometheus::PrometheusHandle) {
    let series = handle
        .render()
        .lines()
        .filter(|l| l.starts_with("taquba_") || l.starts_with("slatedb_"))
        .count();
    eprintln!("metrics: recorder captured {series} taquba_/slatedb_ series under load");
}
