// cargo run -p taquba --example local_disk
//
// Demonstrates taquba backed by the local filesystem. Jobs written in one run
// persist across process restarts. Run it twice to see the second run claim the
// jobs left by the first.

use std::sync::Arc;

use taquba::{Queue, object_store::local::LocalFileSystem};

const QUEUE_DIR: &str = "/tmp/taquba-local-disk-example";
const QUEUE_NAME: &str = "work";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The directory must exist before LocalFileSystem can canonicalize it.
    std::fs::create_dir_all(QUEUE_DIR)?;

    let store = Arc::new(LocalFileSystem::new_with_prefix(QUEUE_DIR)?);
    let q = Queue::open(store, "data").await?;

    let pending_before = q.view().stats(QUEUE_NAME).await?.pending;

    if pending_before == 0 {
        // First run: enqueue some work.
        println!("No pending jobs found - enqueueing three jobs.");
        println!("Run this example again to claim them.");
        println!();

        for i in 1..=3 {
            let id = q
                .enqueue(QUEUE_NAME, format!("job-{i}").into_bytes())
                .await?;
            println!("  enqueued {id}");
        }
    } else {
        // Subsequent run: claim and process every pending job.
        println!("{pending_before} pending job(s) found - claiming them now.");
        println!();

        let lease = std::time::Duration::from_secs(30);
        while let Some(job) = q.claim(QUEUE_NAME, lease).await? {
            let payload = match q.view().payload(&job).await {
                Ok(Some(payload)) => payload,
                // The job was removed, so its claim has ended.
                Ok(None) => continue,
                // A later attempt reads the same object, so the job is
                // dead-lettered.
                Err(missing @ taquba::Error::PayloadMissing { .. }) => {
                    q.dead_letter(&job, &missing.to_string()).await?;
                    continue;
                }
                // The claim stays until its lease expires.
                Err(e) => return Err(e.into()),
            };
            println!(
                "  processing '{}' (attempt {}/{})",
                String::from_utf8_lossy(&payload),
                job.attempts,
                job.max_attempts
            );
            q.ack(&job).await?;
        }

        println!();
        let s = q.view().stats(QUEUE_NAME).await?;
        println!("stats: pending:{} done:{}", s.pending, s.done);
        println!();
        println!("Queue is now empty.  Run again to enqueue fresh jobs.");
    }

    q.close().await?;
    Ok(())
}
