use super::*;
use crate::owner::SubmissionId;

#[tokio::test(start_paused = true)]
async fn terminal_marker_is_written_at_the_runtime_clock() {
    // The queue's MockClock is shared into the runtime by default (via
    // Queue::clock()), so a `clock.advance` between submit and terminate is
    // visible in the marker's terminal_at_ms.
    let (queue, store, clock) = open_queue_at(10_000).await;
    let runtime = WorkflowRuntime::builder(
        queue,
        store.clone(),
        ScriptedRunner::new(vec![StepOutcome::Succeed {
            result: b"done".to_vec(),
        }]),
    )
    .memo_retention(Duration::from_secs(60))
    .build()
    .unwrap();

    let handle = runtime
        .submit(RunSpec {
            input: b"in".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    advance(&clock, Duration::from_secs(30)).await;
    // The worker starts after the advance, so the step runs at the advanced
    // clock.
    let shutdown = spawn_runtime(runtime.clone());
    let _ = wait_for(&runtime, &handle.run_id).await;

    let markers = terminal_markers(&runtime.inner.core.queue).await;
    assert_eq!(markers.len(), 1);
    assert_eq!(markers[0].0, handle.run_id);
    // MockClock only moves on explicit advance/set, so the value the effects
    // builder reads is exactly the post-advance clock.
    assert_eq!(markers[0].1, 10_000 + 30_000);

    let _ = shutdown.send(());
}

#[tokio::test(start_paused = true)]
async fn an_overriding_clock_sets_the_timestamps_and_the_retention_of_a_run() {
    let (queue, store, _queue_clock) = open_queue_at(10_000).await;
    let clock = MockClock::new(50_000);
    let runtime = WorkflowRuntime::builder(
        queue,
        store,
        ScriptedRunner::new(vec![StepOutcome::Succeed {
            result: b"done".to_vec(),
        }]),
    )
    .clock(Arc::new(clock.clone()))
    .memo_retention(Duration::from_secs(60))
    .build()
    .unwrap();

    let handle = runtime
        .submit(RunSpec {
            input: b"in".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    let listed = runtime.view().run(&handle.run_id).await.unwrap().unwrap();
    assert_eq!(listed.submitted_at_ms, 50_000);
    clock.advance(Duration::from_secs(30));
    let shutdown = spawn_runtime(runtime.clone());
    let outcome = wait_for(&runtime, &handle.run_id).await;
    assert_eq!(outcome.termination.terminated_at_ms, 80_000);
    let _ = shutdown.send(());

    // Only the runtime's clock passes the retention window.
    clock.advance(Duration::from_secs(60));
    assert_eq!(runtime.inner.core.sweep_once().await.unwrap(), 1);
    assert!(runtime.status(&handle.run_id).await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn a_malformed_terminal_marker_is_deleted_without_clearing_memos() {
    let (queue, store, clock) = open_queue_at(10_000).await;
    let runtime =
        WorkflowRuntime::builder(queue.clone(), store.clone(), ScriptedRunner::new(vec![]))
            .memo_retention(Duration::from_secs(60))
            .build()
            .unwrap();

    let memos = MemoStore::new(store, "workflow-steps-memo");
    memos
        .new_memo(&rid("bystander"), SubmissionId::detached(), 0)
        .put("k", b"expensive")
        .await
        .unwrap();
    // A marker with an empty id, which `RunId` rejects.
    let prefix = ns().prefix(Section::Terminals).to_vec();
    let marker = ExpiryIndex::new(prefix.clone()).entry_key(0, b"");
    queue.kv_put(&marker, b"").await.unwrap();
    // A key too short for a time.
    let unparseable = [prefix.as_slice(), b"short"].concat();
    queue.kv_put(&unparseable, b"").await.unwrap();

    advance(&clock, Duration::from_secs(3_600)).await;
    runtime.inner.core.sweep_once().await.unwrap();
    assert_eq!(
        memos
            .new_memo(&rid("bystander"), SubmissionId::detached(), 0)
            .get("k")
            .await
            .unwrap(),
        Some(b"expensive".to_vec()),
        "an unrelated run's memo entries must survive",
    );
    assert!(
        queue.view().kv_get(&marker).await.unwrap().is_none(),
        "the marker is removed and not retried on every sweep",
    );
    assert!(queue.view().kv_get(&unparseable).await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn the_sweep_clears_only_markers_older_than_the_cutoff() {
    // Markers sort by timestamp, so the sweep scans from the start of the range
    // and returns at the first unexpired marker.
    let (queue, store, _clock) = open_queue_at(10_000).await;
    let runtime =
        WorkflowRuntime::builder(queue.clone(), store.clone(), ScriptedRunner::new(vec![]))
            .memo_retention(Duration::from_secs(1))
            .build()
            .unwrap();

    let memos = MemoStore::new(store, "workflow-steps-memo");
    let sweep = runtime.inner.core.memo_sweep.as_ref().unwrap();
    for (run_id, at_ms) in [("old", 1_000u64), ("young", 9_500u64)] {
        let run_id = rid(run_id);
        memos
            .new_memo(&run_id, SubmissionId::detached(), 0)
            .put("k", b"v")
            .await
            .unwrap();
        let termination = DurableTermination {
            status: TerminalStatus::Succeeded.into(),
            error: None,
            cancelled_by: None,
            error_kind: None,
            final_step: DurableStepRef {
                step_number: 0,
                job_id: "job".to_string(),
            },
            terminated_at_ms: at_ms,
            submission_id: SubmissionId::detached(),
            input_hash: [0; 32],
            submitted_at_ms: at_ms,
            headers: HashMap::new(),
            result: Some(DurableResult::Empty),
        };
        let record = SettlementEffects::default().kv_put(
            ns().run(&run_id),
            durable::encode(&DurableRun::Terminated(termination)),
        );
        queue
            .commit_effects(sweep.mark(record, &run_id, at_ms))
            .await
            .unwrap();
    }

    // Clock at 10_000 with 1s retention: cutoff 9_000.
    let cleared = runtime.inner.core.sweep_once().await.unwrap();
    assert_eq!(cleared, 1);

    let remaining = terminal_markers(&queue).await;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].0, "young");
    assert_eq!(
        memos
            .new_memo(&rid("old"), SubmissionId::detached(), 0)
            .get("k")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        memos
            .new_memo(&rid("young"), SubmissionId::detached(), 0)
            .get("k")
            .await
            .unwrap(),
        Some(b"v".to_vec()),
    );
}

#[tokio::test(start_paused = true)]
async fn a_terminated_run_keeps_its_run_id_until_the_memo_sweep_removes_it() {
    let (queue, store, clock) = open_queue_at(10_000).await;
    let runtime = WorkflowRuntime::builder(
        queue.clone(),
        store,
        FixedRunner::new(Ok(StepOutcome::Succeed {
            result: b"done".to_vec(),
        })),
    )
    .memo_retention(Duration::from_secs(1))
    .build()
    .unwrap();
    let spec = RunSpec {
        run_id: rid("once"),
        input: b"x".to_vec(),
        ..Default::default()
    };
    let first = runtime.submit(spec.clone()).await.unwrap();
    let claim = queue
        .claim("workflow-steps", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    let effects = runtime
        .inner
        .process_step(&claim, inline(&claim), &LeaseHandle::detached())
        .await
        .unwrap();
    queue.ack_with(&claim, effects).await.unwrap();

    let again = runtime.submit(spec.clone()).await.unwrap();
    assert!(!again.newly_submitted, "the terminal record answers");
    assert_eq!(again.job_id, first.job_id, "the job of the final step");
    let other = RunSpec {
        input: b"y".to_vec(),
        ..spec.clone()
    };
    assert!(matches!(
        runtime.submit(other).await,
        Err(Error::InputMismatch(id)) if id == "once"
    ));

    clock.advance(Duration::from_secs(1));
    assert_eq!(runtime.inner.core.sweep_once().await.unwrap(), 1);
    assert!(runtime.submit(spec).await.unwrap().newly_submitted);
}

/// A hook that returns the next of `expiries` at each expiry.
#[tokio::test(start_paused = true)]
async fn the_memo_sweep_deletes_the_run_kv_entries_with_the_run() {
    let (queue, store, clock) = open_queue_at(10_000).await;
    let runtime = WorkflowRuntime::builder(
        queue.clone(),
        store,
        FixedRunner::new(Ok(StepOutcome::Succeed {
            result: b"done".to_vec(),
        })),
    )
    .memo_retention(Duration::from_secs(1))
    .build()
    .unwrap();
    let handle = runtime
        .submit(RunSpec {
            run_id: rid("once"),
            ..Default::default()
        })
        .await
        .unwrap();
    // More entries than one page of the deletion. The id `once-x` begins with
    // the swept run id, and its entry stays.
    let mut entries: Vec<Vec<u8>> = (0..300)
        .map(|i| ns().run_kv_entry(&rid("once"), format!("k{i:03}").as_bytes()))
        .collect();
    entries.push(ns().run_kv_entry(&rid("once-x"), b"a"));
    let mut effects = SettlementEffects::default();
    for key in &entries {
        effects = effects.kv_put(key.clone(), "v");
    }
    queue.commit_effects(effects).await.unwrap();
    let claim = queue
        .claim("workflow-steps", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    let effects = runtime
        .inner
        .process_step(&claim, inline(&claim), &LeaseHandle::detached())
        .await
        .unwrap();
    queue.ack_with(&claim, effects).await.unwrap();
    clock.advance(Duration::from_secs(1));

    assert_eq!(runtime.inner.core.sweep_once().await.unwrap(), 1);
    assert!(runtime.status(&handle.run_id).await.unwrap().is_none());
    let (kept, swept) = entries.split_last().unwrap();
    for key in swept {
        assert!(queue.view().kv_get(key).await.unwrap().is_none());
    }
    assert!(queue.view().kv_get(kept).await.unwrap().is_some());
}

/// Yield up to `iters` times waiting for `cond` to become true. Used in sweeper
/// tests to let the spawned sweep task make progress between
/// `tokio::time::advance` and the assertion. Returns true if the condition held
/// within `iters` yields.
async fn yield_until<F, Fut>(iters: usize, mut cond: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    for _ in 0..iters {
        if cond().await {
            return true;
        }
        tokio::task::yield_now().await;
    }
    false
}

#[tokio::test(start_paused = true)]
async fn the_background_sweeper_clears_an_expired_marker() {
    // Retention 200ms and a 10ms poll interval. Within a poll interval of the
    // boundary the sweep loop clears the marker and the run's memo entries.
    let (queue, store, clock) = open_queue_at(10_000).await;
    let runtime = WorkflowRuntime::builder(
        queue,
        store.clone(),
        ScriptedRunner::new(vec![StepOutcome::Succeed {
            result: b"done".to_vec(),
        }]),
    )
    .memo_retention(Duration::from_millis(200))
    .poll_interval(Duration::from_millis(10))
    .build()
    .unwrap();
    let shutdown = spawn_runtime(runtime.clone());

    let handle = runtime
        .submit(RunSpec {
            input: b"in".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    let _ = wait_for(&runtime, &handle.run_id).await;
    let termination = runtime.inner.core.view.terminal_record(&handle.run_id);
    let submission = termination.await.unwrap().unwrap().submission_id;
    let memos = MemoStore::new(store.clone(), "workflow-steps-memo");
    memos
        .new_memo(&handle.run_id, submission, 0)
        .put("k", b"cached")
        .await
        .unwrap();
    // A result of an earlier step job of the run, whose settlement was lost.
    let earlier = "01EARLIERSTEPJOB0000000000";
    memos
        .put_result(&handle.run_id, submission, earlier, 1, b"old")
        .await
        .unwrap();

    advance(&clock, Duration::from_millis(210)).await;
    let cleared = yield_until(50, || async {
        terminal_markers(&runtime.inner.core.queue).await.is_empty()
    })
    .await;
    assert!(cleared, "sweeper did not clear the expired marker");
    assert_eq!(
        memos
            .new_memo(&handle.run_id, submission, 0)
            .get("k")
            .await
            .unwrap(),
        None,
        "sweeper did not clear the run's memo entries",
    );
    let result = memos
        .get_result(&handle.run_id, submission, earlier, 1)
        .await;
    assert_eq!(result.unwrap(), None, "sweeper left a result of the run");
    assert!(
        runtime.status(&handle.run_id).await.unwrap().is_none(),
        "sweeper did not clear the run's terminal record",
    );

    let _ = shutdown.send(());
}

#[tokio::test(start_paused = true)]
async fn sweeper_keeps_memos_of_runs_without_a_terminal_marker() {
    // A run gets a terminal marker only once it terminates, and a terminated
    // run never resumes. The sweep uses those markers as its keys, so it never
    // deletes an in-flight run's memo entries before a resume reads them, even
    // past the retention window. Here a memo entry exists for a run without a
    // terminal marker. Advancing well past retention must leave it in place.
    let (queue, store, clock) = open_queue_at(10_000).await;
    let runtime = WorkflowRuntime::builder(queue, store.clone(), ScriptedRunner::new(vec![]))
        .memo_retention(Duration::from_millis(100))
        .build()
        .unwrap();
    let shutdown = spawn_runtime(runtime.clone());

    let memos = MemoStore::new(store.clone(), "workflow-steps-memo");
    memos
        .new_memo(&rid("in-flight-run"), SubmissionId::detached(), 0)
        .put("k", b"cached")
        .await
        .unwrap();

    advance(&clock, Duration::from_millis(500)).await;
    // Give the sweeper several ticks to run against the advanced clock.
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }

    assert_eq!(
        memos
            .new_memo(&rid("in-flight-run"), SubmissionId::detached(), 0)
            .get("k")
            .await
            .unwrap(),
        Some(b"cached".to_vec()),
        "sweep must not remove memos of a run with no terminal marker",
    );

    let _ = shutdown.send(());
}

#[tokio::test(start_paused = true)]
async fn the_sweep_of_a_cancel_record_requires_the_record_that_it_read() {
    use crate::sweep::{Clearable, Cleared};

    let (queue, store, _clock) = open_queue_at(10_000).await;
    let runtime = WorkflowRuntime::builder(queue.clone(), store, ScriptedRunner::new(vec![]))
        .memo_retention(Duration::from_secs(60))
        .build()
        .unwrap();
    let run_id = rid("r");
    runtime
        .inner
        .core
        .record_cancel(&run_id, None, 10_000)
        .await
        .unwrap();
    let key = ns().cancel(&run_id);
    let read = queue.view().kv_get(&key).await.unwrap().unwrap();
    let record: durable::DurableCancelRecord = durable::decode(&read).unwrap();

    let store = super::super::cancel::CancelStore {
        view: queue.view().clone(),
        namespace: ns(),
    };
    let cleared = store.clear(&run_id, record.marked_at_ms).await.unwrap();
    let Cleared::Removed { keys, guard } = cleared else {
        panic!("the sweep keeps the record of its marker");
    };
    assert_eq!(keys, std::slice::from_ref(&key));
    assert_eq!(guard, Some(taquba::KvCompare::value(key, read.to_vec())));
}

#[tokio::test(start_paused = true)]
async fn two_runtimes_on_one_queue_keep_apart_the_state_of_one_run_id_and_group_id() {
    let (queue, store, clock) = open_queue_at(10_000).await;
    let runtime = |name: &str| {
        let succeed = Ok(StepOutcome::Succeed {
            result: name.as_bytes().to_vec(),
        });
        WorkflowRuntime::builder(queue.clone(), store.clone(), FixedRunner::new(succeed))
            .queue_name(qn(name))
            .memo_retention(Duration::from_secs(60))
            .build()
            .unwrap()
    };
    let (first, second) = (runtime("first"), runtime("second"));
    let spec = |input: &[u8]| RunSpec {
        run_id: rid("r"),
        input: input.to_vec(),
        ..Default::default()
    };
    let member = |key: &str| GroupMember {
        key: key.to_string(),
        input: Vec::new(),
        max_attempts: None,
    };
    assert!(first.submit(spec(b"one")).await.unwrap().newly_submitted);
    assert!(second.submit(spec(b"two")).await.unwrap().newly_submitted);
    let options = RunOptions::default();
    first
        .group(rid("g"))
        .submit(vec![member("a")], &options)
        .await
        .unwrap();
    let pair = vec![member("a"), member("b")];
    second.group(rid("g")).submit(pair, &options).await.unwrap();
    assert_eq!(first.group(rid("g")).status().await.unwrap().total, 1);
    assert_eq!(second.group(rid("g")).status().await.unwrap().total, 2);

    let stops = [spawn_runtime(first.clone()), spawn_runtime(second.clone())];
    assert_eq!(wait_for(&first, &rid("r")).await.result.unwrap(), b"first");
    assert_eq!(
        wait_for(&second, &rid("r")).await.result.unwrap(),
        b"second"
    );
    let listed: Vec<_> = first
        .view()
        .runs(RunFilter::All, KvOrder::Ascending, 100)
        .try_collect()
        .await
        .unwrap();
    // The run `r` and the member `a` of the first runtime.
    assert_eq!(listed.len(), 2);
    for stop in stops {
        let _ = stop.send(());
    }

    advance(&clock, Duration::from_secs(60)).await;
    assert!(first.inner.core.sweep_once().await.unwrap() >= 1);
    assert!(first.status(&rid("r")).await.unwrap().is_none());
    assert!(second.status(&rid("r")).await.unwrap().is_some());
}
