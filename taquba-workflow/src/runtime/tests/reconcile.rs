use super::*;

#[tokio::test(start_paused = true)]
async fn a_run_dead_lettered_by_the_reaper_is_terminated_by_reconciliation() {
    let (queue, store, clock) = open_queue_at_with(
        1_700_000_000_000,
        fast_options().default_queue_config(
            QueueConfig::default()
                .retry_backoff_base(Duration::ZERO)
                .lease_duration(Duration::from_secs(1)),
        ),
    )
    .await;
    let runtime = WorkflowRuntime::builder(queue.clone(), store, PauseRunner)
        .poll_interval(Duration::from_millis(10))
        .build()
        .unwrap();
    let shutdown = spawn_runtime(runtime.clone());

    let submitted = runtime
        .submit_new(RunSpec {
            run_id: rid("hung"),
            input: Vec::new(),
            options: RunOptions {
                max_attempts_per_step: Some(1),
                ..Default::default()
            },
            ..Default::default()
        })
        .await
        .unwrap();
    // The lease of the step starts at the flush of its claim.
    for _ in 0..200 {
        let step = queue.view().get_job(&submitted.job_id).await.unwrap();
        if queue.lease_expiry(&step.unwrap()).is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        runtime.status(&rid("hung")).await.unwrap().map(|s| s.state),
        Some(RunState::Running)
    );

    // The lease expires past the attempt limit: the reaper dead-letters the
    // step outside the worker, without a worker in the loop.
    advance(&clock, Duration::from_secs(2)).await;
    let outcome = wait_for(&runtime, &rid("hung")).await;
    assert_eq!(outcome.run_id, "hung");
    assert_eq!(outcome.termination.status, TerminalStatus::Failed);
    assert_eq!(outcome.termination.final_step.number, 0);
    assert_eq!(
        queue
            .view()
            .get_job(&submitted.job_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Dead
    );
    assert!(
        runtime
            .view()
            .run_record(&rid("hung"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        queue
            .view()
            .kv_get(&ns().step(&rid("hung")))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        terminal_status_of(&runtime, &rid("hung")).await,
        Some(TerminalStatus::Failed)
    );
    let _ = shutdown.send(());

    // The test removes the terminal record as the memo sweep does. The run id
    // is then submitted again while the dead job is retained: the pass
    // identifies a dead-letter outside the worker by the current step's job, so
    // the new run is left alone.
    queue.kv_delete(&ns().run(&rid("hung"))).await.unwrap();
    let again = runtime
        .submit(RunSpec {
            run_id: rid("hung"),
            input: Vec::new(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(again, SubmitOutcome::New);
    assert_eq!(runtime.inner.core.reconcile_dead_steps().await.unwrap(), 0);
    assert!(
        runtime.status(&rid("hung")).await.unwrap().is_some(),
        "the re-submitted run is active"
    );
}

#[tokio::test(start_paused = true)]
async fn a_step_dead_lettered_outside_the_worker_is_waited_for_until_reconciliation() {
    let (queue, store, _clock) = open_queue_at(10_000).await;
    let runtime = WorkflowRuntime::builder(queue.clone(), store, UnreachableRunner)
        .poll_interval(Duration::from_millis(10))
        .build()
        .unwrap();
    runtime
        .submit(RunSpec {
            run_id: rid("hung"),
            input: Vec::new(),
            ..Default::default()
        })
        .await
        .unwrap();
    let claim = queue
        .claim("workflow-steps", Duration::from_secs(60))
        .await
        .unwrap()
        .unwrap();
    queue.dead_letter(&claim, "hung").await.unwrap();

    let waiting = tokio::spawn({
        let runtime = runtime.clone();
        async move { runtime.wait(&rid("hung")).await }
    });
    assert_eq!(
        runtime.cancel(&rid("hung"), None).await.unwrap(),
        CancelRunOutcome::NotActive,
        "the cancel does not apply to a dead run"
    );
    assert_eq!(
        runtime.status(&rid("hung")).await.unwrap().unwrap().state,
        RunState::DeadLettered,
        "the dead step takes precedence over the cancellation request"
    );
    assert!(
        runtime
            .wait_timeout(&rid("hung"), Duration::from_secs(1))
            .await
            .unwrap()
            .is_none(),
        "nothing terminates the run without a worker"
    );
    assert_eq!(runtime.inner.core.reconcile_dead_steps().await.unwrap(), 1);
    let end = tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("the wait resolved")
        .unwrap()
        .unwrap();
    assert_eq!(
        end.termination,
        RunTermination {
            status: TerminalStatus::Failed,
            error: Some("hung".into()),
            cancelled_by: None,
            error_kind: None,
            final_step: StepRef {
                number: 0,
                job_id: claim.id.clone(),
            },
            terminated_at_ms: 10_000,
        },
        "the termination is read from the terminal record",
    );
    assert_eq!(end.result, None);
    assert_eq!(
        runtime.wait(&rid("hung")).await.unwrap(),
        end,
        "the record is retained without memo retention",
    );
}

#[tokio::test(start_paused = true)]
async fn a_dead_letter_beside_a_requeue_in_one_interval_is_reconciled() {
    let (queue, store, _clock) = open_queue_at(10_000).await;
    let runtime = WorkflowRuntime::builder(queue.clone(), store, UnreachableRunner)
        .poll_interval(Duration::from_secs(10))
        .build()
        .unwrap();
    runtime
        .submit(RunSpec {
            run_id: rid("hung"),
            input: Vec::new(),
            ..Default::default()
        })
        .await
        .unwrap();
    let hung = queue
        .claim("workflow-steps", Duration::from_secs(36_000))
        .await
        .unwrap()
        .unwrap();
    // A second dead job, which a worker acknowledges after its requeue: a step
    // job of a run without a record.
    let headers = std::collections::HashMap::from([
        (crate::keys::HEADER_RUN_ID.to_string(), "stray".to_string()),
        (crate::keys::HEADER_STEP.to_string(), "0".to_string()),
    ]);
    let other = queue
        .enqueue_with(
            "workflow-steps",
            Vec::new(),
            EnqueueOptions::default().headers(headers),
        )
        .await
        .unwrap();
    let other_claim = queue
        .claim("workflow-steps", Duration::from_secs(36_000))
        .await
        .unwrap()
        .unwrap();
    queue.dead_letter(&other_claim, "other").await.unwrap();
    let shutdown = spawn_runtime(runtime.clone());
    tokio::time::sleep(Duration::from_secs(1)).await;

    // The dead gauge stays at one.
    queue.dead_letter(&hung, "hung").await.unwrap();
    queue.requeue_dead_job(&other).await.unwrap();

    let outcome = tokio::time::timeout(Duration::from_secs(60), runtime.wait(&rid("hung")))
        .await
        .expect("a pass within six intervals")
        .unwrap();
    assert_eq!(outcome.termination.error.as_deref(), Some("hung"));
    let _ = shutdown.send(());
}

#[tokio::test(start_paused = true)]
async fn a_requeued_step_of_an_ended_submission_does_not_run() {
    let (queue, store, _clock) = open_queue_at(10_000).await;
    let runner = FixedRunner::new(Ok(StepOutcome::Succeed { result: Vec::new() }));
    let calls = runner.calls.clone();
    let runtime = WorkflowRuntime::builder(queue.clone(), store, runner)
        .poll_interval(Duration::from_millis(10))
        .build()
        .unwrap();
    let spec = |run_at| RunSpec {
        run_id: rid("again"),
        input: Vec::new(),
        options: RunOptions {
            run_at,
            ..Default::default()
        },
        ..Default::default()
    };
    runtime.submit(spec(None)).await.unwrap();
    let earlier = queue
        .claim("workflow-steps", Duration::from_secs(60))
        .await
        .unwrap()
        .unwrap();
    queue.dead_letter(&earlier, "hung").await.unwrap();
    assert_eq!(runtime.inner.core.reconcile_dead_steps().await.unwrap(), 1);
    // The memo sweep removes the terminal record, and the run id starts a new
    // run whose first step waits an hour.
    queue.kv_delete(&ns().run(&rid("again"))).await.unwrap();
    let later = Some(UNIX_EPOCH + Duration::from_millis(10_000 + 3_600_000));
    runtime.submit(spec(later)).await.unwrap();

    queue.requeue_dead_job(&earlier.id).await.unwrap();
    let shutdown = spawn_runtime(runtime.clone());
    let mut job = queue.view().get_job(&earlier.id).await.unwrap();
    for _ in 0..200 {
        if job.is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        job = queue.view().get_job(&earlier.id).await.unwrap();
    }
    let _ = shutdown.send(());

    // The stale job is acknowledged on its first claim.
    assert!(job.is_none(), "{job:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let status = runtime.status(&rid("again")).await.unwrap().unwrap();
    assert!(matches!(status.state, RunState::Scheduled { .. }));
}

#[tokio::test(start_paused = true)]
async fn two_concurrent_reconciliations_terminate_a_dead_step_once() {
    let (queue, store, _clock) = open_queue_at(10_000).await;
    let runtime = WorkflowRuntime::builder(queue.clone(), store, UnreachableRunner)
        .build()
        .unwrap();
    runtime
        .submit(RunSpec {
            run_id: rid("hung"),
            input: Vec::new(),
            ..Default::default()
        })
        .await
        .unwrap();
    let claim = queue
        .claim("workflow-steps", Duration::from_secs(60))
        .await
        .unwrap()
        .unwrap();
    queue.dead_letter(&claim, "hung").await.unwrap();

    let core = &runtime.inner.core;
    let (first, second) = tokio::join!(core.reconcile_dead_steps(), core.reconcile_dead_steps());

    assert_eq!(first.unwrap() + second.unwrap(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reconciliation_after_a_requeue_of_its_step_terminates_the_run_once() {
    use std::sync::atomic::AtomicBool;
    use std::sync::mpsc;

    /// Blocks the first termination that stages its effects until `go`.
    struct PauseOnce {
        paused: AtomicBool,
        reached: StdMutex<mpsc::Sender<()>>,
        go: StdMutex<mpsc::Receiver<()>>,
    }

    impl TerminalHook for PauseOnce {
        fn stage_effects(&self, _: &TerminatedRun, _: &TerminalEffects) {
            if !self.paused.swap(true, Ordering::SeqCst) {
                self.reached.lock().unwrap().send(()).unwrap();
                self.go.lock().unwrap().recv().unwrap();
            }
        }
    }

    let (queue, store, _clock) = open_queue_at(10_000).await;
    let failing = Ok(StepOutcome::Fail {
        reason: "no".to_string(),
    });
    let (runner, gate) = GatedRunner::new(failing);
    let (reached_tx, reached) = mpsc::channel();
    let (go, go_rx) = mpsc::channel();
    let hook = PauseOnce {
        paused: AtomicBool::new(false),
        reached: StdMutex::new(reached_tx),
        go: StdMutex::new(go_rx),
    };
    let runtime = WorkflowRuntime::builder(queue.clone(), store, runner)
        .poll_interval(Duration::from_millis(10))
        .terminal_hook(hook)
        .build()
        .unwrap();
    let group = runtime.group(rid("g"));
    let members = || {
        vec![GroupMember {
            key: "a".to_string(),
            input: b"a".to_vec(),
            max_attempts: None,
        }]
    };
    group
        .submit(members(), &RunOptions::default())
        .await
        .unwrap();
    let claim = queue
        .claim("workflow-steps", Duration::from_secs(60))
        .await
        .unwrap()
        .unwrap();
    queue.dead_letter(&claim, "hung").await.unwrap();

    let job = queue.view().get_job(&claim.id).await.unwrap().unwrap();
    let run_id = crate::worker::ClaimedStep::parse(&job).unwrap().run_id;

    // A pass reads the dead step and pauses in its termination. An operator
    // requeues the step, and a worker runs it before the pass commits.
    let pass = tokio::spawn({
        let runtime = runtime.clone();
        async move { runtime.inner.core.reconcile_dead_steps().await }
    });
    tokio::task::spawn_blocking(move || reached.recv().unwrap())
        .await
        .unwrap();
    queue.requeue_dead_job(&job.id).await.unwrap();
    let shutdown = spawn_runtime(runtime.clone());
    gate.claimed().await;
    go.send(()).unwrap();
    assert_eq!(pass.await.unwrap().unwrap(), 1);
    gate.release();
    for _ in 0..200 {
        let job = queue.view().get_job(&job.id).await.unwrap();
        if job.is_none_or(|job| job.status != JobStatus::Claimed) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = shutdown.send(());

    // The pass terminated the run, and the settlement of the worker found the
    // step ended.
    let outcome = runtime.wait(&run_id).await.unwrap();
    assert_eq!(outcome.termination.error.as_deref(), Some("hung"));
    let count = ns().group_count_name(&rid("g"));
    let at_zero = SettlementEffects::default().count_compare(count, 0);
    queue.commit_effects(at_zero).await.unwrap();
    group
        .submit(members(), &RunOptions::default())
        .await
        .unwrap();
    assert!(matches!(group.forget().await, Err(Error::GroupActive(_))));
}

#[tokio::test(start_paused = true)]
async fn the_dead_letter_of_a_step_job_without_its_payload_object_fails_the_run() {
    let (queue, store, _clock) = open_queue_at_with(
        1_700_000_000_000,
        fast_options().payload_offload_threshold(Some(64)),
    )
    .await;
    let runner = FixedRunner::new(Ok(StepOutcome::Succeed { result: Vec::new() }));
    let calls = runner.calls.clone();
    let runtime = WorkflowRuntime::builder(queue.clone(), store.clone(), runner)
        .poll_interval(Duration::from_millis(10))
        .build()
        .unwrap();
    let submitted = runtime
        .submit_new(RunSpec {
            run_id: rid("big"),
            input: vec![7u8; 512],
            ..Default::default()
        })
        .await
        .unwrap();
    delete_payload_objects(&store).await;

    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn({
        let runtime = runtime.clone();
        async move {
            let shutdown = async move {
                let _ = stopped.await;
            };
            runtime.run(shutdown).await
        }
    });
    let outcome = wait_for(&runtime, &rid("big")).await;

    assert_eq!(outcome.termination.status, TerminalStatus::Failed);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let job = queue.view().get_job(&submitted.job_id).await.unwrap();
    let job = job.unwrap();
    assert_eq!((job.status, job.attempts), (JobStatus::Dead, 1));
    let error = job.last_error.unwrap();
    assert!(error.contains("offloaded payload missing"), "{error}");
    // The missing object does not end the worker loops of `run`.
    assert!(!running.is_finished());
    let _ = stop.send(());
    running.await.unwrap().unwrap();
}
