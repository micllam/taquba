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
        .submit(RunSpec {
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
            .kv_get(&step_kv_key(&rid("hung")))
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
    queue.kv_delete(&run_kv_key(&rid("hung"))).await.unwrap();
    let again = runtime
        .submit(RunSpec {
            run_id: rid("hung"),
            input: Vec::new(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(again.newly_submitted);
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
        .submit(RunSpec {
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
