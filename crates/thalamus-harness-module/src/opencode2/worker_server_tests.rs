use super::*;
use crate::opencode2::endpoint::test_steps::StepExchange;
use futures_util::future::join_all;
use std::path::Path;
use std::time::{Duration, Instant};
use subc_protocol::scope::ScopeKind;
use thalamus_holder::record::{self, Absence, ExitReason, HolderRecord};

const WORKERS: &str = "opencode2-workers";
const BURST: usize = 20;

async fn dual_rig(label: &str) -> Rig {
    Rig::start_configured_host(
        label,
        None,
        Default::default(),
        false,
        None,
        (None, None),
        |_, config| config.worker_server = true,
    )
    .await
}

fn head_binding(rig: &Rig) -> super::super::Binding {
    let mut binding = rig.binding("ses_dual_head");
    binding.stamp.as_mut().unwrap().kind = ScopeKind::Head;
    binding
}

fn worker_record(root: &Path) -> Option<HolderRecord> {
    record::read_record(&record::record_path(
        &thalamus_holder::holders_dir(root),
        WORKERS,
    ))
    .unwrap()
}

fn assert_unchanged(before: &HolderRecord, after: &HolderRecord) {
    assert_eq!(
        before.holder, after.holder,
        "{} replaced its holder",
        before.host_id
    );
    assert_eq!(
        before.host, after.host,
        "{} replaced its server",
        before.host_id
    );
    assert_eq!(before.control_endpoint, after.control_endpoint);
    let identity = &after.host.as_ref().unwrap().identity;
    assert_eq!(
        thalamus_harness::process_identity::read_identity(identity.pid)
            .unwrap()
            .as_ref(),
        Some(identity),
        "{} server is not running",
        after.host_id
    );
}

fn assert_separate(heads: &HolderRecord, workers: &HolderRecord) {
    assert_ne!(
        heads.host.as_ref().unwrap().identity.pid,
        workers.host.as_ref().unwrap().identity.pid
    );
    assert_ne!(heads.holder.identity.pid, workers.holder.identity.pid);
    assert_ne!(heads.control_endpoint, workers.control_endpoint);
}

fn send(prompt: &str, id: &str) -> Value {
    json!({"prompt": prompt, "send_id": id, "model": model(),
        "plan": plan(&["aft", "prefrontal-core"]), "generation": {"max_output_tokens": 4000}})
}

fn completed(status: &Value) {
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status["reason"].is_null(), "{status}");
}

async fn assert_active(rig: &Rig, binding: &super::super::Binding, run: &Value) {
    let status = rig
        .call(binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(status["state"], "active", "{status}");
}

fn model_requests(captures: &[Value], marker: &str) -> usize {
    captures
        .iter()
        .filter(|request| request["body"].to_string().contains(marker))
        .count()
}

fn assert_answered(step: &StepExchange) {
    assert_eq!(step.status, hyper::StatusCode::OK, "{step:?}");
    assert!(step.managed && step.refusal.is_none(), "{step:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_worker_burst_keeps_head_exchanges_on_their_own_endpoint() {
    let rig = dual_rig("real-opencode2-worker-burst").await;
    let head = head_binding(&rig);
    completed(&rig.turn(&head, send("Warm up the head.", "warm")).await);
    assert!(
        worker_record(&rig.root).is_none(),
        "the workers server starts on demand"
    );
    let head_native = native_of(&rig, &head);
    let heads_record = held_record(&rig);
    let steps = rig.running.watch_step_endpoints_for_test();

    let workers: Vec<_> = (0..BURST)
        .map(|i| rig.binding(&format!("ses_dual_worker_{i:02}")))
        .collect();
    let prompt = |i: usize| format!("LOAD_TURN burst worker {i:02}");
    let overlap = async {
        // Delay only the first provider reply of two burst runs, so their overlap with
        // the head does not depend on how quickly the other worker runs finish.
        let sent = join_all(workers[..2].iter().enumerate().map(|(i, binding)| {
            started(
                &rig,
                binding,
                send(&format!("STALL_TURN {}", prompt(i)), "burst"),
            )
        }))
        .await;
        wait_until("both overlapping workers must reach the model", || {
            let captures = rig.captures();
            (0..2).all(|i| model_requests(&captures, &prompt(i)) > 0)
        })
        .await;
        for (binding, run) in workers.iter().zip(&sent) {
            assert_active(&rig, binding, run).await;
        }
        assert_separate(
            &heads_record,
            &worker_record(&rig.root).expect("the workers holder"),
        );

        let start = Instant::now();
        completed(
            &rig.turn(&head, send("Take a turn during the burst.", "overlap"))
                .await,
        );
        let finish = Instant::now();
        for (binding, run) in workers.iter().zip(&sent) {
            assert_active(&rig, binding, run).await;
        }
        assert!(
            steps.heads.snapshot().iter().any(|step| {
                step.session == head_native && step.started >= start && step.finished <= finish
            }),
            "no head exchange started and finished within the workers' active interval"
        );
        join_all(
            workers
                .iter()
                .zip(&sent)
                .map(|(binding, run)| settle(&rig.runner, binding, run, 120)),
        )
        .await
    };
    let other_turns = join_all(
        workers
            .iter()
            .enumerate()
            .skip(2)
            .map(|(i, binding)| rig.turn(binding, send(&prompt(i), "burst"))),
    );
    let (overlapping, others) = tokio::join!(overlap, other_turns);
    for status in overlapping.iter().chain(&others) {
        completed(status);
    }

    let head_steps = steps.heads.snapshot();
    for step in &head_steps {
        assert_eq!(
            step.session, head_native,
            "worker step reached the heads endpoint: {step:?}"
        );
        assert_answered(step);
        println!(
            "OPENCODE2_HEAD_EXCHANGE duration_us={}",
            (step.finished - step.started).as_micros()
        );
    }
    let worker_steps = steps.workers.snapshot();
    let worker_natives: Vec<_> = workers
        .iter()
        .map(|binding| native_of(&rig, binding))
        .collect();
    for step in &worker_steps {
        assert!(
            worker_natives.contains(&step.session),
            "unexpected session on workers endpoint: {step:?}"
        );
        assert_answered(step);
    }
    for native in &worker_natives {
        let answered = worker_steps
            .iter()
            .filter(|step| step.session == *native)
            .count();
        assert_eq!(answered, 7, "{native}: six tool steps and one final reply");
    }
    println!(
        "OPENCODE2_WORKER_BURST runs={BURST} worker_exchanges={} worker_exchanges_on_heads=0",
        worker_steps.len()
    );

    let workers_record = worker_record(&rig.root).unwrap();
    rig.running
        .host()
        .set_workers_idle_for_test(Duration::from_millis(250));
    wait_until("the idle workers holder did not stop", || {
        worker_record(&rig.root).is_some_and(|record| record::absence(&record) == Absence::Gone)
    })
    .await;
    let stopped = worker_record(&rig.root).unwrap();
    assert_eq!(stopped.holder, workers_record.holder);
    assert_eq!(stopped.exit_reason, Some(ExitReason::Stopped));
    assert_unchanged(&heads_record, &held_record(&rig));

    // Leave the replacement running long enough to inspect it after the follow-up.
    rig.running
        .host()
        .set_workers_idle_for_test(Duration::from_secs(60));
    completed(
        &rig.turn(
            &workers[0],
            json!({"prompt":"After idle stop.", "send_id":"wake"}),
        )
        .await,
    );
    let restarted = worker_record(&rig.root).unwrap();
    assert_ne!(restarted.holder.identity, stopped.holder.identity);
    assert_ne!(
        restarted.host.as_ref().unwrap().identity,
        stopped.host.as_ref().unwrap().identity
    );
    assert_eq!(native_of(&rig, &workers[0]), worker_natives[0]);
    let worker_steps = steps.workers.snapshot();
    let last = worker_steps.last().unwrap();
    assert_eq!(last.session, worker_natives[0]);
    assert_answered(last);
    assert_eq!(steps.heads.snapshot().len(), head_steps.len());
    assert_unchanged(&heads_record, &held_record(&rig));
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_both_held_servers_finish_their_in_flight_turns_after_restart() {
    let rig = dual_rig("real-opencode2-two-held-servers").await;
    let head = head_binding(&rig);
    let worker = rig.binding("ses_dual_worker");
    let (head_warm, worker_warm) = tokio::join!(
        rig.turn(&head, send("Warm up the head.", "warm")),
        rig.turn(&worker, send("Warm up the worker.", "warm")),
    );
    completed(&head_warm);
    completed(&worker_warm);

    // The first request stalls, then asks for an absent tool. The same turn must
    // make its next model request and finish with the reopened module attached.
    let head_prompt = "STALL_TURN ABSENT_TOOL_PROBE held head";
    let worker_prompt = "STALL_TURN ABSENT_TOOL_PROBE held worker";
    let (head_run, worker_run) = tokio::join!(
        started(
            &rig,
            &head,
            json!({"prompt": head_prompt, "send_id": "held"})
        ),
        started(
            &rig,
            &worker,
            json!({"prompt": worker_prompt, "send_id": "held"})
        ),
    );
    wait_until("both held turns must reach the model", || {
        let captures = rig.captures();
        [head_prompt, worker_prompt]
            .iter()
            .all(|prompt| model_requests(&captures, prompt) > 0)
    })
    .await;
    assert_active(&rig, &head, &head_run).await;
    assert_active(&rig, &worker, &worker_run).await;
    let heads_before = held_record(&rig);
    let workers_before = worker_record(&rig.root).unwrap();
    assert_separate(&heads_before, &workers_before);

    let epoch = rig.store.epoch();
    let root = rig.root.clone();
    let (rig, reached) = rig
        .reopened_after(None, Duration::ZERO, |port| {
            let captures = captures_at(port);
            assert_eq!(model_requests(&captures, head_prompt), 1);
            assert_eq!(model_requests(&captures, worker_prompt), 1);
            let heads_path =
                record::record_path(&thalamus_holder::holders_dir(&root), &heads_before.host_id);
            assert_unchanged(
                &heads_before,
                &record::read_record(&heads_path).unwrap().unwrap(),
            );
            assert_unchanged(&workers_before, &worker_record(&root).unwrap());
        })
        .await;
    reached.unwrap_or_else(|error| panic!("the held heads server was not adopted: {error}"));
    assert!(rig.store.epoch() > epoch, "the store was not reopened");

    // These are the pre-restart run ids, not ids from a replay of either send.
    let (head_status, worker_status) = tokio::join!(
        settle(&rig.runner, &head, &head_run, 90),
        settle(&rig.runner, &worker, &worker_run, 90),
    );
    completed(&head_status);
    completed(&worker_status);
    let captures = rig.captures();
    assert_eq!(model_requests(&captures, head_prompt), 2);
    assert_eq!(model_requests(&captures, worker_prompt), 2);
    for (before, after) in [
        (heads_before, held_record(&rig)),
        (workers_before, worker_record(&rig.root).unwrap()),
    ] {
        assert_unchanged(&before, &after);
        assert_eq!(
            after.highest_generation, rig.generation,
            "{} did not attach",
            after.host_id
        );
        assert!(after.highest_generation > before.highest_generation);
    }
    rig.running.shutdown().await;
}
