use super::{
    echo_call_reply, model, named_reply, plan, real_claude_version, received, settle, Rig, Routed,
};
use crate::claude_code::{gateway::tests::TWO, process::earlier_launch};
use crate::compaction::client::{Error as CatalogError, Transport};
use crate::payer::Payer;
use crate::runner::{
    effort_catalog::{tests::Fusiform, Catalog, PricingCatalog},
    Binding, RunRecord,
};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};
use thalamus_harness::process_identity::{proven_gone, ProcessIdentity};
use tokio::sync::{Notify, Semaphore};

const FINAL_ANSWER: &str = "The paused step finished after the spending limit lifted.";
const FINAL_REQUEST: &str = "req_spend_resumed";

#[derive(Default)]
struct ModelCatalog {
    model_facts: Fusiform,
    prices: PricingCatalog,
}

#[async_trait::async_trait]
impl Transport for ModelCatalog {
    async fn request(&self, body: Vec<u8>, budget: Duration) -> Result<Vec<u8>, CatalogError> {
        // Run startup also reads model capabilities, with a different timeout from pricing.
        let ask: Value = serde_json::from_slice(&body).unwrap();
        if ask["arguments"]["fact_prefixes"] == json!(["rate."]) {
            self.prices.request(body, budget).await
        } else {
            self.model_facts.request(body, budget).await
        }
    }
}

struct Paused {
    owner: Binding,
    session: String,
    run: Value,
    folder: PathBuf,
    process: ProcessIdentity,
    admission: String,
    requests: usize,
}

fn calls(routed: &Routed, method: &str) -> Vec<Value> {
    routed
        .fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, op, _)| op == method)
        .map(|(_, _, body)| body.clone())
        .collect()
}

async fn wait_for<T>(why: &str, mut check: impl FnMut() -> Option<T>) -> T {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if let Some(result) = check() {
                return result;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{why}"))
}

fn run_events(rig: &Rig, session: &str, run: &Value) -> Vec<Value> {
    rig.runner
        .store
        .events_after(session, None, 1000)
        .unwrap()
        .into_iter()
        .map(|(_, event)| event)
        .filter(|event| {
            (event["run_id"] == *run
                && matches!(event["event"].as_str(), Some("run_started" | "run_ended")))
                || (event["event"]["run_id"] == *run && event["event"]["type"] == "run_paused")
        })
        .collect()
}

async fn pause(rig: &Rig, routed: &Routed, name: &str, hold_id: &str) -> Paused {
    let owner = rig.binding(name);
    let session = owner.session_ref().unwrap();
    let requests = received(routed).len() + 1;
    let verdicts = calls(routed, "budget.verdict").len();
    let account_asks = routed.asked();
    let tool = format!("toolu_{name}");
    let message = format!("msg_{name}");
    // Let journal intake record the predecessor before echo's result starts the next step.
    let gate = Arc::new(Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    *routed.fake.answer.lock().unwrap() = Ok(json!({
        "account": {"account_id": "acct-2", "credential_id": TWO},
        "reason": {"decision_id": name},
        "budget_hold": {"hold_id": hold_id, "expires_at_ms": rig.runner.now() + 300_000}
    }));
    routed.answer([echo_call_reply(&message, &tool)]);
    let run = rig
        .start_run(
            &owner,
            json!({
                "prompt": format!("{name}: call echo then report the result"),
                "send_id": name, "model": model(), "plan": plan()
            }),
        )
        .await;
    let run_id = run.as_str().unwrap();
    wait_for(
        "Claude Code did not write the first held step while echo was running",
        || {
            rig.runner
                .store
                .snapshot(&session, |tx| tx.previous_held_step(run_id, 2))
                .unwrap()
        },
    )
    .await;
    assert_eq!(
        received(routed).len(),
        requests,
        "one step spends the routing reservation"
    );
    assert_eq!(calls(routed, "budget.verdict").len(), verdicts);
    let stored: RunRecord = rig
        .runner
        .store
        .snapshot(&session, |tx| tx.run_state(run_id))
        .unwrap()
        .unwrap();
    let hold = stored
        .budget_hold
        .expect("routing placed a hold on the run");
    assert_eq!(hold.hold_id, hold_id);
    assert!(routed.fake.account_requests()[account_asks..]
        .iter()
        .any(|ask| ask["admission_id"] == hold.admission_id));
    let native = rig
        .runner
        .session(&session)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    let folder = rig.root.join("claude-code/sessions").join(native);
    let process = earlier_launch(&folder)
        .unwrap()
        .expect("Claude Code launched");
    assert!(
        !proven_gone(&process),
        "Claude Code is still running its tool"
    );

    let detail = json!({"limit": {"scope": "overall", "period": "month",
        "limit_nanos": 80_000, "spent_nanos": 80_000, "resets_at_ms": rig.runner.now() + 120_000},
        "card_id": "card-a"});
    let mut pending = detail.clone();
    pending["decision"] = json!("pending");
    *routed.fake.verdict_reply.lock().unwrap() = Ok(pending);
    gate.add_permits(1);

    let status = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let status = rig.call(&owner, "run.status", json!({"run_id": run})).await;
            if status["state"] != "active" {
                break status;
            }
            assert_eq!(received(routed).len(), requests,
                "the step at the limit reached the model; last run.status: {status}; verdicts: {:?}",
                calls(routed, "budget.verdict"));
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("Claude Code did not pause after the tool result");
    let asked = calls(routed, "budget.verdict");
    println!(
        "{name} run.status {run}: {status}; budget.verdict: {:?}",
        &asked[verdicts..]
    );
    for event in run_events(rig, &session, &run) {
        println!("{name} event: {event}");
    }
    assert_eq!(status["state"], "paused", "{status}");
    assert_eq!(status["reason"], "spend_limit", "{status}");
    assert_eq!(status["spend_limit"], detail, "{status}");
    assert_eq!(asked.len(), verdicts + 1, "{asked:?}");
    assert_eq!(asked[verdicts]["hold_id"], hold_id);
    assert_eq!(asked[verdicts]["credential_id"], TWO);
    assert!(asked[verdicts]["est_cost_nanos"].as_u64().unwrap() > 0);
    wait_for(
        "the session's Claude Code survived the spending pause",
        || proven_gone(&process).then_some(()),
    )
    .await;
    let status = rig.call(&owner, "run.status", json!({"run_id": run})).await;
    println!(
        "{name} run.status after Claude Code pid {} exited: {status}",
        process.pid
    );
    assert_eq!(
        status["state"], "paused",
        "the process exit must not end the run: {status}"
    );
    assert_eq!(status["spend_limit"], detail);
    assert_eq!(
        received(routed).len(),
        requests,
        "the paused step must not reach the model"
    );
    assert_eq!(earlier_launch(&folder).unwrap().as_ref(), Some(&process));
    let events = run_events(rig, &session, &run);
    assert!(
        events
            .iter()
            .any(|e| e["event"]["type"] == "run_paused" && e["event"]["spend_limit"] == detail),
        "{events:?}"
    );
    assert!(
        !events.iter().any(|e| e["event"] == "run_ended"),
        "{events:?}"
    );
    Paused {
        owner,
        session,
        run,
        folder,
        process,
        admission: hold.admission_id,
        requests,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Linux, the default or rollback Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_spend_limit_pauses_then_resumes_or_cancels() {
    let version = real_claude_version();
    assert!(
        matches!(
            version,
            crate::claude_code::process::PINNED_VERSION | "2.1.356"
        ),
        "needs the default or rollback Claude Code, got {version}"
    );
    let rig = Rig::start("cc-spend-limit").await;
    let routed = rig.route_through_gateway().await;
    let payer = Payer::open(&rig.root, None).unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    rig.runner
        .set_effort_catalog(Catalog::new(Arc::new(ModelCatalog::default())));
    let relay = rig.runner.store.routing.read().unwrap().clone().unwrap();
    rig.runner.start_budget_release_worker(relay);
    *routed.fake.budget_release_reply.lock().unwrap() = Ok(json!({"released": true}));

    let paused = pause(&rig, &routed, "cc-resume", "hold-resume").await;
    let [denied]: [Value; 1] = calls(&routed, "budget.verdict").try_into().unwrap();
    let mut reply = named_reply("msg_spend_resumed", FINAL_ANSWER);
    reply.headers.push(("request-id", FINAL_REQUEST.to_owned()));
    routed.answer([reply]);
    // Keep the process alive at the model boundary while reading its actual launch argv.
    let headers = Arc::new(Notify::new());
    *routed.upstream.headers_held.lock().unwrap() = Some(headers.clone());
    *routed.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision": "allow"}));
    rig.runner.schedule_spend_reask(&paused.session).unwrap();

    let sent = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let sent = received(&routed);
            if sent.len() > paused.requests {
                break sent;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    let sent = match sent {
        Ok(sent) => sent,
        Err(_) => {
            let status = rig
                .call(&paused.owner, "run.status", json!({"run_id": paused.run}))
                .await;
            panic!("the paused step did not reach the model; run.status {}: {status}; budget.verdict: {:?}; events: {:?}; launch: {:?}",
                paused.run, calls(&routed, "budget.verdict"), run_events(&rig, &paused.session, &paused.run), earlier_launch(&paused.folder));
        }
    };
    assert_eq!(
        calls(&routed, "budget.verdict"),
        [denied.clone(), denied.clone()]
    );
    assert_eq!(
        sent.len(),
        paused.requests + 1,
        "exactly one request resumes the run"
    );
    assert!(
        sent[paused.requests]["messages"]
            .to_string()
            .contains("echo: hi"),
        "the resumed step must carry the first step's tool result: {}",
        sent[paused.requests]["messages"]
    );
    let resumed = earlier_launch(&paused.folder).unwrap().unwrap();
    assert_ne!(resumed, paused.process);
    assert!(!proven_gone(&resumed));
    let cmdline = std::fs::read(format!("/proc/{}/cmdline", resumed.pid)).unwrap();
    let native = paused.folder.file_name().unwrap().as_encoded_bytes();
    assert!(
        cmdline
            .split(|b| *b == 0)
            .collect::<Vec<_>>()
            .windows(2)
            .any(|args| args == [b"--resume".as_slice(), native]),
        "the new process must resume the same Claude Code session"
    );
    println!("resume: budget.verdict re-asked {denied}; pid {} launched with --resume {}; requests {} -> {}",
        resumed.pid, String::from_utf8_lossy(native), paused.requests, sent.len());
    let stored: RunRecord = rig
        .runner
        .store
        .snapshot(&paused.session, |tx| {
            tx.run_state(paused.run.as_str().unwrap())
        })
        .unwrap()
        .unwrap();
    let checks = serde_json::to_value(stored.spend_checks).unwrap();
    let placements = checks["claude_placements"].as_object().unwrap();
    assert_eq!(placements.len(), 1, "{placements:?}");
    let (token, placement) = placements.iter().next().unwrap();
    assert_eq!(placement["admission_id"], paused.admission);
    assert_eq!(placement["credential_id"], TWO);
    headers.notify_one();

    let done = settle(&rig.runner, &paused.owner, &paused.run, 60).await;
    println!("resume run.status {}: {done}", paused.run);
    let events = run_events(&rig, &paused.session, &paused.run);
    for event in &events {
        println!("resume event: {event}");
    }
    assert_eq!(done["state"], "completed", "{done}");
    assert_eq!(
        events.iter().filter(|e| e["event"] == "run_ended").count(),
        1,
        "{events:?}"
    );
    assert!(
        events
            .iter()
            .any(|e| e["event"] == "run_ended" && e["state"] == "completed"),
        "{events:?}"
    );
    let result = rig
        .call(&paused.owner, "run.result", json!({"run_id": paused.run}))
        .await;
    println!("resume run.result: {result}");
    assert_eq!(result["run_id"], paused.run);
    assert_eq!(result["final_message"]["text"], FINAL_ANSWER);
    assert_eq!(
        received(&routed).len(),
        paused.requests + 1,
        "no repeat of the resumed request"
    );

    // The resumed request's id becomes its own step_ref, distinguishing it from the
    // first step on the same hold. For Claude Code, admission_id requires a match on
    // the billing report's step token, so checking the row tests that the token arrived.
    let rows = wait_for("the resumed step did not appear in the payer store", || {
        let rows: Vec<Option<String>> = payer.store().with_read(|c| {
            c.prepare("SELECT admission_id FROM payer_record WHERE request_kind='main' AND step_ref=?1")?
                .query_map([FINAL_REQUEST], |r| r.get(0))?.collect()
        }).unwrap();
        (!rows.is_empty()).then_some(rows)
    }).await;
    println!("resume payer row {FINAL_REQUEST}: admission_id {rows:?}, matched step token {token}");
    assert_eq!(rows, [Some(paused.admission)]);

    let cancelled = pause(&rig, &routed, "cc-cancel", "hold-cancel").await;
    let verdicts = calls(&routed, "budget.verdict");
    assert!(!calls(&routed, "budget.release")
        .iter()
        .any(|call| call["hold_id"] == "hold-cancel"));
    let ack = rig
        .call(
            &cancelled.owner,
            "run.cancel",
            json!({"run_id": cancelled.run}),
        )
        .await;
    assert_eq!(ack, "ack");
    let done = settle(&rig.runner, &cancelled.owner, &cancelled.run, 60).await;
    println!("cancel run.status {}: {done}", cancelled.run);
    let events = run_events(&rig, &cancelled.session, &cancelled.run);
    for event in &events {
        println!("cancel event: {event}");
    }
    assert_eq!(done["state"], "cancelled", "{done}");
    assert!(done.get("spend_limit").is_none(), "{done}");
    assert!(
        events
            .iter()
            .any(|e| e["event"] == "run_ended" && e["state"] == "cancelled"),
        "{events:?}"
    );
    *routed.fake.verdict_reply.lock().unwrap() = Ok(json!({"decision": "allow"}));
    assert_eq!(
        rig.runner.schedule_spend_reask(&cancelled.session).unwrap(),
        None
    );
    let released = wait_for(
        "cancelling the paused run did not release its budget hold",
        || {
            calls(&routed, "budget.release")
                .into_iter()
                .find(|call| call["hold_id"] == "hold-cancel")
        },
    )
    .await;
    println!("cancel budget.release: {released}");
    assert_eq!(
        calls(&routed, "budget.verdict"),
        verdicts,
        "cancellation must prevent a re-ask"
    );
    assert_eq!(
        received(&routed).len(),
        cancelled.requests,
        "cancellation must not forward the paused step"
    );
    assert_eq!(
        earlier_launch(&cancelled.folder).unwrap().as_ref(),
        Some(&cancelled.process),
        "cancellation must not relaunch the session"
    );
}
