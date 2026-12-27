//! One run-state model (llm-runner `run_awaits`) and held calls (`held_calls`): the run's
//! status, the session's head and the stream tell the same wait, on every harness.
use super::stand_in::{fixture_for, owner, Fixture};
use super::store::tool_call_records::{CallState, ToolCallRecord};
use super::*;
use cortexkit_role_llm_runner::{read::HeadMeta, run::RunStatus, subscribe::SubscribeEvent};
use std::sync::atomic::Ordering;

const HARNESSES: [&str; 4] = [
    host::OPENCODE2,
    host::PI,
    host::CLAUDE_CODE,
    host::ANTIGRAVITY,
];
const RECORD_DIR: &str = "THALAMUS_RECORD_HELD_CALLS_DIR";

#[tokio::test]
async fn runner_causes_waits_leave_tool_holds_to_their_own_card() {
    super::causes::with_causes_for_test(async {
        let rig = Turn::start(host::OPENCODE2).await;
        rig.dispatch("tool");
        rig.hold("tool", "needs_approval");
        let status = rig.status().await;
        assert_eq!(status["awaits"]["reason"], "tool_held");
        assert!(status.get("causes").is_none());
        assert!(status["awaits"].get("causes").is_none());
        let result = rig.ask("run.result", json!({"run_id":rig.run})).await;
        assert!(result.get("causes").is_none());
        let head = rig.ask("session.head", json!({})).await;
        assert!(head.get("last_run_causes").is_none());
    })
    .await;
}

fn prompt(harness: &str, id: &str) -> Value {
    let model = if harness == host::ANTIGRAVITY {
        json!({"provider": "google", "model": "antigravity-gemini-4-neon"})
    } else {
        json!({"provider": "anthropic", "model": "claude-opus-5"})
    };
    json!({"prompt": id, "send_id": id, "model": model})
}

struct Turn {
    f: Fixture,
    binding: Binding,
    session: String,
    run: String,
}

impl Turn {
    async fn start(harness: &'static str) -> Self {
        let f = fixture_for(harness);
        let mut binding = owner();
        binding.identity = BindIdentity::new(harness, "s1");
        let session = binding.session_ref().unwrap();
        let sent = f
            .call(&binding, "session.send", prompt(harness, "first"))
            .await
            .unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        // Pi names its run once its extension took the prompt, which the stand-in has none to
        // do; the run itself is there.
        let run = f
            .runner
            .store
            .write(&session, |tx| {
                let mut run = tx.live_runs::<RunRecord>()?.remove(0);
                run.state = "active".into();
                tx.put_run_state(&run.run_id, &run)?;
                Ok(run.run_id)
            })
            .unwrap_or_else(|error| panic!("{harness} started no run: {sent} {error}"));
        Self {
            run,
            f,
            binding,
            session,
        }
    }

    async fn ask(&self, method: &str, params: Value) -> Value {
        let call = self.f.call(&self.binding, method, params);
        // The stand-in stores OpenCode 2's rows, which the other harnesses' readers can't
        // take in. The answers under test come from the store, so those rows aren't read.
        if self.binding.harness() == host::OPENCODE2 || method == "session.send" {
            call.await
        } else {
            super::recovery_reads::LOCAL_BODIES.scope((), call).await
        }
        .unwrap()
    }

    async fn status(&self) -> Value {
        self.ask("run.status", json!({"run_id": self.run})).await
    }

    /// A call of the run goes to its provider.
    fn dispatch(&self, key: &str) {
        let record = ToolCallRecord {
            call_key: key.into(),
            tool_call_id: key.into(),
            incarnation: "this".into(),
            provider: "aft".into(),
            tool_route: None,
            tool: "bash".into(),
            schema_pin: "pin".into(),
            args_digest: "digest".into(),
            args: None,
            execution_mode: None,
            scope: "{}".into(),
            deadline_at: 1,
            state: CallState::Dispatched,
            outcome: None,
            provider_key: key.into(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: None,
        };
        assert!(self
            .f
            .runner
            .record_tool_call(&self.session, &record)
            .unwrap());
    }

    fn hold(&self, key: &str, reason: &str) {
        assert!(self
            .f
            .runner
            .hold_tool_call(&self.session, key, "this", 1, Some((reason, false)))
            .unwrap());
    }

    fn answer(&self, key: &str) {
        assert!(self
            .f
            .runner
            .settle_tool_call(
                &self.session,
                key,
                "this",
                1,
                &json!({"outcome": "completed", "result": "approved"}),
            )
            .unwrap());
    }

    /// The frames that tell of the run's waits: the stored ones, and the live ones.
    fn frames(&self, live: &mut subscribe::Subscription) -> (Vec<Value>, Vec<Value>) {
        self.f
            .runner
            .poll(live)
            .unwrap()
            .into_iter()
            .filter(|frame| {
                frame["runner_event"] == "run_status" || frame["event"]["type"] == "run_status"
            })
            .partition(|frame| frame["kind"] == "control")
    }
}

/// Every surface tells the run's state, reason and wait as `status` does.
async fn agrees(turn: &Turn, status: &Value) -> Value {
    let typed: RunStatus = serde_json::from_value(status.clone()).unwrap();
    assert!(typed.awaits_consistent(), "{status}");
    let head = turn.ask("session.head", json!({})).await;
    let _: HeadMeta = serde_json::from_value(head.clone()).unwrap();
    for member in ["state", "reason", "awaits"] {
        assert_eq!(
            head["last_run_state"].get(member),
            status.get(member),
            "{member}: {head} {status}"
        );
    }
    head
}

#[tokio::test]
async fn a_held_call_reads_the_same_on_every_surface_until_it_is_answered() {
    for harness in HARNESSES {
        a_held_call_on(harness).await;
    }
}

async fn a_held_call_on(harness: &'static str) {
    let turn = Turn::start(harness).await;
    let mut live = turn
        .f
        .runner
        .subscribe(&turn.binding, &json!({}))
        .await
        .unwrap();
    let clean = turn.status().await;
    assert!(clean.get("held_calls").is_none() && clean.get("awaits").is_none());

    turn.dispatch("m1/a");
    turn.dispatch("m1/b");
    assert_eq!(turn.status().await, clean, "a running call is no wait");
    let since = turn.f.clock.load(Ordering::SeqCst);
    turn.hold("m1/b", "consent");
    turn.f.clock.fetch_add(5, Ordering::SeqCst);
    turn.hold("m1/a", "running");
    // The next message waits for the run and is no part of its wait.
    let mut queued = prompt(harness, "second");
    queued["delivery"] = json!("queue");
    let queued = turn.ask("session.send", queued).await;

    let status = turn.status().await;
    let held = |key: &str, reason: &str, at: u64| {
        json!({"call_key": key, "tool": "bash", "provider": "aft", "reason": reason,
                "held_at_ms": at})
    };
    let both = json!([
        held("m1/b", "consent", since),
        held("m1/a", "running", since + 5)
    ]);
    let wait = json!({"party": "runner", "reason": "tool_held", "since_ms": since});
    assert_eq!(status["state"], "active", "{harness}: {status}");
    assert_eq!(status["reason"], "tool_held", "{harness}: {status}");
    assert_eq!(status["awaits"], wait, "{harness}: {status}");
    assert_eq!(status["held_calls"], both, "{harness}: {status}");
    agrees(&turn, &status).await;
    let result = turn.ask("run.result", json!({"run_id": turn.run})).await;
    assert_eq!(result["state"], "active", "{result}");
    assert!(result.get("awaits").is_none(), "{result}");
    let other = turn
        .ask("run.status", json!({"run_id": queued["run_id"]}))
        .await;
    assert!(other.get("held_calls").is_none(), "{other}");

    let (stored, shown) = turn.frames(&mut live);
    assert_eq!(stored.len(), 2, "one for each change: {stored:?}");
    for member in ["state", "reason", "awaits", "held_calls"] {
        assert_eq!(stored[1].get(member), status.get(member), "{member}");
    }
    assert_eq!(stored[1]["run_id"], turn.run);
    let typed: SubscribeEvent = serde_json::from_value(stored[1].clone()).unwrap();
    assert_eq!(typed.held_calls().unwrap().len(), 2);
    assert_eq!(shown.last().unwrap()["event"]["awaits"], wait);

    turn.answer("m1/b");
    let status = turn.status().await;
    assert_eq!(
        status["held_calls"],
        json!([held("m1/a", "running", since + 5)])
    );
    turn.answer("m1/a");
    assert_eq!(turn.status().await, clean, "the run goes on");
    agrees(&turn, &clean).await;
    let (stored, shown) = turn.frames(&mut live);
    assert_eq!(stored.len(), 2, "{stored:?}");
    assert!(stored[1].get("held_calls").is_none() && stored[1].get("awaits").is_none());
    assert_eq!(
        shown.last().unwrap()["event"],
        json!({"type": "run_status"})
    );
}

/// A call that an older build held kept no reason: it still protects its run.
#[tokio::test]
async fn a_call_held_before_its_reason_was_kept_is_listed() {
    let turn = Turn::start(host::OPENCODE2).await;
    turn.dispatch("m1/a");
    assert!(turn
        .f
        .runner
        .tool_call_held(&turn.session, "m1/a", "this", 1)
        .unwrap());
    let status = turn.status().await;
    assert_eq!(status["held_calls"][0]["reason"], "held", "{status}");
    assert_eq!(status["awaits"]["reason"], "tool_held", "{status}");
}

/// A stopped run answers no wait, and its last call is not a later run's.
#[tokio::test]
async fn a_call_still_held_when_its_run_ended_is_not_a_later_runs() {
    let turn = Turn::start(host::OPENCODE2).await;
    turn.dispatch("m1/a");
    turn.hold("m1/a", "consent");
    turn.f
        .runner
        .store
        .write(&turn.session, |tx| {
            let mut run = tx.run::<RunRecord>(&turn.run)?.unwrap();
            run.state = "interrupted".into();
            run.reason = Some("host_exited".into());
            run.ended_at = Some(1);
            tx.put_run(&turn.run, &run)?;
            tx.event(json!({"event": "run_ended", "run_id": turn.run, "state": "interrupted"}));
            Ok(())
        })
        .unwrap();
    let ended = turn.status().await;
    assert!(ended.get("held_calls").is_none(), "{ended}");
    assert!(ended.get("awaits").is_none(), "{ended}");
    let mut live = turn
        .f
        .runner
        .subscribe(&turn.binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let end = turn
        .f
        .runner
        .poll(&mut live)
        .unwrap()
        .into_iter()
        .find(|frame| frame["event"]["type"] == "run_finished")
        .unwrap();
    assert_eq!(end["reason"], ended["reason"], "{end}");

    let next = turn
        .ask("session.send", prompt(host::OPENCODE2, "second"))
        .await;
    turn.f.handover_finished(&turn.session).await;
    turn.f.observe(&turn.session).await;
    let next = turn
        .ask("run.status", json!({"run_id": next["run_id"]}))
        .await;
    assert_eq!(next["state"], "active", "{next}");
    assert!(next.get("held_calls").is_none(), "{next}");
}

/// A failed run says who has to act, with the same words on every surface, and leaves out
/// a time that has passed.
#[tokio::test]
async fn a_failed_run_tells_the_same_wait_on_every_surface() {
    let turn = Turn::start(host::OPENCODE2).await;
    let ended_at = turn.f.clock.load(Ordering::SeqCst);
    turn.f
        .runner
        .store
        .write(&turn.session, |tx| {
            let mut run = tx.run::<RunRecord>(&turn.run)?.unwrap();
            run.state = "error".into();
            run.error = Some(json!({"class": "transient", "message": "Limited.",
                "provider_code": "account_limit_exhausted", "retry_after_secs": 30.0}));
            run.ended_at = Some(ended_at);
            tx.put_run(&turn.run, &run)?;
            tx.event(json!({"event": "run_ended", "run_id": turn.run, "state": "error"}));
            Ok(())
        })
        .unwrap();
    for (passed, next) in [(0, Some(ended_at + 30_000)), (30_000, None)] {
        turn.f.clock.store(ended_at + passed, Ordering::SeqCst);
        let status = turn.status().await;
        let mut wait = json!({"party": "caller", "since_ms": ended_at});
        if let Some(next) = next {
            wait["next_ms"] = json!(next);
        }
        assert_eq!(status["awaits"], wait);
        agrees(&turn, &status).await;
        let result = turn.ask("run.result", json!({"run_id": turn.run})).await;
        assert_eq!(result["awaits"], wait);
        let mut live = turn
            .f
            .runner
            .subscribe(&turn.binding, &json!({"from": "start"}))
            .await
            .unwrap();
        let end = turn
            .f
            .runner
            .poll(&mut live)
            .unwrap()
            .into_iter()
            .find(|frame| frame["event"]["type"] == "run_finished")
            .unwrap();
        assert_eq!(end["awaits"], wait, "{end}");
        assert_eq!(end["event"]["awaits"], wait, "{end}");
    }
}

/// The answers other modules read while a call is held, as published for them.
#[tokio::test]
async fn held_call_answers_match_the_published_samples() {
    let turn = Turn::start(host::OPENCODE2).await;
    let mut live = turn
        .f
        .runner
        .subscribe(&turn.binding, &json!({}))
        .await
        .unwrap();
    turn.dispatch("msg_1/call_1");
    turn.hold("msg_1/call_1", "consent");
    let waiting = turn.status().await;
    let head = turn.ask("session.head", json!({})).await["last_run_state"].take();
    let (held, shown) = turn.frames(&mut live);
    turn.answer("msg_1/call_1");
    let answered = turn.status().await;
    let (settled, _) = turn.frames(&mut live);
    let samples = [
        ("waiting-run-status", waiting),
        ("waiting-head-last-run-state", head),
        ("waiting-control-event", held[0].clone()),
        ("waiting-display-event", shown[0].clone()),
        ("answered-run-status", answered),
        ("answered-control-event", settled[0].clone()),
    ];
    let folder = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../thalamus-harness-module/test-vectors/held-calls-v1");
    for (name, mut body) in samples {
        if body.get("run_id").is_some() {
            assert_eq!(body["run_id"], turn.run);
            body["run_id"] = json!("run_000000000000000000000001");
        }
        if body.get("cursor").is_some() {
            body["cursor"]["session"] = json!("0000000000000001");
        }
        if let Some(record) = std::env::var_os(RECORD_DIR) {
            std::fs::create_dir_all(&record).unwrap();
            let file = std::path::Path::new(&record).join(format!("{name}.json"));
            std::fs::write(file, serde_json::to_string_pretty(&body).unwrap() + "\n").unwrap();
            continue;
        }
        let sample = std::fs::read(folder.join(format!("{name}.json"))).unwrap();
        let sample: Value = serde_json::from_slice(&sample).unwrap();
        assert_eq!(body, sample, "{name}");
    }
}
