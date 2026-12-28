use super::*;
use crate::runner::{
    host_retry::{RetryScheduled, RetryTime},
    restart,
    stand_in::{fixture, owner, Fixture},
    Binding, RunRecord,
};
use cortexkit_role_llm_runner::run::RunReason;
use std::path::PathBuf;

const RESET: u64 = 2_000_000;

struct Rig {
    f: Fixture,
    binding: Binding,
    session: String,
    run: String,
}

impl Rig {
    async fn new() -> Self {
        let binding = owner();
        let session = binding.session_ref().unwrap();
        let f = fixture();
        let sent = f
            .call(
                &binding,
                "session.send",
                json!({
                    "send_id":"first", "prompt":"Synthetic message",
                    "model":{"provider":"anthropic","model":"opus"}
                }),
            )
            .await
            .unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        Self {
            f,
            binding,
            session,
            run: sent["run_id"].as_str().unwrap().into(),
        }
    }

    async fn call(&self, method: &str, params: Value) -> Value {
        self.f.call(&self.binding, method, params).await.unwrap()
    }

    async fn read(&self) -> Value {
        json!({
            "run.status": self.call("run.status", json!({"run_id": self.run})).await,
            "run.result": self.call("run.result", json!({"run_id": self.run})).await,
            "session.head": self.call("session.head", json!({})).await,
            "session.send_status": self.call("session.send_status", json!({"send_id":"first"})).await,
        })
    }

    fn update_run(&self, change: impl FnOnce(&mut RunRecord)) {
        self.f
            .runner
            .store
            .write(&self.session, |tx| {
                let mut run: RunRecord = tx.run_state(&self.run)?.unwrap();
                change(&mut run);
                tx.put_run_state(&self.run, &run)
            })
            .unwrap();
    }

    fn retry(&self, reason: RunReason, status: Option<u64>) {
        self.f.runner.host_retry_scheduled(
            &self.session,
            RetryScheduled {
                when: RetryTime::After(5_000),
                attempt: 1,
                reason,
                status,
            },
        );
    }
}

fn assert_run_cause(replies: &Value, path: &str, expected: Value) {
    for op in ["run.status", "run.result"] {
        assert_eq!(
            replies[op].pointer(path),
            Some(&expected),
            "{op}: {}",
            replies[op]
        );
        assert!(replies[op].pointer("/awaits/causes").is_none());
        let other = if path == "/causes" {
            "/error/detail/causes"
        } else {
            "/causes"
        };
        assert!(replies[op].pointer(other).is_none());
    }
    assert_eq!(replies["session.head"]["last_run_causes"], expected);
    assert!(replies["session.head"]
        .pointer("/last_run_state/awaits/causes")
        .is_none());
}

fn cause(code: &str, group: &str, started: &str, values: Option<Value>) -> Value {
    let mut entry = json!({"code":code,"group":group,"module":"llm-runner","started":started});
    if let Some(values) = values {
        entry["values"] = values;
    }
    entry
}

fn remove_run_causes(replies: &mut Value) {
    for key in ["run.status", "run.result"] {
        let answer = replies[key].as_object_mut().unwrap();
        answer.remove("causes");
        if let Some(error) = answer.get_mut("error").and_then(Value::as_object_mut) {
            if let Some(detail) = error.get_mut("detail").and_then(Value::as_object_mut) {
                detail.remove("causes");
                if detail.is_empty() {
                    error.remove("detail");
                }
            }
        }
    }
    replies["session.head"]
        .as_object_mut()
        .unwrap()
        .remove("last_run_causes");
}

#[tokio::test]
async fn runner_causes_waits_use_the_plan_reset_not_the_resume_floor() {
    let rig = Rig::new().await;
    rig.update_run(|run| {
        // A stored pause written without any origin causes remains readable.
        let error = json!({"provider_code":"account_limit_exhausted", "class":"transient",
            "message":"Synthetic plan limit", "status":429,"resets_at_ms":RESET,
            "provider":"anthropic"});
        // The run-plan-reset.json example has a separate retry time 50 seconds after
        // the provider reset. Read that saved schedule rather than scheduling
        // a new attempt with this build's shorter margin.
        let mut stored = json!(restart::Restart::for_plan(
            run,
            None,
            RESET - 10_000,
            &error
        ));
        stored["plan"]["next_ms"] = json!(RESET + 50_000);
        run.restart = Some(serde_json::from_value(stored).unwrap());
    });
    let before = without_causes_for_test(rig.read()).await;
    assert_ne!(before["run.status"]["resume_not_before_ms"], RESET);
    assert!(before["run.status"]
        .pointer("/error/detail/causes")
        .is_none());
    let after = rig.read().await;
    assert_run_cause(
        &after,
        "/error/detail/causes",
        json!([cause(
            "waits_for_plan",
            "wait",
            "yes",
            Some(json!({"provider":{"id":"anthropic"},"until":RESET}))
        )]),
    );
    record_case("run-plan-reset", &after);
    let mut legacy = after;
    remove_run_causes(&mut legacy);
    assert_eq!(
        serde_json::to_vec(&legacy).unwrap(),
        serde_json::to_vec(&before).unwrap()
    );
}

#[tokio::test]
async fn runner_causes_waits_classify_only_the_recorded_retry_and_disappear() {
    let rig = Rig::new().await;
    for (reason, status, code) in [
        (RunReason::RateLimited, 429, "provider_busy"),
        (RunReason::ServerBusy, 503, "provider_busy"),
        (RunReason::ProviderRetry, 502, "provider_has_a_fault"),
    ] {
        rig.retry(reason, Some(status));
        assert_run_cause(
            &rig.read().await,
            "/causes",
            json!([cause(
                code,
                "provider",
                "yes",
                Some(json!({"provider":{"id":"anthropic"}}))
            )]),
        );
    }
    rig.retry(RunReason::ProviderRetry, None);
    assert_no_run_wait_causes(&rig.read().await);
    rig.retry(RunReason::ProviderRetry, Some(502));
    rig.f.runner.host_retry_cleared(&rig.session);
    assert_no_run_wait_causes(&rig.read().await);
    rig.retry(RunReason::ProviderRetry, Some(502));
    rig.update_run(|run| {
        run.state = "cancelled".into();
        run.ended_at = Some(1_000_001);
    });
    assert_no_run_wait_causes(&rig.read().await);
}

fn assert_no_run_wait_causes(replies: &Value) {
    for op in ["run.status", "run.result"] {
        assert!(replies[op].get("causes").is_none(), "{replies}");
        assert!(
            replies[op].pointer("/error/detail/causes").is_none(),
            "{replies}"
        );
    }
    assert!(
        replies["session.head"].get("last_run_causes").is_none(),
        "{replies}"
    );
}

#[tokio::test]
async fn runner_causes_waits_for_a_refused_account_keep_routings_origin() {
    let rig = Rig::new().await;
    let origin = json!({"code":"account_pool_waits","group":"wait","module":"router","extra":true});
    rig.update_run(|run| {
        let error = json!({"provider_code":"account_limit_exhausted", "class":"transient",
            "routing_code":"no_eligible_account", "retry_after_secs":60,
            "message":"Synthetic account refusal", "detail":{"causes":[origin]}});
        run.restart = Some(restart::Restart::for_plan(run, None, 1_000_000, &error));
    });
    assert_run_cause(
        &rig.read().await,
        "/error/detail/causes",
        json!([cause("waits_for_account", "wait", "unknown", None), origin]),
    );
}

#[tokio::test]
async fn runner_causes_waits_for_a_place_keep_routings_origin() {
    use crate::routing::{AccountPause, AccountWaitCauses, CapacityPause};
    let rig = Rig::new().await;
    let origin =
        json!({"code":"places_currently_taken","group":"wait","module":"router","extra":true});
    rig.f.runner.capacity_status(
        &rig.session,
        &rig.run,
        Some(AccountPause::Capacity(CapacityPause {
            since_ms: 1_000_000,
            resets_at_ms: RESET,
        })),
        AccountWaitCauses {
            entries: vec![origin.clone()],
            part: None,
        },
    );
    let replies = rig.read().await;
    assert_run_cause(
        &replies,
        "/causes",
        json!([cause("waits_for_place", "wait", "unknown", None), origin]),
    );
    record_case("full-place", &replies);
}

#[tokio::test]
async fn runner_causes_waits_name_routing_silence_not_refusal() {
    use crate::routing::{tests::Fake, Relay};
    use std::sync::atomic::Ordering::SeqCst;
    let rig = Rig::new().await;
    let router = Fake::new();
    let relay = Relay::new(router.clone());
    rig.f.runner.set_routing(relay.clone());
    // Resolve the router but acquire no account. A later question to that same module goes unanswered.
    *router.answer.lock().unwrap() = Err(json!({"code":"account_unservable"}));
    relay
        .select(
            &rig.session,
            &rig.run,
            "anthropic",
            "opus",
            None,
            None,
            None,
            || 1_000_000,
        )
        .await;
    router.unreachable.store(true, SeqCst);
    rig.f
        .runner
        .route_account_reply(
            &rig.session,
            &json!({"op":"account_for",
        "provider":"anthropic","model":"opus","request_id":"first-step","step":"main",
        "refusals":true,"waits_for_selection":true}),
        )
        .await;
    let expected = json!([cause(
        "part_not_answering",
        "connection",
        "unknown",
        Some(json!({"part":{"id":"router"}}))
    )]);
    assert_run_cause(&rig.read().await, "/causes", expected.clone());
    rig.f.host.push(json!({"id":"m_cut","type":"assistant","time":{"created":9000,"completed":9001},
        "finish":"error","content":[],"error":{"type":"provider.transport","message":"Synthetic transport failure"}}));
    rig.f.host.stop_turn(&rig.f.host.only());
    rig.f.observe(&rig.session).await;
    let ended = rig.read().await;
    assert_eq!(ended["run.status"]["state"], "error");
    assert_eq!(
        ended["run.status"]["error"]["provider_code"],
        "account_selection_refused"
    );
    assert_run_cause(&ended, "/error/detail/causes", expected);
}

#[tokio::test]
async fn runner_causes_waits_for_spending_keep_the_limit_strict() {
    use crate::routing::{tests::Fake, Relay};
    for card in [true, false] {
        let rig = Rig::new().await;
        let router = Fake::new();
        rig.f.runner.set_routing(Relay::new(router.clone()));
        rig.f.runner.set_resume_after_restart(true);
        let mut detail = json!({"limit":{"scope":"overall", "period":"month", "limit_nanos":80_000,
            "spent_nanos":80_000,"resets_at_ms":RESET}});
        let origin = json!({"code":"fixture_budget_limit","group":"limit","future":{"kept":true}});
        if card {
            detail["card_id"] = json!("fixture-approval-card");
            detail["causes"] = json!([origin]);
        }
        *router.answer.lock().unwrap() = Err(json!({"code":"spend_limit_reached","detail":detail}));
        let answer = rig.f.runner.route_account_reply(&rig.session, &json!({"op":"account_for",
            "provider":"anthropic","model":"opus","request_id":"first-step","step":"main","refusals":true})).await;
        assert_eq!(answer["refused"]["routing_code"], "spend_limit");
        let (case, expected) = if card {
            let mut origin = origin;
            origin["module"] = json!("router");
            (
                "open-spending-card",
                json!([
                    cause("spending_approval_pending", "wait", "unknown", None),
                    origin
                ]),
            )
        } else {
            (
                "used-up-spending-limit",
                json!([cause(
                    "spending_limit",
                    "limit",
                    "unknown",
                    Some(json!({"until":RESET}))
                )]),
            )
        };
        let replies = rig.read().await;
        assert_run_cause(&replies, "/causes", expected);
        assert!(replies["run.status"]["spend_limit"].get("causes").is_none());
        assert!(replies["run.result"]["spend_limit"].get("causes").is_none());
        assert!(replies["session.head"]["last_run_spend_limit"]
            .get("causes")
            .is_none());
        record_case(case, &replies);
    }
}

#[tokio::test]
async fn runner_causes_waits_restarting_and_non_fault_waits() {
    let rig = Rig::new().await;
    let compaction = rig
        .f
        .runner
        .report_ride_wait(&rig.session, 1_000_000, RESET);
    assert_eq!(
        rig.read().await["run.status"]["awaits"]["reason"],
        "compaction_wait"
    );
    assert_no_run_wait_causes(&rig.read().await);
    drop(compaction);
    rig.update_run(|run| run.restart = Some(restart::Restart::cut(None, None, 1_000_000)));
    assert_run_cause(
        &rig.read().await,
        "/causes",
        json!([cause("restarting", "wait", "unknown", None)]),
    );
}

pub(in crate::runner) fn record_case(name: &str, replies: &Value) {
    let mut sample = json!({
        "run.status": replies["run.status"],
        "session.send_status": replies["session.send_status"],
        "session.head": replies["session.head"],
    });
    // Session creation chooses an incarnation at random; keep the recording reproducible.
    sample["session.head"]["incarnation"] = json!("inc_00000000000000000000000000000000");
    let bytes = serde_json::to_string_pretty(&sample).unwrap() + "\n";
    let name = format!("{name}.json");
    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_CAUSES_WAITS") {
        let dir = PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), bytes).unwrap();
    } else {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../thalamus-harness-module/test-vectors/thalamus-causes-waits-v1");
        assert_eq!(std::fs::read_to_string(dir.join(name)).unwrap(), bytes);
    }
}
