//! Spending Tracker outages under the pinned daemon, with real Striatum and Claude Code.
use super::real_approval::{released, staged_tracker, Rows, Trial};
use super::routing_rig::{lines, plan, HOST, MODEL};
use super::*;
use subc_client_rs::{CapabilityProvider, SubcConsumer};

#[path = "real_day_change.rs"]
mod day_change;

const TRACKER: &str = "astrocyte";
const UNAVAILABLE: &str = "spend_check_unavailable";
const WAIT: &str = "spend_check";
const NEW_QUESTION_MS: u64 = 60_000;
const OPEN_REQUEST_MS: u64 = 20_000;
const CASE_LIMIT: Duration = Duration::from_secs(240);
const POLL: Duration = Duration::from_millis(100);

struct Outage {
    trial: Trial,
    before: Rows,
    warm_requests: Vec<Value>,
    warm_routes: usize,
}

impl Outage {
    async fn start(label: &str, tool: bool, final_refusals: bool) -> Self {
        let trial = Trial::start_outage(label, final_refusals).await;
        Self::warmed(trial, tool).await
    }

    async fn warmed(trial: Trial, tool: bool) -> Self {
        // A separate paid turn teaches Routing that a limit is set. Its second step
        // also asks the Tracker directly, teaching the Runner the same fact.
        let warm = |method, params| {
            trial
                .rig
                .session_call_for(HOST, "outage-warmup", method, params)
        };
        let sent = warm(
            "session.send",
            json!({"send_id":"warmup", "prompt":"routing-next-turn",
            "model":{"provider":"anthropic","model":MODEL}, "plan":plan(true)}),
        )
        .await;
        let run = &sent["run_id"];
        assert!(run.is_string(), "warm-up send: {sent}");
        trial.release_tool(run, true, 1).await;
        let (asked, _) = trial
            .budget_exchange(|ask, reply| {
                ask["request"]["method"] == "budget.verdict"
                    && ask["request"]["params"]["run_id"] == *run
                    && reply["result"]["decision"] == "allow"
                    && reply["result"]["limits"] == "set"
            })
            .await;
        let hold = &asked["request"]["params"]["hold_id"];
        assert!(
            hold.is_string(),
            "warm-up did not use a Routing hold: {asked}"
        );
        let end = Instant::now() + MODULE_START;
        loop {
            let status = warm("run.status", json!({"run_id": run})).await;
            if status["state"] == "completed" {
                break;
            }
            assert!(
                Instant::now() < end && !terminal(&status),
                "warm-up: {status}"
            );
            sleep(POLL).await;
        }
        let before = trial
            .wait_rows("the unrelated paid Routing hold, released", |rows| {
                rows.holds
                    .iter()
                    .any(|row| row["hold_id"] == *hold && released(row))
            })
            .await;
        assert!(before.cards.is_empty(), "warm-up filed a card: {before:?}");
        let warm_requests = trial.requests();
        let steps: Vec<_> = warm_requests
            .iter()
            .filter(|row| row["next"] == true)
            .collect();
        assert_steps(&steps, 2);
        let warm_routes = lines(&trial.rig.root, "routing.jsonl").len();
        std::fs::write(
            trial.rig.root.join("tool-steps"),
            if tool { "1" } else { "0" },
        )
        .unwrap();
        trial.snapshot("paid warm-up finished");
        Self {
            trial,
            before,
            warm_requests,
            warm_routes,
        }
    }

    async fn send(&self, tool: bool, refuse: bool) -> Value {
        let mut params = json!({"send_id":"outage", "prompt":"routing-case-prompt",
            "model":{"provider":"anthropic","model":MODEL}, "plan":plan(tool)});
        if refuse {
            params["on_spend_limit"] = json!("refuse");
        }
        let sent = self.trial.call("session.send", params).await;
        assert!(sent["run_id"].is_string(), "outage session.send: {sent}");
        sent["run_id"].clone()
    }

    async fn status(&self, run: &Value) -> Value {
        self.trial.call("run.status", json!({"run_id":run})).await
    }

    async fn head(&self, run: &Value, status: &Value) -> Value {
        let head = self.trial.call("session.head", json!({})).await;
        eprintln!("run.status: {status}; session.head: {head}");
        let last = &head["last_run_state"];
        assert_eq!(last["run_id"], *run, "{head}");
        for field in ["state", "reason", "awaits"] {
            assert_eq!(
                last[field], status[field],
                "run.status and session.head differ in {field}"
            );
        }
        assert!(head["last_run_spend_limit"].is_null(), "{head}");
        head
    }

    async fn paused(&self, run: &Value, bounded: bool) -> Value {
        let status = self.trial.wait_status(run, "paused", |_| true).await;
        self.head(run, &status).await;
        assert_eq!(status["reason"], WAIT, "{status}");
        assert!(status["spend_limit"].is_null(), "{status}");
        let awaits = &status["awaits"];
        assert_eq!(awaits["party"], "runner", "{status}");
        assert_eq!(awaits["reason"], WAIT, "{status}");
        let since = awaits["since_ms"].as_u64().expect("wait start");
        if bounded {
            assert_eq!(status["deadline_ms"], since + NEW_QUESTION_MS, "{status}");
        } else {
            assert!(status["deadline_ms"].is_null(), "{status}");
        }
        assert_eq!(status["deadline_ms"], awaits["deadline_ms"], "{status}");
        self.trial.snapshot("while the spending check is paused");
        status
    }

    async fn expired(&self, run: &Value, pause: &Value, sent: usize) {
        let status = self.trial.wait_status(run, "error", |_| true).await;
        let head = self.head(run, &status).await;
        let deadline = pause["deadline_ms"].as_u64().unwrap();
        let ended = status["awaits"]["since_ms"].as_u64().expect("run end time");
        assert!(ended >= deadline, "expired before {deadline}: {status}");
        assert_eq!(status["awaits"]["party"], "caller", "{status}");
        assert_eq!(status["error"]["provider_code"], UNAVAILABLE, "{status}");
        assert_eq!(
            head["last_run_error"]["provider_code"], UNAVAILABLE,
            "{head}"
        );
        self.requests(sent);
    }

    fn requests(&self, sent: usize) {
        let all = self.trial.requests();
        assert!(
            all.starts_with(&self.warm_requests),
            "changed earlier requests: {all:?}"
        );
        // Count every message reaching the mock after the warm-up, even a request
        // without the turn prompt or a request using an unexpected key.
        let during: Vec<_> = all[self.warm_requests.len()..].iter().collect();
        assert_steps(&during, sent);
        assert!(
            during
                .iter()
                .all(|row| row["main"] == true && row["next"] == false),
            "{all:?}"
        );
    }

    fn new_holds<'a>(&self, rows: &'a Rows) -> Vec<&'a Value> {
        rows.holds
            .iter()
            .filter(|row| {
                !self
                    .before
                    .holds
                    .iter()
                    .any(|prior| prior["hold_id"] == row["hold_id"])
            })
            .collect()
    }

    fn no_new_rows(&self) {
        let rows = self.trial.rows();
        assert!(
            rows.cards.is_empty() && self.new_holds(&rows).is_empty(),
            "{rows:?}"
        );
    }

    async fn one_hold(&self, prior: Option<&Value>, returned: bool) -> Value {
        let rows = self
            .trial
            .wait_rows("the turn's hold", |rows| {
                self.new_holds(rows)
                    .iter()
                    .any(|row| released(row) == returned)
            })
            .await;
        assert!(rows.cards.is_empty(), "{rows:?}");
        let grants = self.new_holds(&rows);
        let placements: Vec<_> = grants
            .iter()
            .filter(|row| row["placement"] == row["grant_request"])
            .collect();
        assert_eq!(placements.len(), 1, "{rows:?}");
        let id = &placements[0]["hold_id"];
        assert!(id.is_string(), "{rows:?}");
        if let Some(prior) = prior {
            assert_eq!(id, prior, "the resumed turn changed holds: {rows:?}");
        }
        assert!(
            grants
                .iter()
                .all(|row| row["hold_id"] == *id && released(row) == returned),
            "{rows:?}"
        );
        id.clone()
    }

    async fn model_reaches(&self, run: &Value, count: usize) {
        let end = Instant::now() + MODULE_START;
        loop {
            let rows = self.trial.requests();
            if rows.len() >= self.warm_requests.len() + count {
                self.requests(count);
                return;
            }
            if Instant::now() >= end {
                self.trial.snapshot("model request did not arrive");
                let status = self.status(run).await;
                let head = self.trial.call("session.head", json!({})).await;
                eprintln!("run.status: {status}; session.head: {head}");
                panic!(
                    "model did not receive {count} turn requests: {rows:?}\n{}",
                    logs(&self.trial.rig.root)
                );
            }
            sleep(POLL).await;
        }
    }

    async fn completed(&self, run: &Value, sent: usize) -> Value {
        // Poll the model before reading the Runner again; a read might wake a stuck run.
        self.model_reaches(run, sent).await;
        let status = self.trial.wait_status(run, "completed", |_| true).await;
        self.head(run, &status).await;
        self.requests(sent);
        status
    }

    async fn route_words(&self, enabled: bool) {
        let end = Instant::now() + Duration::from_secs(10);
        let calls = loop {
            let calls: Vec<_> = lines(&self.trial.rig.root, "routing.jsonl")
                .into_iter()
                .skip(self.warm_routes)
                .filter(|line| {
                    serde_json::from_str::<Value>(line["request"].as_str().unwrap()).unwrap()
                        ["params"]["model"]
                        == MODEL
                })
                .collect();
            if !calls.is_empty() {
                break calls;
            }
            assert!(Instant::now() < end, "no paid route was recorded");
            sleep(POLL).await;
        };
        for call in &calls {
            let words = call["consumer_capabilities"]
                .as_array()
                .expect("bind words");
            for name in ["spend-check-wait/v1", "account-final-on-resume/v1"] {
                assert_eq!(words.contains(&json!(name)), enabled, "{call}");
            }
            assert!(!words.contains(&json!("spending-unsettled/v1")), "{call}");
        }
    }

    fn tracker_process(&self) -> Option<ProcessIdentity> {
        let exe = staged_tracker();
        processes_running(&exe)
            .into_iter()
            .find_map(|(id, parent)| (parent == self.trial.rig.daemon_pid()).then_some(id))
    }

    async fn tracker_state(&self, running: bool) {
        let connection = self.trial.rig.root.join("runtime/subc-connection.json");
        let client = SubcConsumer::connect(&connection, Default::default())
            .await
            .unwrap();
        let end = Instant::now() + Duration::from_secs(10);
        loop {
            let provider = client.find_provider("budget-limits-known/v1").await;
            let wanted = match &provider {
                Ok(CapabilityProvider::Running(owner)) => running && owner == TRACKER,
                Ok(CapabilityProvider::Away(owners)) => {
                    !running && owners.iter().any(|(owner, _)| owner == TRACKER)
                }
                _ => false,
            };
            if wanted {
                eprintln!("Tracker catalog: {provider:?}");
                return;
            }
            assert!(
                Instant::now() < end,
                "wanted Tracker running={running} (never disabled): {provider:?}\n{}",
                logs(&self.trial.rig.root)
            );
            sleep(POLL).await;
        }
    }

    async fn stop_tracker(&self) {
        let process = self
            .tracker_process()
            .expect("Tracker process before the outage");
        let stop =
            json!({"op":"supervisor.stop_for_update","module_id":TRACKER,"within_ms":10_000});
        let result = request_within(
            &mut self.trial.rig.control().await,
            1,
            stop,
            Duration::from_secs(15),
        )
        .await;
        eprintln!("stop Tracker for update: {result:?}");
        result.unwrap();
        let end = Instant::now() + Duration::from_secs(10);
        while !proven_gone(&process) {
            assert!(Instant::now() < end, "Tracker was not stopped: {process:?}");
            sleep(POLL).await;
        }
        self.tracker_state(false).await;
    }

    async fn start_tracker(&self) {
        let result = request(
            &mut self.trial.rig.control().await,
            1,
            json!({"op":"supervisor.set_enabled","module_id":TRACKER,"enabled":true}),
        )
        .await;
        eprintln!("bring Tracker back: {result:?}");
        result.unwrap();
    }
}

fn assert_steps(rows: &[&Value], count: usize) {
    assert_eq!(rows.len(), count, "model requests: {rows:?}");
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row["key"], "initial", "model requests: {rows:?}");
        assert_eq!(row["turn_tool_results"], index, "model requests: {rows:?}");
    }
}

fn terminal(status: &Value) -> bool {
    matches!(
        status["state"].as_str(),
        Some("completed" | "error" | "interrupted")
    )
}

async fn first_question(restart_runner: bool) {
    let label = if restart_runner {
        "outage-restart-runner"
    } else {
        "outage-first-question"
    };
    let outage = Outage::start(label, false, true).await;
    outage.stop_tracker().await;
    let run = outage.send(false, false).await;
    let paused = outage.paused(&run, true).await;
    outage.requests(0);
    outage.no_new_rows();
    outage.route_words(true).await;
    if restart_runner {
        let before = outage.trial.rig.module().await;
        assert!(signal_process(&before, KILL).unwrap());
        let after = outage.trial.rig.module_other_than(Some(&before)).await;
        outage.trial.rig.wait_for_module_hello().await;
        eprintln!("Runner restarted from {before:?} to {after:?}");
        let restored = outage.paused(&run, true).await;
        assert_eq!(
            restored["awaits"], paused["awaits"],
            "restart moved the wait's start or deadline"
        );
        outage.requests(0);
        outage.no_new_rows();
    }
    outage.start_tracker().await;
    outage.completed(&run, 1).await;
    outage.one_hold(None, true).await;
    outage
        .trial
        .snapshot("recovered first question with its one released hold");
}

#[tokio::test]
#[ignore = "needs Linux x64, Spending Tracker, Routing, pinned daemon and Claude Code"]
async fn first_question_waits_and_resumes_once() {
    timeout(CASE_LIMIT, first_question(false))
        .await
        .expect("first-question trial exceeded its time budget");
}

#[tokio::test]
#[ignore = "needs Linux x64, Spending Tracker, Routing, pinned daemon and Claude Code"]
async fn runner_restart_preserves_the_first_questions_deadline() {
    timeout(CASE_LIMIT, first_question(true))
        .await
        .expect("Runner restart trial exceeded its time budget");
}

#[tokio::test]
#[ignore = "needs Linux x64, Spending Tracker, Routing, pinned daemon and Claude Code"]
async fn first_question_expires_without_a_request_card_or_hold() {
    timeout(CASE_LIMIT, async {
        let outage = Outage::start("outage-first-question-expires", false, true).await;
        outage.stop_tracker().await;
        let run = outage.send(false, false).await;
        let paused = outage.paused(&run, true).await;
        outage.requests(0);
        outage.no_new_rows();
        outage.expired(&run, &paused, 0).await;
        outage.start_tracker().await;
        outage.tracker_state(true).await;
        outage.expired(&run, &paused, 0).await;
        outage.no_new_rows();
        outage
            .trial
            .snapshot("expired first question after Tracker returned");
    })
    .await
    .expect("first-question expiry trial exceeded its time budget");
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum HeldCase {
    Short,
    Long,
    Refuse,
}

async fn held_step(case: HeldCase) {
    let outage = Outage::start(&format!("outage-held-{case:?}"), true, true).await;
    let refuses = case == HeldCase::Refuse;
    let run = outage.send(true, refuses).await;
    outage.trial.wait_step_usage(&run, 1).await;
    outage.requests(1);
    let hold = outage.one_hold(None, false).await;
    outage.stop_tracker().await;
    outage.trial.release_tool(&run, false, 1).await;
    let paused = outage.paused(&run, refuses).await;
    outage.requests(1);
    outage.one_hold(Some(&hold), false).await;
    if refuses {
        outage.expired(&run, &paused, 1).await;
        // The first release is tried while the Tracker is still away. Read the
        // persisted retry time before starting the Tracker, then watch its rows.
        let retry = outage.trial.release_retry_due(&hold).await;
        eprintln!("release retry scheduled for {hold} at {retry}");
        outage.start_tracker().await;
        outage.tracker_state(true).await;
        outage.expired(&run, &paused, 1).await;
        while thalamus_harness_module::now().0 < retry {
            sleep(POLL).await;
        }
    } else {
        let since = paused["awaits"]["since_ms"].as_u64().unwrap();
        if case == HeldCase::Long {
            // Watch the run through the end of the gateway's retention window.
            // Passing that window must not end the run or send the kept step.
            while thalamus_harness_module::now().0 <= since + OPEN_REQUEST_MS {
                let status = outage.status(&run).await;
                assert_eq!(status["state"], "paused", "{status}");
                assert_eq!(status["awaits"], paused["awaits"], "{status}");
                outage.requests(1);
                sleep(POLL).await;
            }
        }
        outage.start_tracker().await;
        outage.model_reaches(&run, 2).await;
        if case == HeldCase::Short {
            assert!(
                thalamus_harness_module::now().0 < since + OPEN_REQUEST_MS,
                "the short-outage request did not reach the model in its original gateway window"
            );
        }
        outage.completed(&run, 2).await;
        let (ask, _) = outage
            .trial
            .budget_exchange(|ask, reply| {
                ask["request"]["method"] == "budget.verdict"
                    && ask["request"]["params"]["run_id"] == run
                    && ask["request"]["params"]["hold_id"] == hold
                    && reply["result"]["decision"] == "allow"
            })
            .await;
        assert!(ask["request"]["params"]["request_id"].is_string(), "{ask}");
    }
    outage.one_hold(Some(&hold), true).await;
    outage
        .trial
        .snapshot("after the held-step outage and release");
}

#[tokio::test]
#[ignore = "needs Linux x64, Spending Tracker, Routing, pinned daemon and Claude Code"]
async fn held_step_resumes_inside_the_open_gateway_request() {
    timeout(CASE_LIMIT, held_step(HeldCase::Short))
        .await
        .expect("short held-step trial exceeded its time budget");
}

#[tokio::test]
#[ignore = "needs Linux x64, Spending Tracker, Routing, pinned daemon and Claude Code"]
async fn held_step_resumes_after_the_gateway_request_ends() {
    timeout(CASE_LIMIT, held_step(HeldCase::Long))
        .await
        .expect("long held-step trial exceeded its time budget");
}

#[tokio::test]
#[ignore = "needs Linux x64, Spending Tracker, Routing, pinned daemon and Claude Code"]
async fn held_step_with_refuse_expires_but_keeps_its_first_step() {
    timeout(CASE_LIMIT, held_step(HeldCase::Refuse))
        .await
        .expect("held-step refuse trial exceeded its time budget");
}

#[tokio::test]
#[ignore = "needs Linux x64, Spending Tracker, Routing, pinned daemon and Claude Code"]
async fn wait_switch_alone_uses_the_released_routing_behavior() {
    timeout(CASE_LIMIT, async {
        let outage = Outage::start("outage-legacy-route", false, false).await;
        outage.stop_tracker().await;
        let run = outage.send(false, false).await;
        outage.route_words(false).await;
        outage.completed(&run, 1).await;
        outage.route_words(false).await;
        outage.no_new_rows();
        outage.start_tracker().await;
        outage.tracker_state(true).await;
        outage.requests(1);
        outage.no_new_rows();
        outage
            .trial
            .snapshot("released behavior with neither route word");
    })
    .await
    .expect("route-word control exceeded its time budget");
}

#[tokio::test]
#[ignore = "needs Linux x64, Spending Tracker, Routing, pinned daemon and Claude Code"]
async fn tracker_process_crash_recovers_the_paid_turn() {
    timeout(CASE_LIMIT, async {
        let outage = Outage::start("outage-tracker-crash", true, true).await;
        let run = outage.send(true, false).await;
        outage.trial.wait_step_usage(&run, 1).await;
        outage.requests(1);
        let hold = outage.one_hold(None, false).await;
        let before = outage
            .tracker_process()
            .expect("Tracker process before the crash");
        assert!(signal_process(&before, KILL).unwrap());
        let end = Instant::now() + MODULE_START;
        while !proven_gone(&before) {
            assert!(
                Instant::now() < end,
                "killed Tracker did not exit: {before:?}"
            );
            sleep(POLL).await;
        }
        outage.trial.release_tool(&run, false, 1).await;
        let after = loop {
            if let Some(after) = outage.tracker_process().filter(|after| *after != before) {
                break after;
            }
            assert!(
                Instant::now() < end,
                "daemon did not replace the killed Tracker\n{}",
                logs(&outage.trial.rig.root)
            );
            sleep(POLL).await;
        };
        eprintln!("Tracker restarted from {before:?} to {after:?}");
        outage.tracker_state(true).await;
        outage.completed(&run, 2).await;
        outage.one_hold(Some(&hold), true).await;
        outage
            .trial
            .snapshot("after the daemon replaced the killed Tracker");
    })
    .await
    .expect("Tracker crash trial exceeded its time budget");
}
