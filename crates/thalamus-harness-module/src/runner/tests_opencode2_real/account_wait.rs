//! Runs on a real OpenCode 2 server whose requests' accounts routing chooses, through a
//! stand-in for the Anthropic auth plugin ([`AUTH_STAND_IN`]) that does what the real one
//! does with the routing accessor: it asks for an account once per model request and,
//! given none, keeps its own choice and sends anyway. So a routing refusal doesn't stop
//! such a plugin's request, and whatever ends the run afterwards is not the refusal's
//! doing: the run's error stays the host's. Two things explain a run's end and turn its
//! error into an account wait: a usage limit the plugin reports for the account routing
//! chose (its `exhausted` report), and a refusal told to a plugin that asked for
//! refusals (`refusals: true`), which then sends nothing.
//!
//! With `THALAMUS_ACCOUNT_WAIT_RECORD_DIR` set (a folder relative to the repository root),
//! the limit run's `session.head`, `run.status` and `session.send_status` are written
//! there for the apps' sample set, with the test's scratch folder replaced by `/scratch`.
use super::*;
use std::time::Duration;

/// The stand-in auth plugin, loaded into the shared server the way the real auth plugins
/// are. Before each primary request of the probe provider it asks the routing accessor
/// for an account and logs the answer to `seen.jsonl` in the folder
/// `THALAMUS_TEST_ACCOUNT_WAIT` names; given none it sends on its own choice, as the real
/// plugin does. With `THALAMUS_TEST_ASKS_REFUSALS` set it asks with `refusals: true`, and
/// told of a refusal it fails the request without sending it. On a 429 it reports the account routing chose as `exhausted`, with the
/// reset time `THALAMUS_TEST_RESETS_AT` names. It turns OpenCode's retries off, so a
/// failed request ends its turn at once rather than after a backoff. With
/// `THALAMUS_TEST_SELECTION_WAIT` set it also asks with `waits_for_selection: true`, and
/// told routing didn't answer (`account_selection_unavailable`) it waits the seconds it
/// was told and asks again, sending nothing meanwhile. With `THALAMUS_TEST_THROW` set it
/// throws an error with that message from its request hook instead, as an auth plugin
/// does when its own cap ends its wait for an account.
const AUTH_STAND_IN: &str = r#"import { appendFileSync } from "node:fs";
import { join } from "node:path";

const folder = process.env.THALAMUS_TEST_ACCOUNT_WAIT;
const waits = process.env.THALAMUS_TEST_CAPACITY_WAIT === "1";
const waitsForSelection = process.env.THALAMUS_TEST_SELECTION_WAIT === "1";
const handleFor = (session) => globalThis[Symbol.for("cortexkit.routing")]?.(session);
const chosen = new Map();
const log = (line) => appendFileSync(join(folder, "seen.jsonl"), `${JSON.stringify(line)}\n`);

export default {
  id: "account-wait-auth-stand-in",
  async setup(ctx) {
    if (!folder) return;
    await ctx.session.hook("http.request", async (draft) => {
      if (draft.kind !== "primary") return;
      if (process.env.THALAMUS_TEST_THROW) throw new Error(process.env.THALAMUS_TEST_THROW);
      const handle = handleFor(draft.sessionID);
      if (!handle) return;
      const request = { provider: draft.model.providerID, modelId: draft.model.id };
      if (process.env.THALAMUS_TEST_ASKS_REFUSALS) request.refusals = true;
      if (waitsForSelection) request.waits_for_selection = true;
      if (waits) {
        request.waits_for_capacity = true;
        // The capacity rig needs routing to answer after a choice was already handed out.
        if (chosen.has(draft.sessionID)) request.mode = "continue";
      }
      let choice;
      while ((choice = await handle.accountFor(request))?.refused) {
        log({ session: draft.sessionID, kind: "refused", refused: choice.refused });
        if (waitsForSelection && choice.refused.routing_code === "account_selection_unavailable") {
          await new Promise((resolve) => setTimeout(resolve, choice.refused.retry_after_secs * 1000));
          continue;
        }
        if (!waits || choice.refused.code !== "concurrency_full") {
          throw new Error(`ROUTING_REFUSED ${choice.refused.code}`);
        }
        await new Promise((resolve) => setTimeout(resolve, Math.max(0, choice.refused.resets_at_ms - Date.now())));
      }
      if (waits && choice) draft.request.headers.set("x-probe-account", choice.account_id);
      chosen.set(draft.sessionID, choice);
      log({ session: draft.sessionID, kind: "choice", choice });
    }, { providerID: "probe" });
    await ctx.session.hook("http.response", async (event) => {
      if (event.kind !== "primary" || event.response.status !== 429) return;
      const choice = chosen.get(event.sessionID);
      const handle = handleFor(event.sessionID);
      if (!handle || !choice) return;
      const report = { account_id: choice.account_id, credential_id: choice.credential_id,
        outcome: "exhausted", window: "5h", resets_at: Number(process.env.THALAMUS_TEST_RESETS_AT) };
      handle.report(report);
      log({ session: event.sessionID, kind: "exhausted", report });
    }, { providerID: "probe" });
    await ctx.session.hook("retry", async (input) => {
      input.decision = { retry: false };
    }, { providerID: "probe" });
  },
};
"#;

/// The reset time the stand-in plugin's `exhausted` report names.
const RESETS_AT: u64 = 4_102_444_800_000;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_plan_pause_keeps_the_next_start_behind_a_refused_retry() {
    let (rig, fake, folder) = routed_rig_asking("real-opencode2-retry-queue", true, false).await;
    rig.runner.set_plan_pauses(true);
    *fake.answer.lock().unwrap() = Err(json!({"code":"account_pool_reserve_limited",
        "detail":{"retry_after_s":90}}));
    let mut binding = rig.binding("ses_pausequeue01");
    binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    let run = rig
        .start_run_within(&binding, send("First request", "first", true), 30)
        .await;
    let pause = async |attempts: usize| {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let status = rig
                    .call(&binding, "run.status", json!({"run_id": run}))
                    .await;
                assert!(
                    matches!(status["state"].as_str(), Some("active" | "paused")),
                    "{status}"
                );
                if status["state"] == "paused" && seen(&folder).len() >= attempts {
                    assert_eq!(status["reason"], "account_limit");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("the same turn must pause again");
    };
    pause(1).await;
    rig.call(
        &binding,
        "session.send",
        json!({"send_id":"behind", "prompt":"Second request",
        "delivery":["tool_result", "idle_start"]}),
    )
    .await;
    rig.runner.advance_clock_for_test(91_000);
    rig.runner.sweep().await;
    pause(2).await;
    let behind = rig
        .call(&binding, "session.send_status", json!({"send_id":"behind"}))
        .await;
    assert_eq!(behind["state"], "pending", "{behind}");
    assert!(rig.captures().is_empty());
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_plan_pause_resumes_the_request_after_a_tool() {
    // Shown when the test fails: whether the plugin's report came, and what became of it.
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_test_writer()
        .try_init();
    let reset = (crate::now().0 + 300_000).to_string();
    let (rig, _, folder) = routed_rig_with(
        "real-opencode2-plan-pause",
        false,
        false,
        &[("THALAMUS_TEST_RESETS_AT", &reset)],
    )
    .await;
    rig.runner.set_plan_pauses(true);
    let mut binding = rig.binding("ses_planpause001");
    binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    let run = rig
        .start_run_within(&binding, send("PLAN_PAUSE_TURN", "plan-wait", true), 30)
        .await;
    let paused = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let status = rig
                .call(&binding, "run.status", json!({"run_id":run}))
                .await;
            if status["state"] != "active" {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("OpenCode did not report the refusal");
    assert_eq!(paused["state"], "paused", "{paused}\n{:#?}", seen(&folder));
    assert_eq!(paused["reason"], "account_limit");
    let request_messages = || {
        rig.captures()
            .into_iter()
            .map(|mut capture| capture["body"]["messages"].take())
            .filter(|messages| messages.to_string().contains("call_plan_pause"))
            .collect::<Vec<_>>()
    };
    let before = request_messages();
    assert_eq!(before.len(), 1, "{before:?}");
    assert!(before[0].to_string().contains("PROBE_PLAN"));
    rig.runner.advance_clock_for_test(301_000);
    rig.runner.sweep().await;
    let done = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let status = rig
                .call(&binding, "run.status", json!({"run_id":run}))
                .await;
            if !matches!(status["state"].as_str(), Some("active" | "paused")) {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("OpenCode did not continue the waiting run");
    assert_eq!(done["state"], "completed", "{done}");
    let after = request_messages();
    assert_eq!(after, [before[0].clone(), before[0].clone()]);
    let page = rig
        .call(&binding, "session.read", json!({}))
        .await
        .to_string();
    assert!(!page.contains("PROBE_USAGE_LIMIT"), "{page}");
    assert_eq!(
        page.matches("The same answer continued on OpenCode.")
            .count(),
        1,
        "{page}"
    );
    rig.running.shutdown().await;
}

/// A rig whose server loads [`AUTH_STAND_IN`], with a stand-in router answering
/// `route.account_for`.
async fn routed_rig(label: &str) -> (Rig, Arc<crate::routing::tests::Fake>, std::path::PathBuf) {
    routed_rig_asking(label, false, false).await
}

/// [`routed_rig`], where `refusals` has the stand-in plugin ask to be told of a refusal.
async fn routed_rig_asking(
    label: &str,
    refusals: bool,
    waits: bool,
) -> (Rig, Arc<crate::routing::tests::Fake>, std::path::PathBuf) {
    routed_rig_with(label, refusals, waits, &[]).await
}

/// [`routed_rig_asking`], with `extra` set in the server's environment for the stand-in
/// plugin: `THALAMUS_TEST_SELECTION_WAIT` has it wait and ask again while routing doesn't
/// answer, `THALAMUS_TEST_THROW` has it throw that message instead of asking.
async fn routed_rig_with(
    label: &str,
    refusals: bool,
    waits: bool,
    extra: &[(&str, &str)],
) -> (Rig, Arc<crate::routing::tests::Fake>, std::path::PathBuf) {
    let folder = crate::tests::scratch::scratch(&format!("{label}-auth"));
    let plugin = folder.join("plugin");
    std::fs::create_dir_all(&plugin).unwrap();
    std::fs::write(
        plugin.join("package.json"),
        r#"{"name": "account-wait-auth-stand-in", "private": true, "type": "module", "main": "./index.mjs"}"#,
    )
    .unwrap();
    std::fs::write(plugin.join("index.mjs"), AUTH_STAND_IN).unwrap();
    let mut env = std::collections::BTreeMap::from([
        (
            "THALAMUS_TEST_ACCOUNT_WAIT".to_owned(),
            folder.to_string_lossy().into_owned(),
        ),
        ("THALAMUS_TEST_RESETS_AT".to_owned(), RESETS_AT.to_string()),
    ]);
    if refusals {
        env.insert("THALAMUS_TEST_ASKS_REFUSALS".to_owned(), "1".to_owned());
    }
    if waits {
        env.insert("THALAMUS_TEST_CAPACITY_WAIT".to_owned(), "1".to_owned());
    }
    for (name, value) in extra {
        env.insert((*name).to_owned(), (*value).to_owned());
    }
    let hosts = crate::opencode2::Hosts {
        plugins: vec![plugin],
        env,
        ..Default::default()
    };
    let rig = Rig::start_hosting(label, None, hosts).await;
    let fake = crate::routing::tests::Fake::new();
    rig.runner
        .set_routing(crate::routing::Relay::new(fake.clone()));
    (rig, fake, folder)
}

/// What the stand-in plugin logged, one line each.
fn seen(folder: &std::path::Path) -> Vec<Value> {
    std::fs::read_to_string(folder.join("seen.jsonl"))
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn send(prompt: &str, send_id: &str, first: bool) -> Value {
    let mut send = json!({"prompt": prompt, "send_id": send_id, "model": model()});
    if first {
        send["plan"] = plan(&["aft", "prefrontal-core"]);
    }
    send
}

/// Writes `value` as `<name>.json` into the record folder, when one is named.
fn record(root: &std::path::Path, name: &str, value: &Value) {
    let Some(dir) = std::env::var_os("THALAMUS_ACCOUNT_WAIT_RECORD_DIR") else {
        return;
    };
    let text = serde_json::to_string_pretty(value)
        .unwrap()
        .replace(root.to_str().unwrap(), "/scratch");
    for private in ["/home/", "/Users/", "@"] {
        assert!(!text.contains(private), "{name} holds {private}: {text}");
    }
    let dir = std::path::PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("../..")
    .join(dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(format!("{name}.json")), text + "\n").unwrap();
}

/// Routing refuses the request an account; the plugin sends on its own choice, and the
/// model answers. The run completes, with no error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_refused_request_sent_on_the_plugins_own_account_completes() {
    let (rig, fake, folder) = routed_rig("real-opencode2-refused-answered").await;
    *fake.answer.lock().unwrap() = Err(json!({"code": "account_pool_exhausted",
        "detail": {"reset_at_ms": RESETS_AT}}));
    let binding = rig.binding("ses_waitanswered1");
    let status = rig
        .turn(&binding, send("Say hello.", "answered", true))
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status.get("error").is_none(), "{status}");
    let seen = seen(&folder);
    assert!(
        seen.iter()
            .any(|line| line["kind"] == "choice" && line["choice"].is_null()),
        "the plugin was never refused an account: {seen:?}"
    );
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert!(head.get("last_run_error").is_none(), "{head}");
    rig.running.shutdown().await;
}

/// Routing refuses the request an account; the plugin sends on its own choice, and the
/// provider fails on its side (a 500). The refusal is not why the run ended, so the run's
/// error is the host's, untouched, and carries no account code: reading it as an account
/// wait would hold the work for hours over a provider fault.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_refused_request_that_then_fails_keeps_the_hosts_error() {
    let (rig, fake, folder) = routed_rig("real-opencode2-refused-broken").await;
    *fake.answer.lock().unwrap() = Err(json!({"code": "account_pool_exhausted",
        "detail": {"reset_at_ms": RESETS_AT}}));
    let binding = rig.binding("ses_waitbroken01");
    let status = rig
        .turn(&binding, send("BREAK_TURN now.", "broken", true))
        .await;
    assert_eq!(status["state"], "error", "{status}");
    let error = &status["error"];
    assert!(
        !error["provider_code"]
            .as_str()
            .unwrap()
            .starts_with("account_"),
        "a provider fault reads as an account wait: {status}"
    );
    assert!(error.get("routing_code").is_none(), "{status}");
    assert!(
        error["message"]
            .as_str()
            .unwrap()
            .contains("PROBE_SERVER_BROKE"),
        "{status}"
    );
    let seen = seen(&folder);
    assert!(
        seen.iter()
            .any(|line| line["kind"] == "choice" && line["choice"].is_null()),
        "the plugin was never refused an account: {seen:?}"
    );
    rig.running.shutdown().await;
}

/// Routing refuses the request an account, and the plugin asked to be told: it gets the
/// refusal with the contract's code, routing's own code and routing's time to ask again,
/// and sends nothing. The model is never asked, and the run ends as an account wait built
/// from routing's answer, never from the text the plugin failed its request with: its
/// wait is routing's, and routing's time is not the provider's reset, so the run error
/// carries no `resets_at_ms`. The head says the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_refusal_told_to_the_plugin_sends_nothing_and_ends_as_an_account_wait() {
    let (rig, fake, folder) = routed_rig_asking("real-opencode2-refusal-told", true, false).await;
    *fake.answer.lock().unwrap() = Err(json!({"code": "account_pool_exhausted",
        "detail": {"retry_after_s": 90, "reset_at_ms": RESETS_AT}}));
    let binding = rig.binding("ses_waitrefused01");
    let before = rig.runner.now();
    let status = rig
        .turn(&binding, send("WITHHELD_TURN now.", "told", true))
        .await;
    assert_eq!(status["state"], "error", "{status}");
    // The real server may take several seconds to reach the account question.
    let wait = status["error"]["retry_after_secs"].as_f64().unwrap();
    let remaining = |now| RESETS_AT.saturating_sub(now).div_ceil(1000) as f64;
    assert_eq!(wait.fract(), 0.0);
    assert!(
        (remaining(rig.runner.now())..=remaining(before)).contains(&wait),
        "{status}"
    );
    assert_eq!(
        status["error"],
        json!({"class": "transient",
            "message": "the account's usage limit is reached; continue the work once it resets",
            "provider_code": "account_limit_exhausted",
            "routing_code": "account_pool_exhausted", "retry_after_secs": wait,
            "detail": {"causes": [{"code": "plan_used_up", "group": "limit",
                "module": "llm-runner", "started": "unknown",
                "values": {"provider": {"id": "probe"}}}]}}),
        "{status}"
    );
    let seen = seen(&folder);
    assert!(
        seen.iter().any(|line| line["kind"] == "refused"
            && line["refused"]
                == json!({"code": "account_limit_exhausted",
                    "routing_code": "account_pool_exhausted", "resets_at_ms": RESETS_AT})),
        "the plugin was told of no refusal: {seen:?}"
    );
    assert!(
        !seen.iter().any(|line| line["kind"] == "choice"),
        "the plugin went on to send: {seen:?}"
    );
    assert!(
        !rig.captures()
            .iter()
            .any(|request| request["body"].to_string().contains("WITHHELD_TURN")),
        "the refused request reached the model"
    );
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(
        head["last_run_error"],
        json!({"class": "transient", "retry_after_secs": wait,
            "provider_code": "account_limit_exhausted"}),
        "the head names another ending than the run's own status: {head}, after {status}"
    );
    rig.running.shutdown().await;
}

/// Routing chooses the account; the provider answers 429 and the plugin reports the
/// account `exhausted` for the run's held admission, with its reset time and its `5h`
/// window. The run ends on that 429, and its error says the account's usage limit is
/// reached, with the report's reset time and the window as `five_hour`, never OpenCode's
/// rate-limit text. The head says the same.
/// The head's daemon stamp also reaches the declaring router on the account question.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_run_ending_on_a_reported_limit_ends_as_an_account_wait() {
    let (rig, fake, folder) = routed_rig("real-opencode2-reported-limit").await;
    *fake.capabilities.lock().unwrap() = Some(["account_head_turn".into()].into());
    let mut binding = rig.binding("ses_waitlimit001");
    binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    let status = rig
        .turn(
            &binding,
            send("LIMIT_TURN please.", "limit-with-reset", true),
        )
        .await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"],
        json!({"class": "transient",
            "message": "the account's usage limit is reached; continue the work once it resets",
            "provider_code": "account_limit_exhausted", "resets_at_ms": RESETS_AT,
            "limit_window": "five_hour",
            "detail": {"causes": [{"code": "plan_used_up", "group": "limit",
                "module": "llm-runner", "started": "yes",
                "values": {"provider": {"id": "probe"}, "until": RESETS_AT,
                    "window": "five_hour"}}]}}),
        "{status}"
    );
    let seen = seen(&folder);
    assert!(
        seen.iter().any(|line| line["kind"] == "exhausted"),
        "the plugin reported no limit: {seen:?}"
    );
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(
        head["last_run_error"],
        json!({"class": "transient", "resets_at_ms": RESETS_AT,
            "provider_code": "account_limit_exhausted", "limit_window": "five_hour"}),
        "{head}"
    );
    let send_status = rig
        .call(
            &binding,
            "session.send_status",
            json!({"send_id": "limit-with-reset"}),
        )
        .await;
    assert_eq!(send_status["state"], "finished", "{send_status}");
    {
        let calls = fake.calls.lock().unwrap();
        let questions: Vec<_> = calls
            .iter()
            .filter(|(_, method, _)| method == "route.account_for")
            .collect();
        assert!(!questions.is_empty(), "the real host never asked routing");
        for (_, _, body) in questions {
            assert_eq!(body["head_turn"], true, "{body}");
        }
    }
    record(&rig.root, "opencode2-limit-with-reset-run-status", &status);
    record(&rig.root, "opencode2-limit-with-reset-session-head", &head);
    record(
        &rig.root,
        "opencode2-limit-with-reset-session-send-status",
        &send_status,
    );
    rig.running.shutdown().await;
}

/// The fixture's fixed replay clock is not the real host's clock. Keep the refusal
/// unchanged except for the reset instant, set when routing actually refuses the ask.
fn capacity_refusal_in(delay_ms: u64) -> Value {
    let mut sample = crate::routing::tests::capacity_refusal_sample();
    sample["detail"]["reset_at_ms"] = json!(crate::now().0 + delay_ms);
    sample
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.3.2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_routing_capacity_wait_resumes_the_same_run_on_its_account() {
    let recording = crate::opencode2::retry_observation::start().await;
    let (rig, fake, folder) = routed_rig_asking("real-opencode2-capacity-wait", true, true).await;
    let account =
        json!({"account":{"account_id":"probe-account","credential_id":"probe-credential"}});
    let initial = account.clone();
    *fake.answer.lock().unwrap() = Ok(account);
    fake.account_script.lock().unwrap().extend([
        Box::new(move || Ok(initial)) as crate::routing::tests::AccountAnswer,
        Box::new(|| Err(capacity_refusal_in(6_000))),
    ]);
    let binding = rig.binding("ses_capacity_wait");
    let send = send(
        "TOOL_TURN then SLOW_STREAM the answer.",
        "capacity-wait",
        true,
    );
    let run = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let reply = rig.call(&binding, "session.send", send.clone()).await;
            if let Some(run) = reply.get("run_id").filter(|run| run.is_string()) {
                break run.clone();
            }
            assert_eq!(reply["state"], "pending", "{reply}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the run started");
    let paused = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let status = rig
                .call(&binding, "run.status", json!({"run_id":run}))
                .await;
            if status["state"] == "paused" {
                break status;
            }
            assert_eq!(
                status["state"], "active",
                "the run ended instead of waiting: {status}"
            );
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("the run reported its capacity pause");
    let reset = paused["awaits"]["next_ms"]
        .as_u64()
        .expect("a future reset time");
    assert_eq!(paused["reason"], "concurrency_full", "{paused}");
    assert_eq!(paused["awaits"]["party"], "runner", "{paused}");
    let model_requests = || {
        rig.captures()
            .into_iter()
            .filter(|request| {
                request["body"]
                    .to_string()
                    .contains("TOOL_TURN then SLOW_STREAM")
                    && request["headers"]["x-probe-account"] == "probe-account"
            })
            .count()
    };
    assert_eq!(
        model_requests(),
        1,
        "the second provider request is held until the reset"
    );

    let resumed = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if model_requests() == 2 {
                break rig
                    .call(&binding, "run.status", json!({"run_id":run}))
                    .await;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("the same run reached the model a second time on the held account");
    assert_eq!(resumed["state"], "active", "{resumed}");
    assert!(resumed.get("awaits").is_none(), "{resumed}");
    let finished = settle(&rig.runner, &binding, &run, 30).await;
    assert_eq!(finished["state"], "completed", "{finished}");

    let events = seen(&folder);
    assert_eq!(
        events
            .iter()
            .map(|event| event["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["choice", "refused", "choice"],
        "{events:?}"
    );
    assert_eq!(events[0]["choice"], events[2]["choice"], "{events:?}");
    assert_eq!(
        events[1]["refused"],
        json!({"code":"concurrency_full","routing_code":"no_route","resets_at_ms":reset})
    );
    let native = native_of(&rig, &binding);
    let rows = recording.rows(&native);
    let bodies = |kind| {
        rows.iter()
            .filter(|row| row["kind"] == kind)
            .collect::<Vec<_>>()
    };
    let asks = bodies("routing_ask");
    let replies = bodies("routing_reply");
    assert_eq!(asks.len(), 3, "{rows:?}");
    assert_eq!(replies.len(), 3, "{rows:?}");
    assert_eq!(asks[1]["body"]["waits_for_capacity"], true);
    assert_ne!(asks[1]["body"]["request_id"], asks[2]["body"]["request_id"]);
    assert!(
        asks[2]["at_ms"].as_u64().unwrap() >= reset,
        "the plugin re-asked too soon: {rows:?}"
    );
    let routing_questions: Vec<_> = fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, method, _)| method == "route.account_for")
        .map(|(_, _, body)| body.clone())
        .collect();
    assert_eq!(routing_questions.len(), 3);
    let mut first = routing_questions[1].clone();
    let mut repeated = routing_questions[2].clone();
    let first_admission = first["admission_id"].take();
    let new_admission = repeated["admission_id"].take();
    assert_ne!(first_admission, new_admission);
    assert_eq!(
        first, repeated,
        "a new admission asks for the same model request"
    );
    if std::env::var_os("THALAMUS_ROUTING_CAPACITY_RECORD").is_some() {
        for (name, body) in [
            ("accessor.request", &asks[1]["body"]),
            ("accessor.reply", &replies[1]["body"]),
            ("route.account_for.request", &routing_questions[1]),
            ("route.account_for.re-ask", &routing_questions[2]),
            ("run.status.paused", &paused),
        ] {
            let text = body.to_string();
            for private in ["/home/", "/Users/", "@", "Bearer ", "api_key"] {
                assert!(!text.contains(private), "{name} holds {private}");
            }
            println!("ROUTING_CAPACITY_SAMPLE {name} {text}");
        }
    }
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.3.2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_routing_capacity_without_opt_in_still_ends_final() {
    let (rig, fake, folder) =
        routed_rig_asking("real-opencode2-capacity-legacy", true, false).await;
    *fake.answer.lock().unwrap() = Err(capacity_refusal_in(60_000));
    let binding = rig.binding("ses_capacity_legacy");
    let status = rig
        .turn_within(
            &binding,
            send("WITHHELD_CAPACITY_TURN now.", "capacity-legacy", true),
            30,
        )
        .await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"]["provider_code"], "account_selection_final",
        "{status}"
    );
    let events = seen(&folder);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(
        events[0]["refused"]["code"], "account_selection_final",
        "{events:?}"
    );
    assert!(!rig.captures().iter().any(|request| request["body"]
        .to_string()
        .contains("WITHHELD_CAPACITY_TURN")));
    rig.running.shutdown().await;
}

/// Routing doesn't answer the first model request of a run that holds no account yet.
/// A plugin that waits is told so, with 1 s and then 2 s to wait, and sends nothing on a
/// login of its own meanwhile; the head shows the run active and waiting on routing. Once
/// routing answers, the request goes out on routing's account and the run completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_routing_silence_holds_the_first_request_until_routing_answers() {
    use crate::runner::test_account_wait_samples::{Recorder, State};
    use std::sync::atomic::Ordering::Relaxed;
    let (rig, fake, folder) = routed_rig_with(
        "real-opencode2-selection-wait",
        true,
        false,
        &[("THALAMUS_TEST_SELECTION_WAIT", "1")],
    )
    .await;
    fake.unreachable.store(true, Relaxed);
    let binding = rig.binding("ses_waitselect01");
    let recorder = Recorder::subscribe(&rig.runner, &binding, &rig.root).await;
    let answer = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while seen(&folder)
            .iter()
            .filter(|line| line["kind"] == "refused")
            .count()
            < 2
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the plugin was never told to wait twice: {:?}",
                seen(&folder)
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let head = rig.call(&binding, "session.head", json!({})).await;
        assert_eq!(head["last_run_state"]["state"], "active", "{head}");
        assert_eq!(
            head["last_run_state"]["awaits"]["reason"], "account_selection_unavailable",
            "{head}"
        );
        assert!(
            !rig.captures()
                .iter()
                .any(|request| request["body"].to_string().contains("SILENT_ROUTING")),
            "the request went out before routing answered"
        );
        if let Some(recorder) = recorder {
            recorder.record(State::WaitingForAccount, "silent").await;
        }
        *fake.answer.lock().unwrap() =
            Ok(json!({"account": {"account_id": "a", "credential_id": "c"}}));
        fake.unreachable.store(false, Relaxed);
    };
    let (status, ()) = tokio::join!(
        rig.turn(&binding, send("Say hello. SILENT_ROUTING", "silent", true)),
        answer
    );
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status.get("awaits").is_none(), "{status}");
    let seen = seen(&folder);
    let refused: Vec<_> = seen
        .iter()
        .filter(|line| line["kind"] == "refused")
        .collect();
    for (line, secs) in refused.iter().zip([1.0, 2.0]) {
        assert_eq!(
            line["refused"]["code"], "account_selection_refused",
            "{seen:?}"
        );
        assert_eq!(
            line["refused"]["routing_code"], "account_selection_unavailable",
            "{seen:?}"
        );
        assert_eq!(
            line["refused"]["retry_after_secs"].as_f64(),
            Some(secs),
            "{seen:?}"
        );
    }
    assert!(
        seen.iter()
            .any(|line| line["kind"] == "choice" && line["choice"]["account_id"] == "a"),
        "the request didn't go out on routing's account: {seen:?}"
    );
    rig.running.shutdown().await;
}

/// Routing answers that the only usable account needs a new sign-in. The plugin is told
/// the final refusal and sends nothing; the run ends with `provider_code: auth_required`,
/// which asks the person to sign in, and the head says the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_auth_required_ends_the_run_for_a_sign_in() {
    use crate::runner::test_account_wait_samples::{assert_sign_in_awaits, Recorder, State};
    let (rig, fake, folder) = routed_rig_asking("real-opencode2-sign-in", true, false).await;
    *fake.answer.lock().unwrap() = Err(json!({"code": "auth_required"}));
    let binding = rig.binding("ses_waitsignin01");
    let recorder = Recorder::subscribe(&rig.runner, &binding, &rig.root).await;
    let status = rig
        .turn(&binding, send("SIGN_IN_TURN now.", "signin", true))
        .await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"]["provider_code"], "auth_required",
        "{status}"
    );
    assert_eq!(status["error"]["class"], "auth_required", "{status}");
    assert_eq!(status["error"]["routing_code"], "auth_required", "{status}");
    assert_sign_in_awaits(&status);
    if let Some(recorder) = recorder {
        recorder.record(State::SignInNeeded, "signin").await;
    }
    let seen = seen(&folder);
    assert!(
        seen.iter().any(|line| line["kind"] == "refused"
            && line["refused"]
                == json!({"code": "account_selection_final", "routing_code": "auth_required"})),
        "{seen:?}"
    );
    assert!(!rig
        .captures()
        .iter()
        .any(|request| request["body"].to_string().contains("SIGN_IN_TURN")));
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(head["last_run_state"]["awaits"], status["awaits"], "{head}");
    assert_eq!(
        head["last_run_error"]["provider_code"], "auth_required",
        "{head}"
    );
    rig.running.shutdown().await;
}

/// The whole message an auth plugin throws from its request hook when its own cap ends
/// its wait for an account: common-auth's `SELECTION_WAIT_ENDED_MESSAGE`.
const SELECTION_WAIT_ENDED: &str =
    "No account is available yet. The wait for an account ended; send the message again to keep waiting.";

/// An auth plugin whose own cap ended its wait for an account throws that text from its
/// request hook, before anything is sent. OpenCode 2.4.3 records the thrown error as the
/// turn's session error, with no status and no response body; the run ends on an account
/// wait, `account_selection_refused`, with the plugin's words. With
/// `THALAMUS_RUNNER_ERROR_RECORD_DIR` set (a folder relative to the repository root), the
/// session error OpenCode 2 stored is written there as
/// `opencode2-thrown-session-error.json`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_plugin_that_throws_the_wait_end_text_ends_on_an_account_wait() {
    let (rig, _fake, _folder) = routed_rig_with(
        "real-opencode2-thrown-wait-end",
        true,
        false,
        &[("THALAMUS_TEST_THROW", SELECTION_WAIT_ENDED)],
    )
    .await;
    let binding = rig.binding("ses_waitthrown01");
    let status = rig
        .turn(&binding, send("THROWN_TURN now.", "thrown", true))
        .await;
    let native = rig
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    let listed = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=100"),
        None,
    );
    let session_error = listed["data"]
        .as_array()
        .unwrap_or_else(|| panic!("{listed}"))
        .iter()
        .rev()
        .find_map(|row| row.get("error").filter(|error| error.is_object()).cloned())
        .unwrap_or_else(|| panic!("no stored session error: {listed}"));
    println!("THROWN_SESSION_ERROR {session_error}");
    if let Some(dir) = std::env::var_os("THALAMUS_RUNNER_ERROR_RECORD_DIR") {
        let dir = std::path::PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module"
        ))
        .join("../..")
        .join(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("opencode2-thrown-session-error.json"),
            serde_json::to_string_pretty(&session_error).unwrap() + "\n",
        )
        .unwrap();
    }
    assert_eq!(session_error["type"], "unknown", "{session_error}");
    assert_eq!(
        session_error["message"], SELECTION_WAIT_ENDED,
        "{session_error}"
    );
    assert!(session_error.get("status").is_none(), "{session_error}");
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"],
        json!({"class": "transient", "message": SELECTION_WAIT_ENDED,
            "provider_code": "account_selection_refused",
            "detail": {"causes": [{"code": "no_account_yet", "group": "other",
                "module": "llm-runner", "started": "unknown"}]}}),
        "{status}"
    );
    assert!(!rig
        .captures()
        .iter()
        .any(|request| request["body"].to_string().contains("THROWN_TURN")));
    rig.running.shutdown().await;
}
