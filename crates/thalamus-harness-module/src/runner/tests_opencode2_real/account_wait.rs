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

/// The stand-in auth plugin, loaded into the shared server the way the real auth plugins
/// are. Before each primary request of the probe provider it asks the routing accessor
/// for an account and logs the answer to `seen.jsonl` in the folder
/// `THALAMUS_TEST_ACCOUNT_WAIT` names; given none it sends on its own choice, as the real
/// plugin does. With `THALAMUS_TEST_ASKS_REFUSALS` set it asks with `refusals: true`, and
/// told of a refusal it fails the request without sending it. On a 429 it reports the account routing chose as `exhausted`, with the
/// reset time `THALAMUS_TEST_RESETS_AT` names. It turns OpenCode's retries off, so a
/// failed request ends its turn at once rather than after a backoff.
const AUTH_STAND_IN: &str = r#"import { appendFileSync } from "node:fs";
import { join } from "node:path";

const folder = process.env.THALAMUS_TEST_ACCOUNT_WAIT;
const handleFor = (session) => globalThis[Symbol.for("cortexkit.routing")]?.(session);
const chosen = new Map();
const log = (line) => appendFileSync(join(folder, "seen.jsonl"), `${JSON.stringify(line)}\n`);

export default {
  id: "account-wait-auth-stand-in",
  async setup(ctx) {
    if (!folder) return;
    await ctx.session.hook("http.request", async (draft) => {
      if (draft.kind !== "primary") return;
      const handle = handleFor(draft.sessionID);
      if (!handle) return;
      const request = { provider: draft.model.providerID, modelId: draft.model.id };
      if (process.env.THALAMUS_TEST_ASKS_REFUSALS) request.refusals = true;
      const choice = await handle.accountFor(request);
      if (choice?.refused) {
        log({ session: draft.sessionID, kind: "refused", refused: choice.refused });
        throw new Error(`ROUTING_REFUSED ${choice.refused.code}`);
      }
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

/// A rig whose server loads [`AUTH_STAND_IN`], with a stand-in router answering
/// `route.account_for`.
async fn routed_rig(label: &str) -> (Rig, Arc<crate::routing::tests::Fake>, std::path::PathBuf) {
    routed_rig_asking(label, false).await
}

/// [`routed_rig`], where `refusals` has the stand-in plugin ask to be told of a refusal.
async fn routed_rig_asking(
    label: &str,
    refusals: bool,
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
    let dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(format!("{name}.json")), text + "\n").unwrap();
}

/// Routing refuses the request an account; the plugin sends on its own choice, and the
/// model answers. The run completes, with no error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.3.0 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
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
#[ignore = "needs OpenCode 2.3.0 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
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
/// refusal with the contract's code, routing's own code and the reset time, and sends
/// nothing. The model is never asked, and the run ends as an account wait built from
/// routing's answer, never from the text the plugin failed its request with. The head
/// says the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.3.0 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_refusal_told_to_the_plugin_sends_nothing_and_ends_as_an_account_wait() {
    let (rig, fake, folder) = routed_rig_asking("real-opencode2-refusal-told", true).await;
    *fake.answer.lock().unwrap() = Err(json!({"code": "account_pool_exhausted",
        "detail": {"reset_at_ms": RESETS_AT}}));
    let binding = rig.binding("ses_waitrefused01");
    let status = rig
        .turn(&binding, send("WITHHELD_TURN now.", "told", true))
        .await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"],
        json!({"class": "transient",
            "message": "the account's usage limit is reached; continue the work once it resets",
            "provider_code": "account_limit_exhausted",
            "routing_code": "account_pool_exhausted", "resets_at_ms": RESETS_AT}),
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
        json!({"class": "transient", "resets_at_ms": RESETS_AT,
            "provider_code": "account_limit_exhausted"}),
        "the head names another ending than the run's own status: {head}, after {status}"
    );
    rig.running.shutdown().await;
}

/// Routing chooses the account; the provider answers 429 and the plugin reports the
/// account `exhausted` for the run's held admission, with its reset time. The run ends
/// on that 429, and its error says the account's usage limit is reached, with the
/// report's reset time, never OpenCode's rate-limit text. The head says the same.
/// The head's daemon stamp also reaches the declaring router on the account question.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.3.0 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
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
            "provider_code": "account_limit_exhausted", "resets_at_ms": RESETS_AT}),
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
            "provider_code": "account_limit_exhausted"}),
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
