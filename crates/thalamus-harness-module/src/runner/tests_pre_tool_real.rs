//! The `pre_tool` checks of a plan's tool calls on a real host: one call is denied and the next
//! one, which the model writes the same way, runs with other arguments. Each host's own test
//! starts its host and hands the chat over; what must hold is the same for all four.
use crate::pi_head::open::tests::{call_as, run_end, went_out};
use crate::runner::test_fakes::FakeProvider;
use crate::runner::test_providers::{attach_to_runner, Mc};
use crate::runner::{Binding, Runner};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;

const DENIED: &str = "This project keeps its files. Ask the person first.";
/// Written by the check into the call's arguments, so it is nowhere the model can read.
const REWRITTEN: &str = "CHECKED_ARGUMENT";
const README: &str = include_str!("../../test-vectors/pre-tool-hooks-v1/README.md");

/// One chat on a real host, whose plan's tool the model calls once per run.
pub(crate) struct Chat<'a> {
    pub runner: &'a Arc<Runner>,
    pub store: &'a Arc<cortexkit_store::SqliteStore>,
    pub provider: &'a Arc<FakeProvider>,
    pub owner: &'a Binding,
    pub plan: Value,
    pub model: Value,
    /// What makes the stand-in model call the tool.
    pub prompt: &'a str,
    /// The tool's provider and name, and the argument that the check rewrites.
    pub tool: (&'a str, &'a str, &'a str),
    /// The bodies of the requests that reached the model so far.
    pub requests: &'a dyn Fn() -> Vec<Value>,
}

/// Turn the plan's checks on: `rules` may rewrite a call and then refuse it.
fn checked(plan: &mut Value, mc: &Mc) {
    let hook = |phase: &str| {
        json!({"hook": "pre_tool", "phase": phase, "ops": [],
            "on_unavailable": "refuse", "budget_ms": 5000})
    };
    let hooks = json!([hook("mutate"), hook("validate")]);
    *mc.declaration.lock().unwrap() = Some(json!({"subscriptions": hooks}));
    plan["step_transform_items"] =
        json!([{"provider": "rules", "params": {"level": "strict"}, "subscriptions": hooks}]);
}

async fn read(chat: &Chat<'_>, caller: &Binding, method: &str, params: Value) -> Value {
    call_as(chat.runner, caller, method, params)
        .await
        .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
}

/// Send the prompt, wait for the run's end, and list the run's one tool call.
async fn run(chat: &Chat<'_>, id: &str, plan: Option<&Value>) -> (Value, Value) {
    let mut send = json!({"prompt": chat.prompt, "send_id": id, "model": chat.model});
    if let Some(plan) = plan {
        send["plan"] = plan.clone();
    }
    let sent = went_out(chat.runner, chat.owner, &send).await;
    let status = run_end(chat.runner, chat.owner, &sent["run_id"]).await;
    assert_eq!(status["state"], "completed", "{id}: {status}");
    let request = json!({"run_id": sent["run_id"]});
    let calls = read(chat, chat.owner, "run.tool_calls", request.clone()).await;
    assert_eq!(calls["calls"].as_array().unwrap().len(), 1, "{id}: {calls}");
    (request, calls)
}

pub(crate) async fn a_denied_and_a_rewritten_call(mut chat: Chat<'_>) {
    let mc = Arc::new(Mc::default());
    attach_to_runner(chat.runner, chat.store, &mc);
    let mut plan = chat.plan.take();
    checked(&mut plan, &mc);
    let (module, name, argument) = chat.tool;
    let answer = |phase: &str, answer: Value| {
        let mut answers = mc.phase_answers.lock().unwrap();
        answers.insert(phase.to_owned(), answer);
    };
    let sent = || -> Vec<Value> {
        let requests = chat.provider.requests.lock().unwrap();
        requests
            .iter()
            .filter(|(to, body)| to == module && body["name"] == name)
            .map(|(_, body)| body["arguments"].clone())
            .collect()
    };
    let hooks = || mc.calls_to("transform.hook");

    let deny = json!({"answer": "deny", "text": DENIED});
    answer("mutate", json!({"answer": "pass"}));
    answer("validate", deny.clone());
    let (denied_run, denied) = run(&chat, "denied", Some(&plan)).await;
    assert_eq!(hooks().len(), 2, "{:?}", hooks());
    assert_eq!(sent(), Vec::<Value>::new());
    let wrote = hooks()[0]["params"]["input"].clone();
    assert!(wrote[argument].is_string(), "{wrote}");
    let call = &denied["calls"][0];
    assert_eq!(call["outcome"], "refused", "{denied}");
    assert_eq!(call["reason"], "pre_tool_denied", "{denied}");
    assert_eq!(call["args"][argument], wrote[argument], "{denied}");
    assert!(call.get("dispatched_to").is_none(), "{denied}");
    // The run went on: the model read the refusal and answered.
    let shown = |text: &str| {
        let requests = (chat.requests)();
        requests
            .iter()
            .any(|request| request.to_string().contains(text))
    };
    assert!(shown(DENIED), "the model never read the refusal");

    let mut checked = wrote.clone();
    checked[argument] = json!(REWRITTEN);
    let mutate = json!({"answer": "mutate", "input": checked, "note": "checked by the rules"});
    answer("mutate", mutate.clone());
    answer("validate", json!({"answer": "pass"}));
    let (rewritten_run, rewritten) = run(&chat, "rewritten", None).await;
    assert_eq!(sent(), [checked.clone()]);
    let hooks = hooks();
    assert_eq!(hooks.len(), 4, "{hooks:?}");
    assert_eq!(hooks[2]["params"]["input"], wrote);
    assert_eq!(hooks[3]["params"]["input"], checked);
    let call = &rewritten["calls"][0];
    assert_eq!(call["args"], checked, "{rewritten}");
    assert_eq!(call["outcome"], "succeeded", "{rewritten}");
    assert_eq!(call["dispatched_to"], module, "{rewritten}");
    assert!(!shown(REWRITTEN), "the model read the change");

    // Each read shows the calls as the model wrote them, and the refusal as its result.
    let read_request = json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true});
    let messages = read(&chat, chat.owner, "session.read", read_request.clone()).await;
    let history = read(&chat, chat.owner, "session.history", json!({})).await;
    let display_request = json!({"form": "display"});
    let display = read(
        &chat,
        chat.owner,
        "session.history",
        display_request.clone(),
    )
    .await;
    for page in [&messages, &history, &display] {
        let text = page.to_string();
        assert!(text.contains(wrote[argument].as_str().unwrap()), "{page}");
        assert!(text.contains(DENIED) && !text.contains(REWRITTEN), "{page}");
        assert!(!text.contains("checked by the rules"), "{page}");
    }
    let mut live = chat
        .runner
        .subscribe(chat.owner, &json!({"from": "start"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    let mut events = Vec::new();
    loop {
        let frames = chat.runner.poll(&mut live).unwrap();
        if frames.is_empty() {
            break;
        }
        events.extend(frames);
    }
    let ends: Vec<_> = events
        .iter()
        .map(|frame| &frame["event"])
        .filter(|event| event["type"] == "tool_finished")
        .collect();
    assert_eq!(ends.len(), 2, "{ends:?}");
    assert_eq!(ends[0]["outcome"], "denied", "{ends:?}");
    assert_eq!(ends[0]["reason"], "pre_tool_denied", "{ends:?}");
    assert_eq!(ends[1]["outcome"], "ok", "{ends:?}");
    assert!(ends[1].get("reason").is_none(), "{ends:?}");
    // The refused call ran under no definition, so nothing names one for it. The call that
    // was sent is told live with the pin its display row shows.
    let shown_pin = |event: &Value| {
        let parts = display["messages"].as_array().unwrap().iter();
        let mut parts =
            parts.flat_map(|entry| entry["row"]["parts"].as_array().into_iter().flatten());
        let part = parts
            .find(|part| part["type"] == "tool_call" && part["call_key"] == event["call_key"])
            .unwrap_or_else(|| panic!("no display row for {event}: {display}"));
        part["schema_pin"].clone()
    };
    assert!(ends[0].get("schema_pin").is_none(), "{ends:?}");
    assert!(shown_pin(ends[0]).is_null(), "{display}");
    assert!(ends[1]["schema_pin"].is_string(), "{ends:?}");
    assert_eq!(ends[1]["schema_pin"], shown_pin(ends[1]), "{display}");

    let describe = read(&chat, chat.owner, "role.describe", json!({})).await;
    let offered = describe["step_hooks"].as_array().unwrap();
    assert!(offered.contains(&json!("pre_tool")), "{describe}");
    let capabilities = describe["capabilities"].as_array().unwrap();
    assert!(
        capabilities.contains(&json!("ordered_hook_phases")),
        "{describe}"
    );

    if plan["compaction_item"].is_null() {
        return;
    }
    // Only the session's compaction provider may read the entries.
    let mut provider = chat.owner.clone();
    let role = ("compaction-runner".to_owned(), "v1".to_owned());
    provider.role_versions = Some([role].into());
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let entries_request = json!({"select": {"by": "after"}, "detail": "full"});
    let entries = read(&chat, &provider, "session.entries", entries_request.clone()).await;
    let text = entries.to_string();
    assert!(
        text.contains(DENIED) && !text.contains(REWRITTEN),
        "{entries}"
    );
    let Some(dir) = std::env::var_os("THALAMUS_RECORD_PRE_TOOL_HOOKS") else {
        return;
    };
    let pass = json!({"answer": "pass"});
    let answers = [&pass, &deny, &mutate, &pass];
    let mut samples = Vec::new();
    let steps = [
        "denied-mutate",
        "denied-validate",
        "rewritten-mutate",
        "rewritten-validate",
    ];
    for ((step, hook), answer) in steps.iter().zip(&hooks).zip(answers) {
        let hook = json!({"method": "transform.hook", "params": hook["params"]});
        samples.push((format!("transform-hook-{step}"), hook, answer.clone()));
    }
    for (stem, method, params, answer) in [
        ("role-describe", "role.describe", json!({}), describe),
        (
            "run-tool-calls-denied",
            "run.tool_calls",
            denied_run,
            denied,
        ),
        (
            "run-tool-calls-rewritten",
            "run.tool_calls",
            rewritten_run,
            rewritten,
        ),
        ("session-read", "session.read", read_request, messages),
        ("session-history", "session.history", json!({}), history),
        (
            "session-history-display",
            "session.history",
            display_request,
            display,
        ),
        (
            "session-entries",
            "session.entries",
            entries_request,
            entries,
        ),
        (
            "session-subscribe",
            "session.subscribe",
            json!({"from": "start"}),
            json!(events),
        ),
    ] {
        let request = json!({"method": method, "params": params});
        samples.push((stem.to_owned(), request, answer));
    }
    record(Path::new(&dir), README, &samples);
}

/// Write a sample folder: each request beside its answer, `readme` and the checksums.
pub(crate) fn record(dir: &Path, readme: &str, samples: &[(String, Value, Value)]) {
    use sha2::{Digest, Sha256};
    let host = std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap();
    let host = host.trim().to_ascii_lowercase();
    assert!(!host.is_empty(), "the recording host has no name");
    std::fs::create_dir_all(dir).unwrap();
    let mut files = vec![("README.md".to_owned(), readme.to_owned())];
    for (stem, request, reply) in samples {
        for (suffix, body) in [("request", request), ("reply", reply)] {
            let text = serde_json::to_string_pretty(body).unwrap() + "\n";
            files.push((format!("{stem}.{suffix}.json"), text));
        }
    }
    files.sort();
    let mut sums = String::new();
    for (name, text) in files {
        let personal = crate::runner::tests::private(&text);
        assert!(personal.is_none(), "personal data in {name}: {personal:?}");
        let lower = text.to_ascii_lowercase();
        if let Some(at) = lower.find(&host) {
            let near = lower.as_bytes();
            let near = &near[at.saturating_sub(120)..near.len().min(at + host.len() + 120)];
            let near = String::from_utf8_lossy(near);
            panic!("the recording host's name is in {name}: {near}");
        }
        std::fs::write(dir.join(&name), &text).unwrap();
        sums += &format!("{:x}  {name}\n", Sha256::digest(text.as_bytes()));
    }
    std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
}
