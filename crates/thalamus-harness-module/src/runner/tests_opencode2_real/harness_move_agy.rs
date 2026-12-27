//! An OpenCode 2 head moves to Antigravity and goes on there: the move writes its
//! history into a new Antigravity conversation, the destination's intake indexes the
//! moved steps as the move list numbered them, and a turn after the move runs on the
//! moved history.

use super::harness_move::{app_install, app_translate};
use super::*;
use crate::runner::{harness_move, Binding, Refusal};
use std::collections::BTreeMap;
use std::io::BufRead;
use std::process::{Command, Stdio};

const ID: &str = "ses_harness_move_agy_source";
const TAIL: &str = "NEWEST-SYNTHETIC-ANSWER";
const AFTER: &str = "ANTIGRAVITY-AFTER-MOVE please answer";
pub(super) const MODEL: &str = "antigravity-gemini-4-neon";

pub(super) struct Upstream(std::process::Child);

impl Drop for Upstream {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn call(
    runner: &Runner,
    binding: &Binding,
    method: &str,
    params: Value,
) -> Result<Value, Refusal> {
    let body = json!({"method":method,"params":params}).to_string();
    Box::pin(runner.dispatch(binding, body.as_bytes()))
        .await
        .map(|response| serde_json::from_str(&response).unwrap())
}

pub(super) fn upstream(out: &std::path::Path) -> (Upstream, std::net::SocketAddr) {
    std::fs::create_dir_all(out).unwrap();
    let mut child = Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../probes/antigravity-linux/stand-in.py"
        ))
        .arg(out)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut port = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut port)
        .unwrap();
    (
        Upstream(child),
        (
            std::net::Ipv4Addr::LOCALHOST,
            port.trim().parse::<u16>().unwrap(),
        )
            .into(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2, Antigravity 1.5.29 in THALAMUS_ANTIGRAVITY_BIN, the module image and python3; loopback models"]
async fn real_app_harness_move_opencode_to_antigravity() {
    let agy_bin = std::env::var_os("THALAMUS_ANTIGRAVITY_BIN")
        .expect("set THALAMUS_ANTIGRAVITY_BIN to Antigravity 1.5.29");
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let mut rig = Rig::start_with("opencode-agy-move", Some(mc.clone())).await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "knowhow".into()),
        json!({"content":[{"type":"text","text":"MOVED-TOOL-ANSWER"}]}),
    );
    let (seed, template) = moved_rows::template(&rig).await;
    let mut rows = moved_rows::history(&template, &seed, ID, 2);
    rows.retain(|row| matches!(row["type"].as_str(), Some("user" | "assistant")));
    let last = rows.last_mut().unwrap();
    assert_eq!(last["type"], "assistant");
    last["content"] = json!([{"type":"text","text":TAIL}]);
    let newest = last["id"].as_str().unwrap().to_owned();
    let mut source = rig.binding(ID);
    let stamp = source.stamp.as_mut().unwrap();
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.owner_authorized = true;
    stamp.attributes.agent_id = Some("synthetic-agent".into());
    stamp.project_id = Some("synthetic-project".into());
    let cwd = source.project_root().unwrap().canonicalize().unwrap();
    moved_rows::import(&rig, ID, &cwd, &rows);
    let mut plan = plan(&["prefrontal-core"]);
    plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    rig.call(
        &source,
        "harness.host_start",
        json!({"plan":plan,"send_id":"source-start","model":model()}),
    )
    .await;
    rig.call(
        &source,
        "session.adopt",
        json!({"plan":plan,"send_id":"source-adopt"}),
    )
    .await;
    let source_ref = source.session_ref().unwrap();
    rig.runner.intake_ended_for_test(&source_ref).await;

    rig._watcher.abort();
    rig.running.release().await;
    let out = rig.root.join("agy-upstream");
    let (_upstream, addr) = upstream(&out);
    let agy = antigravity_host(&rig, agy_bin);
    let opencode = Arc::new(crate::opencode2::Opencode2Host::new(
        rig.ledger.clone(),
        rig.config.clone(),
        &rig.root,
    ));
    opencode.set_generation(rig.generation + 1);
    opencode.set_secrets(rig.secrets.clone());
    let runner = Runner::with_hosts(
        rig.store.clone(),
        crate::high_water::test_handle(&rig.store),
        rig.ledger.clone(),
        BTreeMap::from([
            (
                crate::runner::host::OPENCODE2.into(),
                opencode.clone() as Arc<dyn super::super::host::Host>,
            ),
            (
                crate::runner::host::ANTIGRAVITY.into(),
                agy.clone() as Arc<dyn super::super::host::Host>,
            ),
        ]),
        Some(Arc::new(ProviderHandle(rig.provider.clone()))),
    )
    .unwrap();
    super::super::test_providers::attach_with_moved_views(
        &runner,
        &rig.store,
        &mc,
        Some(rig.root.join("translated-moved-views")),
    );
    runner.set_harness_move_root(rig.root.clone());
    rig.running = crate::opencode2::start(&runner, opencode.clone())
        .await
        .unwrap();
    opencode.start_server().await.unwrap();
    runner.background_recovery().await;
    let _agy_running = start_antigravity(&runner, &rig, &agy, addr).await;
    let _watcher = runner.spawn_watcher();

    move_and_continue(
        &runner,
        &source,
        &source_ref,
        &newest,
        &plan,
        &out,
        Some(TAIL),
    )
    .await;
}

/// The module's Antigravity host for `rig`, run from the agent at `agy_bin`, whose release
/// is `THALAMUS_ANTIGRAVITY_VERSION` or else the pinned one.
pub(super) fn antigravity_host(
    rig: &Rig,
    agy_bin: std::ffi::OsString,
) -> Arc<crate::antigravity::host::AntigravityHost> {
    antigravity_at(&rig.root, &rig.ledger, agy_bin)
}

pub(super) fn antigravity_at(
    root: &std::path::Path,
    ledger: &crate::management::SharedLedger,
    agy_bin: std::ffi::OsString,
) -> Arc<crate::antigravity::host::AntigravityHost> {
    crate::antigravity::host::AntigravityHost::new(
        ledger.clone(),
        crate::antigravity::Config {
            executable: std::path::PathBuf::from(agy_bin).canonicalize().unwrap(),
            version: std::env::var("THALAMUS_ANTIGRAVITY_VERSION")
                .unwrap_or_else(|_| crate::antigravity::PINNED_VERSION.into()),
            gateway: true,
        },
        root,
    )
}

/// The Antigravity host served by `runner`, its gateway forwarding to the loopback
/// stand-in at `addr`.
pub(super) async fn start_antigravity(
    runner: &Arc<Runner>,
    rig: &Rig,
    agy: &Arc<crate::antigravity::host::AntigravityHost>,
    addr: std::net::SocketAddr,
) -> crate::wire::Antigravity {
    serve_antigravity(runner, &rig.ledger, agy, addr).await
}

pub(super) async fn serve_antigravity(
    runner: &Arc<Runner>,
    ledger: &crate::management::SharedLedger,
    agy: &Arc<crate::antigravity::host::AntigravityHost>,
    addr: std::net::SocketAddr,
) -> crate::wire::Antigravity {
    agy.attach_runner(runner);
    let deps = crate::antigravity::ports::deps(
        runner,
        agy,
        crate::antigravity::ports::Upstream::Loopback {
            addr,
            synthetic_account: true,
        },
        None,
    )
    .unwrap();
    crate::wire::start_antigravity_with_deps(runner, ledger, agy.clone(), deps)
        .await
        .unwrap()
}

/// Moves the head bound as `source` to Antigravity through the app's flow, starts it
/// there, and runs one turn: the moved steps take the move list's numbers, the newest moved
/// step reads back holding `newest_text` when given, and the turn's request carries that
/// step's text (the move's view keeps only the newest moved message under its summary).
pub(super) async fn move_and_continue(
    runner: &Runner,
    source: &Binding,
    source_ref: &str,
    newest: &str,
    plan: &Value,
    out: &std::path::Path,
    newest_text: Option<&str>,
) {
    let target = json!({"provider":"google","model":MODEL});
    let translate = json!({"method":harness_move::TRANSLATE,"params":{
        "session_ref":source_ref,"to":"antigravity","through_mid":newest,"model":target,
    }});
    let (moved, list) = app_translate(runner, source, &translate).await;
    let native = moved["session_id_new"].as_str().unwrap().to_owned();
    uuid::Uuid::parse_str(&native).expect("an Antigravity conversation is named by a UUID");
    assert_eq!(
        list["session"],
        json!({"runner": crate::MODULE_ID, "harness": "antigravity", "session": native})
    );
    let messages = list["messages"].as_array().unwrap();
    let numbered: Vec<_> = messages
        .iter()
        .filter_map(|row| Some((row["entry"].as_u64()?, row["mid"].as_str()?.to_owned())))
        .collect();
    for (index, (entry, mid)) in numbered.iter().enumerate() {
        assert_eq!(*entry, index as u64 + 1, "{list}");
        assert_eq!(*mid, format!("step-{index}"), "{list}");
    }
    assert_eq!(list["newest"]["ordinal"], numbered.len() as u64);
    app_install(runner, source, &native, &list).await;

    let mut destination = source.clone();
    destination.identity = BindIdentity::new("antigravity", &native);
    let destination_ref = destination.session_ref().unwrap();
    assert_eq!(moved["session_ref_new"], destination_ref);
    // The destination must advertise adoption before the caller can start the new chat.
    let advertised = call(runner, &destination, "role.describe", json!({}))
        .await
        .unwrap();
    let role = cortexkit_role_llm_runner::describe::check_describe(&advertised).unwrap();
    assert!(role.declares("adopt") && role.declares("plans"));
    assert!(advertised["majors"][0]["ops"]
        .as_array()
        .unwrap()
        .iter()
        .any(|op| op == "session.baseline"));
    let mut plan = plan.clone();
    let fields = plan.as_object_mut().unwrap();
    fields.remove("model");
    fields.remove("compaction_item");
    let refused = call(
        runner,
        &destination,
        "harness.host_start",
        json!({"plan":plan,"send_id":"dest-start","model":target}),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "harness_move_plan_mismatch");
    assert!(runner.session(&destination_ref).unwrap().is_none());
    plan["compaction_item"] = json!({"provider":"magic-context","preset":"head","params":{}});
    let started = call(
        runner,
        &destination,
        "harness.host_start",
        json!({"plan":plan,"send_id":"dest-start","model":target}),
    )
    .await
    .unwrap();
    assert_eq!(started["started"], true, "{started}");
    call(
        runner,
        &destination,
        "session.adopt",
        json!({"plan":plan,"send_id":"dest-adopt"}),
    )
    .await
    .unwrap();
    runner.intake_ended_for_test(&destination_ref).await;
    // Intake numbers the moved steps exactly as the move list did.
    let index = runner.stored_entry_index(&destination_ref).unwrap();
    let indexed: Vec<_> = index
        .iter()
        .map(|entry| (entry.ordinal, entry.mid.clone()))
        .collect();
    assert_eq!(indexed, numbered, "{index:?}");
    // The compaction provider asks for the cut message and kept tail in one session.entries page.
    let mut provider = destination.clone();
    provider.role_versions = Some(BTreeMap::from([("compaction-runner".into(), "v1".into())]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let after = numbered.len().checked_sub(2).unwrap();
    let page = call(
        runner,
        &provider,
        "session.entries",
        json!({
            "select":{"by":"after","after_ordinal":after,"limit":512},"detail":"full"
        }),
    )
    .await
    .unwrap();
    let entries = page["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    for (row, (ordinal, mid)) in entries.iter().zip(&numbered[after..]) {
        assert_eq!(row["ordinal"], *ordinal);
        assert_eq!(row["mid"], mid.as_str());
    }
    let read = call(
        runner,
        &destination,
        "session.read",
        json!({"from_ordinal":numbered.len(),"limit":1}),
    )
    .await
    .unwrap();
    assert_eq!(read["messages"].as_array().map(Vec::len), Some(1), "{read}");
    if let Some(text) = newest_text {
        assert!(read.to_string().contains(text), "{read}");
    }
    let carried = first_text(&read["messages"][0])
        .unwrap_or_else(|| panic!("the newest moved step has no text: {read}"));

    let seen = std::fs::read_to_string(out.join("requests.jsonl"))
        .unwrap_or_default()
        .lines()
        .count();
    let run = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let accepted = call(
                runner,
                &destination,
                "session.send",
                json!({"send_id":"after-move","prompt":AFTER}),
            )
            .await
            .unwrap();
            if accepted["run_id"].is_string() {
                return accepted["run_id"].clone();
            }
            assert_eq!(accepted["state"], "pending", "{accepted}");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the send after the move never named its run");
    let status = crate::runner::tests::settle(runner, &destination, &run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests: Vec<Value> = std::fs::read_to_string(out.join("requests.jsonl"))
        .unwrap()
        .lines()
        .skip(seen)
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    let planner = requests
        .iter()
        .find(|row| row.to_string().contains("ANTIGRAVITY-AFTER-MOVE"))
        .unwrap_or_else(|| panic!("no request carried the new prompt: {requests:?}"));
    assert!(
        planner.to_string().contains(&carried),
        "the request after the move must carry the moved history"
    );
    if newest_text.is_some() {
        assert!(
            requests
                .iter()
                .any(|r| r.to_string().contains("MOVED-TOOL-ANSWER")),
            "the moved conversation did not dispatch the plan tool: {requests:?}"
        );
    }
}

/// The first non-empty `text` member anywhere in `value`.
fn first_text(value: &Value) -> Option<String> {
    match value {
        Value::Object(map) => map
            .get("text")
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
            .map(str::to_owned)
            .or_else(|| map.values().find_map(first_text)),
        Value::Array(items) => items.iter().find_map(first_text),
        _ => None,
    }
}
