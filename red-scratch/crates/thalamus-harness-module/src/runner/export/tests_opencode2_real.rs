//! `session.export` on a real OpenCode 2 server: a head with two turns, a ride on a
//! tool result, a steer and a plan-template send is refused while a turn runs and while a
//! send waits, then exported held and idle. The file is OpenCode's own export byte for
//! byte, the answer's digest, count, newest message and tag floor match it, and the side
//! file lists each send. With `THALAMUS_RECORD_DIR` set (a folder relative to the
//! repository root), the export, its side file, the answer and every page of the
//! session's `session.entries` are recorded there under `opencode2/`, with the test's
//! scratch folder replaced by `/scratch`.
use super::*;
use crate::runner::export::hex;
use crate::runner::host;
use crate::runner::tests::fakes::{FakeProvider, ProviderHandle};
use crate::runner::tests::{owner, settle};
use crate::runner::Binding;
use crate::runner::Refusal;
use crate::runner::Runner;
use crate::RunnerAssembly;
use serde_json::json;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use subc_protocol::BindIdentity;
use subc_protocol::Principal;
use test_folder::{highest_prefixed, written};

struct Kill(std::process::Child);
impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A runner hosting OpenCode 2 sessions on one real server, against the loopback
/// stand-in model, with a scripted Magic Context so its requests show part numbers.
struct Rig {
    runner: Arc<Runner>,
    running: crate::opencode2::Running,
    provider: Arc<FakeProvider>,
    root: PathBuf,
    port: u16,
    _model: Kill,
    _watcher: tokio::task::JoinHandle<()>,
}

impl Rig {
    async fn start(label: &str) -> Self {
        let _ = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_test_writer()
            .try_init();
        let executable = PathBuf::from(
            std::env::var_os("THALAMUS_OPENCODE2_BIN")
                .expect("set THALAMUS_OPENCODE2_BIN to the verified executable staged by probes/opencode-linux/fetch.sh, using the test's named version"),
        );
        let repo = PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module"
        ))
        .join("../..");
        let mut model = std::process::Command::new("python3")
            .arg(repo.join("probes/opencode/mock_provider.py"))
            .current_dir(repo.join("probes/opencode"))
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        std::io::BufRead::read_line(
            &mut std::io::BufReader::new(model.stdout.take().unwrap()),
            &mut line,
        )
        .unwrap();
        let port: u16 = line.trim().parse().expect("the stand-in model's port");
        let model = Kill(model);
        let root = crate::tests::scratch::scratch(label);
        let (store, ledger) = crate::tests::open(&root.join("store.db"));
        let config = crate::opencode2::Config {
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable,
            plugin: repo.join("opencode2-plugin/thalamus"),
            loader: None,
            providers: json!({
                "model": "probe/probe",
                "enabled_providers": ["probe"],
                "provider": {"probe": {
                    "npm": "@ai-sdk/openai-compatible",
                    "name": "Loopback probe",
                    "options": {"baseURL": format!("http://127.0.0.1:{port}/v1"), "apiKey": "fake"},
                    "models": {"probe": {"name": "Probe", "limit": {"context": 32768, "output": 1024}}},
                }},
            }),
            hosts: Default::default(),
        };
        let provider = FakeProvider::with_modules(&["aft", "prefrontal-core"]);
        provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), "Frozen OpenCode 2 system".into());
        provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "bash".into()),
            json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
        );
        let host = Arc::new(crate::opencode2::Opencode2Host::new(
            ledger.clone(),
            config,
            &root,
        ));
        let runner = Runner::with_hosts(
            store.clone(),
            crate::high_water::test_handle(&store),
            ledger,
            BTreeMap::from([(
                crate::runner::host::OPENCODE2.to_owned(),
                host.clone() as Arc<dyn host::Host>,
            )]),
            Some(Arc::new(ProviderHandle(provider.clone()))),
        )
        .unwrap();
        crate::runner::test_providers::attach_to_runner(
            &runner,
            &store,
            &Arc::new(crate::runner::test_providers::Mc::default()),
        );
        let watcher = runner.spawn_watcher();
        // As a module start does: the server's holder takes this start at the store's
        // lease epoch.
        host.set_generation(store.epoch().max(1));
        let running = crate::opencode2::start(&runner, host.clone())
            .await
            .unwrap();
        host.start_server()
            .await
            .unwrap_or_else(|error| panic!("the OpenCode 2 server did not start: {error}"));
        Self {
            runner,
            running,
            provider,
            root,
            port,
            _model: model,
            _watcher: watcher,
        }
    }

    /// The owner's binding for session `session` in its own project folder.
    fn binding(&self, session: &str) -> Binding {
        let project = self.root.join(format!("project-{session}"));
        std::fs::create_dir_all(&project).unwrap();
        let mut binding = owner();
        binding.identity = BindIdentity::new(crate::runner::host::OPENCODE2, session);
        binding.set_folder(&project);
        binding
    }

    async fn dispatch(
        &self,
        binding: &Binding,
        method: &str,
        params: Value,
    ) -> Result<Value, Refusal> {
        let body = json!({"method": method, "params": params}).to_string();
        Box::pin(self.runner.dispatch(binding, body.as_bytes()))
            .await
            .map(|text| serde_json::from_str(&text).unwrap())
    }

    async fn call(&self, binding: &Binding, method: &str, params: Value) -> Value {
        self.dispatch(binding, method, params)
            .await
            .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
    }

    /// Send as `binding`, replaying the send until it names its run, then follow that
    /// run as the session's owner, `owner`, until it ends.
    async fn turn(&self, binding: &Binding, owner: &Binding, send: Value) -> Value {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
        let run_id = loop {
            let reply = self.call(binding, "session.send", send.clone()).await;
            if !reply["run_id"].is_null() {
                break reply["run_id"].clone();
            }
            assert_eq!(reply["state"], "pending", "{reply}");
            assert!(
                tokio::time::Instant::now() < deadline,
                "no run started: {reply}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        };
        settle(&self.runner, owner, &run_id, 120).await
    }

    /// Hold the next plan tool call in the tool provider until the gate is opened. Each
    /// call takes a gate of its own: the fake provider gives a permit back once a call
    /// is through.
    fn hold(&self) -> Arc<tokio::sync::Semaphore> {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        *self.provider.tool_gate.lock().unwrap() = Some(gate.clone());
        gate
    }

    /// Wait until the model has asked for `count` `bash` calls in all.
    async fn held(&self, count: usize) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let calls = self
                .provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|(module, body)| module == "aft" && body["name"] == "bash")
                .count();
            if calls >= count {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the tool call never started"
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    /// Every request the stand-in model received.
    fn captures(&self) -> Vec<Value> {
        let body = std::process::Command::new("curl")
            .args(["-s", &format!("http://127.0.0.1:{}/", self.port)])
            .output()
            .unwrap()
            .stdout;
        serde_json::from_slice::<Value>(&body).unwrap()["captures"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }
}

/// A worker plan from core with the tools of `aft` and `prefrontal-core`, Magic Context as
/// its compaction provider, and Magic Context as a sender that may start a run with the
/// `note` template.
fn head_plan(template: &cortexkit_role_llm_runner::delivery_order::Template) -> Value {
    let mut plan: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/fetch-plan-v1/broca-worker.json"
    ))
    .unwrap();
    let keep = |item: &Value| matches!(item["provider"].as_str(), Some("aft" | "prefrontal-core"));
    for list in ["tool_items", "system_text_items"] {
        let items: Vec<Value> = plan[list]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| keep(item))
            .cloned()
            .collect();
        plan[list] = json!(items);
    }
    let composition: Vec<Value> = plan["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| keep(item))
        .cloned()
        .collect();
    plan["composition"]["providers"] = json!(composition);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    plan["senders"] =
        json!([{"module": "magic-context", "idle_start": true, "templates": [template]}]);
    plan
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_head_exports_for_broca() {
    // Exports go to the shared test folder only with the runner test seams switched on.
    thalamus_harness_runner::test_seams::switch_on();
    let rig = Rig::start("real-opencode2-export").await;
    let session = "ses_exportforbroca01";
    let binding = rig.binding(session);
    let reference = binding.session_ref().unwrap();
    let mut mc = binding.clone();
    mc.principal = Some(Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let template: cortexkit_role_llm_runner::delivery_order::Template =
        serde_json::from_value(json!({"id": "note", "text": "NOTE {n}",
            "slots": {"n": {"type": "integer", "min": 1, "max": 9}}}))
        .unwrap();
    let digest = cortexkit_role_llm_runner::delivery_order::template_digest(&template);
    let export_params = json!({"session_ref": reference});

    // The first turn's tool call is held while Magic Context's reminder waits to ride its
    // result and the owner steers the running turn.
    let gate = rig.hold();
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN first.", "send_id": "first",
                "model": {"provider": "probe", "model": "probe"}, "plan": head_plan(&template)}),
        )
        .await;
    rig.held(1).await;
    let ride = json!({"prompt": "RIDE_TEXT", "send_id": "ride", "delivery": ["tool_result"]});
    rig.call(&mc, "session.send", ride.clone()).await;
    rig.call(
        &binding,
        "session.send",
        json!({"prompt": "STEER_TEXT", "send_id": "steer", "delivery": ["steer"]}),
    )
    .await;
    // The runner chooses a waiting steer about twice a second while the turn runs.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &started["run_id"], 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let rode = rig.call(&mc, "session.send", ride).await;
    let call_key = rode["delivered"]["call_key"].clone();
    assert!(call_key.is_string(), "the reminder rode no call: {rode}");

    // The second turn, with the caller's own id, speaking for an agent.
    let status = rig
        .turn(
            &binding,
            &binding,
            json!({"prompt": "Second turn.", "send_id": "second", "client_message_id": "cmid-2",
                "speaks_for": {"agent_id": "agent-7"}}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    // Magic Context's plan template starts a run of its own, marked as its notice.
    let status = rig
        .turn(
            &mc,
            &binding,
            json!({"send_id": "note-3", "delivery": ["idle_start"], "notice": true,
                "template": {"id": "note", "digest": digest, "slots": {"n": 3}}}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");

    // While a turn runs, the export is refused busy, and nothing is written.
    let gate = rig.hold();
    let busy = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "EACH_TOOL busy.", "send_id": "busy"}),
        )
        .await;
    rig.held(2).await;
    let refusal = rig
        .dispatch(&binding, SESSION_EXPORT, export_params.clone())
        .await
        .unwrap_err();
    assert_eq!(refusal.code, SESSION_BUSY, "{refusal:?}");
    assert_eq!(refusal.detail.as_ref().unwrap()["condition"], "run_active");
    assert!(written(session).is_empty(), "{:?}", written(session));
    gate.add_permits(1);
    let status = settle(&rig.runner, &binding, &busy["run_id"], 120).await;
    assert_eq!(status["state"], "completed", "{status}");

    // While a send waits for a tool result to ride, the owner isn't holding the session: refused,
    // and nothing is written. Once it is withdrawn, the session is held again.
    let waiting = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "WAITING_TEXT", "send_id": "waiting", "delivery": ["tool_result"]}),
        )
        .await;
    assert_eq!(waiting["state"], "pending", "{waiting}");
    let refusal = rig
        .dispatch(&binding, SESSION_EXPORT, export_params.clone())
        .await
        .unwrap_err();
    assert_eq!(refusal.code, SESSION_NOT_HELD, "{refusal:?}");
    assert_eq!(
        refusal.detail.as_ref().unwrap()["condition"],
        "send_waiting"
    );
    assert!(written(session).is_empty(), "{:?}", written(session));
    rig.call(
        &binding,
        "session.retract",
        json!({"submission_id": waiting["submission_id"]}),
    )
    .await;

    // Keep one historical dispatch without a pin, as on runners predating pin retention.
    forget_test_pin(
        &rig.root.join("store.db"),
        &reference,
        call_key.as_str().unwrap(),
    );
    let reply = rig.call(&binding, SESSION_EXPORT, export_params).await;
    let mut members: Vec<&String> = reply.as_object().unwrap().keys().collect();
    members.sort();
    assert_eq!(
        members,
        ["messages", "newest_mid", "path", "sha256", "tag_floor"],
        "{reply}"
    );
    let path = PathBuf::from(reply["path"].as_str().unwrap());
    assert_eq!(path.parent(), Some(test_folder::shared().as_path()));
    assert_eq!(path.extension().and_then(|e| e.to_str()), Some("json"));
    let bytes = std::fs::read(&path).unwrap();

    // OpenCode's own export, byte for byte: the `data` member of the same route, read
    // again straight from the server.
    let record = rig.runner.session(&reference).unwrap().unwrap();
    let Some(crate::runner::store::harness_content::ContentLocator::Opencode2 {
        server,
        session: native,
    }) = &record.content
    else {
        panic!("no OpenCode 2 locator: {:?}", record.content);
    };
    // Through the server's holder, the one way to it: the module never holds the
    // server's own address or password.
    let crate::opencode2::Reach::Held(endpoint) =
        crate::opencode2::server_endpoint(server).unwrap()
    else {
        panic!("the server isn't reached through its holder");
    };
    let body = std::process::Command::new("curl")
        .args([
            "-s",
            "-H",
            &format!("authorization: Bearer {}", endpoint.token),
            "-H",
            &format!("x-thalamus-generation: {}", endpoint.generation.unwrap()),
            &format!(
                "{}/api/experimental/session/{native}/export",
                endpoint.base_url.trim_end_matches('/')
            ),
        ])
        .output()
        .unwrap()
        .stdout;
    #[derive(serde::Deserialize)]
    struct Served<'a> {
        #[serde(borrow)]
        data: &'a serde_json::value::RawValue,
    }
    let served: Served<'_> = serde_json::from_slice(&body)
        .unwrap_or_else(|error| panic!("{error}: {}", String::from_utf8_lossy(&body)));
    assert_eq!(
        bytes,
        served.data.get().as_bytes(),
        "the file isn't OpenCode's own export"
    );
    assert_eq!(reply["sha256"], hex(&Sha256::digest(&bytes)));
    let export: Value = serde_json::from_slice(&bytes).unwrap();
    let rows = export["messages"].as_array().unwrap();
    let calls = assert_exported_calls(&rig.runner, &binding, &reply, rows).await;
    assert!(
        calls.iter().any(|call| call.get("schema_pin").is_some()),
        "{calls:?}"
    );
    assert!(
        calls.iter().any(|call| call.get("schema_pin").is_none()),
        "{calls:?}"
    );
    assert_eq!(reply["messages"], json!(rows.len()), "{reply}");
    let newest = rig.runner.newest_stored_mid(&reference).unwrap();
    assert_eq!(reply["newest_mid"], json!(newest), "{reply}");
    assert!(
        rows.iter().any(|row| row["id"] == reply["newest_mid"]),
        "the export lacks the newest message: {reply}"
    );
    // Every number the model was shown, read from the requests it received, is at or
    // below the floor.
    let shown = rig
        .captures()
        .iter()
        .filter_map(|capture| highest_prefixed(&capture["body"]["messages"].to_string()))
        .max()
        .expect("no request showed a part number");
    let floor = reply["tag_floor"]
        .as_u64()
        .expect("a numbered session has a floor");
    assert!(floor >= shown, "floor {floor} is below the shown {shown}");

    // The side file lists every send that wrote a message, by that message, and the ride
    // by the call it rode.
    let stem = path.file_stem().unwrap().to_str().unwrap();
    let side = path.with_file_name(format!("{stem}.sends.json"));
    let listed: Vec<Value> = serde_json::from_slice(&std::fs::read(&side).unwrap()).unwrap();
    let mid = |text: &str| -> Value {
        let found: Vec<&Value> = rows
            .iter()
            .filter(|row| row["type"] != "assistant" && row.to_string().contains(text))
            .collect();
        assert_eq!(found.len(), 1, "{text}: {found:?}");
        found[0]["id"].clone()
    };
    assert_eq!(
        listed,
        vec![
            json!({"mid": mid("TOOL_TURN first."), "send_id": "first",
                "sender": "prefrontal-core", "delivered_as": "queue"}),
            json!({"call_key": call_key, "send_id": "ride", "sender": "magic-context",
                "delivered_as": "tool_result", "text": "RIDE_TEXT"}),
            json!({"mid": mid("STEER_TEXT"), "send_id": "steer", "sender": "prefrontal-core",
                "delivered_as": "steer"}),
            json!({"mid": mid("Second turn."), "send_id": "second", "client_message_id": "cmid-2",
                "sender": "prefrontal-core", "marks": {"speaks_for": {"agent_id": "agent-7"}},
                "delivered_as": "queue"}),
            json!({"mid": mid("NOTE 3"), "send_id": "note-3", "sender": "magic-context",
                "marks": {"notice": true}, "template": "note", "delivered_as": "idle_start"}),
            json!({"mid": mid("EACH_TOOL busy."), "send_id": "busy", "sender": "prefrontal-core",
                "delivered_as": "queue"}),
        ],
        "{}",
        serde_json::to_string_pretty(&listed).unwrap()
    );
    // All files are owner-only, and nothing else of the session's is left.
    let calls_path = path.with_file_name(format!("{stem}.calls.json"));
    for file in [&path, &side, &calls_path] {
        crate::tests::assert_private_file(file);
    }
    let mut left = written(session);
    left.sort();
    assert_eq!(
        left,
        [
            format!("{stem}.calls.json"),
            format!("{stem}.json"),
            format!("{stem}.sends.json")
        ],
        "{left:?}"
    );

    record_sample("opencode2", &reply, &[&rig.root]);
    let mut compaction = mc.clone();
    compaction.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    record_entries(&rig.runner, &compaction, "opencode2", &[&rig.root]).await;
    rig.running.shutdown().await;
}
