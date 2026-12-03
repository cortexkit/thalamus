use super::*;
use crate::{
    claude_code::{
        self,
        host::{ClaudeCodeHost, Tools},
        mcp,
    },
    runner::{harness_move, Binding, Refusal},
};
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

const TAIL: &str = "NEWEST-SYNTHETIC-ANSWER";
const PROMPT: &str = "FIRST-SYNTHETIC-PROMPT";
const SUMMARY: &str = "SYNTHETIC-MOVED-SUMMARY";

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

async fn management(runner: &Runner, body: &Value) -> Result<Value, Refusal> {
    Box::pin(harness_move::serve(runner, body.to_string().as_bytes())).await
}

fn evidence(samples: &mut BTreeMap<String, Value>, file: &str, value: &Value) {
    samples.insert(file.into(), value.clone());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 2.4.3 and Claude Code 2.1.332; loopback model"]
async fn real_harness_move_opencode_to_claude_and_abort() {
    const ID: &str = "ses_harness_move_source";
    use super::super::tests_claude_code_real::{real_claude_version, standin};
    assert_eq!(real_claude_version(), "2.1.332");
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_with("opencode-claude-move", Some(mc.clone())).await;
    let client = rig.running.host().running_client().await.unwrap();
    assert_eq!(
        crate::agent_streams::server::client_version(&client)
            .await
            .unwrap(),
        "2.4.3"
    );
    let (seed, mut template) = moved_rows::template(&rig).await;
    let person = template
        .iter()
        .position(|row| row["type"] == "user")
        .unwrap();
    let mut second = template[person].clone();
    second["id"] = json!("msg_synthetic_second_person");
    second["text"] = json!("SYNTHETIC-MERGED-PERSON");
    second["files"] = json!([]);
    template.insert(person + 1, second);
    let mut rows = moved_rows::history(&template, &seed, ID, 2);
    rows.retain(|row| matches!(row["type"].as_str(), Some("user" | "assistant")));
    for row in &mut rows {
        if row["type"] == "assistant"
            && row["content"]
                .as_array()
                .unwrap()
                .iter()
                .any(|b| b["type"] == "reasoning")
        {
            row["model"]["providerID"] = json!("anthropic");
            row["model"]["id"] = json!("claude-haiku-5-5");
            for block in row["content"].as_array_mut().unwrap() {
                if block["type"] == "reasoning" {
                    block["native"] = json!({"signature":"synthetic-signature"});
                }
            }
        }
    }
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
    let cwd = source.project_root().unwrap().to_owned();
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
    let source_last = rig
        .call(
            &source,
            "session.read",
            json!({"from_ordinal":rows.len(),"limit":1}),
        )
        .await;
    assert_eq!(source_last["messages"][0]["mid"], newest, "{source_last}");
    let tag = rig
        .runner
        .store
        .read(&source_ref, |tx| tx.highest_given())
        .unwrap()
        .unwrap();

    rig._watcher.abort();
    let executable = PathBuf::from(std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").unwrap());
    let config = claude_code::Config {
        executable: executable.clone(),
        version: "2.1.332".into(),
        plugin: Some(
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../claude-code-plugin/thalamus"),
        ),
        fork_tools: false,
    };
    let claude = ClaudeCodeHost::new(rig.ledger.clone(), config, &rig.root);
    let runner = Runner::with_hosts(
        rig.store.clone(),
        crate::high_water::test_handle(&rig.store),
        rig.ledger.clone(),
        BTreeMap::from([
            (
                crate::opencode2::HARNESS.into(),
                rig.running.host().clone() as Arc<dyn super::super::host::Host>,
            ),
            (
                claude_code::HARNESS.into(),
                claude.clone() as Arc<dyn super::super::host::Host>,
            ),
        ]),
        Some(Arc::new(ProviderHandle(rig.provider.clone()))),
    )
    .unwrap();
    let views = rig.root.join("translated-moved-views");
    super::super::test_providers::attach_with_moved_views(
        &runner,
        &rig.store,
        &mc,
        Some(views.clone()),
    );
    runner.set_harness_move_root(rig.root.clone());
    claude.attach_runner(&runner);
    let capture = rig.root.join("claude-live");
    let (_upstream, port) = standin(&capture, &json!({}));
    let _gateway = gateway(&runner, &claude, port).await;
    let tools = mcp::Server::new();
    let listener = mcp::listen(tools.clone()).await.unwrap();
    claude.set_tools(Tools {
        server: tools,
        url: listener.url.clone(),
        lane: mcp::ModuleLane::new(runner.clone(), rig.ledger.clone()),
    });

    let mut samples = BTreeMap::new();
    let target_model = json!({"provider":"anthropic","model":"claude-haiku-5-5"});
    let translate = json!({"method":harness_move::TRANSLATE,"params":{"session_ref":source_ref,"to":"claude-code","through_mid":newest,"model":target_model}});
    let abort = json!({"method":harness_move::ABORT,"params":{"session_ref":source_ref}});
    evidence(&mut samples, "wire/translate-request.json", &translate);
    evidence(&mut samples, "wire/abort-request.json", &abort);
    let absent = management(&runner, &abort).await.unwrap();
    assert_eq!(absent, json!({"aborted":false}));
    evidence(
        &mut samples,
        "wire/abort-noop.json",
        &json!({"result":absent}),
    );
    let preview = {
        let mut request = translate.clone();
        request["params"]["dry_run"] = json!(true);
        let reply = management(&runner, &request).await.unwrap();
        assert!(reply.get("would_refuse").is_none(), "{reply}");
        assert!(runner.store.cuts.gate.check(&source_ref).is_ok());
        move_in_facts(Path::new(reply["move_list"].as_str().unwrap()))
    };
    let first = management(&runner, &translate).await.unwrap();
    assert_eq!(management(&runner, &translate).await.unwrap(), first);
    assert_eq!(
        move_in_facts(Path::new(first["move_list"].as_str().unwrap())),
        preview
    );
    let removed = management(&runner, &abort).await.unwrap();
    assert_eq!(removed, json!({"aborted":true}));
    evidence(
        &mut samples,
        "wire/abort-removed.json",
        &json!({"result":removed}),
    );
    assert!(!Path::new(first["file"].as_str().unwrap()).exists());
    assert!(!Path::new(first["move_list"].as_str().unwrap()).exists());
    assert!(!pending(
        &runner,
        first["session_ref_new"].as_str().unwrap()
    ));
    assert!(runner.store.cuts.gate.check(&source_ref).is_ok());

    let moved = management(&runner, &translate).await.unwrap();
    evidence(
        &mut samples,
        "wire/translate-reply.json",
        &json!({"result":moved}),
    );
    let list: Value =
        serde_json::from_slice(&fs::read(moved["move_list"].as_str().unwrap()).unwrap()).unwrap();
    let messages = list["messages"].as_array().unwrap();
    assert!(messages
        .iter()
        .any(|row| row["entry"].is_null() && row["merged_into"].is_number()));
    assert!(messages
        .iter()
        .filter(|row| row["source_entry"].is_number())
        .all(|row| row["source_mid"].is_string()));
    evidence(&mut samples, "move-list.json", &list);
    let native = moved["session_id_new"].as_str().unwrap();
    let destination_ref = moved["session_ref_new"].as_str().unwrap();
    assert!(pending(&runner, destination_ref));
    let journal = fs::read_to_string(moved["file"].as_str().unwrap()).unwrap();
    for kept in ["mcp__thalamus__", "synthetic-signature", "image/png", TAIL] {
        assert!(journal.contains(kept), "missing {kept}");
    }
    let mut destination = source.clone();
    destination.identity = BindIdentity::new(claude_code::HARNESS, native);
    assert_eq!(destination.session_ref().unwrap(), destination_ref);
    frozen_reads(&runner, &source, "before-host-start", &mut samples).await;
    let mismatch = call(&runner, &destination, "harness.host_start", json!({"plan":plan,"send_id":"wrong-model","model":{"provider":"anthropic","model":"claude-opus-5"}})).await.unwrap_err();
    assert_eq!(mismatch.code, "harness_move_plan_mismatch");
    assert_eq!(mismatch.detail.as_ref().unwrap()["field"], "model");
    evidence(
        &mut samples,
        "wire/refused-model-mismatch.json",
        &json!(mismatch),
    );
    assert!(pending(&runner, destination_ref));
    let started = call(
        &runner,
        &destination,
        "harness.host_start",
        json!({"plan":plan,"send_id":"dest-start","model":target_model}),
    )
    .await
    .unwrap();
    assert_eq!(started["started"], true, "{started}");
    assert!(!pending(&runner, destination_ref));
    let committed = management(&runner, &abort).await.unwrap_err();
    assert_eq!(committed.code, "harness_move_committed");
    evidence(
        &mut samples,
        "wire/refused-committed.json",
        &json!(committed),
    );
    frozen_reads(&runner, &source, "after-host-start", &mut samples).await;
    let mut wrong_preset = plan.clone();
    wrong_preset["compaction_item"]["preset"] = json!("other");
    let mismatch = call(
        &runner,
        &destination,
        "session.adopt",
        json!({"plan":wrong_preset,"send_id":"wrong-preset"}),
    )
    .await
    .unwrap_err();
    assert_eq!(mismatch.code, "harness_move_plan_mismatch");
    assert_eq!(
        mismatch.detail.as_ref().unwrap()["field"],
        "plan.compaction_item.preset"
    );
    evidence(
        &mut samples,
        "wire/refused-preset-mismatch.json",
        &json!(mismatch),
    );
    write_evidence(&samples);
    call(
        &runner,
        &destination,
        "session.adopt",
        json!({"plan":plan,"send_id":"dest-adopt"}),
    )
    .await
    .unwrap();
    paged(&runner, &destination, &list, tag).await;
    let marker = journal
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find_map(|row| {
            row["message"]["content"]
                .as_str()
                .filter(|text| text.starts_with("<thalamus-marker "))
                .map(str::to_owned)
        })
        .unwrap();
    let marker = claude_code::gateway::WrittenMarker {
        id: claude_code::journal::marker::id_of(&marker)
            .unwrap()
            .to_owned(),
        checkpoint: list["tag_floor"].as_u64().unwrap(),
    };
    assert_eq!(runner.compaction_cut(destination_ref).unwrap(), None);
    assert!(
        runner
            .compaction()
            .unwrap()
            .sessions
            .withheld_now(destination_ref, false)
            .unwrap()
            .is_some(),
        "no request may render before the move's waiting view is installed"
    );
    let before = claude.marker_body_reads(destination_ref).await;
    assert!(claude
        .marker_messages(destination_ref, &marker)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        claude.marker_body_reads(destination_ref).await,
        before,
        "gateway read an old body before installing the view"
    );

    let resume_root = rig.root.join("standalone-resume");
    let session = uuid::Uuid::parse_str(native).unwrap();
    let raw = resume(
        &executable,
        &cwd,
        &resume_root.join("as-written"),
        session,
        &journal,
    );
    let control = journal
        .lines()
        .filter(|line| !line.contains("\"type\":\"api-request\""))
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    let stripped = resume(
        &executable,
        &cwd,
        &resume_root.join("without-requests"),
        session,
        &control,
    );
    assert_eq!(without_device_id(&raw), without_device_id(&stripped));
    let body: Value = serde_json::from_str(&raw).unwrap();
    let messages = body["messages"].to_string();
    assert!(messages.contains("<thalamus-marker"), "{messages}");
    assert!(
        messages.contains(TAIL) && messages.contains(PROMPT),
        "{messages}"
    );
    for excluded in [
        "TOOL_TURN",
        "synthetic-signature",
        "Look at this.",
        "First.",
        "image/png",
    ] {
        assert!(
            !messages.contains(excluded),
            "old content {excluded}: {messages}"
        );
    }
    eprintln!(
        "HARNESS_MOVE_REQUEST_BYTES={} messages={}",
        raw.len(),
        body["messages"].as_array().unwrap().len()
    );
    install_waiting_view(&views, native, &list);
    let accepted = call(
        &runner,
        &destination,
        "session.send",
        json!({"send_id":"resumed","prompt":PROMPT}),
    )
    .await
    .unwrap();
    let finished = settle(&runner, &destination, &accepted["run_id"], 60).await;
    assert_eq!(finished["state"], "completed", "{finished}");
    let tagged_raw = first_request(&capture);
    let tagged: Value = serde_json::from_str(&tagged_raw).unwrap();
    let messages = tagged["messages"].to_string();
    assert!(
        messages.contains(&format!("§{tag}§ {TAIL}")),
        "old tag not rendered: {messages}"
    );
    assert!(
        messages.contains(SUMMARY) && messages.contains(PROMPT),
        "{messages}"
    );
    assert!(!views.join(format!("{native}.json")).exists());
    eprintln!(
        "HARNESS_MOVE_TAGGED_REQUEST_BYTES={} newest_old_tag={tag}",
        tagged_raw.len()
    );
    write_evidence(&samples);
    rig.running.shutdown().await;
}

fn write_evidence(samples: &BTreeMap<String, Value>) {
    if let Some(path) = std::env::var_os("THALAMUS_MOVE_EVIDENCE") {
        fs::write(path, serde_json::to_vec_pretty(samples).unwrap()).unwrap();
    }
}

fn move_in_facts(path: &Path) -> Value {
    let mut request: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    request.as_object_mut().unwrap().remove("now");
    request["session"]
        .as_object_mut()
        .unwrap()
        .remove("session");
    request
}

fn pending(runner: &Runner, reference: &str) -> bool {
    runner
        .store
        .read(reference, |tx| {
            tx.tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1)",
                [reference],
                |row| row.get(0),
            )
        })
        .unwrap()
}

async fn frozen_reads(
    runner: &Runner,
    source: &Binding,
    when: &str,
    samples: &mut BTreeMap<String, Value>,
) {
    let reply = call(
        runner,
        source,
        "session.send",
        json!({"prompt":"must not land","send_id":format!("refused-{when}")}),
    )
    .await
    .unwrap_err();
    assert_eq!(reply.code, "session_moving");
    evidence(samples, &format!("apps/send-{when}.json"), &json!(reply));
    for (name, request) in [
        ("head", json!({})),
        ("page", json!({"from_ordinal":1,"limit":2})),
    ] {
        let answer = call(runner, source, "session.read", request).await.unwrap();
        if name == "page" {
            assert_eq!(answer["messages"].as_array().unwrap().len(), 2);
        }
        evidence(samples, &format!("apps/read-{name}-{when}.json"), &answer);
    }
}

async fn paged(runner: &Runner, destination: &Binding, list: &Value, tag: u64) {
    let expected: Vec<_> = list["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["entry"].is_number())
        .map(|message| message["mid"].clone())
        .collect();
    let mut actual = Vec::new();
    for start in (1..=expected.len()).step_by(2) {
        let page = call(
            runner,
            destination,
            "session.read",
            json!({"from_ordinal":start,"limit":2}),
        )
        .await
        .unwrap();
        actual.extend(
            page["messages"]
                .as_array()
                .unwrap()
                .iter()
                .map(|message| message["mid"].clone()),
        );
    }
    assert_eq!(actual, expected);
    let mut provider = destination.clone();
    provider.role_versions = Some(BTreeMap::from([("compaction-runner".into(), "v1".into())]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let numbered = call(
        runner,
        &provider,
        "session.entries",
        json!({"select":{"by":"tags","tags":[tag]},"detail":"full"}),
    )
    .await
    .unwrap();
    let newest = numbered["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == list["newest"]["mid"])
        .unwrap_or_else(|| panic!("the old tag did not reach the moved head: {numbered}"));
    assert_eq!(
        newest["digest"], list["newest"]["digest"],
        "the move-in cursor must match Setup and notices"
    );
}

fn resume(
    executable: &Path,
    cwd: &Path,
    root: &Path,
    session: uuid::Uuid,
    journal: &str,
) -> String {
    let config = root.join("config");
    let path = claude_code::process::session_file(root, cwd, session);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, journal).unwrap();
    fs::write(root.join("mcp.json"), r#"{"mcpServers":{}}"#).unwrap();
    fs::write(root.join("system.txt"), "Synthetic harness move test.").unwrap();
    let (_server, port) =
        super::super::tests_claude_code_real::standin(&root.join("capture"), &json!({}));
    let mut child = Command::new(executable)
        .current_dir(cwd)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("HOME", root)
        .env("CLAUDE_CONFIG_DIR", &config)
        .env("XDG_CONFIG_HOME", root.join("xdg"))
        .env("XDG_CACHE_HOME", root.join("cache"))
        .env("LANG", "C.UTF-8")
        .env("ANTHROPIC_API_KEY", "synthetic-test-key")
        .env("ANTHROPIC_BASE_URL", format!("http://127.0.0.1:{port}"))
        .env("DISABLE_AUTO_COMPACT", "1")
        .env("CLAUDE_CODE_ELEGANT_MEADOW", "1")
        .env("DISABLE_AUTOUPDATER", "1")
        .env("DISABLE_TELEMETRY", "1")
        .env("DISABLE_ERROR_REPORTING", "1")
        .env("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
        .args([
            "-p",
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--verbose",
            "--tools",
            "",
            "--strict-mcp-config",
            "--setting-sources",
            "",
        ])
        .arg("--mcp-config")
        .arg(root.join("mcp.json"))
        .arg("--system-prompt-file")
        .arg(root.join("system.txt"))
        .args([
            "--permission-mode",
            "dontAsk",
            "--model",
            "claude-haiku-5-5",
            "--resume",
            &session.to_string(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(child.stdin.take().unwrap(), "{}", json!({"type":"user","message":{"role":"user","content":PROMPT},"session_id":session,"parent_tool_use_id":null})).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "Claude Code did not resume: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    first_request(&root.join("capture"))
}

fn first_request(capture: &Path) -> String {
    let captured = fs::read_to_string(capture.join("requests.jsonl")).unwrap();
    let mut kinds = Vec::new();
    for request in captured
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
    {
        kinds.push(request["kind"].to_string());
        // The stand-in labels requests without tools "side", including a normal
        // headless turn with tools disabled. Identify the turn by its unique prompt.
        if matches!(request["kind"].as_str(), Some("main" | "side")) {
            let raw = request["body"].as_str().unwrap();
            let body: Value = serde_json::from_str(raw).unwrap();
            if body["messages"].to_string().contains(PROMPT) {
                return raw.to_owned();
            }
        }
    }
    panic!(
        "the first resumed prompt wasn't sent to the stand-in (captured request kinds: {kinds:?})"
    );
}

async fn gateway(
    runner: &Runner,
    host: &Arc<ClaudeCodeHost>,
    port: u16,
) -> claude_code::gateway::Gateway {
    use claude_code::gateway::{self, tests as stand_in};
    let route = crate::routing::tests::Fake::new();
    *route.answer.lock().unwrap() =
        Ok(json!({"account":{"account_id":"acct-2","credential_id":stand_in::TWO}}));
    runner.set_routing(crate::routing::Relay::new(route));
    let gateway = gateway::Gateway::start(gateway::GatewayConfig {
        upstream: gateway::Upstream::plain_http(&format!("127.0.0.1:{port}")).unwrap(),
        sessions: host.clone(),
        vault: gateway::Vault::new(Arc::new(stand_in::FakeVault::new())),
    })
    .await
    .unwrap();
    host.set_gateway(gateway.base_url());
    gateway
}

fn install_waiting_view(folder: &Path, native: &str, list: &Value) {
    use cortexkit_role_compaction::{
        read::Role,
        view::{Edit, EditOp, InsertAt, InsertedMessage, View},
    };
    let through = list["newest"]["ordinal"].as_u64().unwrap() - 1;
    let cut = list["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["entry"] == through)
        .unwrap();
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new("head", Role::User, vec![SUMMARY.into()]),
                },
            ),
            Edit::new(
                1,
                EditOp::Cut {
                    through: cut["mid"].as_str().unwrap().into(),
                },
            ),
        ],
    );
    fs::create_dir_all(folder).unwrap();
    fs::write(
        folder.join(format!("{native}.json")),
        serde_json::to_vec(&json!({"view":view, "tag_checkpoint":list["tag_floor"]})).unwrap(),
    )
    .unwrap();
}

fn without_device_id(raw: &str) -> String {
    let body: Value = serde_json::from_str(raw).unwrap();
    let metadata: Value =
        serde_json::from_str(body["metadata"]["user_id"].as_str().unwrap()).unwrap();
    let device = metadata["device_id"].as_str().unwrap();
    assert_eq!(raw.matches(device).count(), 1);
    raw.replace(device, "<device>")
}
