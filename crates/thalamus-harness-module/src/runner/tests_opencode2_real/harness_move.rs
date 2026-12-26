use super::*;
use crate::RunnerAssembly;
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
use subc_protocol::Principal;

const TAIL: &str = "NEWEST-SYNTHETIC-ANSWER";
const PROMPT: &str = "FIRST-SYNTHETIC-PROMPT";
const SUMMARY: &str = "SYNTHETIC-MOVED-SUMMARY";
const BACK_PROMPT: &str = "FIRST-SYNTHETIC-OPENCODE-PROMPT";
const APP_SUMMARY: &str = "Carried summary";

enum AppMove {
    Forward,
    Reverse,
    BrocaFromClaude,
    /// OpenCode 2 to Claude Code through the app, a turn there, then on to Antigravity.
    ClaudeThenAntigravity,
}

pub(super) async fn call(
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

async fn app_call(
    runner: &Runner,
    binding: &Binding,
    method: &'static str,
    params: Value,
) -> Result<Value, Refusal> {
    let route = harness_move::admit(
        method,
        binding.principal.as_ref(),
        binding.stamp.is_some(),
        Some(binding),
    )?;
    let request = json!({"method": method, "params": params}).to_string();
    Box::pin(harness_move::serve_route(runner, route, request.as_bytes())).await
}

pub(super) async fn app_translate(
    runner: &Runner,
    source: &Binding,
    request: &Value,
) -> (Value, Value) {
    use base64::{engine::general_purpose::STANDARD, Engine};
    use sha2::{Digest, Sha256};

    assert_eq!(
        app_call(runner, source, harness_move::FREEZE, json!({}))
            .await
            .unwrap(),
        json!({"frozen": true, "busy": false})
    );
    let mut params = request["params"].clone();
    params.as_object_mut().unwrap().remove("session_ref");
    let translated = app_call(runner, source, harness_move::TRANSLATE, params)
        .await
        .unwrap();
    let id = &translated["list"]["id"];
    let mut mc = source.clone();
    mc.principal = Some(Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let mut raw = Vec::new();
    let mut offset = 0;
    loop {
        let page = app_call(
            runner,
            &mc,
            harness_move::LIST_PAGE,
            json!({"list_id": id, "offset": offset, "limit": 257}),
        )
        .await
        .unwrap();
        assert_eq!(page["offset"], offset);
        assert_eq!(page["list_id"], *id);
        raw.extend(
            STANDARD
                .decode(page["data_base64"].as_str().unwrap())
                .unwrap(),
        );
        match page["next_offset"].as_u64() {
            Some(next) => offset = next,
            None => break,
        }
    }
    assert_eq!(
        raw.len(),
        translated["list"]["bytes"].as_u64().unwrap() as usize
    );
    assert_eq!(
        translated["list"]["sha256"],
        format!("{:x}", Sha256::digest(&raw))
    );
    let artifacts = runner.test_move_artifacts(&source.session_ref().unwrap());
    assert_eq!(translated["session_id_new"], artifacts["session_id_new"]);
    assert_eq!(translated["session_ref_new"], artifacts["session_ref_new"]);
    assert_eq!(
        raw,
        fs::read(artifacts["move_list"].as_str().unwrap()).unwrap()
    );
    let list: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(
        translated["list"]["messages"],
        list["messages"].as_array().unwrap().len()
    );
    (artifacts, list)
}

pub(super) async fn app_install(
    runner: &Runner,
    source: &Binding,
    destination: &str,
    list: &Value,
) {
    let cut = list["newest"]["ordinal"].as_u64().unwrap() - 1;
    let cut = list["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["entry"] == cut)
        .unwrap();
    let receipt = harness_move::test_moved_view_receipt(
        destination,
        cut["mid"].as_str().unwrap(),
        list["tag_floor"].as_u64().unwrap(),
    );
    assert_eq!(
        app_call(runner, source, harness_move::INSTALL_VIEW, receipt)
            .await
            .unwrap(),
        json!({"installed": true})
    );
}

fn evidence(samples: &mut BTreeMap<String, Value>, file: &str, value: &Value) {
    samples.insert(file.into(), value.clone());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2; loopback model"]
async fn real_harness_move_broca_from_opencode() {
    const ID: &str = "ses_broca_move_source";
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_with("opencode-broca-move", Some(mc)).await;
    let client = rig.running.host().running_client().await.unwrap();
    assert_eq!(
        crate::opencode2::runner_hosts::client_version(&client)
            .await
            .unwrap(),
        super::binary_versions::executable_version(&rig.config.executable)
    );
    let mut source = rig.binding(ID);
    let stamp = source.stamp.as_mut().unwrap();
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.owner_authorized = true;
    stamp.attributes.agent_id = Some("synthetic-agent".into());
    stamp.project_id = Some("synthetic-project".into());
    let mut plan = plan(&["prefrontal-core"]);
    plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    let accepted = rig.call(&source, "session.send", json!({
        "prompt":"First turn for Model Runner", "send_id":"broca-first", "model":model(), "plan":plan,
    })).await;
    let finished = settle(&rig.runner, &source, &accepted["run_id"], 60).await;
    assert_eq!(finished["state"], "completed", "{finished}");
    rig.runner.set_harness_move_root(rig.root.clone());
    let native_id = rig
        .runner
        .session(&source.session_ref().unwrap())
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .id;
    let native: Value =
        serde_json::from_slice(&client.session_export(&native_id.0).await.unwrap().unwrap())
            .unwrap();
    assert_broca_export(&rig.runner, &source, Some(&native)).await;
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 and a move-proven Claude Code release; loopback model"]
async fn real_harness_move_broca_from_claude() {
    forward_move(
        "ses_1234567890abcdef1234567890abcdef",
        false,
        Some(AppMove::BrocaFromClaude),
    )
    .await;
}

async fn assert_broca_export(runner: &Runner, source: &Binding, native: Option<&Value>) {
    use sha2::{Digest, Sha256};

    let reference = source.session_ref().unwrap();
    let session = runner.session(&reference).unwrap().unwrap();
    let entries = runner
        .store
        .read(&reference, |tx| {
            let catalog = tx.entry_catalog(&session.lineage)?;
            let entries = tx
                .entry_page_index(
                    &session.lineage,
                    catalog.first_ordinal,
                    256,
                    64 * 1024 * 1024,
                )?
                .entries;
            assert_eq!(
                entries.last().map(|row| row.mid.as_str()),
                catalog.last_mid.as_deref()
            );
            Ok(entries)
        })
        .unwrap();
    let newest = &entries.last().unwrap().mid;
    assert_eq!(
        app_call(runner, source, harness_move::FREEZE, json!({}))
            .await
            .unwrap(),
        json!({"frozen":true,"busy":false})
    );
    let params = json!({"to":"broca","model":model(),"through_mid":newest});
    let reply = app_call(runner, source, harness_move::TRANSLATE, params.clone())
        .await
        .unwrap();
    assert_eq!(
        app_call(runner, source, harness_move::TRANSLATE, params)
            .await
            .unwrap(),
        reply
    );
    let read = |file: &Value| {
        let raw = fs::read(file["path"].as_str().unwrap()).unwrap();
        assert_eq!(file["sha256"], format!("{:x}", Sha256::digest(&raw)));
        serde_json::from_slice::<Value>(&raw).unwrap()
    };
    let export = read(&reply["source"]);
    let map = read(&reply["source_map"]);
    assert_eq!(reply["source"]["harness"], "opencode2");
    assert_eq!(reply["source"]["session"], export["info"]["id"]);
    assert_eq!(
        map["source"],
        json!({"harness":session.harness,"session":session.session})
    );
    let messages = export["messages"].as_array().unwrap();
    let rows = map["rows"].as_array().unwrap();
    assert_eq!(rows.len(), entries.len());
    let mut exported = messages.iter();
    let mut already_mapped = Vec::new();
    for (row, indexed) in rows.iter().zip(&entries) {
        assert_eq!(row["source_mid"], indexed.mid);
        assert_eq!(row["source_entry"], indexed.ordinal);
        if row["id"].is_null() {
            assert!(already_mapped.contains(&&row["merged_into"]), "{row}");
        } else {
            let message = exported.next().unwrap();
            assert_eq!(row["id"], message["id"]);
            if message["type"] != "idle" {
                already_mapped.push(&row["id"]);
            }
        }
    }
    assert!(exported.next().is_none());
    let tail = messages.last().unwrap();
    assert_eq!(rows.last().unwrap()["id"], tail["id"]);
    assert_eq!(tail["type"], "assistant");
    let parts = tail["content"].as_array().unwrap();
    assert!(parts
        .iter()
        .any(|part| part["type"] == "text" && !part["text"].as_str().unwrap().trim().is_empty()));
    assert!(!parts.iter().any(|part| part["type"] == "tool"));
    if let Some(native) = native {
        let (kept, dropped): (Vec<_>, Vec<_>) = native["messages"]
            .as_array()
            .unwrap()
            .iter()
            .partition(|message| rows.iter().any(|row| row["source_mid"] == message["id"]));
        assert_eq!(kept, messages.iter().collect::<Vec<_>>());
        eprintln!(
            "Model Runner OpenCode export omitted unindexed kinds: {:?}",
            dropped
                .iter()
                .map(|row| row["type"].as_str())
                .collect::<Vec<_>>()
        );
    } else {
        assert!(!messages.iter().any(|row| row["type"] == "compaction"));
        eprintln!("Model Runner Claude conversion omitted the destination-only compaction marker; {} idle placeholders, {} folded rows",
            messages.iter().filter(|row| row["type"] == "idle").count(),
            rows.iter().filter(|row| row["id"].is_null()).count());
    }
    assert_eq!(
        app_call(runner, source, harness_move::ABORT, json!({}))
            .await
            .unwrap(),
        json!({"aborted":true})
    );
    assert!(!Path::new(reply["source"]["path"].as_str().unwrap()).exists());
    assert!(!Path::new(reply["source_map"]["path"].as_str().unwrap()).exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 and a move-proven Claude Code release; loopback model"]
async fn real_harness_move_opencode_to_claude_and_abort() {
    forward_move("ses_1234567890abcdef1234567890abcdef", true, None).await;
    forward_move("00000000-0000-4000-8000-0000000000aa", false, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 and a move-proven Claude Code release; loopback model"]
async fn real_app_harness_move_opencode_to_claude() {
    forward_move(
        "ses_1234567890abcdef1234567890abcdef",
        false,
        Some(AppMove::Forward),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 and a move-proven Claude Code release; loopback model"]
async fn real_app_harness_move_claude_to_opencode() {
    forward_move(
        "ses_1234567890abcdef1234567890abcdef",
        true,
        Some(AppMove::Reverse),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2, a move-proven Claude Code release, the pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, the module image and python3; loopback models"]
async fn real_app_harness_move_claude_to_antigravity() {
    forward_move(
        "ses_1234567890abcdef1234567890abcdef",
        false,
        Some(AppMove::ClaudeThenAntigravity),
    )
    .await;
}

async fn forward_move(route_name: &str, round_trip: bool, app: Option<AppMove>) {
    const ID: &str = "ses_harness_move_source";
    use super::super::tests_claude_code_real::{real_claude_version, standin};
    let claude_version = real_claude_version();
    assert!(matches!(
        claude_version,
        "2.1.358"
            | "2.1.357"
            | "2.1.356"
            | "2.1.355"
            | "2.1.354"
            | "2.1.353"
            | "2.1.352"
            | "2.1.351"
            | "2.1.350"
            | "2.1.349"
            | "2.1.348"
            | "2.1.347"
            | "2.1.346"
            | "2.1.341"
            | "2.1.337"
            | "2.1.336"
            | "2.1.335"
            | "2.1.332"
    ));
    if app.is_some() {
        assert!(
            matches!(
                claude_version,
                crate::claude_code::process::PINNED_VERSION | "2.1.357"
            ),
            "app moves need the default or rollback Claude Code, got {claude_version}"
        );
    }
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let mut rig = Rig::start_with("opencode-claude-move", Some(mc.clone())).await;
    let client = rig.running.host().running_client().await.unwrap();
    assert_eq!(
        crate::opencode2::runner_hosts::client_version(&client)
            .await
            .unwrap(),
        super::binary_versions::executable_version(&rig.config.executable)
    );
    let (seed, mut template) = moved_rows::template(&rig).await;
    let (landed_tool, landed) = super::promote::landed_person_round(&rig, json!("queue")).await;
    let tool = template
        .iter()
        .position(|row| {
            row["content"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|part| part["type"] == "tool")
        })
        .unwrap();
    template[tool] = landed_tool;
    template.insert(tool + 1, landed.clone());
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
    let cwd = source.project_root().unwrap().canonicalize().unwrap();
    #[cfg(unix)]
    let alias = {
        let alias = rig.root.join("project-symlink");
        std::os::unix::fs::symlink(&cwd, &alias).unwrap();
        alias
    };
    #[cfg(not(unix))]
    let alias = cwd.clone();
    source.set_folder(alias.to_str().unwrap());
    moved_rows::import(&rig, ID, &alias, &rows);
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
    rig.running.release().await;
    let executable = PathBuf::from(std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").unwrap());
    let config = claude_code::Config {
        executable: executable.clone(),
        version: claude_version.into(),
        plugin: Some(
            PathBuf::from(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../thalamus-harness-module"
            ))
            .join("../../claude-code-plugin/thalamus"),
        ),
        fork_tools: false,
    };
    let claude = ClaudeCodeHost::new(rig.ledger.clone(), config, &rig.root);
    let to_agy = matches!(app, Some(AppMove::ClaudeThenAntigravity));
    let agy = to_agy.then(|| {
        super::harness_move_agy::antigravity_host(
            &rig,
            std::env::var_os("THALAMUS_ANTIGRAVITY_BIN").unwrap_or_else(|| {
                panic!(
                    "set THALAMUS_ANTIGRAVITY_BIN to Antigravity {}",
                    crate::antigravity::PINNED_VERSION
                )
            }),
        )
    });
    let opencode = Arc::new(crate::opencode2::Opencode2Host::new(
        rig.ledger.clone(),
        rig.config.clone(),
        &rig.root,
    ));
    opencode.set_generation(rig.generation + 1);
    opencode.set_secrets(rig.secrets.clone());
    let mut hosts = BTreeMap::from([
        (
            crate::runner::host::OPENCODE2.into(),
            opencode.clone() as Arc<dyn super::super::host::Host>,
        ),
        (
            claude_code::HARNESS.into(),
            claude.clone() as Arc<dyn super::super::host::Host>,
        ),
    ]);
    if let Some(agy) = &agy {
        hosts.insert(
            crate::runner::host::ANTIGRAVITY.into(),
            agy.clone() as Arc<dyn super::super::host::Host>,
        );
    }
    let runner = Runner::with_hosts(
        rig.store.clone(),
        crate::high_water::test_handle(&rig.store),
        rig.ledger.clone(),
        hosts,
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
    rig.running = crate::opencode2::start(&runner, opencode.clone())
        .await
        .unwrap();
    opencode.start_server().await.unwrap();
    runner.background_recovery().await;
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
    let agy_out = rig.root.join("agy-upstream");
    let _agy = match &agy {
        Some(agy) => {
            let (upstream, addr) = super::harness_move_agy::upstream(&agy_out);
            let running =
                super::harness_move_agy::start_antigravity(&runner, &rig, agy, addr).await;
            Some((upstream, running))
        }
        None => None,
    };

    let mut samples = BTreeMap::new();
    let target_model = json!({"provider":"anthropic","model":"claude-haiku-5-5"});
    let translate = json!({"method":harness_move::TRANSLATE,"params":{"session_ref":source_ref,"to":"claude-code","session_name":route_name,"through_mid":newest,"model":target_model}});
    let abort = json!({"method":harness_move::ABORT,"params":{"session_ref":source_ref}});
    let mut same_route = translate.clone();
    same_route["params"]["session_ref"] = json!(super::super::route_session_ref(
        claude_code::HARNESS,
        route_name
    ));
    let refusal = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        management(&runner, &same_route),
    )
    .await
    .expect("an invalid source must not wait on its own send gate")
    .unwrap_err();
    assert_eq!(refusal.code, "session_not_found");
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
        let path = Path::new(reply["move_list"].as_str().unwrap());
        let list: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(list["session"]["session"], route_name);
        move_in_facts(path)
    };
    let first = management(&runner, &translate).await.unwrap();
    assert_eq!(management(&runner, &translate).await.unwrap(), first);
    let mut renamed = translate.clone();
    renamed["params"]["session_name"] = json!("another-route");
    let refusal = management(&runner, &renamed).await.unwrap_err();
    assert_eq!(refusal.code, "invalid_params");
    assert_eq!(
        move_in_facts(Path::new(first["move_list"].as_str().unwrap())),
        preview
    );
    assert_eq!(first["session_id_new"], route_name);
    let native = first["native_session_id"].as_str().unwrap();
    assert_ne!(native, route_name);
    let reference = first["session_ref_new"].as_str().unwrap();
    let expected = claude_code::process::session_file(
        &rig.root.join("claude-code/sessions").join(native),
        &cwd,
        uuid::Uuid::parse_str(native).unwrap(),
    );
    assert_eq!(Path::new(first["file"].as_str().unwrap()), expected);
    fs::remove_file(&expected).unwrap();
    let mut missing = source.clone();
    missing.identity = BindIdentity::new(claude_code::HARNESS, route_name);
    let refused = call(
        &runner,
        &missing,
        "harness.host_start",
        json!({
            "plan":plan,"send_id":"dest-start-missing-file","model":target_model,
        }),
    )
    .await
    .unwrap_err();
    assert!(
        refused.message.contains("abort is still available"),
        "{refused:?}"
    );
    assert!(pending(&runner, reference));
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

    let app_forward = matches!(app, Some(AppMove::Forward | AppMove::ClaudeThenAntigravity));
    let (moved, list) = if app_forward {
        let (moved, list) = app_translate(&runner, &source, &translate).await;
        app_install(&runner, &source, route_name, &list).await;
        (moved, list)
    } else {
        let moved = management(&runner, &translate).await.unwrap();
        let list = serde_json::from_slice(&fs::read(moved["move_list"].as_str().unwrap()).unwrap())
            .unwrap();
        (moved, list)
    };
    evidence(
        &mut samples,
        "wire/translate-reply.json",
        &json!({"result":moved}),
    );
    let messages = list["messages"].as_array().unwrap();
    assert!(messages
        .iter()
        .any(|row| row["entry"].is_null() && row["merged_into"].is_number()));
    assert!(messages
        .iter()
        .filter(|row| row["source_entry"].is_number())
        .all(|row| row["source_mid"].is_string()));
    evidence(&mut samples, "move-list.json", &list);
    assert_eq!(moved["session_id_new"], route_name);
    assert_eq!(
        list["session"],
        json!({
            "runner": crate::MODULE_ID, "harness": "claude-code", "session": route_name,
        })
    );
    let new_native = moved["native_session_id"].as_str().unwrap();
    assert_ne!(native, new_native);
    assert_ne!(route_name, new_native);
    let native = new_native;
    let destination_ref = moved["session_ref_new"].as_str().unwrap();
    assert!(pending(&runner, destination_ref));
    let journal = fs::read_to_string(moved["file"].as_str().unwrap()).unwrap();
    for kept in ["mcp__thalamus__", "synthetic-signature", "image/png", TAIL] {
        assert!(journal.contains(kept), "missing {kept}");
    }
    let mut destination = source.clone();
    destination.identity = BindIdentity::new(claude_code::HARNESS, route_name);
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
    let record = runner.session(destination_ref).unwrap().unwrap();
    assert_eq!(record.session, route_name);
    assert!(
        matches!(record.content, Some(super::super::store::harness_content::ContentLocator::ClaudeCode {file, session})
        if session == native && file == Path::new(moved["file"].as_str().unwrap()))
    );
    let committed = management(&runner, &abort).await.unwrap_err();
    assert_eq!(
        committed.code,
        if app_forward {
            "harness_move_past_no_return"
        } else {
            "harness_move_committed"
        }
    );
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
    if round_trip {
        write_evidence(&samples);
    }
    call(
        &runner,
        &destination,
        "session.adopt",
        json!({"plan":plan,"send_id":"dest-adopt"}),
    )
    .await
    .unwrap();
    paged(&runner, &destination, &list, tag).await;
    let marker_text = journal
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
        id: claude_code::journal::marker::id_of(&marker_text)
            .unwrap()
            .to_owned(),
        checkpoint: tag - 1,
    };
    if !matches!(app, Some(AppMove::Reverse)) {
        assert_eq!(
            marker_text,
            claude_code::journal::marker::text(&marker.id, marker.checkpoint)
        );
    }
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
    if !app_forward {
        install_waiting_view(&views, route_name, &list);
    }
    after_pages_below_cut(&runner, &destination, &list).await;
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
    if matches!(app, Some(AppMove::BrocaFromClaude)) {
        assert_broca_export(&runner, &destination, None).await;
        rig.running.shutdown().await;
        return;
    }
    if to_agy {
        // The Claude Code head, a turn after its own move, moves on to Antigravity.
        let claude_ref = destination.session_ref().unwrap();
        let record = runner.session(&claude_ref).unwrap().unwrap();
        let newest = runner
            .store
            .read(&claude_ref, |tx| tx.entry_catalog(&record.lineage))
            .unwrap()
            .last_mid
            .unwrap();
        super::harness_move_agy::move_and_continue(
            &runner,
            &destination,
            &claude_ref,
            &newest,
            &plan,
            &agy_out,
            None,
        )
        .await;
        rig.running.shutdown().await;
        return;
    }
    let tagged_raw = first_request(&capture);
    let tagged: Value = serde_json::from_str(&tagged_raw).unwrap();
    let messages = tagged["messages"].to_string();
    assert!(
        messages.contains(&format!("§{tag}§ {TAIL}")),
        "old tag not rendered: {messages}"
    );
    assert!(
        messages.contains(if app_forward { APP_SUMMARY } else { SUMMARY })
            && messages.contains(&format!("§{}§ {PROMPT}", tag + 1)),
        "{messages}"
    );
    assert!(!views.join(format!("{route_name}.json")).exists());
    eprintln!(
        "HARNESS_MOVE_TAGGED_REQUEST_BYTES={} newest_old_tag={tag}",
        tagged_raw.len()
    );
    if round_trip {
        write_evidence(&samples);
        reverse_round_trip(
            &rig,
            &runner,
            &destination,
            &source,
            &plan,
            (!matches!(app, Some(AppMove::Reverse))).then_some(views.as_path()),
            &landed,
        )
        .await;
    }
    rig.running.shutdown().await;
}

async fn reverse_round_trip(
    rig: &Rig,
    runner: &Runner,
    source: &Binding,
    original: &Binding,
    plan: &Value,
    views: Option<&Path>,
    landed: &Value,
) {
    let mut samples = BTreeMap::new();
    let source_ref = source.session_ref().unwrap();
    let record = runner.session(&source_ref).unwrap().unwrap();
    let catalog = runner
        .store
        .read(&source_ref, |tx| tx.entry_catalog(&record.lineage))
        .unwrap();
    let newest = catalog.last_mid.unwrap();
    let last = call(
        runner,
        source,
        "session.read",
        json!({"from_ordinal":catalog.end - 1,"limit":1}),
    )
    .await
    .unwrap();
    assert_eq!(last["messages"][0]["mid"], newest);
    let new_answer = last["messages"][0]["message"]["content"].to_string();
    let answer = serde_json::from_str::<String>(&new_answer)
        .ok()
        .or_else(|| {
            last["messages"][0]["message"]["content"]
                .as_array()?
                .iter()
                .find_map(|part| part["text"].as_str().map(str::to_owned))
        })
        .unwrap_or_else(|| panic!("the Claude turn has no answer: {last}"));
    assert!(!answer.is_empty() && answer != TAIL);
    let tag = runner
        .store
        .read(&source_ref, |tx| tx.highest_given())
        .unwrap()
        .unwrap();
    let target_model = model();
    let translate = json!({"method":harness_move::TRANSLATE,"params":{
        "session_ref":source_ref,"to":"opencode2","through_mid":newest,"model":target_model
    }});
    let abort = json!({"method":harness_move::ABORT,"params":{"session_ref":source_ref}});
    evidence(&mut samples, "wire/translate-request.json", &translate);
    evidence(&mut samples, "wire/abort-request.json", &abort);
    let reply = management(runner, &abort).await.unwrap();
    assert_eq!(reply, json!({"aborted":false}));
    evidence(
        &mut samples,
        "wire/abort-noop.json",
        &json!({"result":reply}),
    );

    let mut dry_run = translate.clone();
    dry_run["params"]["dry_run"] = json!(true);
    let preview = management(runner, &dry_run).await.unwrap();
    assert!(preview.get("would_refuse").is_none(), "{preview}");
    assert!(runner.store.cuts.gate.check(&source_ref).is_ok());
    let client = rig.running.host().running_client().await.unwrap();
    fs::write(rig.root.join(".test-lose-harness-import-reply"), b"").unwrap();
    let lost = management(runner, &translate).await.unwrap_err();
    assert_eq!(lost.message, "synthetic lost import reply");
    let native = lost.detail.as_ref().unwrap()["native"].as_str().unwrap();
    assert!(
        client.session(native).await.unwrap().is_some(),
        "the import landed despite the lost result"
    );
    assert_eq!(
        management(runner, &abort).await.unwrap(),
        json!({"aborted":true})
    );
    assert!(
        client.session(native).await.unwrap().is_none(),
        "abort did not clean up the landed import"
    );
    assert!(runner.store.cuts.gate.check(&source_ref).is_ok());

    let first = if views.is_none() {
        app_translate(runner, source, &translate).await.0
    } else {
        management(runner, &translate).await.unwrap()
    };
    let first_id = first["session_id_new"].as_str().unwrap();
    let first_ref = first["session_ref_new"].as_str().unwrap();
    if views.is_some() {
        assert_eq!(management(runner, &translate).await.unwrap(), first);
    }
    assert!(pending(runner, first_ref));
    assert!(first.get("file").is_none());
    let staging = Path::new(first["move_list"].as_str().unwrap())
        .parent()
        .unwrap();
    let files = fs::read_dir(staging)
        .unwrap()
        .map(|file| file.unwrap().file_name())
        .collect::<Vec<_>>();
    assert_eq!(files, [std::ffi::OsString::from("move-list.json")]);
    assert_eq!(
        move_in_facts(Path::new(preview["move_list"].as_str().unwrap())),
        move_in_facts(Path::new(first["move_list"].as_str().unwrap())),
    );
    assert!(client.session(first_id).await.unwrap().is_some());
    let raw_uuid = uuid::Uuid::parse_str(first_id.strip_prefix("ses_").unwrap()).unwrap();
    let journal = claude_code::process::session_file(
        &rig.root
            .join("claude-code/sessions")
            .join(raw_uuid.to_string()),
        source.project_root().unwrap(),
        raw_uuid,
    );
    fs::create_dir_all(journal.parent().unwrap()).unwrap();
    fs::write(&journal, "unrelated Claude Code file").unwrap();
    let removed = if views.is_none() {
        app_call(runner, source, harness_move::ABORT, json!({}))
            .await
            .unwrap()
    } else {
        management(runner, &abort).await.unwrap()
    };
    assert_eq!(removed, json!({"aborted":true}));
    assert_eq!(
        fs::read_to_string(journal).unwrap(),
        "unrelated Claude Code file"
    );
    assert!(!pending(runner, first_ref));
    assert!(!Path::new(first["move_list"].as_str().unwrap()).exists());
    assert!(client.session(first_id).await.unwrap().is_none());
    assert!(runner.store.cuts.gate.check(&source_ref).is_ok());
    evidence(
        &mut samples,
        "wire/abort-removed.json",
        &json!({"result":removed}),
    );

    let (moved, list) = if views.is_none() {
        let (moved, list) = app_translate(runner, source, &translate).await;
        app_install(
            runner,
            source,
            moved["session_id_new"].as_str().unwrap(),
            &list,
        )
        .await;
        (moved, list)
    } else {
        let moved = management(runner, &translate).await.unwrap();
        let list: Value =
            serde_json::from_slice(&fs::read(moved["move_list"].as_str().unwrap()).unwrap())
                .unwrap();
        (moved, list)
    };
    let native = moved["session_id_new"].as_str().unwrap();
    assert_ne!(native, first_id);
    assert_ne!(native, original.identity.session);
    evidence(
        &mut samples,
        "wire/translate-reply.json",
        &json!({"result":moved}),
    );
    evidence(&mut samples, "move-list.json", &list);
    assert_eq!(list["session"]["harness"], "opencode2");
    write_reverse_evidence(&samples);
    let imported = client.messages(native, "asc", None, 50).await.unwrap().0;
    let marker = imported
        .iter()
        .find(|row| row["type"] == "compaction")
        .unwrap();
    assert_eq!(
        marker["metadata"]["cortexkit_checkpoint"]["checkpoint"],
        tag - 1
    );
    let text = &landed["text"];
    let (at, person) = imported
        .iter()
        .enumerate()
        .find(|(_, row)| row["text"] == *text)
        .unwrap();
    assert!(
        imported[at - 1]["content"]
            .as_array()
            .unwrap()
            .iter()
            .any(|part| {
                part["type"] == "tool"
                    && part["state"]["status"] == "completed"
                    && part["state"]["content"].to_string().contains("PROBE_TOOL")
            }),
        "the result beside the person's row wasn't imported: {imported:?}"
    );
    let stable = |mut row: Value| {
        let fields = row.as_object_mut().unwrap();
        // The live delivery receipt, timestamps and ids describe the original send.
        // Compare only the fields the imported user row should keep.
        for key in ["id", "sessionID", "time", "metadata"] {
            fields.remove(key);
        }
        serde_json::to_string(&row).unwrap()
    };
    assert_eq!(stable(person.clone()), stable(landed.clone()));
    let mut destination = original.clone();
    destination.identity = BindIdentity::new(crate::runner::host::OPENCODE2, native);
    frozen_reads(runner, source, "before-host-start", &mut samples).await;
    let refused = call(
        runner,
        &destination,
        "harness.host_start",
        json!({
            "plan":plan,"send_id":"reverse-wrong-model","model":{"provider":"probe","model":"other"}
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "harness_move_plan_mismatch");
    assert_eq!(refused.detail.as_ref().unwrap()["field"], "model");
    evidence(
        &mut samples,
        "wire/refused-model-mismatch.json",
        &json!(refused),
    );
    let destination_ref = destination.session_ref().unwrap();
    assert!(pending(runner, &destination_ref));
    let started = call(
        runner,
        &destination,
        "harness.host_start",
        json!({"plan":plan,"send_id":"reverse-start","model":target_model}),
    )
    .await
    .unwrap();
    assert_eq!(started["started"], true);
    assert!(!pending(runner, &destination_ref));
    let refused = management(runner, &abort).await.unwrap_err();
    assert_eq!(
        refused.code,
        if views.is_none() {
            "harness_move_past_no_return"
        } else {
            "harness_move_committed"
        }
    );
    evidence(&mut samples, "wire/refused-committed.json", &json!(refused));
    frozen_reads(runner, source, "after-host-start", &mut samples).await;
    assert!(runner
        .store
        .cuts
        .gate
        .check(&original.session_ref().unwrap())
        .is_err());
    let mut wrong_preset = plan.clone();
    wrong_preset["compaction_item"]["preset"] = json!("other");
    let refused = call(
        runner,
        &destination,
        "session.adopt",
        json!({"plan":wrong_preset,"send_id":"reverse-wrong-preset"}),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "harness_move_plan_mismatch");
    assert_eq!(
        refused.detail.as_ref().unwrap()["field"],
        "plan.compaction_item.preset"
    );
    evidence(
        &mut samples,
        "wire/refused-preset-mismatch.json",
        &json!(refused),
    );
    call(
        runner,
        &destination,
        "session.adopt",
        json!({"plan":plan,"send_id":"reverse-adopt"}),
    )
    .await
    .unwrap();
    write_reverse_evidence(&samples);
    // Adoption can reply before the OpenCode driver has indexed the imported rows.
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while runner.intake_running(&destination_ref) {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the adopted OpenCode head did not finish its history intake");
    paged(runner, &destination, &list, tag).await;
    let moved_runs = same_runs(runner, (source, catalog.end - 1), &destination, &list).await;
    let before = call(
        runner,
        &destination,
        "session.read",
        json!({"from_ordinal":1,"limit":2}),
    )
    .await
    .unwrap();
    evidence(&mut samples, "apps/read-destination-page.json", &before);
    write_reverse_evidence(&samples);

    if let Some(views) = views {
        install_waiting_view(views, native, &list);
    }
    after_pages_below_cut(runner, &destination, &list).await;
    let accepted = call(
        runner,
        &destination,
        "session.send",
        json!({"send_id":"reverse-resumed","prompt":BACK_PROMPT}),
    )
    .await
    .unwrap();
    evidence(&mut samples, "apps/send-destination.json", &accepted);
    let finished = settle(runner, &destination, &accepted["run_id"], 60).await;
    assert_eq!(finished["state"], "completed", "{finished}");
    let moved_count = moved_runs.len() as u64;
    assert_eq!(
        runs(runner, &destination, moved_count).await[..moved_runs.len()],
        moved_runs[..],
        "the first new turn changed the runs of the moved messages"
    );
    assert!(
        moved_runs
            .iter()
            .all(|(_, run, _)| *run != accepted["run_id"]),
        "the first new turn has the run of an old one"
    );
    let messages = rig
        .captures()
        .into_iter()
        .map(|request| request["body"]["messages"].clone())
        .find(|messages| messages.to_string().contains(BACK_PROMPT))
        .unwrap();
    let conversation = messages
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] != "system")
        .cloned()
        .collect::<Vec<_>>();
    let first_new_tag = tag + 1;
    let tail_and_prompt = [
        json!({"role":"assistant","content":format!("§{tag}§ {answer}")}),
        json!({"role":"user","content":format!("§{first_new_tag}§ {BACK_PROMPT}")}),
    ];
    if views.is_none() {
        assert!(conversation.ends_with(&tail_and_prompt), "{conversation:?}");
        let summary = &conversation[..conversation.len() - 2];
        assert!(
            summary
                .iter()
                .any(|message| message["content"].to_string().contains(APP_SUMMARY)),
            "{summary:?}"
        );
        assert!(!messages.to_string().contains("SYNTHETIC-MERGED-PERSON"));
    } else {
        assert_eq!(
            conversation,
            [
                vec![json!({"role":"user","content":SUMMARY})],
                tail_and_prompt.into()
            ]
            .concat()
        );
    }
    evidence(
        &mut samples,
        "apps/first-opencode-request-messages.json",
        &messages,
    );
    write_reverse_evidence(&samples);
}

fn write_reverse_evidence(samples: &BTreeMap<String, Value>) {
    if let Some(path) = std::env::var_os("THALAMUS_MOVE_REVERSE_EVIDENCE") {
        fs::write(path, serde_json::to_vec_pretty(samples).unwrap()).unwrap();
    }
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
    assert_eq!(
        reply.message,
        "This agent is being moved between computers or between harnesses. Try again when the move is complete."
    );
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

/// The run of each of the first `count` messages that `session.read` serves, by message id, and
/// whether the message is the run's final one.
async fn runs(runner: &Runner, binding: &Binding, count: u64) -> Vec<(String, Value, bool)> {
    let mut runs = Vec::new();
    let mut next = 1;
    while next <= count {
        let request = json!({"from_ordinal":next,"limit":2});
        let page = call(runner, binding, "session.read", request)
            .await
            .unwrap();
        for message in page["messages"].as_array().unwrap() {
            let run = &message["run"];
            runs.push((
                message["mid"].as_str().unwrap().to_owned(),
                run["run_id"].clone(),
                run["final"] == true,
            ));
        }
        next += 2;
    }
    runs
}

/// Each moved message reads under the run it had at the source, and the last message of a run
/// is its final one.
async fn same_runs(
    runner: &Runner,
    source: (&Binding, u64),
    destination: &Binding,
    list: &Value,
) -> Vec<(String, Value, bool)> {
    let before = runs(runner, source.0, source.1).await;
    let count = list["newest"]["ordinal"].as_u64().unwrap();
    let after = runs(runner, destination, count).await;
    let find = |rows: &[(String, Value, bool)], mid: &Value| {
        let row = rows.iter().find(|(own, ..)| *mid == own.as_str());
        row.unwrap_or_else(|| panic!("{mid} isn't in {rows:?}"))
            .1
            .clone()
    };
    let mut carried = 0;
    for row in list["messages"].as_array().unwrap() {
        if row["entry"].is_null() || row["source_mid"].is_null() {
            continue;
        }
        let run = find(&before, &row["source_mid"]);
        carried += usize::from(run.is_string());
        assert_eq!(find(&after, &row["mid"]), run, "{row}");
    }
    assert!(
        carried > 0,
        "no message of the source has a run: {before:?}"
    );
    for (at, (mid, run, is_final)) in after.iter().enumerate() {
        let last = run.is_string() && after[at + 1..].iter().all(|(_, later, _)| later != run);
        assert_eq!(*is_final, last, "{mid}: {after:?}");
    }
    after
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

async fn after_pages_below_cut(runner: &Runner, destination: &Binding, list: &Value) {
    // The search indexer catches up on a moved session by paging `session.entries`
    // with `by: after` from the start. Below the waiting view's cut that read is
    // answered from the moved history, above it from the waiting view's window, which
    // holds the newest moved entry the view leaves visible, so the pages must join
    // into the move list's destination entries in order, with nothing missing or
    // repeated. The waiting view cuts through the entry before the newest, so
    // ordinals 1 through that cut are the below-cut history and the newest follows
    // as the window's entry.
    let newest_ordinal = list["newest"]["ordinal"].as_u64().unwrap();
    assert!(
        newest_ordinal >= 2,
        "the moved history needs a below-cut entry and a window entry: {list}"
    );
    let through = newest_ordinal - 1;
    let mut expected_below: Vec<(u64, String)> = list["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| {
            let ordinal = row["entry"].as_u64()?;
            (ordinal <= through).then(|| (ordinal, row["mid"].as_str().unwrap().to_owned()))
        })
        .collect();
    expected_below.sort_by_key(|(ordinal, _)| *ordinal);
    assert_eq!(
        expected_below.len() as u64,
        through,
        "the move list leaves out a below-cut entry: {list}"
    );
    for (index, (ordinal, _)) in expected_below.iter().enumerate() {
        assert_eq!(
            *ordinal,
            index as u64 + 1,
            "the move list's below-cut ordinals skip: {list}"
        );
    }
    let mut provider = destination.clone();
    provider.role_versions = Some(BTreeMap::from([("compaction-runner".into(), "v1".into())]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let mut after: Option<u64> = None;
    let mut collected: Vec<(u64, String)> = Vec::new();
    loop {
        let select = match after {
            None => json!({"by":"after","limit":2}),
            Some(cursor) => json!({"by":"after","after_ordinal":cursor,"limit":2}),
        };
        let page = call(
            runner,
            &provider,
            "session.entries",
            json!({"select":select,"detail":"full"}),
        )
        .await
        .unwrap();
        let entries = page["entries"]
            .as_array()
            .unwrap_or_else(|| panic!("the after read has no entries: {page}"));
        if entries.is_empty() {
            break;
        }
        for entry in entries {
            let ordinal = entry["ordinal"]
                .as_u64()
                .unwrap_or_else(|| panic!("an entry has no ordinal: {page}"));
            let mid = entry["mid"]
                .as_str()
                .unwrap_or_else(|| panic!("an entry has no mid: {page}"))
                .to_owned();
            if let Some((last, _)) = collected.last() {
                assert!(
                    ordinal > *last,
                    "the after pages came back out of order or repeated: {page}"
                );
            }
            collected.push((ordinal, mid));
        }
        let last = entries.last().unwrap()["ordinal"].as_u64().unwrap();
        assert_ne!(
            Some(last),
            after,
            "the after read did not advance past its cursor: {page}"
        );
        after = Some(last);
    }
    assert!(
        !collected.is_empty(),
        "the after read from the start served no entries"
    );
    for (index, (ordinal, _)) in collected.iter().enumerate() {
        assert_eq!(
            *ordinal,
            index as u64 + 1,
            "an entry is missing or duplicated: {collected:?}"
        );
    }
    assert_eq!(
        collected.len() as u64,
        newest_ordinal,
        "the after read missed the window's entries: {collected:?}"
    );
    assert_eq!(
        &collected[..through as usize],
        &expected_below[..],
        "the entries below the cut differ from the move list"
    );
    assert_eq!(
        collected.last().unwrap().1,
        list["newest"]["mid"].as_str().unwrap(),
        "the window's newest differs from the move list"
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

pub(super) async fn gateway(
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
