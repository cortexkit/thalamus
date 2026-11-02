pub use super::crash::private_dir;
use super::{crash, model, native, route};
#[path = "compaction_capture.rs"]
mod capture;
#[path = "kit_bus.rs"]
mod kit_bus;
use cortexkit_role_harness::{
    Harness, HarnessError, KillPoint, KillReport, PointDeclaration, RouteStamp, ScopeStamp, Trigger,
};
use cortexkit_role_llm_runner_conformance::{
    Capability, LlmRunnerSubject, ModelRequestObservation, RunnerRoute as _, Script, ScriptedPart,
    ScriptedTurn, ToolResultObservation,
};
use cortexkit_test_support::ckdev_binary;
use serde_json::{json, Map, Value};
use std::{
    collections::BTreeSet,
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::{Child, Command},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

/// The member of a scripted tool result that the conformance provider
/// (`src/provider.rs`, `MCP_RESULT`) answers verbatim as the MCP tool result.
const MCP_RESULT: &str = "conformance_mcp_result";

fn output_refs_provider(session: &str) -> Option<&'static str> {
    // OpenAI content deltas merge adjacent text parts. The shared scanner samples
    // include unfinished code fences, so their text-part boundaries must survive.
    session
        .contains("output_refs_shared_samples")
        .then_some(ANTHROPIC_PROVIDER)
}

/// A scripted result the provider answers as an MCP tool result holding one PNG image.
fn image_result(bytes: &[u8]) -> Value {
    let data = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, bytes);
    json!({
        (MCP_RESULT): {"content":[{"type":"image","mimeType":"image/png","data":data}],"isError":false}
    })
}

/// A scripted result the provider answers as an MCP tool result with no text blocks and
/// `texts` as its `structuredContent`.
fn structured_result(texts: &[String]) -> Value {
    json!({
        (MCP_RESULT): {"content":[],"structuredContent":texts,"isError":false}
    })
}

/// Build only shapes OpenCode can retain in its output string and attachments.
/// Empty text before non-empty text cannot survive its newline join as a block.
fn numbering_result(
    marker: &str,
    blocks: &[cortexkit_role_llm_runner::tags::ToolResultBlock<'_>],
) -> Option<Value> {
    use cortexkit_role_llm_runner::tags::ToolResultBlock;
    if blocks
        .iter()
        .any(|block| matches!(block, ToolResultBlock::Text(text) if text.is_empty()))
        && blocks
            .iter()
            .any(|block| matches!(block, ToolResultBlock::Text(text) if !text.is_empty()))
    {
        return None;
    }
    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+ip1sAAAAASUVORK5CYII=";
    if blocks.contains(&ToolResultBlock::Media) {
        let pdf = base64::Engine::encode(&base64::engine::general_purpose::STANDARD,
            b"%PDF-1.4\n1 0 obj<</Type/Catalog/Pages 2 0 R>>endobj\n2 0 obj<</Type/Pages/Count 0/Kids[]>>endobj\ntrailer<</Root 1 0 R>>\n%%EOF\n");
        let mut attachments = Vec::new();
        let mut texts = Vec::new();
        for block in blocks {
            let (mime, data) = match block {
                ToolResultBlock::Text(text) => {
                    texts.push(*text);
                    continue;
                }
                ToolResultBlock::Image => ("image/png", PNG),
                ToolResultBlock::Media => ("application/pdf", pdf.as_str()),
                _ => return None,
            };
            attachments.push(
                json!({"type":"file","mime":mime,"url":format!("data:{mime};base64,{data}")}),
            );
        }
        return Some(json!({(MCP_RESULT):{
            "output":texts.join("\n"), "attachments":attachments,
            "metadata":{"aft":{"numbering_marker":marker}}
        }}));
    }
    let mut content = Vec::new();
    for block in blocks {
        content.push(match block {
            ToolResultBlock::Text(text) => json!({"type":"text","text":text}),
            ToolResultBlock::Image => json!({"type":"image","mimeType":"image/png","data":PNG}),
            _ => return None,
        });
    }
    Some(json!({(MCP_RESULT):{
        "content":content,"structuredContent":{"numbering_marker":marker},"isError":false
    }}))
}

#[test]
fn numbering_fixtures_cover_supported_shapes_without_marker_text() {
    use cortexkit_role_llm_runner::tags::ToolResultBlock::{Image, Media, Text};
    for blocks in [
        vec![Text("opening"), Image, Text("closing")],
        vec![Image, Text("caption")],
        vec![Image, Text("")],
        vec![Media],
        vec![Image, Media],
        vec![Text("")],
        vec![],
        vec![Text("{\"value\":42}")],
    ] {
        let result = numbering_result("fixture-marker", &blocks).unwrap();
        assert!(result.to_string().contains("fixture-marker"));
        let result = &result[MCP_RESULT];
        assert!(!result["output"]
            .as_str()
            .unwrap_or_default()
            .contains("fixture-marker"));
        for block in result["content"].as_array().into_iter().flatten() {
            assert!(!block["text"]
                .as_str()
                .unwrap_or_default()
                .contains("fixture-marker"));
        }
    }
    assert_eq!(
        numbering_result("fixture-marker", &[Text(""), Text("later")]),
        None
    );
    let structured = numbering_result("fixture-marker", &[]).unwrap();
    assert_eq!(structured[MCP_RESULT]["content"], json!([]));
    assert!(structured[MCP_RESULT].get("output").is_none());
    let pdf = numbering_result("fixture-marker", &[Media]).unwrap();
    assert_eq!(pdf[MCP_RESULT]["output"], "");
    assert_eq!(pdf[MCP_RESULT]["attachments"][0]["mime"], "application/pdf");
}

/// The supervised modules that authenticate management routes: the session owner, a
/// stranger the runner must refuse, and two sender modules. The kit's cases name the
/// senders in the plans they send, and its sender, reader and succession cases need
/// two distinct non-owner principals.
const SCOPE_OWNERS: [&str; 4] = [
    "conformance-owner",
    "conformance-stranger",
    "conformance-sender",
    "conformance-sender-b",
];

fn stamp(id: &str) -> RouteStamp {
    RouteStamp {
        principal: format!("reserved:{id}"),
        scope: Some(ScopeStamp {
            owner: format!("reserved:{id}"),
            scope_ref: "conformance".into(),
            scope_epoch: 1,
        }),
    }
}

fn error(e: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(e.to_string())
}

async fn fixture_call(
    route: &route::Route,
    method: &str,
    params: Value,
) -> Result<Value, HarnessError> {
    match route.request(method, params).await {
        Ok(cortexkit_role_llm_runner_conformance::Reply::Response(value)) => Ok(value),
        other => Err(error(format!("{method}: {other:?}"))),
    }
}
fn json_file(path: &Path, value: &Value) -> Result<(), HarnessError> {
    std::fs::write(path, value.to_string()).map_err(error)
}
/// Open a log for appending, so a restart on the same root keeps the earlier daemon's lines.
fn append(path: &Path) -> Result<std::fs::File, HarnessError> {
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(error)
}
fn progress(event: &str, detail: &str) {
    if std::env::var_os("THALAMUS_CONFORMANCE_PROGRESS").is_some() {
        let seconds = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        eprintln!("KIT_PROGRESS unix_seconds={seconds} {event} {detail}");
    }
}

async fn wait_file(path: &Path) -> Result<(), HarnessError> {
    tokio::time::timeout(Duration::from_secs(60), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .map_err(|timeout| {
        error(format!(
            "timed out waiting for {}: {timeout}",
            path.display()
        ))
    })
}

pub struct Instance {
    pub root: PathBuf,
    state: Arc<InstanceState>,
    planned_stop: bool,
}

#[path = "daemon_shutdown.rs"]
mod daemon_shutdown;

struct InstanceState {
    daemon: Mutex<Option<Child>>,
    data: PathBuf,
    failures: Arc<Mutex<Vec<String>>>,
}

impl InstanceState {
    fn stop(&self, planned: bool) {
        if let Some(mut daemon) = self.daemon.lock().unwrap_or_else(|p| p.into_inner()).take() {
            if let Err(error) = daemon_shutdown::stop(&mut daemon, planned) {
                let detail = format!("daemon {} shutdown failed: {error}", daemon.id());
                eprintln!("KIT_TEARDOWN_FAILURE {detail}");
                self.failures.lock().unwrap().push(detail);
            }
            // The inventory sweep removes gone-server records and reports live
            // dead-owner hosts; it signals none. Planned shutdown above lets the
            // owning runner execute its host stop ladders before it exits.
            let data = self.data.clone();
            let _ = std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                for inventory in host_inventories(&data, 8) {
                    let _ = runtime.block_on(thalamus_harness_opencode::host::sweep(inventory));
                }
            })
            .join();
        }
    }
}

impl Drop for Instance {
    fn drop(&mut self) {
        self.state.stop(self.planned_stop);
    }
}

fn host_inventories(dir: &Path, depth: usize) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !entry.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        if entry.file_name() == "hosts" {
            found.push(path);
        } else if depth > 0 {
            found.extend(host_inventories(&path, depth - 1));
        }
    }
    found
}
pub struct Subject {
    pub model: model::Model,
    daemon: PathBuf,
    harness: PathBuf,
    provider: PathBuf,
    opencode: PathBuf,
    repo: PathBuf,
    captures: Mutex<capture::Captures>,
    instances: Arc<Mutex<Vec<Weak<InstanceState>>>>,
    shutdown_failures: Arc<Mutex<Vec<String>>>,
    bus: kit_bus::Buses,
}

/// The scripted provider is genuinely supervised as Magic Context, the module
/// whose compaction events the pinned bus provisions for the runner's durable consumer.
/// The separate conformance-compaction module remains the command-collision fixture.
const COMPACTION_PROVIDER: &str = "magic-context";
/// The OpenCode provider that reaches the loopback model over the Anthropic Messages
/// protocol, for sessions whose script reports usage (`model::reports_usage`).
const ANTHROPIC_PROVIDER: &str = "conformance-anthropic";

/// The kit's scripted Setup answer as compaction-provider/v1 JSON, its replacement
/// texts translated to OpenCode user messages; `None` fails the call.
fn setup_answer(setup: &cortexkit_role_llm_runner_conformance::CompactionSetup) -> Option<Value> {
    use cortexkit_role_llm_runner_conformance::{CompactionMessage, CompactionSetup};
    let ready = |message: &CompactionMessage| {
        json!({
            "answer": "ready",
            "initial": {
                "compaction_id": message.compaction_id,
                "version": message.version,
                "range": {"from": message.from, "to": message.to},
                "replacement": message.replacement.iter().map(|text| json!({
                    "info": {"role": "user"},
                    "parts": [{"type": "text", "text": text}]
                })).collect::<Vec<_>>()
            }
        })
    };
    match setup {
        CompactionSetup::Unavailable => None,
        CompactionSetup::Ready(message) => Some(ready(message)),
        // The checkpoint's cut is the message the Setup request names as `newest`, which
        // is known only when that request arrives: the scripted model fills it in then
        // (`model::NEWEST_CUT`).
        CompactionSetup::ReadyWithCheckpoint {
            initial,
            tag_checkpoint,
        } => {
            let mut answer = ready(initial);
            answer["checkpoint"] =
                json!({"tag_checkpoint": tag_checkpoint, "cut": model::NEWEST_CUT});
            Some(answer)
        }
        CompactionSetup::Refuse {
            code,
            reason,
            provider_code,
        } => {
            let mut answer = json!({"answer": "refuse", "code": code.as_str(), "reason": reason});
            if let Some(provider_code) = provider_code {
                answer["provider_code"] = json!(provider_code);
            }
            Some(answer)
        }
        // Unsupported Setup fixtures fail the provider call rather than inventing
        // an answer. Cache-lifetime handling needs its own hook.
        _ => None,
    }
}

/// The plan that admits a user-command session.
///
/// The collision plan is what the kit's `user_commands_collision` case needs: two
/// providers declare the same command (`ctx-status`), and the runner must refuse the plan
/// as `user_command_collision`, naming the command and both providers. It also names the
/// same model-facing tool twice, which the runner checks first, so the case never saw the
/// command rule. Two modules cannot serve the same tool here — one refuses the plan with
/// `tool_name_collision` instead — so the collision plan gives each provider a tool name of
/// its own and lets the command declaration be the only collision in it.
fn command_plan(
    session: &str,
    fixture: &cortexkit_role_llm_runner_conformance::UserCommandFixture,
) -> Value {
    let mut providers = vec![
        json!({"provider":"conformance-tools","tools":[{"name":"conformance_echo","capabilities":[]}]}),
    ];
    if fixture.collision {
        providers.insert(0, json!({"provider":"conformance-compaction","tools":[{"name":"conformance_compact","capabilities":[]}]}));
    }
    let composition = json!({"providers":providers,"step_transform_items":[]});
    json!({"tool_items":providers.iter().map(|provider|json!({"provider":provider["provider"],"preset":"conformance","params":{"user_command_fixture":session}})).collect::<Vec<_>>(),
        "system_text_items":[],"step_transform_items":[],"interactive":fixture.interactive,
        "composition_digest":cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),"composition":composition})
}
fn case_progress(
    instances: Arc<Mutex<Vec<Weak<InstanceState>>>>,
) -> impl FnMut(&cortexkit_role_llm_runner_conformance::SuiteProgress) + Send + 'static {
    move |event| {
        use cortexkit_role_llm_runner_conformance::SuiteProgress;
        match event {
            SuiteProgress::CaseStarted { case, .. } => eprintln!("KIT_CASE_START {case}"),
            SuiteProgress::CaseFinished {
                case,
                outcome,
                elapsed_ms,
                ..
            } => {
                // Keep completed outcomes in the log even if a resource stop
                // prevents the suite from writing its final report.
                eprintln!(
                    "KIT_CASE_RESULT {}",
                    json!({"case":case,"outcome":format!("{outcome:?}"),"elapsed_ms":elapsed_ms})
                );
                // The suite retains its main handle. Stop every still-live
                // instance now, not only those whose handles it has dropped.
                instances.lock().unwrap().retain(|instance| {
                    if let Some(instance) = instance.upgrade() {
                        instance.stop(true);
                        true
                    } else {
                        false
                    }
                });
                eprintln!("KIT_CASE_END {case}");
            }
            _ => {}
        }
    }
}

impl Subject {
    pub fn case_progress(
        &self,
    ) -> impl FnMut(&cortexkit_role_llm_runner_conformance::SuiteProgress) + Send + 'static {
        case_progress(self.instances.clone())
    }

    pub fn assert_shutdown_succeeded(&self) {
        let failures = self.shutdown_failures.lock().unwrap();
        assert!(
            failures.is_empty(),
            "planned shutdown failures: {failures:?}"
        );
    }

    pub fn new() -> Self {
        use sha2::Digest;
        eprintln!(
            "KIT_ADAPTER_SOURCE native={:x} bus={:x} progress={}",
            sha2::Sha256::digest(include_bytes!("native.rs")),
            sha2::Sha256::digest(include_bytes!("kit_bus.rs")),
            std::env::var_os("THALAMUS_CONFORMANCE_PROGRESS").is_some()
        );
        let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()
            .unwrap();
        let pin = include_str!("../../../../Cargo.toml")
            .split("\n[workspace.metadata.subc-test-daemon]\n")
            .nth(1)
            .unwrap()
            .lines()
            .find(|line| line.starts_with("rev = "))
            .unwrap()
            .split('"')
            .nth(1)
            .unwrap();
        let source = std::env::var_os("THALAMUS_SUBCONSCIOUS_ROOT")
            .expect("set THALAMUS_SUBCONSCIOUS_ROOT to the private pinned checkout");
        let revision = Command::new("git")
            .arg("-C")
            .arg(source)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap();
        assert!(revision.status.success());
        assert_eq!(
            String::from_utf8(revision.stdout).unwrap().trim(),
            pin,
            "private daemon source does not match root workspace pin"
        );
        let opencode = PathBuf::from(
            std::env::var_os("THALAMUS_OPENCODE_BIN")
                .expect("set THALAMUS_OPENCODE_BIN to private stock OpenCode 1.18.35"),
        );
        let version_root = tempfile::tempdir().unwrap();
        let version = Command::new(&opencode)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", version_root.path())
            .arg("--version")
            .output()
            .unwrap();
        assert!(version.status.success());
        assert_eq!(String::from_utf8(version.stdout).unwrap().trim(), "1.18.35");
        let daemon = ckdev_binary(PathBuf::from(
            std::env::var_os("CK_SUBC_BIN").expect("set CK_SUBC_BIN to the pinned build artifact"),
        ));
        let harness = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
        let provider = ckdev_binary(env!("CARGO_BIN_EXE_conformance-provider"));
        Self {
            model: model::Model::start(),
            daemon,
            harness,
            provider,
            opencode,
            repo,
            captures: Mutex::new(capture::Captures::default()),
            instances: Default::default(),
            shutdown_failures: Default::default(),
            bus: Default::default(),
        }
    }
    fn model(&self, session: &str) -> String {
        model::model_id(&mut self.model.shared.0.lock().unwrap(), session)
    }
    fn plan(&self) -> Value {
        let composition = json!({"providers":[{"provider":"conformance-tools","tools":[{"name":"conformance_echo","capabilities":[]}]}],"step_transform_items":[]});
        json!({"tool_items":[{"provider":"conformance-tools","preset":"conformance","params":{}}],"system_text_items":[],"step_transform_items":[],"composition_digest":cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),"composition":composition})
    }
    async fn launch(&self, root: &Path) -> Result<Instance, HarnessError> {
        let bus = self.bus.for_root(root).await?;
        private_dir(root)?;
        for name in [
            "home",
            "config",
            "config/cortexkit",
            "runtime",
            "data",
            "cache",
            "state",
            "crash",
            "project",
        ] {
            private_dir(&root.join(name))?;
        }
        let initialized = Command::new("git")
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", root.join("home"))
            .args(["-c", "init.templateDir=", "init", "--quiet"])
            .arg(root.join("project"))
            .status()
            .map_err(error)?;
        if !initialized.success() {
            return Err(error("could not isolate the scratch project repository"));
        }
        let models: Map<String, Value> = (0..1024).flat_map(|n| {
            [None,Some(true),Some(false)].into_iter().map(move |media| {
                let suffix = match media {None => "",Some(true) => "-media",Some(false) => "-text"};
                let mut model = json!({"name":format!("Script {n}{suffix}"),"limit":{"context":1048576,"output":32768}});
                if let Some(accepts) = media { model["attachment"] = json!(accepts); model["modalities"] = json!({"input":if accepts {vec!["text","image","pdf"]} else {vec!["text"]},"output":["text"]}); }
                (format!("script-{n}{suffix}"), model)
            })
        }).collect();
        let harness_config = root.join("harness.json");
        json_file(
            &harness_config,
            &json!({"allowed_roots":[root.join("project")],"executable":self.opencode,"plugin":self.repo.join("opencode-plugin/thalamus/index.mjs"),"providers":{"enabled_providers":["conformance",ANTHROPIC_PROVIDER],"provider":{"conformance":{"npm":"@ai-sdk/openai-compatible","name":"Conformance loopback","options":{"baseURL":format!("http://{}/v1",self.model.address),"apiKey":"unused"},"models":models},ANTHROPIC_PROVIDER:{"npm":"@ai-sdk/anthropic","name":"Conformance loopback (Anthropic protocol)","options":{"baseURL":format!("http://{}/v1",self.model.address),"apiKey":"unused"},"models":models}}},"native_tools":{"enabled":true,"connection_file":root.join("runtime/subc-connection.json"),"project_root":root.join("project")}}),
        )?;
        let owner_env = |id: &str| json!({"CONFORMANCE_IDENTITY":root.join(format!("{id}.json")),"CONFORMANCE_WORKDIR":root.join("project")});
        json_file(
            &root.join("config/cortexkit/subc.jsonc"),
            &json!({"version":1,"scope_authority_owners":SCOPE_OWNERS,"storage":{"backend":"sqlite","data_home":root.join("data")},"modules":{
                "conformance-owner":{"program":self.provider,"reserved":true,"args":[],"env":owner_env("conformance-owner")},
                "conformance-stranger":{"program":self.provider,"reserved":true,"args":[],"env":owner_env("conformance-stranger")},
                "conformance-sender":{"program":self.provider,"reserved":true,"args":[],"env":owner_env("conformance-sender")},
                "conformance-sender-b":{"program":self.provider,"reserved":true,"args":[],"env":owner_env("conformance-sender-b")},
                "conformance-tools":{"program":self.provider,"reserved":true,"args":[],"env":{"CONFORMANCE_MODEL_ADDRESS":self.model.address,"CONFORMANCE_WIRE_LOG":root.join("provider-wire.jsonl")}},
                "conformance-compaction":{"program":self.provider,"reserved":true,"args":[],"env":{"CONFORMANCE_MODEL_ADDRESS":self.model.address,"CONFORMANCE_VIEWS":root.join("provider-views")}},
                "magic-context":{"program":self.provider,"reserved":true,"args":[],"env":{"CONFORMANCE_MODEL_ADDRESS":self.model.address,"CONFORMANCE_VIEWS":root.join("provider-views")}},
                "thalamus-harness":{"program":self.harness,"reserved":true,"args":[],"env":{"THALAMUS_HARNESS_CONFIG":harness_config,"THALAMUS_RUNNER_CRASH_DIR":root.join("crash")}}
            }}),
        )?;
        bus.configure(root)?;
        // A restart reuses the root: files the previous daemon and its scope owners
        // published must not be mistaken for the new processes' answers.
        for stale in ["runtime/subc-connection.json"]
            .into_iter()
            .map(String::from)
            .chain(SCOPE_OWNERS.iter().map(|id| format!("{id}.json")))
        {
            match std::fs::remove_file(root.join(stale)) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(error(e)),
                _ => {}
            }
        }
        let mut command = Command::new(&self.daemon);
        command
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", root.join("home"))
            .env("XDG_CONFIG_HOME", root.join("config"))
            .env("XDG_DATA_HOME", root.join("data"))
            .env("XDG_RUNTIME_DIR", root.join("runtime"))
            .env("XDG_CACHE_HOME", root.join("cache"))
            .env("XDG_STATE_HOME", root.join("state"))
            .env("SUBC_PORT", "0")
            .env("SUBC_CGROUP_PLACEMENT", "disabled")
            .current_dir(root)
            .process_group(0)
            .stdout(append(&root.join("daemon.log"))?)
            .stderr(append(&root.join("daemon.stderr"))?);
        unsafe {
            command.pre_exec(|| {
                libc::umask(0o077);
                Ok(())
            });
        }
        let state = Arc::new(InstanceState {
            daemon: Mutex::new(Some(command.spawn().map_err(error)?)),
            data: root.join("data"),
            failures: self.shutdown_failures.clone(),
        });
        self.instances.lock().unwrap().push(Arc::downgrade(&state));
        let instance = Instance {
            root: root.into(),
            state,
            planned_stop: true,
        };
        wait_file(&root.join("runtime/subc-connection.json")).await?;
        bus.attach(root).await?;
        for id in SCOPE_OWNERS {
            wait_file(&root.join(format!("{id}.json"))).await?;
        }
        self.captures.lock().unwrap().launched(root);
        Ok(instance)
    }
    async fn bound(
        &self,
        instance: &Instance,
        session: &str,
        stamp: &RouteStamp,
    ) -> Result<route::Route, HarnessError> {
        // The published kit retains its main handle across cases. A case-end
        // observer stops it; the next case gets a fresh runner on the same
        // durable state rather than retaining the preceding case's idle hosts.
        if instance.state.daemon.lock().unwrap().is_none() {
            let replacement = self.launch(&instance.root).await?;
            *instance.state.daemon.lock().unwrap() =
                replacement.state.daemon.lock().unwrap().take();
        }
        self.bound_root(&instance.root, session, stamp).await
    }
    async fn bound_root(
        &self,
        root: &Path,
        session: &str,
        stamp: &RouteStamp,
    ) -> Result<route::Route, HarnessError> {
        let id = stamp
            .principal
            .strip_prefix("reserved:")
            .ok_or_else(|| error("unsupported fixture principal"))?;
        if !SCOPE_OWNERS.contains(&id) {
            return Err(error("unknown fixture principal"));
        }
        let consumer: Value =
            serde_json::from_slice(&std::fs::read(root.join(format!("{id}.json"))).map_err(error)?)
                .map_err(error)?;
        // The principal and scope in the bind are produced by the daemon, not injected into the runner.
        let request = json!({"op":"route.open","target":{"kind":"management_surface","module_id":"thalamus-harness"},"identity":{"project_root":root.join("project"),"harness":"opencode","session":native::bound_name(session)},"consumer_identity":consumer,"scope":{"owner":{"kind":"reserved","module_id":id},"ref":"conformance","scope_epoch":1}});
        let route = route::Route::open(&root.join("runtime/subc-connection.json"), request).await?;
        self.captures.lock().unwrap().routed(session, root)?;
        Ok(route)
    }
}

#[async_trait::async_trait]
impl Harness for Subject {
    type Handle = Instance;
    type Route = route::Route;
    fn declared_points(&self) -> Vec<PointDeclaration> {
        use cortexkit_role_llm_runner::points::*;
        // The runner's crash hooks (compiled with its `runner-crash-hooks` feature)
        // sit at these points. StepRecorded and DispatchIntent have none: OpenCode
        // runs the model step and the tool dispatch itself, and the runner only sees
        // them afterwards in host history. This adapter does not yet arm the
        // FoldRecorded and CompactionApplied cuts for its compaction fixtures.
        [
            (ADMITTED, "after the transaction holding the new session, its send and run"),
            (SEND_RECORDED, "after the send's transaction, before the host receives the prompt"),
            (TOOL_RESULT_RECORDED, "after the transaction ingesting a finished host row that closes a tool call; OpenCode may already be past it"),
            (TERMINAL, "after the transaction recording the run's terminal state"),
            (RETENTION_TOMBSTONED, "after the tombstone and content erasure, before the host copy is deleted"),
            (USER_COMMAND_FORWARDED, "after the durable command reservation and provider request, before storing the first reply"),
        ]
        .into_iter()
        .map(|(point, note)| PointDeclaration {
            point: KillPoint::new(point),
            mechanisms: vec![cortexkit_role_harness::KillMechanism::FaultHookThenProcessKill],
            note: format!("SQLite state; the runner stops itself {note}, then the rig sends SIGKILL"),
        })
        .collect()
    }
    async fn spawn(&self, root: &Path) -> Result<Instance, HarnessError> {
        progress("SPAWN_START", &root.display().to_string());
        let result = self.launch(root).await;
        progress(
            "SPAWN_END",
            &format!("{} ok={}", root.display(), result.is_ok()),
        );
        result
    }
    async fn route(
        &self,
        handle: &Instance,
        stamp: &RouteStamp,
    ) -> Result<route::Route, HarnessError> {
        self.bound(handle, "management", stamp).await
    }
    async fn restart(&self, root: &Path) -> Result<Instance, HarnessError> {
        progress("RESTART", &root.display().to_string());
        for name in ["arm", "reached", "reached.pending"] {
            match std::fs::remove_file(root.join("crash").join(name)) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(error(e)),
                _ => {}
            }
        }
        self.launch(root).await
    }
    async fn kill_at(
        &self,
        mut handle: Instance,
        point: &KillPoint,
        mut trigger: Trigger<'_>,
    ) -> Result<KillReport, HarnessError> {
        let dir = handle.root.join("crash");
        crash::arm(&dir, point.as_str())?;
        let reached = crash::reached(&dir, point.as_str());
        tokio::pin!(reached);
        let pid = tokio::select! {
            result = &mut reached => result?,
            () = &mut trigger => {
                if !dir.join("reached").exists() { return Err(error("trigger ended before the named crash point")); }
                reached.await?
            },
        };
        // Stop supervision first so it cannot race the test's same-root restart.
        thalamus_harness_module::process_identity::signal_child(
            handle.state.daemon.lock().unwrap().as_mut().unwrap(),
            libc::SIGSTOP,
        )
        .map_err(error)?;
        crash::signal(&pid, libc::SIGKILL)?;
        handle.planned_stop = false;
        drop(handle);
        Ok(KillReport {
            point: point.clone(),
            mechanism: cortexkit_role_harness::KillMechanism::FaultHookThenProcessKill,
        })
    }
}

#[async_trait::async_trait]
impl LlmRunnerSubject for Subject {
    async fn prepare_user_commands(
        &self,
        session: &str,
        fixture: &cortexkit_role_llm_runner_conformance::UserCommandFixture,
    ) -> Result<(String, Map<String, Value>), HarnessError> {
        self.model.shared.0.lock().unwrap().user_commands.insert(
            session.into(),
            model::UserCommandScript::new(fixture.collision),
        );
        let mut fields = self.send_fields(session, true);
        fields.insert("plan".into(), command_plan(session, fixture));
        // `root_for` fails for a session not yet routed to an instance; keep that check
        // even though the reference no longer uses the instance's folder.
        self.captures.lock().unwrap().root_for(session)?;
        let reference =
            cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
                runner: self.runner_id(),
                harness: "opencode",
                session,
            });
        Ok((reference, fields))
    }
    async fn user_command_observation(
        &self,
        session: &str,
    ) -> Result<cortexkit_role_llm_runner_conformance::UserCommandObservation, HarnessError> {
        use cortexkit_role_llm_runner_conformance::RunnerRoute;
        let root = self.captures.lock().unwrap().root_for(session)?;
        // Confirm recovery through the owner route, then query the same private
        // host directly. Missing or failed menu observations never mean no menus.
        let route = self.bound_root(&root, session, &self.owner_stamp()).await?;
        match route.request("session.head", json!({})).await {
            Ok(cortexkit_role_llm_runner_conformance::Reply::Response(_)) => {}
            other => return Err(error(format!("host observation read failed: {other:?}"))),
        }
        // The frozen commands name what the runner could have put in the menu;
        // the host's own built-ins and skills are not the runner's registrations.
        let frozen = match route.request("session.baseline", json!({})).await {
            Ok(cortexkit_role_llm_runner_conformance::Reply::Response(value)) => {
                serde_json::from_value::<cortexkit_role_llm_runner::baseline::BaselineReply>(value)
                    .map_err(|e| error(format!("baseline for the menu observation: {e}")))?
                    .baseline
                    .ok_or_else(|| error("no frozen baseline for the menu observation"))?
                    .user_commands
            }
            other => return Err(error(format!("baseline read failed: {other:?}"))),
        };
        let host_commands = native::runner_commands(&root, session, &frozen).await?;
        let (calls, requests) = {
            let state = self.model.shared.0.lock().unwrap();
            let calls = state
                .user_commands
                .get(session)
                .ok_or_else(|| error("command fixture not installed"))?
                .calls
                .clone();
            let model = state
                .sessions
                .get(session)
                .ok_or_else(|| error("model script not installed"))?;
            let requests: Vec<_> = state
                .requests
                .iter()
                .filter(|request| request["model"] == model.as_str())
                .cloned()
                .collect();
            (calls, requests)
        };
        // The step driver now assembles the request before OpenCode's provider
        // call. Observe that actual request, including tools, rather than requiring
        // the legacy renderer's separate canonical-input instrumentation.
        self.captures
            .lock()
            .unwrap()
            .user_commands(session, calls, requests, host_commands)
    }
    fn capabilities(&self) -> BTreeSet<Capability> {
        let mut declared = advertised(thalamus_harness_module::runner::GROUPS);
        // The one fixture capability the rig implements: the provider holds a call
        // with `hold: true` until the case releases it.
        declared.insert(Capability::HoldToolCalls);
        declared.insert(Capability::RenderedModelInput);
        // The run limits (step limit, output-token cap, no tools). The module declares
        // each one in `role.describe` only while it can enforce it, which needs its
        // compaction service's step hook; that service runs in this rig. Each case also
        // checks the live `role.describe` before it sends a limit.
        declared.extend([
            Capability::MaxSteps,
            Capability::MaxOutputTokens,
            Capability::NoTools,
        ]);
        declared
    }
    async fn dispatched_schema_pin(
        &self,
        arguments: &Value,
    ) -> Result<Option<String>, HarnessError> {
        self.model
            .shared
            .0
            .lock()
            .unwrap()
            .dispatch_pins
            .get(&arguments.to_string())
            .cloned()
            .ok_or_else(|| error("the provider did not receive this call"))
    }
    async fn change_tool_definition(&self, _session: &str) -> Result<Option<String>, HarnessError> {
        self.model.shared.0.lock().unwrap().changed_tool_definition = true;
        Ok(Some(
            cortexkit_role_llm_runner_conformance::call_identity::CHANGED_DEFINITION
                .schema_pin
                .into(),
        ))
    }
    async fn deny_tool_call(
        &self,
        session: &str,
        _arguments: &Value,
    ) -> Result<bool, HarnessError> {
        self.model
            .shared
            .0
            .lock()
            .unwrap()
            .denied_call_sessions
            .insert(session.into());
        Ok(true)
    }
    fn runner_id(&self) -> &str {
        thalamus_harness_module::MODULE_ID
    }
    fn owner_stamp(&self) -> RouteStamp {
        stamp("conformance-owner")
    }
    async fn install_held_reply(
        &self,
        _session: &str,
        arguments: &Value,
        reason: &str,
    ) -> Result<(), HarnessError> {
        model::held::install(&self.model.shared, arguments, reason);
        Ok(())
    }
    async fn await_held_reply(&self, arguments: &Value) -> Result<String, HarnessError> {
        tokio::time::timeout(Duration::from_secs(120), async {
            loop {
                if let Some(key) = model::held::call_key(&self.model.shared, arguments) {
                    return key;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| error("the provider never received the held call"))
    }
    async fn publish_late_entry(
        &self,
        arguments: &Value,
        entry: cortexkit_role_llm_runner_conformance::ScriptedLateEntry,
    ) -> Result<(), HarnessError> {
        model::held::publish(&self.model.shared, arguments, entry).map_err(error)
    }
    fn attachment_model_fields(&self, session: &str, accepts: bool) -> Option<Map<String, Value>> {
        let mut state = self.model.shared.0.lock().unwrap();
        let old = model::model_id(&mut state, session);
        let base = old.trim_end_matches("-media").trim_end_matches("-text");
        let id = format!("{base}-{}", if accepts { "media" } else { "text" });
        let script = state.scripts.get(&old)?.clone();
        state.scripts.insert(id.clone(), script);
        state.sessions.insert(session.into(), id.clone());
        Some(
            json!({"model":{"provider":"conformance","model":id}})
                .as_object()
                .unwrap()
                .clone(),
        )
    }
    fn attachment_tool_result(&self, png: &[u8]) -> Option<Value> {
        let mut result = image_result(png);
        let parts = result["conformance_mcp_result"]["content"].as_array_mut()?;
        parts.insert(0, json!({"type":"text","text":"before-media"}));
        parts.push(json!({"type":"text","text":"after-media"}));
        Some(result)
    }
    async fn restart_attachments(
        &self,
        handle: &Instance,
        session: &str,
    ) -> Result<route::Route, HarnessError> {
        // A planned stop shuts the daemon and its module down the way a restart does,
        // and the bind below relaunches the daemon on the same durable root.
        let state = handle.state.clone();
        tokio::task::spawn_blocking(move || state.stop(true))
            .await
            .map_err(error)?;
        self.bound(handle, session, &self.owner_stamp()).await
    }
    fn stranger_stamp(&self) -> RouteStamp {
        stamp("conformance-stranger")
    }
    fn plan_sender(&self) -> Option<cortexkit_role_llm_runner_conformance::PlanSenderIdentity> {
        Some(
            cortexkit_role_llm_runner_conformance::PlanSenderIdentity::new(
                stamp("conformance-sender"),
                "conformance-sender",
            ),
        )
    }
    fn head_sender_identities(
        &self,
    ) -> Option<[cortexkit_role_llm_runner_conformance::PlanSenderIdentity; 2]> {
        use cortexkit_role_llm_runner_conformance::PlanSenderIdentity;
        Some([
            PlanSenderIdentity::new(stamp("conformance-sender"), "conformance-sender"),
            PlanSenderIdentity::new(stamp("conformance-sender-b"), "conformance-sender-b"),
        ])
    }
    fn send_fields_with_plan(
        &self,
        session: &str,
        first: bool,
        members: &Map<String, Value>,
    ) -> Option<Map<String, Value>> {
        let mut fields = self.send_fields(session, true);
        // The kit builds an attachment case's plan session, such as one whose plan names a
        // sender that uploads, with this hook rather than attachment_model_fields. Run it
        // on the media-capable model the other attachment cases use; the default model
        // takes text only, so the runner would rightly refuse the case's image.
        if attachment_case(session) {
            fields.extend(self.attachment_model_fields(session, true)?);
        }
        let plan = fields.get_mut("plan")?.as_object_mut()?;
        for (name, value) in members {
            plan.insert(name.clone(), value.clone());
        }
        Some(if first { fields } else { Map::new() })
    }
    async fn session_route(
        &self,
        handle: &Instance,
        session: &str,
        stamp: &RouteStamp,
    ) -> Result<route::Route, HarnessError> {
        self.bound(handle, session, stamp).await
    }
    /// A head's plan is the plan a first send carries. The alternate plan asks the tool
    /// provider for its tools with other params, which makes it a different plan from
    /// the default one.
    fn host_plan(&self, _session: &str, alternate: bool) -> Option<Map<String, Value>> {
        let mut plan = self.plan();
        if alternate {
            plan["tool_items"][0]["params"] = json!({"plan_variant": "alternate"});
        }
        plan.as_object().cloned()
    }
    /// Starts the session the way a person's own OpenCode does: OpenCode's import seeds
    /// an empty session into the head folder, `harness.host_start` starts the head with
    /// `plan` (as core starts a head), and the person's turn, if any, goes straight to the
    /// head's OpenCode, not through the role.
    async fn start_host_session(
        &self,
        handle: &Instance,
        session: &str,
        plan: &Map<String, Value>,
        prompt: Option<&str>,
    ) -> Result<(), HarnessError> {
        use cortexkit_role_llm_runner_conformance::RunnerRoute as _;
        let native = native::bound_name(session);
        native::seed_head(&handle.root, &self.opencode, &native)?;
        let model = self.model(session);
        let route = self.bound(handle, session, &self.owner_stamp()).await?;
        let started = route
            .request(
                "harness.host_start",
                json!({"send_id": format!("host-start-{native}"), "plan": plan,
                    "model": {"provider": "conformance", "model": model}}),
            )
            .await
            .map_err(|failure| error(failure.message))?;
        if let cortexkit_role_llm_runner_conformance::Reply::Error(body) = started {
            return Err(error(format!("harness.host_start refused: {body:?}")));
        }
        if let Some(prompt) = prompt {
            native::person_turn(
                &handle.root,
                session,
                prompt,
                &json!({"providerID": "conformance", "modelID": model}),
            )
            .await?;
            // The turn has started once the runner holds it as a run: OpenCode stores the
            // message first, and the plugin reports it to the runner afterwards.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
            loop {
                let head = route
                    .request("session.head", json!({}))
                    .await
                    .map_err(|failure| error(failure.message))?;
                if let cortexkit_role_llm_runner_conformance::Reply::Response(head) = head {
                    if head["last_run_state"]["run_id"].is_string() {
                        break;
                    }
                }
                if tokio::time::Instant::now() > deadline {
                    return Err(error("the runner never started the person's turn as a run"));
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        Ok(())
    }
    /// The first send's fields with exactly `tools` offered: none for a tool-free
    /// session, otherwise the scripted tool and, for the reserved-name case,
    /// `submit_result`. The conformance provider serves the names its tool item lists.
    fn send_fields_with_tools(
        &self,
        session: &str,
        first: bool,
        tools: &[&str],
    ) -> Option<Map<String, Value>> {
        if !first {
            return Some(Map::new());
        }
        let mut fields = self.send_fields(session, true);
        let plan = fields.get_mut("plan")?;
        if tools.is_empty() {
            plan["tool_items"] = json!([]);
            plan["composition"]["providers"] = json!([]);
        } else {
            plan["tool_items"][0]["params"]["tool_names"] = json!(tools);
            plan["composition"]["providers"][0]["tools"] = Value::Array(
                tools
                    .iter()
                    .map(|name| json!({"name": name, "capabilities": []}))
                    .collect(),
            );
        }
        let digest =
            cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"]).ok()?;
        plan["composition_digest"] = json!(digest);
        Some(fields)
    }
    fn send_fields(&self, session: &str, first: bool) -> Map<String, Value> {
        if first {
            let mut plan = self.plan();
            // A session the case gave a scripted compaction provider names it.
            if self
                .model
                .shared
                .0
                .lock()
                .unwrap()
                .compaction
                .contains_key(session)
            {
                plan["compaction_item"] = json!({"provider": COMPACTION_PROVIDER});
            }
            // A session whose script reports usage runs on the Anthropic-protocol
            // provider, the one protocol that carries every scripted count.
            let model = self.model(session);
            let provider = if self.model.shared.0.lock().unwrap().reports_usage(&model) {
                ANTHROPIC_PROVIDER
            } else {
                "conformance"
            };
            let mut fields = json!({"model":{"provider":provider,"model":model},"plan":plan});
            // The final allowed step refuses ordinary tools through the runner's
            // own pre-dispatch gate while retaining their denied display entries.
            if self
                .model
                .shared
                .0
                .lock()
                .unwrap()
                .denied_call_sessions
                .contains(session)
            {
                fields["stop_when"] = json!({"max_steps": 1});
            }
            fields.as_object().unwrap().clone()
        } else {
            Map::new()
        }
    }
    fn output_refs_fields(&self, session: &str) -> Result<Map<String, Value>, HarnessError> {
        let mut fields = self.send_fields(session, true);
        if let Some(provider) = output_refs_provider(session) {
            fields["model"]["provider"] = json!(provider);
        }
        fields["plan"]["render_tags"] = json!(true);
        fields["plan"]["tool_items"][0]["output_refs"] = json!(true);
        fields["plan"]["tool_items"][0]["params"]["output_refs"] = json!(true);
        if session.contains("output_refs_compaction") {
            let mut state = self.model.shared.0.lock().unwrap();
            let script = state.compaction.entry(session.to_owned()).or_default();
            script.answer = Some(
                json!({"answer":"ready","initial":{"compaction_id":"output-refs","version":1,"range":{"from":0,"to":0},"replacement":[{"info":{"role":"user"},"parts":[{"type":"text","text":"output references fixture"}]}]}}),
            );
            script.released = usize::MAX;
            fields["plan"]["compaction_item"] = json!({"provider":COMPACTION_PROVIDER});
        }
        Ok(fields)
    }
    async fn install_output_ref_held(
        &self,
        _handle: &Instance,
        _session: &str,
        _placeholder: &str,
    ) -> Result<String, HarnessError> {
        // Our driver keeps a held call running until its late result arrives, so
        // the model never sees a numbered placeholder it could reference.
        Err(error(
            "held calls remain running; no model-visible placeholder",
        ))
    }
    async fn renumber_output_refs(
        &self,
        handle: &Instance,
        session: &str,
    ) -> Result<(), HarnessError> {
        let route = self
            .bound_root(&handle.root, session, &self.owner_stamp())
            .await?;
        let before = fixture_call(&route, "session.head", json!({})).await?;
        native::renumber_output_refs(&handle.root, session).await?;
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let after = fixture_call(&route, "session.head", json!({})).await?;
                if after["lineage_id"] != before["lineage_id"] {
                    return Ok::<_, HarnessError>(());
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| error("native removal did not change the lineage"))?
    }
    async fn compact_in_host(&self, handle: &Instance, session: &str) -> Result<(), HarnessError> {
        let route = self
            .bound_root(&handle.root, session, &self.owner_stamp())
            .await?;
        let page = fixture_call(
            &route,
            "session.read",
            json!({"limit":1000,"max_bytes":3_000_000}),
        )
        .await?;
        let root = self.captures.lock().unwrap().root_for(session)?;
        let path = kit_bus::publish_output_ref_cut(&root, session, &page)?;
        self.bus.known(&root)?.announce(&root, &path).await?;
        self.install_script(
            session,
            Script {
                turns: vec![
                    ScriptedTurn::default(),
                    ScriptedTurn::default(),
                    ScriptedTurn::default(),
                    ScriptedTurn::new(vec![ScriptedPart::Text(
                        "after output reference cut".into(),
                    )]),
                ],
            },
        )
        .await?;
        fixture_call(
            &route,
            "session.send",
            json!({"send_id":"output-ref-cut","prompt":"apply the provider cut"}),
        )
        .await?;
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let head = fixture_call(&route, "session.head", json!({})).await?;
                if head["first_ordinal"].as_u64().unwrap_or(0)
                    > page["first_ordinal"].as_u64().unwrap_or(0)
                {
                    return Ok::<_, HarnessError>(());
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| error("provider cut did not activate in the native window"))?
    }
    async fn install_compaction_setup(
        &self,
        session: &str,
        setup: cortexkit_role_llm_runner_conformance::CompactionSetup,
    ) -> Result<(), HarnessError> {
        let mut state = self.model.shared.0.lock().unwrap();
        state
            .compaction
            .entry(session.to_owned())
            .or_default()
            .answer = setup_answer(&setup);
        Ok(())
    }
    async fn release_compaction_model(&self, session: &str) -> Result<(), HarnessError> {
        let target = {
            let mut state = self.model.shared.0.lock().unwrap();
            let script = state
                .compaction
                .get_mut(session)
                .ok_or_else(|| error("no scripted compaction provider for this session"))?;
            script.released += 1;
            self.model.shared.1.notify_all();
            script.released
        };
        // Return once the held request has arrived and been released to its answer.
        tokio::time::timeout(Duration::from_secs(120), async {
            while self
                .model
                .shared
                .0
                .lock()
                .unwrap()
                .compaction
                .get(session)
                .is_some_and(|script| script.answered < target)
            {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| error("the held model request never arrived"))?;
        Ok(())
    }
    async fn compaction_observation(
        &self,
        session: &str,
    ) -> Result<cortexkit_role_llm_runner_conformance::CompactionObservation, HarnessError> {
        use std::io::Write;
        #[cfg(unix)]
        use std::os::unix::fs::OpenOptionsExt;
        let model = self.model.shared.0.lock().unwrap();
        let actual_model_requests = model::observations(&model, session).len();
        let calls = model
            .compaction
            .get(session)
            .map(|script| script.calls.clone())
            .unwrap_or_default();
        drop(model);
        let captures = self.captures.lock().unwrap();
        let mut log = std::fs::OpenOptions::new();
        log.create(true).append(true);
        #[cfg(unix)]
        log.mode(0o600);
        writeln!(
            log.open(
                captures
                    .root_for(session)?
                    .join("compaction-model-counts.jsonl")
            )
            .map_err(error)?,
            "{}",
            json!({"session":session,"actual_model_requests":actual_model_requests})
        )
        .map_err(error)?;
        let root = captures.root_for(session)?;
        let notices = self.bus.known(&root)?.notices(&root, session)?;
        captures.observe(session, calls, notices)
    }
    async fn publish_compaction_view(
        &self,
        session: &str,
        view: cortexkit_role_llm_runner_conformance::ScriptedView,
    ) -> Result<u64, HarnessError> {
        let root = self.captures.lock().unwrap().root_for(session)?;
        let path = kit_bus::publish_view(&root, session, view)?;
        self.bus.known(&root)?.announce(&root, &path).await
    }
    async fn revert_session(
        &self,
        handle: &Instance,
        session: &str,
        mid: &str,
    ) -> Result<(), HarnessError> {
        // bound() may launch a stopped instance; an observer must not restart
        // the runner, so open only the public reader's binding here.
        let route = match tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.bound_root(&handle.root, session, &self.owner_stamp()),
        )
        .await
        {
            Ok(Ok(route)) => Some(route),
            Ok(Err(failure)) => {
                eprintln!("KIT_REVERT_OBSERVER_UNAVAILABLE {}", failure.message);
                None
            }
            Err(_) => {
                eprintln!("KIT_REVERT_OBSERVER_UNAVAILABLE route deadline");
                None
            }
        };
        let observation = match &route {
            Some(route) => native::revert_observation(route, mid).await,
            None => None,
        };
        let result: Result<(), HarnessError> = native::revert(&handle.root, session, mid).await;
        if result.is_ok() {
            if let Some(route) = &route {
                native::observe_revert(route, observation).await;
            }
        }
        result
    }
    async fn seed_session_history(
        &self,
        _handle: &Instance,
        _session: &str,
        _messages: u64,
        _window: u64,
    ) -> Result<(), HarnessError> {
        Err(error("seeding 150,000 finished messages behind a cut needs a host-level import path this adapter doesn't have yet; the runner's per-step cost is proven by the repository's own scaling gate"))
    }
    fn tool_provider_module(&self) -> String {
        "conformance-tools".into()
    }
    /// OpenCode 1 keeps a tool's images in the tool part's `state.attachments`, so the
    /// image is nested in its tool result whether or not the case asks for nesting. It
    /// reaches OpenCode the real way: the provider answers an MCP image block, and the
    /// Thalamus plugin stores it as a data-URL attachment.
    fn media_tool_result(&self, bytes: &[u8], _nested: bool, _scenario: &str) -> Option<Value> {
        Some(image_result(bytes))
    }
    /// OpenCode 1 stores a tool's text as one `state.output` string, so separate text
    /// payloads ride as an MCP `structuredContent`, which the Thalamus plugin stores under
    /// `state.metadata`; the runner describes each string there separately.
    fn multipart_tool_result(&self, texts: &[String]) -> Option<Value> {
        Some(structured_result(texts))
    }
    fn image_tool_result(&self, marker: &str) -> Option<Value> {
        numbering_result(
            marker,
            &[cortexkit_role_llm_runner::tags::ToolResultBlock::Image],
        )
    }
    fn numbering_tool_result(
        &self,
        marker: &str,
        blocks: &[cortexkit_role_llm_runner::tags::ToolResultBlock<'_>],
    ) -> Option<Value> {
        numbering_result(marker, blocks)
    }
    /// The runner keys a message's parts by position in `parts`, as its tags and
    /// digest rows name them, not by OpenCode's part ids.
    fn read_parts(&self, message: &Value) -> Vec<(String, Value)> {
        message["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .map(|(index, part)| (index.to_string(), part.clone()))
            .collect()
    }
    async fn install_script(&self, session: &str, script: Script) -> Result<(), HarnessError> {
        progress("SESSION_SCRIPT", session);
        model::install(&self.model.shared, session, script);
        Ok(())
    }
    async fn install_attribution_fixture(
        &self,
        handle: &Instance,
        session: &str,
    ) -> Result<cortexkit_role_llm_runner_conformance::AttributionFixture, HarnessError> {
        native::install_unattributed(&handle.root, session).await
    }
    /// The runner reads no model catalog, so a route's stated support changes nothing
    /// and `Some(false)` or `None` needs no arrangement. Enforcement can't be arranged:
    /// OpenCode gives a plugin no way to send a schema in a constrained form, so the
    /// runner answers `best_effort` with `host_unsupported` whatever the route says.
    async fn set_structured_output_support(
        &self,
        _session: &str,
        supported: Option<bool>,
    ) -> Result<(), HarnessError> {
        match supported {
            Some(true) => Err(error(
                "OpenCode can't send a schema in a constrained form, so enforcement can't be arranged",
            )),
            Some(false) | None => Ok(()),
        }
    }
    /// The runner runs a fresh session's first Setup at send admission, before it writes
    /// any message, so that Setup names no `newest`; a Setup checkpoint reaches only moved
    /// sessions, which the `message_checkpoint` cases cover.
    fn first_setup_names_newest(&self) -> bool {
        false
    }
    async fn model_requests(
        &self,
        session: &str,
    ) -> Result<Vec<ModelRequestObservation>, HarnessError> {
        Ok(model::observations(
            &self.model.shared.0.lock().unwrap(),
            session,
        ))
    }
    /// A script naming a finish reason runs on the Anthropic-protocol model, which emits
    /// it as the step's `stop_reason` for OpenCode's AI SDK provider to read.
    fn model_finish_reason_source(&self) -> Option<&'static str> {
        Some("anthropic.messages")
    }
    async fn model_invocations(&self, session: &str) -> Result<usize, HarnessError> {
        Ok(model::observations(&self.model.shared.0.lock().unwrap(), session).len())
    }
    fn not_executed_tool_result(
        &self,
        message: &Value,
        tool_call_id: &str,
    ) -> Option<ToolResultObservation> {
        // OpenCode stores a call the plugin blocked before it ran as an `error` tool
        // part whose error text is the plugin's never-executed result,
        // `THALAMUS_TOOL_NOT_EXECUTED: <reason>`: `max_steps` at the step limit,
        // `skipped_after_submit` after the step's counted submit_result.
        let part = message["parts"]
            .as_array()?
            .iter()
            .find(|p| p["type"] == "tool" && p["callID"] == tool_call_id)?;
        let reason = part["state"]["error"].as_str().and_then(|error| {
            let (_, rest) = error.split_once("THALAMUS_TOOL_NOT_EXECUTED: ")?;
            rest.split_whitespace().next()
        });
        match part["state"]["status"].as_str()? {
            "error" if reason.is_some() => Some(ToolResultObservation::new(false, reason?)),
            "completed" | "error" => Some(ToolResultObservation::new(true, "")),
            _ => None,
        }
    }
    async fn tool_invocations(&self, arguments: &Value) -> usize {
        self.model
            .shared
            .0
            .lock()
            .unwrap()
            .counts
            .get(&arguments.to_string())
            .copied()
            .unwrap_or(0)
    }
    async fn await_tool_call(&self, arguments: &Value) -> Result<(), HarnessError> {
        tokio::time::timeout(Duration::from_secs(60), async {
            while self.tool_invocations(arguments).await == 0 {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(error)
    }
    async fn release_tool_call(&self, arguments: &Value) -> Result<(), HarnessError> {
        self.model
            .shared
            .0
            .lock()
            .unwrap()
            .released
            .push(arguments.to_string());
        self.model.shared.1.notify_all();
        Ok(())
    }
    fn retention_probe_params(
        &self,
        _session: &str,
        method: &str,
    ) -> Result<Option<Vec<Value>>, HarnessError> {
        Err(error(format!("unclassified content op {method}")))
    }
    async fn pause(&self) {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Whether `session` belongs to one of the kit's attachment cases. The kit names each
/// session `cf-<case label>-<n>`, and every attachment case's label starts with
/// `attachments_`.
fn attachment_case(session: &str) -> bool {
    session.starts_with("cf-attachments_")
}

#[test]
fn only_attachment_case_sessions_take_the_media_model() {
    assert!(attachment_case("cf-attachments_plan_sender-12"));
    assert!(!attachment_case("cf-delivery_order_sender_named-3"));
    assert!(!attachment_case("cf-tags-attachments_-4"));
}

/// The kit's capabilities for the groups the runner advertises in `role.describe`.
/// A group the kit has no capability for (`plans`) declares nothing.
fn advertised(groups: &[&str]) -> BTreeSet<Capability> {
    Capability::GROUPS
        .iter()
        .copied()
        .filter(|capability| capability.group().is_some_and(|g| groups.contains(&g)))
        .collect()
}

#[test]
fn case_end_planned_shutdown_stops_retained_main_and_case_instances() {
    let directory = tempfile::tempdir().unwrap();
    let failures = Arc::new(Mutex::new(Vec::new()));
    let states: Vec<_> = ["main", "case"]
        .into_iter()
        .map(|name| {
            Arc::new(InstanceState {
                daemon: Mutex::new(Some(daemon_shutdown::tests::fake_daemon(
                    &directory.path().join(name),
                ))),
                data: directory.path().join("data"),
                failures: failures.clone(),
            })
        })
        .collect();
    let instances = Arc::new(Mutex::new(states.iter().map(Arc::downgrade).collect()));
    let mut progress = case_progress(instances);
    progress(
        &cortexkit_role_llm_runner_conformance::SuiteProgress::CaseFinished {
            case: "synthetic",
            outcome: cortexkit_role_llm_runner_conformance::CaseOutcome::Passed,
            elapsed_ms: 0,
        },
    );
    for (state, name) in states.iter().zip(["main", "case"]) {
        assert!(state.daemon.lock().unwrap().is_none());
        assert_eq!(
            std::fs::read_to_string(directory.path().join(name)).unwrap(),
            "planned"
        );
        // Repeated callbacks and the eventual handle Drop must be harmless.
        state.stop(true);
    }
    assert!(failures.lock().unwrap().is_empty());
}

#[test]
fn media_fixtures_are_mcp_results_the_provider_answers_verbatim() {
    let image = image_result(&[1, 2, 3]);
    assert_eq!(
        image[MCP_RESULT]["content"][0],
        json!({"type":"image","mimeType":"image/png","data":"AQID"})
    );
    let texts = vec!["a".to_owned(), "b".to_owned()];
    let multi = structured_result(&texts);
    assert_eq!(multi[MCP_RESULT]["structuredContent"], json!(["a", "b"]));
    assert_eq!(multi[MCP_RESULT]["content"], json!([]));
}

#[test]
fn declared_groups_are_exactly_the_runner_advertised_ones() {
    let groups = thalamus_harness_module::runner::GROUPS;
    let declared: BTreeSet<&str> = advertised(groups)
        .into_iter()
        .filter_map(Capability::group)
        .collect();
    let unmatched: Vec<&str> = groups
        .iter()
        .copied()
        .filter(|g| !declared.contains(g))
        .collect();
    assert_eq!(
        unmatched,
        [
            // Output-reference cases inspect role.describe directly, without a Capability variant.
            "output_refs",
            "call_identity",
            "held_calls",
            "run_cancel_by_interrupt",
            "plans",
            "submit_streamed_siblings",
            "structured_output_per_session",
            "head_sender",
            "refresh_relaunch",
            "rich_ui_stamp"
        ],
        "advertised groups the kit cannot name"
    );
    assert_eq!(declared.len(), groups.len() - unmatched.len());
    for surface in [
        Capability::HistoryDisplay,
        Capability::HostHistory,
        Capability::LiveEvents,
        Capability::Streaming,
    ] {
        assert!(advertised(groups).contains(&surface));
    }
    assert!(!advertised(groups).contains(&Capability::DispatchAttribution));
    // Unadvertised groups stay undeclared, so their cases skip by name.
    assert!(!advertised(groups).contains(&Capability::ModelView));
    // The runner serves adopt for heads, and the adapter starts host sessions for it.
    assert!(advertised(groups).contains(&Capability::Adopt));
    // The runner hosts a compaction provider, so the compaction group is declared.
    assert!(advertised(groups).contains(&Capability::Compaction));
    assert!(advertised(groups).contains(&Capability::UserCommands));
}

#[test]
fn output_refs_shared_samples_keep_reply_text_parts_separate() {
    // cortexkit-rich-ui-syntax's refs-scan-samples-v1.json cases[6] and cases[7]:
    // concatenation turns the next fenced block into inline Markdown and changes
    // its reference from 9 to 8.
    let turn = ScriptedTurn::new(vec![
        ScriptedPart::Text("``a `$$tc(6)` inside`` then $$tc(7)".into()),
        ScriptedPart::Text("```\nexample $$tc(8)\n```\nAfter the fence: $$tc(9)".into()),
    ]);
    let mut parts = std::collections::BTreeMap::<usize, String>::new();
    if output_refs_provider("output_refs_shared_samples-session") == Some(ANTHROPIC_PROVIDER) {
        for (event, data) in model::anthropic_events(&turn, false) {
            if event == "content_block_delta" && data["delta"]["type"] == "text_delta" {
                parts
                    .entry(data["index"].as_u64().unwrap() as usize)
                    .or_default()
                    .push_str(data["delta"]["text"].as_str().unwrap());
            }
        }
    } else {
        for chunk in model::chunks(&turn, false) {
            if let Some(text) = chunk["choices"][0]["delta"]["content"].as_str() {
                parts.entry(0).or_default().push_str(text);
            }
        }
    }
    let mut resolution = cortexkit_role_llm_runner::output_refs::Resolution::new();
    let mut serial = 0;
    for text in parts.values() {
        resolution.reply(text, &std::collections::BTreeMap::new(), &mut || {
            serial += 1;
            format!("reference-{serial}")
        });
    }
    let tags: Vec<_> = resolution
        .records
        .iter()
        .filter_map(|record| record.tag.as_deref())
        .collect();
    assert_eq!(
        tags,
        ["7", "9"],
        "scripted model merged independent scanner sample text parts"
    );
    assert_eq!(parts.len(), 2);
}

#[test]
fn user_command_fixture_plans_are_admitted_and_collision_has_two_providers() {
    for collision in [false, true] {
        let fixture = cortexkit_role_llm_runner_conformance::UserCommandFixture {
            collision,
            interactive: false,
            host_replies_outside_history: false,
        };
        let plan = command_plan("fixture-session", &fixture);
        let decoded = thalamus_harness_module::runner::plan::PlanSpec::decode(
            plan.as_object().unwrap(),
            false,
            thalamus_harness_module::runner::GROUPS,
        )
        .unwrap();
        assert!(!decoded.interactive);
        assert_eq!(decoded.tool_items.len(), if collision { 2 } else { 1 });
        for item in &decoded.tool_items {
            assert_eq!(item.params["user_command_fixture"], "fixture-session");
        }
        // Every item names its preset, so this plan is admissible under the runner's
        // refusal of preset-less system text. The collision plan's only collision is the
        // command both providers declare.
        assert!(decoded
            .tool_items
            .iter()
            .all(|item| item.preset.as_deref() == Some("conformance")));
        if collision {
            let names: Vec<&str> = decoded.composition["providers"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|provider| provider["tools"].as_array().unwrap())
                .map(|tool| tool["name"].as_str().unwrap())
                .collect();
            let mut sorted = names.clone();
            sorted.sort_unstable();
            sorted.dedup();
            assert_eq!(
                names.len(),
                sorted.len(),
                "the collision plan repeats a tool name"
            );
        }
    }
}
