pub use super::crash::private_dir;
use super::host::Host;
use super::model::tag_read_case;
use super::{
    claude_code, crash, model, native, route, routing_fixture, step_hooks, tool_result_cut,
};
#[path = "captures.rs"]
mod capture;
#[path = "shown.rs"]
mod shown;
#[path = "signed_tool.rs"]
mod signed_tool;
use cortexkit_role_harness::{
    Harness, HarnessError, KillPoint, KillReport, PointDeclaration, RouteStamp, ScopeStamp, Trigger,
};
#[path = "evidence.rs"]
mod evidence;
#[path = "follows_folder.rs"]
mod follows_folder;
#[path = "mid_run_model.rs"]
pub(super) mod mid_run_model;
#[path = "native_empty.rs"]
mod native_empty;
#[path = "output_ref_fixtures.rs"]
mod output_ref_fixtures;
#[path = "restart.rs"]
mod restart;
#[path = "selected_turn.rs"]
pub(super) mod selected_turn;
#[path = "step_events.rs"]
mod step_events;
use cortexkit_role_llm_runner_conformance::{
    AccountWaitCause, AttachmentMimeFixture, Capability, LlmRunnerSubject, ModelRequestObservation,
    RunnerRoute as _, Script, ScriptedPart, ScriptedToolOutcome, ScriptedTurn, SpendLimitPoint,
    ToolResultLimitObservation, ToolResultObservation,
};
use cortexkit_test_support::ckdev_binary;
use harness_llm_runner_conformance::LEGACY_ERROR_RESULT;
use serde_json::{json, Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::{Child, Command},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

/// The member of a scripted tool result that the conformance provider
/// (`src/provider.rs`, `MCP_RESULT`) answers verbatim as the MCP tool result.
const MCP_RESULT: &str = "conformance_mcp_result";

/// The provider of `session`'s model where the output-reference case needs another than
/// [`Subject::model_provider`] names.
fn output_refs_provider(host: Host, session: &str) -> Option<&'static str> {
    // OpenAI content deltas merge adjacent text parts. The shared scanner samples
    // include unfinished code fences, so their text-part boundaries must survive.
    // Claude Code's only provider speaks the Anthropic protocol already, and Pi's is chosen
    // by case ([`super::pi::model_provider`]).
    (host == Host::OpenCode2 && session.contains("output_refs_shared_samples"))
        .then_some(ANTHROPIC_PROVIDER)
}

/// The width and height a PNG states in its header.
fn png_size(bytes: &[u8]) -> (u32, u32) {
    assert!(
        bytes.starts_with(b"\x89PNG\r\n\x1a\n") && bytes.get(12..16) == Some(b"IHDR"),
        "the kit's image fixtures are PNG files"
    );
    let number = |at: usize| u32::from_be_bytes(bytes[at..at + 4].try_into().unwrap());
    (number(16), number(20))
}

/// A scripted result the provider answers as an MCP tool result holding one PNG image.
/// The scripted tool answers in `tool-result/v1`, whose images state their size in pixels;
/// the module refuses a reply without it as undecodable.
fn image_result(bytes: &[u8]) -> Value {
    let data = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, bytes);
    let (width, height) = png_size(bytes);
    json!({
        (MCP_RESULT): {"content":[{"type":"image","mimeType":"image/png","data":data,
            "width":width,"height":height}],"isError":false}
    })
}

/// A scripted result the provider answers as an MCP tool result with one text block for
/// each of `texts`, in order.
fn text_blocks_result(texts: &[String]) -> Value {
    let blocks: Vec<Value> = texts
        .iter()
        .map(|text| json!({"type": "text", "text": text}))
        .collect();
    json!({
        (MCP_RESULT): {"content": blocks, "isError": false}
    })
}

/// A scripted result the provider answers as an MCP tool result with no text blocks and
/// `texts` as its `structuredContent`.
fn structured_result(texts: &[String]) -> Value {
    json!({
        (MCP_RESULT): {"content":[],"structuredContent":texts,"isError":false}
    })
}

/// The top-level parts of an OpenCode 2 message as the runner keys them, in message
/// order, one for every native unit the runner contract counts for the row (its
/// OpenCode 2 parts section): an assistant row's `content` items by position; a user
/// row's skills that carry text as `skill:<i>`, then its own text as `text` unless it is
/// empty, then its attached files as `file:<i>`; one `text` part for a synthetic,
/// system, skill, location-switched or foreground shell row; none for a model switch, a
/// background shell or a row OpenCode never sends. A `media: "descriptors"` read, which
/// replaces large payloads with references, may serve a long text as a `text_ref`; that
/// is still the part. The value of a location-switched or shell row's part is the text
/// the contract has the model see, since the row holds it in no single member.
fn opencode2_parts(message: &Value) -> Vec<(String, Value)> {
    let text = |value: Value| vec![("text".to_owned(), value)];
    match message["type"].as_str() {
        Some("assistant") => message["content"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .map(|(index, part)| (index.to_string(), part.clone()))
            .collect(),
        Some("user") => {
            let skills = message["skills"]
                .as_array()
                .into_iter()
                .flatten()
                .enumerate()
                .filter(|(_, skill)| skill.get("text").is_some_and(|text| !text.is_null()))
                .map(|(index, skill)| (format!("skill:{index}"), skill.clone()));
            let own = message
                .get("text")
                .filter(|text| !text.is_null() && text.as_str() != Some(""))
                .map(|text| ("text".to_owned(), text.clone()));
            let files = message["files"]
                .as_array()
                .into_iter()
                .flatten()
                .enumerate()
                .map(|(index, file)| (format!("file:{index}"), file.clone()));
            skills.chain(own).chain(files).collect()
        }
        Some("synthetic" | "system" | "skill") => text(message["text"].clone()),
        Some("shell") if message["metadata"]["background"] == true => Vec::new(),
        Some("location-switched" | "shell") => text(
            cortexkit_role_llm_runner::serializer_profile::opencode_v2_projected_content(message)
                .ok()
                .and_then(|units| units.as_array()?.first().cloned())
                .unwrap_or(Value::Null),
        ),
        _ => Vec::new(),
    }
}

fn read_parts(host: Host, message: &Value) -> Vec<(String, Value)> {
    match host {
        Host::OpenCode2 => opencode2_parts(message),
        Host::ClaudeCode => anthropic_parts(message),
        Host::Pi => pi_parts(message),
    }
}

/// A Pi read carries a journal row. Read its content slots independently of
/// `part_digests` so the kit can check Thalamus's positional keys. Tool call
/// IDs and nested payloads do not get keys of their own.
fn pi_parts(row: &Value) -> Vec<(String, Value)> {
    let projected;
    let content = match (row["type"].as_str(), row["message"]["role"].as_str()) {
        (Some("branch_summary"), _) | (Some("message"), Some("bashExecution")) => {
            // Pi renders shell and summary text from fields outside of content.
            projected = cortexkit_role_llm_runner::serializer_profile::pi_projected_content(row);
            projected.as_ref().unwrap_or(&Value::Null)
        }
        (Some("message"), _) => &row["message"]["content"],
        (Some("custom_message"), _) => &row["content"],
        _ => return Vec::new(),
    };
    match content {
        Value::Array(parts) => parts
            .iter()
            .enumerate()
            .map(|(index, part)| (index.to_string(), part.clone()))
            .collect(),
        Value::String(_) => vec![("0".to_owned(), content.clone())],
        _ if content["type"] == "text_ref" => vec![("0".to_owned(), content.clone())],
        _ => Vec::new(),
    }
}

fn pi_tool_output_pointer(row: &Value, index: usize) -> Option<String> {
    if row["type"] != "message" || row["message"]["role"] != "toolResult" {
        return None;
    }
    let content = &row["message"]["content"];
    if content.get(index).is_some() {
        Some(format!("/message/content/{index}"))
    } else if index == 0 && (content.is_string() || content["type"] == "text_ref") {
        Some("/message/content".to_owned())
    } else {
        None
    }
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

/// The module the owner's scope admits as a carrier to the harness (the provider's
/// `SCOPE_CARRIER`, which lists it in the owner's `scope.sync`).
const SCOPE_CARRIER: &str = "conformance-sender";

/// The compaction provider the output-reference fixture plans name: it answers Setup
/// `ready`, acknowledges notices and brings no view (`src/provider.rs`,
/// `compaction_answer`), so those sessions' model requests show part numbers.
const COMPACTION_PROVIDER: &str = "conformance-compaction";

/// The model catalog's module id (`src/provider.rs`, `MODEL_CATALOG`).
const MODEL_CATALOG: &str = "fusiform";

/// Whether kit case `case` runs with the stand-in model catalog. The temperature cases ask
/// for 2, which the runner sends only to a model whose catalog facts say it takes that much.
/// A separate model-change case needs the catalog to say that changing effort keeps the cache.
fn model_catalog_case(case: &str) -> bool {
    case.starts_with("temperature_") || mid_run_model::effort_case(case)
}

pub(super) fn speed_fixture() -> bool {
    std::env::var_os("THALAMUS_TEST_SERVICE_TIER").as_deref() == Some("1".as_ref())
}

/// The preset every plan naming [`COMPACTION_PROVIDER`] gives its compaction item.
const COMPACTION_PRESET: &str = "conformance";

/// The preset of the compaction plan-change switch case's replacement item
/// ([`compaction_plan`]). Its provider is the same stand-in, which answers Setup `ready`
/// for every preset, so the replacement is an item the rig can serve; it differs from the
/// opening plan's item only in its preset, which is enough to change the session's
/// compaction item.
const COMPACTION_SWITCH_PRESET: &str = "conformance-switched";

/// `plan` with [`COMPACTION_PROVIDER`] and `preset` as its compaction item. Only the
/// compaction plan-change cases' plans are built here; every other session's plan keeps
/// what [`Subject::send_fields`] gives it.
fn compaction_plan(mut plan: Value, preset: &str) -> Option<Map<String, Value>> {
    let object = plan.as_object_mut()?;
    object.insert(
        "compaction_item".into(),
        json!({"provider": COMPACTION_PROVIDER, "preset": preset}),
    );
    Some(object.clone())
}

/// The sender the tag-read sessions' plans mark `person: true`: the app that carries a
/// person's own messages, which the person-message fixture sends through.
const PERSON_SENDER: &str = "conformance-sender-b";

/// Whether `session` belongs to one of the kit's call-yield or notice-yield cases, or to the
/// case that stops a run after such a yield. Their plans offer the scripted tool as one that
/// can hand back. The kit names each session `cf-<case label>-<n>`, and those cases' labels
/// are their names. A call-yield case opens its session before it installs the fixture, so
/// the plan can't wait for that.
fn call_yield_case(session: &str) -> bool {
    [
        "cf-call_yield_",
        "cf-notice_yield_",
        "cf-run_cancel_withdraw_leaves_background_call-",
    ]
    .iter()
    .any(|label| session.starts_with(label))
}

/// `plan` with the scripted tool tagged `call.yield/v1`, in the tool item's params the
/// provider reads (`call_yield`) and in the composition, as the provider's catalog
/// answer then lists it.
fn yielding_plan(plan: &mut Value) {
    plan["tool_items"][0]["params"]["call_yield"] = json!(true);
    plan["composition"]["providers"][0]["tools"][0]["capabilities"] =
        json!([cortexkit_role_tool_provider::CALL_YIELD_TOOL_TAG]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
}

/// Name the tools provider among `plan`'s senders, as a deployment's plan names a
/// provider whose notices may join the session: the runner sends a handed-back call's
/// late result as a notice from that provider only when the plan names it. It gets no
/// grant to start a run.
fn with_provider_sender(plan: &mut Value) {
    let sender = serde_json::to_value(cortexkit_role_llm_runner::delivery_order::PlanSender::new(
        "conformance-tools",
    ))
    .unwrap();
    match plan["senders"].as_array_mut() {
        Some(senders) => senders.push(sender),
        None => plan["senders"] = json!([sender]),
    }
}

pub(super) fn error(e: impl std::fmt::Display) -> HarnessError {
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
pub(super) fn json_file(path: &Path, value: &Value) -> Result<(), HarnessError> {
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

/// The session's `session.head` reply.
async fn session_head(route: &route::Route) -> Result<Value, HarnessError> {
    match route.request("session.head", json!({})).await {
        Ok(cortexkit_role_llm_runner_conformance::Reply::Response(head)) => Ok(head),
        Ok(other) => Err(error(format!("session.head refused: {other:?}"))),
        Err(failure) => Err(error(failure.message)),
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

/// Run `future` to its end on a thread and runtime of its own, for a synchronous kit hook
/// the kit calls from async code. `None` if that thread panicked.
fn blocking<T: Send + 'static>(
    future: impl std::future::Future<Output = Result<T, HarnessError>> + Send + 'static,
) -> Option<Result<T, HarnessError>> {
    std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(error)?
            .block_on(future)
    })
    .join()
    .ok()
}

/// The tag number the runner gives each part of message `mid` of kit session `session`,
/// by part id, read the way the session's compaction provider reads it: a
/// `session.entries` request (compaction-runner v1) on a route the daemon attests as that
/// provider, under the session's scope. The runner numbers a part when it stores its
/// message, before any request shows it.
async fn compaction_part_tags(
    root: &Path,
    session: &str,
    mid: &str,
) -> Result<Vec<(String, Option<u64>)>, HarnessError> {
    let route = compaction_route(root, session).await?;
    let page = compaction_call(
        &route,
        1,
        "session.entries",
        json!({"select":{"by":"mids","mids":[mid]},"detail":"compact"}),
    )
    .await?;
    Ok(page["entries"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|entry| entry["mid"] == mid)
        .flat_map(|entry| entry["parts"].as_array().into_iter().flatten())
        .filter_map(|part| Some((part["id"].as_str()?.to_owned(), part["tag"].as_u64())))
        .collect())
}

/// The answer to request `method`, the `corr`th on `route` ([`compaction_route`]).
async fn compaction_call(
    route: &route::Route,
    corr: u64,
    method: &str,
    params: Value,
) -> Result<Value, HarnessError> {
    let mut stream = route.stream.lock().await;
    let request = json!({"method": method, "params": params});
    match route::rpc(&mut stream, route.channel, route.epoch, corr, request)
        .await
        .map_err(|failure| error(failure.message))?
    {
        cortexkit_role_llm_runner_conformance::Reply::Response(answer) => Ok(answer),
        refusal => Err(error(format!("{method}: {refusal:?}"))),
    }
}

async fn compaction_route(root: &Path, session: &str) -> Result<route::Route, HarnessError> {
    let identity = root.join(format!("{COMPACTION_PROVIDER}.json"));
    wait_file(&identity).await?;
    let consumer: Value =
        serde_json::from_slice(&std::fs::read(&identity).map_err(error)?).map_err(error)?;
    let request = json!({"op":"route.open","target":{"kind":"management_surface","module_id":"thalamus-harness"},
        "identity":{"project_root":root.join("project"),"harness":Host::selected().harness(),"session":native::bound_name(session)},
        "consumer_identity":consumer,"scope":{"owner":{"kind":"reserved","module_id":"conformance-owner"},"ref":"conformance","scope_epoch":1},
        "role_versions":{"compaction-runner":"v1"}});
    route::Route::open(&root.join("runtime/subc-connection.json"), request).await
}

pub struct Instance {
    pub root: PathBuf,
    state: Arc<InstanceState>,
}

#[path = "daemon_loss.rs"]
pub mod daemon_loss;
#[path = "daemon_shutdown.rs"]
mod daemon_shutdown;
#[path = "held_restart.rs"]
mod held_restart;

struct InstanceState {
    daemon: Mutex<Option<Child>>,
    /// Set while `kill_at` holds the daemon stopped for the restart on its root
    /// ([`held_restart`]); every release resumes it first.
    held: std::sync::atomic::AtomicBool,
    events: Mutex<Option<Arc<step_events::Bus>>>,
    listed_pi_fixtures: Mutex<Vec<PathBuf>>,
    data: PathBuf,
    failures: Arc<Mutex<Vec<String>>>,
}

impl InstanceState {
    fn remove_pi_fixture_listings(&self) {
        // The kit reuses its main scratch root. Keep the journals for evidence,
        // but remove the listings so the next case won't restart these Pi processes.
        for listing in self.listed_pi_fixtures.lock().unwrap().drain(..) {
            if let Err(error) = std::fs::remove_file(&listing) {
                self.failures.lock().unwrap().push(format!(
                    "removing the Pi fixture listing {}: {error}",
                    listing.display()
                ));
            }
        }
    }

    fn stop(&self, planned: bool) {
        // A stopped daemon would sit out the planned shutdown and then be killed,
        // leaving its modules' process groups behind.
        if let Err(error) = self.resume_daemon() {
            let detail = format!("resuming the held daemon failed: {error}");
            eprintln!("KIT_TEARDOWN_FAILURE {detail}");
            self.failures.lock().unwrap().push(detail);
        }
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
        self.events.lock().unwrap().take();
    }
}

// The model-change restart case drops its original handle before asking for the
// replacement. The held restart owns the same daemon until then.
impl Drop for InstanceState {
    fn drop(&mut self) {
        self.stop(true);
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
    /// The host the run's sessions are on ([`Host`]).
    host: Host,
    daemon: PathBuf,
    harness: PathBuf,
    provider: PathBuf,
    vault: PathBuf,
    pub(super) native_read_grants: Arc<native::ReadGrants>,
    /// The host's executable: stock OpenCode, Pi or Claude Code at a supported version.
    executable: PathBuf,
    repo: PathBuf,
    captures: Mutex<capture::Captures>,
    instances: Arc<Mutex<Vec<Weak<InstanceState>>>>,
    /// Daemons `kill_at` keeps, stopped, for the restart on the same root.
    held_restarts: held_restart::HeldRestarts,
    shutdown_failures: Arc<Mutex<Vec<String>>>,
    current_case: Arc<Mutex<String>>,
    folders: Mutex<follows_folder::Folders>,
    selected_turn: selected_turn::Fixtures,
    cut_reads: Arc<Mutex<tool_result_cut::Reads>>,
    step_hooks: step_hooks::StepHooks,
    /// The folder the cleared-note auth stand-in reads its routes from
    /// ([`model::ClearedRoutes`]), when the run opts into the cleared-ride cases.
    cleared_routes: Option<tempfile::TempDir>,
}

/// The host's `--version` answer, asked with nothing of the machine's own setup.
fn version_of(executable: &Path) -> String {
    let home = tempfile::tempdir().unwrap();
    let version = Command::new(executable)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("HOME", home.path())
        .arg("--version")
        .output()
        .unwrap();
    assert!(
        version.status.success(),
        "{} --version failed",
        executable.display()
    );
    String::from_utf8(version.stdout).unwrap().trim().to_owned()
}

/// Stock OpenCode named by `THALAMUS_OPENCODE2_BIN`.
fn opencode2_executable() -> PathBuf {
    let opencode = PathBuf::from(std::env::var_os("THALAMUS_OPENCODE2_BIN").expect(
        "set THALAMUS_OPENCODE2_BIN to private stock OpenCode 2.3.2, 2.4.1, 2.4.2, 2.4.3, 2.4.4, 2.4.5, 2.4.6, 2.5.0, 2.5.1, 2.6.0, 2.6.1, 2.6.2, 2.6.3, 2.6.4, 2.6.5, 2.6.6 or 2.6.7",
    ));
    let version = version_of(&opencode);
    assert!(
        matches!(
            version.as_str(),
            "opencode v2.3.2"
                | "opencode v2.4.1"
                | "opencode v2.4.2"
                | "opencode v2.4.3"
                | "opencode v2.4.4"
                | "opencode v2.4.5"
                | "opencode v2.4.6"
                | "opencode v2.5.0"
                | "opencode v2.5.1"
                | "opencode v2.6.0"
                | "opencode v2.6.1"
                | "opencode v2.6.2"
                | "opencode v2.6.3"
                | "opencode v2.6.4"
                | "opencode v2.6.5"
                | "opencode v2.6.6"
                | "opencode v2.6.7"
        ),
        "{version}"
    );
    opencode
}

/// A supported release named by `THALAMUS_CLAUDE_CODE_BIN`.
/// `probes/claude-code-linux/fetch.sh` stages these releases.
fn claude_code_executable() -> PathBuf {
    let claude = PathBuf::from(
        std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").unwrap_or_else(|| {
            panic!(
                "set THALAMUS_CLAUDE_CODE_BIN to Claude Code 2.1.358, 2.1.357, 2.1.356, 2.1.355, 2.1.354, 2.1.353, 2.1.352, 2.1.351, 2.1.350, 2.1.349, 2.1.348, 2.1.347, 2.1.346, 2.1.341, 2.1.337, 2.1.336, 2.1.335 or 2.1.332"
            )
        }),
    );
    let version = version_of(&claude);
    assert!(
        matches!(
            version.as_str(),
            "2.1.358 (Claude Code)"
                | "2.1.357 (Claude Code)"
                | "2.1.356 (Claude Code)"
                | "2.1.355 (Claude Code)"
                | "2.1.354 (Claude Code)"
                | "2.1.353 (Claude Code)"
                | "2.1.352 (Claude Code)"
                | "2.1.351 (Claude Code)"
                | "2.1.350 (Claude Code)"
                | "2.1.349 (Claude Code)"
                | "2.1.348 (Claude Code)"
                | "2.1.347 (Claude Code)"
                | "2.1.346 (Claude Code)"
                | "2.1.341 (Claude Code)"
                | "2.1.337 (Claude Code)"
                | "2.1.336 (Claude Code)"
                | "2.1.335 (Claude Code)"
                | "2.1.332 (Claude Code)"
        ),
        "expected Claude Code 2.1.358, 2.1.357, 2.1.356, 2.1.355, 2.1.354, 2.1.353, 2.1.352, 2.1.351, 2.1.350, 2.1.349, 2.1.348, 2.1.347, 2.1.346, 2.1.341, 2.1.337, 2.1.336, 2.1.335 or 2.1.332, got {version}"
    );
    claude
}

/// Whether this run opts into the kit's cleared-ride cases: its environment sets
/// `KIT_CLEARED_RIDES` to `1`. The module declares `turn_system_cleared` as it ships; the
/// opt-in only loads the cleared-note auth stand-in into the server, so ordinary runs
/// leave it out and report those cases N/A.
fn cleared_rides_opted_in() -> bool {
    std::env::var_os("KIT_CLEARED_RIDES").is_some_and(|value| value == "1")
}

/// The OpenCode provider that reaches the loopback model over the Anthropic Messages
/// protocol, for sessions whose script needs it (`model::uses_anthropic_protocol`).
const ANTHROPIC_PROVIDER: &str = "conformance-anthropic";
/// The provider a Claude Code session's model is named under: Claude Code serves
/// Anthropic's models only.
const CLAUDE_CODE_PROVIDER: &str = "anthropic";
/// The plan-note fixture's replacement system text, its owner's short note about it, and
/// the tool its plan offers in place of `conformance_echo`.
const PLAN_NOTES_SYSTEM_TEXT: &str =
    "Conformance plan-notes system text: review every change before it lands, and report each finding.";
const PLAN_NOTES_NOTE: &str = "Review changes before they land.";
const PLAN_NOTES_KEPT_TOOL: &str = "conformance_kept";

/// The system text a Claude Code session's default plan carries ([`Subject::plan`]), which
/// the tools provider answers verbatim from the item's params.
const CLAUDE_CODE_SYSTEM_TEXT: &str = "Conformance system text: answer as the script says.";

/// Whether this run gives Claude Code sessions the default plan as OpenCode 2 sessions
/// get it, with no system text: its environment sets `KIT_CLAUDE_CODE_PLAIN_PLAN` to `1`.
/// By default a plan without its own system text gets [`CLAUDE_CODE_SYSTEM_TEXT`]
/// ([`Subject::claude_code_system_text`]). The switch exercises the gateway path that
/// accepts the host's billing and SDK lines without any plan text.
fn claude_code_plain_plan() -> bool {
    std::env::var_os("KIT_CLAUDE_CODE_PLAIN_PLAN").is_some_and(|value| value == "1")
}

/// The plan a session's first send carries unless its case needs another: the scripted
/// tool from `conformance-tools`, and no compaction item.
fn default_plan() -> Value {
    let composition = json!({"providers":[{"provider":"conformance-tools","tools":[{"name":"conformance_echo","capabilities":[]}]}],"step_transform_items":[]});
    json!({"tool_items":[{"provider":"conformance-tools","preset":"conformance","params":{}}],"system_text_items":[],"step_transform_items":[],"composition_digest":cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),"composition":composition})
}

fn opt_in_fork_tools(configuration: &mut Value, host: Host, setting: Option<&std::ffi::OsStr>) {
    // The host's normal setting controls both advertisement and admission. It is on by
    // default, as shipped; `KIT_FORK_TOOLS=0` turns it off to check the undeclared host.
    let enabled = match setting.and_then(|value| value.to_str()) {
        Some("1") => true,
        Some("0") => false,
        _ => return,
    };
    let host_section = match host {
        Host::OpenCode2 => "opencode2",
        Host::ClaudeCode => "claude_code",
        Host::Pi => "pi",
    };
    configuration[host_section]["fork_tools"] = json!(enabled);
}

#[test]
fn fork_tools_setting_opts_in_only_the_selected_host() {
    for (host, selected, other) in [
        (Host::OpenCode2, "opencode2", "claude_code"),
        (Host::ClaudeCode, "claude_code", "opencode2"),
    ] {
        let original = json!({"opencode2": {}, "claude_code": {}});
        let mut configuration = original.clone();
        opt_in_fork_tools(&mut configuration, host, None);
        assert_eq!(configuration, original);
        opt_in_fork_tools(&mut configuration, host, Some("0".as_ref()));
        assert_eq!(configuration[selected]["fork_tools"], false);
        opt_in_fork_tools(&mut configuration, host, Some("1".as_ref()));
        assert_eq!(configuration[selected]["fork_tools"], true);
        assert_eq!(configuration[other], original[other]);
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
    current_case: Arc<Mutex<String>>,
) -> impl FnMut(&cortexkit_role_llm_runner_conformance::SuiteProgress) + Send + 'static {
    move |event| {
        use cortexkit_role_llm_runner_conformance::SuiteProgress;
        match event {
            SuiteProgress::CaseStarted { case, .. } => {
                *current_case.lock().unwrap() = case.to_string();
                if (*case == "tool_result_cut_program_data_empty"
                    && Host::selected() == Host::OpenCode2)
                    || follows_folder::case_enabled(case)
                {
                    // The initial daemon may predate case selection. Relaunch it with the
                    // case's native handoff recorder or scope owner fixture before routing.
                    for instance in instances.lock().unwrap().iter().filter_map(Weak::upgrade) {
                        instance.stop(true);
                    }
                }
                eprintln!("KIT_CASE_START {case}");
            }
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
                        instance.remove_pi_fixture_listings();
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
    pub async fn check_selected_turn_opt_in(
        &self,
        route: &route::Route,
    ) -> Result<(), HarnessError> {
        selected_turn::check_opt_in(self, route).await
    }

    pub fn case_progress(
        &self,
    ) -> impl FnMut(&cortexkit_role_llm_runner_conformance::SuiteProgress) + Send + 'static {
        case_progress(self.instances.clone(), self.current_case.clone())
    }

    pub fn assert_shutdown_succeeded(&self) {
        let failures = self.shutdown_failures.lock().unwrap();
        assert!(
            failures.is_empty(),
            "planned shutdown failures: {failures:?}"
        );
    }

    /// Raw step hints published for one session since the preceding observation.
    pub(super) async fn raw_step_hints(
        &self,
        handle: &Instance,
        session: &str,
    ) -> Result<Vec<String>, HarnessError> {
        let bus = handle.state.events.lock().unwrap().clone().ok_or_else(|| {
            error("the step-event subscriber was not started before the first send")
        })?;
        bus.observe_raw(session).await
    }

    pub fn new() -> Self {
        use sha2::Digest;
        eprintln!(
            "KIT_ADAPTER_SOURCE native={:x} progress={}",
            sha2::Sha256::digest(include_bytes!("native.rs")),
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
        let host = Host::selected();
        let executable = match host {
            Host::OpenCode2 => opencode2_executable(),
            Host::ClaudeCode => claude_code_executable(),
            Host::Pi => super::pi::executable(),
        };
        eprintln!("KIT_HOST {}", host.harness());
        let daemon = ckdev_binary(PathBuf::from(
            std::env::var_os("CK_SUBC_BIN").expect("set CK_SUBC_BIN to the pinned build artifact"),
        ));
        let harness = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
        let provider = ckdev_binary(env!("CARGO_BIN_EXE_conformance-provider"));
        let vault = ckdev_binary(env!("CARGO_BIN_EXE_harness-native-fixture"));
        let model = model::Model::start();
        let cleared_routes = cleared_rides_opted_in().then(|| tempfile::tempdir().unwrap());
        if let Some(folder) = &cleared_routes {
            let mut state = model.shared.0.lock().unwrap();
            state.cleared.folder = Some(folder.path().to_owned());
        }
        Self {
            model,
            host,
            daemon,
            harness,
            provider,
            vault,
            native_read_grants: Arc::default(),
            executable,
            repo,
            captures: Mutex::new(capture::Captures::default()),
            instances: Default::default(),
            held_restarts: Default::default(),
            shutdown_failures: Default::default(),
            current_case: Default::default(),
            folders: Default::default(),
            selected_turn: Default::default(),
            cut_reads: Default::default(),
            step_hooks: Default::default(),
            cleared_routes,
        }
    }
    /// The provider a session's model is named under when its script needs nothing of the
    /// Anthropic protocol: OpenCode 2's OpenAI-compatible loopback provider, or Claude
    /// Code's only provider.
    fn text_provider(&self) -> &'static str {
        match self.host {
            Host::OpenCode2 => "conformance",
            Host::ClaudeCode => CLAUDE_CODE_PROVIDER,
            Host::Pi => "conformance",
        }
    }
    fn model(&self, session: &str) -> String {
        model::model_id(&mut self.model.shared.0.lock().unwrap(), session)
    }
    fn pi_tag_photo(&self, session: &str) -> bool {
        self.host == Host::Pi
            && tag_read_case(session)
            && super::pi::tag_photo_case(&self.current_case.lock().unwrap())
    }
    /// Have the tools provider declare exactly `provides` as its module capabilities in the
    /// daemon catalog, through a `catalog.update` the provider sends, and wait until the
    /// daemon has installed them.
    async fn declare_tools_capabilities(&self, provides: &[String]) -> Result<(), HarnessError> {
        let version = {
            let mut state = self.model.shared.0.lock().unwrap();
            state.catalog.version += 1;
            state.catalog.provides = provides.to_vec();
            state.catalog.version
        };
        self.model.shared.1.notify_all();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let answered = self.model.shared.0.lock().unwrap().catalog.answered.clone();
            match answered {
                Some((seen, true, _)) if seen >= version => return Ok(()),
                Some((seen, false, reply)) if seen == version => {
                    return Err(error(format!(
                        "the daemon refused the tools provider's capabilities {provides:?}: {reply}"
                    )))
                }
                _ if tokio::time::Instant::now() > deadline => {
                    return Err(error(format!(
                        "the tools provider never declared the capabilities {provides:?}"
                    )))
                }
                _ => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    }
    fn plan(&self) -> Value {
        let mut plan = default_plan();
        self.claude_code_system_text(&mut plan);
        plan
    }
    fn model_provider(&self, session: &str, model: &str) -> &'static str {
        if self
            .model
            .shared
            .0
            .lock()
            .unwrap()
            .service_tier_sessions
            .contains(session)
        {
            return if self.host == Host::Pi {
                "kit-codex"
            } else {
                "openai"
            };
        }
        if self.host == Host::Pi {
            return super::pi::model_provider(&self.current_case.lock().unwrap());
        }
        if self.host == Host::ClaudeCode {
            CLAUDE_CODE_PROVIDER
        } else if model.starts_with("claude-")
            || tag_read_case(session)
            || self
                .model
                .shared
                .0
                .lock()
                .unwrap()
                .uses_anthropic_protocol(model)
        {
            ANTHROPIC_PROVIDER
        } else {
            "conformance"
        }
    }

    fn withdrawal_sign_in(&self) -> &'static str {
        if self.host == Host::ClaudeCode {
            "oauth"
        } else {
            "chatgpt"
        }
    }
    /// Gives `plan` the Claude Code adapter's fixed system text
    /// ([`claude_code_plain_plan`]) when the run's host is Claude Code and the plan names
    /// no system text of its own.
    fn claude_code_system_text(&self, plan: &mut Value) {
        let plain = plan["system_text_items"]
            .as_array()
            .is_none_or(|items| items.is_empty());
        if self.host == Host::ClaudeCode && plain && !claude_code_plain_plan() {
            plan["system_text_items"] = json!([{"provider": "conformance-tools",
                "preset": "conformance", "params": {"plan_notes_text": CLAUDE_CODE_SYSTEM_TEXT}}]);
        }
    }
    /// The module's configuration file for the run's host: OpenCode 2's section, whose
    /// providers reach the loopback model, or Claude Code's, whose gateway the module
    /// points at the loopback model ([`Self::launch`] names it in the module's
    /// environment).
    /// The deployment file (`config.json` format 2) the module reads: which hosts are
    /// installed and how. The person's choices go in the user settings file instead
    /// ([`Self::harness_settings`]).
    fn harness_config(&self) -> Value {
        if self.host == Host::Pi {
            return super::pi::config(&self.executable);
        }
        if self.host == Host::ClaudeCode {
            return json!({"format": 2, "claude_code": {
                "executable": self.executable,
                "version": thalamus_harness_module::claude_code::process::PINNED_VERSION,
                "plugin": self.repo.join("claude-code-plugin/thalamus"),
            }});
        }
        let model_count = if speed_fixture() { 16 } else { 1024 };
        let models: Map<String, Value> = (0..model_count).flat_map(|n| {
            [None,Some(true),Some(false)].into_iter().map(move |media| {
                let suffix = match media {None => "",Some(true) => "-media",Some(false) => "-text"};
                let mut model = json!({"name":format!("Script {n}{suffix}"),"limit":{"context":1048576,"output":32768}});
                if let Some(accepts) = media { model["attachment"] = json!(accepts); model["modalities"] = json!({"input":if accepts {vec!["text","image","pdf"]} else {vec!["text"]},"output":["text"]}); }
                (format!("script-{n}{suffix}"), model)
            })
        }).collect();
        // The Anthropic-protocol provider also lists each script under a Claude 5 id, which
        // the plan-note cases run on (`model::model_id`).
        let mut anthropic_models = models.clone();
        for n in 0..model_count {
            anthropic_models.insert(
                model::claude_id(n),
                json!({"name":format!("Claude script {n}"),"limit":{"context":1048576,"output":32768}}),
            );
            anthropic_models.insert(
                model::bound_claude_id(n),
                json!({"name":format!("Claude 5.5 script {n}"),"limit":{"context":1048576,"output":32768}}),
            );
        }
        let mut opencode2 = json!({"executable":self.executable,"plugin":self.repo.join("opencode2-plugin/thalamus"),"providers":{"provider":{"conformance":{"npm":"@ai-sdk/openai-compatible","name":"Conformance loopback","options":{"baseURL":format!("http://{}/v1",self.model.address),"apiKey":"unused"},"models":models},ANTHROPIC_PROVIDER:{"npm":"@ai-sdk/anthropic","name":"Conformance loopback (Anthropic protocol)","options":{"baseURL":format!("http://{}/v1",self.model.address),"apiKey":"unused"},"models":anthropic_models}}}});
        if mid_run_model::effort_case(&self.current_case.lock().unwrap()) {
            mid_run_model::opencode_efforts(&mut opencode2);
        }
        // A run opted into the cleared-ride cases loads the cleared-note auth stand-in
        // into the server, reading its routes from the rig's folder.
        if let Some(folder) = &self.cleared_routes {
            opencode2["hosts"] = json!({
                "plugins": [self.repo.join("probes/harness-llm-runner-conformance/tests/support/cleared-auth")],
                "env": {"THALAMUS_TEST_TURN_NOTES": folder.path()},
            });
        }
        opencode2["hosts"]["cache_policy"] = json!(["conformance"]);
        if speed_fixture() {
            opencode2["providers"]["provider"]["openai"] = json!({
                "npm":"@ai-sdk/openai","name":"Conformance ChatGPT Responses",
                "options":{"baseURL":format!("http://{}/v1",self.model.address),"apiKey":"unused","transport":"http"},
                "models":opencode2["providers"]["provider"]["conformance"]["models"],
            });
            let plugins = opencode2["hosts"]
                .as_object_mut()
                .unwrap()
                .entry("plugins")
                .or_insert(json!([]));
            plugins.as_array_mut().unwrap().push(json!(self
                .repo
                .join("probes/harness-llm-runner-conformance/tests/support/speed-auth")));
        }
        // The scripted model has no sign-in of its own. These cases need one that asks for an
        // account before each request, as a real sign-in plugin does.
        if routing_fixture::case_needs_routing(&self.current_case.lock().unwrap()) {
            let plugins = opencode2["hosts"]
                .as_object_mut()
                .unwrap()
                .entry("plugins")
                .or_insert(json!([]));
            plugins.as_array_mut().unwrap().push(json!(self
                .repo
                .join("probes/harness-llm-runner-conformance/tests/support/spend-auth")));
        }
        // A run with KIT_LOADER set puts the plugin behind its fixed loader, the way a
        // production build staged with STAGE_LOADERS=1 runs it: the server loads the
        // loader, and the loader loads the plugin folder as the version the module names.
        if std::env::var_os("KIT_LOADER").is_some() {
            opencode2["loader"] = json!(self.repo.join("opencode2-plugin/thalamus/loader"));
        }
        if self.current_case.lock().unwrap().as_str() == "card_withdrawal_routing"
            && std::env::var_os("KIT_TRACE_WITHDRAWAL_AUTH").is_some()
        {
            opencode2["hosts"]["env"]["KIT_WITHDRAWAL_AUTH_WITNESS"] = json!(format!(
                "http://{}/withdrawal-auth-witness",
                self.model.address
            ));
        }
        json!({ "format": 2, "opencode2": opencode2 })
    }
    /// The user settings file the module reads beside the deployment file: the providers
    /// OpenCode may use, whether held hosts survive a restart, and (when the run opts in)
    /// fork tools.
    fn harness_settings(&self) -> Value {
        let mut settings = json!({"carry_containment": self.host_survives_restart()});
        if self.host == Host::OpenCode2 {
            settings["opencode2"] =
                json!({"enabled_providers": ["conformance", ANTHROPIC_PROVIDER]});
            if speed_fixture() {
                settings["opencode2"]["enabled_providers"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!("openai"));
            }
        }
        if self.host == Host::Pi {
            settings["pi"] = json!({"fork_tools":false});
        }
        opt_in_fork_tools(
            &mut settings,
            self.host,
            std::env::var_os("KIT_FORK_TOOLS").as_deref(),
        );
        settings
    }
    async fn launch(&self, root: &Path) -> Result<Instance, HarnessError> {
        self.launch_with_events(root, false).await
    }

    fn list_pi_head(
        &self,
        handle: &Instance,
        session: &str,
        plan: &Map<String, Value>,
        prompt: Option<&str>,
        moved_journal: Option<&Path>,
    ) -> Result<(), HarnessError> {
        let listing = super::pi::list_native_head(
            &handle.root,
            &self.harness,
            &native::bound_name(session),
            &self.model(session),
            plan,
            prompt,
            moved_journal,
        )?;
        handle
            .state
            .listed_pi_fixtures
            .lock()
            .unwrap()
            .push(listing);
        Ok(())
    }

    pub(super) async fn launch_with_events(
        &self,
        root: &Path,
        events: bool,
    ) -> Result<Instance, HarnessError> {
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
        start_fork_clock(root)?;
        std::fs::write(root.join(READER_WATERMARK_FILE), u64::MAX.to_string()).map_err(error)?;
        let harness_config = root.join("harness.json");
        let mut config = self.harness_config();
        if self.host == Host::OpenCode2
            && self.current_case.lock().unwrap().as_str() == "tool_result_cut_program_data_empty"
        {
            native_empty::opencode::configure_capture(self, root, &mut config);
        }
        json_file(&harness_config, &config)?;
        json_file(
            &root.join("config/cortexkit/thalamus-harness.jsonc"),
            &self.harness_settings(),
        )?;
        let owner_env = |id: &str| {
            let mut env = json!({"CONFORMANCE_IDENTITY":root.join(format!("{id}.json")),"CONFORMANCE_WORKDIR":root.join("project")});
            let case = self.current_case.lock().unwrap();
            if id == "conformance-owner" && follows_folder::case_enabled(&case) {
                env["CONFORMANCE_SCOPE_FIXTURE"] = json!(follows_folder::scope_file(root, &case));
            }
            if speed_fixture() {
                env["CONFORMANCE_SERVICE_TIER"] = json!("1");
            }
            env
        };
        // The module reads its user settings from the configuration folder, the one the
        // daemon's own subc.jsonc sits in; the daemon gives a module no environment of its
        // own, so the folder is named here.
        let mut harness_env = json!({"THALAMUS_HARNESS_CONFIG":harness_config,"XDG_CONFIG_HOME":root.join("config"),"THALAMUS_RUNNER_CRASH_DIR":root.join("crash"),"THALAMUS_TEST_FORK_CLOCK_FILE":root.join(FORK_CLOCK_FILE)});
        if speed_fixture() {
            harness_env["THALAMUS_TEST_SERVICE_TIER"] = json!("1");
        }
        harness_env["THALAMUS_TEST_RETENTION_CLOCK_FILE"] = json!(root.join(RETENTION_CLOCK_FILE));
        harness_env["THALAMUS_TEST_READER_WATERMARK_FILE"] =
            json!(root.join(READER_WATERMARK_FILE));
        if std::env::var_os("THALAMUS_TEST_BLOCK_ORDER").as_deref() == Some("1".as_ref()) {
            harness_env["THALAMUS_TEST_BLOCK_ORDER"] = json!("1");
            if std::env::var_os("KIT_BLOCK_ORDER_CAPTURE").is_some() {
                harness_env["THALAMUS_TEST_BLOCK_ORDER_GAP_SESSION"] =
                    json!(native::session_reference(block_order::GAP_SESSION)?);
                harness_env["THALAMUS_TEST_BLOCK_ORDER_MISLABEL_SESSION"] = json!(
                    native::session_reference(block_order::UNREPAIRABLE_SESSION)?
                );
            }
        }
        if self.host == Host::Pi {
            let sessions = self.model.shared.0.lock().unwrap().sessions.len();
            super::pi::stage(
                root,
                &self.repo,
                &self.model.address,
                sessions,
                &self.current_case.lock().unwrap(),
            )?;
            harness_env["HOME"] = json!(root.join("home"));
        }
        harness_env[thalamus_harness_module::runner::test_queue::HOLD_DIRECTORY_ENV] =
            json!(root.join("idle-queue-holds"));
        if self.host == Host::OpenCode2 {
            let (arming, witness, audit) = evidence::arm(root)?;
            harness_env["THALAMUS_TEST_HOLDER_OVERRIDE"] = json!(json!({
                "instance_grant_witness":witness,"host_request_recorder":audit,
                "evidence_arming":arming,
                "hello_wait_ms":300,"reask_ms":200,
            })
            .to_string());
        }
        if self.host_survives_restart() && root.join("handoff").is_dir() {
            harness_env["THALAMUS_RESTART_HANDOFF_DIR"] = json!(root.join("handoff"));
        }
        // Claude Code's gateway sends every model request to the loopback model, signed
        // with the module's fixed test account, in place of Anthropic and the daemon's
        // account store the module reads subscription logins from; only
        // a module built with `test-support` reads this.
        if self.host == Host::ClaudeCode {
            harness_env["THALAMUS_TEST_CLAUDE_CODE_UPSTREAM"] = json!(self.model.address);
            harness_env["THALAMUS_TEST_MCP_ANSWERS"] = json!(root.join(native_empty::ANSWERS_FILE));
        }
        // The daemon starts modules with only the environment its config names, so a
        // run that needs the harness module's finer log levels (say `debug` while a
        // case is investigated) names them in `KIT_MODULE_CK_LOG`, which the module
        // gets as `CK_LOG`, the level filter of its log files (`RUST_LOG`'s grammar).
        if let Ok(filter) = std::env::var("KIT_MODULE_CK_LOG") {
            harness_env["CK_LOG"] = json!(filter);
        }
        let bus = if events {
            harness_env["THALAMUS_TEST_STEP_DURABILITY"] =
                json!(root.join(step_events::DURABILITY_LOG));
            Some(step_events::Bus::start(root).await?)
        } else {
            None
        };
        let mut daemon_config = json!({"version":1,"scope_authority_owners":SCOPE_OWNERS,"storage":{"backend":"sqlite","data_home":root.join("data")},"modules":{
            "conformance-owner":{"program":self.provider,"reserved":true,"args":[],"env":owner_env("conformance-owner")},
            "conformance-stranger":{"program":self.provider,"reserved":true,"args":[],"env":owner_env("conformance-stranger")},
            "conformance-sender":{"program":self.provider,"reserved":true,"args":[],"env":owner_env("conformance-sender")},
            "conformance-sender-b":{"program":self.provider,"reserved":true,"args":[],"env":owner_env("conformance-sender-b")},
            "conformance-tools":{"program":self.provider,"reserved":true,"args":[],"env":{"CONFORMANCE_MODEL_ADDRESS":self.model.address,"CONFORMANCE_WIRE_LOG":root.join("provider-wire.jsonl")}},
            "conformance-compaction":{"program":self.provider,"reserved":true,"args":[],"env":{"CONFORMANCE_MODEL_ADDRESS":self.model.address,"CONFORMANCE_VIEWS":root.join("provider-views"),"CONFORMANCE_IDENTITY":root.join(format!("{COMPACTION_PROVIDER}.json"))}},
            "conformance-stop-outsider":{"program":self.provider,"reserved":true,"args":[],"env":{"CONFORMANCE_MODEL_ADDRESS":self.model.address}},
            "conformance-route-target":{"program":self.provider,"reserved":true,"args":[],"env":{"CONFORMANCE_MODEL_ADDRESS":self.model.address}},
            "claustrum":{"program":self.vault,"reserved":true,"args":[],"env":{
                "FIXTURE_EVIDENCE":root.join("vault-metadata.json"),
                // A later daemon on the same root (after a case-end shutdown, say) must
                // still hold the secrets of any hosts that outlived the earlier one.
                "FIXTURE_VAULT_STATE":root.join("state/vault.json")
            }},
            "thalamus-harness":{"program":self.harness,"reserved":true,"registration_channel":true,"args":[],"carry_containment":self.host_survives_restart(),"env":harness_env}
        }});
        let case = self.current_case.lock().unwrap().clone();
        let catalog = model_catalog_case(&case);
        if catalog {
            daemon_config["modules"][MODEL_CATALOG] = json!({"program":self.provider,
                "reserved":true, "args":[],
                "env":{"CONFORMANCE_IDENTITY":root.join(format!("{MODEL_CATALOG}.json"))}});
            if mid_run_model::effort_case(&case) {
                daemon_config["modules"][MODEL_CATALOG]["env"]["CONFORMANCE_EFFORT_CACHE"] =
                    json!("1");
            }
        }
        if self.host == Host::Pi {
            let plans = super::pi::head_plans(root);
            private_dir(&plans)?;
            daemon_config["modules"]["prefrontal-core"] = json!({
                "program":self.provider, "reserved":true, "args":[],
                "env":{"CONFORMANCE_HEAD_PLANS":plans},
            });
        }
        if speed_fixture() {
            daemon_config["modules"]["conformance-routing"] =
                json!({"program":self.provider,"reserved":true,"args":[],"env":{}});
        }
        let routing = routing_fixture::case_needs_routing(&self.current_case.lock().unwrap());
        if routing {
            daemon_config["modules"]["conformance-routing"] = json!({"program":self.provider,"reserved":true,"args":[],
                "env":{"CONFORMANCE_MODEL_ADDRESS":self.model.address, "CONFORMANCE_IDENTITY":root.join(routing_fixture::READY_FILE)}});
            if mid_run_model::case_enabled(&self.current_case.lock().unwrap()) {
                daemon_config["modules"]["conformance-routing"]["env"]
                    ["CONFORMANCE_MID_RUN_MODEL"] = json!("1");
            }
            if routing_fixture::kit_owns_the_budget(&self.current_case.lock().unwrap()) {
                daemon_config["modules"]["conformance-routing"]["env"]
                    ["CONFORMANCE_CARD_WITHDRAWAL"] = json!("1");
            }
            if routing_fixture::spending_case(&case) {
                daemon_config["modules"]["conformance-routing"]["env"]
                    ["CONFORMANCE_SPENDING_WAITS"] = json!("1");
            }
        }
        json_file(&root.join("config/cortexkit/subc.jsonc"), &daemon_config)?;
        if let Some(bus) = &bus {
            bus.configure(root)?;
        }
        // A restart reuses the root: files the previous daemon and its scope owners
        // published must not be mistaken for the new processes' answers.
        for stale in ["runtime/subc-connection.json"]
            .into_iter()
            .map(String::from)
            .chain(SCOPE_OWNERS.iter().map(|id| format!("{id}.json")))
            .chain([COMPACTION_PROVIDER, MODEL_CATALOG].map(|id| format!("{id}.json")))
            .chain(std::iter::once(routing_fixture::READY_FILE.to_owned()))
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
            listed_pi_fixtures: Mutex::default(),
            daemon: Mutex::new(Some(command.spawn().map_err(error)?)),
            held: Default::default(),
            events: Mutex::new(None),
            data: root.join("data"),
            failures: self.shutdown_failures.clone(),
        });
        self.instances.lock().unwrap().push(Arc::downgrade(&state));
        let instance = Instance {
            root: root.into(),
            state,
        };
        wait_file(&root.join("runtime/subc-connection.json")).await?;
        for id in SCOPE_OWNERS {
            wait_file(&root.join(format!("{id}.json"))).await?;
        }
        if catalog {
            wait_file(&root.join(format!("{MODEL_CATALOG}.json"))).await?;
        }
        if routing {
            wait_file(&root.join(routing_fixture::READY_FILE)).await?;
        }
        if let Some(mut bus) = bus {
            bus.subscribe(root).await?;
            *instance.state.events.lock().unwrap() = Some(Arc::new(bus));
        }
        self.captures.lock().unwrap().launched(root);
        self.host_back(root).await?;
        Ok(instance)
    }

    /// Waits for the OpenCode server that a start brings back for its recorded sessions. Until
    /// then a session's head can't name the model's limits, so a case that compares two heads
    /// around a refusal would see a change that the refusal didn't make.
    async fn host_back(&self, root: &Path) -> Result<(), HarnessError> {
        if self.host != Host::OpenCode2 {
            return Ok(());
        }
        // Only a running server answers this, and it leaves no session behind. The scope is one of
        // its own (`HOST_BACK_SCOPE` in `src/provider.rs`): a case counts on finding the epoch of the
        // cases' scope as it left it.
        let mut stamp = self.owner_stamp();
        if let Some(scope) = &mut stamp.scope {
            scope.scope_ref = "host-back".into();
        }
        let route = self.bound_root(root, "host-back", &stamp).await?;
        for _ in 0..240 {
            let asked = route
                .request("session.upload_status", json!({"upload_id":"none"}))
                .await;
            let recovering = matches!(&asked,
                Ok(cortexkit_role_llm_runner_conformance::Reply::Error(refusal))
                    if refusal.detail.as_ref().is_some_and(|d| d["reason"] == "recovering"));
            if !recovering {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        Err(error(
            "the OpenCode server did not come back after the start",
        ))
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
        // Cases that observe step events need the bus subscriber started before their
        // first send: the step-event cases and the cache step report.
        let (events, catalog, routing, selected_turn) = {
            let case = self.current_case.lock().unwrap();
            (
                case.starts_with("step_events_") || case.as_str() == "cache_policy_step_report",
                model_catalog_case(&case),
                routing_fixture::case_needs_routing(&case),
                self.selected_turn.enabled() && selected_turn::case_enabled(&case),
            )
        };
        let catalog_runs = || {
            let identity = format!("{MODEL_CATALOG}.json");
            instance.root.join(identity).exists()
        };
        let needs_audit = selected_turn && !selected_turn::audit_installed(&instance.root)?;
        if (events && instance.state.events.lock().unwrap().is_none())
            || (catalog && !catalog_runs())
            || (routing && !instance.root.join(routing_fixture::READY_FILE).exists())
            || needs_audit
        {
            let running = instance.state.daemon.lock().unwrap().is_some();
            if selected_turn && running {
                if needs_audit {
                    // Spawn returns after the daemon is ready, not after its runner
                    // has opened the store. Wait for the runner before stopping it.
                    let warm = self.bound_root(&instance.root, session, stamp).await?;
                    self.check_selected_turn_opt_in(&warm).await?;
                }
                selected_turn::stop_writer(self, instance).await?;
            } else {
                instance.state.stop(true);
            }
        }
        if instance.state.daemon.lock().unwrap().is_none() {
            if selected_turn {
                selected_turn::install_audit(&instance.root)?;
            }
            let replacement = self.launch_with_events(&instance.root, events).await?;
            *instance.state.daemon.lock().unwrap() =
                replacement.state.daemon.lock().unwrap().take();
            *instance.state.events.lock().unwrap() =
                replacement.state.events.lock().unwrap().take();
        }
        self.bound_root(&instance.root, session, stamp).await
    }
    async fn bound_root(
        &self,
        root: &Path,
        session: &str,
        stamp: &RouteStamp,
    ) -> Result<route::Route, HarnessError> {
        self.bound_root_with_capabilities(root, session, stamp, &[])
            .await
    }

    async fn bound_root_with_capabilities(
        &self,
        root: &Path,
        session: &str,
        stamp: &RouteStamp,
        capabilities: &[&str],
    ) -> Result<route::Route, HarnessError> {
        let id = stamp
            .principal
            .strip_prefix("reserved:")
            .ok_or_else(|| error("unsupported fixture principal"))?;
        if !SCOPE_OWNERS.contains(&id) {
            return Err(error("unknown fixture principal"));
        }
        // The route opens under the stamp's scope. Its owner is the principal itself,
        // except for a carrier the owner's scope admits (`scoped_session_start_stamps`).
        let owner = match &stamp.scope {
            Some(scope) => scope
                .owner
                .strip_prefix("reserved:")
                .filter(|owner| SCOPE_OWNERS.contains(owner))
                .ok_or_else(|| error("unknown fixture scope owner"))?,
            None => id,
        };
        let consumer: Value =
            serde_json::from_slice(&std::fs::read(root.join(format!("{id}.json"))).map_err(error)?)
                .map_err(error)?;
        // The principal and scope in the bind are produced by the daemon, not injected into the runner.
        let scope_ref = stamp
            .scope
            .as_ref()
            .map_or("conformance", |scope| scope.scope_ref.as_str());
        let scope_epoch = stamp.scope.as_ref().map_or(1, |scope| scope.scope_epoch);
        let mut request = json!({"op":"route.open","target":{"kind":"management_surface","module_id":"thalamus-harness"},"identity":{"project_root":root.join("project"),"harness":self.host.harness(),"session":native::bound_name(session)},"consumer_identity":consumer,"scope":{"owner":{"kind":"reserved","module_id":owner},"ref":scope_ref,"scope_epoch":scope_epoch}});
        if !capabilities.is_empty() {
            request["consumer_capabilities"] = json!(capabilities);
        }
        let mut route =
            route::Route::open(&root.join("runtime/subc-connection.json"), request).await?;
        let case = self.current_case.lock().unwrap();
        if case.as_str() == "card_withdrawal_routing" {
            route.withdrawal_routed_method = Some(self.withdrawal_sign_in());
        }
        if tool_result_cut::enabled() && case.starts_with("tool_result_cut_") {
            let reference = native::session_ref_for_host(session, self.host)?;
            self.cut_reads.lock().unwrap().begin(&case);
            route.observe_cut_reads(tool_result_cut::Capture::new(
                self.cut_reads.clone(),
                self.host,
                root.to_path_buf(),
                reference,
            ));
        }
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
        // sit at these points, in the runner every host shares. StepRecorded and
        // DispatchIntent have none: the host (OpenCode, or Claude Code) runs the model
        // step and the tool dispatch itself, and the runner only sees them afterwards in
        // host history. This adapter does not yet arm the FoldRecorded and
        // CompactionApplied cuts for its compaction fixtures.
        [
            (ADMITTED, "after the transaction holding the new session, its send and run"),
            (SEND_RECORDED, "after the send's transaction, before the host receives the prompt"),
            (TOOL_RESULT_RECORDED, "after the transaction ingesting a finished host row that closes a tool call; the host may already be past it"),
            (TERMINAL, "after the transaction recording the run's terminal state"),
            (cortexkit_role_llm_runner_conformance::CARD_WITHDRAWAL_CUT, "after recording the terminal state and before the budget owner receives the withdrawal"),
            (RETENTION_TOMBSTONED, "after the tombstone and content erasure, before the host copy is deleted"),
            (RELEASE_PENDING, "after the owner receives the durable pending release reply"),
            (USER_COMMAND_FORWARDED, "after the durable command reservation and provider request, before storing the first reply"),
        ]
        .into_iter()
        // On Claude Code the runner records no tool result itself: it rebuilds a run's
        // calls at each read from Claude Code's session file (`runner::tool_calls`), so no
        // transaction closes a call and ToolResultRecorded is never reached there.
        .filter(|(point, _)| self.host == Host::OpenCode2 || *point != TOOL_RESULT_RECORDED)
        .map(|(point, note)| PointDeclaration {
            point: KillPoint::new(point),
            mechanisms: vec![if point == RELEASE_PENDING {
                cortexkit_role_harness::KillMechanism::ProcessSignal
            } else {
                cortexkit_role_harness::KillMechanism::FaultHookThenProcessKill
            }],
            note: format!("SQLite state; the rig sends SIGKILL {note}"),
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
        // Taken before anything can fail: from here on, dropping `held` on any early
        // return or cancellation resumes the daemon and shuts it down.
        let held = self.held_restarts.take(root);
        // Cleared before the held daemon resumes, so its replacement runner can never
        // stop at the point again.
        for name in ["arm", "reached", "reached.pending"] {
            match std::fs::remove_file(root.join("crash").join(name)) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(error(e)),
                _ => {}
            }
        }
        // No daemon held for this root (or the case-end shutdown has already stopped
        // it): start a new one on the root, as for any other restart.
        let Some(held) = held.filter(|held| held.instance.state.daemon.lock().unwrap().is_some())
        else {
            return self.launch(root).await;
        };
        held.instance.state.resume_daemon()?;
        let replacement = held.cut.replacement().await?;
        progress(
            "RUNNER_REPLACED",
            &format!(
                "killed pid={} start={} replacement pid={} start={}",
                held.cut.runner.pid, held.cut.runner.start, replacement.pid, replacement.start
            ),
        );
        self.captures.lock().unwrap().launched(root);
        self.host_back(root).await?;
        Ok(held.instance)
    }
    async fn kill_at(
        &self,
        handle: Instance,
        point: &KillPoint,
        mut trigger: Trigger<'_>,
    ) -> Result<KillReport, HarnessError> {
        let dir = handle.root.join("crash");
        crash::arm(&dir, point.as_str())?;
        let reached = crash::reached(&dir, point.as_str());
        tokio::pin!(reached);
        let after_reply = point.as_str() == cortexkit_role_llm_runner::points::RELEASE_PENDING;
        let pid = if after_reply {
            trigger.await;
            reached.await?
        } else {
            tokio::select! {
                result = &mut reached => result?,
                () = &mut trigger => {
                    if !dir.join("reached").exists() { return Err(error("trigger ended before the named crash point")); }
                    reached.await?
                },
            }
        };
        // Only the runner dies; its daemon and the store stay for the same-root restart
        // ([`held_restart`]). The daemon is stopped first, so it cannot respawn the
        // runner before that restart has cleared the crash hook's files. An error from
        // here on drops `handle`, which resumes the daemon and shuts it down.
        let daemon = handle.state.hold_daemon()?;
        let cut = held_restart::Cut::observe(&handle.root, &pid, &daemon)?;
        crash::signal(&pid, libc::SIGKILL)?;
        cut.wait_killed().await?;
        progress(
            "RUNNER_KILLED",
            &format!("{} pid={} start={}", point.as_str(), pid.pid, pid.start),
        );
        self.held_restarts.hold(held_restart::Held {
            instance: handle,
            cut,
        });
        Ok(KillReport {
            point: point.clone(),
            mechanism: if after_reply {
                cortexkit_role_harness::KillMechanism::ProcessSignal
            } else {
                cortexkit_role_harness::KillMechanism::FaultHookThenProcessKill
            },
        })
    }
}

#[async_trait::async_trait]
impl LlmRunnerSubject for Subject {
    async fn mid_run_model_fixture(
        &self,
        session: &str,
    ) -> Result<Option<cortexkit_role_llm_runner_conformance::MidRunModelFixture>, HarnessError>
    {
        mid_run_model::fixture(self, session)
    }

    async fn stage_mid_run_model(
        &self,
        session: &str,
        model: &cortexkit_role_llm_runner::head_selection::PlanModel,
        stage: cortexkit_role_llm_runner_conformance::MidRunModelStage,
    ) -> Result<bool, HarnessError> {
        mid_run_model::stage(self, session, model, stage).await
    }

    async fn mid_run_model_ingress(
        &self,
        session: &str,
    ) -> Result<Option<Vec<cortexkit_role_llm_runner_conformance::MidRunModelIngress>>, HarnessError>
    {
        mid_run_model::ingress(self, session)
    }

    async fn configure_service_tier(
        &self,
        session: &str,
        case: &str,
    ) -> Result<bool, HarnessError> {
        if !speed_fixture() || self.host == Host::ClaudeCode {
            return Ok(false);
        }
        if case != "service_tier_unsupported_before_model" {
            self.model
                .shared
                .0
                .lock()
                .unwrap()
                .service_tier_sessions
                .insert(session.into());
        }
        Ok(true)
    }
    async fn block_order_observation(
        &self,
        handle: &Instance,
        request: cortexkit_role_llm_runner::live::LiveSubscribeRequest,
    ) -> Result<Option<cortexkit_role_llm_runner_conformance::block_order::Observation>, HarnessError>
    {
        block_order::observe(self, handle, request).await.map(Some)
    }

    fn resets_stored_messages(&self) -> bool {
        // OpenCode 2 stores a reply when it finishes; Pi stores it after its calls
        // have run. Claude Code can attach while a stored reply's calls are still
        // in flight, but a reset withdraws the unstored draft, not that stored reply.
        false
    }

    fn serves_harnesses(&self) -> Option<Vec<String>> {
        let manifest = serde_json::to_value(thalamus_harness_module::wire::manifest(None)).ok()?;
        let harnesses = manifest.pointer("/role_declarations/routing~1v1/runner/harnesses")?;
        serde_json::from_value(harnesses.clone()).ok()
    }

    fn host_survives_restart(&self) -> bool {
        self.host == Host::OpenCode2
            && (matches!(
                self.current_case.lock().unwrap().as_str(),
                "plan_mid_run_apply_restart" | mid_run_model::RESTART
            ) || std::env::var("KIT_RESTART_SURVIVAL").is_ok_and(|value| value == "1"))
    }

    fn host_runs_step_tool_calls_concurrently(&self) -> bool {
        // The probe's Claude Code MCP tools lack a read-only hint, so the first held
        // sibling prevents the next one from reaching the provider.
        self.host != Host::ClaudeCode
    }

    async fn restart_survival_observation(
        &self,
        root: &Path,
        point: cortexkit_role_llm_runner_conformance::RestartPoint,
        mode: cortexkit_role_llm_runner_conformance::RestartMode,
        marker: &str,
    ) -> Result<cortexkit_role_llm_runner_conformance::RestartSurvivalObservation, HarnessError>
    {
        restart::observe(self, root, point, mode, marker).await
    }

    fn plan_mid_run_apply_restart_supported(&self) -> bool {
        matches!(self.host, Host::OpenCode2 | Host::ClaudeCode)
    }

    async fn plan_mid_run_apply_restart_observation(
        &self,
        root: &Path,
        fixture: &cortexkit_role_llm_runner_conformance::PlanNotesFixture,
        script: Script,
    ) -> Result<cortexkit_role_llm_runner_conformance::PlanMidRunApplyObservation, HarnessError>
    {
        restart::observe_plan_apply(self, root, fixture, script).await
    }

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
        let mut plan = command_plan(session, fixture);
        self.claude_code_system_text(&mut plan);
        fields.insert("plan".into(), plan);
        // `root_for` fails for a session not yet routed to an instance; keep that check
        // even though the reference no longer uses the instance's folder.
        self.captures.lock().unwrap().root_for(session)?;
        let reference =
            cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
                runner: self.runner_id(),
                harness: self.host.harness(),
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
        let host_commands = if self.host == Host::Pi {
            // The inventory is captured during the first turn and can be read even
            // after a crash left the host stopped.
            super::pi::runner_commands(&root, session)?
        } else {
            let route = self.bound_root(&root, session, &self.owner_stamp()).await?;
            match route.request("session.head", json!({})).await {
                Ok(cortexkit_role_llm_runner_conformance::Reply::Response(_)) => {}
                other => return Err(error(format!("host observation read failed: {other:?}"))),
            }
            // The frozen names distinguish the runner's registrations from built-ins.
            let frozen = match route.request("session.baseline", json!({})).await {
                Ok(cortexkit_role_llm_runner_conformance::Reply::Response(value)) => {
                    serde_json::from_value::<cortexkit_role_llm_runner::baseline::BaselineReply>(
                        value,
                    )
                    .map_err(|e| error(format!("baseline for the menu observation: {e}")))?
                    .baseline
                    .ok_or_else(|| error("no frozen baseline for the menu observation"))?
                    .user_commands
                }
                other => return Err(error(format!("baseline read failed: {other:?}"))),
            };
            if self.host == Host::OpenCode2 {
                native::runner_commands(&root, session, &frozen, &self.native_read_grants).await?
            } else {
                claude_code::runner_commands(
                    &root,
                    session,
                    &frozen,
                    &self.repo.join("claude-code-plugin/thalamus"),
                )?
            }
        };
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
        let mut declared = advertised_host(self.host);
        if self.selected_turn.enabled() {
            declared.insert(Capability::SelectedTurn);
        }
        if tool_result_cut::enabled() {
            declared.insert(Capability::ToolResultCut);
            declared.insert(Capability::ToolResultHooksFirst);
        }
        if self.host_error_limit().is_some() {
            declared.insert(Capability::ToolResultHostLimit);
        }
        // The provider holds a call with `hold: true` until the case releases it.
        declared.insert(Capability::HoldToolCalls);
        declared.insert(Capability::RenderedModelInput);
        if self.host == Host::OpenCode2 {
            // These cases can observe the raw call at both the default and routed providers.
            declared.insert(Capability::ToolRoutesFixture);
            // The runner declares this by the release of the OpenCode it runs.
            let version = version_of(&opencode2_executable());
            let version = version.trim_start_matches("opencode v");
            if thalamus_harness_opencode::host::sends_persistent_reasoning(version) {
                declared.insert(Capability::PersistentReasoning);
            }
        }
        if self.host == Host::Pi {
            return declared;
        }
        // The run limits (step limit, output-token cap, no tools). The module declares
        // each one in `role.describe` only while it can enforce it, which needs its
        // compaction service's step hook; that service runs in this rig. Each case also
        // checks the live `role.describe` before it sends a limit.
        declared.extend([
            Capability::MaxSteps,
            Capability::MaxOutputTokens,
            Capability::NoTools,
            Capability::RetentionClock,
        ]);
        if self.host_survives_restart() {
            declared.extend(advertised(&[
                cortexkit_role_llm_runner::capabilities::RESTART_SURVIVAL,
            ]));
        }
        declared
    }
    fn test_route_reports_cache_lifetime(&self) -> bool {
        // The OpenCode 2 and Pi loopback routes have no auth plugin that sends
        // billing reports with the provider's cache lifetime.
        !matches!(self.host, Host::OpenCode2 | Host::Pi)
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
    async fn configure_fork_tools(
        &self,
        session: &str,
        routed: bool,
    ) -> Result<Option<String>, HarnessError> {
        if self.host != Host::OpenCode2 || routed {
            // The fork fixture drives only OpenCode's native branch and does not
            // configure a routed tool item on its parent.
            return Ok(None);
        }
        {
            let mut state = self.model.shared.0.lock().unwrap();
            let start = state.fork_tool_calls.len();
            state.fork_tools_sessions.insert(session.into(), start);
        }
        Ok(Some(
            self.model_provider(session, &self.model(session)).into(),
        ))
    }

    fn fork_tools_schema_pin(&self) -> Option<String> {
        use cortexkit_role_llm_runner_conformance::call_identity::DISPATCHED_DEFINITION;
        Some(DISPATCHED_DEFINITION.schema_pin.into())
    }

    async fn fork_tools_calls(
        &self,
        session: &str,
    ) -> Result<Vec<cortexkit_role_llm_runner_conformance::ForkToolCallObservation>, HarnessError>
    {
        use cortexkit_role_llm_runner_conformance::ForkToolCallObservation;
        use cortexkit_role_tool_provider::{CALL_YIELD_V1, HELD_REPLY_V1};

        let state = self.model.shared.0.lock().unwrap();
        let start = *state
            .fork_tools_sessions
            .get(session)
            .ok_or_else(|| error("fork catalog fixture was not configured"))?;
        let head = native::bound_name(session);
        // Cases run serially. Keep every call since setup, even if it reached the
        // wrong route or lost its fork marker.
        Ok(state.fork_tool_calls[start..]
            .iter()
            .map(|received| {
                let bind = &received["bind"];
                let head_session_route = received["provider"] == "conformance-tools"
                    && bind["identity"]["session"] == head
                    && bind["identity"]["harness"] == self.host.harness();
                let held_or_yield = bind["consumer_capabilities"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|value| matches!(value.as_str(), Some(HELD_REPLY_V1 | CALL_YIELD_V1)));
                ForkToolCallObservation::new(
                    received["native_call"].clone(),
                    head_session_route,
                    held_or_yield,
                )
            })
            .collect())
    }

    async fn fork_tools_results(
        &self,
        session: &str,
        fork: &str,
    ) -> Result<Vec<String>, HarnessError> {
        let root = self.captures.lock().unwrap().root_for(session)?;
        native::fork_tool_results(&root, session, fork, &self.native_read_grants).await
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
    /// The run opted into the cleared-ride cases: the module declares
    /// `turn_system_cleared`, and the cleared-note auth stand-in confirms the routes the
    /// kit asks for.
    fn turn_system_cleared_supported(&self) -> bool {
        self.host == Host::OpenCode2 && cleared_rides_opted_in()
    }
    /// With no session, every scripted model the next fixture is given gets a route that
    /// clears a turn note at the next user message (`confirmed`) or one that doesn't. With
    /// a session, the session moves to another scripted model with that route through
    /// the runner's plan path: a `session.refresh` applied at once, whose plan names the
    /// new model, so its next request goes to that model with its prompt rebuilt.
    async fn configure_turn_system_cleared_route(
        &self,
        session: Option<&str>,
        confirmed: bool,
    ) -> Result<(), HarnessError> {
        use cortexkit_role_llm_runner_conformance::{Reply, RunnerRoute as _};
        if !cleared_rides_opted_in() {
            return Err(error("the run did not opt into the cleared-ride cases"));
        }
        let Some(session) = session else {
            self.model.shared.0.lock().unwrap().cleared.pending = Some(confirmed);
            return Ok(());
        };
        let root = self.captures.lock().unwrap().root_for(session)?;
        let route = self.bound_root(&root, session, &self.owner_stamp()).await?;
        let baseline = match route.request("session.baseline", json!({})).await {
            Ok(Reply::Response(value)) => value,
            other => {
                return Err(error(format!(
                    "baseline before the route switch: {other:?}"
                )))
            }
        };
        let generation = baseline["baseline"]["accepted_generation"]
            .as_u64()
            .ok_or_else(|| error(format!("no accepted_generation: {baseline}")))?;
        let (model, plan) = {
            let mut state = self.model.shared.0.lock().unwrap();
            let old = model::model_id(&mut state, session);
            if old.starts_with("claude-") {
                return Err(error("a route switch needs a scripted model with a twin"));
            }
            // The session's model's text-only twin, which every provider lists beside it,
            // or back: the scripted model answers it from the same script.
            let model = match old.strip_suffix("-text") {
                Some(base) => base.to_owned(),
                None => format!("{}-text", old.trim_end_matches("-media")),
            };
            let script = state
                .scripts
                .get(&old)
                .cloned()
                .ok_or_else(|| error("model script not installed"))?;
            state.scripts.insert(model.clone(), script);
            if let Some(answered) = state.answered.get(&old).copied() {
                state.answered.insert(model.clone(), answered);
            }
            state.sessions.insert(session.into(), model.clone());
            state.cleared.set(&model, confirmed);
            let plan = state
                .plans
                .get(session)
                .cloned()
                .ok_or_else(|| error("the session's first plan was not recorded"))?;
            (model, plan)
        };
        let provider = if self
            .model
            .shared
            .0
            .lock()
            .unwrap()
            .uses_anthropic_protocol(&model)
        {
            ANTHROPIC_PROVIDER
        } else {
            "conformance"
        };
        let mut plan = plan;
        plan["model"] = json!({"provider": provider, "model": model});
        let reply = route
            .request(
                "session.refresh",
                json!({"plan": plan, "policy": "immediately", "generation": generation + 1}),
            )
            .await
            .map_err(|failure| error(failure.message))?;
        match reply {
            Reply::Response(value) if value["accepted_generation"] == generation + 1 => Ok(()),
            other => Err(error(format!("the route switch's refresh: {other:?}"))),
        }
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
        if self.host == Host::ClaudeCode {
            // The module's Claude Code host takes images and PDFs on every Anthropic model;
            // a model id can't make one take text only.
            let model = self.model(session);
            return accepts.then(|| {
                json!({"model": {"provider": CLAUDE_CODE_PROVIDER, "model": model}})
                    .as_object()
                    .unwrap()
                    .clone()
            });
        }
        let mut state = self.model.shared.0.lock().unwrap();
        let old = model::model_id(&mut state, session);
        let base = old.trim_end_matches("-media").trim_end_matches("-text");
        let id = format!("{base}-{}", if accepts { "media" } else { "text" });
        let script = state.scripts.get(&old)?.clone();
        state.scripts.insert(id.clone(), script);
        state.sessions.insert(session.into(), id.clone());
        Some(
            json!({"model":{"provider":self.text_provider(),"model":id}})
                .as_object()
                .unwrap()
                .clone(),
        )
    }
    fn attachment_model_mime_fixture(&self, _session: &str) -> Option<AttachmentMimeFixture> {
        // Pi's image model accepts every MIME that Pi lets the case upload, including GIF.
        // Other types are refused at upload_begin, not when sending a committed attachment.
        // OpenCode 2 and Claude Code can stage the default GIF and refuse it at send.
        (self.host != Host::Pi).then(AttachmentMimeFixture::default)
    }
    fn has_text_only_attachment_model(&self) -> bool {
        // Every Claude Code model takes images; OpenCode 2 and Pi have scripted text-only twins.
        self.host != Host::ClaudeCode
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
    /// The carrier is a module the owner's scope admits to the harness without owning
    /// the scope: the daemon stamps its route with the carrier as principal and the
    /// owner's plain scope (no flow or run), the same scope as the owner's own route.
    fn scoped_session_start_stamps(&self) -> Option<(RouteStamp, RouteStamp)> {
        let owner = self.owner_stamp();
        let carrier = RouteStamp {
            principal: format!("reserved:{SCOPE_CARRIER}"),
            scope: owner.scope.clone(),
        };
        Some((carrier, owner))
    }
    /// The non-owner urgent-steer test opens a separate daemon route as this module.
    /// The owner's route still sends the opening plan that grants this module `yields`.
    fn plan_sender(&self) -> Option<cortexkit_role_llm_runner_conformance::PlanSenderIdentity> {
        Some(
            cortexkit_role_llm_runner_conformance::PlanSenderIdentity::new(
                stamp(SCOPE_CARRIER),
                SCOPE_CARRIER,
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
        if call_yield_case(session) {
            with_provider_sender(fields.get_mut("plan")?);
        }
        if first {
            self.model
                .shared
                .0
                .lock()
                .unwrap()
                .plans
                .insert(session.into(), fields.get("plan")?.clone());
        }
        Some(if first { fields } else { Map::new() })
    }
    async fn session_route(
        &self,
        handle: &Instance,
        session: &str,
        stamp: &RouteStamp,
    ) -> Result<route::Route, HarnessError> {
        let mut route = self.bound(handle, session, stamp).await?;
        if follows_folder::renews_route(&self.current_case.lock().unwrap()) {
            self.folders
                .lock()
                .unwrap()
                .routes
                .insert(session.to_owned(), route.rebind_handle());
        }
        if self.selected_turn.enabled() && selected_turn::session_enabled(session) {
            self.selected_turn.attach(session, stamp, &mut route);
        }
        if mid_run_model::session_enabled(session) {
            route.model_run_observer = Some((self.model.shared.clone(), session.to_owned()));
        }
        if self.pi_tag_photo(session) {
            super::pi::keep_photo_models(&handle.root, &self.model(session))?;
        }
        Ok(route)
    }

    async fn selected_turn_fixture(
        &self,
        session: &str,
        old_send_id: &str,
        old_send: cortexkit_role_llm_runner_conformance::SelectedTurnOldSend,
    ) -> Result<Option<cortexkit_role_llm_runner_conformance::SelectedTurnFixture>, HarnessError>
    {
        selected_turn::fixture(self, session, old_send_id, old_send).await
    }

    async fn stage_selected_turn(
        &self,
        session: &str,
        stage: cortexkit_role_llm_runner_conformance::SelectedTurnStage,
    ) -> Result<(), HarnessError> {
        selected_turn::stage(self, session, stage).await
    }

    async fn selected_turn_wrote_send(
        &self,
        session: &str,
        send_id: &str,
    ) -> Result<bool, HarnessError> {
        selected_turn::wrote_send(self, session, send_id)
    }
    /// A head's plan is the plan a first send carries. The alternate plan asks the tool
    /// provider for its tools with other params, which makes it a different plan from
    /// the default one.
    /// The plan-note cases' refresh: `conformance_echo`, which every session's first plan
    /// offers, is gone (the provider serves `conformance_kept` in its place), and the plan
    /// gains a system text the tools provider answers verbatim from the item's params.
    fn plan_notes_fixture(
        &self,
    ) -> Option<cortexkit_role_llm_runner_conformance::PlanNotesFixture> {
        let initial_surface_plan = self.plan();
        let mut plan = initial_surface_plan.clone();
        plan["tool_items"][0]["params"]["tool_names"] = json!([PLAN_NOTES_KEPT_TOOL]);
        plan["composition"]["providers"][0]["tools"] =
            json!([{"name": PLAN_NOTES_KEPT_TOOL, "capabilities": []}]);
        plan["composition_digest"] = json!(
            cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"]).ok()?
        );
        plan["system_text_items"] = json!([{"provider": self.tool_provider_module(),
            "preset": "conformance", "params": {"plan_notes_text": PLAN_NOTES_SYSTEM_TEXT}}]);
        Some(
            cortexkit_role_llm_runner_conformance::PlanNotesFixture::new(
                plan.as_object()?.clone(),
                PLAN_NOTES_NOTE,
                PLAN_NOTES_SYSTEM_TEXT,
                "conformance_echo",
            )
            .with_restoration(
                initial_surface_plan.as_object()?.clone(),
                "Restore the original system instructions; the temporary instructions no longer apply.",
            ),
        )
    }
    fn host_plan(&self, _session: &str, alternate: bool) -> Option<Map<String, Value>> {
        let mut plan = self.plan();
        if self.host == Host::Pi && super::pi::native_adopt_case(&self.current_case.lock().unwrap())
        {
            // Until the kit adopts the head, its caller is a reader, not its owner.
            plan["readers"] = json!(["conformance-owner"]);
        }
        if alternate {
            plan["tool_items"][0]["params"] = json!({"plan_variant": "alternate"});
        }
        plan.as_object().cloned()
    }
    /// The scripted model a head starts on, as `start_host_session` names it.
    fn host_start_model(
        &self,
        session: &str,
    ) -> Option<cortexkit_role_llm_runner::host_start::HostStartModel> {
        if self.host == Host::Pi {
            return None;
        }
        Some(cortexkit_role_llm_runner::host_start::HostStartModel::new(
            self.text_provider(),
            self.model(session),
        ))
    }
    fn supports_adopt_host_sessions(&self) -> bool {
        // OpenCode 2 can start a person's turn natively, and Pi can attach a listed
        // native journal. The headless Claude Code fixture only starts turns via runner sends.
        self.host != Host::ClaudeCode
    }
    /// Starts the session with `plan` and sends the person's optional turn through
    /// the native host, not through `session.send`.
    async fn start_host_session(
        &self,
        handle: &Instance,
        session: &str,
        plan: &Map<String, Value>,
        prompt: Option<&str>,
    ) -> Result<(), HarnessError> {
        use cortexkit_role_llm_runner_conformance::RunnerRoute as _;
        if self.host == Host::Pi {
            if !super::pi::native_adopt_case(&self.current_case.lock().unwrap()) {
                return Err(error(
                    "the listed Pi fixture is available only for adoption",
                ));
            }
            self.list_pi_head(handle, session, plan, prompt, None)?;
            let route = self.bound(handle, session, &self.owner_stamp()).await?;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
            loop {
                if let Ok(record) = native::session(&handle.root, session) {
                    if record["awaiting_adopt"] != true || record["admission_send_id"] != "" {
                        return Err(error("the Pi fixture did not attach as an unadopted head"));
                    }
                    if prompt.is_none()
                        || session_head(&route).await?["last_run_state"]["run_id"].is_string()
                    {
                        return Ok(());
                    }
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(error(
                        "the listed Pi head did not attach and start its native turn",
                    ));
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        let native = native::bound_name(session);
        let model = self.model(session);
        let route = self.bound(handle, session, &self.owner_stamp()).await?;
        let started = route
            .request(
                "harness.host_start",
                json!({"send_id": format!("host-start-{native}"), "plan": plan,
                    "model": {"provider": self.text_provider(), "model": model}}),
            )
            .await
            .map_err(|failure| error(failure.message))?;
        if let cortexkit_role_llm_runner_conformance::Reply::Error(body) = started {
            return Err(error(format!("harness.host_start refused: {body:?}")));
        }
        if let (Some(_), Host::ClaudeCode) = (prompt, self.host) {
            // The module runs Claude Code headless, one process per session, started by the
            // runner's own sends: there is no app a person could type a turn into.
            return Err(error(
                "a headless Claude Code session takes no turn a person types outside the runner",
            ));
        }
        if let Some(prompt) = prompt {
            native::person_turn(&handle.root, session, prompt, &self.native_read_grants).await?;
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
    fn tool_routes_plan_fields(
        &self,
        session: &str,
        routes: &Value,
        clash: bool,
    ) -> Option<Map<String, Value>> {
        let mut fields = self.send_fields(session, true);
        let item = &mut fields.get_mut("plan")?["tool_items"][0];
        item["routes"] = routes.clone();
        item["params"]["route_fixture"] = json!(if clash { "clash" } else { "marked" });
        let mut state = self.model.shared.0.lock().unwrap();
        let start = state.tool_route_calls.len();
        state.tool_route_starts.insert(session.into(), start);
        Some(fields)
    }

    fn tool_routes_schema_pin(&self) -> Option<String> {
        let schema = json!({"type":"object","properties":{"marker":{"type":"string"}},"required":["marker"]});
        let digest = cortexkit_role_tool_provider::catalog::schema_digest(&schema).ok()?;
        cortexkit_role_tool_provider::call::SchemaPin::new("conformance_echo", digest, 1)
            .encode()
            .ok()
    }

    async fn tool_routes_offered_schema(&self, session: &str) -> Result<Value, HarnessError> {
        let model = self.model(session);
        let state = self.model.shared.0.lock().unwrap();
        state
            .raw
            .iter()
            .filter(|request| request.model == model)
            .filter_map(|request| serde_json::from_slice::<Value>(&request.body).ok())
            .find_map(|body| {
                body["tools"].as_array()?.iter().find_map(|tool| {
                    if tool["name"]
                        .as_str()
                        .is_some_and(|name| name.ends_with("conformance_echo"))
                    {
                        return tool.get("input_schema").cloned();
                    }
                    (tool["function"]["name"] == "conformance_echo")
                        .then(|| tool["function"]["parameters"].clone())
                })
            })
            .ok_or_else(|| error("no model request offered conformance_echo"))
    }

    async fn tool_routes_calls(&self, session: &str) -> Result<Vec<(String, Value)>, HarnessError> {
        let state = self.model.shared.0.lock().unwrap();
        let start = state
            .tool_route_starts
            .get(session)
            .ok_or_else(|| error("tool routes case not configured"))?;
        Ok(state.tool_route_calls[*start..].to_vec())
    }

    async fn tool_routes_durable_state(
        &self,
        handle: &Instance,
        session: &str,
    ) -> Result<Vec<u8>, HarnessError> {
        native::session_rows(&handle.root, session)
    }

    fn send_fields(&self, session: &str, first: bool) -> Map<String, Value> {
        if first {
            let mut plan = self.plan();
            let bound = native::bound_name(session);
            if self
                .model
                .shared
                .0
                .lock()
                .unwrap()
                .tool_outcomes
                .iter()
                .any(|((name, _), reply)| {
                    name == &bound && matches!(reply, ScriptedToolOutcome::LegacyErrorResult { .. })
                })
                || model::legacy_envelope_case(session)
            {
                // The catalog freezes the reply format when the first send installs the plan.
                plan["tool_items"][0]["params"][LEGACY_ERROR_RESULT] = json!(true);
            }
            if self
                .model
                .shared
                .0
                .lock()
                .unwrap()
                .fork_tools_sessions
                .contains_key(session)
            {
                let tools = [
                    cortexkit_role_llm_runner_conformance::SCRIPTED_TOOL,
                    "conformance_fork_unlisted",
                    "conformance_fork_unmarked",
                ];
                plan["tool_items"][0]["params"] =
                    json!({"tool_names": tools, "fork_read_only": true});
                plan["composition"]["providers"][0]["tools"] = tools
                    .iter()
                    .map(|name| json!({"name":name,"capabilities":[]}))
                    .collect();
                plan["composition_digest"] = json!(
                    cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"])
                        .unwrap()
                );
            }
            // An OpenCode session whose script reports usage, or writes two text parts
            // in one turn, runs on the Anthropic-protocol provider; see
            // `model::uses_anthropic_protocol`. So does a tag-read session: Anthropic
            // Messages sends each of a user message's texts as a block of its own, so the
            // number of a person's attached text file starts a block, where the requests'
            // numbers are read ([`shown`]); the OpenAI-compatible route joins them into
            // one string.
            if self.pi_tag_photo(session) {
                self.attachment_model_fields(session, true)
                    .expect("the Pi tag-read session has a media model twin");
            }
            let model = self.model(session);
            let provider = self.model_provider(session, &model);
            let model = if self
                .model
                .shared
                .0
                .lock()
                .unwrap()
                .routing
                .refusal_sessions
                .contains(session)
            {
                "missing-conformance-model".to_owned()
            } else {
                model
            };
            let mut fields = json!({"model":{"provider":provider,"model":model},"plan":plan});
            if self
                .model
                .shared
                .0
                .lock()
                .unwrap()
                .routing
                .spending
                .get(&model)
                .is_some_and(routing_fixture::Spending::before_receipt)
            {
                // A router decision lets the runner check paid admission before handing the prompt over.
                fields["route_decision_id"] = json!(format!("conformance-spending-{model}"));
            }
            if mid_run_model::session_enabled(session) {
                fields.as_object_mut().unwrap().remove("model");
            }
            if session.contains("stop_all_") {
                let plan = &mut fields["plan"];
                plan["tool_items"].as_array_mut().unwrap().push(
                    json!({"provider":"conformance-compaction","preset":"conformance","params":{}}),
                );
                plan["composition"]["providers"]
                    .as_array_mut()
                    .unwrap()
                    .insert(0, json!({"provider":"conformance-compaction","tools":[]}));
                plan["composition_digest"] = json!(
                    cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"])
                        .unwrap()
                );
            }
            if call_yield_case(session) {
                yielding_plan(&mut fields["plan"]);
            }
            // A tag-read session shows its part numbers to the model, which needs a
            // compaction provider, and names the person's app among its senders.
            if tag_read_case(session) {
                fields["plan"]["compaction_item"] =
                    json!({"provider": COMPACTION_PROVIDER, "preset": COMPACTION_PRESET});
                fields["plan"]["senders"] =
                    json!([{"module": PERSON_SENDER, "idle_start": true, "person": true}]);
            }
            self.step_hooks.add_to(session, &mut fields["plan"]);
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
            self.model
                .shared
                .0
                .lock()
                .unwrap()
                .plans
                .insert(session.into(), fields["plan"].clone());
            fields.as_object().unwrap().clone()
        } else {
            Map::new()
        }
    }
    fn output_refs_fields(&self, session: &str) -> Result<Map<String, Value>, HarnessError> {
        let mut fields = self.send_fields(session, true);
        if let Some(provider) = output_refs_provider(self.host, session) {
            fields["model"]["provider"] = json!(provider);
        }
        fields["plan"]["tool_items"][0]["output_refs"] = json!(true);
        fields["plan"]["tool_items"][0]["params"]["output_refs"] = json!(true);
        // Part numbers are shown only to a session with a compaction provider, and the
        // numbered reference cases resolve against them.
        fields["plan"]["compaction_item"] =
            json!({"provider": COMPACTION_PROVIDER, "preset": COMPACTION_PRESET});
        if self.host == Host::ClaudeCode && output_ref_fixtures::held_case(session) {
            output_ref_fixtures::handing_back_plan(&mut fields["plan"]);
        }
        Ok(fields)
    }
    /// The compaction plan-change cases' opening plan: the first send's plan, which offers
    /// the scripted tool, with the stand-in compaction provider as its item. The stand-in
    /// answers Setup `ready`, acknowledges notices and brings no view
    /// (`src/provider.rs`, `compaction_answer`), so a session that gains this item keeps
    /// its history as it is.
    fn compaction_change_plan(&self, session: &str) -> Option<Map<String, Value>> {
        compaction_plan(
            self.send_fields(session, true).remove("plan")?,
            COMPACTION_PRESET,
        )
    }
    /// The switch case's replacement plan: the opening plan with another item of the same
    /// stand-in ([`COMPACTION_SWITCH_PRESET`]). The runner refuses it, as it refuses any
    /// change to a session's compaction item's provider, preset or params.
    fn compaction_switch_plan(&self, session: &str) -> Option<Map<String, Value>> {
        compaction_plan(
            self.send_fields(session, true).remove("plan")?,
            COMPACTION_SWITCH_PRESET,
        )
    }
    async fn install_output_ref_held(
        &self,
        handle: &Instance,
        session: &str,
        placeholder: &str,
    ) -> Result<String, HarnessError> {
        if self.host == Host::ClaudeCode {
            return output_ref_fixtures::hand_back(self, handle, session, placeholder).await;
        }
        // A held call stays running until its late result arrives. Only a call its provider
        // hands back shows the model a placeholder, and this fixture isn't built here.
        Err(error(
            "the adapter hands a call back for a reference on Claude Code only",
        ))
    }
    async fn complete_output_ref_held(
        &self,
        handle: &Instance,
        session: &str,
        answer: &str,
    ) -> Result<(), HarnessError> {
        output_ref_fixtures::finish_handed_back(self, handle, session, answer).await
    }
    async fn compact_in_host(&self, handle: &Instance, session: &str) -> Result<(), HarnessError> {
        if self.host != Host::ClaudeCode {
            return Err(error("the adapter compacts sessions on Claude Code only"));
        }
        output_ref_fixtures::compact(self, handle, session).await
    }
    async fn renumber_output_refs(
        &self,
        handle: &Instance,
        session: &str,
    ) -> Result<(), HarnessError> {
        if self.host == Host::ClaudeCode {
            // A part keeps the number it was given: an undo would reuse the removed ones, and
            // a headless Claude Code has none.
            return Err(error(
                "a headless Claude Code session has no undo, so its part numbers never change",
            ));
        }
        let route = self
            .bound_root(&handle.root, session, &self.owner_stamp())
            .await?;
        let before = fixture_call(&route, "session.head", json!({})).await?;
        native::renumber_output_refs(&handle.root, session).await?;
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let after = fixture_call(&route, "session.head", json!({})).await?;
                if after["history_version"] != before["history_version"] {
                    return Ok::<_, HarnessError>(());
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| error("native removal did not change the history version"))?
    }
    async fn revert_session(
        &self,
        handle: &Instance,
        session: &str,
        mid: &str,
    ) -> Result<(), HarnessError> {
        if self.host == Host::ClaudeCode {
            return Err(error(
                "a headless Claude Code session has no undo the adapter could make",
            ));
        }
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
        let result: Result<(), HarnessError> =
            native::revert(&handle.root, session, mid, &self.native_read_grants).await;
        if result.is_ok() {
            if let Some(route) = &route {
                native::observe_revert(route, observation).await;
            }
        }
        result
    }
    /// The carrying result of a notice, read from the host's own store rather than from
    /// any runner reply.
    async fn notices_stored_output(
        &self,
        handle: &Instance,
        session: &str,
        arguments: &Value,
    ) -> Result<(String, u32, String, String), HarnessError> {
        match self.host {
            Host::OpenCode2 => {
                native::notices_stored_output(
                    &handle.root,
                    session,
                    arguments,
                    &self.native_read_grants,
                )
                .await
            }
            Host::ClaudeCode => {
                claude_code::notices_stored_output(&handle.root, session, arguments)
            }
            Host::Pi => super::pi::notices_stored_output(&handle.root, session, arguments),
        }
    }
    /// The seeded call is one the session's history holds from before it moved here: the
    /// model makes it in one more turn, and the session's record then marks the call as
    /// one the previous runner ran: `call_key` is the key that runner gave it, and
    /// `call_carrier` names that runner, as `move-sessions` marks the calls of a session
    /// it copies in. The turn runs the call through the runner like any other, which the
    /// kit can't tell from a call another runner ran: what it checks is how the call is
    /// served after the mark.
    async fn seed_imported_tool_call(
        &self,
        handle: &Instance,
        session: &str,
        call: &cortexkit_role_llm_runner_conformance::ScriptedToolCall,
        call_carrier: &str,
        call_key: &str,
    ) -> Result<bool, HarnessError> {
        let route = self.bound(handle, session, &self.owner_stamp()).await?;
        let last_run = |head: &Value| head["last_run_state"]["run_id"].as_str().map(str::to_owned);
        let before = last_run(&session_head(&route).await?);
        model::append(
            &self.model.shared,
            session,
            vec![
                ScriptedTurn::new(vec![ScriptedPart::ToolCall(call.clone())]),
                ScriptedTurn::new(vec![ScriptedPart::Text(format!(
                    "imported {}",
                    call.tool_call_id
                ))]),
            ],
        );
        let sent = route
            .request(
                "session.send",
                json!({"send_id": format!("seed-imported-{}", call.tool_call_id),
                    "prompt": format!("seed imported call {}", call.tool_call_id)}),
            )
            .await
            .map_err(|failure| error(failure.message))?;
        if let cortexkit_role_llm_runner_conformance::Reply::Error(body) = sent {
            return Err(error(format!("session.send refused: {body:?}")));
        }
        // The turn's run ends once the call and the closing text are stored.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        loop {
            let head = session_head(&route).await?;
            if last_run(&head).is_some_and(|run| Some(&run) != before.as_ref())
                && head["last_run_state"]["state"] != "active"
                && head["last_run_state"]["state"] != "paused"
            {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                return Err(error("the seeding turn never finished"));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let own = if self.host == Host::Pi {
            let Some(own) = super::pi::imported_source_key(
                &handle.root,
                session,
                &call.tool_call_id,
                &call.arguments,
            )?
            else {
                return Ok(false);
            };
            own
        } else {
            self.notices_stored_output(handle, session, &call.arguments)
                .await?
                .2
        };
        native::import_call(&handle.root, session, &own, call_carrier, call_key)?;
        Ok(true)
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
    /// Has the tools provider declare exactly `provides` in the daemon catalog, through a
    /// `catalog.update` the provider sends, and waits until the daemon has installed it.
    /// The first send's plan then carries `item` unchanged as the tools provider's
    /// system-text item, and names the session in the tool item's params so the
    /// provider reports this session's catalog requests.
    async fn prepare_system_text_default(
        &self,
        session: &str,
        provides: &[String],
        item: &Value,
    ) -> Result<Map<String, Value>, HarnessError> {
        self.model
            .shared
            .0
            .lock()
            .unwrap()
            .system_text_default
            .insert(session.into(), Default::default());
        self.declare_tools_capabilities(provides).await?;
        let mut fields = self.send_fields(session, true);
        let plan = fields
            .get_mut("plan")
            .ok_or_else(|| error("the first send has no plan"))?;
        plan["tool_items"][0]["params"]["system_text_default_fixture"] = json!(session);
        let mut text = item
            .as_object()
            .cloned()
            .ok_or_else(|| error("the system-text item is not an object"))?;
        text.insert("provider".into(), json!(self.tool_provider_module()));
        plan["system_text_items"] = json!([text]);
        Ok(fields)
    }
    /// The catalog requests the tools provider received for the session and each
    /// `system_text` item in them, as the provider reported them, and every row the
    /// module's store holds for the session.
    async fn system_text_default_observation(
        &self,
        handle: &Instance,
        session: &str,
    ) -> Result<cortexkit_role_llm_runner_conformance::SystemTextDefaultObservation, HarnessError>
    {
        let mut observation =
            cortexkit_role_llm_runner_conformance::SystemTextDefaultObservation::default();
        {
            let state = self.model.shared.0.lock().unwrap();
            let fixture = state
                .system_text_default
                .get(session)
                .ok_or_else(|| error("the system-text default fixture is not installed"))?;
            observation.provider_calls = fixture.calls;
            observation.provider_items = fixture.items.clone();
        }
        observation.durable_state = native::session_rows(&handle.root, session)?;
        Ok(observation)
    }
    /// OpenCode 2 keeps a tool's images as blocks of the tool item's `state.content`, and
    /// Claude Code as blocks of its `tool_result`, so the image is nested in its tool result
    /// whether or not the case asks for nesting. It reaches the host the real way: the
    /// provider answers an MCP image block, which the Thalamus plugin (OpenCode) or the
    /// module's MCP server (Claude Code) hands on.
    fn media_tool_result(&self, bytes: &[u8], _nested: bool, _scenario: &str) -> Option<Value> {
        Some(image_result(bytes))
    }
    /// Separate text payloads ride as an MCP `structuredContent` on OpenCode 2; the
    /// runner describes each string a tool result stores separately. Claude Code keeps an
    /// MCP result's content blocks as the blocks of its `tool_result`, so there each text
    /// is a text block of its own.
    fn multipart_tool_result(&self, texts: &[String]) -> Option<Value> {
        match self.host {
            Host::OpenCode2 => Some(structured_result(texts)),
            Host::ClaudeCode => Some(text_blocks_result(texts)),
            Host::Pi => None,
        }
    }
    fn read_parts(&self, message: &Value) -> Vec<(String, Value)> {
        read_parts(self.host, message)
    }
    /// Where a tool's output sits inside tool-result part `part_key`, so the tool-media
    /// cases compare only the output: an OpenCode 2 tool part's `state.content`, or a
    /// Claude Code `tool_result` block's `content`. Pi puts the output parts in a
    /// separate `toolResult` row. Use each part's own slot so adjacent output
    /// blocks have distinct pointers and the kit still checks the rest of the row.
    fn media_refs_tool_output_pointer(&self, message: &Value, part_key: &str) -> Option<String> {
        let index: usize = part_key.parse().ok()?;
        if self.host == Host::Pi {
            return pi_tool_output_pointer(message, index);
        }
        let part = &message["content"][index];
        match self.host {
            Host::OpenCode2 if message["type"] == "assistant" && part["type"] == "tool" => part
                ["state"]
                .get("content")
                .map(|_| format!("/content/{index}/state/content")),
            Host::ClaudeCode if part["type"] == "tool_result" => part
                .get("content")
                .map(|_| format!("/content/{index}/content")),
            _ => None,
        }
    }
    /// A person's message for the tag-read cases, sent the way a person's app sends one:
    /// through the plan's `person: true` sender, with the app's own id for the message as
    /// `client_message_id`. On OpenCode 2 the fixture uploads a text file after the
    /// prompt, so the model sees the file's own number on part 1. Pi stores the person's
    /// photo, but images are never numbered there, so the kit has no tag to read on it.
    /// The fixture inserts an answer for this send so it does not consume any of the
    /// case's scripted turns.
    async fn seed_tag_read_person(
        &self,
        handle: &Instance,
        session: &str,
        marker: &str,
    ) -> Result<Option<(String, u32)>, HarnessError> {
        use base64::Engine as _;
        use cortexkit_role_llm_runner_conformance::Reply;
        use sha2::Digest as _;
        if !tag_read_case(session) {
            return Ok(None);
        }
        let claude_code = self.host == Host::ClaudeCode;
        // A Claude Code person send has one text part at position 0. Its image and
        // PDF uploads don't show their own numbers to the model. The case that cites
        // a tag assigned after a call can use the prompt; the other cases require a
        // numbered part after it.
        if claude_code && !session.starts_with("cf-tag_read_unknown_tag-") {
            return Ok(None);
        }
        let person = self.bound(handle, session, &stamp(PERSON_SENDER)).await?;
        let owner = self.bound(handle, session, &self.owner_stamp()).await?;
        async fn ask(
            route: &route::Route,
            method: &str,
            params: Value,
        ) -> Result<Value, HarnessError> {
            match route
                .request(method, params)
                .await
                .map_err(|failure| error(failure.message))?
            {
                Reply::Response(body) => Ok(body),
                Reply::Error(body) => Err(error(format!("{method} refused: {body:?}"))),
            }
        }
        let send_id = format!("person-{marker}");
        let prompt = format!("person words {marker}");
        let mut send = json!({"send_id": send_id, "prompt": prompt,
            "client_message_id": marker, "delivery": ["idle_start"]});
        if !claude_code {
            // Pi takes the person's upload as a photo; OpenCode 2 takes a text file.
            let note = format!("attached note {marker}");
            let photo;
            let (mime, bytes) = if self.host == Host::Pi {
                photo = base64::engine::general_purpose::STANDARD.decode(
                    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+ip1sAAAAASUVORK5CYII=",
                ).map_err(error)?;
                ("image/png", photo.as_slice())
            } else {
                ("text/plain", note.as_bytes())
            };
            let sha256: String = sha2::Sha256::digest(bytes)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            let begun = ask(
                &person,
                "session.upload_begin",
                json!({"mime": mime, "bytes": bytes.len(), "sha256": sha256}),
            )
            .await?;
            let upload = begun["upload_id"]
                .as_str()
                .ok_or_else(|| error(format!("session.upload_begin named no upload: {begun}")))?;
            ask(
                &person,
                "session.upload_append",
                json!({"upload_id": upload, "offset": 0,
                    "data": base64::engine::general_purpose::STANDARD.encode(bytes)}),
            )
            .await?;
            ask(
                &person,
                "session.upload_commit",
                json!({"upload_id": upload}),
            )
            .await?;
            send["content"] = json!([{"type": "upload", "upload_id": upload}]);
        }
        model::insert_next(
            &self.model.shared,
            session,
            ScriptedTurn::new(vec![ScriptedPart::Text("person words noted".into())]),
        );
        let sent = ask(&person, "session.send", send).await?;
        // An ordered send is answered once it is saved, before it is handed over, and its
        // run is named only from then on, so the run comes from the send's status.
        let mut run = sent["run_id"].as_str().map(str::to_owned);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while run.is_none() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let status = ask(&person, "session.send_status", json!({"send_id": send_id})).await?;
            run = status["run_id"].as_str().map(str::to_owned);
        }
        let run = run.ok_or_else(|| error(format!("the person's send started no run: {sent}")))?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            let status = ask(&owner, "run.status", json!({"run_id": run})).await?;
            match status["state"].as_str() {
                Some("completed") => break,
                Some("pending" | "active") if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(50)).await
                }
                _ => {
                    if self.host == Host::Pi {
                        let evidence =
                            super::pi::person_photo_evidence(&handle.root, session, marker)?;
                        return Err(error(format!(
                            "the person's Pi turn didn't complete: {status}; journal: {evidence}"
                        )));
                    }
                    return Err(error(format!(
                        "the person's turn didn't complete: {status}"
                    )));
                }
            }
        }
        if claude_code {
            let page = ask(
                &owner,
                "session.read",
                json!({"from_ordinal": 1, "include_display_facts": true}),
            )
            .await?;
            let mid = page["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|entry| entry["role"] == "user" && entry["client_message_id"] == marker)
                .and_then(|entry| entry["mid"].as_str())
                .ok_or_else(|| error("Claude Code stored no user entry for the person's app id"))?;
            self.model
                .shared
                .0
                .lock()
                .unwrap()
                .later_tag_targets
                .insert(session.to_owned(), (mid.to_owned(), prompt));
            return Ok(Some((mid.to_owned(), 0)));
        }
        if self.host == Host::Pi {
            let evidence = super::pi::person_photo_evidence(&handle.root, session, marker)?;
            if evidence["png_present"] != true {
                return Err(error(format!(
                    "Pi did not journal the person's prompt with its PNG: {evidence}"
                )));
            }
            return Ok(None);
        }
        let stored =
            native::stored_messages(&handle.root, session, &self.native_read_grants).await?;
        let row = stored
            .iter()
            .find(|row| {
                row["type"] == "user"
                    && row["text"]
                        .as_str()
                        .is_some_and(|text| text.contains(marker))
            })
            .ok_or_else(|| error("OpenCode stored no message for the person's send"))?;
        let part = opencode2_parts(row)
            .iter()
            .position(|(id, _)| id == "file:0")
            .ok_or_else(|| error(format!("the person's message holds no file: {row}")))?;
        let mid = row["id"]
            .as_str()
            .ok_or_else(|| error("the person's message has no id"))?;
        Ok(Some((mid.to_owned(), part as u32)))
    }
    /// The part's model-visible number. A number a model request showed is read from the
    /// requests as the scripted model received them and attributed to the part OpenCode 2
    /// stores ([`shown::number`]). A part no request has shown yet, such as a run's final
    /// reply, has the number the runner gave it when it stored the message, which the next
    /// request shows; it is read the way the session's compaction provider learns it
    /// ([`compaction_part_tags`]).
    fn shown_part_number(&self, session: &str, mid: &str, part: &str) -> Option<u64> {
        let model = self.model(session);
        if self.host != Host::OpenCode2 && !tag_read_case(session) {
            return output_ref_fixtures::shown_number(self, session, &model, mid, part);
        }
        if self.host == Host::ClaudeCode {
            let state = self.model.shared.0.lock().unwrap();
            let (target_mid, prompt) = state.later_tag_targets.get(session)?;
            if target_mid != mid || part != "0" {
                return None;
            }
            return state
                .requests
                .iter()
                .rev()
                .filter(|request| request["model"] == model.as_str())
                .flat_map(|request| request["messages"].as_array().into_iter().flatten())
                .filter(|message| message["role"] == "user")
                .flat_map(shown::shown)
                .find(|shown| shown.call.is_none() && shown.text == *prompt)
                .map(|shown| shown.number);
        }
        let root = self.captures.lock().unwrap().root_for(session).ok()?;
        let requests: Vec<Value> = self
            .model
            .shared
            .0
            .lock()
            .unwrap()
            .requests
            .iter()
            .filter(|request| request["model"] == model.as_str())
            .cloned()
            .collect();
        let stored = blocking({
            let (root, name) = (root.clone(), session.to_owned());
            let grants = self.native_read_grants.clone();
            async move { native::stored_messages(&root, &name, &grants).await }
        })?
        .ok()?;
        let message = stored.iter().find(|message| message["id"] == mid);
        if let Some(number) = message.and_then(|message| shown::number(&requests, message, part)) {
            return Some(number);
        }
        if message.is_some_and(|message| shown::unshown(&requests, message)) {
            let tags = blocking({
                let (root, name, mid) = (root, session.to_owned(), mid.to_owned());
                async move { compaction_part_tags(&root, &name, &mid).await }
            })?;
            match tags {
                Ok(tags) => {
                    return tags
                        .into_iter()
                        .find(|(id, _)| id == part)
                        .and_then(|(_, tag)| tag)
                }
                Err(error) => eprintln!("KIT_COMPACTION_ENTRIES_UNREAD {}", error.message),
            }
        }
        // What the latest request showed, so a part the attribution missed can be told
        // from one that was never numbered.
        let latest: Vec<_> = requests
            .last()
            .map(shown::shown)
            .unwrap_or_default()
            .into_iter()
            .map(|shown| {
                let text: String = shown.text.chars().take(48).collect();
                json!([shown.number, shown.call, text])
            })
            .collect();
        eprintln!(
            "KIT_SHOWN_PART_UNSEEN {}",
            json!({"session": session, "mid": mid, "part": part,
                "stored": message.map(|message| {
                    let item = if message["type"] == "assistant" {
                        message["content"][part.parse::<usize>().unwrap_or(usize::MAX)].to_string()
                    } else {
                        message["text"].to_string()
                    };
                    item.chars().take(600).collect::<String>()
                }),
                "requests": requests.len(), "latest": latest})
        );
        None
    }
    async fn install_script(&self, session: &str, script: Script) -> Result<(), HarnessError> {
        progress("SESSION_SCRIPT", session);
        model::install(&self.model.shared, session, script);
        Ok(())
    }

    async fn causes_refusal_routes(
        &self,
        handle: &Instance,
        session: &str,
    ) -> Result<(route::Route, route::Route), HarnessError> {
        self.model
            .shared
            .0
            .lock()
            .unwrap()
            .routing
            .refusal_sessions
            .insert(session.to_owned());
        let stamp = self.owner_stamp();
        let control = self.bound(handle, session, &stamp).await?;
        let enriched = self
            .bound_root_with_capabilities(&handle.root, session, &stamp, &["causes/v1"])
            .await?;
        Ok((control, enriched))
    }

    async fn prepare_account_wait(
        &self,
        session: &str,
        cause: AccountWaitCause,
    ) -> Result<Option<String>, HarnessError> {
        let AccountWaitCause::AccountLimit { next_ms } = cause else {
            return Ok(None);
        };
        // Without the member the turn starts at once and pauses at its first model request, when
        // the harness's sign-in plugin asks for an account. The rig's Pi runs without such a
        // plugin, so it would answer although no account is free. The module's test
        // `real_pi_plan_pause_resumes_the_request_after_a_tool` covers that pause.
        if self.host == Host::Pi
            && [
                "wait_for_account_absent_refuses",
                "wait_for_account_repeat_after_refusal",
            ]
            .iter()
            .any(|case| session.contains(case))
        {
            return Ok(None);
        }
        let mut state = self.model.shared.0.lock().unwrap();
        let model = model::model_id(&mut state, session);
        state.routing.account_limits.insert(model, next_ms);
        Ok(Some("account_limit_exhausted".to_owned()))
    }

    async fn release_account_wait(&self, session: &str) -> Result<bool, HarnessError> {
        // Lift the limit only after the runner asked routing about it once. A runner that hears
        // "blocked" and then "open" goes on at once. One that only ever hears "open" can't tell
        // whether routing knows of the limit yet, so it waits until the limit's own reset time.
        for _ in 0..100 {
            {
                let mut state = self.model.shared.0.lock().unwrap();
                let model = model::model_id(&mut state, session);
                if !state.routing.account_limits.contains_key(&model)
                    || state.routing.limits_looked_at.contains(&model)
                {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let mut state = self.model.shared.0.lock().unwrap();
        let model = model::model_id(&mut state, session);
        Ok(state.routing.account_limits.remove(&model).is_some())
    }

    async fn prepare_spend_limit(
        &self,
        session: &str,
        point: SpendLimitPoint,
        limit: &Value,
    ) -> Result<bool, HarnessError> {
        if self.host != Host::OpenCode2
            && !routing_fixture::spending_case(&self.current_case.lock().unwrap())
        {
            return Ok(false);
        }
        let mut state = self.model.shared.0.lock().unwrap();
        let model = model::model_id(&mut state, session);
        let initial_requests = model::observations(&state, session).len();
        state.routing.budgets.insert(
            model,
            routing_fixture::Budget {
                session: session.to_owned(),
                point,
                limit: limit.clone(),
                initial_requests,
            },
        );
        Ok(true)
    }

    async fn spending_key_trace(
        &self,
        probe: cortexkit_role_llm_runner_conformance::SpendingKeyProbe,
        marker: &str,
    ) -> Result<Option<cortexkit_role_llm_runner_conformance::SpendingKeyTrace>, HarnessError> {
        use cortexkit_role_llm_runner_conformance::{
            Reply, RunnerRoute as _, SpendingKeyProbe, SpendingKeyTrace,
        };
        let SpendingKeyProbe::DecisionLookup { unreadable } = probe else {
            return Ok(None);
        };
        if self.host != Host::ClaudeCode {
            return Ok(None);
        }
        let root = tempfile::tempdir().map_err(error)?;
        let instance = self.spawn(root.path()).await?;
        let session = format!("cf-decision-lookup-{marker}");
        self.install_script(
            &session,
            Script {
                turns: vec![
                    ScriptedTurn::new(vec![ScriptedPart::Text(
                        "The first request completed.".into(),
                    )]),
                    ScriptedTurn::new(vec![ScriptedPart::Text(
                        "This request must not be sent.".into(),
                    )]),
                ],
            },
        )
        .await?;
        let route = self
            .session_route(&instance, &session, &self.owner_stamp())
            .await?;
        let route = &route;
        let ask = |method, params| async move {
            match route.request(method, params).await {
                Ok(Reply::Response(answer)) => Ok(answer),
                other => Err(error(format!("{method}: {other:?}"))),
            }
        };
        let send = |id, prompt, first| {
            let mut fields = self.send_fields(&session, first);
            fields.extend(
                json!({"send_id":id,"prompt":prompt,"delivery":"queue"})
                    .as_object()
                    .unwrap()
                    .clone(),
            );
            Value::Object(fields)
        };
        let first = ask(
            "session.send",
            send("before", "Establish the previous account.", true),
        )
        .await?;
        let run = first["run_id"]
            .as_str()
            .ok_or_else(|| error(format!("first run not named: {first}")))?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let result = ask("run.result", json!({"run_id":run})).await?;
            if result["state"] == "completed" {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(error(format!(
                    "the previous run did not complete: {result}"
                )));
            }
            self.pause().await;
        }
        let (model_id, from, mut events) = {
            let mut state = self.model.shared.0.lock().unwrap();
            let model_id = model::model_id(&mut state, &session);
            let events = state
                .raw
                .iter()
                .filter(|request| request.model == model_id && request.stand_in_subscription)
                .map(|_| json!({"kind":"prior_model","credential_id":"key-a"}))
                .collect::<Vec<_>>();
            state.routing.decision_lookup = Some(unreadable);
            state.routing.decision_questions.clear();
            (model_id, state.raw.len(), events)
        };
        let result = async {
            let mut params = send("decided", "Never reuse the previous account.", false);
            params["route_decision_id"] = json!("loopback-decision");
            let second = ask("session.send", params).await?;
            let run = second["run_id"]
                .as_str()
                .ok_or_else(|| error(format!("decision run not named: {second}")))?;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
            loop {
                let result = ask("run.result", json!({"run_id":run})).await?;
                let (retried, dispatched) = {
                    let state = self.model.shared.0.lock().unwrap();
                    // The initial check happens before handing the input to the host.
                    // Wait for the gateway to ask and retry, not just for that check.
                    (
                        state.routing.decision_questions.len() >= 3,
                        state.raw[from..]
                            .iter()
                            .any(|request| request.model == model_id),
                    )
                };
                if (retried && matches!(result["state"].as_str(), Some("active" | "paused")))
                    || dispatched
                    || matches!(result["state"].as_str(), Some("error" | "completed"))
                    || tokio::time::Instant::now() >= deadline
                {
                    break Ok(result);
                }
                self.pause().await;
            }
        }
        .await;
        let mut state = self.model.shared.0.lock().unwrap();
        state.routing.decision_lookup = None;
        events.extend(
            state
                .routing
                .decision_questions
                .drain(..)
                .map(|params| json!({"kind":"account_for","params":params})),
        );
        events.extend(
            state.raw[from..]
                .iter()
                .filter(|request| request.model == model_id)
                .map(|_| json!({"kind":"model"})),
        );
        let result = result?;
        if !matches!(result["state"].as_str(), Some("active" | "paused")) {
            eprintln!("SPENDING_DECISION_LOOKUP unreadable={unreadable} outcome={result}");
        }
        Ok(Some(SpendingKeyTrace::new(events, result)))
    }

    async fn install_card_withdrawal_budget_peer(
        &self,
        session: &str,
        peer: cortexkit_role_llm_runner_conformance::CardWithdrawalBudgetPeer,
    ) -> Result<bool, HarnessError> {
        let mut state = self.model.shared.0.lock().unwrap();
        state.routing.withdrawal_routing = None;
        state.routing.withdrawal_budget = Some((session.into(), peer));
        Ok(true)
    }
    async fn routed_account_fixture(&self, method: &str) -> Result<Value, HarnessError> {
        if method != self.withdrawal_sign_in() {
            return Err(error(
                "no loopback account for the requested sign-in method",
            ));
        }
        Ok(if self.host == Host::ClaudeCode {
            json!({"provider":"anthropic","account_id":"acct-stand-in","credential_id":"oauth:anthropic:stand-in"})
        } else {
            json!({"provider":"conformance","account_id":"kit-account","credential_id":"kit-credential"})
        })
    }
    async fn install_routing_peer(
        &self,
        _session: &str,
        peer: cortexkit_role_llm_runner_conformance::RecordingRoutingPeer,
    ) -> Result<(), HarnessError> {
        let mut state = self.model.shared.0.lock().unwrap();
        state.routing.withdrawal_budget = None;
        state.routing.withdrawal_routing = Some(peer);
        Ok(())
    }
    fn routing_peer_error_replies(&self) -> bool {
        self.current_case.lock().unwrap().as_str() == "card_withdrawal_routing"
    }
    async fn switch_head_model(
        &self,
        session: &str,
    ) -> Result<Option<cortexkit_role_llm_runner::read::HeadModel>, HarnessError> {
        use cortexkit_role_llm_runner_conformance::{Reply, RunnerRoute as _};
        if self.current_case.lock().unwrap().as_str() != "card_withdrawal_next_run" {
            return Ok(None);
        }
        let root = self.captures.lock().unwrap().root_for(session)?;
        let route = self.bound_root(&root, session, &self.owner_stamp()).await?;
        let generation = match route.request("session.baseline", json!({})).await {
            Ok(Reply::Response(value)) => value["baseline"]["accepted_generation"]
                .as_u64()
                .ok_or_else(|| error(format!("no accepted plan generation: {value}")))?,
            other => return Err(error(format!("baseline before model switch: {other:?}"))),
        };
        let (previous, model, mut plan) = {
            let mut state = self.model.shared.0.lock().unwrap();
            let old = model::model_id(&mut state, session);
            let model = if self.host == Host::ClaudeCode {
                format!(
                    "claude-sonnet-5-script-withdrawal-{}",
                    old.trim_start_matches("claude-opus-5-script-")
                )
            } else {
                format!("{old}-text")
            };
            let script = state
                .scripts
                .get(&old)
                .cloned()
                .ok_or_else(|| error("no model script"))?;
            state.scripts.insert(model.clone(), script);
            let plan = state
                .plans
                .get(session)
                .cloned()
                .ok_or_else(|| error("no accepted plan"))?;
            (old, model, plan)
        };
        let provider = self.model_provider(session, &model);
        let previous_provider = self.model_provider(session, &previous);
        plan["model"] = json!({"provider":provider,"model":model});
        let picked = serde_json::from_value(plan["model"].clone()).map_err(error)?;
        match route
            .request(
                "session.refresh",
                json!({"plan":plan,"policy":"immediately","generation":generation + 1}),
            )
            .await
        {
            Ok(Reply::Response(value)) if value["accepted_generation"] == generation + 1 => {
                let mut state = self.model.shared.0.lock().unwrap();
                state.withdrawal_models.insert(
                    session.into(),
                    BTreeMap::from([
                        (previous, previous_provider.into()),
                        (model.clone(), provider.into()),
                    ]),
                );
                state.sessions.insert(session.into(), model);
                Ok(Some(picked))
            }
            other => Err(error(format!("refresh for model switch: {other:?}"))),
        }
    }

    async fn prepare_spend_check_outage(
        &self,
        session: &str,
        point: Option<SpendLimitPoint>,
    ) -> Result<bool, HarnessError> {
        let mut state = self.model.shared.0.lock().unwrap();
        routing_fixture::spending(&mut state, session).outage = point;
        Ok(true)
    }

    async fn spend_check_activity(
        &self,
        session: &str,
    ) -> Result<Option<cortexkit_role_llm_runner_conformance::SpendCheckActivity>, HarnessError>
    {
        routing_fixture::activity(&mut self.model.shared.0.lock().unwrap(), session).map(Some)
    }

    async fn prepare_spending_unsettled(
        &self,
        session: &str,
        point: cortexkit_role_llm_runner_conformance::SpendingUnsettledPoint,
        answer: cortexkit_role_llm_runner_conformance::SpendingUnsettledAnswer,
    ) -> Result<bool, HarnessError> {
        use cortexkit_role_llm_runner_conformance::SpendingUnsettledPoint::*;
        if !matches!(point, BeforeReceipt | AfterReceipt | BetweenSteps) {
            return Ok(false);
        }
        let mut state = self.model.shared.0.lock().unwrap();
        routing_fixture::spending(&mut state, session).unsettled = Some((point, answer));
        Ok(true)
    }

    async fn spending_unsettled_routing_choices(
        &self,
        session: &str,
    ) -> Result<Option<Vec<Option<String>>>, HarnessError> {
        let mut state = self.model.shared.0.lock().unwrap();
        Ok(Some(
            routing_fixture::spending(&mut state, session)
                .choices
                .clone(),
        ))
    }
    async fn arrange_follows_folder(
        &self,
        session: &str,
        scenario: cortexkit_role_llm_runner_conformance::FollowsFolderScenario,
    ) -> Result<Option<String>, HarnessError> {
        self.arrange_folder(session, scenario).await
    }

    async fn prepare_follows_folder_epoch(
        &self,
        session: &str,
        previous: Option<&RouteStamp>,
        describe_available: bool,
    ) -> Result<Option<(RouteStamp, String)>, HarnessError> {
        self.folder_epoch(session, previous, describe_available)
            .await
    }

    async fn prepare_follows_folder_empty_scope(
        &self,
        session: &str,
        state: cortexkit_role_llm_runner_conformance::FollowsFolderEmptyScope,
    ) -> Result<Option<RouteStamp>, HarnessError> {
        self.empty_folder(session, state).await
    }

    async fn follows_folder_run_workdir(
        &self,
        session: &str,
        _run_id: &str,
    ) -> Result<String, HarnessError> {
        self.observe_folder(session).await
    }

    /// OpenCode 2 stores a user message only when a model step takes it: a prompt that
    /// doesn't resume stays in the session's inbox and never becomes a message. Every
    /// stored user message therefore starts a run or joins one, and the runner records
    /// that run; there is no message whose run it can't determine.
    async fn install_attribution_fixture(
        &self,
        _handle: &Instance,
        _session: &str,
    ) -> Result<cortexkit_role_llm_runner_conformance::AttributionFixture, HarnessError> {
        Ok(cortexkit_role_llm_runner_conformance::AttributionFixture::CannotHoldUnattributable)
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
    fn supports_tool_argument_prefixes(&self) -> bool {
        true
    }
    fn runs_complete_sibling_of_cut_call(&self) -> bool {
        // Pi fails all tool calls from a length-stopped reply, even the complete sibling.
        self.host != Host::Pi
    }
    async fn model_invocations(&self, session: &str) -> Result<usize, HarnessError> {
        Ok(model::observations(&self.model.shared.0.lock().unwrap(), session).len())
    }
    fn not_executed_tool_result(
        &self,
        message: &Value,
        tool_call_id: &str,
    ) -> Option<ToolResultObservation> {
        match self.host {
            Host::Pi => pi_not_executed_tool_result(message, tool_call_id),
            Host::ClaudeCode => claude_code_tool_result(message, tool_call_id),
            _ => opencode2_tool_result(message, tool_call_id),
        }
    }
    fn oversized_tool_result(
        &self,
        message: &Value,
        tool_call_id: &str,
    ) -> Option<ToolResultLimitObservation> {
        if self.host == Host::Pi {
            return pi_oversized_tool_result(message, tool_call_id);
        }
        // OpenCode 2 stores a call whose result the module discarded for size as an
        // `error` tool item. Its error message is the module's outcome as JSON:
        // `{"outcome":"provider_error","code":"tool_result_too_large","message":…,
        // "detail":{"reason","bytes","limit"}}`, and the model reads that same text.
        if self.host == Host::ClaudeCode {
            // Claude Code stores the module's outcome as the text of an error `tool_result`.
            let (is_error, text) = anthropic_tool_result(message, tool_call_id)?;
            if !is_error {
                return None;
            }
            let outcome: Value = serde_json::from_str(&text).ok()?;
            let detail = &outcome["detail"];
            return Some(ToolResultLimitObservation::new(
                detail["reason"].as_str()?,
                detail["bytes"].as_u64()?,
                detail["limit"].as_u64()?,
                &text,
                true,
            ));
        }
        let (status, text) = tool_error(message, tool_call_id)?;
        if status != "error" {
            return None;
        }
        let text = text?;
        let outcome: Value = serde_json::from_str(text).ok()?;
        let detail = &outcome["detail"];
        Some(ToolResultLimitObservation::new(
            detail["reason"].as_str()?,
            detail["bytes"].as_u64()?,
            detail["limit"].as_u64()?,
            text,
            true,
        ))
    }
    fn cut_tool_result(
        &self,
        message: &Value,
        tool_call_id: &str,
    ) -> Option<cortexkit_role_llm_runner_conformance::ToolResultCutObservation> {
        self.cut_reads
            .lock()
            .unwrap()
            .observe(self.host, message, tool_call_id)
    }
    fn model_reports_tool_result_status(&self) -> bool {
        // Pi's scripted sessions speak Chat Completions, whose tool results have no error
        // flag, and Pi sends a failed call's text as it is. Its journal keeps the flag.
        self.host != Host::Pi
    }
    fn stored_tool_result_is_error(&self, message: &Value, tool_call_id: &str) -> Option<bool> {
        (self.host == Host::Pi)
            .then(|| super::pi::tool_result(message, tool_call_id))?
            .map(|(is_error, _)| is_error)
    }
    async fn native_empty_control(
        &self,
        tool: &str,
        content: &Value,
    ) -> Result<Option<String>, HarnessError> {
        let text = match self.host {
            Host::OpenCode2 => native_empty::opencode::control(self, tool, content).await,
            Host::ClaudeCode => native_empty::control(self, tool, content).await,
            Host::Pi => native_empty::pi_control(self, tool, content).await,
        };
        // The kit reports only that there was no control.
        text.inspect_err(|error| eprintln!("the native control for {tool} failed: {error:?}"))
            .map(Some)
    }
    async fn native_tool_result_content(
        &self,
        session: &str,
        tool_call_id: &str,
    ) -> Result<Value, HarnessError> {
        let root = self.captures.lock().unwrap().root_for(session)?;
        match self.host {
            Host::OpenCode2 => native_empty::opencode::handed_over(&root, session, tool_call_id),
            Host::Pi => super::pi::tool_answer(&root, session, tool_call_id),
            Host::ClaudeCode => native_empty::handed_over(&root, session, tool_call_id),
        }
    }
    fn host_error_limit(
        &self,
    ) -> Option<cortexkit_role_llm_runner::tool_result_limit::HostErrorLimit> {
        tool_result_cut::host_error_limit(self.host)
    }
    fn render_refusal_for_host(&self, message: &str) -> Option<String> {
        self.host_error_limit()
            .map(|_| tool_result_cut::render_claude_refusal(message))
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
    async fn set_scripted_tool_outcome(
        &self,
        session: &str,
        arguments: &Value,
        outcome: ScriptedToolOutcome,
    ) -> Result<(), HarnessError> {
        match outcome {
            ScriptedToolOutcome::ProviderError { .. }
            | ScriptedToolOutcome::CutOff
            | ScriptedToolOutcome::LegacyErrorResult { .. }
            | ScriptedToolOutcome::ToolResultV1 { .. } => {}
            ScriptedToolOutcome::ErrorResult { .. } => {
                return Err(error(
                    "the adapter cannot script a negotiated tool-result/v1 error reply",
                ));
            }
            _ => return Err(error("unsupported scripted tool outcome")),
        }
        self.model.shared.0.lock().unwrap().tool_outcomes.insert(
            (native::bound_name(session), arguments.to_string()),
            outcome,
        );
        Ok(())
    }
    async fn install_step_hooks(
        &self,
        session: &str,
        providers: &[cortexkit_role_llm_runner_conformance::ScriptedHookProvider],
    ) -> Result<bool, HarnessError> {
        let root = self.captures.lock().unwrap().root_for(session)?;
        self.step_hooks.install(root, session, providers).await
    }
    fn step_hooks_refresh_plan(
        &self,
        session: &str,
    ) -> Option<cortexkit_role_llm_runner_conformance::HookRefreshPlan> {
        let state = self.model.shared.0.lock().unwrap();
        let first = state.plans.get(session).cloned();
        drop(state);
        self.step_hooks.refresh_plan(session, first)
    }
    async fn stored_tool_result(
        &self,
        _handle: &Instance,
        session: &str,
        tool_call_id: &str,
    ) -> Result<Option<cortexkit_role_llm_runner_conformance::StoredToolResult>, HarnessError> {
        self.step_hooks
            .stored_result(session, self.host, tool_call_id)
    }
    async fn offer_output_read(&self, session: &str) -> Result<bool, HarnessError> {
        self.step_hooks.offer_output_read(session);
        Ok(true)
    }
    async fn saved_output_place(
        &self,
        handle: &Instance,
        session: &str,
    ) -> Result<Option<cortexkit_role_llm_runner_conformance::SavedOutputPlace>, HarnessError> {
        // The kit asks for the place before the call, whose result it compares afterwards.
        self.step_hooks.watch_results(handle.root.clone());
        Ok(Some(
            cortexkit_role_llm_runner_conformance::SavedOutputPlace::new(
                handle.root.join("data/cortexkit"),
                "thalamus-harness",
                self.host.harness(),
                native::bound_name(session),
            ),
        ))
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
    /// OpenCode 2 only ([`signed_tool`]). Not applicable: an addition of deferred tools,
    /// since no host here offers a plan tool with `defer_loading` (the plugin hands
    /// OpenCode each tool's description and schema alone), and resume, since a module
    /// restart ends an OpenCode 2 step in flight as interrupted rather than sending it
    /// again.
    async fn signed_tool_change_observation(
        &self,
        session: &str,
        change: cortexkit_role_llm_runner_conformance::SignedToolChange,
    ) -> Result<
        Option<cortexkit_role_llm_runner_conformance::SignedToolChangeObservation>,
        HarnessError,
    > {
        use cortexkit_role_llm_runner_conformance::SignedToolChange;
        if self.host != Host::OpenCode2
            || !matches!(change, SignedToolChange::Edit | SignedToolChange::Reorder)
        {
            return Ok(None);
        }
        signed_tool::observe(self, session, change).await.map(Some)
    }
    async fn raw_model_requests(
        &self,
        session: &str,
    ) -> Result<Vec<cortexkit_role_llm_runner_conformance::RawModelRequestObservation>, HarnessError>
    {
        let model = self.model(session);
        Ok(self
            .model
            .shared
            .0
            .lock()
            .unwrap()
            .raw
            .iter()
            .filter(|request| request.model == model)
            .map(|request| {
                cortexkit_role_llm_runner_conformance::RawModelRequestObservation::new(
                    request.fork_id.clone(),
                    request.body.clone(),
                )
            })
            .collect())
    }
    async fn advance_fork_clock(
        &self,
        session: &str,
        milliseconds: u64,
    ) -> Result<(), HarnessError> {
        advance_fork_clock(
            &self.captures.lock().unwrap().root_for(session)?,
            milliseconds,
        )
    }
    async fn advance_retention_clock(
        &self,
        session: &str,
        milliseconds: u64,
    ) -> Result<(), HarnessError> {
        let root = self.captures.lock().unwrap().root_for(session)?;
        let path = root.join(RETENTION_CLOCK_FILE);
        let previous = std::fs::read(&path)
            .ok()
            .and_then(|raw| serde_json::from_slice::<Value>(&raw).ok())
            .unwrap_or(Value::Null);
        let sequence = previous["sequence"].as_u64().unwrap_or(0).saturating_add(1);
        let session_ref = native::session_ref(session)?;
        let mut timeline = previous["timeline"]
            .as_object()
            .cloned()
            .unwrap_or_default();
        let advances = timeline
            .entry(session_ref.clone())
            .or_insert_with(|| json!([]))
            .as_array_mut()
            .ok_or_else(|| error("retention clock timeline is not an array"))?;
        let offset = advances
            .last()
            .and_then(|advance| advance["offset_ms"].as_u64())
            .unwrap_or(0)
            .saturating_add(milliseconds);
        let wall_ms = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|time| time.as_millis() as u64)
                .map_err(error)
        };
        // The runner stores activity in whole milliseconds. Give an advance made
        // after a case's last observation a distinct timestamp from that activity.
        let before = wall_ms()?;
        let at_ms = loop {
            let now = wall_ms()?;
            if now > before {
                break now;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        };
        advances.push(json!({"at_ms":at_ms,"offset_ms":offset}));
        let staged = path.with_extension("next");
        json_file(
            &staged,
            &json!({"offset_ms":offset,"sequence":sequence,"session_ref":session_ref,"timeline":timeline}),
        )?;
        std::fs::rename(staged, &path).map_err(error)?;

        // The reader stand-in already leaves its watermark at startup. Wait for the
        // real watcher to apply this advance, rather than racing the next read against it.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let applied = path.with_extension("applied");
        loop {
            if std::fs::read_to_string(&applied)
                .ok()
                .and_then(|text| text.parse::<u64>().ok())
                == Some(sequence)
            {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(error(format!(
                    "runner did not finish retention clock advance {sequence} for {session}"
                )));
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
    async fn hold_next_model_step(&self, session: &str) -> Result<(), HarnessError> {
        let model = self.model(session);
        self.model.shared.0.lock().unwrap().model_holds.arm(model);
        Ok(())
    }
    async fn hold_next_model_stream(
        &self,
        session: &str,
        parts: usize,
    ) -> Result<(), HarnessError> {
        if !matches!(
            self.current_case.lock().unwrap().as_str(),
            "step_events_stopped_step_estimated" | "run_usage_stopped_step_consistent"
        ) {
            return Err(error(
                "the adapter's partial reply fixture is only configured for stopped usage",
            ));
        }
        if parts == 0 {
            return Err(error("the held stream must send at least one part"));
        }
        let model = self.model(session);
        let mut state = self.model.shared.0.lock().unwrap();
        state.model_holds.arm(model.clone());
        state.held_prefixes.remove(&model);
        state.stopped_streams.insert(model, parts);
        Ok(())
    }
    async fn await_model_step(&self, session: &str) -> Result<(), HarnessError> {
        let model = self.model(session);
        let shared = self.model.shared.clone();
        tokio::task::spawn_blocking(move || {
            let deadline = std::time::Instant::now() + Duration::from_secs(120);
            let mut state = shared.0.lock().unwrap();
            loop {
                match state.model_holds.received(&model) {
                    Some(true)
                        if !state.stopped_streams.contains_key(&model)
                            || state.held_prefixes.contains(&model) =>
                    {
                        return Ok(());
                    }
                    None => return Err("no model step is held or armed"),
                    _ if std::time::Instant::now() >= deadline => {
                        return Err("the scripted model did not reach the requested hold");
                    }
                    _ => {}
                }
                state = shared
                    .1
                    .wait_timeout(state, Duration::from_millis(100))
                    .unwrap()
                    .0;
            }
        })
        .await
        .map_err(error)?
        .map_err(error)?;
        model::stop_all::freeze(&mut self.model.shared.0.lock().unwrap(), session)
            .map_err(error)?;
        self.hold_queued_folder_start(session)
    }
    async fn install_stop_all(
        &self,
        session: &str,
        one_provider_fails: bool,
    ) -> Result<bool, HarnessError> {
        let root = self.captures.lock().unwrap().root_for(session)?;
        let mut capabilities = self.model.shared.0.lock().unwrap().catalog.provides.clone();
        if !capabilities.iter().any(|c| c == "stop-session/v1") {
            capabilities.push("stop-session/v1".into());
        }
        self.declare_tools_capabilities(&capabilities).await?;
        model::stop_all::install(
            &mut self.model.shared.0.lock().unwrap(),
            session,
            root,
            one_provider_fails,
        );
        Ok(true)
    }
    async fn observe_stop_all(
        &self,
        session: &str,
        request_id: &str,
    ) -> Result<cortexkit_role_llm_runner_conformance::StopAllObservation, HarnessError> {
        model::stop_all::observe(
            &mut self.model.shared.0.lock().unwrap(),
            session,
            request_id,
        )
        .map_err(error)
    }
    async fn step_event_observation(
        &self,
        handle: &Instance,
        session: &str,
    ) -> Result<
        cortexkit_role_llm_runner_conformance::step_events::StepEventObservation,
        HarnessError,
    > {
        let bus = handle.state.events.lock().unwrap().clone().ok_or_else(|| {
            error("the step-event subscriber was not started before the first send")
        })?;
        bus.observe(&handle.root, session).await
    }
    async fn release_model_step(&self, session: &str) -> Result<(), HarnessError> {
        let model = self.model(session);
        {
            let mut state = self.model.shared.0.lock().unwrap();
            state.stopped_streams.remove(&model);
            state.held_prefixes.remove(&model);
            state.model_holds.release(&model);
        }
        self.model.shared.1.notify_all();
        self.finish_queued_folder_fixture(session).await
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
    /// The scripted tool's held call waits at the tools provider, which can hand it back:
    /// the provider declares `call-yield/v1` in the daemon catalog (a `catalog.update`),
    /// the session's plan tags the tool `call.yield/v1` (`yielding_plan`), and the
    /// runner's route to the provider declares `call-yield/v1` itself. A `tool.yield` for
    /// the call is answered `accepted` and the call then ends on a held reply marked
    /// `yielded`; with `block_answer` both wait for [`Self::release_call_yield`].
    async fn install_call_yield(
        &self,
        session: &str,
        arguments: &Value,
        block_answer: bool,
    ) -> Result<bool, HarnessError> {
        let root = self.captures.lock().unwrap().root_for(session)?;
        let provides = {
            let state = self.model.shared.0.lock().unwrap();
            let mut provides = state.catalog.provides.clone();
            if provides
                .iter()
                .any(|capability| capability == cortexkit_role_tool_provider::CALL_YIELD_V1)
            {
                None
            } else {
                provides.push(cortexkit_role_tool_provider::CALL_YIELD_V1.into());
                Some(provides)
            }
        };
        if let Some(provides) = provides {
            self.declare_tools_capabilities(&provides).await?;
        }
        model::call_yield::install(&self.model.shared, session, root, arguments, block_answer);
        Ok(true)
    }
    async fn reject_tool_withdraw_reason(
        &self,
        _session: &str,
        arguments: &Value,
    ) -> Result<bool, HarnessError> {
        Ok(model::call_yield::refuse_reason(
            &self.model.shared,
            arguments,
        ))
    }
    /// What reached the tools provider for the call, and what the module's store holds:
    /// the log position at which the store was first seen holding the send, and every
    /// notice a module sent into the session ([`native::provider_notices`]).
    async fn observe_call_yield(
        &self,
        session: &str,
        arguments: &Value,
        send_id: &str,
    ) -> Result<cortexkit_role_llm_runner_conformance::CallYieldObservation, HarnessError> {
        let root = self.captures.lock().unwrap().root_for(session)?;
        let mut observation = {
            let mut state = self.model.shared.0.lock().unwrap();
            model::call_yield::observe_store(&mut state, &root, session).map_err(error)?;
            let fixture = state
                .call_yields
                .get(&arguments.to_string())
                .ok_or_else(|| error("the call-yield fixture is not installed"))?;
            let mut observation =
                cortexkit_role_llm_runner_conformance::CallYieldObservation::default();
            observation.call_key = fixture.call_key.clone().unwrap_or_default();
            observation.yield_requests = fixture.yields.clone();
            observation.withdraw_requests = fixture.withdrawals.clone();
            observation.first_yield_answer_sequence = fixture.answered_at;
            observation.steer_stored_sequence = state
                .observed
                .stored
                .get(&(session.to_owned(), send_id.to_owned()))
                .copied();
            observation
        };
        // The module lets go of a notice's words once the program has taken them, and the program
        // stores them a moment later.
        let until = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            observation.notices =
                native::provider_notices(&root, session, self.host, &self.native_read_grants)
                    .await?;
            let between = observation
                .notices
                .iter()
                .any(|notice| notice["text"] == "");
            if !between || std::time::Instant::now() > until {
                return Ok(observation);
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
    /// The module's store rows for the session, and how many plan fetches (`tool.catalog`
    /// requests) the tools provider has received in all.
    async fn call_yield_admission_state(
        &self,
        session: &str,
    ) -> Result<Option<Vec<u8>>, HarnessError> {
        let root = self.captures.lock().unwrap().root_for(session)?;
        let mut state = native::session_rows(&root, session)?;
        let fetches = self.model.shared.0.lock().unwrap().catalog_requests;
        state.extend_from_slice(format!("tool.catalog requests: {fetches}\n").as_bytes());
        Ok(Some(state))
    }
    async fn release_call_yield(&self, arguments: &Value) -> Result<(), HarnessError> {
        if self
            .model
            .shared
            .0
            .lock()
            .unwrap()
            .call_yields
            .contains_key(&arguments.to_string())
        {
            model::call_yield::release(&self.model.shared, arguments);
            Ok(())
        } else {
            self.release_tool_call(arguments).await
        }
    }
    /// The module holds an accepted send in its store before it renders any request
    /// with it, and the plugin asks the module for it at each request, so the send is
    /// staged once the store holds it. Logs the position at which it was first seen.
    async fn send_staged(&self, session: &str, send_id: &str) -> Result<(), HarnessError> {
        let root = self.captures.lock().unwrap().root_for(session)?;
        let id = (session.to_owned(), send_id.to_owned());
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            {
                let mut state = self.model.shared.0.lock().unwrap();
                model::call_yield::observe_store(&mut state, &root, session).map_err(error)?;
                if state.observed.stored.contains_key(&id) {
                    return Ok(());
                }
            }
            if tokio::time::Instant::now() > deadline {
                return Err(error("the module's store never held the send"));
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
    /// A Claude Code session's reads serve each message as a Messages API message, the
    /// runner contract's `anthropic-messages` profile. OpenCode 2 sessions name none here.
    fn serializer_profile(&self, _session: &str) -> Option<String> {
        (self.host == Host::ClaudeCode).then(|| "anthropic-messages".to_owned())
    }
    async fn retention_deletion_finished(
        &self,
        handle: &Instance,
        session: &str,
    ) -> Result<bool, HarnessError> {
        native::retention_deletion_finished(&handle.root, session)
    }
    /// Thalamus's `session.export` is not an llm-runner contract op, so the kit can't
    /// build its request: it serves the session's whole history as a file for a move
    /// and names the session by its reference and nothing else.
    fn retention_probe_params(
        &self,
        session: &str,
        method: &str,
    ) -> Result<Option<Vec<Value>>, HarnessError> {
        match method {
            "session.export" => Ok(Some(vec![
                json!({"session_ref": native::session_ref(session)?}),
            ])),
            // Installs the caller's first view on a staged import; it does not read chat content.
            "session.install_view" => Ok(None),
            _ => Err(error(format!("unclassified content op {method}"))),
        }
    }
    async fn hold_retention_queue(&self, session: &str) -> Result<bool, HarnessError> {
        let root = self.captures.lock().unwrap().root_for(session)?;
        native::hold_retention_queue(&root, session, true)?;
        Ok(true)
    }
    async fn release_retention_queue(&self, session: &str) -> Result<(), HarnessError> {
        let root = self.captures.lock().unwrap().root_for(session)?;
        native::hold_retention_queue(&root, session, false)
    }
    async fn pause(&self) {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[path = "block_order.rs"]
mod block_order;

/// The file, in an instance's root, holding the time of the module's forks' idle clock in
/// Unix milliseconds (the module's `THALAMUS_TEST_FORK_CLOCK_FILE`, read on every fork
/// operation). The clock stands still between advances, so a case can put a fork exactly
/// at the edge of its idle lifetime.
const FORK_CLOCK_FILE: &str = "fork-clock";
const RETENTION_CLOCK_FILE: &str = "retention-clock";
const READER_WATERMARK_FILE: &str = "retention-reader-watermark";

/// The time the forks' clock of the instance at `root` shows: the file's, or the wall
/// clock's before the first advance.
fn fork_clock(root: &Path) -> u64 {
    std::fs::read_to_string(root.join(FORK_CLOCK_FILE))
        .ok()
        .and_then(|text| text.trim().parse().ok())
        .unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_millis() as u64)
        })
}

/// Stop the forks' clock of the instance at `root` at the time it shows, unless it is
/// stopped already (a restart keeps the root and its clock).
fn start_fork_clock(root: &Path) -> Result<(), HarnessError> {
    std::fs::write(root.join(FORK_CLOCK_FILE), fork_clock(root).to_string()).map_err(error)
}

/// Move the forks' clock of the instance at `root` on by `milliseconds`. Expiry is
/// decided when a fork is next used, so nothing else has to finish first.
fn advance_fork_clock(root: &Path, milliseconds: u64) -> Result<(), HarnessError> {
    let later = fork_clock(root).saturating_add(milliseconds);
    std::fs::write(root.join(FORK_CLOCK_FILE), later.to_string()).map_err(error)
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

fn host_description(host: Host) -> Value {
    use thalamus_harness_module::runner;
    match host {
        Host::OpenCode2 => runner::describe_opencode2(),
        Host::ClaudeCode => runner::describe_claude_code(),
        Host::Pi => runner::describe_pi(),
    }
}

fn advertised_host(host: Host) -> BTreeSet<Capability> {
    // The description applies the build's filters and adds groups whose support
    // depends on the host, so a static group list may omit a live capability.
    let description = host_description(host);
    let groups: Vec<_> = description["capabilities"]
        .as_array()
        .expect("role.describe capabilities are an array")
        .iter()
        .map(|group| group.as_str().expect("capability group is a string"))
        .collect();
    let mut declared = advertised(&groups);
    // The executable enables these groups when it starts the runner.
    declared.extend([
        Capability::SessionHold,
        Capability::OnSpendLimit,
        Capability::WaitForAccount,
        Capability::SpendCheckWait,
        Capability::SpendingUnsettled,
        Capability::FollowsFolder,
        Capability::OtherKeyAtLimit,
        Capability::SelectedTurn,
        Capability::SealedFirst,
    ]);
    // The kit selects cases before startup. The gateway and the configured
    // loopback providers add both cache groups to the live role description.
    declared.insert(Capability::CachePolicy);
    declared.insert(Capability::CacheToolWaits);
    declared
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
fn advertised_hosts_enable_cache_policy_cases() {
    use cortexkit_role_llm_runner_conformance::CASES;

    for host in [Host::OpenCode2, Host::Pi, Host::ClaudeCode] {
        let declared = advertised_host(host);
        for case in CASES
            .iter()
            .filter(|case| case.name.starts_with("cache_policy_"))
        {
            for required in case.requires {
                assert!(
                    declared.contains(required),
                    "{} lacks {} required by {}",
                    host.harness(),
                    required.name(),
                    case.name,
                );
            }
        }
    }
}

#[test]
fn advertised_hosts_enable_spending_wait_and_folder_cases() {
    use cortexkit_role_llm_runner_conformance::CASES;

    for host in [Host::OpenCode2, Host::Pi, Host::ClaudeCode] {
        let declared = advertised_host(host);
        for case in CASES.iter().filter(|case| {
            [
                "spend_check_wait_",
                "spending_unsettled_",
                "follows_folder_",
            ]
            .iter()
            .any(|prefix| case.name.starts_with(prefix))
        }) {
            for required in case.requires {
                assert!(
                    declared.contains(required),
                    "{} lacks {} required by {}",
                    host.harness(),
                    required.name(),
                    case.name,
                );
            }
        }
    }
}

#[test]
fn advertised_host_includes_fork_effort_and_follows_the_runner_structured_output() {
    use cortexkit_role_llm_runner::capabilities as groups;
    use thalamus_harness_module::runner::{GROUPS_CLAUDE_CODE, GROUPS_OPENCODE2};
    for (host, runner_groups) in [
        (Host::OpenCode2, GROUPS_OPENCODE2),
        (Host::ClaudeCode, GROUPS_CLAUDE_CODE),
    ] {
        let declared = advertised_host(host);
        let contains = |group| {
            declared
                .iter()
                .any(|capability| capability.group() == Some(group))
        };
        assert!(contains(groups::FORK_EFFORT));
        // Both hosts declare structured results; the kit's adapter must say what the
        // runner serves, never a list of its own.
        assert!(contains(groups::STRUCTURED_OUTPUT));
        assert_eq!(
            contains(groups::STRUCTURED_OUTPUT),
            runner_groups.contains(&groups::STRUCTURED_OUTPUT)
        );
        // The kit reads this modifier from the live description; it is not a
        // separate Capability in the adapter API.
        let description =
            cortexkit_role_llm_runner::describe::check_describe(&host_description(host)).unwrap();
        assert_eq!(
            description.declares(groups::SUBMIT_STREAMED_SIBLINGS),
            runner_groups.contains(&groups::SUBMIT_STREAMED_SIBLINGS)
        );
    }
}

#[test]
fn datetime_template_capability_follows_the_runner_group() {
    use thalamus_harness_module::runner::{declared, GROUPS_CLAUDE_CODE, GROUPS_OPENCODE2};

    for groups in [GROUPS_OPENCODE2, GROUPS_CLAUDE_CODE] {
        assert!(advertised(&declared(groups)).contains(&Capability::TemplateDatetime));
    }
    assert!(!advertised(&[]).contains(&Capability::TemplateDatetime));
}

#[test]
fn case_end_planned_shutdown_stops_retained_main_and_case_instances() {
    let directory = tempfile::tempdir().unwrap();
    let failures = Arc::new(Mutex::new(Vec::new()));
    let states: Vec<_> = ["main", "case"]
        .into_iter()
        .map(|name| {
            let listing = directory.path().join(format!("{name}.listing"));
            std::fs::write(&listing, "listed").unwrap();
            Arc::new(InstanceState {
                listed_pi_fixtures: Mutex::new(vec![listing]),
                daemon: Mutex::new(Some(daemon_shutdown::tests::fake_daemon(
                    &directory.path().join(name),
                ))),
                held: Default::default(),
                data: directory.path().join("data"),
                events: Mutex::new(None),
                failures: failures.clone(),
            })
        })
        .collect();
    let instances = Arc::new(Mutex::new(states.iter().map(Arc::downgrade).collect()));
    let mut progress = case_progress(instances, Default::default());
    progress(
        &cortexkit_role_llm_runner_conformance::SuiteProgress::CaseFinished {
            case: "synthetic",
            outcome: cortexkit_role_llm_runner_conformance::CaseOutcome::Passed,
            elapsed_ms: 0,
        },
    );
    for (state, name) in states.iter().zip(["main", "case"]) {
        assert!(state.daemon.lock().unwrap().is_none());
        assert!(!directory.path().join(format!("{name}.listing")).exists());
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
    // A PNG's signature and header, for an image 3 pixels wide and 2 high.
    let png = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\0\0\0\x03\0\0\0\x02";
    let image = image_result(png);
    assert_eq!(
        image[MCP_RESULT]["content"][0],
        json!({"type":"image","mimeType":"image/png","data":"iVBORw0KGgoAAAANSUhEUgAAAAMAAAAC",
            "width":3,"height":2})
    );
    // The scripted tool negotiates `tool-result/v1`, so the reply must be a valid one.
    let reply = serde_json::from_value(image[MCP_RESULT].clone()).unwrap();
    cortexkit_role_tool_provider::result::validate(&reply).unwrap();
    let texts = vec!["a".to_owned(), "b".to_owned()];
    let multi = structured_result(&texts);
    assert_eq!(multi[MCP_RESULT]["structuredContent"], json!(["a", "b"]));
    assert_eq!(multi[MCP_RESULT]["content"], json!([]));
}

/// The adapter names one part for every unit the contract counts in each OpenCode 2 row
/// kind, keyed as the runner keys it, whether a long text is served inline or as a
/// `text_ref`.
#[test]
fn opencode2_parts_are_the_units_the_contract_counts_for_every_row_kind() {
    let text_ref = json!({"type": "text_ref", "sha256": "0".repeat(64), "byte_size": 300_000,
        "head": "x"});
    let file = json!({"mime": "text/plain", "name": "a.txt", "uri": "file:///a.txt"});
    let rows = [
        (
            json!({"type": "user", "text": "Read this.", "files": [file],
                "skills": [{"name": "review", "text": "Review it."}, {"name": "bare"}]}),
            vec!["skill:0", "text", "file:0"],
        ),
        (
            json!({"type": "user", "text": text_ref, "skills": [{"name": "r", "text": text_ref}]}),
            vec!["skill:0", "text"],
        ),
        (
            json!({"type": "user", "text": "", "files": [file]}),
            vec!["file:0"],
        ),
        (
            json!({"type": "synthetic", "text": "A notice."}),
            vec!["text"],
        ),
        (json!({"type": "synthetic", "text": text_ref}), vec!["text"]),
        (
            json!({"type": "system", "text": "<context key=\"k\">\nRules.\n</context>",
                "metadata": {"notice": "instructions"}}),
            vec!["text"],
        ),
        (
            json!({"type": "skill", "skill": "s", "name": "s", "text": ""}),
            vec!["text"],
        ),
        (
            json!({"type": "location-switched", "location": {"directory": "/work"}}),
            vec!["text"],
        ),
        (
            json!({"type": "shell", "command": "echo hi", "output": {"output": "hi\n"}}),
            vec!["text"],
        ),
        (
            json!({"type": "shell", "command": "echo hi", "metadata": {"background": true}}),
            vec![],
        ),
        (
            json!({"type": "model-switched", "model": {"id": "m"}}),
            vec![],
        ),
        (
            json!({"type": "assistant", "content": [{"type": "reasoning", "text": "hm"},
                {"type": "text", "text": ""}]}),
            vec!["0", "1"],
        ),
    ];
    for (row, keys) in rows {
        let parts = opencode2_parts(&row);
        let named: Vec<&str> = parts.iter().map(|(key, _)| key.as_str()).collect();
        assert_eq!(named, keys, "{row}");
        assert_eq!(
            cortexkit_role_llm_runner::serializer_profile::top_level_part_count(
                "opencode-v2",
                &row
            ),
            Ok(parts.len()),
            "{row}"
        );
    }
    let shell = json!({"type": "shell", "command": "echo hi", "output": {"output": "hi\n"}});
    assert_eq!(
        opencode2_parts(&shell)[0].1["text"],
        "The following shell command was executed by the user:\n\nCommand:\necho hi\n\nOutput:\nhi\n"
    );
}

/// The adapter names one part for every unit the runner counts in a message a Claude Code
/// session's reads serve, keyed by position as the runner keys it, never by a block's id.
#[test]
fn anthropic_parts_are_keyed_by_position_as_the_runner_counts_them() {
    let rows = [
        (
            json!({"role": "assistant", "content": [{"type": "text", "text": "a"},
                {"type": "tool_use", "id": "toolu_1", "name": "x", "input": {}}]}),
            vec!["0", "1"],
        ),
        (json!({"role": "user", "content": "plain"}), vec!["0"]),
        (
            json!({"role": "user", "content": [{"type": "tool_result",
                "tool_use_id": "toolu_1", "content": "r"}]}),
            vec!["0"],
        ),
    ];
    for (row, keys) in rows {
        let parts = anthropic_parts(&row);
        let named: Vec<&str> = parts.iter().map(|(key, _)| key.as_str()).collect();
        assert_eq!(named, keys, "{row}");
        assert_eq!(
            cortexkit_role_llm_runner::serializer_profile::top_level_part_count(
                "anthropic-messages",
                &row
            ),
            Ok(parts.len()),
            "{row}"
        );
    }
}

#[test]
fn pi_read_parts_use_journal_order_and_ignore_nested_payloads() {
    let text = json!({"type":"text", "text":"first"});
    let thinking = json!({"type":"thinking", "thinking":"reasoning"});
    let image = json!({"type":"image", "data":"AQID", "mimeType":"image/png"});
    let call = json!({"type":"toolCall", "id":"call-a", "name":"echo",
        "arguments":{"nested":image}});
    let text_ref = json!({"type":"text_ref", "sha256":"0".repeat(64), "byte_size":300_000,
        "head":"first"});
    let rows = [
        (
            json!({"type":"message", "message":{"role":"assistant",
                "content":[thinking, text, call]}}),
            vec![("0", thinking), ("1", text.clone()), ("2", call)],
        ),
        (
            json!({"type":"message", "message":{"role":"toolResult", "toolCallId":"call-a",
                "content":[text, image], "details":{"content":[image]}}}),
            vec![("0", text.clone()), ("1", image)],
        ),
        (
            json!({"type":"message", "message":{"role":"user", "content":""}}),
            vec![("0", json!(""))],
        ),
        (
            json!({"type":"custom_message", "content":text_ref}),
            vec![("0", text_ref)],
        ),
        (
            json!({"type":"custom_message", "content":[text]}),
            vec![("0", text)],
        ),
        (
            json!({"type":"branch_summary", "summary":"Earlier work.\n"}),
            vec![(
                "0",
                json!({"type":"text", "text":"The following is a summary of a branch that this conversation came back from:\n\n<summary>\nEarlier work.\n</summary>"}),
            )],
        ),
        (json!({"type":"branch_summary", "summary":""}), vec![]),
        (
            json!({"type":"message", "message":{"role":"bashExecution", "command":"pwd",
                "output":"/work", "excludeFromContext":true}}),
            vec![],
        ),
    ];
    for (row, expected) in rows {
        let parts = read_parts(Host::Pi, &row);
        let actual: Vec<_> = parts
            .iter()
            .map(|(key, part)| (key.as_str(), part))
            .collect();
        let expected: Vec<_> = expected.iter().map(|(key, part)| (*key, part)).collect();
        assert_eq!(actual, expected, "{row}");
    }
}

#[test]
fn pi_tool_output_pointers_cover_only_the_result_content() {
    let text = json!({"type":"text", "text":"result"});
    let image = json!({"type":"image", "data":"AQID", "mimeType":"image/png"});
    let mut row = json!({"type":"message", "message":{"role":"toolResult", "toolCallId":"call-a",
        "content":[text, image], "details":{"content":[image]}}});
    for (index, expected) in [(0, &text), (1, &image)] {
        let pointer = pi_tool_output_pointer(&row, index).unwrap();
        assert_eq!(pointer, format!("/message/content/{index}"));
        assert_eq!(row.pointer(&pointer), Some(expected));
    }
    assert_eq!(pi_tool_output_pointer(&row, 2), None);

    row["message"]["content"] = json!("result");
    assert_eq!(
        pi_tool_output_pointer(&row, 0).as_deref(),
        Some("/message/content")
    );
    assert_eq!(pi_tool_output_pointer(&row, 1), None);
    row["message"]["role"] = json!("user");
    assert_eq!(pi_tool_output_pointer(&row, 0), None);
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
            // Plan-named readers have no Capability variant either; the reader cases
            // check the runner's description themselves.
            "app_readers",
            "call_identity",
            "held_calls",
            "run_cancel_by_interrupt",
            "head_sender",
            "refresh_relaunch",
            "rich_ui_stamp",
            // Sender stamps on rows are checked by the kit's message-sender cases, which
            // read the runner's description themselves.
            "message_senders"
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
    // The runner serves adopt for heads, and the adapter starts host sessions for it.
    assert!(advertised(groups).contains(&Capability::Adopt));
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
    let session = "output_refs_shared_samples-session";
    for host in [Host::ClaudeCode, Host::Pi] {
        assert_eq!(output_refs_provider(host, session), None);
    }
    if output_refs_provider(Host::OpenCode2, session) == Some(ANTHROPIC_PROVIDER) {
        for (event, data) in model::anthropic_events(&turn, false, false) {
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

/// The compaction plan-change cases' plans are the default plan, tools unchanged, plus a
/// compaction item naming the stand-in provider, and the runner admits both. Their items
/// differ in a member the runner holds fixed for a session's life, so the switch case asks
/// about a change of item rather than a malformed plan. The default plan names no item, so
/// no other case's session is enrolled in compaction.
#[test]
fn compaction_change_plans_add_two_different_items_of_the_stand_in() {
    use thalamus_harness_module::runner::{plan::PlanSpec, GROUPS_OPENCODE2};
    let decode = |plan: &Map<String, Value>| {
        PlanSpec::decode(plan, true, GROUPS_OPENCODE2)
            .unwrap()
            .compaction
    };
    let default = default_plan();
    assert!(decode(default.as_object().unwrap()).is_none());
    let mut items = Vec::new();
    for preset in [COMPACTION_PRESET, COMPACTION_SWITCH_PRESET] {
        let mut plan = compaction_plan(default_plan(), preset).unwrap();
        let item = decode(&plan).expect("the plan names a compaction item");
        assert_eq!(
            (item.provider.as_str(), item.preset.as_str()),
            (COMPACTION_PROVIDER, preset)
        );
        plan.remove("compaction_item");
        assert_eq!(Value::Object(plan), default, "only the item is added");
        items.push(item);
    }
    assert!(items[0].fixed_members_differ(&items[1]));
}

/// The status of tool call `tool_call_id` in OpenCode 2 message `message`, and the message
/// of its error when it failed. A tool call is a `content` item `{type: "tool", id, state}`;
/// a failed one's `state.error` is `{type, message}`.
fn tool_error<'a>(message: &'a Value, tool_call_id: &str) -> Option<(&'a str, Option<&'a str>)> {
    let item = message["content"]
        .as_array()?
        .iter()
        .find(|item| item["type"] == "tool" && item["id"] == tool_call_id)?;
    let state = &item["state"];
    Some((
        state["status"].as_str()?,
        state["error"]["message"].as_str(),
    ))
}

fn opencode2_tool_result(message: &Value, tool_call_id: &str) -> Option<ToolResultObservation> {
    match tool_error(message, tool_call_id)? {
        ("error", Some("not_executed_at_step_limit")) => {
            Some(ToolResultObservation::new(false, "max_steps"))
        }
        ("error", Some("skipped_after_submit")) => {
            Some(ToolResultObservation::new(false, "skipped_after_submit"))
        }
        ("completed" | "error", _) => Some(ToolResultObservation::new(true, "")),
        _ => None,
    }
}

fn pi_not_executed_tool_result(
    message: &Value,
    tool_call_id: &str,
) -> Option<ToolResultObservation> {
    // Pi stores both pre-dispatch refusals and tool execution failures as isError.
    // Only the two exact refusal reasons prove that a call never ran.
    let result = match super::pi::tool_result(message, tool_call_id)? {
        (true, Some("not_executed_at_step_limit")) => {
            ToolResultObservation::new(false, "max_steps")
        }
        (true, Some("skipped_after_submit")) => {
            ToolResultObservation::new(false, "skipped_after_submit")
        }
        _ => ToolResultObservation::new(true, ""),
    };
    Some(result)
}

fn pi_oversized_tool_result(
    message: &Value,
    tool_call_id: &str,
) -> Option<ToolResultLimitObservation> {
    let (true, Some(text)) = super::pi::tool_result(message, tool_call_id)? else {
        return None;
    };
    let outcome: Value = serde_json::from_str(text).ok()?;
    if outcome["outcome"] != "provider_error" || outcome["code"] != "tool_result_too_large" {
        return None;
    }
    let detail = &outcome["detail"];
    Some(ToolResultLimitObservation::new(
        detail["reason"].as_str()?,
        detail["bytes"].as_u64()?,
        detail["limit"].as_u64()?,
        text,
        true,
    ))
}

#[test]
fn pi_native_refusals_do_not_confuse_execution_errors_with_undispatched_calls() {
    let mut row = json!({"type":"message","message":{"role":"toolResult",
        "toolCallId":"sibling","isError":true,"content":[{"type":"text","text":"skipped_after_submit"}]}});
    assert!(pi_not_executed_tool_result(&row, "another-call").is_none());
    for (text, code) in [
        ("skipped_after_submit", "skipped_after_submit"),
        ("not_executed_at_step_limit", "max_steps"),
    ] {
        row["message"]["content"][0]["text"] = json!(text);
        let result = pi_not_executed_tool_result(&row, "sibling").unwrap();
        assert!(!result.executed);
        assert_eq!(result.code, code);
    }
    row["message"]["content"][0]["text"] = json!("tool failed: skipped_after_submit");
    assert!(
        pi_not_executed_tool_result(&row, "sibling")
            .unwrap()
            .executed
    );
    row["message"]["content"][0]["text"] = json!("skipped_after_submit");
    row["message"]["isError"] = json!(false);
    assert!(
        pi_not_executed_tool_result(&row, "sibling")
            .unwrap()
            .executed
    );
}

#[test]
fn pi_native_size_error_reports_the_stored_counts_and_text() {
    let text = concat!(
        r#"{"outcome":"provider_error","code":"tool_result_too_large","#,
        r#""detail":{"reason":"tool_result_too_large","bytes":65537,"limit":65536},"#,
        r#""message":"The tool ran, but its result was discarded. Do not repeat it."}"#
    );
    let mut row = json!({"type":"message","message":{"role":"toolResult","toolCallId":"large",
        "isError":true,"content":[{"type":"text","text":text}]}});
    assert!(pi_oversized_tool_result(&row, "another-call").is_none());
    assert_eq!(
        pi_oversized_tool_result(&row, "large"),
        Some(ToolResultLimitObservation::new(
            "tool_result_too_large",
            65_537,
            65_536,
            text,
            true,
        ))
    );
    row["message"]["isError"] = json!(false);
    assert!(pi_oversized_tool_result(&row, "large").is_none());
}

#[test]
fn structured_submit_skip_is_observed_as_a_never_executed_result() {
    let row = json!({"content":[{"type":"tool","id":"sibling","state":{
        "status":"error","error":{"message":"skipped_after_submit"}
    }}]});
    let result = opencode2_tool_result(&row, "sibling").unwrap();
    assert!(!result.executed);
    assert_eq!(result.code, "skipped_after_submit");
}

/// The top-level parts of an Anthropic Messages message, which a Claude Code session's
/// reads serve, keyed as the runner keys them (the contract's `anthropic-messages`
/// profile): each `content` block by its position, or string content as the one part
/// `0`. A block's own `id` (a `tool_use` id, say) is not its key.
fn anthropic_parts(message: &Value) -> Vec<(String, Value)> {
    match &message["content"] {
        Value::Array(blocks) => blocks
            .iter()
            .enumerate()
            .map(|(index, block)| (index.to_string(), block.clone()))
            .collect(),
        text @ Value::String(_) => vec![("0".to_owned(), text.clone())],
        _ => Vec::new(),
    }
}

fn anthropic_tool_result_block<'a>(message: &'a Value, tool_call_id: &str) -> Option<&'a Value> {
    message["content"]
        .as_array()?
        .iter()
        .find(|block| block["type"] == "tool_result" && block["tool_use_id"] == tool_call_id)
}

/// Whether the `tool_result` block answering call `tool_call_id` is an error, and its
/// text: a string `content`, or the combined text of its blocks.
fn anthropic_tool_result(message: &Value, tool_call_id: &str) -> Option<(bool, String)> {
    let block = anthropic_tool_result_block(message, tool_call_id)?;
    let text = match &block["content"] {
        Value::String(text) => text.clone(),
        blocks => blocks
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|block| block["text"].as_str())
            .collect(),
    };
    Some((block["is_error"] == true, text))
}

fn claude_code_tool_result(message: &Value, tool_call_id: &str) -> Option<ToolResultObservation> {
    let block = anthropic_tool_result_block(message, tool_call_id)?;
    // A native refusal has one reason, not arbitrary tool output that happens to
    // contain that reason. Claude Code stores it as a string or a single text block.
    let reason = match &block["content"] {
        Value::Array(parts) => match parts.as_slice() {
            [part] if part["type"] == "text" => part["text"].as_str(),
            _ => None,
        },
        content => content.as_str(),
    };
    Some(match (block["is_error"] == true, reason) {
        (true, Some("not_executed_at_step_limit")) => {
            ToolResultObservation::new(false, "max_steps")
        }
        (true, Some("skipped_after_submit")) => {
            ToolResultObservation::new(false, "skipped_after_submit")
        }
        _ => ToolResultObservation::new(true, ""),
    })
}

#[test]
fn claude_code_observes_only_exact_native_tool_refusals_as_never_executed() {
    for (is_error, content, expected) in [
        (true, json!("skipped_after_submit"), "skipped_after_submit"),
        (
            true,
            json!([{"type":"text","text":"skipped_after_submit"}]),
            "skipped_after_submit",
        ),
        (true, json!("not_executed_at_step_limit"), "max_steps"),
        (false, json!("skipped_after_submit"), ""),
        (true, json!("Tool error: skipped_after_submit"), ""),
        (
            true,
            json!([{"type":"image","text":"skipped_after_submit"}]),
            "",
        ),
        (
            true,
            json!([{"type":"text","text":"skipped_"},{"type":"text","text":"after_submit"}]),
            "",
        ),
    ] {
        let message = json!({"role":"user","content":[{
            "type":"tool_result","tool_use_id":"sibling","is_error":is_error,"content":content
        }]});
        let result = claude_code_tool_result(&message, "sibling").unwrap();
        assert_eq!(result.code, expected, "{message}");
        assert_eq!(result.executed, expected.is_empty(), "{message}");
        assert!(claude_code_tool_result(&message, "other-call").is_none());
    }
}
