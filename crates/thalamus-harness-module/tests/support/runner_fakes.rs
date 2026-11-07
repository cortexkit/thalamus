//! In-memory doubles for the `llm-runner/v1` surface's tests: a private host that keeps
//! OpenCode 1 shaped message rows and records deliveries in the real receipt ledger, and
//! a tool-provider factory that answers `tool.catalog` from the plan's own composition.
//!
//! Included by the crate's unit tests (`use crate as hm;`) and by the integration tests
//! (`use thalamus_harness_module as hm;`), so it names the module only through `hm`.
#![allow(dead_code)]
use super::hm::{
    management::{OpenModel, SessionScope, SharedLedger},
    native_tools::{OpenedRoute, Outcome, Provider, Registration, Route},
    runner::host::{Host, HostState, Launch, Launched, RunLimitSupport},
};
use async_trait::async_trait;
use serde_json::{json, value::RawValue, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use thalamus_harness::{
    contract::*,
    ledger::{
        DeliveryRequest, HostDeliveryMetadata, LandedEvidence, Receipt, ReceiptState, Timestamp,
    },
    read_surface::{ReadError, Usage},
};

/// Tools as `(name, capability tags)`.
type Tools = Vec<(String, Vec<String>)>;

/// A tool provider that answers every `tool.catalog` with the tools the composition
/// lists for it, so a plan's fetch always agrees with the plan unless a test says
/// otherwise.
#[derive(Default)]
pub struct FakeProvider {
    pub modules: Mutex<BTreeSet<String>>,
    /// Modules whose fetch fails as unavailable.
    pub down: Mutex<BTreeSet<String>>,
    /// Extra tools a module answers beyond its composition entry: `(name, capabilities)`.
    pub extra: Mutex<BTreeMap<String, Tools>>,
    /// System text per module; a module without one answers an empty text.
    pub texts: Mutex<BTreeMap<String, String>>,
    pub require_mc_text_tools: Mutex<bool>,
    /// The last composition seen, used for fetches that carry none (the host's own).
    pub composition: Mutex<Option<Value>>,
    pub requests: Mutex<Vec<(String, Value)>>,
    pub commands: Mutex<BTreeMap<String, Value>>,
    pub command_replies: Mutex<BTreeMap<String, Value>>,
    /// Model-facing replies keyed by the provider module and native tool name.
    pub tool_replies: Mutex<BTreeMap<(String, String), Value>>,
    /// Per module and tool, the result format its catalog entry declares
    /// (`tool-result/v1` lets the tool hold a call).
    pub result_formats: Mutex<BTreeMap<(String, String), String>>,
    /// While set, a tool call answered from `tool_replies` waits for a permit, so a test
    /// can act while the call runs.
    pub tool_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    pub command_delay_ms: Mutex<u64>,
    pub command_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    pub command_open_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    pub invocation_log: Mutex<Option<std::path::PathBuf>>,
    pub pull_gates: Mutex<BTreeMap<String, Arc<tokio::sync::Semaphore>>>,
    pub late: Mutex<Vec<Value>>,
    pub opened: Mutex<Vec<(String, Option<String>, SessionScope)>>,
    /// Every project root a session's tools were asked to be served for.
    /// Per module, a tool its default variant leaves out: a request naming no `preset`
    /// is served without it, as a real provider serves a preset-less request its default
    /// variant (`tool-provider/v1` §3).
    pub default_variant_drops: Mutex<BTreeMap<String, String>>,
    /// Per module, the rich UI stamp its system-text answer declares
    /// (`system_text.rich_ui`, tool-provider §3).
    pub rich_ui: Mutex<BTreeMap<String, Value>>,
    /// Modules whose manifest declares `system-text-default/v1`.
    pub system_text_default: Mutex<BTreeSet<String>>,
    /// Per module, a suffix on its catalog digest: a provider whose digest covers the
    /// composition moves it for a plan change that leaves every tool definition alone.
    pub catalog_salt: Mutex<BTreeMap<String, String>>,
    /// While set, requests and route opens are answered but not kept in `requests` and
    /// `opened`, so a long measurement's memory counts the runner, not this log.
    pub unrecorded: std::sync::atomic::AtomicBool,
    /// The execution modes the daemon's catalog declares, as `(module, tool, mode)`.
    pub execution_modes: Mutex<Vec<(String, String, subc_protocol::manifest::ExecutionMode)>>,
    /// How many more catalog reads of the execution modes fail, as an unreachable daemon
    /// would make them.
    pub execution_modes_failing: std::sync::atomic::AtomicUsize,
}

impl FakeProvider {
    pub fn with_modules(modules: &[&str]) -> Arc<Self> {
        let provider = Self::default();
        *provider.modules.lock().unwrap() = modules.iter().map(|m| (*m).to_owned()).collect();
        Arc::new(provider)
    }
    /// The tools the provider answers for `module`, in catalog order.
    pub fn tools(&self, module: &str, composition: Option<&Value>) -> Tools {
        let remembered = self.composition.lock().unwrap().clone();
        let composition = composition.cloned().or(remembered).unwrap_or(Value::Null);
        let mut tools: Tools = composition["providers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|p| p["provider"] == module)
            .flat_map(|p| p["tools"].as_array().cloned().unwrap_or_default())
            .map(|t| {
                (
                    t["name"].as_str().unwrap().to_owned(),
                    t["capabilities"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|c| c.as_str().unwrap().to_owned())
                        .collect(),
                )
            })
            .collect();
        tools.extend(
            self.extra
                .lock()
                .unwrap()
                .get(module)
                .cloned()
                .unwrap_or_default(),
        );
        tools
    }
}

/// The `system_text` item a catalog request carries, as JSON, or `None` for a tool request.
///
/// A real provider serves a system-text item only to a request that asks for one
/// (`tool-provider/v1` §3), and a preset-less tool item is exactly such a request, so the
/// fake must tell the two apart by the member rather than answer both the same way.
fn system_text_request(arguments: &Value) -> Option<Value> {
    arguments.get("system_text").cloned()
}

struct FakeRoute {
    module: String,
    provider: Arc<FakeProvider>,
}

fn digest(value: &Value) -> String {
    cortexkit_role_tool_provider::catalog::composition_digest(value).unwrap()
}

#[async_trait]
impl Route for FakeRoute {
    async fn request(&self, body: Value, _timeout: Duration) -> Result<Value, Outcome> {
        if !self
            .provider
            .unrecorded
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            self.provider
                .requests
                .lock()
                .unwrap()
                .push((self.module.clone(), body.clone()));
        }
        if self.provider.down.lock().unwrap().contains(&self.module) {
            return Err(Outcome::ProviderUnavailable {
                provider: self.module.clone(),
                message: "down".into(),
            });
        }
        let arguments = &body["arguments"];
        if body["name"] == "user_command.invoke" {
            if let Some(path) = self.provider.invocation_log.lock().unwrap().as_ref() {
                use std::io::Write;
                let mut file = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .unwrap();
                writeln!(file, "{body}").unwrap();
                file.sync_all().unwrap();
            }
            let gate = self.provider.command_gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                let _permit = gate.acquire().await.unwrap();
            }
            let delay = *self.provider.command_delay_ms.lock().unwrap();
            tokio::time::sleep(Duration::from_millis(delay)).await;
            return Ok(self
                .provider
                .command_replies
                .lock()
                .unwrap()
                .get(arguments["command"].as_str().unwrap())
                .cloned()
                .unwrap_or_else(|| json!({"state":"done","text":"private reply"})));
        }
        if body["name"] == "late_results" {
            let gate = self
                .provider
                .pull_gates
                .lock()
                .unwrap()
                .get(&self.module)
                .cloned();
            if let Some(gate) = gate {
                let _permit = gate.acquire().await.unwrap();
            }
            let entries = self.provider.late.lock().unwrap();
            let since = arguments["since"]["seq"].as_u64().unwrap_or(0) as usize;
            let limit = arguments["limit"].as_u64().unwrap_or(100) as usize;
            let page: Vec<_> = entries.iter().skip(since).take(limit).cloned().collect();
            let next = since + page.len();
            return Ok(json!({"entries":page,
                "cursor":{"provider_incarnation":"fake","seq":next},"more":next<entries.len()}));
        }
        if let Some(reply) = body["name"].as_str().and_then(|name| {
            self.provider
                .tool_replies
                .lock()
                .unwrap()
                .get(&(self.module.clone(), name.to_owned()))
                .cloned()
        }) {
            let gate = self.provider.tool_gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                let _permit = gate.acquire().await.unwrap();
            }
            return Ok(reply);
        }
        let composition = arguments.get("composition").cloned();
        if let Some(composition) = &composition {
            *self.provider.composition.lock().unwrap() = Some(composition.clone());
        }
        let mut tools = self.provider.tools(&self.module, composition.as_ref());
        if arguments.get("preset").is_none() {
            if let Some(dropped) = self
                .provider
                .default_variant_drops
                .lock()
                .unwrap()
                .get(&self.module)
            {
                tools.retain(|(name, _)| name != dropped);
            }
        }
        let salt = (self.provider.catalog_salt.lock().unwrap())
            .get(&self.module)
            .cloned()
            .unwrap_or_default();
        let mut answer = json!({"generation": "fake",
            "catalog_digest": format!("catalog-{}{salt}", self.module)});
        if let Some(commands) = self.provider.commands.lock().unwrap().get(&self.module) {
            answer["user_commands"] = commands.clone();
        }
        if let Some(composition) = &composition {
            answer["composition_digest"] = json!(digest(composition));
        }
        if let Some(item) = system_text_request(arguments) {
            if self.module == "magic-context"
                && *self.provider.require_mc_text_tools.lock().unwrap()
            {
                if let Some(missing) = ["ctx_expand", "ctx_search", "ctx_note"]
                    .iter()
                    .find(|name| !tools.iter().any(|(tool, _)| tool == **name))
                {
                    return Err(Outcome::ProviderError {
                        code: "invalid_request".into(),
                        message: format!("no shipped text describes a session without {missing}"),
                        detail: json!({"field":"system_text"}),
                    });
                }
            }
            let text = self
                .provider
                .texts
                .lock()
                .unwrap()
                .get(&self.module)
                .cloned()
                .unwrap_or_default();
            // A real provider serves its tools in the same reply, and the text's
            // `tool_names` are exactly those tools; prefrontal-core builds its answer
            // that way.
            let mut names: Vec<String> = tools.iter().map(|(n, _)| n.clone()).collect();
            names.sort();
            answer["system_text"] = json!({
                "text": text,
                // The answer is a pure function of what the request named, as a real
                // provider's is: a system-text request that named no preset and one that
                // named a different preset get different digests.
                "item_digest": cortexkit_role_tool_provider::catalog::system_text_digest(&format!(
                    "{text}\u{1f}{item}"
                )),
                "preflight_digest": format!("preflight-{}", self.module),
                "composition_digest": answer["composition_digest"],
                "tool_names": names,
            });
            if let Some(stamp) = self.provider.rich_ui.lock().unwrap().get(&self.module) {
                answer["system_text"]["rich_ui"] = stamp.clone();
            }
        }
        {
            let formats = self.provider.result_formats.lock().unwrap().clone();
            answer["tools"] = tools
                .iter()
                .map(|(name, capabilities)| {
                    let mut tool = json!({
                        "name": name,
                        "schema_digest": "a".repeat(64),
                        "semantics": 1,
                        "capabilities": capabilities,
                        "description": format!("{name} from {}", self.module),
                        "input_schema": {"type": "object", "properties": {}},
                    });
                    if let Some(format) = formats.get(&(self.module.clone(), name.clone())) {
                        tool["result_format"] = json!(format);
                    }
                    tool
                })
                .collect();
        }
        Ok(answer)
    }
    async fn close(&self) {}
}

pub struct ProviderHandle(pub Arc<FakeProvider>);

#[async_trait]
impl Provider for ProviderHandle {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(self.0.modules.lock().unwrap().iter().cloned().collect())
    }
    async fn system_text_default_modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(self
            .0
            .system_text_default
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect())
    }
    async fn execution_modes(
        &self,
    ) -> Result<Vec<(String, String, subc_protocol::manifest::ExecutionMode)>, Outcome> {
        use std::sync::atomic::Ordering;
        let failing = &self.0.execution_modes_failing;
        let left = failing.load(Ordering::SeqCst);
        if left > 0
            && failing
                .compare_exchange(left, left - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            return Err(Outcome::ProviderError {
                code: "daemon_unreachable".into(),
                message: "the daemon's catalog could not be read".into(),
                detail: serde_json::Value::Null,
            });
        }
        Ok(self.0.execution_modes.lock().unwrap().clone())
    }
    async fn open(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        let scope = scope.ok_or(Outcome::SessionScopeMissing)?;
        if !self.0.unrecorded.load(std::sync::atomic::Ordering::Relaxed) {
            self.0.opened.lock().unwrap().push((
                module_id.into(),
                bind.map(|bind| bind.session.clone()),
                scope.clone(),
            ));
        }
        if bind.is_some() {
            let gate = self.0.command_open_gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                let _permit = gate.acquire().await.unwrap();
            }
        }
        let (_tx, pushes) = tokio::sync::mpsc::channel(1);
        Ok(OpenedRoute {
            route: Arc::new(FakeRoute {
                module: module_id.to_owned(),
                provider: self.0.clone(),
            }),
            pushes,
        })
    }
}

/// One private host session.
#[derive(Default)]
pub struct FakeSession {
    pub native: String,
    pub rows: Vec<String>,
    pub pending_user_rows: Vec<String>,
    /// Complete user rows whose visible copy still lacks its parts, as OpenCode shows a
    /// user message between writing it and writing its parts.
    pub unfinished_user_rows: Vec<String>,
    pub busy: bool,
    pub ended: bool,
    pub deleted: bool,
    pub interrupts: u32,
    /// Fake model steps explicitly begun or answered, not native prompt handoffs.
    pub model_requests: usize,
    /// Native compaction markers the runner stored, as message pairs.
    pub markers: Vec<Vec<Value>>,
    /// The model this host runs prompts with; OpenCode records it, with the agent, on
    /// every user message.
    pub model: Option<OpenModel>,
}

/// The bytes [`FakeHost::reencode_images`] saves in place of a sent image.
pub const RESIZED_IMAGE: &[u8] = b"resized image";

/// A private host. A prompt landing at idle starts a turn that stays busy until the
/// test answers it with [`FakeHost::answer`]; a steer lands at once; a queued prompt
/// waits in the ledger while a turn runs.
pub struct FakeHost {
    /// Handed prompts the host holds to run later without having stored them, as OpenCode
    /// 2 parks prompts in a session's inbox; `withdraw_unstored` removes them.
    pub parked: Mutex<BTreeSet<String>>,
    /// While set, `withdraw_unstored` fails as a host that can't be asked would.
    pub fail_withdraw: Mutex<bool>,
    pub private_root: Mutex<Option<std::path::PathBuf>>,
    pub held: Mutex<Vec<cortexkit_role_llm_runner::run::HeldCall>>,
    pub files: Mutex<Option<Arc<dyn thalamus_harness_opencode::runner::PromptFiles>>>,
    /// Save every sent image as `RESIZED_IMAGE` in JPEG, as OpenCode does with an image
    /// over its size limits.
    pub reencode_images: Mutex<bool>,
    pub input: Mutex<cortexkit_role_llm_runner::read::HeadInput>,
    /// How many times the runner asked this host for a model's input facts.
    pub input_reads: std::sync::atomic::AtomicUsize,
    pub fail_next_delete: Mutex<bool>,
    pub relaunch_delay: Mutex<std::time::Duration>,
    pub relaunching: std::sync::atomic::AtomicUsize,
    pub peak_relaunching: std::sync::atomic::AtomicUsize,
    pub relaunch_started: tokio::sync::Notify,
    pub relaunch_order: Mutex<Vec<String>>,
    pub ledger: SharedLedger,
    pub provider: Option<Arc<FakeProvider>>,
    pub sessions: Mutex<BTreeMap<String, FakeSession>>,
    /// Session id per manager key: which host session each runner lineage holds.
    pub keys: Mutex<BTreeMap<String, String>>,
    pub launches: Mutex<Vec<Launch>>,
    /// The reply the next launch refuses with, if any.
    pub refuse: Mutex<Option<Value>>,
    pub fail_next_rows: Mutex<Option<ReadError>>,
    pub refuse_delete: Mutex<bool>,
    pub history_reads: std::sync::atomic::AtomicUsize,
    pub point_reads: std::sync::atomic::AtomicUsize,
    /// Pause one point read so a test can finish the native handoff before it answers.
    pub pause_next_message: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    pub pause_next_newest: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    pub pause_next_relaunch: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    pub pause_next_stop: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    pub pause_next_ceiling: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    pub fail_marker: std::sync::atomic::AtomicBool,
    pub next: Mutex<u64>,
    pub defer_next_landing: Mutex<bool>,
    pub defer_next_user_write: Mutex<bool>,
    /// Leave the next handoff at `handed_to_host`, as a native POST still in flight
    /// leaves it: the prompt is written, its landing not yet confirmed.
    pub hold_next_handoff: Mutex<bool>,
    /// Show the next delivered user row without its parts until
    /// [`FakeHost::finish_user_rows`].
    pub half_write_next_user_row: Mutex<bool>,
    /// The run limits this fake host enforces: the output-token cap, the step limit and
    /// no tools. A test can take them away to check that limits the host can't enforce
    /// are refused.
    pub run_limits: Mutex<RunLimitSupport>,
    /// Providers this host would refuse a prompt for, as OpenCode does for one its
    /// config doesn't enable.
    pub unserved_providers: Mutex<Vec<String>>,
    /// A prompt this host refused before its first model step, as OpenCode does for a
    /// model it doesn't know.
    pub refused: Mutex<Option<(String, Value)>>,
    pub ceiling: Mutex<Option<cortexkit_role_llm_runner::errors::ContextCeilingDetail>>,
    /// The model the host runs a launch with when the launch names none, as a private
    /// host's configured default would; `None` models a host with no default.
    pub default_model: Mutex<Option<OpenModel>>,
    /// The window and output limit the host reports for any model; `None` models a
    /// host that knows no window.
    pub limits: Mutex<Option<(u64, Option<u64>)>>,
}

impl FakeHost {
    pub fn new(ledger: SharedLedger, provider: Option<Arc<FakeProvider>>) -> Arc<Self> {
        Arc::new(Self {
            parked: Mutex::new(BTreeSet::new()),
            fail_withdraw: Mutex::new(false),
            private_root: Mutex::new(None),
            held: Mutex::new(Vec::new()),
            files: Mutex::new(None),
            reencode_images: Mutex::new(false),
            input: Mutex::new(cortexkit_role_llm_runner::read::HeadInput::new("unknown")),
            input_reads: std::sync::atomic::AtomicUsize::new(0),
            fail_next_delete: Mutex::new(false),
            relaunch_delay: Mutex::default(),
            relaunching: std::sync::atomic::AtomicUsize::new(0),
            peak_relaunching: std::sync::atomic::AtomicUsize::new(0),
            relaunch_started: tokio::sync::Notify::new(),
            relaunch_order: Mutex::default(),
            ledger,
            provider,
            sessions: Mutex::default(),
            keys: Mutex::default(),
            launches: Mutex::default(),
            refuse: Mutex::default(),
            fail_next_rows: Mutex::default(),
            refuse_delete: Mutex::new(false),
            history_reads: std::sync::atomic::AtomicUsize::new(0),
            point_reads: std::sync::atomic::AtomicUsize::new(0),
            pause_next_message: Mutex::new(None),
            pause_next_newest: Mutex::new(None),
            pause_next_relaunch: Mutex::new(None),
            pause_next_stop: Mutex::new(None),
            pause_next_ceiling: Mutex::new(None),
            fail_marker: std::sync::atomic::AtomicBool::new(false),
            next: Mutex::new(0),
            defer_next_landing: Mutex::new(false),
            defer_next_user_write: Mutex::new(false),
            hold_next_handoff: Mutex::new(false),
            half_write_next_user_row: Mutex::new(false),
            run_limits: Mutex::new(RunLimitSupport {
                no_tools: true,
                max_output_tokens: true,
                max_steps: true,
            }),
            unserved_providers: Mutex::new(Vec::new()),
            refused: Mutex::new(None),
            ceiling: Mutex::new(None),
            default_model: Mutex::new(None),
            limits: Mutex::new(None),
        })
    }
    fn tick(&self) -> u64 {
        let mut next = self.next.lock().unwrap();
        *next += 1;
        *next
    }
    /// The only live session's id; tests here hold one session at a time.
    pub fn only(&self) -> String {
        self.sessions
            .lock()
            .unwrap()
            .keys()
            .max_by_key(|id| {
                id.rsplit('-')
                    .next()
                    .and_then(|number| number.parse::<u64>().ok())
                    .unwrap_or(0)
            })
            .cloned()
            .unwrap()
    }
    /// Read the only live session. The lock is taken once, so `f` must not call back
    /// into the host.
    pub fn session<T>(&self, f: impl FnOnce(&FakeSession) -> T) -> T {
        let id = self.only();
        f(&self.sessions.lock().unwrap()[&id])
    }
    /// Append a host row exactly as given, as if the host stored it on its own.
    pub fn push_raw(&self, row: &str) {
        let id = self.only();
        self.sessions
            .lock()
            .unwrap()
            .get_mut(&id)
            .unwrap()
            .rows
            .push(row.to_owned());
    }
    /// Write the parts of every half-written user row, in place.
    pub fn finish_user_rows(&self) {
        let id = self.only();
        let mut sessions = self.sessions.lock().unwrap();
        let s = sessions.get_mut(&id).unwrap();
        for full in std::mem::take(&mut s.unfinished_user_rows) {
            let mid = serde_json::from_str::<Value>(&full).unwrap()["info"]["id"].clone();
            let row = s
                .rows
                .iter_mut()
                .find(|r| serde_json::from_str::<Value>(r).unwrap()["info"]["id"] == mid)
                .unwrap();
            *row = full;
        }
    }
    /// End the running turn with an assistant answer, optionally with a provider-
    /// executed tool call so the final fixture does not require another model step.
    pub fn answer(&self, session: &str, text: &str, tool_call: Option<&str>) {
        let n = self.tick();
        let mut sessions = self.sessions.lock().unwrap();
        let s = sessions.get_mut(session).unwrap();
        s.model_requests += 1;
        let parent = last_user(&s.rows);
        let mut parts = vec![json!({"id": format!("prt_{n}a"), "type": "text", "text": text})];
        if let Some(call) = tool_call {
            parts.push(json!({"id": format!("prt_{n}b"), "type": "tool", "callID": call, "tool": "read", "metadata": {"providerExecuted": true}, "state": {"status": "completed", "input": {"filePath": "/x"}, "output": "ok"}}));
        }
        s.rows.push(
            json!({"info": {"id": format!("msg_{n:04}"), "sessionID": s.native, "role": "assistant", "parentID": parent, "finish": "stop", "path": {"cwd": "/project", "root": "/project"}, "time": {"created": n, "completed": n}}, "parts": parts})
                .to_string(),
        );
        s.busy = false;
    }
}

fn last_user(rows: &[String]) -> Value {
    rows.iter()
        .rev()
        .map(|r| serde_json::from_str::<Value>(r).unwrap())
        .find(|r| r["info"]["role"] == "user")
        .map(|r| r["info"]["id"].clone())
        .unwrap_or(Value::Null)
}

#[async_trait]
impl Host for FakeHost {
    async fn held_calls(&self, _key: &str) -> Vec<cortexkit_role_llm_runner::run::HeldCall> {
        self.held.lock().unwrap().clone()
    }
    async fn model_input(
        &self,
        _key: &str,
        _session: &SessionId,
        _model: &OpenModel,
    ) -> Result<cortexkit_role_llm_runner::read::HeadInput, super::hm::Error> {
        self.input_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(self.input.lock().unwrap().clone())
    }
    fn run_limit_support(&self) -> RunLimitSupport {
        *self.run_limits.lock().unwrap()
    }
    async fn refused_prompt(&self, _key: &str, _session: &SessionId) -> Option<(String, Value)> {
        self.refused.lock().unwrap().clone()
    }
    fn serves_provider(&self, provider: &str) -> bool {
        !self
            .unserved_providers
            .lock()
            .unwrap()
            .iter()
            .any(|name| name == provider)
    }
    async fn context_ceiling(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Option<cortexkit_role_llm_runner::errors::ContextCeilingDetail> {
        let pause = self.pause_next_ceiling.lock().unwrap().take();
        if let Some((entered, released)) = pause {
            let _ = entered.send(());
            let _ = released.await;
        }
        self.ceiling.lock().unwrap().clone()
    }
    async fn launch(
        &self,
        key: &str,
        launch: &Launch,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value> {
        if launch.native_id.is_some() {
            self.relaunch_order
                .lock()
                .unwrap()
                .push(launch.session_ref.clone());
            let pause = self.pause_next_relaunch.lock().unwrap().take();
            if let Some((entered, released)) = pause {
                let _ = entered.send(());
                let _ = released.await;
            }
        }
        let delay = *self.relaunch_delay.lock().unwrap();
        if launch.native_id.is_some() && !delay.is_zero() {
            use std::sync::atomic::Ordering;
            struct Starting<'a>(&'a std::sync::atomic::AtomicUsize);
            impl Drop for Starting<'_> {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::SeqCst);
                }
            }
            let _starting = Starting(&self.relaunching);
            let active = self.relaunching.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak_relaunching.fetch_max(active, Ordering::SeqCst);
            self.relaunch_started.notify_waiters();
            tokio::time::sleep(delay).await;
        }
        if let Some(refusal) = self.refuse.lock().unwrap().take() {
            return Err(refusal);
        }
        self.launches.lock().unwrap().push(launch.clone());
        let n = self.tick();
        let id = format!("session:fake-{n}");
        let native = launch
            .native_id
            .as_ref()
            .map(|n| n.0.clone())
            .unwrap_or_else(|| format!("ses_fake{n}"));
        let host_id = if let Some(root) = self.private_root.lock().unwrap().as_ref() {
            let name = format!("launch-{native}");
            let data = root.join(&name).join("data/opencode");
            std::fs::create_dir_all(&data).unwrap();
            std::fs::write(data.join("opencode.db"), b"fake OpenCode database").unwrap();
            name
        } else {
            format!("host-{n}")
        };
        let model = launch
            .model
            .clone()
            .or_else(|| self.default_model.lock().unwrap().clone());
        {
            let mut sessions = self.sessions.lock().unwrap();
            // A relaunch resumes the same native history in a new host session.
            let rows = sessions
                .iter()
                .filter(|(_, s)| s.native == native)
                .max_by_key(|(id, _)| {
                    id.rsplit('-')
                        .next()
                        .and_then(|number| number.parse::<u64>().ok())
                        .unwrap_or(0)
                })
                .map(|(_, s)| s.rows.clone())
                .unwrap_or_default();
            sessions.insert(
                id.clone(),
                FakeSession {
                    native: native.clone(),
                    rows,
                    model: model.clone(),
                    ..FakeSession::default()
                },
            );
        }
        self.keys.lock().unwrap().insert(key.to_owned(), id.clone());
        let registrations = launch
            .selections
            .iter()
            .map(|selection| {
                let module = selection.module_id.clone();
                let offered: Vec<String> = self
                    .provider
                    .as_ref()
                    .map(|p| p.tools(&module, None).into_iter().map(|(n, _)| n).collect())
                    .unwrap_or_default();
                // As the real native-tool lane does: a selection that names its tools
                // registers only those, and reports the named ones the provider lacks.
                let (names, dropped) = match &selection.allow {
                    super::hm::native_tools::Allow::Names(allow) => (
                        offered
                            .into_iter()
                            .filter(|n| allow.contains(n))
                            .collect::<Vec<_>>(),
                        allow.clone(),
                    ),
                    super::hm::native_tools::Allow::All(_) => (offered, Vec::new()),
                };
                let dropped: Vec<String> =
                    dropped.into_iter().filter(|n| !names.contains(n)).collect();
                Registration {
                    module_id: module,
                    preset: selection.preset.clone(),
                    names,
                    dropped,
                }
            })
            .collect();
        Ok(Launched {
            model,
            content: None,
            session: SessionHandle {
                id: SessionId(id),
                host: HostHandle {
                    id: HostId(host_id),
                    harness: HarnessIdentity::Opencode,
                },
                native_id: NativeSessionId(native),
            },
            registrations,
        })
    }

    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError> {
        if self.keys.lock().unwrap().get(key) != Some(&request.session.0) {
            return Err(DeliverError::NotAdmitted);
        }
        let now = Timestamp(self.tick());
        let id = request.delivery_id.clone();
        let receipt = self
            .ledger
            .lock()
            .unwrap()
            .accept(request.clone(), now)
            .map_err(|_| DeliverError::TransportUnavailable)?
            .receipt;
        if receipt.state != ReceiptState::Accepted {
            return Ok(receipt);
        }
        let n = self.tick();
        let mut sessions = self.sessions.lock().unwrap();
        let s = sessions
            .get_mut(&request.session.0)
            .ok_or(DeliverError::SessionGone)?;
        if s.ended {
            return Err(DeliverError::SessionGone);
        }
        if request.class == DeliveryClass::Queue && s.busy {
            return Ok(receipt);
        }
        let metadata = receipt
            .host_metadata
            .clone()
            .unwrap_or_else(|| HostDeliveryMetadata {
                encoding: "fake".into(),
                message_id: MessageId(format!("msg_{n:04}")),
                part_id: format!("prt_{n}"),
            });
        let message = metadata.message_id.clone();
        let mut ledger = self.ledger.lock().unwrap();
        ledger.bind_host_metadata(&id, metadata.clone()).unwrap();
        ledger
            .transition(&id, ReceiptState::HandedToHost, now)
            .unwrap();
        let outcome = if std::mem::take(&mut *self.defer_next_landing.lock().unwrap()) {
            ReceiptState::OutcomeUnknown
        } else {
            ReceiptState::Landed {
                via: LandedVia::Native,
                evidence: LandedEvidence::HostHistory {
                    message_id: message.clone(),
                },
            }
        };
        let landed = if std::mem::take(&mut *self.hold_next_handoff.lock().unwrap()) {
            ledger.record(&id).unwrap().unwrap()
        } else {
            ledger.transition(&id, outcome, now).unwrap()
        };
        let mut row = json!({"info": {"id": message.0, "sessionID": s.native, "role": "user", "time": {"created": n}}, "parts": [{"id": metadata.part_id, "messageID":message.0, "sessionID":s.native, "type": "text", "text": request.text}]});
        if request.origin == DeliveryOrigin::SystemNotice {
            row["parts"][0]["synthetic"] = json!(true);
        }
        let files = self
            .files
            .lock()
            .unwrap()
            .as_ref()
            .map(|files| files.files(&id.0))
            .transpose()
            .map_err(|_| DeliverError::TransportUnavailable)?
            .unwrap_or_default();
        let reencode = *self.reencode_images.lock().unwrap();
        for (index, mut file) in files.into_iter().enumerate() {
            if reencode
                && file["mime"]
                    .as_str()
                    .is_some_and(|m| m.starts_with("image/"))
            {
                use base64::Engine;
                file["mime"] = json!("image/jpeg");
                file["url"] = json!(format!(
                    "data:image/jpeg;base64,{}",
                    base64::engine::general_purpose::STANDARD.encode(RESIZED_IMAGE)
                ));
            }
            file["id"] = json!(format!("prt_{n}_file_{index}"));
            file["messageID"] = json!(message.0);
            file["sessionID"] = json!(s.native);
            row["parts"].as_array_mut().unwrap().push(file);
        }
        if let Some(model) = &s.model {
            row["info"]["agent"] = json!("build");
            row["info"]["model"] = json!({"providerID": model.provider, "modelID": model.id});
        }
        if std::mem::take(&mut *self.half_write_next_user_row.lock().unwrap()) {
            let mut visible = row.clone();
            visible["parts"] = json!([]);
            s.unfinished_user_rows.push(row.to_string());
            s.rows.push(visible.to_string());
            s.busy |= request.origin != DeliveryOrigin::SystemNotice;
            return Ok(landed);
        }
        let row = row.to_string();
        if std::mem::take(&mut *self.defer_next_user_write.lock().unwrap()) {
            s.pending_user_rows.push(row);
        } else {
            s.rows.push(row);
        }
        s.busy |= request.origin != DeliveryOrigin::SystemNotice;
        Ok(landed)
    }

    async fn prepare_ids(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        if self.keys.lock().unwrap().get(key) != Some(&request.session.0) {
            return Err(DeliverError::NotAdmitted);
        }
        let n = self.tick();
        let mut ledger = self.ledger.lock().unwrap();
        let receipt = ledger
            .accept(request, Timestamp(n))
            .map_err(|_| DeliverError::TransportUnavailable)?
            .receipt;
        if receipt.host_metadata.is_some() || receipt.state != ReceiptState::Accepted {
            return Ok(receipt);
        }
        ledger
            .bind_host_metadata(
                &receipt.request.delivery_id,
                HostDeliveryMetadata {
                    encoding: "fake".into(),
                    message_id: MessageId(format!("msg_{n:04}")),
                    part_id: format!("prt_{n}"),
                },
            )
            .map_err(|_| DeliverError::TransportUnavailable)
    }

    async fn interrupt(&self, _key: &str, session: &SessionId) -> Result<(), InterruptError> {
        let n = self.tick();
        let mut sessions = self.sessions.lock().unwrap();
        let s = sessions
            .get_mut(&session.0)
            .ok_or(InterruptError::SessionGone)?;
        s.interrupts += 1;
        if s.busy {
            let parent = last_user(&s.rows);
            s.rows.push(
                json!({"info": {"id": format!("msg_{n:04}"), "sessionID": s.native, "role": "assistant", "parentID": parent, "error": {"name": "MessageAbortedError", "data": {"message": "aborted"}}, "time": {"created": n, "completed": n}}, "parts": []})
                    .to_string(),
            );
            s.busy = false;
        }
        Ok(())
    }

    async fn newest(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<Vec<Box<RawValue>>, ReadError> {
        self.history_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let pause = self.pause_next_newest.lock().unwrap().take();
        if let Some((entered, released)) = pause {
            let _ = entered.send(());
            let _ = released.await;
        }
        if let Some(error) = self.fail_next_rows.lock().unwrap().take() {
            return Err(error);
        }
        if self.keys.lock().unwrap().get(key) != Some(&session.0) {
            return Err(ReadError::NotAdmitted);
        }
        let sessions = self.sessions.lock().unwrap();
        let s = sessions.get(&session.0).ok_or(ReadError::NotAdmitted)?;
        Ok(s.rows
            .iter()
            .skip(s.rows.len().saturating_sub(2))
            .map(|r| RawValue::from_string(r.clone()).unwrap())
            .collect())
    }

    async fn history_message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        if self.keys.lock().unwrap().get(key) != Some(&session.0) {
            return Err(ReadError::NotAdmitted);
        }
        let sessions = self.sessions.lock().unwrap();
        let host = sessions.get(&session.0).ok_or(ReadError::NotAdmitted)?;
        Ok(host
            .rows
            .iter()
            .find(|raw| serde_json::from_str::<Value>(raw).unwrap()["info"]["id"] == mid)
            .map(|raw| RawValue::from_string(raw.clone()).unwrap()))
    }

    async fn history_page(
        &self,
        key: &str,
        session: &SessionId,
        before: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<Box<RawValue>>, bool), ReadError> {
        self.history_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.keys.lock().unwrap().get(key) != Some(&session.0) {
            return Err(ReadError::NotAdmitted);
        }
        let sessions = self.sessions.lock().unwrap();
        let host = sessions.get(&session.0).ok_or(ReadError::NotAdmitted)?;
        let stop = match before {
            Some(cursor) => {
                use base64::Engine as _;
                let position = base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(cursor)
                    .ok()
                    .and_then(|raw| serde_json::from_slice::<Value>(&raw).ok());
                if let Some(position) =
                    position.filter(|value| value["time"].is_u64() && value["id"].is_string())
                {
                    let bound = (
                        position["time"].as_u64().unwrap(),
                        position["id"].as_str().unwrap(),
                    );
                    host.rows
                        .iter()
                        .position(|raw| {
                            let row: Value = serde_json::from_str(raw).unwrap();
                            (
                                row["info"]["time"]["created"].as_u64().unwrap(),
                                row["info"]["id"].as_str().unwrap(),
                            ) >= bound
                        })
                        .unwrap_or(host.rows.len())
                } else {
                    host.rows
                        .iter()
                        .position(|raw| {
                            serde_json::from_str::<Value>(raw).unwrap()["info"]["id"] == cursor
                        })
                        .ok_or(ReadError::Unsupported)?
                }
            }
            None => host.rows.len(),
        };
        let from = stop.saturating_sub(limit);
        if limit == usize::MAX {
            eprintln!("UNBOUNDED_HOST_HISTORY rows={}", stop - from);
        }
        Ok((
            host.rows[from..stop]
                .iter()
                .map(|raw| RawValue::from_string(raw.clone()).unwrap())
                .collect(),
            from > 0,
        ))
    }

    async fn withdraw_unstored(
        &self,
        _key: &str,
        _session: &SessionId,
        message: &str,
    ) -> Result<(), super::hm::Error> {
        if *self.fail_withdraw.lock().unwrap() {
            return Err("the host could not be asked".into());
        }
        self.parked.lock().unwrap().remove(message);
        Ok(())
    }

    async fn message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        self.point_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let pause = self.pause_next_message.lock().unwrap().take();
        if let Some((entered, resume)) = pause {
            entered.send(()).unwrap();
            resume.await.unwrap();
        }
        if self.keys.lock().unwrap().get(key) != Some(&session.0) {
            return Err(ReadError::NotAdmitted);
        }
        let sessions = self.sessions.lock().unwrap();
        let s = sessions.get(&session.0).ok_or(ReadError::NotAdmitted)?;
        Ok(s.rows
            .iter()
            .find(|row| serde_json::from_str::<Value>(row).unwrap()["info"]["id"] == mid)
            .map(|r| RawValue::from_string(r.clone()).unwrap()))
    }

    async fn state(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<(HostState, Option<Usage>), ReadError> {
        if self.keys.lock().unwrap().get(key) != Some(&session.0) {
            return Err(ReadError::NotAdmitted);
        }
        let sessions = self.sessions.lock().unwrap();
        let s = sessions.get(&session.0).ok_or(ReadError::NotAdmitted)?;
        Ok((
            if s.ended {
                HostState::Ended
            } else if s.busy {
                HostState::Busy
            } else {
                HostState::Idle
            },
            None,
        ))
    }

    async fn delete(&self, _key: &str, session: &SessionId) -> bool {
        if std::mem::take(&mut *self.fail_next_delete.lock().unwrap())
            || *self.refuse_delete.lock().unwrap()
        {
            return false;
        }
        let mut sessions = self.sessions.lock().unwrap();
        if let Some(s) = sessions.get_mut(&session.0) {
            if let Some(root) = self.private_root.lock().unwrap().as_ref() {
                let path = root.join(format!("launch-{}", s.native));
                if path.exists() {
                    std::fs::remove_dir_all(path).unwrap();
                }
            }
            s.deleted = true;
            s.rows.clear();
        }
        true
    }
    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), super::hm::Error> {
        let pause = self.pause_next_stop.lock().unwrap().take();
        if let Some((entered, released)) = pause {
            let _ = entered.send(());
            let _ = released.await;
        }
        if let Some(host) = self.sessions.lock().unwrap().get_mut(&session.0) {
            host.ended = true;
        }
        self.keys.lock().unwrap().remove(key);
        Ok(())
    }

    /// Stores the marker as the host's own rows, as OpenCode's history then shows them.
    async fn write_marker(
        &self,
        _key: &str,
        session: &SessionId,
        messages: &[Value],
    ) -> Result<(), super::hm::Error> {
        if self.fail_marker.load(std::sync::atomic::Ordering::SeqCst) {
            return Err("marker_readback_failed".into());
        }
        let mut sessions = self.sessions.lock().unwrap();
        let s = sessions.get_mut(&session.0).ok_or("no session")?;
        // A logical cut pair belongs after its anchor, not after a retained tail.
        if let Some(anchor) = messages
            .first()
            .and_then(|message| message["info"]["id"].as_str())
            .and_then(|id| id.split_once("!thalamus-cut-").map(|(anchor, _)| anchor))
        {
            let at = s
                .rows
                .iter()
                .position(|raw| {
                    serde_json::from_str::<Value>(raw).is_ok_and(|row| row["info"]["id"] == anchor)
                })
                .ok_or("marker_anchor_missing")?;
            s.rows
                .splice(at + 1..at + 1, messages.iter().map(Value::to_string));
        } else {
            s.rows.extend(messages.iter().map(Value::to_string));
        }
        s.markers.push(messages.to_vec());
        Ok(())
    }
    async fn model_limits(
        &self,
        _key: &str,
        _session: &SessionId,
        _model: &OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, super::hm::Error> {
        Ok(*self.limits.lock().unwrap())
    }
}

/// A module that forgot every live host, as after a restart: the next operation finds
/// no host for its key and relaunches the same native session.
pub fn forget_hosts(host: &FakeHost) {
    host.keys.lock().unwrap().clear();
}

pub fn model() -> OpenModel {
    OpenModel {
        id: "claude-opus-5".into(),
        provider: "anthropic".into(),
    }
}
