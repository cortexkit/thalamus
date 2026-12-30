//! One sealed ACP process and one agent-owned step journal per runner session.

mod blocks;
#[cfg(all(
    test,
    feature = "test-support",
    target_os = "linux",
    target_arch = "x86_64"
))]
mod installed_tests;
mod leftovers;
#[cfg(all(test, unix))]
mod listing_tests;
mod moved;
mod notes;
mod program;
pub(super) use program::NoStart;
#[cfg(test)]
mod result_limits_tests;
mod resume;
mod run_start;
#[cfg(test)]
mod signed_out_tests;
mod starts;
mod steers;
#[cfg(all(test, any(target_os = "linux", windows)))]
mod tests_real;
mod turns;

use super::{acp, descriptor, gateway, history, hook, process, route, tools, Config, HARNESS};
use crate::agent_streams::journal::ChatFolders;
use crate::bridge::shim_v4::{StepEnding, StepFacts, StepTiming};
use crate::claude_code::mcp;
use crate::harness_programs::Hold;
use crate::management::{OpenModel, SharedLedger};
use crate::native_tools::HostFailedResults;
use crate::neutral::antigravity::StepNames;
use crate::runner::{
    host::{
        ChatPlace, Host, HostState, Launch, LaunchCommit, LaunchLease, Launched, ModelLogin,
        ModelUnavailable, SteerHandoff, TurnEnding, UntakenSteers,
    },
    store::harness_content::ContentLocator,
    Runner, SessionRecord,
};
use cortexkit_role_llm_runner::errors::causes::HOST_POLICY_REFUSED;
use cortexkit_role_llm_runner::run::RunError;
use cortexkit_role_llm_runner::tool_result_limit::{HostErrorLimit, HostUnit};
use serde_json::{json, value::RawValue, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;
use thalamus_harness::{
    contract::*,
    ledger::{DeliveryRequest, Receipt, ReceiptState, RunModel},
    read_surface::{ReadError, Usage},
};
use tokio::sync::{watch, Mutex as AsyncMutex, OnceCell};
use uuid::Uuid;

/// The picture types that every model behind the agent takes. The agent itself hands on any type
/// unchecked, and Google refuses a request that holds one it doesn't know.
pub(super) const PICTURE_TYPES: &[&str] = &["image/png", "image/jpeg", "image/webp"];

pub(crate) struct Tools {
    pub server: Arc<mcp::Server>,
    pub url: String,
    pub lane: Arc<mcp::ModuleLane>,
}

struct Services {
    gateway: Option<Arc<gateway::GatewayHandle>>,
    tools: Tools,
}

pub(crate) struct AntigravityHost {
    source: program::Source,
    root: PathBuf,
    ledger: SharedLedger,
    me: Weak<Self>,
    runner: OnceLock<Weak<Runner>>,
    pub(crate) catalog_trust: crate::catalog_trust::Gate,
    services: Mutex<Option<Arc<Services>>>,
    logins: OnceLock<crate::listed_logins::ListedLogins>,
    forks: Arc<crate::runner::fork::Forks>,
    /// The models offered to running turns.
    offers: crate::told_models::ToldModels,
    sessions: Mutex<HashMap<String, Arc<Session>>>,
    starts: starts::Starts,
    /// The folders of first starts an earlier module didn't finish, until they are removed.
    leftovers: Arc<leftovers::Leftovers>,
    closing: AtomicBool,
    /// The steers claimed for an agent whose receipts still say `accepted`. A leaf lock: it is
    /// taken with the ledger held, and nothing is taken while it is held.
    steers_with_agent: Mutex<HashSet<DeliveryId>>,
    /// For tests: a gate each steer waits at between the agent's cancelled turn and its own
    /// prompt ([`steers::Gate`]).
    #[cfg(test)]
    steer_gate: Mutex<Option<Arc<steers::Gate>>>,
    /// The company's settings file, instead of the computer's own.
    #[cfg(test)]
    company_settings: Mutex<Option<PathBuf>>,
}

struct Session {
    reference: String,
    folder: PathBuf,
    launch_id: Uuid,
    native: Uuid,
    /// Reads the steps with the program the chat was opened with, as `content` says, also
    /// after its agent was started again from a newer one: the runner's index and its
    /// reader go by that program until the chat is opened again.
    journal: Arc<history::Journal>,
    decoder: Arc<descriptor::Decoder>,
    content: ContentLocator,
    live: AsyncMutex<Option<Arc<Live>>>,
    indexing: AsyncMutex<()>,
    turn: Mutex<Option<Arc<turns::Turn>>>,
    /// The turn before `turn`. An interrupting message starts its turn as soon as the one it
    /// stops is over, perhaps before the runner has asked how that one ended.
    previous: Mutex<Option<Arc<turns::Turn>>>,
    tool_order: Mutex<Option<(u64, Vec<String>)>>,
    /// What the gateway saw of the newest answered requests, by the response's id, until
    /// the agent's step of each reply is stored ([`AntigravityHost::record_answer`]).
    answers: Mutex<VecDeque<(String, StepFacts)>>,
    answer_check: Mutex<VecDeque<AnswerCheckReply>>,
    /// The step whose words the agent streamed last.
    streaming: AtomicI64,
    /// The newest reply left out because the agent threw it away.
    discarded: AtomicI64,
    /// The blocks announced to ordered readers for the replies that aren't indexed yet.
    blocks: Mutex<blocks::Blocks>,
    notes: notes::Notes,
}

/// How many answered requests a session keeps waiting for their steps. The agent stores a
/// reply within moments of its end and asks for the next only after that.
const ANSWERS_KEPT: usize = 16;

struct Surface {
    system: String,
    tools: Vec<Value>,
    /// The longest time that the plan's own checks of a call may take before it runs.
    check_wait: Duration,
    /// The session was started without tools (`tools: []`), so `tools` is empty but for the
    /// tool a run hands in its structured output with.
    no_tools: bool,
}

struct Live {
    acp: acp::Connection,
    /// Set once this module stops the agent: its end is then no surprise.
    stopping: AtomicBool,
    process: AsyncMutex<Option<process::Process>>,
    gateway: Mutex<Option<GatewaySession>>,
    gate: Arc<tools::Gate>,
    mcp: tools::Registration,
    /// Whether the agent had listed the plan's tools before this process's first prompt
    /// ([`Live::tools_listed`]).
    listed: AtomicBool,
    /// The plan text the session's custom agent file holds: the text the session started
    /// with, which the agent puts in every request's system text. The gateway renders the
    /// plan in effect over it ([`gateway::system`]).
    start_text: String,
    /// Where the process's tool files are, for a plan change that puts other tools on it
    /// ([`process::write_tool_config`]).
    folder: PathBuf,
    mcp_url: String,
    module: PathBuf,
    /// The session was started without tools (`tools: []`).
    no_tools: bool,
    model: RunModel,
}

/// How long an agent's chat stays idle before its process is stopped.
const IDLE_HEAD_STOP: Duration = Duration::from_secs(30 * 60);

/// The MCP connections Antigravity 1.5.29 opens to the plan-tool server in each
/// process. Its ACP front process starts one worker process at `authenticate` and another,
/// the one that serves the session, at `session/new` or `session/resume`; each worker opens
/// one connection. A prompt sent before both have listed the tools reaches the model
/// without them.
const MCP_CONNECTIONS: u64 = 2;
/// How long after an open the agent may take to list the plan's tools before its first
/// prompt is refused unsent. It lists them within about a second of `session/new` or
/// `session/resume`.
const TOOLS_LISTED_WAIT: Duration = Duration::from_secs(15);
/// How long after the last `tools/list` answer the first prompt waits. Antigravity 1.5.29
/// needs about 40 ms after the answer before a prompt's model request carries the tools:
/// measured offline against 1.5.29, every prompt sent 50 ms or more after the answer
/// carried them, and most prompts sent within 20 ms did not.
const TOOLS_SETTLE: Duration = Duration::from_millis(250);
/// How long the agent may take to list a plan change's tools again once told they
/// changed, before the run's prompt is refused unsent. It asks on both connections within
/// milliseconds (measured offline against 1.5.29); the bound is the first prompt's.
const TOOLS_RELISTED_WAIT: Duration = TOOLS_LISTED_WAIT;
/// For tests: what each first prompt waited in [`Live::tools_listed`], for the agent's
/// tool lists and then for the settle after them.
#[cfg(test)]
static FIRST_PROMPT_WAITS: Mutex<Vec<(Duration, Duration)>> = Mutex::new(Vec::new());

struct GatewaySession {
    handle: Arc<gateway::GatewayHandle>,
    reference: String,
    secret: String,
    route_id: &'static str,
}

/// The turn id payer rows carry: the session-events turn token of `run`, the same id the
/// session's `turn_started` and `turn_ended` events carry, so the Spending Tracker joins a
/// row to its turn. Before a run is bound (`run` empty) there is no turn to name.
fn turn_token(session_ref: &str, run: &str) -> String {
    use thalamus_harness::session_events::{SessionRef, TurnToken};

    match SessionRef::try_from(session_ref) {
        Ok(session) if !run.is_empty() => TurnToken::derive(&session, run).into(),
        _ => run.to_owned(),
    }
}

#[cfg(test)]
mod turn_token_tests {
    use super::turn_token;

    /// Turn events for this session and run carry the token `ee9ddd84…`. Payer rows that
    /// carried the run id instead joined no turn.
    #[test]
    fn payer_turn_id_is_the_turn_events_token() {
        assert_eq!(
            turn_token(
                "fd0bad17e6a22985552c27b00747bb55",
                "run_2f9e75b99cc0f56815c1918b"
            ),
            "ee9ddd84a9ddfc8ab4b5bf231781e4ca"
        );
        assert_eq!(turn_token("fd0bad17e6a22985552c27b00747bb55", ""), "");
    }
}

impl Drop for GatewaySession {
    fn drop(&mut self) {
        self.handle.forget_session(&self.reference);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Gateway,
    Native,
}

fn mode(native_enabled: bool, has_compaction_provider: bool) -> Result<Mode, &'static str> {
    if !native_enabled {
        return Ok(Mode::Gateway);
    }
    if has_compaction_provider {
        return Err("Antigravity native sign-in does not serve a compaction plan");
    }
    Ok(Mode::Native)
}

/// The no-gateway fallback, kept off unless Google refuses the gateway: it would sign the
/// agent in itself, which needs a way to hand the agent a vault login that doesn't exist
/// yet. Until then a session configured for it is refused rather than started.
fn native_sign_in() -> Result<(), String> {
    Err("Antigravity's no-gateway fallback isn't available in this build".into())
}

struct AnswerCheckReply {
    response: String,
    run: String,
    users: crate::runner::AnswerCheckRequest,
}

impl AntigravityHost {
    pub const STARTS_SESSIONS: bool = true;

    /// A host that runs the program `config` names.
    pub fn new(ledger: SharedLedger, config: Config, root: &Path) -> Arc<Self> {
        Self::with_source(ledger, program::Source::configured(config), root)
    }

    fn with_source(ledger: SharedLedger, source: program::Source, root: &Path) -> Arc<Self> {
        Arc::new_cyclic(|me| Self {
            source,
            root: root.join(HARNESS),
            ledger,
            me: me.clone(),
            runner: OnceLock::new(),
            catalog_trust: Default::default(),
            services: Mutex::default(),
            logins: OnceLock::new(),
            forks: Arc::default(),
            offers: Default::default(),
            sessions: Mutex::default(),
            starts: Default::default(),
            leftovers: Arc::default(),
            closing: AtomicBool::new(false),
            steers_with_agent: Mutex::default(),
            #[cfg(test)]
            steer_gate: Mutex::default(),
            #[cfg(test)]
            company_settings: Mutex::default(),
        })
    }

    fn company_settings_path(&self) -> PathBuf {
        let path = super::company::platform_path();
        #[cfg(test)]
        let path = self
            .company_settings
            .lock()
            .unwrap()
            .clone()
            .unwrap_or(path);
        path
    }

    /// Whether a company's settings on this computer leave the agent's requests and tools to
    /// the module ([`super::company`]).
    fn check_company_settings(&self) -> Result<(), String> {
        super::company::check(&self.company_settings_path())
            .map_err(|why| format!("{HOST_POLICY_REFUSED}: {why}"))
    }

    pub fn attach_runner(&self, runner: &Arc<Runner>) {
        if self.runner.set(Arc::downgrade(runner)).is_ok() {
            // Nothing has started a chat here yet, so every folder there is now is an
            // earlier module's.
            drop(self.leftovers.remove_unused(&self.root, runner));
        }
    }

    /// Give the host its gateway and the plan-tool server, once both listen.
    pub fn set_services(&self, gateway: Arc<gateway::GatewayHandle>, tools: Tools) {
        *self.services.lock().unwrap() = Some(Arc::new(Services {
            gateway: Some(gateway),
            tools,
        }));
    }

    /// The vault that the gateway reads its logins from.
    pub(crate) fn set_logins(&self, logins: crate::listed_logins::ListedLogins) {
        let _ = self.logins.set(logins);
    }

    /// The gateway's part for forks, while the gateway runs.
    pub(super) fn fork_lane(&self) -> Option<Arc<gateway::fork::ForkLane>> {
        let services = self.services.lock().unwrap().clone()?;
        Some(services.gateway.as_ref()?.forks().clone())
    }

    /// A chat gone for good leaves no request a fork could be based on.
    fn forget_requests(&self, reference: &str) {
        if let Some(lane) = self.fork_lane() {
            lane.forget(reference);
        }
    }

    pub(super) fn fork_flights(&self) -> &Arc<crate::runner::fork::Forks> {
        &self.forks
    }

    /// The folder that holds a folder for each chat.
    pub(super) fn chats(&self) -> &Path {
        &self.root
    }

    fn runner(&self) -> Option<Arc<Runner>> {
        self.runner.get()?.upgrade()
    }

    /// How the chat `reference` names the steps of its conversation `native`.
    fn step_names(&self, reference: &str, native: Uuid) -> Result<StepNames, String> {
        match self.runner() {
            Some(runner) => runner
                .step_names(reference, native)
                .map_err(|error| error.to_string()),
            None => Ok(StepNames::plain()),
        }
    }

    /// The stored-step journal of the open session the runner names `reference`.
    pub(super) fn journal(&self, reference: &str) -> Option<Arc<history::Journal>> {
        self.open_session(reference)
            .map(|session| session.journal.clone())
    }

    fn open_session(&self, reference: &str) -> Option<Arc<Session>> {
        self.sessions
            .lock()
            .unwrap()
            .values()
            .find(|session| session.reference == reference)
            .cloned()
    }

    /// Save the session's stored steps up to and including step `through`
    /// ([`history::Journal::keep`]).
    pub(super) async fn keep_steps(&self, reference: &str, through: i64) -> Result<(), String> {
        let session = self
            .open_session(reference)
            .ok_or("the session isn't open")?;
        let journal = session.journal.clone();
        let saved = tokio::task::spawn_blocking(move || journal.keep())
            .await
            .map_err(|error| error.to_string())??;
        if saved < through {
            return Err(format!(
                "step {} is unfinished, so the chat can't be shortened yet",
                saved + 1
            ));
        }
        Ok(())
    }

    pub(super) fn record_tool_order(&self, reference: &str, generation: u64, body: &Value) {
        let Some(session) = self.open_session(reference) else {
            return;
        };
        let names = body["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|group| group["functionDeclarations"].as_array())
            .flatten()
            .filter_map(|tool| crate::neutral::antigravity::plan_tool_name(tool["name"].as_str()?))
            .map(str::to_owned)
            .collect();
        let mut order = session.tool_order.lock().unwrap();
        if order.as_ref().is_none_or(|(seen, _)| *seen <= generation) {
            *order = Some((generation, names));
        }
    }

    /// Keep what the request behind `row` cost and how long it took, for the step the
    /// agent stores its reply as. The agent's own counts won't do: the gateway caps the
    /// prompt size it reports to the agent ([`super::gateway::history::REPORTED_PROMPT_CAP`]).
    pub(super) fn record_answer(
        &self,
        reference: &str,
        row: &crate::payer::report::Row,
        times: super::gateway::services::AttemptTimes,
        finish: Option<&'static str>,
    ) {
        let (Some(session), Some(response)) =
            (self.open_session(reference), &row.provider_response_id)
        else {
            return;
        };
        let counts: Value = row
            .usage_json
            .as_deref()
            .and_then(|usage| serde_json::from_str(usage).ok())
            .unwrap_or_default();
        let count = |name: &str| counts["usage"][name].as_u64();
        let reasoning = count("reasoning_tokens");
        let facts = StepFacts {
            host_request_id: Some(row.attempt_id.clone()),
            provider: row.provider.clone(),
            model: row.model.clone(),
            input_tokens: count("input_tokens"),
            cached_input_tokens: count("cached_input_tokens"),
            // A step's output includes its reasoning; Google counts them apart.
            output_tokens: count("output_tokens")
                .map(|output| output.saturating_add(reasoning.unwrap_or(0))),
            reasoning_tokens: reasoning,
            finish_reason: finish.map(str::to_owned),
            step_timing: Some(StepTiming {
                started_at_ms: times.started_at_ms,
                finished_at_ms: times.observed_at_ms,
                ending: StepEnding::Completed,
            }),
            ..Default::default()
        };
        let mut answers = session.answers.lock().unwrap();
        answers.push_back((response.clone(), facts));
        while answers.len() > ANSWERS_KEPT {
            answers.pop_front();
        }
    }

    pub(super) fn record_answer_check(
        &self,
        reference: &str,
        run: &str,
        response: &str,
        users: crate::runner::AnswerCheckRequest,
    ) {
        if let Some(session) = self.open_session(reference) {
            let mut seen = session.answer_check.lock().unwrap();
            if seen.len() == ANSWERS_KEPT {
                seen.pop_front();
            }
            seen.push_back(AnswerCheckReply {
                response: response.into(),
                run: run.into(),
                users,
            });
        }
    }

    /// The plan text the running agent of the session the runner names `reference` puts
    /// in its requests' system text: the text the session started with.
    pub(super) async fn start_text(&self, reference: &str) -> Option<String> {
        let session = self.open_session(reference)?;
        let live = session.live.lock().await;
        live.as_ref().map(|live| live.start_text.clone())
    }

    /// The plan tools the running agent of the session the runner names `reference` was
    /// given to list, with their descriptions.
    pub(super) async fn listed_tools(&self, reference: &str) -> Vec<Value> {
        let Some(session) = self.open_session(reference) else {
            return Vec::new();
        };
        let live = session.live.lock().await;
        live.as_ref()
            .map(|live| live.gate.listing())
            .unwrap_or_default()
    }

    fn session(&self, key: &str, id: &SessionId) -> Option<Arc<Session>> {
        let native: Uuid = id.0.parse().ok()?;
        self.sessions
            .lock()
            .unwrap()
            .get(key)
            .filter(|session| session.native == native)
            .cloned()
    }

    /// Start an agent from `program`; its steps are read with `decoder`.
    #[allow(clippy::too_many_arguments)]
    async fn start_live(
        &self,
        (program, decoder): (program::Program, Arc<descriptor::Decoder>),
        reference: &str,
        launch_id: Uuid,
        native: Option<Uuid>,
        surface: Surface,
        model: &RunModel,
        route_id: &'static str,
    ) -> Result<(Uuid, Arc<history::Journal>, Arc<Live>), String> {
        self.check_company_settings()?;
        let services = self
            .services
            .lock()
            .unwrap()
            .clone()
            .ok_or("Antigravity services did not start")?;
        self.leftovers.claim(launch_id).await;
        let host = self.me.upgrade().ok_or("Antigravity host stopped")?;
        let folder = self.root.join(launch_id.to_string());
        let gate = Arc::new(tools::Gate::new(surface.tools.clone()));
        let token = services.tools.server.admit(reference, gate.clone());
        let mcp = tools::Registration {
            reference: reference.to_owned(),
            server: services.tools.server.clone(),
            token,
        };
        // Settings do not enable the native mode. Keep selection separate so a future
        // native sign-in seam cannot accidentally admit a compaction plan.
        let has_compaction_provider = self
            .runner()
            .and_then(|runner| runner.session(reference).ok().flatten())
            .is_some_and(|record| record.compaction.is_some());
        let selected = mode(!self.uses_gateway(), has_compaction_provider)?;
        let registration = match selected {
            Mode::Gateway => Some(GatewaySession {
                handle: services
                    .gateway
                    .clone()
                    .ok_or("Antigravity gateway did not start")?,
                reference: reference.to_owned(),
                secret: format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple()),
                route_id,
            }),
            Mode::Native => {
                native_sign_in()?;
                None
            }
        };
        if let Some(registration) = &registration {
            registration.bind("", model, None);
        }
        let module = hook::image().map_err(|error| error.to_string())?;
        let url = format!("{}{}", services.tools.url, mcp::PATH);
        let spec = process::Spec {
            executable: &program.path,
            folder: &folder,
            id: launch_id,
            system: &surface.system,
            tools: &surface.tools,
            check_wait: surface.check_wait,
            no_tools: surface.no_tools,
            mcp_url: &url,
            mcp_token: &mcp.token,
            module: &module,
            gateway: selected == Mode::Gateway,
        };
        if let Some(native) = native {
            // A checkpoint the agent wrote in an earlier start lets it empty older steps in
            // this one, so save them before it runs.
            let journal = history::Journal::new(
                history::path(&process::home(&folder), native),
                decoder.clone(),
                self.step_names(reference, native)?,
            );
            tokio::task::spawn_blocking(move || journal.keep())
                .await
                .map_err(|error| error.to_string())??;
        }
        let hold = Hold::new(program.pin, &folder);
        let (process, start_text, stdin, stdout) = spec.start(hold).await?;
        let acp = acp::Connection::new(stdin, stdout);
        let gateway_url = registration.as_ref().map(|session| session.handle.url());
        let auth = match (&registration, gateway_url.as_deref()) {
            (Some(session), Some(url)) => acp::Auth::Gateway {
                url,
                header: gateway::SESSION_HEADER,
                secret: &session.secret,
            },
            _ => acp::Auth::OauthPersonal,
        };
        let opened = acp
            .open(&process::cwd(&folder), &program.version, auth, native)
            .await;
        let native = match opened {
            Ok(native) => native,
            Err(error) => {
                acp.close().await;
                process.stop().await;
                return Err(error);
            }
        };
        let file = history::path(&process::home(&folder), native);
        let names = match self.step_names(reference, native) {
            Ok(names) => names,
            Err(error) => {
                acp.close().await;
                process.stop().await;
                return Err(error);
            }
        };
        let journal = Arc::new(
            history::Journal::new(file, decoder, names).leaving_out(self.left_out(reference)),
        );
        let plan = crate::runner::store::transcript::digest(&json!(surface.tools));
        let lane = services.tools.lane.session(
            reference,
            &native.to_string(),
            host.clone(),
            &plan,
            Arc::new(tools::Keys(Arc::downgrade(&gate))),
        );
        let root = if native == launch_id && start_text == Self::moved_marker(native) {
            let source = journal.clone();
            let Ok(Some(root)) =
                tokio::task::spawn_blocking(move || source.moved_root(native)).await
            else {
                acp.close().await;
                process.stop().await;
                return Err("the moved Antigravity conversation has no verified root".into());
            };
            root
        } else {
            native
        };
        let _ = gate.ready.set(tools::Ready {
            native: native.to_string(),
            root: root.to_string(),
            journal: journal.clone(),
            lane,
            host: Arc::downgrade(&host),
            reference: reference.to_owned(),
        });
        Ok((
            native,
            journal,
            Arc::new(Live {
                acp,
                stopping: AtomicBool::new(false),
                process: AsyncMutex::new(Some(process)),
                gateway: Mutex::new(registration),
                gate,
                mcp,
                listed: AtomicBool::new(false),
                start_text,
                folder,
                mcp_url: url,
                module,
                no_tools: surface.no_tools,
                model: model.clone(),
            }),
        ))
    }

    async fn ensure_live(
        &self,
        session: &Session,
        model: &RunModel,
        route_id: &'static str,
    ) -> Result<Arc<Live>, String> {
        let runner = self.runner().ok_or("the runner is not attached")?;
        let mut current = session.live.lock().await;
        let mut reusable = None;
        if let Some(live) = current.as_ref() {
            // A plan change doesn't start the agent again: it goes on the running process
            // at the next run's start ([`Self::install_due_change`]).
            if live.model == *model && live.process.lock().await.is_some() {
                reusable = Some(live.clone());
            }
        }
        let live = if let Some(live) = reusable {
            live
        } else {
            // Looked up before the agent is stopped, so one without a successor stays.
            let program = self.program().await?;
            if let Some(live) = current.take() {
                live.stop().await;
                drop(live);
            }
            if self.closing.load(Ordering::Acquire) {
                return Err("Antigravity host stopped".into());
            }
            let surface = Surface::from_record(&runner, &session.reference)?;
            let (_, _, live) = self
                .start_live(
                    (program, session.decoder.clone()),
                    &session.reference,
                    session.launch_id,
                    Some(session.native),
                    surface,
                    model,
                    route_id,
                )
                .await?;
            *current = Some(live.clone());
            live
        };
        // Every open, at launch or here, starts a process whose first prompt waits for
        // the agent to list the plan's tools. A process that never lists them is stopped,
        // so the next send starts another; it stays the session's process until then, so
        // a send without a model of its own still finds the session's model on it.
        if let Err(error) = live.tools_listed().await {
            live.stop().await;
            return Err(error);
        }
        Ok(live)
    }

    /// Put what this run is offered on the running agent, before its prompt: a plan change
    /// whose point the run reaches, and the tool the run hands in its structured output with
    /// when it asks for one (or takes away the one an earlier run had).
    ///
    /// The runner offers a change when the run's first request reaches its point
    /// ([`run_start::surface`]), and it goes in effect once confirmed (`confirm_surface`). A
    /// compatible new tool version comes the same way. Without a point the change goes on
    /// waiting. Neither the process nor the
    /// conversation is started again. Runs once the run's prompt is handed over, before
    /// it is written to the agent (`turns::watch_turn`).
    ///
    /// - Tools: when the run's tools differ from those the agent listed, the plan-tool
    ///   server lists the run's from now on, the tool files name them, and the agent is
    ///   told on each of its MCP connections that its tools changed. The prompt waits
    ///   until every connection has listed them again and [`TOOLS_SETTLE`] after that: the
    ///   agent takes a new list from its next prompt on. One that doesn't list them
    ///   within [`TOOLS_RELISTED_WAIT`] gets back the tools it had, the change stays
    ///   pending with the reason recorded, and the prompt is refused unsent: it never goes
    ///   out with a list the plan doesn't hold.
    /// - System text: nothing to put on the process. The agent keeps the text its session
    ///   started with, and the gateway renders the plan in effect over it in every
    ///   request ([`gateway::system`]).
    async fn install_due_change(
        &self,
        runner: &Runner,
        reference: &str,
        live: &Live,
    ) -> Result<(), String> {
        let offer = run_start::surface(runner, reference, &live.model)
            .await
            .map_err(|refusal| refusal.message)?;
        let change = offer["install"] == true;
        let generation = offer["generation"].as_u64().unwrap_or_default();
        let tools = offer["tools"].as_array().cloned().unwrap_or_default();
        let wait = crate::runner::pre_tool::longest_wait(&offer);
        let previous = live.gate.listing();
        if let Err(why) = self.list(live, tools, wait).await {
            if let Err(error) = self.list(live, previous, wait).await {
                tracing::warn!(target: "antigravity", session = %reference, %error,
                    "Antigravity did not list its earlier tools again either");
            }
            if change {
                let _ = runner
                    .confirm_surface(reference, generation, false, &why)
                    .await;
            }
            return Err(why);
        }
        if !change {
            return Ok(());
        }
        let applied = runner
            .confirm_surface(reference, generation, true, "")
            .await
            .map_err(|refusal| refusal.message)?;
        // A newer change can replace the one offered while it was put on the agent; the
        // runner then answers the surface in effect, whose tools the agent must list.
        let wait = crate::runner::pre_tool::longest_wait(&applied);
        let applied = applied["tools"].as_array().cloned().unwrap_or_default();
        self.list(live, applied, wait).await?;
        tracing::info!(target: "antigravity", session = %reference, generation,
            "a plan change is in effect from this run's start, on the running agent");
        Ok(())
    }

    /// Have the running agent list `tools`: served from now on, named in its tool files,
    /// and announced on each MCP connection, waiting for every connection to list them
    /// again and then [`TOOLS_SETTLE`]. An agent that lists them already is told nothing.
    async fn list(
        &self,
        live: &Live,
        tools: Vec<Value>,
        check_wait: Duration,
    ) -> Result<(), String> {
        if tools == live.gate.listing() {
            return Ok(());
        }
        process::write_tool_config(
            &live.folder,
            &tools,
            check_wait,
            live.no_tools,
            &live.mcp_url,
            &live.mcp.token,
            &live.module,
        )
        .map_err(|error| format!("Antigravity's tool files could not be written: {error}"))?;
        let plan = crate::runner::store::transcript::digest(&json!(tools));
        live.gate.replace(tools);
        let lane = self
            .services
            .lock()
            .unwrap()
            .as_ref()
            .map(|services| services.tools.lane.clone());
        if let (Some(lane), Some(ready)) = (lane, live.gate.ready.get()) {
            lane.register_plan(&ready.native, &plan);
        }
        let last = live
            .mcp
            .server
            .list_changed_on_connections(&live.mcp.token, MCP_CONNECTIONS, TOOLS_RELISTED_WAIT)
            .await
            .ok_or_else(|| {
                format!(
                    "Antigravity did not list the run's tools again on each of its connections within {} s; the prompt was not sent",
                    TOOLS_RELISTED_WAIT.as_secs()
                )
            })?;
        tokio::time::sleep_until(last + TOOLS_SETTLE).await;
        Ok(())
    }

    /// Refuse to open the chat with a program that reads its stored steps differently from
    /// the one that recorded them.
    async fn check_reads_alike(
        &self,
        reference: &str,
        program: &program::Program,
    ) -> Result<(), Value> {
        let Some(runner) = self.runner() else {
            return Ok(());
        };
        let Some(ContentLocator::Antigravity {
            file,
            session,
            sha256: recorded,
            version,
            ..
        }) = runner
            .recorded_content_locator(reference)
            .map_err(refused)?
        else {
            return Ok(());
        };
        if recorded == program.sha256 && version == program.version {
            return Ok(());
        }
        let names = self
            .step_names(reference, session.parse().map_err(refused)?)
            .map_err(refused)?;
        let journal = history::Journal::new(file, program.decoder.clone(), names);
        let reference = reference.to_owned();
        tokio::task::spawn_blocking(move || reads_alike(&runner, &reference, &journal))
            .await
            .map_err(refused)?
            .map_err(|why| {
                refused(format!(
                    "this chat was written by Antigravity {version}, and {why}"
                ))
            })
    }

    pub async fn shutdown(&self) {
        self.closing.store(true, Ordering::Release);
        let _over = self.starts.over().await;
        let sessions = std::mem::take(&mut *self.sessions.lock().unwrap());
        futures_util::future::join_all(
            sessions
                .into_values()
                .map(|session| async move { session.stop().await }),
        )
        .await;
        self.services.lock().unwrap().take();
    }
}

impl GatewaySession {
    fn bind(
        &self,
        run: &str,
        model: &RunModel,
        spend_admission_id: Option<String>,
    ) -> watch::Receiver<Option<RunError>> {
        self.handle.register_session(
            &self.reference,
            self.secret.clone(),
            gateway::RunBinding {
                run_id: run.to_owned(),
                turn_id: turn_token(&self.reference, run),
                model: model.model.clone(),
                route_id: self.route_id.to_owned(),
                // The offline test catalog uses these limits. The native route
                // connector will provide the selected route's advertised limits.
                input_token_limit: 1_048_576,
                output_token_limit: 65_536,
                spend_admission_id,
            },
        )
    }
}

impl Surface {
    fn from_record(runner: &Runner, reference: &str) -> Result<Self, String> {
        let surface = runner
            .surface_on_record(reference)
            .map_err(|error| error.message)?;
        let limits = runner.run_limits(reference);
        Ok(Self {
            system: surface["system_text"].as_str().unwrap_or_default().into(),
            tools: surface["tools"].as_array().cloned().unwrap_or_default(),
            check_wait: crate::runner::pre_tool::longest_wait(&surface),
            no_tools: limits.map_err(|error| error.message)?.no_tools,
        })
    }
}

impl Live {
    /// Why the newest model request got no answer, if it got none.
    fn unanswered(&self) -> Option<RunError> {
        let gateway = self.gateway.lock().unwrap();
        let session = gateway.as_ref()?;
        session.handle.unanswered(&session.reference)
    }

    /// Wait until the agent has listed the plan's tools on each of its MCP connections, and
    /// [`TOOLS_SETTLE`] after the last list, once per process: before that, a prompt's model
    /// request goes out without the plan's tools and nothing reports it. Refuses, with the
    /// reason, when the agent hasn't listed them within [`TOOLS_LISTED_WAIT`].
    async fn tools_listed(&self) -> Result<(), String> {
        if self.listed.load(Ordering::Acquire) {
            return Ok(());
        }
        #[cfg(test)]
        let started = tokio::time::Instant::now();
        let last = self
            .mcp
            .server
            .listed_on_connections(&self.mcp.token, MCP_CONNECTIONS, TOOLS_LISTED_WAIT)
            .await
            .ok_or_else(|| {
                format!(
                    "Antigravity did not list the plan's tools within {} s of opening the session; the prompt was not sent",
                    TOOLS_LISTED_WAIT.as_secs()
                )
            })?;
        #[cfg(test)]
        let listed = tokio::time::Instant::now();
        tokio::time::sleep_until(last + TOOLS_SETTLE).await;
        #[cfg(test)]
        FIRST_PROMPT_WAITS
            .lock()
            .unwrap()
            .push((listed - started, listed.elapsed()));
        self.listed.store(true, Ordering::Release);
        Ok(())
    }

    async fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
        self.gate.end();
        self.gateway.lock().unwrap().take();
        self.acp.close().await;
        if let Some(process) = self.process.lock().await.take() {
            process.stop().await;
        }
    }
}

impl Session {
    async fn stop(&self) {
        if let Some(live) = self.live.lock().await.take() {
            live.stop().await;
        }
    }

    /// The current turn, or the one before it, for which `wanted` holds.
    fn turn_where(&self, wanted: impl Fn(&turns::Turn) -> bool) -> Option<Arc<turns::Turn>> {
        [&self.turn, &self.previous]
            .into_iter()
            .find_map(|turn| turn.lock().unwrap().clone().filter(|turn| wanted(turn)))
    }

    fn handle(&self) -> SessionHandle {
        let native = self.native.to_string();
        SessionHandle {
            id: SessionId(native.clone()),
            native_id: NativeSessionId(native),
            host: HostHandle {
                id: HostId(HARNESS.into()),
                harness: HarnessIdentity::Antigravity,
            },
        }
    }
}

struct Lease {
    host: Weak<AntigravityHost>,
    key: String,
    session: Option<Arc<Session>>,
    created: bool,
}

impl std::fmt::Debug for Lease {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("AntigravityLaunchLease")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

impl LaunchLease for Lease {
    fn committed(mut self: Box<Self>) {
        self.session.take();
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let Some(session) = self.session.take() else {
            return;
        };
        let Some(host) = self.host.upgrade() else {
            return;
        };
        let mut sessions = host.sessions.lock().unwrap();
        if sessions
            .get(&self.key)
            .is_some_and(|held| Arc::ptr_eq(held, &session))
        {
            sessions.remove(&self.key);
            let created = self.created;
            tokio::spawn(async move {
                session.stop().await;
                if created {
                    let _ = tokio::fs::remove_dir_all(&session.folder).await;
                }
            });
        }
    }
}

/// What a company's settings say against a start, when they are why it failed.
fn policy(error: &str) -> Option<&str> {
    error.strip_prefix(HOST_POLICY_REFUSED)?.strip_prefix(": ")
}

fn refused(error: impl std::fmt::Display) -> Value {
    // A caller keeps only the code in its own log line.
    let error = error.to_string();
    tracing::warn!(target: "antigravity", reason = %error, "a session's agent was not started");
    match policy(&error) {
        Some(why) => json!({"ok":false,"error":HOST_POLICY_REFUSED,"message":why}),
        None => json!({"ok":false,"error":"antigravity_launch_refused","message":error}),
    }
}

/// Whether this release of the agent reads a chat's newest stored steps exactly as the
/// release that recorded them did. The runner's index holds a digest of each step as read,
/// so a release that reads a field differently would make every earlier step unreadable.
/// The newest step is left out: an agent stopped in the middle of it writes it again.
fn reads_alike(runner: &Runner, reference: &str, journal: &history::Journal) -> Result<(), String> {
    const COMPARED: usize = 64;
    let known = runner
        .stored_entries_before(reference, None, COMPARED)
        .map_err(|error| error.to_string())?;
    let Some(newest) = known.entries.iter().map(|entry| entry.ordinal).max() else {
        return Ok(());
    };
    for entry in known.entries.iter().filter(|entry| entry.ordinal < newest) {
        let step = journal.names().index(&entry.mid).ok_or_else(|| {
            format!(
                "its index has message {}, which is no step of this conversation",
                entry.mid
            )
        })?;
        let stored = journal
            .point(step)?
            .ok_or_else(|| format!("its step {step} is missing"))?;
        if turns::digest(&stored) != entry.entry_digest {
            return Err(format!("this release reads its step {step} differently"));
        }
    }
    Ok(())
}

fn selected_route(model: &RunModel) -> Result<&'static str, route::RouteError> {
    route::resolve_native_route_id(
        &format!("{}/{}", model.provider, model.model),
        model.variant.as_deref(),
    )
}

/// The route of a selection that a running turn takes.
pub(super) fn offered_route(
    selection: &cortexkit_role_llm_runner::head_selection::PlanModel,
) -> Result<&'static str, route::RouteError> {
    route::resolve_native_route_id(
        &format!("{}/{}", selection.provider, selection.model),
        selection.variant.as_deref(),
    )
}

#[async_trait::async_trait]
impl Host for AntigravityHost {
    fn takes_run_model_offers(&self) -> bool {
        true
    }

    /// The gateway sends each step to the model that the run has by then
    /// ([`gateway::step_model`]), and the agent isn't told.
    async fn offer_run_model(
        &self,
        reference: &str,
        offer: &crate::runner::host::RunModelOffer,
    ) -> Result<(), crate::runner::Refusal> {
        let known = async {
            offered_route(&offer.selection)
                .map(|_| ())
                .map_err(|error| {
                    crate::runner::Refusal::new(
                        "unsupported_model",
                        &error.to_string(),
                        Some(json!({"field": "model"})),
                    )
                })
        };
        self.offers
            .tell(reference, &offer.run_id, offer.generation, false, known)
            .await
    }

    async fn take_back_run_model(
        &self,
        _reference: &str,
        _run_id: &str,
        _generation: u64,
        _selection: &cortexkit_role_llm_runner::head_selection::PlanModel,
    ) -> Result<(), crate::runner::Refusal> {
        Ok(())
    }

    fn ends_with_module(&self) -> bool {
        true
    }

    fn fork_host(&self) -> Option<&dyn crate::runner::fork::ForkHost> {
        Some(self)
    }

    fn program_refusal<'a>(
        &'a self,
        key: Option<&'a str>,
    ) -> Option<crate::runner::program_refusal::ProgramCheck<'a>> {
        self.program_check(key)
    }

    fn catalog_turn(
        &self,
        _key: &str,
        _content: Option<&crate::runner::store::harness_content::ContentLocator>,
    ) -> Option<crate::catalog_trust::TrustRefusal> {
        self.catalog_trust.turn()
    }

    async fn prepare_catalog(&self) -> Result<(), crate::catalog_trust::TrustRefusal> {
        self.catalog_trust.prepare().await
    }

    fn catalog_now(&self) -> Option<crate::catalog_trust::Held> {
        self.catalog_trust.period()
    }

    async fn check_catalog(
        &self,
        held: &crate::catalog_trust::Held,
    ) -> Result<(), crate::catalog_trust::TrustRefusal> {
        self.catalog_trust.check(held).await
    }

    fn catalog_period(&self) -> Option<crate::catalog_trust::Held> {
        self.catalog_trust.period()
    }

    fn plan_view_tool_order(
        &self,
        _runner: &Runner,
        reference: &str,
        record: &crate::runner::SessionRecord,
    ) -> Result<Option<Vec<String>>, crate::runner::Refusal> {
        let Some(session) = self.open_session(reference) else {
            return Ok(None);
        };
        let order = session.tool_order.lock().unwrap();
        let Some((_, names)) = order
            .as_ref()
            .filter(|(generation, _)| *generation == record.baseline.applied_generation)
        else {
            return Ok(None);
        };
        // A temporary submit tool is not part of the session's applied plan.
        let submit = cortexkit_role_llm_runner::structured_output::SUBMIT_RESULT_TOOL;
        let planned_submit = record.frozen[crate::runner::HOST_TOOLS]
            .as_array()
            .is_some_and(|tools| tools.iter().any(|tool| tool["name"] == submit));
        Ok(Some(
            names
                .iter()
                .filter(|name| planned_submit || name.as_str() != submit)
                .cloned()
                .collect(),
        ))
    }

    fn model_tool_name<'a>(&self, name: &'a str) -> std::borrow::Cow<'a, str> {
        gateway::tools::model_name(name)
    }

    fn failed_results(&self) -> Option<HostFailedResults> {
        // The agent joins failed text parts with one newline before measuring bytes.
        static LIMIT: OnceLock<HostErrorLimit> = OnceLock::new();
        Some(HostFailedResults {
            limit: LIMIT.get_or_init(|| {
                HostErrorLimit::new(HostUnit::Utf8Bytes, notes::KEPT_ERROR_BYTES, "\n")
            }),
            refusal_text: |outcome| {
                let answer = json!({"accepted": true, "result": outcome});
                mcp::reply::result(&answer, &Value::Null)["content"][0]["text"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned()
            },
        })
    }

    fn successful_results(&self) -> Option<&'static HostErrorLimit> {
        static LIMIT: OnceLock<HostErrorLimit> = OnceLock::new();
        Some(
            LIMIT.get_or_init(|| {
                HostErrorLimit::new(HostUnit::Utf8Bytes, notes::KEPT_OK_BYTES, "\n")
            }),
        )
    }

    /// The module's tool server serves the agent exactly admission's tools.
    fn serves_admitted_tools(&self) -> bool {
        true
    }

    /// A plan change goes on the running agent at the next run's start, before its prompt
    /// ([`AntigravityHost::install_due_change`]): its tools through the plan-tool server,
    /// its system text through the gateway. The agent's process isn't started again.
    fn reinstalls_in_place(&self) -> bool {
        true
    }

    /// Each call of a plan tool is sent under the pin of the definition in effect when it is
    /// made, by the module's own tool lane.
    fn declares_tool_versions(&self) -> bool {
        true
    }

    /// A discovered version goes on the running agent before a run's prompt as any change of
    /// tools does ([`AntigravityHost::install_due_change`]).
    fn installs_discovered_tools(&self) -> bool {
        true
    }

    fn journal_ordered_submits(&self, _reference: &str, _launch: Option<&Launch>) -> bool {
        self.uses_gateway()
    }

    async fn journal_submit_attempts(
        &self,
        content: Option<&ContentLocator>,
        start: &str,
    ) -> Result<Vec<crate::runner::structured::JournalSubmit>, crate::Error> {
        let Some(ContentLocator::Antigravity {
            file,
            executable,
            version,
            sha256,
            session,
        }) = content
        else {
            return Ok(Vec::new());
        };
        let reference = self.reference_of(session);
        let names = match &reference {
            Some(reference) => self.step_names(reference, session.parse()?)?,
            None => StepNames::plain(),
        };
        // A run of another conversation of the chat has no submits in this one.
        let Some(start) = names.index(start) else {
            return Ok(Vec::new());
        };
        // The chat may not have been opened since the agent was updated or removed.
        let decoder = {
            let (executable, version, sha256) =
                (executable.clone(), version.clone(), sha256.clone());
            let layouts = self.layouts();
            tokio::task::spawn_blocking(move || {
                descriptor::recorded(&executable, &version, &sha256, Some(&layouts))
            })
            .await??
        };
        let mut journal = history::Journal::new(file.clone(), decoder, names);
        if let Some(reference) = reference {
            journal = journal.leaving_out(self.left_out(&reference));
        }
        Ok(tokio::task::spawn_blocking(move || tools::refused_submits(&journal, start)).await??)
    }

    fn starts_sessions(&self) -> bool {
        Self::STARTS_SESSIONS
    }
    /// The module's gateway renders each planner request of a session whose plan names a
    /// compaction provider from the session's compaction view
    /// ([`super::gateway::HistoryRender`]).
    fn renders_compaction(&self) -> bool {
        true
    }
    /// The agent's own compaction is its model-written checkpoint, which the gateway keeps
    /// from firing ([`super::gateway::history::REPORTED_PROMPT_CAP`]): the agent keeps
    /// sending its whole history, and the gateway leaves out what the view cuts.
    fn writes_markers(&self) -> bool {
        false
    }
    /// A provider's summarizers run on another hosted harness when one can start sessions,
    /// because each Antigravity session is a whole agent process.
    fn prefers_off_host_summarizers(&self) -> bool {
        true
    }
    /// The model's window and output limit from its Model Catalog row
    /// ([`super::route::limits`]); `None` for a model this host doesn't route.
    async fn model_limits(
        &self,
        _key: &str,
        _session: &SessionId,
        model: &crate::management::OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        Ok(super::route::limits(&model.provider, &model.id)
            .map(|(window, output)| (window, Some(output))))
    }
    fn reports_turn_endings(&self) -> bool {
        true
    }
    fn turn_endings_local(&self) -> bool {
        true
    }
    fn retries_failed_replies(&self) -> bool {
        true
    }
    fn steer_joins_only_a_running_turn(&self) -> bool {
        true
    }
    /// The agent names a message only when it stores it, so a steer's ids can't be reserved.
    fn steer_handoff(&self) -> SteerHandoff {
        SteerHandoff::Delivered
    }
    /// A steer lands once the agent has stored its step, which every later model request
    /// carries ([`steers`]).
    fn landing_proves_step(&self) -> bool {
        true
    }
    fn keeps_steers_until_stored(&self) -> bool {
        true
    }
    fn steer_with_agent(&self, delivery: &DeliveryId) -> bool {
        self.steers_with_agent.lock().unwrap().contains(delivery)
    }
    fn untaken_steers(
        &self,
        key: &str,
        session: &SessionId,
        steers: &[DeliveryId],
    ) -> Vec<UntakenSteers> {
        self.steers_left(key, session, steers)
    }
    /// The agent takes no prompt while a turn runs, so the turn an interrupting message stops
    /// has to be asked to stop first. The message's delivery then waits until it is over.
    fn interrupts_before_delivery(&self) -> bool {
        true
    }
    fn runner_holds_queued_sends(&self) -> bool {
        true
    }
    fn needs_settled_predecessor(&self) -> bool {
        true
    }
    fn accepts_upload(&self, mime: &str) -> bool {
        PICTURE_TYPES.contains(&mime)
    }
    /// The runner refuses pictures of any other type before anything is sent.
    async fn model_input(
        &self,
        _key: &str,
        _session: &SessionId,
        model: &crate::management::OpenModel,
    ) -> Result<cortexkit_role_llm_runner::read::HeadInput, crate::Error> {
        if !self.serves_provider(&model.provider) {
            return Ok(cortexkit_role_llm_runner::read::HeadInput::new("unknown"));
        }
        Ok(serde_json::from_value(json!({
            "attachments": "yes",
            "modalities": ["text", "image"],
            "mime_types": PICTURE_TYPES,
        }))?)
    }
    fn serves_provider(&self, provider: &str) -> bool {
        provider == "google"
    }
    /// The model steps of a run are counted here, from the steps the agent stores: the
    /// module's tool server refuses the calls of the run's last allowed step unrun
    /// ([`tools::Keys::step_of`]), and the gateway keeps the request that would follow them
    /// ([`AntigravityHost::hold_at_step_limit`]). The gateway also lowers each planner
    /// request's output limit, and takes the agent's own tools out of every request of a
    /// session started without tools (`gateway/run_limits.rs`).
    fn run_limit_support(&self) -> crate::runner::host::RunLimitSupport {
        crate::runner::host::RunLimitSupport {
            temperature: true,
            max_steps: true,
            max_output_tokens: true,
            no_tools: true,
        }
    }
    /// The agent stores the refusals of the last allowed step's calls after the reply and
    /// then asks for one more step.
    fn waits_for_limit_stop_record(&self) -> bool {
        true
    }
    /// Whether this host routes the model on the agent release it runs
    /// ([`super::route::served`]). The wire is Code Assist's, as for the same models on
    /// OpenCode 2.
    async fn model_route(
        &self,
        model: &crate::management::OpenModel,
        _directory: &str,
    ) -> Result<Option<String>, crate::runner::host::ModelsUnknown> {
        Ok(self
            .served_now()
            .await
            .get(&model.provider)
            .is_some_and(|models| models.contains(&model.id))
            .then(|| "google.code_assist".to_owned()))
    }
    /// The gateway sends with an Antigravity login alone. Routing chooses which one, so any
    /// that is active counts.
    async fn model_unavailable(&self, model: &OpenModel) -> Option<ModelUnavailable> {
        self.model_login(model).await.problem()
    }

    async fn model_login(&self, model: &OpenModel) -> ModelLogin {
        if !self.serves_provider(&model.provider) {
            return ModelLogin::Available;
        }
        let Some(logins) = self.logins.get() else {
            return ModelLogin::Unverified;
        };
        logins
            .check(crate::harness_sign_ins::takes_antigravity_login)
            .await
    }
    /// A variant is the effort, and each effort of a model is a route of its own.
    fn selects_variant(&self, model: &crate::management::OpenModel, variant: &str) -> bool {
        selected_route(&RunModel {
            provider: model.provider.clone(),
            model: model.id.clone(),
            variant: Some(variant.to_owned()),
        })
        .is_ok()
    }

    async fn launch(
        &self,
        key: &str,
        launch: &Launch,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value> {
        let _starting = self.starts.of(key).await;
        if self.closing.load(Ordering::Acquire) {
            return Err(refused("Antigravity host stopped"));
        }
        let model = launch
            .model
            .as_ref()
            .ok_or_else(|| refused("Antigravity needs a selected model"))?;
        if !self.serves_provider(&model.provider) {
            return Err(refused("Antigravity needs a Google run model"));
        }
        let selected = RunModel {
            provider: model.provider.clone(),
            model: model.id.clone(),
            variant: launch.variant.clone(),
        };
        let route_id = selected_route(&selected).map_err(refused)?;
        let native = launch
            .native_id
            .as_ref()
            .map(|id| id.0.parse::<Uuid>())
            .transpose()
            .map_err(refused)?;
        let reference = &launch.session_ref;
        if reference.is_empty() {
            return Err(refused("Antigravity needs a runner session reference"));
        }
        let existing = self.sessions.lock().unwrap().get(key).cloned();
        let (session, commit) = if let Some(session) = existing {
            if session.reference != *reference || native.is_some_and(|id| id != session.native) {
                return Err(refused("Antigravity session key is already in use"));
            }
            (session, LaunchCommit::default())
        } else {
            let program = self.program().await.map_err(program::NoStart::reply)?;
            self.check_reads_alike(reference, &program).await?;
            // The runner gives each relaunch a fresh open ID. Resume must use the
            // original ID because it names the private home holding the native journal;
            // a conversation a move created lives in the folder named by its own id.
            let launch_id = match (
                native.and_then(|native| self.moved_launch(native)),
                self.runner().filter(|_| native.is_some()),
            ) {
                (Some(moved), _) => moved,
                (None, Some(runner)) => runner
                    .session(reference)
                    .map_err(|error| refused(error.message))?
                    .map_or(launch.open_id, |record| record.launch.open_id),
                (None, None) => launch.open_id,
            };
            let folder = self.root.join(launch_id.to_string());
            if let Some(native) = native {
                // Starting would make a new folder that holds no chat, in place of the one a
                // restore still has to write.
                let aside = crate::agent_streams::journal::set_aside(&folder);
                let missing = !history::path(&process::home(&folder), native).is_file();
                if let Some(aside) = aside.last().filter(|_| missing) {
                    return Err(refused(format!(
                        "this chat's files are missing, because a restore of them did not finish; restore the chat again. Its earlier files are in {}",
                        aside.display()
                    )));
                }
            }
            let surface = if let Some(surface) = &launch.open_surface {
                Surface {
                    system: surface.system_text.clone().unwrap_or_default(),
                    tools: surface.tools.clone(),
                    check_wait: crate::runner::pre_tool::longest_wait(&json!(surface)),
                    no_tools: launch.no_tools,
                }
            } else if let Some(runner) = self.runner().filter(|_| native.is_some()) {
                Surface::from_record(&runner, reference).map_err(refused)?
            } else {
                Surface {
                    system: launch.bootstrap.system.clone().unwrap_or_default(),
                    tools: Vec::new(),
                    check_wait: Duration::ZERO,
                    no_tools: launch.no_tools,
                }
            };
            let (path, version) = (program.path.clone(), program.version.clone());
            let (sha256, decoder) = (program.sha256.clone(), program.decoder.clone());
            let opened = (program, decoder.clone());
            let started = self
                .start_live(
                    opened, reference, launch_id, native, surface, &selected, route_id,
                )
                .await;
            let (id, journal, live) = match started {
                Ok(started) => started,
                Err(error) => {
                    if native.is_none() {
                        leftovers::remove_refused(self.root.join(launch_id.to_string())).await;
                    }
                    return Err(refused(error));
                }
            };
            if native.is_some() {
                // A steer an earlier module instance wrote to the agent may be in its history
                // without a receipt that says so. It must land before the runner reads that
                // history, and is never sent again. The same holds for the prompt of a run
                // that waits to be resumed.
                let landed = self
                    .land_stored_start(reference, id, &journal)
                    .and_then(|()| self.land_stored_steers(id, &journal));
                if let Err(error) = landed {
                    live.stop().await;
                    return Err(refused(format!("its messages can't be settled: {error}")));
                }
            }
            let folder = self.root.join(launch_id.to_string());
            let session = Arc::new(Session {
                reference: reference.clone(),
                content: ContentLocator::Antigravity {
                    file: history::path(&process::home(&folder), id),
                    session: id.to_string(),
                    executable: path,
                    version,
                    sha256,
                },
                decoder,
                folder,
                launch_id,
                native: id,
                journal,
                live: AsyncMutex::new(Some(live)),
                indexing: AsyncMutex::new(()),
                turn: Mutex::default(),
                previous: Mutex::default(),
                tool_order: Mutex::default(),
                answers: Mutex::default(),
                answer_check: Mutex::default(),
                streaming: AtomicI64::new(-1),
                discarded: AtomicI64::new(-1),
                blocks: Mutex::default(),
                notes: Default::default(),
            });
            self.sessions
                .lock()
                .unwrap()
                .insert(key.to_owned(), session.clone());
            let commit = LaunchCommit::new(Lease {
                host: self.me.clone(),
                key: key.to_owned(),
                session: Some(session.clone()),
                created: native.is_none(),
            });
            (session, commit)
        };
        Ok(Launched {
            session: session.handle(),
            registrations: Vec::new(),
            model: Some(OpenModel {
                id: model.id.clone(),
                provider: model.provider.clone(),
            }),
            content: Some(session.content.clone()),
            created: native.is_none(),
            private_host_paths: None,
            commit,
        })
    }

    async fn prepare_ids(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        self.session(key, &request.session)
            .ok_or(DeliverError::SessionGone)?;
        self.ledger
            .lock()
            .map_err(|_| DeliverError::TransportUnavailable)?
            .accept(request, crate::now())
            .map(|accepted| accepted.receipt)
            .map_err(|_| DeliverError::NotAdmitted)
    }

    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError> {
        #[cfg(test)]
        crate::runner::host::pause_admission(&request.delivery_id.0).await;
        let session = self
            .session(key, &request.session)
            .ok_or(DeliverError::SessionGone)?;
        if request.class != DeliveryClass::Steer {
            return self.deliver_idle(session, request).await;
        }
        if let Some(receipt) = self.keep_steer(&session, &request)? {
            return Ok(receipt);
        }
        let id = request.delivery_id.clone();
        let started = self.deliver_idle(session, request).await;
        if let Err(error) = &started {
            self.refuse_kept(&id, error);
        }
        started
    }

    /// Start the turn a restart cut again on the resumed agent ([`resume`]).
    async fn restart_turn(
        &self,
        key: &str,
        session: &SessionId,
        trigger: &str,
        original_delivery: Option<&str>,
    ) -> Result<bool, &'static str> {
        self.resume_turn(key, session, trigger, original_delivery)
            .await
    }

    fn local_turn_ending(
        &self,
        key: &str,
        session: &SessionId,
        deliveries: &[DeliveryId],
        _latest_user: Option<&str>,
    ) -> Option<TurnEnding> {
        let session = self.session(key, session)?;
        session
            .turn_where(|turn| deliveries.iter().any(|delivery| turn.carries(delivery)))?
            .ending()
    }

    fn refused_unsent(
        &self,
        key: &str,
        session: &SessionId,
        delivery: &DeliveryId,
    ) -> Option<RunError> {
        let session = self.session(key, session)?;
        session
            .turn_where(|turn| turn.id == *delivery)?
            .refusal(true)
    }

    async fn ended_unsent(
        &self,
        key: &str,
        session: &SessionId,
        delivery: &DeliveryId,
        _text: &str,
    ) -> Option<TurnEnding> {
        let session = self.session(key, session)?;
        session
            .turn_where(|turn| turn.id == *delivery)?
            .refusal(false)
            .map(|error| TurnEnding::Failed(Box::new(error)))
    }

    async fn interrupt(&self, key: &str, session: &SessionId) -> Result<(), InterruptError> {
        let session = self
            .session(key, session)
            .ok_or(InterruptError::SessionGone)?;
        let turn = session.turn.lock().unwrap().clone();
        if let Some(turn) = turn.filter(|turn| turn.ending().is_none()) {
            turn.interrupt().await?;
        }
        Ok(())
    }

    async fn place_here(
        &self,
        _reference: &str,
        session: &SessionRecord,
        _project: &Path,
    ) -> Result<ChatPlace, (String, String)> {
        let Some(ContentLocator::Antigravity {
            file,
            session: native,
            executable,
            version,
            sha256,
        }) = &session.content
        else {
            return Err((
                "agent_stream_no_session_record".into(),
                "the record names no Antigravity chat".into(),
            ));
        };
        let root = std::fs::canonicalize(&self.root).ok();
        let ours = file.starts_with(&self.root) || root.is_some_and(|root| file.starts_with(root));
        let file = if ours {
            file.clone()
        } else {
            ChatFolders::journal(self, &self.root.join(native), native)
                .map_err(|why| ("invalid_cut_stream".to_owned(), why))?
        };
        // Without a program here the chat is still read, by the layout of its steps that comes
        // with it.
        let (executable, version, sha256) = match self.program().await {
            Ok(program) => (program.path, program.version, program.sha256),
            Err(_) if executable.is_file() => (executable.clone(), version.clone(), sha256.clone()),
            Err(_) => (PathBuf::new(), version.clone(), sha256.clone()),
        };
        Ok(ChatPlace {
            content: ContentLocator::Antigravity {
                file,
                session: native.clone(),
                executable,
                version,
                sha256,
            },
            private_host_paths: session.launch.private_host_paths.clone(),
        })
    }

    /// The steps are read as an open session's are, by a session that isn't installed and has
    /// no agent.
    async fn take_in_stored(
        &self,
        _runner: &Runner,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<(), crate::Error> {
        let Some(content) = &session.content else {
            return Err("the record names no Antigravity chat".into());
        };
        let ContentLocator::Antigravity {
            file,
            session: native,
            executable,
            version,
            sha256,
        } = content
        else {
            return Err("the record names no Antigravity chat".into());
        };
        let native: Uuid = native.parse()?;
        let folder =
            ChatFolders::folder(self, file).ok_or("the chat's database lies in no chat folder")?;
        let launch_id = folder
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.parse().ok())
            .ok_or("the chat's folder isn't named by an id")?;
        let decoder = descriptor::recorded(executable, version, sha256, Some(&self.layouts()))?;
        let names = self.step_names(reference, native)?;
        let read = Session {
            reference: reference.to_owned(),
            journal: Arc::new(history::Journal::new(file.clone(), decoder.clone(), names)),
            decoder,
            content: content.clone(),
            folder,
            launch_id,
            native,
            live: AsyncMutex::new(None),
            indexing: AsyncMutex::new(()),
            turn: Mutex::default(),
            previous: Mutex::default(),
            tool_order: Mutex::default(),
            answers: Mutex::default(),
            answer_check: Mutex::default(),
            streaming: AtomicI64::new(-1),
            discarded: AtomicI64::new(-1),
            blocks: Mutex::default(),
            notes: Default::default(),
        };
        self.sync(&read).await
    }

    async fn catch_up(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        if let Some(session) = self.session(key, session) {
            self.sync(&session).await?;
        }
        Ok(())
    }

    async fn message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        let session = self.session(key, session).ok_or(ReadError::SessionGone)?;
        let Some(idx) = session.journal.names().index(mid) else {
            return Ok(None);
        };
        let runner = self.runner().ok_or(ReadError::TransportUnavailable)?;
        let Some(known) = runner
            .stored_entry_by_mid(&session.reference, mid)
            .map_err(|_| ReadError::TransportUnavailable)?
        else {
            return Ok(None);
        };
        let value = session
            .journal
            .point(idx)
            .map_err(|_| ReadError::TransportUnavailable)?
            .filter(|value| turns::digest(value) == known.entry_digest)
            .ok_or(ReadError::TransportUnavailable)?;
        serde_json::value::to_raw_value(&value)
            .map(Some)
            .map_err(|_| ReadError::TransportUnavailable)
    }

    async fn newest(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<Vec<Box<RawValue>>, ReadError> {
        let session = self.session(key, session).ok_or(ReadError::SessionGone)?;
        let rows = session
            .journal
            .newest(history::PAGE)
            .map_err(|_| ReadError::TransportUnavailable)?;
        rows.iter()
            .map(|(_, row)| {
                serde_json::value::to_raw_value(row).map_err(|_| ReadError::TransportUnavailable)
            })
            .collect()
    }

    async fn stored_message_tail(
        &self,
        reference: &str,
        record: &SessionRecord,
    ) -> Result<Option<crate::runner::host::StoredMessageIdentity>, ReadError> {
        let Some(ContentLocator::Antigravity {
            file,
            session,
            executable,
            version,
            sha256,
        }) = &record.content
        else {
            return Err(ReadError::Unsupported);
        };
        let names = self
            .step_names(
                reference,
                session.parse().map_err(|_| ReadError::Unsupported)?,
            )
            .map_err(|_| ReadError::TransportUnavailable)?;
        let decoder = descriptor::recorded(executable, version, sha256, Some(&self.layouts()))
            .map_err(|_| ReadError::Unsupported)?;
        let file = file.clone();
        let record = record.clone();
        tokio::task::spawn_blocking(move || {
            let excluded = record.excluded_message_ids().clone();
            history::Journal::new(file, decoder, names)
                .leaving_out(Arc::new(move || Ok(excluded.clone())))
                .restored_tail()?
                .map(|(mid, body)| {
                    crate::runner::host::stored_message_identity(&record, mid, &body)
                })
                .transpose()
        })
        .await
        .map_err(|_| ReadError::TransportUnavailable)?
    }

    async fn state(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<(HostState, Option<Usage>), ReadError> {
        // The runner starts the agent of a session this host doesn't hold on this answer
        // alone. With any other, a send that comes before a restart's own recovery reaches
        // the session is refused as undeliverable.
        let session = self.session(key, session).ok_or(ReadError::NotAdmitted)?;
        let turn = session.turn.lock().unwrap().clone();
        let state = if turn.as_ref().is_some_and(|turn| turn.ending().is_none()) {
            HostState::Busy
        } else {
            HostState::Idle
        };
        Ok((state, turn.and_then(|turn| turn.usage())))
    }

    fn stops_idle_heads_after(&self) -> Option<Duration> {
        Some(IDLE_HEAD_STOP)
    }

    fn running_processes(&self) -> Vec<String> {
        let sessions = self.sessions.lock().unwrap();
        let running = sessions.values().filter(|session| session.runs());
        running.map(|session| session.reference.clone()).collect()
    }

    fn resumes_with_a_process(&self) -> bool {
        true
    }

    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        if self.session(key, session).is_some() {
            let session = self.sessions.lock().unwrap().remove(key);
            if let Some(session) = session {
                session.stop().await;
            }
        }
        Ok(())
    }

    async fn delete(&self, key: &str, session: &SessionId) -> bool {
        let Some(held) = self.session(key, session) else {
            return false;
        };
        let original = match self
            .runner()
            .map(|runner| runner.session(&held.reference))
            .transpose()
        {
            Ok(record) => record
                .flatten()
                .filter(|record| record.session == session.0)
                .map_or(held.launch_id, |record| record.launch.open_id),
            Err(_) => return false,
        };
        if self.stop(key, session).await.is_err() {
            return false;
        }
        self.forget_requests(&held.reference);
        self.erase_chat_folders(Some(held.native), original, Some(&held.folder))
            .await
    }

    async fn delete_recorded(&self, key: &str, session: &SessionId, launch: &Launch) -> bool {
        if self.stop(key, session).await.is_err() {
            return false;
        }
        self.forget_requests(&launch.session_ref);
        self.erase_chat_folders(session.0.parse().ok(), launch.open_id, None)
            .await
    }

    async fn prune_return_copies(
        &self,
        native: &str,
        original_launch: Option<Uuid>,
    ) -> Result<(), String> {
        let native_id = native.parse::<Uuid>().map_err(|why| why.to_string())?;
        let folders: Vec<_> = [Some(native_id), original_launch]
            .into_iter()
            .flatten()
            .map(|id| self.root.join(id.to_string()))
            .collect();
        tokio::task::spawn_blocking(move || {
            crate::agent_streams::journal::prune_move_copies(&folders)
        })
        .await
        .map_err(|why| why.to_string())?
        .map_err(|why| why.to_string())
    }
}

impl AntigravityHost {
    async fn erase_chat_folders(
        &self,
        native: Option<Uuid>,
        launch: Uuid,
        held: Option<&Path>,
    ) -> bool {
        let original = self.root.join(launch.to_string());
        let mut folders = vec![original.clone()];
        let mut current = vec![original];
        if let Some(held) = held {
            folders.push(held.to_owned());
            current.push(held.to_owned());
        }
        if let Some(native) = native.filter(|id| *id != launch) {
            let moved = self.root.join(native.to_string());
            // Copies set aside from the move's folder can remain even when its live chat is gone.
            folders.push(moved.clone());
            match tokio::fs::metadata(history::path(&process::home(&moved), native)).await {
                Ok(meta) if meta.is_file() => current.push(moved),
                Ok(_) => return false,
                Err(why) if why.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return false,
            }
        }
        let Ok(Ok(older)) = tokio::task::spawn_blocking(move || {
            crate::agent_streams::journal::copies_for_delete(&folders)
        })
        .await
        else {
            return false;
        };
        current.sort_unstable();
        current.dedup();
        for folder in older.iter().chain(&current) {
            if !remove(folder).await {
                return false;
            }
        }
        true
    }
}

async fn remove(folder: &Path) -> bool {
    match tokio::fs::remove_dir_all(folder).await {
        Ok(()) => true,
        Err(error) => error.kind() == std::io::ErrorKind::NotFound,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn folder_host(rig: &crate::runner::stand_in::Fixture) -> Arc<AntigravityHost> {
        AntigravityHost::new(
            rig.ledger.clone(),
            Config {
                executable: rig._dir.path().join("unused"),
                version: "unused".into(),
                gateway: true,
            },
            rig._dir.path(),
        )
    }

    #[tokio::test]
    async fn a_recorded_antigravity_chat_deletes_copies_of_both_folders_even_after_the_move_folder_is_gone(
    ) {
        let rig = crate::runner::stand_in::fixture();
        let host = folder_host(&rig);
        let native = Uuid::new_v4();
        let launch_id = Uuid::new_v4();
        let launch: Launch =
            serde_json::from_value(json!({"project_root": "/p", "open_id": launch_id})).unwrap();
        let original = host.root.join(launch_id.to_string());
        let operator = host
            .root
            .join(format!("{launch_id}.set-aside-20260101T000000Z"));
        let moved = host
            .root
            .join(format!("{native}.set-aside-20260102T000000Z-move"));
        let another = host
            .root
            .join(format!("{}.set-aside-20260101T000000Z", Uuid::new_v4()));
        for folder in [&original, &operator, &moved, &another] {
            std::fs::create_dir_all(folder).unwrap();
            std::fs::write(folder.join("db"), "previous conversation").unwrap();
        }
        assert!(
            host.delete_recorded("closed", &SessionId(native.to_string()), &launch)
                .await
        );
        assert!(!original.exists());
        assert!(!operator.exists());
        assert!(!moved.exists());
        assert!(another.is_dir());
    }

    #[tokio::test]
    async fn an_antigravity_return_prunes_only_older_marked_move_copies_across_both_names() {
        let rig = crate::runner::stand_in::fixture();
        let host = folder_host(&rig);
        let native = Uuid::new_v4();
        let launch = Uuid::new_v4();
        let older = host
            .root
            .join(format!("{launch}.set-aside-20260102T000000Z-move"));
        let newer = host
            .root
            .join(format!("{native}.set-aside-20260102T000000Z-move-10"));
        let middle = host
            .root
            .join(format!("{native}.set-aside-20260102T000000Z-move-9"));
        let operator = host
            .root
            .join(format!("{native}.set-aside-20260103T000000Z"));
        let active = host.root.join(native.to_string());
        for folder in [&older, &newer, &middle, &operator, &active] {
            std::fs::create_dir_all(folder).unwrap();
        }
        host.prune_return_copies(&native.to_string(), Some(launch))
            .await
            .unwrap();
        assert!(!older.exists());
        assert!(!middle.exists());
        assert!(newer.is_dir());
        assert!(operator.is_dir());
        assert!(active.is_dir());
    }

    #[test]
    fn antigravity_fallback_selection_requires_an_explicit_opt_in_and_no_compaction_provider() {
        assert!(mode(false, false).is_ok_and(|mode| mode == Mode::Gateway));
        assert!(mode(false, true).is_ok_and(|mode| mode == Mode::Gateway));
        assert!(mode(true, false).is_ok_and(|mode| mode == Mode::Native));
        assert!(mode(true, true).is_err());
    }

    #[test]
    #[ignore = "requires an antigravity-auth vault-to-native sign-in seam; never runs against Google in CI"]
    fn antigravity_fallback_real_native_sign_in() {
        native_sign_in().unwrap();
    }
}
