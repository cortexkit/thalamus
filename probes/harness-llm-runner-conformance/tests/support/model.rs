use cortexkit_role_llm_runner::errors::tool_result_reasons::OUTCOME_UNKNOWN;
use cortexkit_role_llm_runner_conformance::{
    ModelRequestObservation, ModelToolResultObservation, Script, ScriptedPart, ScriptedToolCall,
    ScriptedToolOutcome, ScriptedTurn, ScriptedUsage,
};
use harness_llm_runner_conformance::{LEGACY_ERROR_RESULT, SCRIPTED_TOOL_ERROR};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Condvar, Mutex},
    time::Duration,
};
use thalamus_harness_module::native_tools::Outcome;

use super::host::Host;

#[path = "user_commands.rs"]
mod user_commands;
pub use user_commands::UserCommandScript;
#[path = "call_yield.rs"]
pub mod call_yield;
#[path = "held.rs"]
pub mod held;
#[path = "model_holds.rs"]
mod model_holds;
#[path = "stop_all.rs"]
pub mod stop_all;

#[derive(Default)]
pub struct State {
    pub service_tier_sessions: std::collections::BTreeSet<String>,
    pub(super) routing: super::routing_fixture::Routing,
    pub(super) mid_run_models: super::rig::mid_run_model::Boundary,
    /// Start of each configured case's provider observations. The kit runs one case at a time.
    pub fork_tools_sessions: BTreeMap<String, usize>,
    pub fork_tool_calls: Vec<Value>,
    pub tool_route_starts: BTreeMap<String, usize>,
    pub tool_route_calls: Vec<(String, Value)>,
    pub stop_all: BTreeMap<String, stop_all::Fixture>,
    pub midstream_models: std::collections::BTreeSet<String>,
    /// Conformance stops wait for the requested prefix, not merely for the sent request.
    pub stopped_streams: std::collections::BTreeMap<String, usize>,
    pub held_prefixes: std::collections::BTreeSet<String>,
    /// Delay the prefix too, until the reader has seen a durable frame and is attached.
    pub midstream_prefix_holds: std::collections::BTreeSet<String>,
    pub dispatch_keys: BTreeMap<String, Vec<String>>,
    pub dispatch_pins: BTreeMap<String, Option<String>>,
    pub(super) dispatch_formats:
        BTreeMap<(String, String), super::tool_result_cut::DispatchFormatProbe>,
    pub changed_tool_definition: bool,
    pub denied_call_sessions: std::collections::BTreeSet<String>,
    pub held: BTreeMap<String, held::HeldScript>,
    pub sessions: BTreeMap<String, String>,
    pub scripts: BTreeMap<String, Script>,
    pub calls: BTreeMap<String, ScriptedToolCall>,
    /// One-shot replies keyed by the bound session name and serialized arguments.
    pub tool_outcomes: BTreeMap<(String, String), ScriptedToolOutcome>,
    pub counts: BTreeMap<String, usize>,
    pub released: Vec<String>,
    pub requests: Vec<Value>,
    pub user_commands: BTreeMap<String, UserCommandScript>,
    /// The tools provider's late-results feed, which held tool calls and person
    /// commands both add to ([`LateFeed`]).
    pub late: LateFeed,
    /// The module capabilities the tools provider is to declare in the daemon catalog.
    pub catalog: CatalogCapabilities,
    /// What the tools provider saw of each system-text default case's catalog
    /// requests, by the case's session.
    pub system_text_default: BTreeMap<String, SystemTextDefault>,
    /// System-text answers the plan provider sent for the mid-run apply experiment.
    pub mid_run_system_answers: BTreeMap<String, Value>,
    /// Model steps the kit holds, in request order for each scripted model id.
    pub model_holds: model_holds::ModelHolds,
    /// Models whose retries of an already held request also wait for release.
    pub hold_model_retries: std::collections::BTreeSet<String>,
    /// Every model request's body exactly as it arrived, in arrival order, with its
    /// scripted model id and the fork it was made for ([`fork_of`]).
    pub raw: Vec<RawRequest>,
    /// Per scripted model id, the highest turn index any request was answered from.
    pub answered: BTreeMap<String, usize>,
    /// Held calls that can be handed back, by the arguments each is made with
    /// ([`call_yield::Fixture`]).
    pub call_yields: BTreeMap<String, call_yield::Fixture>,
    /// The adapter's one observation log of yield answers and stored sends
    /// ([`call_yield::Log`]).
    pub observed: call_yield::Log,
    /// How many `tool.catalog` requests (the plan fetches) the tools provider received.
    pub catalog_requests: u64,
    /// Which scripted models clear a turn note at the next user message, for the
    /// cleared-note auth stand-in ([`ClearedRoutes`]).
    pub cleared: ClearedRoutes,
    /// The plan each session's first send carried, so a route switch can send it again
    /// with another model (`configure_turn_system_cleared_route`).
    pub plans: BTreeMap<String, Value>,
    /// Routes for both models of a session that switches after cancelling a payment question.
    pub withdrawal_models: BTreeMap<String, BTreeMap<String, String>>,
    /// By Claude Code session, the stored id and prompt of the person message sent after
    /// the citing call. The upstream request contains the prompt but not its stored id.
    pub later_tag_targets: BTreeMap<String, (String, String)>,
    /// The Claude Code sessions given a model with compaction limits, oldest first
    /// ([`needs_model_limits`]).
    limited_sessions: Vec<String>,
    /// The turns the adapter's own fixtures put into each scripted model's answers, by the
    /// turn index each went in at ([`insert_turns`]).
    fixture_turns: BTreeMap<String, Vec<(usize, ScriptedTurn)>>,
    /// Scripted models whose session's compaction view cuts messages off the front of the
    /// requests, so the replies a request holds no longer tell its place in the script
    /// ([`turn_index`]).
    pub cut_models: std::collections::BTreeSet<String>,
}

/// The member of a scripted tool result that the conformance provider answers verbatim as
/// its reply (`src/provider.rs`, `MCP_RESULT`).
const MCP_RESULT: &str = "conformance_mcp_result";

/// The clearing marker a provider route puts on a turn-scoped system message it clears
/// at the next user message, as Anthropic's `clear_at` names it.
pub const CLEAR_AT_NEXT_USER_MESSAGE: &str = "next_user_message";

/// The scripted models whose route the cleared-note auth stand-in
/// (`tests/support/cleared-auth`) confirms clears a turn note at the next user message,
/// kept as the `supported.json` file it reads in `folder`: `{"<model id>": true}` for a
/// confirmed route, `false` for one that isn't. `pending` is the confirmation the kit
/// chose for its next fixture: every model id assigned after the choice takes it, until
/// the next one. Unused, with no folder, unless the run opts into the cleared-ride cases.
#[derive(Default)]
pub struct ClearedRoutes {
    pub folder: Option<std::path::PathBuf>,
    pub pending: Option<bool>,
    pub routes: BTreeMap<String, bool>,
}

impl ClearedRoutes {
    /// Records `model`'s route as `clears`, in memory and in the stand-in's file.
    pub fn set(&mut self, model: &str, clears: bool) {
        self.routes.insert(model.to_owned(), clears);
        if let Some(folder) = &self.folder {
            let file = folder.join("supported.json");
            let written = std::fs::write(&file, serde_json::to_vec(&self.routes).unwrap());
            written.unwrap_or_else(|e| panic!("writing {}: {e}", file.display()));
        }
    }
}

/// One model request as it arrived (`raw_model_requests`).
pub struct RawRequest {
    pub model: String,
    pub fork_id: Option<String>,
    pub body: Vec<u8>,
    pub stand_in_subscription: bool,
}

/// A fork's id from a model request's headers. A Claude Code test build tags its fork's
/// request to the stand-in (`x-thalamus-test-fork`). OpenCode sends `ses_fork<id>` in
/// `x-opencode-session-id`; Pi sends `pi-fork-<id>` in the affinity header enabled on
/// the loopback models. No match means no fork attribution.
fn fork_of(headers: &[tiny_http::Header]) -> Option<String> {
    if let Some(header) = headers
        .iter()
        .find(|header| header.field.equiv("x-thalamus-test-fork"))
    {
        return Some(header.value.as_str().to_owned());
    }
    if let Some(header) = headers
        .iter()
        .find(|header| header.field.equiv("x-opencode-session-id"))
    {
        return header
            .value
            .as_str()
            .strip_prefix("ses_fork")
            .map(|id| format!("fork_{id}"));
    }
    let mut claims = headers
        .iter()
        .filter(|header| header.field.equiv("x-session-affinity"));
    let id = claims.next()?.value.as_str().strip_prefix("pi-fork-")?;
    // A fork's Pi session id is `pi-fork-` and a simple UUID (32 lowercase hex digits).
    // Anything else, such as an agent's own session id or a free-form cache key, is not
    // a fork.
    if claims.next().is_some()
        || id.len() != 32
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return None;
    }
    Some(format!("fork_{id}"))
}

#[test]
fn fork_capture_only_recognizes_native_fork_sessions() {
    let header = |name: &str, value: &str| tiny_http::Header::from_bytes(name, value).unwrap();
    let affinity = |value| header("x-session-affinity", value);
    let pi = "pi-fork-0123456789abcdef0123456789abcdef";
    assert_eq!(
        fork_of(&[affinity(pi)]).as_deref(),
        Some("fork_0123456789abcdef0123456789abcdef")
    );
    assert_eq!(
        fork_of(&[header("x-opencode-session-id", "ses_forktest")]).as_deref(),
        Some("fork_test")
    );
    for value in [
        "0123456789abcdef0123456789abcdef",
        "pi-fork-xyz",
        "pi-fork-0123456789abcdef0123456789abcdeg",
    ] {
        assert_eq!(fork_of(&[affinity(value)]), None, "{value}");
    }
    assert_eq!(
        fork_of(&[
            affinity(pi),
            affinity("pi-fork-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        ]),
        None
    );
    assert_eq!(
        fork_of(&[header("x-opencode-session-id", "ses_head")]),
        None
    );
}

/// The capabilities (`capabilities.provides`) the tools provider declares for itself.
/// The provider long-polls `/catalog-capabilities` and installs each new version with a
/// `catalog.update`; it then reports the daemon's answer to
/// `/catalog-capabilities/installed`.
#[derive(Default)]
pub struct CatalogCapabilities {
    /// Goes up by one with each change; 0 is the declaration the provider started with.
    pub version: u64,
    pub provides: Vec<String>,
    /// The latest version the daemon answered for, whether it installed it, and its
    /// reply.
    pub answered: Option<(u64, bool, String)>,
}

/// One system-text default case's observations at the tools provider: how many catalog
/// requests it made, and each `system_text` item as the provider received it.
#[derive(Default)]
pub struct SystemTextDefault {
    pub calls: usize,
    pub items: Vec<Vec<u8>>,
}

pub type Shared = Arc<(Mutex<State>, Condvar)>;

impl State {
    /// Whether the script installed for scripted model `model` runs on the Anthropic
    /// protocol ([`uses_anthropic_protocol`]).
    pub fn uses_anthropic_protocol(&self, model: &str) -> bool {
        self.scripts.get(model).is_some_and(uses_anthropic_protocol)
    }
}

/// The conformance tools provider's late-results feed, kept the way tool-provider
/// CONTRACT §7 has a provider keep one: per custodian, with one cursor. The custodian is
/// the principal that carried the call, here always the harness module, whatever session
/// a call or command came from. So the feed is one sequence of entries in the order they
/// were published, and a read through any session's route reads all of it from the
/// cursor it names. A feed kept per session instead loses entries: the runner reads a
/// provider's feed with one cursor, and a cursor advanced past one session's entries
/// would skip as many of the next session's.
pub struct LateFeed {
    incarnation: String,
    entries: Vec<Value>,
}

impl Default for LateFeed {
    fn default() -> Self {
        // Every feed gets its own incarnation, so a cursor a runner kept from another
        // feed is refused rather than read against these entries.
        static FEEDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let feed = FEEDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self {
            incarnation: format!("conformance-tools-{}-{feed}", std::process::id()),
            entries: Vec::new(),
        }
    }
}

impl LateFeed {
    pub fn push(&mut self, entry: Value) {
        self.entries.push(entry);
    }

    /// The reply to a `late_results {since, limit?}` request with these `arguments`, or
    /// `None` for a cursor this feed never gave out: one from another incarnation or
    /// past its last entry, which the provider refuses as `cursor_incarnation_changed`.
    pub fn page(&self, arguments: &Value) -> Option<Value> {
        let since = match arguments.get("since").filter(|since| !since.is_null()) {
            None => 0,
            Some(cursor) => {
                if cursor["provider_incarnation"] != self.incarnation.as_str() {
                    return None;
                }
                usize::try_from(cursor["seq"].as_u64()?)
                    .ok()
                    .filter(|seq| *seq <= self.entries.len())?
            }
        };
        let limit = arguments["limit"].as_u64().unwrap_or(100).min(100) as usize;
        let entries: Vec<Value> = self.entries[since..].iter().take(limit).cloned().collect();
        let next = since + entries.len();
        Some(json!({
            "entries": entries,
            "cursor": {"provider_incarnation": self.incarnation, "seq": next},
            "more": next < self.entries.len(),
        }))
    }
}

pub fn model_id(state: &mut State, session: &str) -> String {
    if let Some(id) = state.sessions.get(session) {
        return id.clone();
    }
    assert!(
        state.sessions.len() < 1024,
        "scripted model catalog exhausted"
    );
    let host = Host::selected();
    let limited = needs_model_limits(host, session);
    if limited && free_limited_model(&state.sessions).is_none() {
        retire_oldest_limited_model(state);
    }
    let id = next_script_model_id(host, session, &state.sessions);
    if limited {
        state.limited_sessions.push(session.into());
    }
    state.sessions.insert(session.into(), id.clone());
    if let Some(clears) = state.cleared.pending {
        state.cleared.set(&id, clears);
    }
    id
}

/// The kit names its sessions `cf-<label>-<n>`, using the case name as these labels.
pub(super) fn tag_read_case(session: &str) -> bool {
    session.starts_with("cf-tag_read_")
}

pub const PLAN_MID_RUN_APPLY_SESSION: &str = "cf-plan_mid_run_apply_restart";

/// Whether `session`'s plan names a compaction provider on Claude Code. The module refuses
/// every model step of such a session unless it knows the window and output limit of the
/// session's exact model id, which it does only for the ids it lists (`MODEL_LIMITS`).
fn needs_model_limits(host: Host, session: &str) -> bool {
    host == Host::ClaudeCode
        && (tag_read_case(session)
            || session == PLAN_MID_RUN_APPLY_SESSION
            || session.starts_with("cf-output_refs_")
            || session.starts_with("cf-compaction_"))
}

/// A model id with compaction limits that no session of `sessions` runs on.
fn free_limited_model(sessions: &BTreeMap<String, String>) -> Option<&'static str> {
    thalamus_harness_module::claude_code::host::MODEL_LIMITS
        .iter()
        .map(|&(id, _, _)| id)
        .find(|id| !sessions.values().any(|used| used == id))
}

/// Frees the model id of the session that got one with limits longest ago. There are
/// fewer such ids than cases that need one, and the cases run one after another, so that
/// session's case is over. Everything recorded for it moves to a name of its own, which
/// keeps its observations and leaves the id with no script and no requests.
fn retire_oldest_limited_model(state: &mut State) {
    let session = state.limited_sessions.remove(0);
    let id = state.sessions[&session].clone();
    let retired = format!("{id}#{session}");
    for request in &mut state.requests {
        if request["model"] == id.as_str() {
            request["model"] = json!(retired);
        }
    }
    for request in &mut state.raw {
        if request.model == id {
            request.model.clone_from(&retired);
        }
    }
    if let Some(script) = state.scripts.remove(&id) {
        state.scripts.insert(retired.clone(), script);
    }
    if let Some(answered) = state.answered.remove(&id) {
        state.answered.insert(retired.clone(), answered);
    }
    state.fixture_turns.remove(&id);
    state.cut_models.remove(&id);
    state.sessions.insert(session, retired);
}

fn next_script_model_id(host: Host, session: &str, sessions: &BTreeMap<String, String>) -> String {
    if needs_model_limits(host, session) {
        // Each session gets an id of its own, so the loopback server can still select its
        // script by model alone.
        return free_limited_model(sessions)
            .expect("Claude Code fixtures exhausted the models with compaction limits")
            .to_owned();
    }
    script_model_id(host, session, sessions.len())
}

// Claude Code only takes Claude model IDs. For plan notes, OpenCode 2 needs Claude 5
// or later on its Anthropic route to preserve system messages inside the conversation.
// Pi's loopback catalog registers only `script-N` IDs and has no such requirement.
fn script_model_id(host: Host, session: &str, n: usize) -> String {
    if session.contains("signed_tool_") {
        // The signed-tool-change cases need a model that binds signed reasoning to
        // the request prefix.
        bound_claude_id(n)
    } else if host == Host::ClaudeCode && session.starts_with("cf-temperature-") {
        // Claude Code lets every later Claude model think in each request, and Anthropic
        // takes no temperature with thinking, so the gateway then sends none.
        format!("claude-3-5-haiku-20241022-script-{n}")
    } else if host == Host::ClaudeCode
        || (host == Host::OpenCode2 && session.contains("plan_notes_"))
    {
        claude_id(n)
    } else {
        format!("script-{n}")
    }
}

#[test]
fn plan_note_scripts_use_a_model_registered_for_the_host() {
    let plan_notes = "cf-plan_notes_pending_until_reconcile-11";
    let ordinary = "cf-send_promote_turn_ended_first-4";
    assert_eq!(script_model_id(Host::Pi, plan_notes, 2), "script-2");
    assert_eq!(script_model_id(Host::Pi, ordinary, 1), "script-1");
    assert_eq!(
        script_model_id(Host::OpenCode2, plan_notes, 2),
        claude_id(2)
    );
    assert_eq!(script_model_id(Host::ClaudeCode, ordinary, 1), claude_id(1));
    let temperature = "cf-temperature-7";
    assert_eq!(
        script_model_id(Host::ClaudeCode, temperature, 3),
        "claude-3-5-haiku-20241022-script-3"
    );
    assert_eq!(script_model_id(Host::OpenCode2, temperature, 3), "script-3");
}

#[test]
fn a_reused_limited_model_keeps_each_sessions_own_observations() {
    use thalamus_harness_module::claude_code::host::MODEL_LIMITS;

    let mut state = State::default();
    let sessions: Vec<_> = (0..MODEL_LIMITS.len() + 2)
        .map(|n| format!("cf-output_refs_scanning-{n}"))
        .collect();
    for (n, session) in sessions.iter().enumerate() {
        if free_limited_model(&state.sessions).is_none() {
            retire_oldest_limited_model(&mut state);
        }
        let id = next_script_model_id(Host::ClaudeCode, session, &state.sessions);
        assert!(!state.scripts.contains_key(&id), "{session}");
        state.limited_sessions.push(session.clone());
        state.sessions.insert(session.clone(), id.clone());
        state.scripts.insert(id.clone(), Script::default());
        state.answered.insert(id.clone(), n);
        state
            .requests
            .push(json!({"model": id, "temperature": n, "messages": []}));
        assert!(MODEL_LIMITS.iter().any(|&(limited, _, _)| limited == id));
    }
    for (n, session) in sessions.iter().enumerate() {
        let seen = observations(&state, session);
        assert_eq!(seen.len(), 1, "{session}");
        assert_eq!(seen[0].temperature, Some(n as f64), "{session}");
        assert_eq!(state.answered[&state.sessions[session]], n);
    }
}

#[test]
fn claude_code_compaction_scripts_use_distinct_models_with_limits() {
    use thalamus_harness_module::claude_code::host::MODEL_LIMITS;

    let first = "cf-tag_read_non_owner-1";
    let second = "cf-tag_read_unknown_tag-1";
    let first_id = next_script_model_id(Host::ClaudeCode, first, &BTreeMap::new());
    let mut sessions = BTreeMap::from([(first.to_owned(), first_id.clone())]);
    let second_id = next_script_model_id(Host::ClaudeCode, second, &sessions);
    assert_ne!(first_id, second_id);
    for host in [Host::OpenCode2, Host::Pi] {
        assert_eq!(next_script_model_id(host, second, &sessions), "script-1");
    }
    sessions.insert(second.to_owned(), second_id.clone());
    let mid_run = next_script_model_id(Host::ClaudeCode, PLAN_MID_RUN_APPLY_SESSION, &sessions);
    assert_ne!(first_id, mid_run);
    assert_ne!(second_id, mid_run);
    for model in [first_id, second_id, mid_run] {
        assert!(MODEL_LIMITS.iter().any(|&(id, _, _)| id == model));
    }
}

/// The Claude 5 model id of script `n`, which the Anthropic-protocol provider lists.
pub fn claude_id(n: usize) -> String {
    format!("claude-opus-5-script-{n}")
}

/// The Claude Opus 5.5 model id of script `n`, which the Anthropic-protocol provider lists:
/// a model that binds signed reasoning to the request prefix.
pub fn bound_claude_id(n: usize) -> String {
    format!("claude-opus-5-5-script-{n}")
}

/// The signature the scripted model gives reasoning whose text is `text`: one carrying a
/// marker the signed-tool-change cases look for when the text is `SIGNED_<marker>`
/// (`SIGNATURE_<marker>`), and the fixed `conformance` otherwise.
fn signature_of(text: &str) -> String {
    text.strip_prefix("SIGNED_").map_or_else(
        || "conformance".to_owned(),
        |marker| format!("SIGNATURE_{marker}"),
    )
}

pub fn install(shared: &Shared, session: &str, script: Script) {
    let mut state = shared.0.lock().unwrap();
    let id = model_id(&mut state, session);
    for call in script.tool_calls() {
        let mut call = call.clone();
        // In these cases the scripted result is the provider's whole reply, not a text.
        if legacy_envelope_case(session) && call.result.is_object() {
            call.result = json!({(MCP_RESULT): call.result});
        }
        state.calls.insert(call.arguments.to_string(), call);
    }
    // A case that installs its next script counts only the turns it scripted itself.
    let mut script = script;
    for (at, turn) in state.fixture_turns.get(&id).into_iter().flatten() {
        let at = (*at).min(script.turns.len());
        script.turns.insert(at, turn.clone());
    }
    state.scripts.insert(id, script);
}

/// Whether `session` belongs to the kit's program-data cases, whose scripted object results
/// are raw replies in the form providers used before `tool-result/v1`.
pub(super) fn legacy_envelope_case(session: &str) -> bool {
    session.starts_with("cf-tool_result_cut_program_data_")
}

/// Adds `turns` after the turns of `session`'s script. The model picks a request's turn by
/// how many replies the request's history holds, so a session that already ran its script
/// answers its next requests with these.
pub fn append(shared: &Shared, session: &str, turns: Vec<ScriptedTurn>) {
    let mut state = shared.0.lock().unwrap();
    let id = model_id(&mut state, session);
    for turn in &turns {
        for part in &turn.parts {
            if let ScriptedPart::ToolCall(call) = part {
                state.calls.insert(call.arguments.to_string(), call.clone());
            }
        }
    }
    state
        .scripts
        .entry(id)
        .or_insert_with(|| Script { turns: Vec::new() })
        .turns
        .extend(turns);
}

/// Puts `turn` into `session`'s script where the model answers the session's next head
/// request: right after the latest turn any of its requests was answered from. A fixture
/// that makes a turn of its own, such as a person's message that starts a run, has it
/// answered from here, and the turns the case scripted after it still answer the requests
/// the case made them for.
pub fn insert_next(shared: &Shared, session: &str, turn: ScriptedTurn) {
    insert_turns(shared, session, vec![turn]);
}

/// [`insert_next`] for several turns in order. They keep their places when the case
/// installs another script for the session ([`install`]).
pub fn insert_turns(shared: &Shared, session: &str, turns: Vec<ScriptedTurn>) {
    let mut state = shared.0.lock().unwrap();
    let id = model_id(&mut state, session);
    let next = state.answered.get(&id).map_or(0, |last| last + 1);
    for (offset, turn) in turns.into_iter().enumerate() {
        for part in &turn.parts {
            if let ScriptedPart::ToolCall(call) = part {
                state.calls.insert(call.arguments.to_string(), call.clone());
            }
        }
        let script = state
            .scripts
            .entry(id.clone())
            .or_insert_with(|| Script { turns: Vec::new() });
        let at = (next + offset).min(script.turns.len());
        script.turns.insert(at, turn.clone());
        state
            .fixture_turns
            .entry(id.clone())
            .or_default()
            .push((at, turn));
    }
}

#[test]
fn a_fixtures_turns_stay_in_place_when_the_case_installs_its_next_script() {
    let shared = Shared::default();
    let text = |text: &str| ScriptedTurn::new(vec![ScriptedPart::Text(text.into())]);
    let session = "fixture-turns";
    install(
        &shared,
        session,
        Script {
            turns: vec![text("one"), text("two")],
        },
    );
    let id = shared.0.lock().unwrap().sessions[session].clone();
    shared.0.lock().unwrap().answered.insert(id.clone(), 1);
    insert_turns(&shared, session, vec![text("own"), text("own too")]);
    install(
        &shared,
        session,
        Script {
            turns: vec![
                ScriptedTurn::default(),
                ScriptedTurn::default(),
                text("three"),
            ],
        },
    );
    let state = shared.0.lock().unwrap();
    assert_eq!(
        state.scripts[&id].turns[2..],
        [text("own"), text("own too"), text("three")]
    );
}

#[test]
fn program_data_results_are_the_providers_whole_reply() {
    let shared = Shared::default();
    let call = |id: &str, result: Value| {
        ScriptedTurn::new(vec![ScriptedPart::ToolCall(ScriptedToolCall {
            tool_call_id: id.into(),
            tool: "conformance_echo".into(),
            arguments: json!({"marker": id}),
            result,
            hold: false,
        })])
    };
    let envelope = json!({"isError": false, "content": [{"type": "text", "text": "hello world"}]});
    for (session, expected) in [
        (
            "cf-tool_result_cut_program_data_short-1",
            json!({(MCP_RESULT): envelope}),
        ),
        ("cf-tool_result_cut_at_limits-1", envelope.clone()),
    ] {
        let turns = vec![
            call("plain", json!("control")),
            call("reply", envelope.clone()),
        ];
        install(&shared, session, Script { turns });
        let state = shared.0.lock().unwrap();
        let result = |id: &str| {
            state.calls[&json!({"marker": id}).to_string()]
                .result
                .clone()
        };
        assert_eq!(result("plain"), "control", "{session}");
        assert_eq!(result("reply"), expected, "{session}");
    }
}

/// The request's output cap: Anthropic and older OpenAI-compatible requests name it
/// `max_tokens`, OpenAI Chat Completions requests `max_completion_tokens` (Pi's builder
/// writes that one).
pub fn output_cap(request: &Value) -> Option<u64> {
    request["max_tokens"]
        .as_u64()
        .or_else(|| request["max_completion_tokens"].as_u64())
}

/// The turn as the model answers a request capped at `cap` output tokens: when the
/// scripted turn would report more, the answer is cut to `cap` words with `cap` output
/// tokens and ends on the length limit, as a provider ends a capped answer. Returns the
/// answer and whether it was cut.
pub fn capped(turn: &ScriptedTurn, cap: Option<u64>) -> (ScriptedTurn, bool) {
    let Some((cap, usage)) = cap.zip(turn.usage.as_ref()) else {
        return (turn.clone(), false);
    };
    if usage.output_tokens <= cap {
        return (turn.clone(), false);
    }
    let parts = turn
        .parts
        .iter()
        .map(|part| match part {
            ScriptedPart::Text(text) => ScriptedPart::Text(
                text.split_whitespace()
                    .take(cap as usize)
                    .collect::<Vec<_>>()
                    .join(" "),
            ),
            other => other.clone(),
        })
        .collect();
    let usage = ScriptedUsage::new(
        usage.input_tokens,
        usage.cache_read_tokens,
        usage.cache_write_tokens,
        cap,
    );
    (ScriptedTurn::new(parts).with_usage(usage), true)
}

/// What each model request for `session` carried, in the order the model received it.
pub fn observations(state: &State, session: &str) -> Vec<ModelRequestObservation> {
    let Some(model) = state.sessions.get(session) else {
        return Vec::new();
    };
    let withdrawal = state.withdrawal_models.get(session);
    state
        .requests
        .iter()
        .filter(|request| {
            request["model"].as_str().is_some_and(|id| {
                state.mid_run_models.script_model(id) == model
                    || withdrawal.is_some_and(|routes| routes.contains_key(id))
            })
        })
        .map(|request| {
            let tools = request["tools"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|tool| {
                    tool["function"]["name"]
                        .as_str()
                        .or_else(|| tool["name"].as_str())
                        .map(str::to_owned)
                })
                .collect();
            fn texts(value: &Value, out: &mut Vec<String>) {
                match value {
                    Value::String(text) => out.push(text.clone()),
                    Value::Array(values) => {
                        for value in values {
                            texts(value, out);
                        }
                    }
                    Value::Object(object) => {
                        for key in ["content", "text", "reasoning_content", "arguments"] {
                            if let Some(value) = object.get(key) {
                                texts(value, out);
                            }
                        }
                    }
                    _ => {}
                }
            }
            let mut rendered = Vec::new();
            texts(&request["system"], &mut rendered);
            texts(&request["messages"], &mut rendered);
            let mut observation = ModelRequestObservation::new(tools).with_rendered(rendered);
            observation.model = state.mid_run_models.request_selection(request);
            if let Some((id, provider)) = request["model"]
                .as_str()
                .and_then(|id| withdrawal?.get_key_value(id))
            {
                observation.model = Some(cortexkit_role_llm_runner::read::HeadModel::new(
                    provider, id,
                ));
            }
            observation.tool_results = model_tool_results(request);
            observation.temperature = request["temperature"].as_f64();
            // The texts the request carried with system authority: Anthropic's `system`,
            // and system or developer messages on the OpenAI-compatible protocol. A system
            // message carrying the provider's clearing marker (`clear_at:
            // "next_user_message"`, which the cleared-note auth stand-in puts on the notes
            // it places) is a cleared one, observed apart from the lasting ones.
            let mut system = Vec::new();
            let mut cleared = Vec::new();
            texts(&request["system"], &mut system);
            for message in request["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|message| matches!(message["role"].as_str(), Some("system" | "developer")))
            {
                if message["clear_at"] == CLEAR_AT_NEXT_USER_MESSAGE {
                    texts(&message["content"], &mut cleared);
                } else {
                    texts(&message["content"], &mut system);
                }
            }
            observation.system_text = Some(system);
            observation.cleared_system_text = Some(cleared);
            // The submit_result tool's input schema as the request sent it, in either the
            // OpenAI-compatible (`function.parameters`) or Anthropic (`input_schema`) shape.
            if let Some(schema) =
                request["tools"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find_map(|tool| {
                        let named = tool["function"]["name"]
                            .as_str()
                            .or_else(|| tool["name"].as_str());
                        (named == Some("submit_result"))
                            .then(|| {
                                tool["function"]
                                    .get("parameters")
                                    .or_else(|| tool.get("input_schema"))
                            })
                            .flatten()
                            .cloned()
                    })
            {
                observation = observation.with_submit_result_schema(schema);
            }
            match output_cap(request) {
                Some(cap) => observation.with_max_output_tokens(cap),
                None => observation,
            }
        })
        .collect()
}

/// Read result messages from Chat Completions and result blocks from Anthropic Messages.
fn model_tool_results(request: &Value) -> Vec<ModelToolResultObservation> {
    let mut results = Vec::new();
    for message in request["messages"].as_array().into_iter().flatten() {
        if message["role"] == "tool" {
            if let Some(id) = message["tool_call_id"].as_str() {
                results.push(model_tool_result(id, None, &message["content"]));
            }
        } else if message["role"] == "user" {
            for block in message["content"].as_array().into_iter().flatten() {
                if block["type"] == "tool_result" {
                    if let Some(id) = block["tool_use_id"].as_str() {
                        results.push(model_tool_result(
                            id,
                            Some(block["is_error"] == true),
                            &block["content"],
                        ));
                    }
                }
            }
        }
    }
    results
}

fn model_tool_result(
    id: &str,
    is_error: Option<bool>,
    content: &Value,
) -> ModelToolResultObservation {
    let parts: Vec<&str> = match content {
        Value::String(text) => vec![text],
        Value::Array(parts) => parts
            .iter()
            .filter(|part| part["type"] == "text")
            .filter_map(|part| part["text"].as_str())
            .collect(),
        _ => Vec::new(),
    };
    let mut rendered_error = false;
    let mut code = None;
    let mut rendered_text = String::new();
    // Chat Completions has no native error flag. A host can render a failed call as
    // an error envelope, error text, or the JSON outcome from the runner.
    for part in parts {
        let envelope = if is_error.is_none() {
            serde_json::from_str::<Value>(part).ok()
        } else {
            None
        };
        let message = envelope
            .as_ref()
            .and_then(|value| value.get("error")?.get("message")?.as_str());
        rendered_error |= message.is_some();
        let text = message.unwrap_or(part);
        rendered_text.push_str(text);
        let unprefixed = text.strip_prefix("Error: ");
        rendered_error |= unprefixed.is_some();
        let text = unprefixed.unwrap_or(text);
        let (failed, reason) = match serde_json::from_str::<Outcome>(text) {
            Ok(Outcome::Completed { .. }) => (false, None),
            Ok(Outcome::OutcomeUnknown { .. }) => (true, Some(OUTCOME_UNKNOWN.to_owned())),
            Ok(Outcome::ProviderError { code, .. }) => (true, Some(code)),
            Ok(_) => (true, None),
            Err(_) if text == "The connection to the tool provider closed during the call. Its outcome is unknown; check its effects before repeating it." => {
                (true, Some(OUTCOME_UNKNOWN.to_owned()))
            }
            Err(_) if message.is_some() && text == "this call may have run; check its effects before repeating it" => {
                (true, Some(OUTCOME_UNKNOWN.to_owned()))
            }
            // The real hosts use their own text for a length-cut call, not a wire
            // error code. Report its observed meaning without changing that text.
            Err(_) if text.contains("output token limit (stop reason: length) was reached before you could complete the arguments")
                || text.contains("the response hit the output token limit, so its arguments may be truncated")
                || (text.starts_with("<tool_use_error>InputValidationError:") && text.contains("could not be parsed as JSON")) =>
            {
                (true, Some(cortexkit_role_llm_runner::errors::tool_result_reasons::ARGUMENTS_INCOMPLETE.to_owned()))
            }
            Err(_) => (false, None),
        };
        rendered_error |= failed;
        code = code.or(reason);
    }
    let is_error = is_error.unwrap_or(rendered_error);
    ModelToolResultObservation::new(id, is_error, code.filter(|_| is_error), rendered_text)
}

pub fn select<'a>(script: &'a Script, request: &Value) -> Result<&'a ScriptedTurn, String> {
    let messages = request["messages"]
        .as_array()
        .ok_or("model request lacks messages")?;
    let index = messages.iter().filter(|m| m["role"] == "assistant").count();
    script
        .turns
        .get(index)
        .ok_or_else(|| format!("script exhausted at assistant history index {index}"))
}

/// The turn index a model request is answered from. A head's request is answered from
/// its assistant history ([`select`]). A fork's request carries the head's history, not
/// its own place in the script, so it takes the turn after the last one any request of
/// the model was answered from: the kit scripts a fork's answers after the head's turns
/// that came before it, in the order the requests are made. So does a head whose compaction
/// view leaves replies out of its requests ([`State::cut_models`]).
pub fn turn_index(state: &State, model: &str, fork: bool, request: &Value) -> Option<usize> {
    if fork || state.cut_models.contains(model) {
        return Some(state.answered.get(model).map_or(0, |last| last + 1));
    }
    let messages = request["messages"]
        .as_array()
        .or_else(|| request["input"].as_array())?;
    Some(messages.iter().filter(|m| m["role"] == "assistant").count())
}

/// The id each part of `turn` that is a tool call goes out under, by part index (`None`
/// for any other part). The kit's call ids are display only, and a case may mint several
/// calls of one answer under one label; but the calls of one model answer need ids of
/// their own: OpenCode refuses an answer whose calls share an id ("Duplicate tool input
/// start") and runs none of them. So a repeat within the turn goes out as the first
/// unused `<id>-<n>`, from `n` = 2. A call's first use of an id keeps it, and ids are
/// never changed across turns, which cases reuse on purpose.
pub fn wire_call_ids(turn: &ScriptedTurn) -> Vec<Option<String>> {
    let mut used = std::collections::BTreeSet::new();
    turn.parts
        .iter()
        .map(|part| match part {
            ScriptedPart::ToolCall(call) => {
                let mut id = call.tool_call_id.clone();
                let mut n = 2;
                while !used.insert(id.clone()) {
                    id = format!("{}-{n}", call.tool_call_id);
                    n += 1;
                }
                Some(id)
            }
            _ => None,
        })
        .collect()
}

pub fn chunks(turn: &ScriptedTurn, cut: bool) -> Vec<Value> {
    let mut chunks = Vec::new();
    let mut tool_index = 0;
    let ids = wire_call_ids(turn);
    for (part, id) in turn.parts.iter().zip(&ids) {
        let delta = match part {
            ScriptedPart::Text(text) => json!({"content":text}),
            ScriptedPart::Reasoning(text) => json!({"reasoning_content":text}),
            ScriptedPart::ToolCall(call) => {
                let args = turn
                    .tool_argument_prefix(&call.tool_call_id)
                    .map(str::to_owned)
                    .unwrap_or_else(|| call.arguments.to_string());
                let value = json!({"tool_calls":[{"index":tool_index,"id":id,"type":"function","function":{"name":call.tool,"arguments":args}}]});
                tool_index += 1;
                value
            }
        };
        chunks.push(json!({"id":"conformance","object":"chat.completion.chunk","created":1,"choices":[{"index":0,"delta":delta,"finish_reason":null}]}));
    }
    let reason = if cut {
        "length"
    } else {
        // Pi receives Chat Completions even when the test script names an Anthropic stop reason.
        match turn.finish_reason.as_deref() {
            Some("end_turn") => "stop",
            Some("max_tokens") => "length",
            Some("tool_use") => "tool_calls",
            Some(other) => other,
            None if tool_index > 0 => "tool_calls",
            None => "stop",
        }
    };
    let mut end = json!({"id":"conformance","object":"chat.completion.chunk","created":1,"choices":[{"index":0,"delta":{},"finish_reason":reason}]});
    if let Some(usage) = &turn.usage {
        end["usage"] = json!({"prompt_tokens":usage.input_tokens,"completion_tokens":usage.output_tokens,"total_tokens":usage.input_tokens + usage.output_tokens,"prompt_tokens_details":{"cached_tokens":usage.cache_read_tokens}});
    }
    chunks.push(end);
    chunks
}

/// Whether the script runs on the Anthropic-protocol provider ([`anthropic_events`]):
/// when any turn reports usage or a finish reason, or holds two text parts.
/// OpenAI-compatible usage has no cache-write count (`@ai-sdk/openai-compatible` leaves
/// `cacheWrite` undefined), so only the Anthropic protocol carries every scripted count
/// to OpenCode, and this adapter tells the kit that finish reasons come from that
/// protocol. And an OpenAI-compatible stream carries a turn's text as one `content`
/// field with no block boundaries, so OpenCode stores two scripted text parts as one;
/// the Anthropic protocol sends each as its own content block, which OpenCode keeps as
/// its own part.
pub fn uses_anthropic_protocol(script: &Script) -> bool {
    script.turns.iter().any(|turn| {
        turn.usage.is_some()
            || turn.finish_reason.is_some()
            || turn
                .parts
                .iter()
                .filter(|part| matches!(part, ScriptedPart::Text(_)))
                .count()
                > 1
    })
}

/// The turn's Anthropic `stop_reason`: the length limit when the answer was cut at its
/// cap, the scripted raw reason when the script names one, and otherwise what the
/// content implies.
fn stop_reason(turn: &ScriptedTurn, cut: bool, tools: bool) -> &str {
    if cut {
        "max_tokens"
    } else if let Some(reason) = &turn.finish_reason {
        reason
    } else if tools {
        "tool_use"
    } else {
        "end_turn"
    }
}

/// The turn as an Anthropic Messages stream: `(event, data)` pairs, each part one
/// content block in order. Usage rides as Anthropic reports it: `input_tokens` is the
/// uncached input and the cache reads and writes are separate counts on
/// `message_start`, and `output_tokens` comes on `message_delta`. A turn without usage
/// reports zero input and output, the fields the protocol requires.
pub fn anthropic_events(
    turn: &ScriptedTurn,
    cut: bool,
    close_incomplete: bool,
) -> Vec<(&'static str, Value)> {
    let mut usage = json!({"input_tokens": 0, "output_tokens": 0});
    let mut output = 0;
    if let Some(scripted) = &turn.usage {
        usage = json!({"input_tokens": scripted.input_tokens, "cache_read_input_tokens": scripted.cache_read_tokens, "cache_creation_input_tokens": scripted.cache_write_tokens, "output_tokens": 0});
        output = scripted.output_tokens;
    }
    let mut events = vec![(
        "message_start",
        json!({"type":"message_start","message":{"id":"msg_conformance","type":"message","role":"assistant","model":"conformance","content":[],"stop_reason":null,"stop_sequence":null,"usage":usage}}),
    )];
    let mut tools = false;
    let ids = wire_call_ids(turn);
    // An incomplete tool block has no end marker. Send any completed sibling
    // blocks first so that the unfinished block can be the last one in the stream.
    let has_prefix = |part: &ScriptedPart| {
        matches!(part,
        ScriptedPart::ToolCall(call) if turn.tool_argument_prefix(&call.tool_call_id).is_some())
    };
    let mut parts: Vec<_> = turn.parts.iter().zip(&ids).collect();
    parts.sort_by_key(|(part, _)| has_prefix(part));
    for (index, (part, id)) in parts.into_iter().enumerate() {
        let (block, deltas) = match part {
            ScriptedPart::Text(text) => (
                json!({"type":"text","text":""}),
                vec![json!({"type":"text_delta","text":text})],
            ),
            ScriptedPart::Reasoning(text) => (
                json!({"type":"thinking","thinking":""}),
                vec![
                    json!({"type":"thinking_delta","thinking":text}),
                    json!({"type":"signature_delta","signature":signature_of(text)}),
                ],
            ),
            ScriptedPart::ToolCall(call) => {
                tools = true;
                (
                    json!({"type":"tool_use","id":id,"name":call.tool,"input":{}}),
                    vec![
                        json!({"type":"input_json_delta","partial_json":turn.tool_argument_prefix(&call.tool_call_id).map(str::to_owned).unwrap_or_else(|| call.arguments.to_string())}),
                    ],
                )
            }
        };
        events.push((
            "content_block_start",
            json!({"type":"content_block_start","index":index,"content_block":block}),
        ));
        for delta in deltas {
            events.push((
                "content_block_delta",
                json!({"type":"content_block_delta","index":index,"delta":delta}),
            ));
        }
        if close_incomplete || !has_prefix(part) {
            events.push((
                "content_block_stop",
                json!({"type":"content_block_stop","index":index}),
            ));
        }
    }
    let mut output_usage = json!({"output_tokens": output});
    if let Some(reasoning) = turn.usage.as_ref().and_then(|usage| usage.reasoning_tokens) {
        // Anthropic's output total already includes thinking; the detail is a subset.
        output_usage["output_tokens_details"] = json!({"thinking_tokens": reasoning});
    }
    events.push((
        "message_delta",
        json!({"type":"message_delta","delta":{"stop_reason":stop_reason(turn, cut, tools),"stop_sequence":null},"usage":output_usage}),
    ));
    events.push(("message_stop", json!({"type":"message_stop"})));
    events
}

/// Makes an Anthropic answer's `message_start` message look like one Anthropic sends
/// Claude Code: an id no other answer has, and the model the request named. Claude Code
/// stores each answer under its id, and the module serves a Claude Code session's
/// messages by those ids and each step's model from them, so answers sharing one id
/// would overwrite each other. OpenCode 2's answers keep the fixed id and model, as
/// before.
fn claude_code_answer(message: &mut Value, model: &str) {
    static ANSWERS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let n = ANSWERS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    message["id"] = json!(format!("msg_conformance_{n}"));
    message["model"] = json!(model);
}

pub struct Model {
    pub address: String,
    pub shared: Shared,
    server: Arc<tiny_http::Server>,
    stopped: Arc<std::sync::atomic::AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Model {
    pub fn start() -> Self {
        let server = Arc::new(tiny_http::Server::http("127.0.0.1:0").unwrap());
        let listening = server.server_addr().to_ip().unwrap();
        let (sockets, address) = if std::env::var("KIT_CASES").ok().is_none_or(|cases| {
            cases
                .split(',')
                .any(|case| case == "mid_run_model_unknown_outcome_never_retries_on_the_old_model")
        }) {
            let (sockets, address) = super::rig::mid_run_model::ModelSockets::listen(listening);
            (Some(Arc::new(sockets)), address)
        } else {
            (None, listening.to_string())
        };
        assert_ne!(address.rsplit(':').next().unwrap(), "9999");
        let shared: Shared = Default::default();
        let (copy, state) = (server.clone(), shared.clone());
        let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done = stopped.clone();
        let thread = std::thread::spawn(move || {
            while !done.load(std::sync::atomic::Ordering::SeqCst) {
                if let Ok(Some(request)) = copy.recv_timeout(Duration::from_millis(100)) {
                    let state = state.clone();
                    let sockets = sockets.clone();
                    std::thread::spawn(move || serve(request, state, sockets.as_deref()));
                }
            }
        });
        Self {
            address,
            shared,
            server,
            stopped,
            thread: Some(thread),
        }
    }
}
impl Drop for Model {
    fn drop(&mut self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.server.unblock();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
/// The conformance tools provider's `late_results` answer for one pull: a page of its one
/// feed ([`LateFeed`]), which holds held tool calls' answers and person commands'
/// progress and results alike. The session whose route the pull came on doesn't choose
/// the entries. `None` refuses the pull's cursor.
fn late_results(state: &State, body: &Value) -> Option<Value> {
    state.late.page(&body["request"]["arguments"])
}

/// The capabilities the tools provider is to declare, once they differ from the version
/// it last sent (`sent`). A long poll: it waits up to 20 seconds for a change and then
/// answers the current version either way.
fn catalog_capabilities(shared: &Shared, body: &Value) -> Result<(String, &'static str), String> {
    let sent = body["sent"].as_u64().unwrap_or(0);
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let mut state = shared.0.lock().unwrap();
    while state.catalog.version <= sent && std::time::Instant::now() < deadline {
        state = shared
            .1
            .wait_timeout(state, Duration::from_millis(200))
            .unwrap()
            .0;
    }
    Ok((
        json!({"version": state.catalog.version, "provides": state.catalog.provides}).to_string(),
        "application/json",
    ))
}

fn serve(
    mut request: tiny_http::Request,
    shared: Shared,
    sockets: Option<&super::rig::mid_run_model::ModelSockets>,
) {
    let host = super::host::Host::selected();
    let claude_code = host == super::host::Host::ClaudeCode;
    let mut bytes = Vec::new();
    request.as_reader().read_to_end(&mut bytes).unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    let mut midstream = None;
    let mut stopped_part = None;
    let mut prefix_end = None;
    let answer = if request.url() == "/withdrawal-auth-witness" {
        eprintln!("WITHDRAWAL_AUTH_WITNESS {body}");
        let _ = request.respond(tiny_http::Response::empty(204));
        return;
    } else if matches!(request.url(), "/routing" | "/card-withdrawal") {
        let answer = if request.url() == "/card-withdrawal" {
            super::routing_fixture::withdrawal_answer(&shared, &body)
        } else {
            super::routing_fixture::answer(&shared, &body)
        };
        let (status, body) = match answer {
            Ok(body) => (200, body),
            Err(body) => (409, body),
        };
        let _ = request
            .respond(tiny_http::Response::from_string(body.to_string()).with_status_code(status));
        return;
    } else if request.url() == "/stop-all" {
        match stop_all::answer(&mut shared.0.lock().unwrap(), &body) {
            Ok((failed, answer)) => {
                let response = tiny_http::Response::from_string(answer.to_string())
                    .with_status_code(if failed { 409 } else { 200 })
                    .with_header(
                        tiny_http::Header::from_bytes("Content-Type", "application/json").unwrap(),
                    );
                let _ = request.respond(response);
                return;
            }
            Err(error) => Err(error),
        }
    } else if request.url() == "/native-late" {
        let page = late_results(&shared.0.lock().unwrap(), &body);
        match page {
            Some(page) => Ok((page.to_string(), "application/json")),
            None => {
                // The provider relays this body as its refusal, so the runner reads the
                // feed again from the start.
                let refusal = json!({"code":"cursor_incarnation_changed","message":"the cursor is not one this feed gave out"});
                let response = tiny_http::Response::from_string(refusal.to_string())
                    .with_status_code(409)
                    .with_header(
                        tiny_http::Header::from_bytes("Content-Type", "application/json").unwrap(),
                    );
                let _ = request.respond(response);
                return;
            }
        }
    } else if request.url() == "/catalog-capabilities" {
        catalog_capabilities(&shared, &body)
    } else if request.url() == "/catalog-capabilities/installed" {
        let mut state = shared.0.lock().unwrap();
        if let Some(version) = body["version"].as_u64() {
            if state
                .catalog
                .answered
                .as_ref()
                .is_none_or(|(seen, ..)| *seen <= version)
            {
                state.catalog.answered = Some((
                    version,
                    body["installed"] == true,
                    body["detail"].as_str().unwrap_or_default().to_owned(),
                ));
            }
        }
        shared.1.notify_all();
        Ok(("{}".to_owned(), "application/json"))
    } else if request.url() == "/system-text-default/fetch" {
        let mut state = shared.0.lock().unwrap();
        match body["session"]
            .as_str()
            .and_then(|session| state.system_text_default.get_mut(session))
        {
            None => Err("system-text default fixture not installed".to_owned()),
            Some(fixture) => {
                fixture.calls += 1;
                if let Some(item) = body.get("system_text").filter(|item| !item.is_null()) {
                    fixture.items.push(serde_json::to_vec(item).unwrap());
                }
                Ok(("{}".to_owned(), "application/json"))
            }
        }
    } else if request.url() == "/mid-run-stamp" {
        match body["phase"].as_str() {
            Some(phase @ ("initial" | "replacement")) => {
                shared
                    .0
                    .lock()
                    .unwrap()
                    .mid_run_system_answers
                    .insert(phase.to_owned(), body["answer"].clone());
                Ok(("{}".to_owned(), "application/json"))
            }
            _ => Err("unrecognized mid-run plan stamp phase".into()),
        }
    } else if request.url().starts_with("/user-command/") {
        user_commands::serve(request.url(), &body, &mut shared.0.lock().unwrap())
            .map(|answer| (answer.to_string(), "application/json"))
    } else if request.url() == "/tool-yield" {
        Ok((
            call_yield::answer(&shared, &body["request"]).to_string(),
            "application/json",
        ))
    } else if request.url() == "/tool-withdraw" {
        Ok((
            call_yield::withdrawn(&shared, &body["request"]).to_string(),
            "application/json",
        ))
    } else if request.url() == "/tool-definition" {
        use cortexkit_role_llm_runner_conformance::call_identity::{
            CHANGED_DEFINITION, DISPATCHED_DEFINITION,
        };
        // The tools provider asks for the definition once per `tool.catalog` request.
        shared.0.lock().unwrap().catalog_requests += 1;
        let definition =
            if body["fork_read_only"] != true && shared.0.lock().unwrap().changed_tool_definition {
                CHANGED_DEFINITION
            } else {
                DISPATCHED_DEFINITION
            };
        let schema = definition.input_schema();
        let digest = cortexkit_role_tool_provider::catalog::schema_digest(&schema).unwrap();
        Ok((
            json!({"input_schema":schema,"schema_digest":digest,"semantics":definition.semantics})
                .to_string(),
            "application/json",
        ))
    } else if request.url() == "/tool" {
        let arguments = body
            .get("native_call")
            .map(|call| &call["arguments"])
            .unwrap_or(&body);
        let key = arguments.to_string();
        let mut state = shared.0.lock().unwrap();
        if !state.fork_tools_sessions.is_empty() && body["native_call"].is_object() {
            state.fork_tool_calls.push(body.clone());
        }
        if !state.tool_route_starts.is_empty() {
            if let Some(provider) = body["provider"].as_str() {
                state
                    .tool_route_calls
                    .push((provider.to_owned(), body["native_call"].clone()));
            }
        }
        state.dispatch_pins.insert(
            key.clone(),
            body["native_call"]["schema_pin"]
                .as_str()
                .map(str::to_owned),
        );
        if let Some(call_key) = body["native_call"]["call_key"].as_str() {
            state
                .dispatch_keys
                .entry(key.clone())
                .or_default()
                .push(call_key.to_owned());
        }
        *state.counts.entry(key.clone()).or_default() += 1;
        call_yield::received(&mut state, &key, &body);
        shared.1.notify_all();
        if let Some(session) = body["bind"]["identity"]["session"].as_str() {
            let dispatch = (session.to_owned(), key.clone());
            if let Some(probe) = state.dispatch_formats.get_mut(&dispatch) {
                probe.observe(&body);
            }
            if let Some(outcome) = state.tool_outcomes.remove(&dispatch) {
                let answer = match outcome {
                    ScriptedToolOutcome::ProviderError { message } => {
                        json!({"code":SCRIPTED_TOOL_ERROR,"message":message})
                    }
                    ScriptedToolOutcome::LegacyErrorResult { body } => {
                        json!({(LEGACY_ERROR_RESULT):body})
                    }
                    ScriptedToolOutcome::CutOff => json!({"cut_off":true}),
                    ScriptedToolOutcome::ToolResultV1 { body } => {
                        json!({"conformance_mcp_result":body})
                    }
                    _ => unreachable!("unsupported scripted tool outcome"),
                };
                drop(state);
                let _ = request.respond(
                    tiny_http::Response::from_string(answer.to_string())
                        .with_status_code(409)
                        .with_header(
                            tiny_http::Header::from_bytes("Content-Type", "application/json")
                                .unwrap(),
                        ),
                );
                return;
            }
        }
        if let Some(answer) = held::first(&mut state, &body) {
            Ok((answer.to_string(), "application/json"))
        } else {
            match state.calls.get(&key).cloned() {
                None => Err(format!("unconfigured conformance tool arguments: {body}")),
                Some(call) => {
                    // A held call ends when the kit releases it or, for a call that can
                    // hand back, once its yield is answered (`call_yield::ending`).
                    let deadline = std::time::Instant::now() + Duration::from_secs(120);
                    let waits = |state: &State| {
                        call.hold
                            && !state.released.contains(&key)
                            && call_yield::ending(state, &key).is_none()
                    };
                    while waits(&state) && std::time::Instant::now() < deadline {
                        state = shared
                            .1
                            .wait_timeout(state, Duration::from_millis(100))
                            .unwrap()
                            .0;
                    }
                    if call_yield::ending(&state, &key) == Some(true) {
                        Ok((
                            call_yield::interim(&state, &key).to_string(),
                            "application/json",
                        ))
                    } else if waits(&state) {
                        Err("held tool timed out without release".into())
                    } else {
                        Ok((call.result.to_string(), "application/json"))
                    }
                }
            }
        }
    } else {
        let mut state = shared.0.lock().unwrap();
        state.requests.push(body.clone());
        let model = body["model"].as_str().unwrap_or("").to_owned();
        super::routing_fixture::observe_model(&mut state, &model, request.headers());
        let fork_id = fork_of(request.headers());
        let is_fork = fork_id.is_some();
        state.raw.push(RawRequest {
            model: model.clone(),
            fork_id,
            body: bytes.clone(),
            stand_in_subscription: request.headers().iter().any(|header| {
                header.field.equiv("authorization")
                    && header.value.as_str() == "Bearer thalamus-stand-in-token"
            }),
        });
        if let Some(fault) = state.mid_run_models.model_request(&model) {
            drop(state);
            super::rig::mid_run_model::fault(fault, request, sockets);
            return;
        }
        let script_model = state.mid_run_models.script_model(&model).to_owned();
        let index = turn_index(&state, &script_model, is_fork, &body);
        if let Some(index) = index {
            let last = state.answered.entry(script_model.clone()).or_insert(index);
            *last = (*last).max(index);
        }
        // A held step: the request counts as received at once, and its answer waits
        // for the kit's release (cancellation must reach the runner during the step).
        let mut timed_out = false;
        let hold_retry = state.hold_model_retries.contains(&model);
        if let Some(ticket) = state.model_holds.receive(&model, hold_retry) {
            shared.1.notify_all();
            stopped_part = state.stopped_streams.get(&model).copied();
            if stopped_part.is_some() || state.midstream_models.remove(&model) {
                midstream = Some((model.clone(), ticket));
            } else {
                let deadline = std::time::Instant::now() + Duration::from_secs(120);
                while state.model_holds.is_held(&model, ticket)
                    && std::time::Instant::now() < deadline
                {
                    state = shared
                        .1
                        .wait_timeout(state, Duration::from_millis(100))
                        .unwrap()
                        .0;
                }
                timed_out = state.model_holds.expire(&model, ticket);
            }
        }
        let turn = match state.scripts.get(&script_model) {
            _ if timed_out => Err("held model step timed out without release".into()),
            None => Err(format!("unknown scripted model: {}", body["model"])),
            Some(_) if index.is_none() => Err("model request lacks messages".into()),
            Some(script) => index
                .ok_or_else(|| "model request lacks messages".to_owned())
                .and_then(|index| {
                    script.turns.get(index).ok_or_else(|| {
                        format!("script exhausted at assistant history index {index}")
                    })
                })
                .and_then(|turn| match &turn.model_failure {
                    // A scripted provider failure: a refusal OpenCode doesn't retry.
                    Some(failure) => Err(failure.message.clone()),
                    None => Ok(capped(turn, output_cap(&body))),
                }),
        };
        turn.map(|(turn, cut)| {
            let turn = &turn;
            let mut payload = String::new();
            // Anthropic Messages requests: OpenCode's provider posts to `/v1/messages`, and
            // Claude Code's gateway to `/v1/messages?beta=true`.
            let path = request.url().split('?').next().unwrap_or_default();
            if path.ends_with("/responses") {
                return (
                    speed_response(turn, &model, state.requests.len()),
                    "text/event-stream",
                );
            }
            if path.ends_with("/messages") {
                // Pi and Claude Code use the malformed JSON bytes even with a block
                // stop. OpenCode needs the missing marker to distinguish a cut block
                // from a complete sibling on Messages.
                for (event, mut data) in
                    anthropic_events(turn, cut, host != super::host::Host::OpenCode2)
                {
                    if event == "message_start" && claude_code {
                        claude_code_answer(&mut data["message"], &model);
                    }
                    if event == "message_start" && stopped_part.is_some() {
                        if let Some(usage) = data["message"]["usage"].as_object_mut() {
                            // The held reply reports input but leaves output for its final delta.
                            usage.remove("output_tokens");
                        }
                    }
                    payload.push_str(&format!("event: {event}\ndata: {data}\n\n"));
                    if event == "content_block_stop"
                        && data["index"].as_u64().map(|index| index as usize + 1) == stopped_part
                    {
                        prefix_end = Some(payload.len());
                    }
                }
                return (payload, "text/event-stream");
            }
            // Pi keys step records with the provider response id when present.
            // Reusing the fixture's placeholder id would alias distinct steps.
            let step_response_id = (host == super::host::Host::Pi
                && state
                    .sessions
                    .iter()
                    .any(|(session, id)| session.starts_with("cf-step-events-") && id == &model))
            .then(|| format!("chatcmpl-conformance-{}", state.requests.len()));
            for (index, mut chunk) in chunks(turn, cut).into_iter().enumerate() {
                if let Some(id) = &step_response_id {
                    chunk["id"] = json!(id);
                }
                payload.push_str(&format!("data: {chunk}\n\n"));
                if Some(index + 1) == stopped_part {
                    prefix_end = Some(payload.len());
                }
            }
            payload.push_str("data: [DONE]\n\n");
            (payload, "text/event-stream")
        })
    };
    let (status, payload, content_type) = match answer {
        Ok((payload, content_type)) => (200, payload, content_type),
        Err(error) => (
            400,
            json!({"error":{"message":error,"type":"invalid_request_error"}}).to_string(),
            "application/json",
        ),
    };
    if let Some((model, ticket)) = midstream {
        let reader = midstream::HeldStream::new(payload, shared, model, ticket, prefix_end);
        let response = tiny_http::Response::new(
            tiny_http::StatusCode(status),
            vec![tiny_http::Header::from_bytes("Content-Type", content_type).unwrap()],
            reader,
            None,
            None,
        );
        let _ = request.respond(response);
        return;
    }
    let response = tiny_http::Response::from_string(payload)
        .with_status_code(status)
        .with_header(tiny_http::Header::from_bytes("Content-Type", content_type).unwrap());
    let _ = request.respond(response);
}

fn speed_response(turn: &ScriptedTurn, model: &str, step: usize) -> String {
    let text = turn
        .parts
        .iter()
        .filter_map(|part| match part {
            ScriptedPart::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("");
    let mid = format!("msg_kit_{step}");
    let rid = format!("resp_kit_{step}");
    let item = json!({"id":mid,"type":"message","role":"assistant","status":"completed",
        "content":[{"type":"output_text","text":text,"annotations":[]}]});
    let empty_item =
        json!({"id":mid,"type":"message","role":"assistant","status":"in_progress","content":[]});
    let mut response = json!({"id":rid,"object":"response","created_at":120,"model":model,
        "status":"in_progress","output":[]});
    let mut events = vec![
        ("response.created", json!({"response":response})),
        (
            "response.output_item.added",
            json!({"output_index":0,"item":empty_item}),
        ),
        (
            "response.content_part.added",
            json!({"item_id":mid,"output_index":0,"content_index":0,"part":{"type":"output_text","text":"","annotations":[]}}),
        ),
        (
            "response.output_text.delta",
            json!({"item_id":mid,"output_index":0,"content_index":0,"delta":text}),
        ),
        (
            "response.output_item.done",
            json!({"output_index":0,"item":item}),
        ),
    ];
    response["status"] = json!("completed");
    response["output"] = json!([item]);
    response["service_tier"] = json!("default");
    response["usage"] = json!({"input_tokens":17,"output_tokens":4,"total_tokens":21,
        "input_tokens_details":{"cached_tokens":2},"output_tokens_details":{"reasoning_tokens":0}});
    events.push(("response.completed", json!({"response":response})));
    events
        .into_iter()
        .map(|(kind, mut data)| {
            data["type"] = json!(kind);
            format!("event: {kind}\ndata: {data}\n\n")
        })
        .collect()
}

#[path = "midstream.rs"]
mod midstream;

#[test]
fn late_results_pulls_read_one_feed_whatever_session_route_they_come_on() {
    let mut state = State::default();
    // Two sessions each run the asynchronous command, one after the other, as two kit
    // cases do against one runner.
    for session in ["first", "second"] {
        state
            .user_commands
            .insert(session.into(), user_commands::UserCommandScript::default());
        let invoke = json!({"session":session,"module":"conformance-tools","request":{"name":"user_command.invoke","call_key":format!("{session}-key"),"invocation_id":"i","arguments":{"command":"ctx-wrapup","input":""}}});
        user_commands::serve("/user-command/invoke", &invoke, &mut state).unwrap();
    }
    let pull = |session: &str, since: Value| json!({"session":session,"module":"conformance-tools","request":{"name":"late_results","arguments":{"since":since,"limit":3}}});
    // The runner keeps one cursor for the provider. Having read the first session's
    // three entries through its route, it reads on from that cursor through the second
    // session's route and gets the second session's entries, not nothing.
    let first = late_results(&state, &pull("first", Value::Null)).unwrap();
    assert_eq!(first["entries"][2]["call_key"], "first-key");
    assert_eq!(first["more"], true);
    let second = late_results(&state, &pull("second", first["cursor"].clone())).unwrap();
    let keys: Vec<&Value> = second["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| &entry["call_key"])
        .collect();
    assert_eq!(keys, ["second-key"; 3]);
    assert_eq!(second["entries"][0]["text"], "command-progress-1");
    assert_eq!(second["entries"][1]["text"], "command-progress-2");
    assert_eq!(
        second["entries"][2]["result"]["text"],
        "command-private-result"
    );
    assert_eq!(second["more"], false);
    // A read through a session with no command fixture reads the same feed.
    let held = late_results(&state, &pull("tools", Value::Null)).unwrap();
    assert_eq!(held["entries"], first["entries"]);
    // A cursor the feed never gave out is refused, so the runner reads from the start.
    let mut past = second["cursor"].clone();
    past["seq"] = json!(7);
    assert!(late_results(&state, &pull("second", past)).is_none());
    let mut other = second["cursor"].clone();
    other["provider_incarnation"] = json!("another-feed");
    assert!(late_results(&state, &pull("second", other)).is_none());
}

#[test]
fn script_selection_uses_assistant_history_not_request_count() {
    let script = Script {
        turns: vec![
            ScriptedTurn::new(vec![ScriptedPart::Text("first".into())]),
            ScriptedTurn::new(vec![ScriptedPart::Text("second".into())]),
        ],
    };
    let history =
        json!({"messages":[{"role":"user"},{"role":"assistant"},{"role":"tool"},{"role":"user"}]});
    assert_eq!(select(&script, &history).unwrap(), &script.turns[1]);
    assert!(select(
        &script,
        &json!({"messages":[{"role":"assistant"},{"role":"assistant"}]})
    )
    .is_err());
}

#[test]
fn codec_preserves_text_reasoning_tool_ids_arguments_and_missing_usage() {
    let turn = ScriptedTurn::new(vec![
        ScriptedPart::Text(" a ".into()),
        ScriptedPart::Reasoning("private".into()),
        ScriptedPart::Text("b\n".into()),
        ScriptedPart::ToolCall(ScriptedToolCall {
            tool_call_id: "reused-id".into(),
            tool: "conformance_echo".into(),
            arguments: json!({"x":"é"}),
            result: json!("unused"),
            hold: false,
        }),
    ]);
    let encoded = chunks(&turn, false);
    assert_eq!(encoded[0]["choices"][0]["delta"]["content"], " a ");
    assert_eq!(
        encoded[1]["choices"][0]["delta"]["reasoning_content"],
        "private"
    );
    assert_eq!(encoded[2]["choices"][0]["delta"]["content"], "b\n");
    assert_eq!(
        encoded[3]["choices"][0]["delta"]["tool_calls"][0]["id"],
        "reused-id"
    );
    assert_eq!(
        encoded[3]["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"],
        "{\"x\":\"é\"}"
    );
    assert!(encoded.last().unwrap().get("usage").is_none());
}

/// Calls of one answer sharing a kit id go out under distinct ids, both in the OpenAI
/// chat stream and in the Anthropic messages stream, the first keeping the kit's id; a
/// lone call keeps its id unchanged.
#[test]
fn calls_of_one_answer_sharing_an_id_go_out_under_distinct_ids() {
    let call = |id: &str, marker: &str| {
        ScriptedPart::ToolCall(ScriptedToolCall {
            tool_call_id: id.into(),
            tool: "conformance_echo".into(),
            arguments: json!({"marker": marker}),
            result: json!("unused"),
            hold: true,
        })
    };
    let turn = ScriptedTurn::new(vec![
        call("same", "a"),
        ScriptedPart::Text("between".into()),
        call("same", "b"),
        call("same-2", "c"),
    ]);
    let expected = [
        Some("same".to_owned()),
        None,
        Some("same-2".to_owned()),
        Some("same-2-2".to_owned()),
    ];
    assert_eq!(wire_call_ids(&turn), expected);
    let openai: Vec<Value> = chunks(&turn, false)
        .iter()
        .filter_map(|chunk| {
            chunk["choices"][0]["delta"]["tool_calls"][0]
                .get("id")
                .cloned()
        })
        .collect();
    assert_eq!(openai, [json!("same"), json!("same-2"), json!("same-2-2")]);
    let anthropic: Vec<Value> = anthropic_events(&turn, false, false)
        .iter()
        .filter(|(event, data)| {
            *event == "content_block_start" && data["content_block"]["type"] == "tool_use"
        })
        .map(|(_, data)| data["content_block"]["id"].clone())
        .collect();
    assert_eq!(anthropic, openai);
    let lone = ScriptedTurn::new(vec![call("same", "d")]);
    assert_eq!(wire_call_ids(&lone), [Some("same".to_owned())]);
}

#[test]
fn anthropic_codec_reports_every_scripted_count_and_keeps_part_order() {
    let mut turn = ScriptedTurn::new(vec![
        ScriptedPart::Text("a".into()),
        ScriptedPart::ToolCall(ScriptedToolCall {
            tool_call_id: "id-1".into(),
            tool: "conformance_echo".into(),
            arguments: json!({"x":"é"}),
            result: json!("unused"),
            hold: false,
        }),
    ]);
    turn = turn.with_usage(cortexkit_role_llm_runner_conformance::ScriptedUsage::new(
        11, 101, 7, 13,
    ));
    let events = anthropic_events(&turn, false, false);
    let start = &events[0].1["message"]["usage"];
    assert_eq!(
        (
            start["input_tokens"].clone(),
            start["cache_read_input_tokens"].clone(),
            start["cache_creation_input_tokens"].clone()
        ),
        (json!(11), json!(101), json!(7))
    );
    let names: Vec<_> = events.iter().map(|(name, _)| *name).collect();
    assert_eq!(
        names,
        [
            "message_start",
            "content_block_start",
            "content_block_delta",
            "content_block_stop",
            "content_block_start",
            "content_block_delta",
            "content_block_stop",
            "message_delta",
            "message_stop"
        ]
    );
    assert_eq!(events[2].1["delta"]["text"], "a");
    assert_eq!(events[4].1["content_block"]["id"], "id-1");
    assert_eq!(events[5].1["delta"]["partial_json"], "{\"x\":\"é\"}");
    assert_eq!(events[7].1["usage"]["output_tokens"], 13);
    assert_eq!(events[7].1["delta"]["stop_reason"], "tool_use");
    assert!(uses_anthropic_protocol(&Script { turns: vec![turn] }));
    assert!(!uses_anthropic_protocol(&Script {
        turns: vec![ScriptedTurn::new(vec![])]
    }));
    assert!(!uses_anthropic_protocol(&Script {
        turns: vec![ScriptedTurn::new(vec![ScriptedPart::Text("one".into())])]
    }));
    assert!(uses_anthropic_protocol(&Script {
        turns: vec![ScriptedTurn::new(vec![
            ScriptedPart::Text("one".into()),
            ScriptedPart::Text("two".into()),
        ])]
    }));
}

#[test]
fn model_observations_report_native_tool_results_in_request_order() {
    let mut state = State::default();
    state.sessions.insert("observed".into(), "script-0".into());
    state.requests.push(json!({"model":"script-0","messages":[
        {"role":"user","content":"start"}
    ]}));
    let route_lost = "The connection to the tool provider closed during the call. Its outcome is unknown; check its effects before repeating it.";
    let rendered_error = format!("Error: {route_lost}");
    let provider_error = json!({"outcome":"provider_error","code":"unavailable_fixture",
        "message":"provider refused this call","detail":null})
    .to_string();
    state.requests.push(json!({"model":"script-0","messages":[
        {"role":"assistant","tool_calls":[{"id":"just-a-call"}]},
        {"role":"tool","tool_call_id":"chat-cutoff","content":rendered_error},
        {"role":"tool","tool_call_id":"chat-error","content":provider_error}
    ]}));
    let cutoff = json!({"outcome":"outcome_unknown","code":"provider_route_closed", "message":"the call may have run"}).to_string();
    state.requests.push(json!({"model":"script-0","messages":[
        {"role":"user","content":[
            {"type":"text","text":"not a result"},
            {"type":"tool_result","tool_use_id":"messages-ok","content":"finished"},
            {"type":"tool_result","tool_use_id":"messages-cutoff","is_error":true,
                "content":[{"type":"text","text":cutoff}]}
        ]}
    ]}));

    let observations = observations(&state, "observed");
    assert!(observations[0].tool_results.is_empty());
    assert_eq!(
        observations[1].tool_results,
        [
            ModelToolResultObservation::new(
                "chat-cutoff",
                true,
                Some("outcome_unknown".into()),
                rendered_error
            ),
            ModelToolResultObservation::new(
                "chat-error",
                true,
                Some("unavailable_fixture".into()),
                provider_error
            ),
        ]
    );
    assert_eq!(
        observations[2].tool_results,
        [
            ModelToolResultObservation::new("messages-ok", false, None, "finished"),
            ModelToolResultObservation::new(
                "messages-cutoff",
                true,
                Some("outcome_unknown".into()),
                cutoff
            ),
        ]
    );
}

#[test]
fn opencode_chat_tool_errors_unwrap_the_host_error_message() {
    let provider_message = r#"{"code":"scripted_tool_error","detail":null,"message":"cf-provider-error-message-1","outcome":"provider_error"}"#;
    let cutoff_message = "this call may have run; check its effects before repeating it";
    let request = json!({"messages":[
        {"role":"tool","tool_call_id":"provider-error","content":
            r#"{"error":{"type":"unknown","message":"{\"code\":\"scripted_tool_error\",\"detail\":null,\"message\":\"cf-provider-error-message-1\",\"outcome\":\"provider_error\"}"},"content":[]}"#},
        {"role":"tool","tool_call_id":"cut-off-reply","content":
            r#"{"error":{"type":"unknown","message":"this call may have run; check its effects before repeating it"},"content":[]}"#},
        {"role":"tool","tool_call_id":"not-an-envelope","content":
            r#"{"error":"sample data, not a tool error","message":"not nested"}"#},
        {"role":"tool","tool_call_id":"not-a-message","content":
            r#"{"error":{"type":"unknown","message":42},"content":[]}"#}
    ]});
    assert_eq!(
        model_tool_results(&request),
        [
            ModelToolResultObservation::new(
                "provider-error",
                true,
                Some("scripted_tool_error".into()),
                provider_message
            ),
            ModelToolResultObservation::new(
                "cut-off-reply",
                true,
                Some("outcome_unknown".into()),
                cutoff_message
            ),
            ModelToolResultObservation::new(
                "not-an-envelope",
                false,
                None,
                r#"{"error":"sample data, not a tool error","message":"not nested"}"#
            ),
            ModelToolResultObservation::new(
                "not-a-message",
                false,
                None,
                r#"{"error":{"type":"unknown","message":42},"content":[]}"#
            ),
        ]
    );
}

#[test]
fn anthropic_reasoning_is_a_breakdown_of_output_tokens() {
    for reasoning in [None, Some(7)] {
        let mut usage = cortexkit_role_llm_runner_conformance::ScriptedUsage::new(11, 101, 7, 13);
        if let Some(reasoning) = reasoning {
            usage = usage.with_reasoning_tokens(reasoning);
        }
        let turn = ScriptedTurn::new(vec![ScriptedPart::Text("answer".into())]).with_usage(usage);
        let events = anthropic_events(&turn, false, false);
        let terminal = &events
            .iter()
            .find(|(name, _)| *name == "message_delta")
            .unwrap()
            .1["usage"];
        assert_eq!(terminal["output_tokens"], 13);
        assert_eq!(
            terminal["output_tokens_details"]["thinking_tokens"].as_u64(),
            reasoning
        );
    }
}

#[test]
fn loopback_model_survives_idle_windows_and_executes_scripted_tool_results() {
    use std::io::{Read, Write};
    let model = Model::start();
    let args = json!({"marker":"http-control"});
    install(
        &model.shared,
        "idle",
        Script {
            turns: vec![ScriptedTurn::new(vec![ScriptedPart::ToolCall(
                ScriptedToolCall {
                    tool_call_id: "call".into(),
                    tool: "conformance_echo".into(),
                    arguments: args.clone(),
                    result: json!({"value":"exact-result"}),
                    hold: false,
                },
            )])],
        },
    );
    std::thread::sleep(Duration::from_millis(250));
    let post = |path: &str, body: Value| {
        let mut stream = std::net::TcpStream::connect(&model.address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let body = body.to_string();
        write!(stream, "POST {path} HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", model.address, body.len()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    };
    // The host selects the registered script name, even in this loopback HTTP test.
    let id = model.shared.0.lock().unwrap().sessions["idle"].clone();
    assert!(post(
        "/v1/chat/completions",
        json!({"model":id,"messages":[{"role":"user","content":"start"}],"stream":true})
    )
    .contains("conformance_echo"));
    use cortexkit_role_llm_runner_conformance::call_identity::{
        CHANGED_DEFINITION, DISPATCHED_DEFINITION,
    };
    let before = post("/tool-definition", json!({}));
    let before: Value = serde_json::from_str(before.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    assert_eq!(before["input_schema"], DISPATCHED_DEFINITION.input_schema());
    assert!(post(
        "/tool",
        json!({"native_call":{"arguments":args,"schema_pin":DISPATCHED_DEFINITION.schema_pin}})
    )
    .contains("exact-result"));
    assert_eq!(
        model.shared.0.lock().unwrap().dispatch_pins[&args.to_string()].as_deref(),
        Some(DISPATCHED_DEFINITION.schema_pin)
    );
    model.shared.0.lock().unwrap().changed_tool_definition = true;
    let changed = post("/tool-definition", json!({}));
    let changed: Value = serde_json::from_str(changed.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    assert_eq!(changed["input_schema"], CHANGED_DEFINITION.input_schema());
    assert_ne!(before["schema_digest"], changed["schema_digest"]);
    assert_eq!(changed["semantics"], 2);
    assert_eq!(
        model.shared.0.lock().unwrap().dispatch_pins[&args.to_string()].as_deref(),
        Some(DISPATCHED_DEFINITION.schema_pin)
    );
    assert_eq!(model.shared.0.lock().unwrap().counts[&args.to_string()], 1);
    assert_eq!(model.shared.0.lock().unwrap().requests.len(), 1);

    let tool = |session: &str| {
        post(
            "/tool",
            json!({"native_call":{"arguments":args},"bind":{"identity":{"session":session}}}),
        )
    };
    for (outcome, expected) in [
        (
            ScriptedToolOutcome::ProviderError {
                message: "scripted failure".into(),
            },
            json!({"code":"scripted_tool_error","message":"scripted failure"}),
        ),
        (
            ScriptedToolOutcome::LegacyErrorResult {
                body: json!("failed 😀\n"),
            },
            json!({"legacy_error_result":"failed 😀\n"}),
        ),
        (ScriptedToolOutcome::CutOff, json!({"cut_off":true})),
    ] {
        model
            .shared
            .0
            .lock()
            .unwrap()
            .tool_outcomes
            .insert(("idle".into(), args.to_string()), outcome);
        assert!(tool("another-session").contains("exact-result"));
        let reply = tool("idle");
        assert!(reply.starts_with("HTTP/1.1 409"), "{reply}");
        assert_eq!(
            serde_json::from_str::<Value>(reply.split_once("\r\n\r\n").unwrap().1).unwrap(),
            expected
        );
        assert!(tool("idle").contains("exact-result"));
    }
    assert_eq!(model.shared.0.lock().unwrap().counts[&args.to_string()], 10);
}

#[test]
fn a_capped_request_gets_a_cut_answer_reporting_at_most_the_cap() {
    let turn = ScriptedTurn::new(vec![ScriptedPart::Text(
        "one two three four five six seven".into(),
    )])
    .with_usage(ScriptedUsage::new(1, 0, 0, 7));
    let (cut, was_cut) = capped(&turn, Some(3));
    assert!(was_cut);
    assert_eq!(cut.parts, vec![ScriptedPart::Text("one two three".into())]);
    assert_eq!(cut.usage.as_ref().unwrap().output_tokens, 3);
    let end = chunks(&cut, was_cut).pop().unwrap();
    assert_eq!(end["choices"][0]["finish_reason"], "length");
    assert_eq!(end["usage"]["completion_tokens"], 3);
    // Under or without the cap, the scripted answer goes out whole.
    assert_eq!(capped(&turn, Some(7)), (turn.clone(), false));
    assert_eq!(capped(&turn, None), (turn.clone(), false));
}

#[test]
fn chat_completion_chunks_use_chat_finish_reasons() {
    for (anthropic, chat) in [
        ("end_turn", "stop"),
        ("max_tokens", "length"),
        ("tool_use", "tool_calls"),
        ("provider_specific", "provider_specific"),
    ] {
        let turn = ScriptedTurn::new(Vec::new()).with_finish_reason(anthropic);
        let end = chunks(&turn, false).pop().unwrap();
        assert_eq!(end["choices"][0]["finish_reason"], chat);
    }
}

/// Every answer Claude Code is sent has an id of its own and names the model the request
/// asked for, as Anthropic's do: the module keys a Claude Code session's messages by them.
#[test]
fn claude_code_answers_have_distinct_ids_and_the_requested_model() {
    let start = |turn: &ScriptedTurn| {
        let (_, mut data) = anthropic_events(turn, false, false).remove(0);
        claude_code_answer(&mut data["message"], "claude-opus-5-script-7");
        data["message"].clone()
    };
    let turn = ScriptedTurn::new(vec![ScriptedPart::Text("same answer".into())]);
    let (first, second) = (start(&turn), start(&turn));
    assert_ne!(first["id"], second["id"]);
    assert!(first["id"].as_str().unwrap().starts_with("msg_"));
    assert_eq!(first["model"], "claude-opus-5-script-7");
}

#[test]
fn output_limit_scripts_preserve_the_argument_prefix_and_the_complete_sibling() {
    let call = |id: &str| {
        ScriptedPart::ToolCall(cortexkit_role_llm_runner_conformance::ScriptedToolCall {
            tool_call_id: id.into(),
            tool: "conformance_echo".into(),
            arguments: json!({"marker":"x"}),
            result: json!({"ok":true}),
            hold: false,
        })
    };
    let prefix = "{\"marker\":\"x\"";
    let turn = ScriptedTurn::new(vec![call("cut"), call("complete")])
        .with_tool_argument_prefix("cut", prefix)
        .with_finish_reason("max_tokens");
    let events = anthropic_events(&turn, false, false);
    assert_eq!(events[1].1["content_block"]["id"], "complete");
    assert_eq!(events[3].0, "content_block_stop");
    assert_eq!(events[4].1["content_block"]["id"], "cut");
    assert_eq!(events[5].1["delta"]["partial_json"], prefix);
    assert_eq!(events[6].1["delta"]["stop_reason"], "max_tokens");
    let events = anthropic_events(&turn, false, true);
    assert_eq!(events[6].0, "content_block_stop");
    assert_eq!(events[6].1["index"], 1);
}

#[test]
fn output_limit_observations_recognize_native_error_text_without_rewriting_it() {
    for text in [
        "The tool call was not executed because the output token limit (stop reason: length) was reached before you could complete the arguments.",
        "Tool call \"echo\" was not executed: the response hit the output token limit, so its arguments may be truncated. Re-issue the tool call with complete arguments.",
        "<tool_use_error>InputValidationError: echo was called with input that could not be parsed as JSON.</tool_use_error>",
    ] {
        let result = model_tool_result("cut", Some(true), &json!(text));
        assert!(result.is_error);
        assert_eq!(result.code.as_deref(), Some("arguments_incomplete"));
        assert_eq!(result.text, text);
    }
}
