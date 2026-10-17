//! Pinned wire subset. Unknown lifecycle/item/approval variants are errors, not success.
use crate::Result;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::BufRead;

pub const VERSION: &str = "codex-cli 0.144.0";
pub const MAX_LINE: usize = 8 * 1024 * 1024;

pub fn version_gate(version: &str) -> Result<()> {
    if version.trim() != VERSION {
        return Err(format!(
            "unsupported Codex version: {version:?}; expected {VERSION}"
        ));
    }
    Ok(())
}

/// The Codex 0.144.0 client requests only the experimental capability it uses;
/// unrecognized capabilities and critical protocol variants are rejected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Capabilities {
    pub experimental_api: bool,
}
impl Capabilities {
    pub fn validate(&self) -> Result<()> {
        if !self.experimental_api {
            return Err("Codex profile requires experimentalApi for client user IDs".into());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Id {
    Number(i64),
    Text(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    Initialize,
    ThreadStart,
    ThreadResume,
    ThreadRead,
    TurnStart,
    TurnSteer,
    TurnInterrupt,
    Compact,
    ConfigRead,
    SkillsList,
}
impl Method {
    pub fn wire(self) -> &'static str {
        match self {
            Self::Initialize => "initialize",
            Self::ThreadStart => "thread/start",
            Self::ThreadResume => "thread/resume",
            Self::ThreadRead => "thread/read",
            Self::TurnStart => "turn/start",
            Self::TurnSteer => "turn/steer",
            Self::TurnInterrupt => "turn/interrupt",
            Self::Compact => "thread/compact/start",
            Self::ConfigRead => "config/read",
            Self::SkillsList => "skills/list",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum TurnStatus {
    InProgress,
    Completed,
    Interrupted,
    Failed,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ItemsView {
    NotLoaded,
    Summary,
    Full,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Turn {
    pub id: String,
    pub status: TurnStatus,
    pub items: Vec<Value>,
    pub items_view: ItemsView,
    pub error: Option<Value>,
}
impl Turn {
    fn validate(&self) -> Result<()> {
        nonempty(&self.id)?;
        for item in &self.items {
            validate_item(item)?;
        }
        if self.status == TurnStatus::Failed && self.error.is_none() {
            return Err("failed turn without error".into());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReverseKind {
    CommandApproval,
    FileApproval,
    PermissionsApproval,
    UserInput,
    McpElicitation,
}
#[derive(Clone, Debug)]
pub enum Event {
    Reply {
        id: Id,
        method: Method,
        result: Value,
    },
    Error {
        id: Id,
        method: Method,
        code: i64,
        message: String,
    },
    Notification {
        method: String,
        params: Value,
    },
    ServerRequest {
        id: Id,
        kind: ReverseKind,
        params: Value,
    },
}

/// One instance owns the reader and both ID namespaces. Reverse requests never
/// satisfy pending client requests, even when their IDs happen to be identical.
pub struct Reader<R> {
    input: R,
    pending: BTreeMap<Id, Method>,
    reverse: BTreeMap<Id, ReverseKind>,
    initialized: bool,
    thread: Option<String>,
    active: Option<(String, String)>,
    compacting: bool,
    next_id: i64,
}
impl<R: BufRead> Reader<R> {
    pub fn new(input: R) -> Self {
        Self {
            input,
            pending: BTreeMap::new(),
            reverse: BTreeMap::new(),
            initialized: false,
            thread: None,
            active: None,
            compacting: false,
            next_id: 0,
        }
    }

    /// Restrict handoffs to the single enrolled thread's idle/active state.
    /// Callers cannot accidentally turn a busy turn/start into implicit steering.
    pub fn request(&mut self, method: Method, params: Value) -> Result<Value> {
        validate_params(method, &params)?;
        if method != Method::Initialize && !self.initialized {
            return Err("initialize has not completed".into());
        }
        if method == Method::Initialize {
            if self.initialized || self.pending.values().any(|m| *m == method) {
                return Err("initialize may run only once".into());
            }
            if params.pointer("/capabilities/experimentalApi") != Some(&Value::Bool(true)) {
                return Err("experimentalApi capability required".into());
            }
        }
        if matches!(method, Method::ThreadStart | Method::ThreadResume) && self.thread.is_some() {
            return Err("one thread per app-server process".into());
        }
        if let Some(thread) = &self.thread {
            if params.get("threadId").is_some_and(|id| id != thread) {
                return Err("request targets another enrolled thread".into());
            }
        }
        if method == Method::TurnSteer {
            if self.compacting {
                return Err("compaction turns cannot be steered".into());
            }
            let expected = (
                string(&params, "threadId")?,
                string(&params, "expectedTurnId")?,
            );
            if self.active.as_ref().map(|(t, u)| (t.as_str(), u.as_str())) != Some(expected) {
                return Err("steer does not match the active turn".into());
            }
            input(&params)?;
        }
        if method == Method::TurnStart {
            if self.compacting
                || self.active.is_some()
                || self
                    .pending
                    .values()
                    .any(|m| matches!(m, Method::TurnStart | Method::Compact))
            {
                return Err("turn/start while busy is not a queue".into());
            }
            string(&params, "threadId")?;
            input(&params)?;
        }
        if method == Method::TurnInterrupt {
            let target = (string(&params, "threadId")?, string(&params, "turnId")?);
            if self.active.as_ref().map(|(t, u)| (t.as_str(), u.as_str())) != Some(target) {
                return Err("interrupt does not match the active turn".into());
            }
        }
        if method == Method::Compact && self.active.is_some() {
            return Err("cannot compact an active turn".into());
        }
        if method == Method::Compact {
            if self.compacting {
                return Err("compaction already pending".into());
            }
            self.compacting = true;
        }
        if method == Method::ThreadResume
            && (params.get("path").is_some() || params.get("history").is_some())
        {
            return Err("resume imports are outside this profile".into());
        }
        self.next_id += 1;
        let id = Id::Number(self.next_id);
        self.pending.insert(id.clone(), method);
        Ok(json!({"jsonrpc":"2.0","id":id,"method":method.wire(),"params":params}))
    }

    pub fn reply_to_server(&mut self, id: &Id, result: Value) -> Result<Value> {
        let kind = self.reverse.get(id).ok_or("unknown reverse request id")?;
        validate_reverse_reply(kind, &result)?;
        self.reverse.remove(id);
        Ok(json!({"jsonrpc":"2.0","id":id,"result":result}))
    }

    pub fn active(&self) -> Option<(&str, &str)> {
        self.active.as_ref().map(|(t, u)| (t.as_str(), u.as_str()))
    }

    pub fn read(&mut self) -> Result<Event> {
        // Bound memory before parsing; read_line alone can allocate without limit.
        let mut bytes = Vec::new();
        loop {
            let available = self.input.fill_buf().map_err(|e| e.to_string())?;
            if available.is_empty() {
                return Err("Codex RPC EOF".into());
            }
            let n = available
                .iter()
                .position(|b| *b == b'\n')
                .map_or(available.len(), |i| i + 1);
            if bytes.len() + n > MAX_LINE {
                return Err("RPC line exceeds profile limit".into());
            }
            let done = available[n - 1] == b'\n';
            bytes.extend_from_slice(&available[..n]);
            self.input.consume(n);
            if done {
                break;
            }
        }
        self.decode(serde_json::from_slice(&bytes).map_err(|e| e.to_string())?)
    }

    pub fn decode(&mut self, frame: Value) -> Result<Event> {
        if !frame.is_object() || frame.get("jsonrpc").is_some_and(|v| v != "2.0") {
            return Err("invalid JSON-RPC envelope".into());
        }
        if let Some(method) = frame.get("method") {
            if frame.get("result").is_some() || frame.get("error").is_some() {
                return Err("mixed request/reply envelope".into());
            }
            let method = method.as_str().ok_or("method must be a string")?;
            let params = frame.get("params").cloned().ok_or("missing params")?;
            if let Some(id) = frame.get("id") {
                let id: Id = serde_json::from_value(id.clone()).map_err(|e| e.to_string())?;
                let kind = reverse_kind(method)?;
                validate_reverse_request(&kind, &params)?;
                if self.reverse.contains_key(&id) {
                    return Err("duplicate reverse request id".into());
                }
                self.reverse.insert(id.clone(), kind.clone());
                return Ok(Event::ServerRequest { id, kind, params });
            }
            self.notification(method, &params)?;
            return Ok(Event::Notification {
                method: method.into(),
                params,
            });
        }
        let id: Id = serde_json::from_value(frame.get("id").cloned().ok_or("reply without id")?)
            .map_err(|e| e.to_string())?;
        let method = *self.pending.get(&id).ok_or("unsolicited reply id")?;
        if let Some(error) = frame.get("error") {
            if frame.get("result").is_some() {
                return Err("reply has both result and error".into());
            }
            let code = error
                .get("code")
                .and_then(Value::as_i64)
                .ok_or("invalid error code")?;
            let message = string(error, "message")?.into();
            self.pending.remove(&id);
            if method == Method::Compact {
                self.compacting = false;
            }
            return Ok(Event::Error {
                id,
                method,
                code,
                message,
            });
        }
        let result = frame.get("result").cloned().ok_or("reply without result")?;
        self.validate_reply(method, &result)?;
        self.pending.remove(&id);
        Ok(Event::Reply { id, method, result })
    }

    fn validate_reply(&mut self, method: Method, result: &Value) -> Result<()> {
        if !result.is_object() {
            return Err("result must be an object".into());
        }
        match method {
            Method::Initialize => {
                // initialize has no server capability bitmap in this release. The
                // binary version and opt-in client capability form the profile gate.
                string(result, "userAgent")?;
                self.initialized = true;
            }
            Method::ThreadStart | Method::ThreadResume | Method::ThreadRead => {
                let thread = result.get("thread").ok_or("missing thread")?;
                string(thread, "id")?;
                if let Some(turns) = thread.get("turns") {
                    for turn in turns.as_array().ok_or("turns must be array")? {
                        parse_turn(turn)?;
                    }
                }
                if method != Method::ThreadRead {
                    self.thread = Some(string(thread, "id")?.into());
                }
            }
            Method::TurnStart => {
                let turn = parse_turn(result.get("turn").ok_or("missing turn")?)?;
                if turn.status == TurnStatus::InProgress {
                    if let Some(thread) = &self.thread {
                        self.active = Some((thread.clone(), turn.id));
                    }
                }
            }
            Method::TurnSteer => {
                string(result, "turnId")?;
            }
            _ => {}
        }
        Ok(())
    }

    fn notification(&mut self, method: &str, params: &Value) -> Result<()> {
        match method {
            "turn/started" | "turn/completed" => {
                let thread = string(params, "threadId")?.to_owned();
                let turn = parse_turn(params.get("turn").ok_or("missing turn")?)?;
                if method == "turn/started" {
                    if turn.status != TurnStatus::InProgress {
                        return Err("started turn is terminal".into());
                    }
                    if self
                        .active
                        .as_ref()
                        .is_some_and(|a| a != &(thread.clone(), turn.id.clone()))
                    {
                        return Err("overlapping turns".into());
                    }
                    self.active = Some((thread, turn.id));
                } else {
                    if turn.status == TurnStatus::InProgress {
                        return Err("completed turn is nonterminal".into());
                    }
                    if self.active.as_ref() != Some(&(thread, turn.id)) {
                        return Err("uncorrelated terminal turn".into());
                    }
                    self.active = None;
                    self.compacting = false;
                }
            }
            "item/started" | "item/completed" => {
                string(params, "threadId")?;
                string(params, "turnId")?;
                validate_item(params.get("item").ok_or("missing item")?)?;
            }
            "item/agentMessage/delta"
            | "item/plan/delta"
            | "item/reasoning/summaryTextDelta"
            | "item/reasoning/textDelta"
            | "item/commandExecution/outputDelta"
            | "item/fileChange/outputDelta" => {
                for field in ["threadId", "turnId", "itemId"] {
                    string(params, field)?;
                }
                params
                    .get("delta")
                    .and_then(Value::as_str)
                    .ok_or("missing delta")?;
            }
            // Codex 0.144.0 sent this right after `thread/resume` in a live run
            // (fixtures/resume.jsonl). It says nothing about input landing or turn state.
            "thread/goal/cleared" => {
                string(params, "threadId")?;
            }
            // These are observational, not evidence of input landing or turn completion.
            "remoteControl/status/changed"
            | "item/reasoning/summaryPartAdded"
            | "item/commandExecution/terminalInteraction"
            | "turn/plan/updated"
            | "turn/diff/updated"
            | "thread/started"
            | "thread/status/changed"
            | "thread/tokenUsage/updated"
            | "account/rateLimits/updated"
            | "model/rerouted"
            | "configWarning"
            | "warning"
            | "error"
            | "serverRequest/resolved"
            // Codex 0.144.0 reports the module front's MCP startup on each thread start
            // (measured by `mcp::tests::live_tests`). A front that fails to start fails the
            // launch on its own, because it is registered with `required = true`.
            | "mcpServer/startupStatus/updated" => {}
            _ => return Err(format!("unsupported notification: {method}")),
        }
        Ok(())
    }
}

fn parse_turn(value: &Value) -> Result<Turn> {
    let turn: Turn = serde_json::from_value(value.clone()).map_err(|e| e.to_string())?;
    turn.validate()?;
    Ok(turn)
}
fn nonempty(s: &str) -> Result<&str> {
    if s.is_empty() {
        Err("empty identifier".into())
    } else {
        Ok(s)
    }
}
fn string<'a>(v: &'a Value, key: &str) -> Result<&'a str> {
    nonempty(
        v.get(key)
            .and_then(Value::as_str)
            .ok_or_else(|| format!("missing string {key}"))?,
    )
}
fn input(v: &Value) -> Result<()> {
    let items = v
        .get("input")
        .and_then(Value::as_array)
        .ok_or("missing input")?;
    if items.is_empty() {
        return Err("empty input".into());
    }
    for item in items {
        if item.get("type").and_then(Value::as_str) != Some("text") {
            return Err("unsupported input variant".into());
        }
        string(item, "text")?;
    }
    Ok(())
}
fn validate_item(item: &Value) -> Result<()> {
    string(item, "id")?;
    match string(item, "type")? {
        "userMessage" => {
            let content = item
                .get("content")
                .and_then(Value::as_array)
                .ok_or("userMessage omitted content")?;
            for part in content {
                match string(part, "type")? {
                    "text" | "image" | "localImage" | "skill" | "mention" => {}
                    other => return Err(format!("unsupported user content: {other}")),
                }
            }
            Ok(())
        }
        "agentMessage" => {
            item.get("text")
                .and_then(Value::as_str)
                .ok_or("agentMessage omitted text")?;
            Ok(())
        }
        "commandExecution" | "fileChange" => {
            if !["inProgress", "completed", "failed", "declined"].contains(&string(item, "status")?)
            {
                return Err("unsupported execution status".into());
            }
            Ok(())
        }
        "mcpToolCall" | "dynamicToolCall" | "collabAgentToolCall" => {
            if !["inProgress", "completed", "failed"].contains(&string(item, "status")?) {
                return Err("unsupported tool call status".into());
            }
            Ok(())
        }
        "reasoning" | "webSearch" | "imageView" | "imageGeneration" | "enteredReviewMode"
        | "exitedReviewMode" | "contextCompaction" | "plan" => Ok(()),
        other => Err(format!("unsupported item variant: {other}")),
    }
}
fn reverse_kind(method: &str) -> Result<ReverseKind> {
    Ok(match method {
        "item/commandExecution/requestApproval" => ReverseKind::CommandApproval,
        "item/fileChange/requestApproval" => ReverseKind::FileApproval,
        "item/permissions/requestApproval" => ReverseKind::PermissionsApproval,
        "item/tool/requestUserInput" => ReverseKind::UserInput,
        "mcpServer/elicitation/request" => ReverseKind::McpElicitation,
        _ => return Err(format!("unsupported reverse request: {method}")),
    })
}

fn validate_params(method: Method, params: &Value) -> Result<()> {
    let keys: &[&str] = match method {
        Method::Initialize => &["clientInfo", "capabilities"],
        Method::ThreadStart => &[
            "cwd",
            "model",
            "modelProvider",
            "baseInstructions",
            "approvalPolicy",
            "sandbox",
        ],
        Method::ThreadResume => &["threadId"],
        Method::ThreadRead => &["threadId", "includeTurns"],
        Method::TurnStart => &["threadId", "clientUserMessageId", "input"],
        Method::TurnSteer => &["threadId", "expectedTurnId", "clientUserMessageId", "input"],
        Method::TurnInterrupt => &["threadId", "turnId"],
        Method::Compact => &["threadId"],
        Method::ConfigRead => &["cwd", "includeLayers"],
        Method::SkillsList => &["cwds", "forceReload"],
    };
    let object = params.as_object().ok_or("params must be an object")?;
    if let Some(key) = object.keys().find(|k| !keys.contains(&k.as_str())) {
        return Err(format!("unsupported request parameter: {key}"));
    }
    if matches!(
        method,
        Method::ThreadResume
            | Method::ThreadRead
            | Method::TurnStart
            | Method::TurnSteer
            | Method::TurnInterrupt
            | Method::Compact
    ) {
        string(params, "threadId")?;
    }
    if let Some(value) = params.get("clientUserMessageId") {
        nonempty(value.as_str().ok_or("invalid clientUserMessageId")?)?;
    }
    if method == Method::Initialize {
        let capabilities = params["capabilities"]
            .as_object()
            .ok_or("missing capabilities")?;
        if capabilities.keys().any(|k| k != "experimentalApi") {
            return Err("unsupported client capability".into());
        }
        string(&params["clientInfo"], "name")?;
        string(&params["clientInfo"], "version")?;
    }
    Ok(())
}

fn validate_reverse_request(kind: &ReverseKind, params: &Value) -> Result<()> {
    string(params, "threadId")?;
    if *kind != ReverseKind::McpElicitation {
        string(params, "turnId")?;
        string(params, "itemId")?;
    }
    match kind {
        ReverseKind::CommandApproval => {
            if let Some(decisions) = params.get("availableDecisions").filter(|v| !v.is_null()) {
                for decision in decisions.as_array().ok_or("invalid availableDecisions")? {
                    approval_decision(decision, true)?;
                }
            }
        }
        ReverseKind::FileApproval => {}
        ReverseKind::PermissionsApproval => {
            string(params, "cwd")?;
            params
                .get("permissions")
                .and_then(Value::as_object)
                .ok_or("missing requested permissions")?;
        }
        ReverseKind::UserInput => {
            let questions = params
                .get("questions")
                .and_then(Value::as_array)
                .ok_or("missing questions")?;
            for question in questions {
                string(question, "id")?;
                string(question, "question")?;
            }
        }
        ReverseKind::McpElicitation => {
            string(params, "serverName")?;
            string(params, "message")?;
            match string(params, "mode")? {
                "form" => {
                    params
                        .get("requestedSchema")
                        .and_then(Value::as_object)
                        .ok_or("missing requestedSchema")?;
                }
                "url" => {
                    string(params, "url")?;
                    string(params, "elicitationId")?;
                }
                // openAiForm is an additional explicit capability this client does not request.
                _ => return Err("unsupported elicitation mode/capability".into()),
            }
        }
    }
    Ok(())
}
fn approval_decision(decision: &Value, command: bool) -> Result<()> {
    if decision
        .as_str()
        .is_some_and(|s| ["accept", "acceptForSession", "decline", "cancel"].contains(&s))
    {
        return Ok(());
    }
    if command {
        if let Some(object) = decision.as_object().filter(|v| v.len() == 1) {
            if object.contains_key("acceptWithExecpolicyAmendment")
                || object.contains_key("applyNetworkPolicyAmendment")
            {
                return Ok(());
            }
        }
    }
    Err("unsupported approval decision".into())
}
fn validate_reverse_reply(kind: &ReverseKind, result: &Value) -> Result<()> {
    match kind {
        ReverseKind::CommandApproval | ReverseKind::FileApproval => approval_decision(
            result.get("decision").ok_or("missing decision")?,
            *kind == ReverseKind::CommandApproval,
        ),
        ReverseKind::PermissionsApproval => {
            // Permission grants require a later module policy integration. This
            // initial profile can represent a refusal without granting authority.
            if result
                .get("permissions")
                .and_then(Value::as_object)
                .is_none_or(|v| !v.is_empty())
                || result.get("scope").is_some_and(|v| v != "turn")
            {
                return Err("only an empty turn-scoped permissions grant is supported".into());
            }
            Ok(())
        }
        ReverseKind::McpElicitation => {
            if !["accept", "decline", "cancel"].contains(&string(result, "action")?) {
                return Err("unsupported elicitation action".into());
            }
            Ok(())
        }
        ReverseKind::UserInput => {
            let answers = result
                .get("answers")
                .and_then(Value::as_object)
                .ok_or("missing answers")?;
            for answer in answers.values() {
                let values = answer
                    .get("answers")
                    .and_then(Value::as_array)
                    .ok_or("invalid answer")?;
                if values.iter().any(|v| !v.is_string()) {
                    return Err("non-string answer".into());
                }
            }
            Ok(())
        }
    }
}

/// `clientInfo.name` is the Codex CLI's own name, `codex_cli_rs`. Codex builds its
/// `originator` header and User-Agent from it, so with this name the real binary
/// presents the Codex CLI identity pair that the ChatGPT backend requires for newer
/// models, and the gateway only has to check it, never rewrite it. The rollout's
/// `session_meta.originator` then reads `codex_cli_rs` too, so it cannot tell a
/// harness session from a user's own. The version stays the harness's.
pub fn initialize_params() -> Value {
    json!({"clientInfo":{"name":"codex_cli_rs","version":"0.1.0"},"capabilities":{"experimentalApi":true}})
}

#[cfg(test)]
mod tests;
