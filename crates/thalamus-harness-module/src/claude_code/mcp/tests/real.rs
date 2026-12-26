//! Real Claude Code against the server, with a stand-in for the model
//! service (probes/claude-code-spike/standin.py), never the real one. Each run has its own
//! HOME, XDG folders, TMPDIR and CLAUDE_CONFIG_DIR and a dummy key. Set
//! `THALAMUS_CLAUDE_CODE_BIN` to the `claude` binary of a supported release;
//! python3 must be on PATH.
use super::*;
use crate::claude_code::process::{parse_version, PINNED_VERSION, SUPPORTED_VERSIONS};
use std::collections::BTreeMap;
use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

const MODEL: &str = "claude-haiku-5-5";
const DUMMY_KEY: &str = "sk-ant-standin-dummy-key-0000000000000000";
const SYSTEM_TEXT: &str = "You are the plan's agent. Use only the plan's tools.";

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn claude() -> PathBuf {
    let claude = PathBuf::from(
        std::env::var_os("THALAMUS_CLAUDE_CODE_BIN")
            .expect("set THALAMUS_CLAUDE_CODE_BIN to a supported Claude Code binary"),
    );
    let output = Command::new(&claude).arg("--version").output().unwrap();
    let version = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success()
            && parse_version(&version).is_some_and(|v| SUPPORTED_VERSIONS.contains(&v)),
        "THALAMUS_CLAUDE_CODE_BIN did not report a supported version: {output:?}"
    );
    claude
}

/// Kills its process when the test ends, however it ends.
struct Killed(Child);
impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// One run's folders and its stand-in model service.
struct Run {
    root: tempfile::TempDir,
    port: u16,
    _standin: Killed,
}

impl Run {
    fn path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    /// Start the stand-in with `plans` added to its own (`PLANS` in standin.py): each a
    /// list of the replies it gives, in order, to a prompt naming the plan.
    fn start(plans: Value) -> Self {
        let root = tempfile::tempdir().unwrap();
        for name in [
            "home/tmp",
            "home/xdg-config",
            "home/xdg-data",
            "home/xdg-cache",
            "home/xdg-state",
            "cfg",
            "work",
            "out",
        ] {
            std::fs::create_dir_all(root.path().join(name)).unwrap();
        }
        // Answers the first-run questions Claude Code could ask, as the spike's probe does.
        std::fs::write(
            root.path().join("cfg/.claude.json"),
            json!({"hasCompletedOnboarding": true, "lastOnboardingVersion": PINNED_VERSION, "theme": "dark",
                "customApiKeyResponses": {"approved": [&DUMMY_KEY[DUMMY_KEY.len() - 20..]], "rejected": []},
                "projects": {root.path().join("work").to_str().unwrap(): {"hasTrustDialogAccepted": true,
                    "hasCompletedProjectOnboarding": true, "allowedTools": []}}})
            .to_string(),
        )
        .unwrap();
        // The stand-in as the spike wrote it, with this test's plans added.
        let wrapper = root.path().join("standin_plans.py");
        std::fs::write(
            &wrapper,
            "import json, sys\nsys.path.insert(0, sys.argv[1])\nimport standin\n\
             standin.PLANS.update(json.loads(sys.argv[2]))\nsys.argv = [sys.argv[0]] + sys.argv[3:]\nstandin.main()\n",
        )
        .unwrap();
        let port_file = root.path().join("out/port");
        let standin = Command::new("python3")
            .arg(&wrapper)
            .arg(repo().join("probes/claude-code-spike"))
            .arg(plans.to_string())
            .arg("--out")
            .arg(root.path().join("out"))
            .arg("--config-dir")
            .arg(root.path().join("cfg"))
            .arg("--cwd")
            .arg(root.path().join("work"))
            .arg("--port-file")
            .arg(&port_file)
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let standin = Killed(standin);
        let deadline = Instant::now() + Duration::from_secs(10);
        let port = loop {
            if let Some(port) = std::fs::read_to_string(&port_file)
                .ok()
                .and_then(|p| p.trim().parse().ok())
            {
                break port;
            }
            assert!(Instant::now() < deadline, "the stand-in never started");
            std::thread::sleep(Duration::from_millis(50));
        };
        Self {
            root,
            port,
            _standin: standin,
        }
    }

    /// Run `claude -p prompt` the way a hosted session runs, with the server's config, and
    /// answer its stream-json output.
    async fn claude(
        &self,
        session: &str,
        prompt: &str,
        mcp: &Value,
        tools: &[String],
        env: &[(&str, &str)],
    ) -> Vec<Value> {
        let mut command = Command::new(claude());
        command
            .args(["-p", prompt, "--session-id", session, "--model", MODEL])
            .args(["--output-format", "stream-json", "--verbose"])
            .args(["--tools", "", "--strict-mcp-config", "--mcp-config"])
            .arg(mcp.to_string())
            .args([
                "--allowedTools",
                &tools.join(","),
                "--permission-mode",
                "dontAsk",
            ])
            .args([
                "--system-prompt",
                SYSTEM_TEXT,
                "--setting-sources",
                "",
                "--disable-slash-commands",
            ])
            .arg("--plugin-dir")
            .arg(repo().join("claude-code-plugin/thalamus"))
            .arg("--debug-file")
            .arg(self.path("out/debug.log"))
            .current_dir(self.path("work"))
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap())
            // On Windows no program reaches the network without it.
            .envs(std::env::var_os("SystemRoot").map(|root| ("SystemRoot", root)))
            .env("HOME", self.path("home"))
            .env("XDG_CONFIG_HOME", self.path("home/xdg-config"))
            .env("XDG_DATA_HOME", self.path("home/xdg-data"))
            .env("XDG_CACHE_HOME", self.path("home/xdg-cache"))
            .env("XDG_STATE_HOME", self.path("home/xdg-state"))
            .env("TMPDIR", self.path("home/tmp"))
            .env("CLAUDE_CONFIG_DIR", self.path("cfg"))
            .env(
                "ANTHROPIC_BASE_URL",
                format!("http://127.0.0.1:{}", self.port),
            )
            .env("ANTHROPIC_API_KEY", DUMMY_KEY)
            .env("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
            .env("DISABLE_TELEMETRY", "1")
            .env("DISABLE_ERROR_REPORTING", "1")
            .env("DISABLE_AUTOUPDATER", "1")
            // As the host runs a session in this build: no compaction of Claude Code's
            // own, and the request journal on.
            .env("DISABLE_AUTO_COMPACT", "1")
            .env("CLAUDE_CODE_ELEGANT_MEADOW", "1")
            .env("LANG", "C.UTF-8")
            .envs(ENVIRONMENT.iter().copied())
            .envs(env.iter().copied())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        let mut child = Killed(command.spawn().unwrap());
        let stdout = child.0.stdout.take().unwrap();
        // The process is waited for off the runtime, which serves its MCP requests meanwhile.
        let lines = tokio::task::spawn_blocking(move || {
            std::io::BufReader::new(stdout)
                .lines()
                .map_while(Result::ok)
                .collect::<Vec<_>>()
        });
        let lines = tokio::time::timeout(Duration::from_secs(180), lines)
            .await
            .expect("claude ran past three minutes")
            .unwrap();
        drop(child);
        lines
            .iter()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect()
    }

    /// The model requests the stand-in received that offered tools: the session's own.
    fn requests(&self) -> Vec<Value> {
        std::fs::read_to_string(self.path("out/requests.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|entry| entry["kind"] == "main")
            .map(|entry| serde_json::from_str(entry["body"].as_str().unwrap()).unwrap())
            .collect()
    }

    fn debug_log(&self) -> String {
        std::fs::read_to_string(self.path("out/debug.log")).unwrap_or_default()
    }
}

/// Every text a request's messages carry, tool results' included.
fn texts(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::String(text) => out.push(text.clone()),
        Value::Array(items) => items.iter().for_each(|item| texts(item, out)),
        Value::Object(object) => {
            for (key, item) in object {
                if matches!(key.as_str(), "text" | "content" | "thinking")
                    || item.is_array()
                    || item.is_object()
                {
                    texts(item, out);
                }
            }
        }
        _ => {}
    }
}

/// What Claude Code injects on its own when the mod doesn't strip it, as the spike
/// recorded it: the environment block, the model's name, the date, the token counters,
/// the listings and the attribution reminder.
const INJECTIONS: &[&str] = &[
    "# Environment",
    "Primary working directory",
    "You are powered by the model",
    "Today's date",
    "<total_tokens>",
    "tokens left",
    "deferred tools are now available",
    "Available agent types",
    "skills are available",
    "Attribution for git commits",
    "Co-Authored-By",
    "<system-reminder>",
    "# userEmail",
];

fn assert_no_injection(request: &Value) {
    let mut found = Vec::new();
    texts(&request["messages"], &mut found);
    texts(&request["system"], &mut found);
    for text in &found {
        for injection in INJECTIONS {
            assert!(
                !text.contains(injection),
                "a request carried {injection:?}: {text}"
            );
        }
    }
    // The system prompt is the plan's text after Claude Code's two fixed blocks (the
    // billing header and its identity line), which no flag or hook removes.
    let system: Vec<&str> = request["system"]
        .as_array()
        .unwrap()
        .iter()
        .map(|block| block["text"].as_str().unwrap())
        .collect();
    assert_eq!(system.len(), 3, "{system:?}");
    assert!(
        system[0].starts_with("x-anthropic-billing-header:"),
        "{system:?}"
    );
    assert_eq!(system[2], SYSTEM_TEXT);
    // A role `system` message Claude Code still sends is empty: every injection it held is
    // gone.
    for message in request["messages"].as_array().unwrap() {
        if message["role"] == "system" {
            let mut inside = Vec::new();
            texts(&message["content"], &mut inside);
            assert!(
                inside.iter().all(|text| text.trim().is_empty()),
                "{message}"
            );
        }
    }
}

/// The tools a request offered, by name, other than Claude Code's own placeholder for
/// deferred tools (`defer_loading`, which the model never sees listed; the gateway drops
/// it from every request).
fn offered(request: &Value) -> BTreeMap<String, Value> {
    request["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|tool| {
            !(tool["name"] == "DeferredToolPlaceholder" && tool["defer_loading"] == true)
        })
        .map(|tool| (tool["name"].as_str().unwrap().to_owned(), tool.clone()))
        .collect()
}

fn result_event(events: &[Value]) -> &Value {
    events
        .iter()
        .rev()
        .find(|event| event["type"] == "result")
        .unwrap_or_else(|| panic!("no result: {events:?}"))
}

/// The model calls a plan tool: the call runs through the server and the module's tool
/// lane to the plan's provider, the model reads its result, and every request carries the
/// plan's system text, the plan's tools and the conversation, with none of Claude Code's
/// own injections.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; stand-in model, no quota"]
async fn real_claude_code_runs_a_plan_tool_and_its_requests_carry_only_the_plan() {
    let session = uuid::Uuid::new_v4().to_string();
    let hosted = hosted(&session).await;
    hosted.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PLAN_TOOL_RAN"}]}),
    );
    let served = serve().await;
    let token = served.server.admit(
        &session,
        hosted.lane.session(
            &hosted.reference,
            &session,
            hosted.host.clone(),
            "plan",
            Arc::new(super::Keys::default()),
        ),
    );
    let plan = hosted
        .runner
        .surface_in_effect(&hosted.reference)
        .await
        .unwrap();
    let plan: Vec<Value> = plan["tools"].as_array().unwrap().clone();
    let names: Vec<String> = plan
        .iter()
        .map(|tool| claude_name(tool["name"].as_str().unwrap()))
        .collect();
    let run = Run::start(json!({"thalamus-plan-tool": [
        {"text": "Running the plan tool.", "tools": [{"name": claude_name("bash"), "input": {"command": "echo plan"}}]},
        {"text": "The plan tool answered."},
    ]}));
    let events = run
        .claude(
            &session,
            "[[script:thalamus-plan-tool]] call the plan tool",
            &config_for(&served.listener.url, &token),
            &names,
            &[],
        )
        .await;
    let log = run.debug_log();
    assert!(
        log.contains("hooks module thalamus@inline loaded"),
        "the mod did not load: {log}"
    );
    let result = result_event(&events);
    assert_eq!(result["subtype"], "success", "{events:?}");
    assert_eq!(result["session_id"], session.as_str());

    let requests = run.requests();
    assert_eq!(requests.len(), 2, "{requests:?}");
    for request in &requests {
        assert_no_injection(request);
        // Exactly the plan's tools, with the plan's descriptions and schemas.
        let offered = offered(request);
        assert_eq!(offered.keys().cloned().collect::<Vec<_>>(), {
            let mut n = names.clone();
            n.sort();
            n
        });
        for tool in &plan {
            let sent = &offered[&claude_name(tool["name"].as_str().unwrap())];
            assert_eq!(sent["description"], tool["description"], "{sent}");
            assert_eq!(sent["input_schema"], tool["input_schema"], "{sent}");
        }
    }
    // The first message is the prompt alone.
    let first = &requests[0]["messages"][0];
    let mut prompt = Vec::new();
    texts(&first["content"], &mut prompt);
    assert_eq!(
        prompt,
        ["[[script:thalamus-plan-tool]] call the plan tool"],
        "{first}"
    );
    // The plan tool ran through the lane under the model's call id, and the model read
    // its result.
    let calls = hosted.provider.requests.lock().unwrap().clone();
    let (_, call) = calls
        .iter()
        .rev()
        .find(|(_, body)| body["name"] == "bash")
        .expect("the plan tool never ran");
    assert!(
        call["tool_call_id"]
            .as_str()
            .unwrap()
            .starts_with("toolu_standin_"),
        "{call}"
    );
    assert_eq!(call["arguments"], json!({"command": "echo plan"}));
    let mut after = Vec::new();
    texts(&requests[1]["messages"], &mut after);
    assert!(
        after.iter().any(|text| text == "PLAN_TOOL_RAN"),
        "{after:?}"
    );
}

/// A lane whose one call is held for `hold` and then answers `text`, with a tool whose
/// description is longer than Claude Code's own limits allow by default.
struct Held {
    hold: Duration,
    text: String,
    description: String,
    started: Mutex<Option<Instant>>,
    stopped: AtomicU64,
}

#[async_trait::async_trait]
impl PlanTools for Held {
    async fn list(&self) -> Result<Vec<Value>, &'static str> {
        Ok(vec![
            json!({"name": "wait_for_person", "description": self.description,
            "input_schema": {"type": "object", "properties": {"question": {"type": "string"}}, "required": ["question"]}}),
        ])
    }
    async fn step(&self, step: CallStep, _call: &Value) -> Result<Value, &'static str> {
        if step == CallStep::Stop {
            self.stopped.fetch_add(1, Ordering::SeqCst);
            return Ok(json!({"accepted": true}));
        }
        let started = *self
            .started
            .lock()
            .unwrap()
            .get_or_insert_with(Instant::now);
        let left = self.hold.saturating_sub(started.elapsed());
        // Each step answers within a slice, as the module's lane does.
        tokio::time::sleep(left.min(Duration::from_millis(500))).await;
        if started.elapsed() < self.hold {
            return Ok(json!({"pending": true}));
        }
        Ok(
            json!({"result": {"outcome": "completed", "result": {"content": [{"type": "text", "text": self.text}]}}}),
        )
    }
}

/// A call held longer than Claude Code waits without word from the server (its idle limit,
/// set to three seconds here) is kept alive by the server's progress, and its whole
/// result reaches the model, however long; the tool's long description does too. Claude
/// Code looks at a running call's idleness every 30 seconds, so the call is held for 40.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; stand-in model, no quota"]
async fn real_claude_code_waits_out_a_held_call_and_reads_its_whole_result() {
    let session = uuid::Uuid::new_v4().to_string();
    let text = format!("HELD_RESULT {} END", "0123456789".repeat(12_000));
    let description = format!(
        "Ask a person and wait for the answer. {}",
        "Explains itself at length. ".repeat(750)
    );
    let lane = Arc::new(Held {
        hold: Duration::from_secs(40),
        text: text.clone(),
        description: description.clone(),
        started: Mutex::default(),
        stopped: AtomicU64::new(0),
    });
    let served = serve().await;
    // Progress every second, inside the three-second idle limit.
    set_keepalive_for_test(Duration::from_secs(1));
    let token = served.server.admit(&session, lane.clone());
    let name = claude_name("wait_for_person");
    let run = Run::start(json!({"thalamus-held": [
        {"tools": [{"name": name, "input": {"question": "May I?"}}]},
        {"text": "The person answered."},
    ]}));
    let events = run
        .claude(
            &session,
            "[[script:thalamus-held]] ask the person",
            &config_for(&served.listener.url, &token),
            std::slice::from_ref(&name),
            &[("CLAUDE_CODE_MCP_TOOL_IDLE_TIMEOUT", "3000")],
        )
        .await;
    assert_eq!(result_event(&events)["subtype"], "success", "{events:?}");
    assert_eq!(
        lane.stopped.load(Ordering::SeqCst),
        0,
        "Claude Code gave up on the call"
    );
    let requests = run.requests();
    assert_eq!(requests.len(), 2, "{requests:?}");
    let sent = offered(&requests[0])[&name]["description"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut after = Vec::new();
    texts(&requests[1]["messages"], &mut after);
    let whole = after.iter().any(|seen| seen == &text);
    let longest = after.iter().map(|seen| seen.len()).max().unwrap_or(0);
    assert!(
        sent == description && whole,
        "the description reached the model as {} of its {} chars, ending {:?}; the result \
         reached it whole: {whole}, its longest text {longest} of {} chars: {}",
        sent.len(),
        description.len(),
        sent.chars()
            .skip(sent.chars().count().saturating_sub(80))
            .collect::<String>(),
        text.len(),
        after
            .iter()
            .map(|seen| seen.chars().take(200).collect::<String>())
            .collect::<Vec<_>>()
            .join(" | ")
    );
}

/// The longest call that Claude Code allows is the one its environment names, so the module's own
/// limit there counts. Held here for longer than a short limit, the call ends at it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; stand-in model, no quota"]
async fn real_claude_code_ends_a_held_call_at_the_time_its_environment_names() {
    let session = uuid::Uuid::new_v4().to_string();
    let lane = Arc::new(Held {
        hold: Duration::from_secs(60),
        text: "HELD_RESULT".into(),
        description: "Ask a person and wait for the answer.".into(),
        started: Mutex::default(),
        stopped: AtomicU64::new(0),
    });
    let served = serve().await;
    set_keepalive_for_test(Duration::from_secs(1));
    let token = served.server.admit(&session, lane.clone());
    let name = claude_name("wait_for_person");
    let run = Run::start(json!({"thalamus-held": [
        {"tools": [{"name": name, "input": {"question": "May I?"}}]},
        {"text": "Nobody answered."},
    ]}));
    run.claude(
        &session,
        "[[script:thalamus-held]] ask the person",
        &config_for(&served.listener.url, &token),
        std::slice::from_ref(&name),
        &[("MCP_TOOL_TIMEOUT", "8000")],
    )
    .await;
    assert_eq!(lane.stopped.load(Ordering::SeqCst), 1);
    let mut after = Vec::new();
    texts(&run.requests()[1]["messages"], &mut after);
    assert!(!after.iter().any(|seen| seen.contains("HELD_RESULT")));
}

fn claude_name(name: &str) -> String {
    crate::claude_code::tool_names::claude_name(name)
}

/// A lane offering four tools to Claude Code, `echo`, `other`, `gone` and `twice`, whose
/// gate refuses two of them itself: once a call has reached the gate the plan no longer
/// names `gone`, and the fourth call of a response (`twice`) is keyed as ambiguous.
#[derive(Default)]
struct Refusing {
    /// Set once a call reached the gate: the plan the gate checks lacks `gone` from then on.
    calling: std::sync::atomic::AtomicBool,
    ran: Mutex<Vec<Value>>,
}

impl Refusing {
    fn tool(name: &str) -> Value {
        json!({"name": name, "description": format!("The {name} tool."),
            "input_schema": {"type": "object", "properties": {"text": {"type": "string"}}}})
    }
}

#[async_trait::async_trait]
impl PlanTools for Refusing {
    async fn list(&self) -> Result<Vec<Value>, &'static str> {
        let mut tools = vec![Self::tool("echo"), Self::tool("other")];
        if !self.calling.load(Ordering::SeqCst) {
            tools.extend([Self::tool("gone"), Self::tool("twice")]);
        }
        Ok(tools)
    }
    async fn key(&self, tool_use: &str) -> Result<CallKey, &'static str> {
        // The stand-in numbers a response's calls in order: the fourth is `twice`.
        if tool_use.ends_with("_3") {
            return Err(AMBIGUOUS);
        }
        self.calling.store(true, Ordering::SeqCst);
        Ok(CallKey {
            key: None,
            recorded: false,
        })
    }
    async fn step(&self, step: CallStep, call: &Value) -> Result<Value, &'static str> {
        if step == CallStep::Stop {
            return Ok(json!({"accepted": true}));
        }
        self.ran.lock().unwrap().push(call.clone());
        Ok(completed("ECHO_RAN"))
    }
}

/// Claude Code's session file for `session`, under the run's config folder.
fn session_rows(run: &Run, session: &str) -> Vec<Value> {
    let projects = run.path("cfg/projects");
    let file = std::fs::read_dir(&projects)
        .unwrap()
        .map(|entry| entry.unwrap().path().join(format!("{session}.jsonl")))
        .find(|file| file.exists())
        .unwrap_or_else(|| panic!("no session file under {}", projects.display()));
    std::fs::read_to_string(file)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// How 2.1.318 stores a call that never ran. A call `--permission-mode dontAsk` refuses
/// (its tool is offered but not in `--allowedTools`) gets a `tool_result` row whose
/// top-level `permissionDecision` names a decision other than `accept`, while the call that
/// ran is marked `accept`. A call the module's own gate refuses (a tool the plan no longer
/// names, an ambiguous `tool_use` id) is stored as an error result holding the gate's
/// fixed text, which the runner's reader recognises as a refusal. Only the allowed,
/// offered call runs in the lane.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; stand-in model, no quota"]
async fn real_claude_code_marks_a_refused_calls_result_row() {
    let session = uuid::Uuid::new_v4().to_string();
    let lane = Arc::new(Refusing::default());
    let served = serve().await;
    let token = served.server.admit(&session, lane.clone());
    let [echo, other, gone, twice] = ["echo", "other", "gone", "twice"].map(claude_name);
    let run = Run::start(json!({"thalamus-refusals": [
        {"text": "Calling four tools.", "tools": [
            {"name": echo, "input": {"text": "hi"}},
            {"name": other, "input": {"text": "no"}},
            {"name": gone, "input": {"text": "gone"}},
            {"name": twice, "input": {"text": "twice"}},
        ]},
        {"text": "Done."},
    ]}));
    // `other` is offered but not allowed: `dontAsk` refuses it without asking.
    let events = run
        .claude(
            &session,
            "[[script:thalamus-refusals]] call the tools",
            &config_for(&served.listener.url, &token),
            &[echo.clone(), gone.clone(), twice.clone()],
            &[],
        )
        .await;
    assert_eq!(result_event(&events)["subtype"], "success", "{events:?}");
    let rows = session_rows(&run, &session);
    let mut names = HashMap::new();
    let mut results = HashMap::new();
    // The conversation rows alone: a request journal line (`api-request-blob`) holds a
    // message as it was sent, with none of a row's members. 2.1.318 writes such lines for
    // the results' message, after its row, once the mod registers the hooks that set each
    // run's model and effort.
    for row in rows
        .iter()
        .filter(|row| matches!(row["type"].as_str(), Some("user" | "assistant")))
    {
        for block in row["message"]["content"].as_array().into_iter().flatten() {
            match block["type"].as_str() {
                Some("tool_use") => {
                    names.insert(
                        block["id"].as_str().unwrap().to_owned(),
                        block["name"].as_str().unwrap().to_owned(),
                    );
                }
                Some("tool_result") => {
                    results.insert(
                        block["tool_use_id"].as_str().unwrap().to_owned(),
                        (row.clone(), block.clone()),
                    );
                }
                _ => {}
            }
        }
    }
    let result_of = |name: &str| {
        let (id, _) = names
            .iter()
            .find(|(_, called)| called.as_str() == name)
            .unwrap_or_else(|| panic!("no call of {name}: {rows:?}"));
        let (row, block) = results
            .get(id)
            .unwrap_or_else(|| panic!("no result for {name}: {rows:?}"));
        eprintln!(
            "REFUSALS {name}: permissionDecision={} is_error={} content={}",
            row["permissionDecision"], block["is_error"], block["content"]
        );
        (row.clone(), block.clone())
    };
    let (refused, _) = result_of(&other);
    let decision = &refused["permissionDecision"];
    assert!(
        decision.is_object() && decision["decision"].is_string(),
        "2.1.318 left no permission decision on the refused call's result row: {refused}"
    );
    assert_ne!(
        decision["decision"], "accept",
        "2.1.318 marked the refused call accepted: {refused}"
    );
    let (ran, ran_block) = result_of(&echo);
    assert_eq!(ran["permissionDecision"]["decision"], "accept", "{ran}");
    assert_eq!(
        crate::runner::tool_calls::gate_refusal(&ran_block),
        None,
        "{ran_block}"
    );
    for name in [&gone, &twice] {
        let (_, block) = result_of(name);
        assert_eq!(block["is_error"], true, "{block}");
        assert_eq!(
            crate::runner::tool_calls::gate_refusal(&block),
            Some(cortexkit_role_llm_runner::live::tool_outcomes::DENIED),
            "the gate's refusal of {name} is stored as {block}"
        );
    }
    let ran: Vec<Value> = lane.ran.lock().unwrap().clone();
    assert_eq!(ran.len(), 1, "{ran:?}");
    assert_eq!(ran[0]["tool"], "echo", "{ran:?}");
}
