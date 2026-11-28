//! Records the sample set `runner-pages-claude-code-v1` for phone and desktop history readers:
//! what a reader is served of real Claude Code sessions, one folder per case. Each folder
//! holds the case's `session.read` pages (with display facts) and `session.history` pages
//! (raw and display)
//! in each media mode, the session's head, and the frames of a `session.subscribe` opened
//! before the case's first send, besides the replies the case is about. The README this
//! file's recorder writes beside them (`pages_readme.md`) lists them.
//!
//! The model is the gateway tests' stand-in provider behind the module's own gateway, as a
//! module start wires it, answering each model request with the answer the case scripts.
//! The legacy-id upgrade instead runs on the scripted stand-in model
//! (`probes/claude-code-linux/standin.py`) in the gateway's place, as
//! `real_claude_code_pre_deploy_history_moves_to_provider_ids_in_one_write` runs it. With
//! `THALAMUS_RECORD_DIR` set (a folder relative to the repository root that doesn't exist
//! yet), the set is written there with its `README.md` and a
//! `SHA256SUMS` over every other file, each test folder's path written as `/scratch`. No
//! file may hold an email address or a home or temporary folder of the machine it ran on;
//! the recorder refuses to write the set otherwise.
use super::*;

type Reply = crate::claude_code::gateway::tests::Reply;
type Binding = super::super::Binding;

const README_TEMPLATE: &str = include_str!("pages_readme.md");

/// How long apart a stand-in answer's events stream, as a model writing it streams them.
const PACE: std::time::Duration = std::time::Duration::from_millis(40);

/// The media modes every case's pages are read in: its file-name suffix and `media`
/// (none for the default, inline).
const MEDIA: [(&str, Option<&str>); 3] = [
    ("inline", None),
    ("descriptors", Some("descriptors")),
    ("media-refs", Some("media_refs")),
];

/// The display limits apps use for message lists (llm-runner `display::APP_LIMITS`).
fn app_limits() -> Value {
    json!({"arguments_bytes": 2048, "result_bytes": 16384, "error_result_bytes": 65536})
}

/// What one scripted answer holds, in the order Anthropic streams it: reasoning (with
/// `Some("")`, a thinking block that came back with no text), text, then tool calls as
/// `(tool_use id, tool name, input)`.
#[derive(Default)]
struct Say<'a> {
    model: Option<&'a str>,
    thinking: Option<&'a str>,
    text: Option<&'a str>,
    calls: Vec<(&'a str, &'a str, Value)>,
}

/// `text` cut in two at a character boundary near its middle, leaving out an empty half.
fn halves(text: &str) -> Vec<&str> {
    let mut at = text.len() / 2;
    while !text.is_char_boundary(at) {
        at -= 1;
    }
    let (first, second) = text.split_at(at);
    [first, second]
        .into_iter()
        .filter(|half| !half.is_empty())
        .collect()
}

/// Answer `id` saying `say`, streamed as Anthropic streams a response: it stops for its
/// calls' results when it makes any, and ends the turn otherwise.
fn answer(id: &str, say: Say<'_>) -> Reply {
    let model = say.model.unwrap_or("claude-haiku-5-5");
    let mut blocks: Vec<(Value, Vec<Value>)> = Vec::new();
    if let Some(thinking) = say.thinking {
        let mut deltas = Vec::new();
        if !thinking.is_empty() {
            deltas.push(json!({"type": "thinking_delta", "thinking": thinking}));
        }
        deltas.push(
            json!({"type": "signature_delta", "signature": format!("standin-signature-{id}")}),
        );
        blocks.push((json!({"type": "thinking", "thinking": ""}), deltas));
    }
    if let Some(text) = say.text {
        let deltas = halves(text)
            .into_iter()
            .map(|half| json!({"type": "text_delta", "text": half}))
            .collect();
        blocks.push((json!({"type": "text", "text": ""}), deltas));
    }
    for (call, name, input) in &say.calls {
        let input = input.to_string();
        let deltas = halves(&input)
            .into_iter()
            .map(|half| json!({"type": "input_json_delta", "partial_json": half}))
            .collect();
        blocks.push((
            json!({"type": "tool_use", "id": call, "name": name, "input": {}}),
            deltas,
        ));
    }
    let mut events = vec![json!({"type": "message_start", "message": {"id": id,
        "type": "message", "role": "assistant", "model": model, "content": [],
        "stop_reason": null, "usage": {"input_tokens": 10, "output_tokens": 1}}})];
    for (index, (start, deltas)) in blocks.into_iter().enumerate() {
        events.push(json!({"type": "content_block_start", "index": index, "content_block": start}));
        events.extend(
            deltas.into_iter().map(
                |delta| json!({"type": "content_block_delta", "index": index, "delta": delta}),
            ),
        );
        events.push(json!({"type": "content_block_stop", "index": index}));
    }
    let stop = if say.calls.is_empty() {
        "end_turn"
    } else {
        "tool_use"
    };
    events.push(
        json!({"type": "message_delta", "delta": {"stop_reason": stop,
        "stop_sequence": null}, "usage": {"output_tokens": 5}}),
    );
    events.push(json!({"type": "message_stop"}));
    let mut reply = text_reply("");
    reply.body = events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect::<String>()
        .into_bytes();
    reply
}

/// Answer `id` saying only `text`.
fn says(id: &str, text: &str) -> Reply {
    answer(
        id,
        Say {
            text: Some(text),
            ..Say::default()
        },
    )
}

/// Answer `id` saying `text` and calling `echo` with `input` as call `call`.
fn calls_echo(id: &str, text: Option<&str>, call: &str, input: Value) -> Reply {
    answer(
        id,
        Say {
            text,
            calls: vec![(call, "echo", input)],
            ..Say::default()
        },
    )
}

/// The bodies of the model requests the gateway's stand-in provider received, in order.
fn received(routed: &Routed) -> Vec<Value> {
    routed
        .upstream
        .received
        .lock()
        .unwrap()
        .iter()
        .filter_map(|got| serde_json::from_slice(&got.body).ok())
        .collect()
}

/// Hold every `echo` call at the tool provider until the returned gate gets a permit, so
/// a case can act while a call runs.
fn hold_echo(rig: &Rig) -> Arc<tokio::sync::Semaphore> {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    gate
}

/// Let `echo` calls run at once again.
fn release_echo(rig: &Rig) {
    *rig.provider.tool_gate.lock().unwrap() = None;
}

/// Wait until the runner holds every entry of session `binding`'s file. A run ends on
/// Claude Code's report of its turn's end, which can come before the host has taken the
/// turn's last rows in from the file. Answers what still differs after a minute, if
/// anything.
async fn caught_up(rig: &Rig, binding: &Binding) -> Option<String> {
    let reference = binding.session_ref().unwrap();
    let hashed = crate::claude_code::host::HASH_IDS
        .lock()
        .unwrap()
        .contains(&reference);
    let file = super::media::session_file(rig, &reference);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let mut journal = crate::claude_code::journal::Journal::new(&file);
        journal.refresh().unwrap();
        let held: Vec<String> = journal
            .entries(true)
            .unwrap()
            .into_iter()
            .map(|entry| if hashed { entry.hash_mid } else { entry.mid })
            .collect();
        let stored = rig.runner.stored_mids(&reference).unwrap();
        if stored == held {
            return None;
        }
        if tokio::time::Instant::now() >= deadline {
            return Some(format!("the runner holds {stored:?}; the file {held:?}"));
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// `run.tool_calls` of `run` once none of its calls reads `indeterminate` (a call's result
/// is taken in from the session file after the run's end is reported), or after a minute.
async fn settled_calls(rig: &Rig, binding: &Binding, run: &Value) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let page = rig
            .call(binding, "run.tool_calls", json!({"run_id": run}))
            .await;
        let open = page["calls"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|call| call["outcome"] == "indeterminate");
        if !open || tokio::time::Instant::now() >= deadline {
            return page;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// The outcome of each call `run.tool_calls` listed on `page`, in order.
fn outcomes(page: &Value) -> Vec<Value> {
    page["calls"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|call| call["outcome"].clone())
        .collect()
}

/// One `session.subscribe` and every frame it was sent, each as the wire's stream frame
/// carries it.
struct Opened {
    params: Value,
    subscription: Option<super::super::Subscription>,
    frames: Vec<Value>,
    /// How the stream ended, when it did: `{"error": <body>}` with the body of the error
    /// frame the wire ends it with (`code` and `message`), or `{"closed": <why>}` when the
    /// module stopped and its connection closed.
    ended: Option<Value>,
}

/// A reader's live view of a session: its subscription, opened again as a reader does
/// once the runner ends one.
struct Live {
    binding: Binding,
    opened: Vec<Opened>,
}

impl Live {
    async fn open(rig: &Rig, binding: &Binding, params: Value) -> Self {
        let mut live = Self {
            binding: binding.clone(),
            opened: Vec::new(),
        };
        live.attach(rig, params).await;
        live
    }

    /// Open another subscription with `params`.
    async fn attach(&mut self, rig: &Rig, params: Value) {
        let subscription = rig
            .runner
            .subscribe(&self.binding, &params)
            .await
            .unwrap_or_else(|refusal| panic!("session.subscribe {params} refused: {refusal:?}"));
        self.opened.push(Opened {
            params,
            subscription: Some(subscription),
            frames: Vec::new(),
            ended: None,
        });
    }

    /// The subscription's stream ended because `why`, as when the module stops.
    fn close(&mut self, why: &str) {
        let current = self.opened.last_mut().expect("a subscription");
        current.subscription = None;
        current.ended = Some(json!({"closed": why}));
    }

    /// Take everything the subscription sent since. A stream the runner ends (because the
    /// session's history was rewritten and `history_version` went up) is opened again live.
    async fn take(&mut self, rig: &Rig) {
        loop {
            let current = self.opened.last_mut().expect("a subscription");
            let Some(subscription) = current.subscription.as_mut() else {
                return;
            };
            match rig.runner.poll_later(subscription).await {
                Ok(frames) if frames.is_empty() => return,
                Ok(frames) => current.frames.extend(frames),
                Err(error) => {
                    // The wire ends the stream with a `transient` error frame
                    // (`wire::subscribe_stream`), and a reader subscribes again.
                    current.ended = Some(json!({"error": {"code": "transient",
                        "message": error.to_string()}}));
                    current.subscription = None;
                    self.attach(rig, json!({})).await;
                }
            }
        }
    }

    /// Every typed event the subscriptions were sent, in order.
    fn events(&self) -> Vec<&Value> {
        self.opened
            .iter()
            .flat_map(|opened| &opened.frames)
            .map(|frame| &frame["event"])
            .collect()
    }

    /// Follow the subscription until it sent run `run`'s end, then a moment more, so
    /// anything sent after that end is taken too. A stream opened again after the run
    /// ended (the session's history was rewritten once the run was over) doesn't carry
    /// that run's end, so the wait also stops when the stream is opened again.
    async fn until_ended(&mut self, rig: &Rig, run: &Value) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
        let opened = self.opened.len();
        while !self
            .events()
            .iter()
            .any(|event| event["type"] == "run_finished" && event["run_id"] == *run)
            && self.opened.len() == opened
        {
            self.take(rig).await;
            assert!(
                tokio::time::Instant::now() < deadline,
                "{run} never ended: {:#}",
                self.json()
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        self.take(rig).await;
    }

    /// The subscriptions as the set records them.
    fn json(&self) -> Value {
        json!({"subscriptions": self.opened.iter().map(|opened| json!({
            "params": opened.params,
            "frames": opened.frames,
            "ended": opened.ended,
        })).collect::<Vec<_>>()})
    }
}

/// One folder of the set: its session, the session's live view, the files recorded and
/// what the case expected that didn't hold.
struct Case {
    folder: &'static str,
    binding: Binding,
    live: Live,
    /// The test folders' paths, each with what every file writes in its place: `/scratch`
    /// for the path, and `-scratch` for the path as Claude Code names a project's folder
    /// after it (each character but a letter or digit made `-`).
    roots: Vec<(String, &'static str)>,
    files: Vec<(String, String)>,
    failed: Vec<String>,
}

impl Case {
    /// Case `folder` on Claude Code session `session`, its subscription opened before
    /// anything is sent to it.
    async fn open(rig: &Rig, folder: &'static str, session: &str) -> Self {
        let binding = rig.binding(session);
        let live = Live::open(rig, &binding, json!({})).await;
        let mut paths = Vec::new();
        if let Ok(canonical) = rig.root.canonicalize() {
            paths.push(canonical.to_string_lossy().into_owned());
        }
        paths.push(rig.root.to_string_lossy().into_owned());
        let mut roots = Vec::new();
        for path in paths {
            let named: String = path
                .chars()
                .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
                .collect();
            roots.push((path, "/scratch"));
            roots.push((named, "-scratch"));
        }
        Self {
            folder,
            binding,
            live,
            roots,
            files: Vec::new(),
            failed: Vec::new(),
        }
    }

    fn owner(&self) -> Binding {
        self.binding.clone()
    }

    /// Note that `what` didn't hold unless `holds`.
    fn expect(&mut self, holds: bool, what: impl std::fmt::Display) {
        if !holds {
            self.failed.push(format!("{}: {what}", self.folder));
        }
    }

    /// Record `value` as file `name`.
    fn keep(&mut self, name: &str, value: &Value) {
        let mut text = serde_json::to_string_pretty(value).unwrap();
        for (root, written) in &self.roots {
            text = text.replace(root.as_str(), written);
        }
        assert!(
            !self.files.iter().any(|(kept, _)| kept == name),
            "{}/{name} recorded twice",
            self.folder
        );
        self.files.push((name.to_owned(), text + "\n"));
    }

    /// File `name` as recorded.
    fn kept(&self, name: &str) -> Value {
        let (_, text) = self
            .files
            .iter()
            .find(|(kept, _)| kept == name)
            .unwrap_or_else(|| panic!("{}/{name} wasn't recorded", self.folder));
        serde_json::from_str(text).unwrap()
    }

    /// Call `method` with `params` as the owner, and record the reply as `name`.
    async fn call(&mut self, rig: &Rig, name: &str, method: &str, params: Value) -> Value {
        let binding = self.owner();
        self.call_as(rig, &binding, name, method, params).await
    }

    /// Call `method` with `params` as `binding`, and record the reply as `name`: the reply,
    /// or for a refusal, the body of the error frame the wire answers it with.
    async fn call_as(
        &mut self,
        rig: &Rig,
        binding: &Binding,
        name: &str,
        method: &str,
        params: Value,
    ) -> Value {
        let body = json!({"method": method, "params": params}).to_string();
        // Boxed for the reason `Rig::call` gives: every case awaits this many times.
        let reply = match Box::pin(rig.runner.dispatch(binding, body.as_bytes())).await {
            Ok(text) => serde_json::from_str(&text).unwrap(),
            Err(refusal) => {
                self.expect(
                    false,
                    format!("{name}: {method} {params} refused: {refusal:?}"),
                );
                serde_json::to_value(&refusal).unwrap()
            }
        };
        self.keep(name, &reply);
        reply
    }

    /// Send `send` as `sender` and follow its run to its end; answers the run's id and
    /// final status.
    async fn run(&mut self, rig: &Rig, sender: &Binding, send: Value) -> (Value, Value) {
        let run = rig.start_run(sender, send).await;
        let status = self.ended(rig, &run).await;
        (run, status)
    }

    /// Wait for run `run` to end, following the subscription meanwhile as a reader does,
    /// then for the subscription to have sent the run's end and for the runner to have
    /// stored every message Claude Code wrote to its session file for the run; answers the
    /// run's status.
    async fn ended(&mut self, rig: &Rig, run: &Value) -> Value {
        let binding = self.owner();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
        loop {
            self.live.take(rig).await;
            let status = rig
                .call(&binding, "run.status", json!({"run_id": run}))
                .await;
            if !matches!(
                status["state"].as_str(),
                Some("pending" | "active" | "paused")
            ) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{run} never ended: {status}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        let status = settle(&rig.runner, &binding, run, 120).await;
        self.live.until_ended(rig, run).await;
        if let Some(behind) = caught_up(rig, &binding).await {
            self.expect(false, format!("after run {run}: {behind}"));
        }
        status
    }

    /// Record the pages a reader reads at the case's end: `session.read` with display
    /// facts and raw `session.history`, each in every media mode, and `session.history` in
    /// display form, which takes no `media` (display rows describe media and never inline
    /// it); the session's head; and every frame the subscription was sent.
    async fn pages(&mut self, rig: &Rig) {
        for (mode, media) in MEDIA {
            let with = |mut params: Value| {
                if let Some(media) = media {
                    params["media"] = json!(media);
                }
                params
            };
            self.call(
                rig,
                &format!("session-read-{mode}.json"),
                "session.read",
                with(json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true})),
            )
            .await;
            self.call(
                rig,
                &format!("session-history-{mode}.json"),
                "session.history",
                with(json!({"limit": 100})),
            )
            .await;
        }
        self.call(
            rig,
            "session-history-display.json",
            "session.history",
            json!({"limit": 100, "form": "display"}),
        )
        .await;
        self.call(rig, "session-head.json", "session.head", json!({}))
            .await;
        self.live.take(rig).await;
        let frames = self.live.json();
        self.keep("subscribe-frames.json", &frames);
    }

    /// The entries of recorded page `name`.
    fn entries_of(&self, name: &str) -> Vec<Value> {
        self.kept(name)["messages"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }
}

/// Case 1: an answer that reasons aloud, then one whose reasoning came back with no text
/// (as Anthropic sends thinking it doesn't show): Claude Code stores that one as a
/// thinking block of no text, and reads keep it as a reasoning part of no text.
async fn text_and_reasoning(rig: &Rig, routed: &Routed) -> Case {
    let mut case = Case::open(rig, "01-text-and-reasoning", "cc-pages-text").await;
    let owner = case.owner();
    routed.answer([answer(
        "msg_text_reasoned",
        Say {
            thinking: Some("Weighing the question before answering."),
            text: Some("Here is the answer, after thinking it over."),
            ..Say::default()
        },
    )]);
    let (_, first) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "Think it over, then answer.", "send_id": "text-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    case.expect(first["state"] == "completed", format!("first run: {first}"));
    routed.answer([answer(
        "msg_text_unshown",
        Say {
            thinking: Some(""),
            text: Some("Briefly: yes."),
            ..Say::default()
        },
    )]);
    let (_, second) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "Answer again, briefly.", "send_id": "text-2"}),
        )
        .await;
    case.expect(
        second["state"] == "completed",
        format!("second run: {second}"),
    );
    case.pages(rig).await;
    let read = case.entries_of("session-read-inline.json");
    let stored = read.iter().find(|entry| entry["mid"] == "msg_text_unshown");
    case.expect(
        stored.is_some_and(|entry| {
            entry["message"]["content"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|block| block["type"] == "thinking" && block["thinking"] == "")
        }),
        format!("no read entry holds the empty thinking block: {stored:?}"),
    );
    let rows = case.entries_of("session-history-display.json");
    let row = rows.iter().find(|entry| entry["mid"] == "msg_text_unshown");
    case.expect(
        row.is_some_and(|entry| {
            entry["row"]["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|part| part["type"] == "reasoning" && part["text"] == "")
        }),
        format!("no display row keeps the empty reasoning part: {row:?}"),
    );
    case
}

/// Case 2: a call of each outcome, one run each, on a session whose step limit is two: a
/// call that runs and succeeds, a call of a tool the session doesn't offer (Claude Code
/// answers it with an error), a run whose second step's call is refused unrun at the
/// step limit, and a call stopped while it runs, read before and after a further run
/// sends what Claude Code stored for it.
async fn tool_outcomes(rig: &Rig, routed: &Routed) -> Case {
    let mut case = Case::open(rig, "02-tool-outcomes", "cc-pages-tools").await;
    let owner = case.owner();
    let mut runs = Vec::new();
    routed.answer([
        calls_echo(
            "msg_tools_echo",
            Some("Calling echo."),
            "toolu_tools_echo",
            json!({"text": "hi"}),
        ),
        says("msg_tools_echo_done", "Echo said hi."),
    ]);
    let (run, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "Call echo.", "send_id": "tools-succeeded", "model": model(),
                "plan": plan(), "stop_when": {"max_steps": 2}}),
        )
        .await;
    case.expect(
        status["state"] == "completed",
        format!("succeeded: {status}"),
    );
    runs.push(("succeeded", run));
    routed.answer([
        answer(
            "msg_tools_missing",
            Say {
                text: Some("Running a tool this session doesn't offer."),
                calls: vec![("toolu_tools_missing", "Bash", json!({"command": "ls"}))],
                ..Say::default()
            },
        ),
        says("msg_tools_missing_done", "That tool isn't available here."),
    ]);
    let (run, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "List the folder.", "send_id": "tools-failed"}),
        )
        .await;
    case.expect(status["state"] == "completed", format!("failed: {status}"));
    runs.push(("failed", run));
    routed.answer([
        calls_echo(
            "msg_tools_step_one",
            None,
            "toolu_tools_step_one",
            json!({"text": "one"}),
        ),
        calls_echo(
            "msg_tools_step_two",
            None,
            "toolu_tools_step_two",
            json!({"text": "two"}),
        ),
    ]);
    let (run, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "Call echo as often as you can.", "send_id": "tools-step-limit"}),
        )
        .await;
    case.expect(
        status["state"] == "max_steps",
        format!("step limit: {status}"),
    );
    runs.push(("step-limit", run));
    let gate = hold_echo(rig);
    routed.answer([calls_echo(
        "msg_tools_held",
        Some("Calling echo; it takes a while."),
        "toolu_tools_held",
        json!({"text": "slow"}),
    )]);
    let before = rig.echo_keys().len();
    let run = rig
        .start_run(
            &owner,
            json!({"prompt": "Call echo, then wait for it.", "send_id": "tools-stopped"}),
        )
        .await;
    rig.wait_for_echoes(before + 1).await;
    case.call(rig, "run-cancel.json", "run.cancel", json!({"run_id": run}))
        .await;
    let status = case.ended(rig, &run).await;
    drop(gate);
    release_echo(rig);
    case.expect(status["state"] == "cancelled", format!("stopped: {status}"));
    runs.push(("stopped", run));
    // Read right after the stop: the stopped call is stored, its result not yet.
    case.call(
        rig,
        "session-read-after-stop.json",
        "session.read",
        json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
    )
    .await;
    // The next run's request carries what Claude Code stored for the stopped call.
    routed.answer([says("msg_tools_after_stop", "Stopped, as asked.")]);
    let (_, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "Did that stop?", "send_id": "tools-after-stop"}),
        )
        .await;
    case.expect(
        status["state"] == "completed",
        format!("after the stop: {status}"),
    );
    let mut listed = Vec::new();
    for (label, run) in &runs {
        let calls = settled_calls(rig, &owner, run).await;
        case.keep(&format!("run-tool-calls-{label}.json"), &calls);
        listed.push(outcomes(&calls));
        case.call(
            rig,
            &format!("run-status-{label}.json"),
            "run.status",
            json!({"run_id": run}),
        )
        .await;
    }
    eprintln!("tool outcomes: {listed:?}");
    case.expect(
        listed
            == [
                vec![json!("succeeded")],
                vec![json!("failed")],
                vec![json!("succeeded"), json!("not_executed")],
                vec![json!("failed")],
            ],
        format!("the runs' calls: {listed:?}"),
    );
    case.pages(rig).await;
    // Only the calls no tool answered say why, on reads and display rows alike.
    let expected = vec![
        (json!("toolu_tools_echo"), Value::Null),
        (json!("toolu_tools_missing"), Value::Null),
        (json!("toolu_tools_step_one"), Value::Null),
        (json!("toolu_tools_step_two"), json!("not_executed")),
        (json!("toolu_tools_held"), json!("cancelled")),
    ];
    let read = unanswered_marks(&case.kept("session-read-inline.json"));
    case.expect(read == expected, format!("tool times: {read:?}"));
    let rows = unanswered_marks(&case.kept("session-history-display.json"));
    case.expect(rows == expected, format!("display rows: {rows:?}"));
    let stopped: Vec<&Value> = case
        .live
        .events()
        .into_iter()
        .filter(|event| {
            event["type"] == "tool_finished" && event["tool_call_id"] == "toolu_tools_held"
        })
        .collect();
    case.expect(
        stopped.len() == 1 && stopped[0]["outcome"] == "cancelled",
        format!("the stopped call's live finish: {stopped:?}"),
    );
    case
}

/// Each tool call `page` shows and its `unanswered` mark, as `(tool_call_id, unanswered)`:
/// from a read's tool times, or a display page's tool call parts.
fn unanswered_marks(page: &Value) -> Vec<(Value, Value)> {
    let mut marks = Vec::new();
    for entry in page["messages"].as_array().into_iter().flatten() {
        for time in entry["tool_times"].as_array().into_iter().flatten() {
            marks.push((time["tool_call_id"].clone(), time["unanswered"].clone()));
        }
        for part in entry["row"]["parts"].as_array().into_iter().flatten() {
            if part["type"] == "tool_call" {
                marks.push((part["tool_call_id"].clone(), part["unanswered"].clone()));
            }
        }
    }
    marks
}

/// Case 3: a photo and a file, each uploaded by the phone sender and sent with a
/// prompt, and the photo's bytes read back with `session.media_read`. Claude Code writes
/// its note naming its saved copy of the photo into the session file, and neither the
/// model's requests nor any recorded page holds it.
async fn photo_and_file(rig: &Rig, routed: &Routed) -> Case {
    use super::media::{content, decoded, encoded, sha256, upload, written_notes, PDF, PNG};
    let mut case = Case::open(rig, "03-photo-and-file", "cc-pages-media").await;
    let owner = case.owner();
    let asked = received(routed).len();
    routed.answer([says("msg_media_hello", "Hello. Send me a photo or a file.")]);
    let (_, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "Hello.", "send_id": "media-hello", "model": model(), "plan": plan()}),
        )
        .await;
    case.expect(status["state"] == "completed", format!("hello: {status}"));
    let photo = decoded(PNG);
    let id = upload(rig, &owner, "image/png", &photo).await;
    routed.answer([says(
        "msg_media_photo",
        "A tiny test image, two pixels square.",
    )]);
    let (_, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "What is in this photo?", "send_id": "media-photo",
                "content": content(&[id])}),
        )
        .await;
    case.expect(status["state"] == "completed", format!("photo: {status}"));
    let id = upload(rig, &owner, "application/pdf", PDF).await;
    routed.answer([says("msg_media_file", "A one-page PDF with no text on it.")]);
    let (_, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "Read this file.", "send_id": "media-file",
                "content": content(&[id])}),
        )
        .await;
    case.expect(status["state"] == "completed", format!("file: {status}"));
    let read = case
        .call(
            rig,
            "session-media-read-photo.json",
            "session.media_read",
            json!({"sha256": sha256(&photo), "offset": 0, "length": photo.len()}),
        )
        .await;
    case.expect(
        read["data"] == encoded(&photo),
        format!("the photo's bytes: {read}"),
    );
    case.pages(rig).await;
    let file = super::media::session_file(rig, &owner.session_ref().unwrap());
    let written = written_notes(&file);
    case.expect(
        written.len() == 1,
        format!("Claude Code's notes in the session file: {written:?}"),
    );
    for request in &received(routed)[asked..] {
        let text = request.to_string();
        case.expect(
            !text.contains("[Image") && written.iter().all(|note| !text.contains(note.as_str())),
            format!("a model request holds Claude Code's image note: {text}"),
        );
    }
    let leaked: Vec<&str> = case
        .files
        .iter()
        .filter(|(_, text)| text.contains("[Image"))
        .map(|(name, _)| name.as_str())
        .collect();
    case.expect(
        leaked.is_empty(),
        format!("recorded pages holding Claude Code's image note: {leaked:?}"),
    );
    case
}

/// Case 4: a plan note and a turn note. The owner changes the plan's system text, to apply
/// at its next reconcile point and be told to the model meanwhile as a plan note; the
/// next run's first request carries it. While that run's `echo` call runs, the plan's
/// sender `magic-context` sends a template's note listing `turn_system`, which goes out
/// after the call's result. Runs last of the stand-in provider's cases: it changes the
/// system text the tool provider answers.
async fn notes(rig: &Rig, routed: &Routed) -> Case {
    let mut case = Case::open(rig, "04-plan-and-turn-notes", "cc-pages-notes").await;
    let owner = case.owner();
    let (named, note) = super::notices::with_sender();
    routed.answer([says("msg_notes_ready", "Ready.")]);
    let (_, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "Get ready.", "send_id": "notes-ready", "model": model(),
                "plan": named.clone()}),
        )
        .await;
    case.expect(status["state"] == "completed", format!("ready: {status}"));
    rig.provider.texts.lock().unwrap().insert(
        "prefrontal-core".into(),
        super::rendering::CHANGED_TEXT.into(),
    );
    let mut changed = named;
    changed["system_text_items"][0]["params"]["role"] = json!("changed");
    let refreshed = case
        .call(
            rig,
            "session-refresh.json",
            "session.refresh",
            json!({"plan": changed, "policy": "notes_until_rebuild", "generation": 1,
                "system_note": PLAN_NOTE}),
        )
        .await;
    case.expect(
        refreshed["accepted_generation"] == 1,
        format!("the refresh: {refreshed}"),
    );
    let gate = hold_echo(rig);
    routed.answer([
        calls_echo(
            "msg_notes_call",
            Some("Calling echo."),
            "toolu_notes_echo",
            json!({"text": "hi"}),
        ),
        says("msg_notes_done", "Echo said hi, and I have the note."),
    ]);
    let asked = received(routed).len();
    let echoes = rig.echo_keys().len();
    let run = rig
        .start_run(
            &owner,
            json!({"prompt": "Call echo.", "send_id": "notes-run"}),
        )
        .await;
    rig.wait_for_echoes(echoes + 1).await;
    case.call_as(
        rig,
        &as_module(&owner, "magic-context"),
        "session-send-turn-note.json",
        "session.send",
        note(1),
    )
    .await;
    gate.add_permits(1);
    let status = case.ended(rig, &run).await;
    release_echo(rig);
    case.expect(
        status["state"] == "completed",
        format!("noted run: {status}"),
    );
    let sent = received(routed)[asked..].to_vec();
    case.expect(
        sent.first()
            .is_some_and(|request| request.to_string().contains(PLAN_NOTE)),
        "the run's first request didn't carry the plan note",
    );
    case.expect(
        sent.last()
            .is_some_and(|request| request.to_string().contains("NOTE 1")),
        "the request after the call didn't carry the turn note",
    );
    case.pages(rig).await;
    let read = case.kept("session-read-inline.json").to_string();
    case.expect(
        read.contains("\"delivered_as\":\"turn_system\""),
        "no read entry serves the turn note as a notice",
    );
    case
}

/// The owner's note telling the model the plan's system text changed.
const PLAN_NOTE: &str = "The plan's system text changed: keep answers short.";

/// Case 5: a run on the session's model, one at another effort, then one on another model
/// at another effort.
async fn model_switch(rig: &Rig, routed: &Routed) -> Case {
    let mut case = Case::open(rig, "05-model-and-effort-switch", "cc-pages-switch").await;
    let owner = case.owner();
    let runs = [
        (
            "msg_switch_haiku",
            json!({"provider": "anthropic", "model": "claude-haiku-5-5"}),
            "Answered on claude-haiku-5-5.",
        ),
        (
            "msg_switch_high",
            json!({"provider": "anthropic", "model": "claude-haiku-5-5", "variant": "high"}),
            "Answered on claude-haiku-5-5 at high effort.",
        ),
        (
            "msg_switch_opus",
            json!({"provider": "anthropic", "model": "claude-opus-4-5", "variant": "low"}),
            "Answered on claude-opus-4-5 at low effort.",
        ),
    ];
    for (at, (id, selected, text)) in runs.into_iter().enumerate() {
        let name = selected["model"].as_str().unwrap().to_owned();
        routed.answer([answer(
            id,
            Say {
                model: Some(&name),
                thinking: Some("Thinking it over on this model."),
                text: Some(text),
                ..Say::default()
            },
        )]);
        let asked = received(routed).len();
        let mut send = json!({"prompt": format!("Run {} of three.", at + 1),
            "send_id": format!("switch-{}", at + 1), "model": selected});
        if at == 0 {
            send["plan"] = plan();
        }
        let (run, status) = case.run(rig, &owner, send).await;
        case.expect(
            status["state"] == "completed",
            format!("run {}: {status}", at + 1),
        );
        case.keep(&format!("run-status-{}.json", at + 1), &status);
        case.call(
            rig,
            &format!("session-head-after-run-{}.json", at + 1),
            "session.head",
            json!({}),
        )
        .await;
        let went = received(routed)[asked..].to_vec();
        let effort = selected["variant"].as_str().unwrap_or("medium");
        case.expect(
            !went.is_empty()
                && went.iter().all(|request| {
                    request["model"] == selected["model"]
                        && request["output_config"]["effort"] == effort
                }),
            format!(
                "run {run}'s requests went out as {:?}",
                went.iter()
                    .map(|request| (&request["model"], &request["output_config"]))
                    .collect::<Vec<_>>()
            ),
        );
    }
    case.pages(rig).await;
    case
}

/// Case 6: a head whose history was stored before provider message ids were, as the first
/// test head in production was: each answer kept under its content hash. The module is then
/// deployed (restarted) with ids, and takes the session up again, moving its history to
/// provider ids in one write; a further restart changes nothing. Its turns run on the
/// scripted stand-in model (`probes/claude-code-linux/standin.py`) in the gateway's place,
/// as `real_claude_code_pre_deploy_history_moves_to_provider_ids_in_one_write` runs them,
/// so their prompts name the stand-in's scripts.
async fn legacy_upgrade(rig: &mut Rig) -> Case {
    let mut case = Case::open(rig, "06-legacy-id-upgrade", "cc-pages-legacy").await;
    let owner = case.owner();
    let reference = owner.session_ref().unwrap();
    crate::claude_code::host::HASH_IDS
        .lock()
        .unwrap()
        .insert(reference.clone());
    let (_, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "[[script:cc-echo]] Call echo, please.", "send_id": "legacy-1",
                "model": model(), "plan": plan()}),
        )
        .await;
    case.expect(
        status["state"] == "completed",
        format!("echo run: {status}"),
    );
    let (_, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "[[script:plain]] Now answer plainly.", "send_id": "legacy-2"}),
        )
        .await;
    case.expect(
        status["state"] == "completed",
        format!("plain run: {status}"),
    );
    let before = case
        .call(
            rig,
            "session-head-before-upgrade.json",
            "session.head",
            json!({}),
        )
        .await;
    case.call(
        rig,
        "session-read-inline-before-upgrade.json",
        "session.read",
        json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
    )
    .await;
    case.call(
        rig,
        "session-history-display-before-upgrade.json",
        "session.history",
        json!({"limit": 100, "form": "display"}),
    )
    .await;
    case.live.take(rig).await;
    // The deploy: the module stops (ending every stream) and starts with ids, and the
    // session is taken up again as a send to it would.
    crate::claude_code::host::HASH_IDS
        .lock()
        .unwrap()
        .remove(&reference);
    case.live.close("the module stopped");
    rig.restart().await;
    case.live.attach(rig, json!({})).await;
    follow_again(rig, &reference).await;
    rig.runner.catch_up(&reference).await;
    if let Some(behind) = caught_up(rig, &owner).await {
        case.expect(false, format!("after the upgrade: {behind}"));
    }
    case.live.take(rig).await;
    let after = case
        .call(
            rig,
            "session-head-after-upgrade.json",
            "session.head",
            json!({}),
        )
        .await;
    case.live.close("the module stopped");
    rig.restart().await;
    case.live.attach(rig, json!({})).await;
    follow_again(rig, &reference).await;
    rig.runner.catch_up(&reference).await;
    let again = case
        .call(
            rig,
            "session-head-after-second-restart.json",
            "session.head",
            json!({}),
        )
        .await;
    eprintln!(
        "legacy upgrade: history_version {} -> {} -> {}; incarnation {} -> {} -> {}",
        before["history_version"],
        after["history_version"],
        again["history_version"],
        before["incarnation"],
        after["incarnation"],
        again["incarnation"]
    );
    case.expect(
        after["history_version"].as_u64() == before["history_version"].as_u64().map(|v| v + 1),
        format!(
            "the upgrade moved the history version from {} to {}",
            before["history_version"], after["history_version"]
        ),
    );
    case.expect(
        again["history_version"] == after["history_version"],
        "the second restart moved the history version",
    );
    case.pages(rig).await;
    let ids = case.kept("session-read-inline.json").to_string();
    case.expect(
        ids.contains("\"mid\":\"msg_"),
        "no entry reads under a provider message id after the upgrade",
    );
    case
}

fn sample_head_plan() -> Value {
    // Use the same sender and reader names as the published sample's replies and filenames.
    head_plan_with_roles("occipital", "hippocampus")
}

/// Case 7: `role.describe` and `session.head` as the owner, the phone sender and the
/// history reader named in the plan.
async fn describe_and_head(rig: &Rig, routed: &Routed) -> Case {
    let mut case = Case::open(rig, "07-describe-and-head", "cc-pages-head").await;
    let owner = case.owner();
    routed.answer([says("msg_head_hello", "Hello.")]);
    let (_, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "Say hello.", "send_id": "head-1", "model": model(),
                 "plan": sample_head_plan()}),
        )
        .await;
    case.expect(status["state"] == "completed", format!("hello: {status}"));
    case.call(rig, "role-describe.json", "role.describe", json!({}))
        .await;
    for module in ["occipital", "hippocampus"] {
        case.call_as(
            rig,
            &as_module(&owner, module),
            &format!("session-head-as-{module}.json"),
            "session.head",
            json!({}),
        )
        .await;
    }
    case.pages(rig).await;
    case
}

/// Case 8: a send that rides a tool result, from the plan's sender `magic-context` while
/// the call runs, served as a notice on the message holding that result and announced
/// live as it lands; then two sends of the owner's (core's) carrying message marks, one
/// `notice` and one `speaks_for` (the contract refuses both on one send).
async fn notices_and_marks(rig: &Rig, routed: &Routed) -> Case {
    let mut case = Case::open(rig, "08-notices-and-marks", "cc-pages-notices").await;
    let owner = case.owner();
    let (named, _) = super::notices::with_sender();
    let gate = hold_echo(rig);
    routed.answer([
        calls_echo(
            "msg_notices_call",
            Some("Calling echo."),
            "toolu_notices_echo",
            json!({"text": "hi"}),
        ),
        says("msg_notices_done", "Echo said hi, and a note came with it."),
    ]);
    let echoes = rig.echo_keys().len();
    let run = rig
        .start_run(
            &owner,
            json!({"prompt": "Call echo.", "send_id": "notices-run", "model": model(),
                "plan": named}),
        )
        .await;
    rig.wait_for_echoes(echoes + 1).await;
    case.call_as(
        rig,
        &as_module(&owner, "magic-context"),
        "session-send-ride.json",
        "session.send",
        json!({"prompt": "A note that rides the tool's result.", "send_id": "ride-1",
            "delivery": ["tool_result", "steer"]}),
    )
    .await;
    gate.add_permits(1);
    let status = case.ended(rig, &run).await;
    release_echo(rig);
    case.expect(
        status["state"] == "completed",
        format!("ridden run: {status}"),
    );
    for (send_id, text, marks) in [
        (
            "core-notice",
            "A notice from core: the build is green.",
            json!({"notice": true}),
        ),
        (
            "core-speaks-for",
            "Words agent-a asked core to pass on.",
            json!({"speaks_for": {"agent_id": "agent-a"}}),
        ),
    ] {
        routed.answer([says(
            &format!("msg_notices_{}", send_id.replace('-', "_")),
            "Noted.",
        )]);
        let mut send = json!({"prompt": text, "send_id": send_id});
        for (mark, value) in marks.as_object().unwrap() {
            send[mark] = value.clone();
        }
        let (_, status) = case.run(rig, &owner, send).await;
        case.expect(
            status["state"] == "completed",
            format!("{send_id}: {status}"),
        );
    }
    case.pages(rig).await;
    let read = case.entries_of("session-read-inline.json");
    case.expect(
        read.iter()
            .any(|entry| entry["notices"].as_array().is_some_and(|n| !n.is_empty())),
        "no read entry serves the ride as a notice",
    );
    case.expect(
        read.iter().any(|entry| entry["notice"] == true),
        "no read entry carries the `notice` mark",
    );
    case.expect(
        read.iter()
            .any(|entry| entry["speaks_for"]["agent_id"] == "agent-a"),
        "no read entry carries the `speaks_for` mark",
    );
    let delivered = case
        .live
        .events()
        .iter()
        .any(|event| event["type"] == "notice_delivered");
    case.expect(delivered, "no `notice_delivered` frame");
    case
}

/// Case 9: a phone send (from the plan's sender, with a
/// `client_message_id`) and a module's send (the owner's, with its `send_id`), both shown
/// on the display facts of the messages they landed as.
async fn client_and_send_ids(rig: &Rig, routed: &Routed) -> Case {
    let mut case = Case::open(rig, "09-client-and-send-ids", "cc-pages-ids").await;
    let owner = case.owner();
    let phone = as_module(&owner, "occipital");
    routed.answer([says("msg_ids_core", "Core's send, answered.")]);
    let (_, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "A module's send.", "send_id": "core-send-1", "model": model(),
                 "plan": sample_head_plan()}),
        )
        .await;
    case.expect(status["state"] == "completed", format!("core: {status}"));
    routed.answer([says("msg_ids_phone", "The phone's send, answered.")]);
    let (_, status) = case
        .run(
            rig,
            &phone,
            json!({"prompt": "Sent from the phone.", "send_id": "phone-send-1",
                "client_message_id": "phone-message-1", "delivery": ["steer", "idle_start"]}),
        )
        .await;
    case.expect(status["state"] == "completed", format!("phone: {status}"));
    case.call(
        rig,
        "session-send-status-core.json",
        "session.send_status",
        json!({"send_id": "core-send-1"}),
    )
    .await;
    case.call_as(
        rig,
        &phone,
        "session-send-status-occipital.json",
        "session.send_status",
        json!({"send_id": "phone-send-1"}),
    )
    .await;
    case.call_as(
        rig,
        &phone,
        "session-read-inline-as-occipital.json",
        "session.read",
        json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
    )
    .await;
    case.pages(rig).await;
    let read = case.entries_of("session-read-inline.json");
    case.expect(
        read.iter().any(|entry| {
            entry["client_message_id"] == "phone-message-1" && entry["send_id"] == "phone-send-1"
        }),
        "no read entry shows the phone's client_message_id and send_id",
    );
    case.expect(
        read.iter().any(|entry| entry["send_id"] == "core-send-1"),
        "no read entry shows the module's send_id",
    );
    case
}

/// Case 10: a call still running when the session is read, and a second subscription
/// opened while it runs.
async fn long_call(rig: &Rig, routed: &Routed) -> Case {
    let mut case = Case::open(rig, "10-long-call", "cc-pages-long-call").await;
    let owner = case.owner();
    let gate = hold_echo(rig);
    routed.answer([
        calls_echo(
            "msg_long_call",
            Some("Calling echo; it runs a while."),
            "toolu_long_call",
            json!({"text": "slow"}),
        ),
        says("msg_long_call_done", "Echo finally said hi."),
    ]);
    let echoes = rig.echo_keys().len();
    let run = rig
        .start_run(
            &owner,
            json!({"prompt": "Call echo and wait for it.", "send_id": "long-call",
                "model": model(), "plan": plan()}),
        )
        .await;
    rig.wait_for_echoes(echoes + 1).await;
    // The module stores the answer that made the call once Claude Code has written it,
    // while the call runs: the reads below are taken after that.
    let reference = owner.session_ref().unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while !rig
        .runner
        .holds_message(&reference, "msg_long_call")
        .unwrap()
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the answer that made the call wasn't stored while the call ran"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    case.call(
        rig,
        "session-read-mid-call.json",
        "session.read",
        json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
    )
    .await;
    case.call(
        rig,
        "session-history-display-mid-call.json",
        "session.history",
        json!({"limit": 100, "form": "display"}),
    )
    .await;
    case.call(rig, "session-head-mid-call.json", "session.head", json!({}))
        .await;
    let status = case
        .call(
            rig,
            "run-status-mid-call.json",
            "run.status",
            json!({"run_id": run}),
        )
        .await;
    case.expect(
        status["state"] == "active",
        format!("mid-call run: {status}"),
    );
    let mut mid = Live::open(rig, &owner, json!({"from": "live"})).await;
    // Give the attach time to be sent all it gets while the call still runs.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    mid.take(rig).await;
    let while_running = mid.events().len();
    let started_while_running = mid
        .events()
        .iter()
        .any(|event| event["type"] == "tool_started");
    // Claude Code writes the answer that made the call while the call runs, and the module
    // stores it then: the attach is replayed the answer's start and the call's start.
    case.expect(
        started_while_running,
        "the mid-call subscription was sent no tool_started while the call ran",
    );
    gate.add_permits(1);
    let status = case.ended(rig, &run).await;
    release_echo(rig);
    case.expect(
        status["state"] == "completed",
        format!("long call: {status}"),
    );
    mid.until_ended(rig, &run).await;
    let started = mid
        .events()
        .iter()
        .any(|event| event["type"] == "tool_started");
    case.expect(
        started,
        "the mid-call subscription was never sent the call's start",
    );
    let mut frames = mid.json();
    frames["frames_while_call_ran"] = json!(while_running);
    case.keep("subscribe-frames-opened-mid-call.json", &frames);
    case.pages(rig).await;
    case
}

/// The text of a tool's output of at least `bytes` bytes, in numbered lines.
fn long_output(bytes: usize) -> String {
    let mut output = String::new();
    let mut line = 1;
    while output.len() < bytes {
        output.push_str(&format!(
            "line {line:05}: the tool's output goes on, and on, and on.\n"
        ));
        line += 1;
    }
    output
}

/// Case 11: long payloads, in two runs. The first calls `echo` with arguments over 2,048
/// bytes, and the tool answers about 100 KB: more than the module's tool lane takes back
/// for a tool that doesn't answer in `tool-result/v1` (64 KiB), so the call's result is the
/// lane's `tool_result_too_large` error. The second's tool answers about 60 KB, which is
/// stored whole. Both are read in display form with the app limits, and the long call, the
/// refused result and the stored long result are each read exactly.
async fn long_payloads(rig: &Rig, routed: &Routed) -> Case {
    let mut case = Case::open(rig, "11-long-payloads", "cc-pages-long-payloads").await;
    let owner = case.owner();
    let argument = "a long argument, word after word; ".repeat(90);
    assert!(argument.len() > 2_048);
    let key = ("prefrontal-core".to_owned(), "echo".to_owned());
    let usual = rig.provider.tool_replies.lock().unwrap().get(&key).cloned();
    let runs = [
        (
            "long-args",
            100_000,
            "msg_long_args",
            "toolu_long_args",
            json!({"text": argument}),
            "Call echo with a long argument.",
        ),
        (
            "long-output",
            60_000,
            "msg_long_output",
            "toolu_long_output",
            json!({"text": "print a lot"}),
            "Call echo for a long output.",
        ),
    ];
    for (at, (send_id, bytes, id, call, input, prompt)) in runs.into_iter().enumerate() {
        rig.provider.tool_replies.lock().unwrap().insert(
            key.clone(),
            json!({"content": [{"type": "text", "text": long_output(bytes)}]}),
        );
        routed.answer([
            calls_echo(id, Some("Calling echo."), call, input),
            says(&format!("{id}_read"), "That output was long."),
        ]);
        let mut send = json!({"prompt": prompt, "send_id": send_id});
        if at == 0 {
            send["model"] = model();
            send["plan"] = plan();
        }
        let (_, status) = case.run(rig, &owner, send).await;
        case.expect(
            status["state"] == "completed",
            format!("{send_id}: {status}"),
        );
    }
    if let Some(usual) = usual {
        rig.provider.tool_replies.lock().unwrap().insert(key, usual);
    }
    case.pages(rig).await;
    let limited = case
        .call(
            rig,
            "session-history-display-app-limits.json",
            "session.history",
            json!({"limit": 100, "form": "display", "limits": app_limits()}),
        )
        .await
        .to_string();
    case.expect(
        limited.contains("\"arguments_truncated\":true"),
        "the call's arguments weren't cut at the app limits",
    );
    case.expect(
        limited.contains("\"truncated\":true"),
        "the long result wasn't cut at the app limits",
    );
    let read = case.entries_of("session-read-inline.json");
    let ordinal_of = |find: &dyn Fn(&Value) -> bool| {
        read.iter()
            .find(|entry| find(entry))
            .map(|entry| entry["ordinal"].clone())
    };
    let result_of = |call: &'static str| {
        move |entry: &Value| {
            entry["message"]["content"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|block| block["tool_use_id"] == call)
        }
    };
    let exact = [
        ("call", ordinal_of(&|entry| entry["mid"] == "msg_long_args")),
        ("refused-result", ordinal_of(&result_of("toolu_long_args"))),
        ("result", ordinal_of(&result_of("toolu_long_output"))),
    ];
    for (name, ordinal) in exact {
        case.expect(ordinal.is_some(), format!("no {name} message was read"));
        if let Some(ordinal) = ordinal {
            case.call(
                rig,
                &format!("session-read-exact-{name}.json"),
                "session.read",
                json!({"from_ordinal": ordinal, "limit": 1, "include_display_facts": true}),
            )
            .await;
        }
    }
    let refused = case
        .kept("session-read-exact-refused-result.json")
        .to_string();
    case.expect(
        refused.contains("tool_result_too_large"),
        "the 100 KB output wasn't refused as too large",
    );
    let stored = case.kept("session-read-exact-result.json").to_string();
    case.expect(
        stored.contains("line 00001") && stored.len() > 60_000,
        "the 60 KB output wasn't stored whole",
    );
    case
}

/// Case 12: one run of each ending a reader sees as the session's last run, on a session
/// whose step limit is two: completed, failed (the provider's 429), stopped (`run.cancel`
/// while a call runs) and stopped at the step limit. After each, the run's status and the
/// session's head.
async fn run_endings(rig: &Rig, routed: &Routed) -> Case {
    let mut case = Case::open(rig, "12-run-endings", "cc-pages-endings").await;
    let owner = case.owner();
    routed.answer([says("msg_endings_completed", "Done.")]);
    let (_, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "Just answer.", "send_id": "endings-completed",
                "model": model(), "plan": plan(), "stop_when": {"max_steps": 2}}),
        )
        .await;
    ending(&mut case, rig, "completed", &status, "completed").await;
    routed.answer([refusal(429, "rate_limit_error", &[("retry-after", "1")])]);
    let (_, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "Answer, if the provider lets you.", "send_id": "endings-failed"}),
        )
        .await;
    ending(&mut case, rig, "failed", &status, "error").await;
    let gate = hold_echo(rig);
    routed.answer([calls_echo(
        "msg_endings_held",
        Some("Calling echo; it takes a while."),
        "toolu_endings_held",
        json!({"text": "slow"}),
    )]);
    let echoes = rig.echo_keys().len();
    let run = rig
        .start_run(
            &owner,
            json!({"prompt": "Call echo, then wait for it.", "send_id": "endings-stopped"}),
        )
        .await;
    rig.wait_for_echoes(echoes + 1).await;
    rig.call(&owner, "run.cancel", json!({"run_id": run})).await;
    let status = case.ended(rig, &run).await;
    drop(gate);
    release_echo(rig);
    ending(&mut case, rig, "stopped", &status, "cancelled").await;
    routed.answer([
        calls_echo(
            "msg_endings_step_one",
            None,
            "toolu_endings_step_one",
            json!({"text": "one"}),
        ),
        calls_echo(
            "msg_endings_step_two",
            None,
            "toolu_endings_step_two",
            json!({"text": "two"}),
        ),
    ]);
    let (_, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "Call echo as often as you can.", "send_id": "endings-step-limit"}),
        )
        .await;
    ending(&mut case, rig, "step-limit", &status, "max_steps").await;
    case.pages(rig).await;
    case
}

/// Record the status of the run that ended `name` and the session's head after it; both
/// must name the run's state as `state`.
async fn ending(case: &mut Case, rig: &Rig, name: &str, status: &Value, state: &str) {
    case.keep(&format!("{name}-run-status.json"), status);
    case.expect(status["state"] == state, format!("{name}: {status}"));
    let head = case
        .call(
            rig,
            &format!("{name}-session-head.json"),
            "session.head",
            json!({}),
        )
        .await;
    case.expect(
        head["last_run_state"]["state"] == state,
        format!("{name}: the head's last run: {head}"),
    );
}

/// Case 13: `session.stop_all` while a call runs, the plan's tool provider answering the
/// stop with the work it stopped.
async fn stop_all(rig: &Rig, routed: &Routed) -> Case {
    let mut case = Case::open(rig, "13-stop-all", "cc-pages-stop-all").await;
    let owner = case.owner();
    rig.provider
        .stop_session
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    rig.provider.stop_replies.lock().unwrap().insert(
        "prefrontal-core".into(),
        json!({"items": [{"kind": "consult", "id": "consult-1",
            "label": "Asking the reviewer", "outcome": "stopped"}]}),
    );
    routed.answer([says("msg_stop_ready", "Ready.")]);
    let (_, status) = case
        .run(
            rig,
            &owner,
            json!({"prompt": "Get ready.", "send_id": "stop-ready", "model": model(),
                "plan": plan()}),
        )
        .await;
    case.expect(status["state"] == "completed", format!("ready: {status}"));
    let gate = hold_echo(rig);
    routed.answer([calls_echo(
        "msg_stop_call",
        Some("Calling echo; it takes a while."),
        "toolu_stop_call",
        json!({"text": "slow"}),
    )]);
    let echoes = rig.echo_keys().len();
    let run = rig
        .start_run(
            &owner,
            json!({"prompt": "Call echo, then stop everything.", "send_id": "stop-run"}),
        )
        .await;
    rig.wait_for_echoes(echoes + 1).await;
    let reply = case
        .call(
            rig,
            "session-stop-all.json",
            "session.stop_all",
            json!({"request_id": "stop-all-1", "run_id": run}),
        )
        .await;
    let status = case.ended(rig, &run).await;
    drop(gate);
    release_echo(rig);
    rig.provider.stop_session.lock().unwrap().clear();
    rig.provider.stop_replies.lock().unwrap().clear();
    case.keep("run-status.json", &status);
    case.expect(
        status["state"] == "cancelled",
        format!("stopped run: {status}"),
    );
    case.expect(
        reply["providers"][0]["outcome"] == "answered",
        format!("the stop's reply: {reply}"),
    );
    case.pages(rig).await;
    case
}

/// Every case, recorded in one run: the stand-in provider's cases on one module, then the
/// legacy-id upgrade on a module of its own, which it restarts. See the module's comment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_records_the_pages_apps_read() {
    let rig = Rig::start("real-claude-code-pages").await;
    let routed = rig.route_through_gateway().await;
    *routed.upstream.pace.lock().unwrap() = Some(PACE);
    let mut cases = vec![
        text_and_reasoning(&rig, &routed).await,
        tool_outcomes(&rig, &routed).await,
        photo_and_file(&rig, &routed).await,
        model_switch(&rig, &routed).await,
        describe_and_head(&rig, &routed).await,
        notices_and_marks(&rig, &routed).await,
        client_and_send_ids(&rig, &routed).await,
        long_call(&rig, &routed).await,
        long_payloads(&rig, &routed).await,
        run_endings(&rig, &routed).await,
        stop_all(&rig, &routed).await,
        notes(&rig, &routed).await,
    ];
    // Every Claude Code process of the first module stops before the second starts.
    rig.host.shutdown().await;
    let mut legacy = Rig::start("real-claude-code-pages-legacy").await;
    cases.push(legacy_upgrade(&mut legacy).await);
    legacy.host.shutdown().await;
    write_set(cases);
}

fn recording_readme(host_version: &str, commit: &str) -> String {
    README_TEMPLATE
        .replace("__HOST_VERSION__", host_version)
        .replace("__COMMIT__", commit)
}

/// Check the set's files, then write them with the README and `SHA256SUMS` to
/// `THALAMUS_RECORD_DIR` when it is set. A file holding anything private refuses the whole
/// set; what a case expected and didn't see fails the test after the set is written, so
/// one run shows every case.
fn write_set(cases: Vec<Case>) {
    let failed: Vec<String> = cases
        .iter()
        .flat_map(|case| case.failed.iter().cloned())
        .collect();
    for failure in &failed {
        eprintln!("expected and not seen: {failure}");
    }
    let mut files: Vec<(String, String)> = cases
        .into_iter()
        .flat_map(|case| {
            let folder = case.folder;
            case.files
                .into_iter()
                .map(move |(name, text)| (format!("{folder}/{name}"), text))
        })
        .collect();
    let record_dir = std::env::var_os("THALAMUS_RECORD_DIR");
    if record_dir.is_some() {
        let commit = std::process::Command::new("git")
            .args(["rev-parse", "HEAD"])
            .current_dir(repo())
            .output()
            .unwrap();
        assert!(commit.status.success(), "cannot name the recording commit");
        let commit = String::from_utf8(commit.stdout).unwrap();
        files.push((
            "README.md".to_owned(),
            recording_readme(real_claude_version(), commit.trim()),
        ));
    }
    files.sort();
    for (path, text) in &files {
        if let Some(found) = private(text) {
            panic!("{path} holds {found:?}; the set isn't written");
        }
    }
    let sums: String = files
        .iter()
        .map(|(path, text)| {
            format!(
                "{}  {path}\n",
                cortexkit_role_llm_runner::content_digest::sha256_hex(text.as_bytes())
            )
        })
        .collect();
    if let Some(dir) = record_dir {
        let dir = repo().join(dir);
        assert!(
            !dir.exists(),
            "{} already exists; a set is written only into a new folder",
            dir.display()
        );
        for (path, text) in &files {
            let file = dir.join(path);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, text).unwrap();
        }
        std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
        eprintln!("wrote {} files to {}", files.len() + 1, dir.display());
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

/// What in `text` a published sample must never hold, if anything: a home or temporary
/// folder of the machine that recorded it, as a path or as Claude Code names a project's
/// folder after its path (each `/` made `-`), or an email address.
pub(in crate::runner) fn private(text: &str) -> Option<String> {
    for folder in ["/Users/", "/home/", "/var/folders"] {
        let named = folder.replace('/', "-");
        for found in [folder, named.as_str()] {
            if text.contains(found) {
                return Some(found.to_owned());
            }
        }
    }
    email(text)
}

/// The first email address in `text`: address characters, `@`, then a domain of at least
/// two labels whose last is letters only.
pub(super) fn email(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let local = |b: u8| b.is_ascii_alphanumeric() || b"._%+-".contains(&b);
    let domain = |b: u8| b.is_ascii_alphanumeric() || b".-".contains(&b);
    for (at, _) in text.match_indices('@') {
        let start = bytes[..at]
            .iter()
            .rposition(|b| !local(*b))
            .map_or(0, |found| found + 1);
        let end = bytes[at + 1..]
            .iter()
            .position(|b| !domain(*b))
            .map_or(bytes.len(), |found| at + 1 + found);
        let host = text[at + 1..end].trim_end_matches(['.', '-']);
        let last = host.rsplit('.').next().unwrap_or_default();
        if start < at
            && host.contains('.')
            && last.len() >= 2
            && last.bytes().all(|b| b.is_ascii_alphabetic())
        {
            return Some(text[start..at + 1 + host.len()].to_owned());
        }
    }
    None
}

/// The recorder's privacy check finds what it must refuse, and passes what a set holds.
#[test]
fn the_sample_set_readme_names_the_recording_host_and_commit() {
    let commit = "0123456789abcdef0123456789abcdef01234567";
    let readme = recording_readme("2.1.331", commit);
    assert!(readme.lines().any(|line| {
        line == "Recorded with Claude Code `2.1.331` on Thalamus `0123456789abcdef0123456789abcdef01234567` using a loopback model."
    }), "{readme}");
}

#[test]
fn the_sample_set_check_refuses_addresses_and_machine_folders() {
    assert_eq!(
        email("{\"by\": \"someone.else@example.org\"}").as_deref(),
        Some("someone.else@example.org")
    );
    assert_eq!(private("cwd /home/runner/x").as_deref(), Some("/home/"));
    assert_eq!(private("/Users/me/x").as_deref(), Some("/Users/"));
    assert_eq!(
        private("/var/folders/ab/T/x").as_deref(),
        Some("/var/folders")
    );
    assert_eq!(
        private("projects/-motor-home-tmp-tests-0/images/1.png").as_deref(),
        Some("-home-")
    );
    assert_eq!(
        private("projects/-Users-me-x/1.png").as_deref(),
        Some("-Users-")
    );
    for fine in [
        "@anthropic-ai/claude-code",
        "a@b",
        "x@localhost",
        "/scratch/project-cc-pages-text",
        "projects/-scratch-project-cc-pages-media/images/1.png",
        "user@1.2",
    ] {
        assert_eq!(private(fine), None, "{fine}");
    }
}
