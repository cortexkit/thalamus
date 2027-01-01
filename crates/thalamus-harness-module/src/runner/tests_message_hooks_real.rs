//! The `pre_user` hooks of a plan on a real host. A module that the person allowed takes a word
//! out of a message; afterwards the word is in none of the files of the module and the host,
//! and nobody can read it. Each host's own test starts its host and hands the chat over; what
//! must hold is the same for all four.
use crate::pi_head::open::tests::{call_as, run_end, went_out, REFUSED_FOR_NOW};
use crate::runner::closed::files::{ClosedFiles, ClosedKeys};
use crate::runner::harness_move::{app, calls};
use crate::runner::test_providers::{attach_to_runner, Mc};
use crate::runner::tests_pre_tool_real::{record, Chat};
use crate::runner::Refusal;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;

const SECRET: &str = "no-Q7vWz2LrT9xKc4NmB8yHd3FgJ6pRs5aUeXo1ViGwDtMhZqCnYbKf";
const HIDDEN: &str = "[taken-out-by-key-guard]";
const GUARD: &str = "key-guard";
const READER: &str = "reader";
const README: &str = include_str!("../../test-vectors/thalamus-changed-by-v1.1/README.md");

/// The folder of the module's log ([`log_to_a_file`]). A failed test shows the log's end.
pub(crate) struct Log(tempfile::TempDir);

impl Log {
    pub(crate) fn folder(&self) -> PathBuf {
        self.0.path().to_owned()
    }
}

impl Drop for Log {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let log = std::fs::read_to_string(self.0.path().join("module.log"));
            let log = log.unwrap_or_default();
            let lines: Vec<_> = log
                .lines()
                .filter(|line| !line.contains(" DEBUG "))
                .collect();
            println!("{}", lines[lines.len().saturating_sub(80)..].join("\n"));
        }
    }
}

/// Write everything that the module logs from now on into a file, in detail, so that the search
/// covers it. Call it first: starting a runner sends the log to the output of the test instead.
pub(crate) fn log_to_a_file() -> Log {
    let folder = tempfile::tempdir().unwrap();
    let file = std::fs::File::create(folder.path().join("module.log")).unwrap();
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(Mutex::new(file))
        .try_init()
        .expect("nobody logs yet: run each test in a process of its own");
    Log(folder)
}

/// Whether `bytes` hold twenty-three characters of the secret in a row, or more.
fn holds_a_piece(bytes: &[u8]) -> bool {
    let text = String::from_utf8_lossy(bytes);
    let mut pieces = SECRET.as_bytes().as_chunks::<12>().0.iter();
    pieces.any(|piece| text.contains(std::str::from_utf8(piece).unwrap()))
}

/// Every file under `folders`.
fn files(folders: &[PathBuf]) -> Vec<PathBuf> {
    let (mut left, mut files) = (folders.to_vec(), Vec::new());
    while let Some(folder) = left.pop() {
        for entry in std::fs::read_dir(&folder).into_iter().flatten().flatten() {
            let kind = entry.file_type().unwrap();
            if kind.is_dir() {
                left.push(entry.path());
            } else if kind.is_file() {
                files.push(entry.path());
            }
        }
    }
    files
}

/// Fail if a file under `folders` holds the secret, or could hide it by being compressed.
/// `own` tells the host's own chat files: one of them has the new words, so the search looked
/// where the host writes.
fn no_file_holds_the_secret(folders: &[PathBuf], own: &dyn Fn(&Path) -> bool) {
    let (mut read, mut bytes, mut kept) = (0, 0, Vec::new());
    for file in files(folders) {
        // A file that the host removes meanwhile is gone, and the words with it.
        let Ok(content) = std::fs::read(&file) else {
            continue;
        };
        read += 1;
        bytes += content.len();
        assert!(!holds_a_piece(&content), "{} holds it", file.display());
        let compressed = [&[0x1f, 0x8b][..], &[0x28, 0xb5, 0x2f, 0xfd], b"PK\x03\x04"];
        assert!(
            !compressed.iter().any(|magic| content.starts_with(magic)),
            "{} is compressed, so the search can't look into it",
            file.display()
        );
        if own(&file) && String::from_utf8_lossy(&content).contains(HIDDEN) {
            kept.push(file);
        }
    }
    println!(
        "searched {read} files with {bytes} bytes; the host's own with the new words: {kept:?}"
    );
    assert!(!kept.is_empty(), "no file of the host has the new words");
}

fn store_folder(store: &cortexkit_store::SqliteStore) -> PathBuf {
    let main = "SELECT file FROM pragma_database_list WHERE name='main'";
    let file: String = store
        .with_read(|conn| conn.query_row(main, [], |row| row.get(0)))
        .unwrap();
    Path::new(&file).parent().unwrap().to_owned()
}

/// The ids of a person's messages in `page` that have the new words, in order. Each must say
/// who changed it. The display form has a message's members in its `row`.
fn changed(page: &Value) -> Vec<String> {
    let mut found = Vec::new();
    for message in page["messages"].as_array().unwrap() {
        let facts = message.get("row").unwrap_or(message);
        let role = facts["role"].as_str();
        let role = role.or(facts["message"]["role"].as_str());
        if role == Some("user") && message.to_string().contains(HIDDEN) {
            assert_eq!(facts["changed_by"], json!([GUARD]), "{message}");
            found.push(message["mid"].as_str().unwrap().to_owned());
        } else {
            assert!(facts.get("changed_by").is_none(), "{message}");
        }
    }
    found
}

/// The ids of the messages of which `frames` say that a module changed them, in order. They
/// say it when a message starts and when it is complete.
fn changed_live(frames: &[Value]) -> Vec<String> {
    let of = |kind: &str| -> Vec<String> {
        let events = frames.iter().map(|frame| &frame["event"]);
        let events = events.filter(|event| event["type"] == kind && !event["changed_by"].is_null());
        events
            .map(|event| {
                assert_eq!(event["changed_by"], json!([GUARD]), "{event}");
                event["mid"].as_str().unwrap().to_owned()
            })
            .collect()
    };
    let done = of("message_finished");
    assert_eq!(of("message_started"), done);
    done
}

fn subscription(hook: &str, ops: &[&str], tool: Option<&str>) -> Value {
    let mut subscription = json!({"hook": hook, "ops": ops, "on_unavailable": "refuse",
        "budget_ms": 5000});
    if let Some(tool) = tool {
        subscription["tools"] = json!([tool]);
    }
    subscription
}

struct Talk<'a> {
    chat: Chat<'a>,
    mc: Arc<Mc>,
}

impl<'a> Talk<'a> {
    /// The stand-in provider holds only a call that has a scripted answer.
    fn with_a_tool_that_can_wait(chat: Chat<'a>, mc: Arc<Mc>) -> Self {
        let (module, name, _) = chat.tool;
        let answer = json!({"content": [{"type": "text", "text": "The tool answered."}]});
        let mut replies = chat.provider.tool_replies.lock().unwrap();
        replies.insert((module.to_owned(), name.to_owned()), answer);
        drop(replies);
        Self { chat, mc }
    }

    async fn ask(&self, method: &str, params: Value) -> Value {
        call_as(self.chat.runner, self.chat.owner, method, params)
            .await
            .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
    }

    fn send(&self, id: &str, prompt: &str) -> Value {
        json!({"prompt": prompt, "send_id": id, "model": self.chat.model})
    }

    /// The text blocks that each `hook` call to `provider` got.
    fn seen(&self, provider: &str, hook: &str) -> Vec<String> {
        let calls = self.mc.calls_to("transform.hook").into_iter();
        calls
            .filter(|call| call["provider"] == provider && call["params"]["hook"] == hook)
            .map(|call| call["params"]["blocks"].to_string())
            .collect()
    }

    fn tool_calls(&self) -> usize {
        let requests = self.chat.provider.requests.lock().unwrap();
        let (module, name, _) = self.chat.tool;
        let calls = requests
            .iter()
            .filter(|(to, body)| to == module && body["name"] == name);
        calls.count()
    }

    /// Start a run whose tool call waits until the returned permits are given.
    async fn waiting_call(&self, send: &Value) -> (Value, Arc<Semaphore>) {
        let gate = Arc::new(Semaphore::new(0));
        *self.chat.provider.tool_gate.lock().unwrap() = Some(gate.clone());
        let before = self.tool_calls();
        let sent = went_out(self.chat.runner, self.chat.owner, send).await;
        until("the model never called the tool", || {
            self.tool_calls() > before
        })
        .await;
        (sent, gate)
    }

    /// Wait for the end of a run that a waiting message follows at once. How such a run ends is
    /// not this test's matter: Claude Code can begin the next turn before the runner has read
    /// the last reply of this one, and the run then reads `interrupted`.
    async fn is_over(&self, sent: &Value) {
        run_end(self.chat.runner, self.chat.owner, &sent["run_id"]).await;
    }

    async fn ends(&self, sent: &Value) {
        let status = run_end(self.chat.runner, self.chat.owner, &sent["run_id"]).await;
        assert_eq!(status["state"], "completed", "{sent}: {status}");
    }

    fn model_got(&self, text: &str) -> bool {
        let requests = (self.chat.requests)();
        requests.iter().any(|body| body.to_string().contains(text))
    }

    async fn frames(&self) -> Vec<Value> {
        let from = json!({"from": "start"});
        let live = self.chat.runner.subscribe(self.chat.owner, &from).await;
        let mut live =
            live.unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
        let mut frames = Vec::new();
        loop {
            let next = self.chat.runner.poll(&mut live).unwrap();
            if next.is_empty() {
                return frames;
            }
            for frame in &next {
                assert_ne!(frame.get("event"), Some(&Value::Null), "{frame}");
            }
            frames.extend(next);
        }
    }

    /// One call of a move, on the route that serves it.
    async fn move_call(&self, method: &'static str, params: Value) -> Result<Value, Refusal> {
        let (runner, owner) = (self.chat.runner, self.chat.owner);
        let caller = owner.principal.as_ref();
        let body = json!({"method": method, "params": params}).to_string();
        if let Some(operation) = calls::operation(body.as_bytes()) {
            let served = calls::serve(runner, operation, caller, Some(owner), body.as_bytes());
            return Box::pin(served).await;
        }
        let route = app::admit(method, caller, owner.stamp.is_some(), Some(owner))?;
        Box::pin(app::serve_route(runner, route, body.as_bytes())).await
    }

    /// The lines of a move package of the whole chat, as another runner would get it, after the
    /// parameters it was asked for with.
    async fn package(&self) -> (Value, Vec<Value>) {
        let folder = tempfile::tempdir().unwrap();
        let runner = self.chat.runner;
        runner.set_harness_move_root(folder.path().to_owned());
        // Only a runner that can seal old messages serves these calls.
        let sealed = folder.path().join("closed-history");
        runner.set_closed_files(ClosedFiles::new(&sealed, Arc::new(Key)));
        // Some harnesses leave only for a destination that reads sealed parts.
        let to = json!({"harness": "another-harness", "model": self.chat.model});
        let request = json!({"move_id": "move-1", "request_key": "move-1/freeze",
            "sealed": {"to": to}});
        let mut answer = Ok(Value::Null);
        for _ in 0..200 {
            answer = self.move_call("harness_move.freeze", request.clone()).await;
            if answer.as_ref().is_ok_and(|frozen| frozen["idle"] == true) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let frozen = answer.unwrap_or_else(|refusal| panic!("freeze refused: {refusal:?}"));
        let export = json!({"move_id": "move-1", "request_key": "move-1/export",
            "reader": "another-runner", "through_mid": frozen["through"]["mid"], "sealed": true});
        let exported = self.move_call("harness_move.export", export.clone()).await;
        exported.unwrap_or_else(|refusal| panic!("export refused: {refusal:?}, {frozen}"));
        let file = files(&[folder.path().to_owned()]).into_iter();
        let file = file.filter(|file| file.file_name().is_some_and(|name| name == "package.jsonl"));
        let texts = file.map(|file| std::fs::read_to_string(file).unwrap());
        let text = texts.collect::<Vec<_>>().join("\n");
        let lines = text.lines().map(|line| serde_json::from_str(line).unwrap());
        (export, lines.collect())
    }
}

/// The key of the sealed files, which this chat has none of.
struct Key;

#[async_trait::async_trait]
impl ClosedKeys for Key {
    async fn load(
        &self,
        ring: &thalamus_harness_archive::DeploymentKey,
        _every: bool,
    ) -> Result<(), String> {
        thalamus_harness_archive::add_key(ring, 1, &[7; 32], true);
        Ok(())
    }
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..600 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{what}");
}

/// A message is changed as it starts a run, as it steers one and as it waits for one to end.
/// The model, the host's own file and every reader have only the new words, and each reader
/// learns who changed them. `folders` are those of the host and the module.
pub(crate) async fn a_word_that_a_module_took_out_is_nowhere(
    mut chat: Chat<'_>,
    folders: &[PathBuf],
    own: &dyn Fn(&Path) -> bool,
) {
    // Only an agent's own chat can move, which the package at the end needs.
    let mut owner = chat.owner.clone();
    let stamp = owner.stamp.as_mut().expect("the owner's scope");
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.owner_authorized = true;
    stamp.attributes.agent_id = Some("synthetic-agent".into());
    chat.owner = &owner;
    let mc = Arc::new(Mc::default());
    attach_to_runner(chat.runner, chat.store, &mc);
    let mut plan = chat.plan.take();
    let guard = subscription("pre_user", &["replace"], None);
    let reader = subscription("pre_user", &[], None);
    *mc.declaration.lock().unwrap() = Some(json!({"subscriptions": [guard]}));
    // The reader stands first in the plan and is asked last: it may not change anything, so
    // it gets what the granted module left.
    plan["step_transform_items"] = json!([
        {"provider": READER, "params": {}, "subscriptions": [reader]},
        {"provider": GUARD, "params": {}, "subscriptions": [guard]},
    ]);
    plan["user_grants"] = json!([{"module": GUARD, "hook": "pre_user"}]);
    *mc.message_hook.lock().unwrap() = Some(Arc::new(|module: &str, request: &Value| {
        if module != GUARD {
            return Some(json!({"answer": "pass"}));
        }
        let text = request["blocks"][0].as_str()?.replace(SECRET, HIDDEN);
        Some(json!({"answer": "ops", "ops": [{"op": "replace", "block": 0, "value": text}]}))
    }));
    let trigger = chat.prompt;
    let talk = Talk::with_a_tool_that_can_wait(chat, mc);

    let words = format!("{trigger} The key is {SECRET}.");
    let mut first = talk.send("first", &words);
    first["plan"] = plan;
    let sent = went_out(talk.chat.runner, talk.chat.owner, &first).await;
    talk.ends(&sent).await;
    let hidden = format!("The key is {HIDDEN}.");
    assert!(talk.model_got(&hidden), "the model never got the new words");
    if let Some(folder) = std::env::var_os("THALAMUS_RECORD_CHANGED_BY") {
        return record_samples(&talk, Path::new(&folder)).await;
    }
    let asked = talk.seen(GUARD, "pre_user").len();
    // The same send again finds its answer without asking a hook. Other words under its id are
    // refused, and the refusal repeats no words.
    let again = talk.ask("session.send", first.clone()).await;
    assert_eq!(again["run_id"], sent["run_id"], "{again}");
    assert_eq!(talk.seen(GUARD, "pre_user").len(), asked);
    first["prompt"] = json!(format!("{trigger} Another key: {SECRET}."));
    let refused = call_as(talk.chat.runner, talk.chat.owner, "session.send", first).await;
    let refused = refused.expect_err("other words under a used send_id");
    assert!(
        !holds_a_piece(format!("{refused:?}").as_bytes()),
        "{refused:?}"
    );

    let (busy, gate) = talk.waiting_call(&talk.send("second", &words)).await;
    let mut steer = talk.send("steer", &format!("STEERED {SECRET}"));
    steer["delivery"] = json!("steer");
    talk.ask("session.send", steer).await;
    let queued = talk.send("queued", &format!("QUEUED {SECRET}"));
    talk.ask("session.send", queued.clone()).await;
    for id in ["second", "steer", "queued"] {
        let status = talk
            .ask("session.send_status", json!({"send_id": id}))
            .await;
        assert!(!holds_a_piece(status.to_string().as_bytes()), "{status}");
    }
    // What waits is searched while it waits: later its rows may be gone.
    let mut everywhere = folders.to_vec();
    everywhere.push(store_folder(talk.chat.store));
    no_file_holds_the_secret(&everywhere, own);
    let held = thalamus_harness_runner::test_seams::holds_a_piece(talk.chat.store, SECRET);
    assert_eq!(held, None, "while messages wait");
    // The host needs a moment to take the steer in; then it reaches the model with the result.
    tokio::time::sleep(Duration::from_secs(1)).await;
    gate.add_permits(100);
    talk.is_over(&busy).await;
    let sent = went_out(talk.chat.runner, talk.chat.owner, &queued).await;
    talk.ends(&sent).await;
    for text in ["STEERED", "QUEUED"] {
        until("the model never got a waiting message", || {
            talk.model_got(&format!("{text} {HIDDEN}"))
        })
        .await;
    }
    let requests = json!((talk.chat.requests)()).to_string();
    assert!(!holds_a_piece(requests.as_bytes()), "the model got it");
    // A send looks at its chat up to three times when the chat changes meanwhile, and its caller
    // tries again when that was not enough. Nothing is left behind, so each time asks the hooks
    // anew. They get the three different texts of the four messages and nothing else.
    let most = 3 * (4 + REFUSED_FOR_NOW.load(std::sync::atomic::Ordering::SeqCst));
    for (module, word) in [(GUARD, SECRET), (READER, HIDDEN)] {
        let asked = talk.seen(module, "pre_user");
        assert!((4..=most).contains(&asked.len()), "{module}: {asked:?}");
        let texts: std::collections::BTreeSet<_> = asked.iter().collect();
        assert_eq!(texts.len(), 3, "{module}: {asked:?}");
        assert!(texts.iter().all(|text| text.contains(word)), "{asked:?}");
    }

    tokio::time::sleep(Duration::from_secs(1)).await;
    let page = json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true});
    let read = talk.ask("session.read", page).await;
    let messages = changed(&read);
    // A host can put what waited into one message.
    assert!(messages.len() >= 3, "{read}");
    let raw = talk.ask("session.history", json!({})).await;
    let display = json!({"form": "display"});
    let display = talk.ask("session.history", display).await;
    let frames = talk.frames().await;
    assert_eq!(changed_live(&frames), messages, "{frames:?}");
    for page in [read, raw, display] {
        assert_eq!(changed(&page), messages, "{page}");
        assert!(!holds_a_piece(page.to_string().as_bytes()), "{page}");
    }
    assert!(!holds_a_piece(json!(frames).to_string().as_bytes()));
    let (_, package) = talk.package().await;
    assert!(!holds_a_piece(json!(package).to_string().as_bytes()));
    let facts: Vec<_> = package
        .iter()
        .filter(|entry| entry["role"] == "user" && entry.to_string().contains(HIDDEN))
        .map(|entry| entry["facts"]["changed_by"].clone())
        .collect();
    assert_eq!(facts.len(), messages.len(), "{package:?}");
    assert!(facts.iter().all(|by| *by == json!([GUARD])), "{package:?}");

    no_file_holds_the_secret(&everywhere, own);
    let held = thalamus_harness_runner::test_seams::holds_a_piece(talk.chat.store, SECRET);
    assert_eq!(held, None, "after the runs");
    let describe = talk.ask("role.describe", json!({})).await;
    let declared = |list: &str, name: &str| {
        let list = describe[list].as_array().unwrap();
        assert!(list.contains(&json!(name)), "{name}: {describe}");
    };
    declared("step_hooks", "pre_user");
    for group in ["pre_user_replace", "hook_plan_id", "hooks_at_acceptance"] {
        declared("capabilities", group);
    }
}

/// Write what each reader gets of a chat whose first message a module changed.
async fn record_samples(talk: &Talk<'_>, folder: &Path) {
    tokio::time::sleep(Duration::from_secs(1)).await;
    let harness = talk.chat.owner.identity.harness.clone();
    let mut samples = Vec::new();
    for (stem, method, params) in [
        (
            "session-read",
            "session.read",
            json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
        ),
        ("session-history", "session.history", json!({})),
        (
            "session-history-display",
            "session.history",
            json!({"form": "display"}),
        ),
    ] {
        let reply = talk.ask(method, params.clone()).await;
        assert_eq!(changed(&reply).len(), 1, "{stem}: {reply}");
        let request = json!({"method": method, "params": params});
        samples.push((stem.to_owned(), request, reply));
    }
    let frames = talk.frames().await;
    assert_eq!(changed_live(&frames).len(), 1, "{frames:?}");
    let request = json!({"method": "session.subscribe", "params": {"from": "start"}});
    samples.push(("session-subscribe".to_owned(), request, json!(frames)));
    let (params, package) = talk.package().await;
    let request = json!({"method": "harness_move.export", "params": params});
    samples.push(("move-package".to_owned(), request, json!(package)));
    // The recording machine's own folders stand in some replies. Longer paths go first, so that
    // none is replaced inside another.
    let checkout = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut folders = vec![
        (std::env::temp_dir(), "/recording/tmp"),
        (checkout, "/recording/checkout"),
    ];
    folders.extend(std::env::var_os("HOME").map(|home| (home.into(), "/recording/home")));
    let mut folders: Vec<_> = folders
        .into_iter()
        .filter_map(|(path, name)| Some((path.canonicalize().ok()?.to_str()?.to_owned(), name)))
        .collect();
    folders.sort_by_key(|(path, _)| std::cmp::Reverse(path.len()));
    for (_, _, reply) in &mut samples {
        let mut text = reply.to_string();
        for (path, name) in &folders {
            text = text.replace(path, name);
        }
        *reply = serde_json::from_str(&text).unwrap();
    }
    record(&folder.join(harness), README, &samples);
}

/// The plan's modules are taken away while a tool runs: from then on nobody asks them, neither
/// about a message, nor about the result of the call that was already out. Answers the stand-in
/// modules for [`nobody_is_asked`].
pub(crate) async fn a_hook_is_taken_away_during_a_run(mut chat: Chat<'_>) -> Arc<Mc> {
    let mc = Arc::new(Mc::default());
    attach_to_runner(chat.runner, chat.store, &mc);
    let plain = chat.plan.take();
    let mut plan = plain.clone();
    let hooks = json!([
        subscription("pre_user", &["replace"], None),
        subscription("post_tool", &["replace"], Some(chat.tool.1)),
    ]);
    *mc.declaration.lock().unwrap() = Some(json!({"subscriptions": hooks}));
    plan["step_transform_items"] =
        json!([{"provider": GUARD, "params": {}, "subscriptions": hooks}]);
    plan["user_grants"] = json!([{"module": GUARD, "hook": "pre_user"},
        {"module": GUARD, "hook": "post_tool", "tools": [chat.tool.1]}]);
    let pass = |request: &Value| {
        request["blocks"].as_array()?;
        Some(json!({"answer": "pass"}))
    };
    *mc.message_hook.lock().unwrap() =
        Some(Arc::new(move |_: &str, request: &Value| pass(request)));
    *mc.result_hook.lock().unwrap() = Some(Arc::new(pass));
    let talk = Talk::with_a_tool_that_can_wait(chat, mc);

    let mut before = talk.send("before", talk.chat.prompt);
    before["plan"] = plan;
    let sent = went_out(talk.chat.runner, talk.chat.owner, &before).await;
    talk.ends(&sent).await;
    let asked = || {
        let messages = talk.seen(GUARD, "pre_user").len();
        (messages, talk.seen(GUARD, "post_tool").len())
    };
    assert_eq!(asked(), (1, 1));

    let busy = talk.send("during", talk.chat.prompt);
    let (busy, gate) = talk.waiting_call(&busy).await;
    assert_eq!(asked(), (2, 1));
    // The new plan's system text waits for a new history, so the plan in effect still has the
    // module. Its hooks don't wait.
    let text = "The system text of the plan without the module.".to_owned();
    let texts = &talk.chat.provider.texts;
    texts.lock().unwrap().insert("prefrontal-core".into(), text);
    let refresh = json!({"plan": plain, "policy": "on_history_rebuild", "generation": 1});
    talk.ask("session.refresh", refresh).await;
    let mut steer = talk.send("steer", "STEERED after the module was taken away.");
    steer["delivery"] = json!("steer");
    talk.ask("session.send", steer).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    gate.add_permits(100);
    talk.ends(&busy).await;
    until("the model never got the steer", || {
        talk.model_got("STEERED after the module")
    })
    .await;
    assert_eq!(asked(), (2, 1), "a module was asked that was taken away");
    let session = talk
        .chat
        .runner
        .session(&talk.chat.owner.session_ref().unwrap());
    let session = session.unwrap().unwrap();
    assert!(session.change.pending.is_some(), "the new plan applied");
    talk.mc
}

/// After a restart of the module: `mc`'s modules, which the latest accepted plan doesn't have,
/// are asked about neither a message nor a result.
pub(crate) async fn nobody_is_asked(chat: Chat<'_>, mc: Arc<Mc>) {
    attach_to_runner(chat.runner, chat.store, &mc);
    let asked = mc.calls_to("transform.hook").len();
    let talk = Talk { chat, mc };
    let calls = talk.tool_calls();
    let after = talk.send("after", talk.chat.prompt);
    let sent = went_out(talk.chat.runner, talk.chat.owner, &after).await;
    talk.ends(&sent).await;
    assert!(talk.tool_calls() > calls, "the model never called the tool");
    assert_eq!(talk.mc.calls_to("transform.hook").len(), asked);
}
