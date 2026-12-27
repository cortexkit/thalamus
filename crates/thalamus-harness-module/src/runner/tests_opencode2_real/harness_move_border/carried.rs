//! A real OpenCode chat changes harness, then goes to a different data root with its sealed past.
use super::super::harness_move_agy::{antigravity_at, serve_antigravity, upstream, MODEL};
use super::*;
use crate::agent_data::parts::REF_KIND;
use crate::agent_data::receive::{test_root, FileHost, Receiver, TestInventory};
use crate::agent_streams::{
    producer::{self, FileHosts, Hosts as StreamHosts, Producer},
    round_trip::{for_agent_move, Listed},
    stand_in::StandInDoor,
    ContainerNaming, Pacing,
};
use crate::antigravity::host::AntigravityHost;
use crate::management::SharedLedger;
use crate::opencode2::{runner_hosts::LiveHosts, Opencode2Host};
use crate::runner::{host::Host, test_providers::Mc};
use cortexkit_role_agent_data::errors::{ErrorBody, RefusalCode};
use cortexkit_store::SqliteStore;
use serde_json::value::RawValue;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const NEXT: &str = "SEALED-CARRY-NEXT what comes next?";
const FIRST_ON_A: &str = "SEALED-CARRY-FIRST-A keep these words.";
const TOOL_RESULT: &str = "SEALED-CARRY-TOOL-RESULT";
const CUT: &str = "e288260d264744aba83a468d7c85f189";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 2 and Claude Code, the module image and python3; loopback models"]
async fn real_sealed_carry_opencode_to_claude_code() {
    let temp = tempfile::tempdir().unwrap();
    let capture = temp.path().join("claude");
    let (_model, port) = standin(&capture, &json!({}));
    trial(Destination::Claude(port), &capture).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 2 and Antigravity, the module image and python3; loopback models"]
async fn real_sealed_carry_opencode_to_antigravity() {
    let temp = tempfile::tempdir().unwrap();
    let capture = temp.path().join("antigravity");
    let (_model, address) = upstream(&capture);
    trial(Destination::Antigravity(address), &capture).await;
}

#[derive(Clone, Copy)]
enum Destination {
    Claude(u16),
    Antigravity(std::net::SocketAddr),
}

impl Destination {
    fn harness(self) -> &'static str {
        match self {
            Self::Claude(_) => claude_code::HARNESS,
            Self::Antigravity(_) => crate::antigravity::HARNESS,
        }
    }

    fn ref_kind(self) -> &'static str {
        match self {
            Self::Claude(_) => "claude-code-session",
            Self::Antigravity(_) => "antigravity-session",
        }
    }

    fn model(self) -> Value {
        match self {
            Self::Claude(_) => claude_model(),
            Self::Antigravity(_) => json!({"provider":"google","model":MODEL}),
        }
    }

    fn host(self, root: &Path, ledger: &SharedLedger) -> Native {
        match self {
            Self::Claude(_) => Native::Claude(claude_at(root, ledger)),
            Self::Antigravity(_) => Native::Antigravity(antigravity_at(
                root,
                ledger,
                std::env::var_os("THALAMUS_ANTIGRAVITY_BIN").expect("set THALAMUS_ANTIGRAVITY_BIN"),
            )),
        }
    }
}

enum Native {
    Claude(Arc<ClaudeCodeHost>),
    Antigravity(Arc<AntigravityHost>),
}

impl Native {
    fn runner_host(&self) -> Arc<dyn Host> {
        match self {
            Self::Claude(host) => host.clone(),
            Self::Antigravity(host) => host.clone(),
        }
    }

    async fn serve(
        &self,
        destination: Destination,
        runner: &Arc<Runner>,
        ledger: &SharedLedger,
    ) -> Box<dyn Send + Sync> {
        match (self, destination) {
            (Self::Claude(host), Destination::Claude(port)) => {
                Box::new(serve_claude(runner, ledger, host, port).await)
            }
            (Self::Antigravity(host), Destination::Antigravity(addr)) => {
                Box::new(serve_antigravity(runner, ledger, host, addr).await)
            }
            _ => unreachable!("host does not match destination"),
        }
    }

    async fn stop(&self) {
        match self {
            Self::Claude(host) => host.shutdown().await,
            Self::Antigravity(host) => host.shutdown().await,
        }
    }

    fn stream_hosts(&self) -> Arc<dyn StreamHosts> {
        match self {
            Self::Claude(_) => Arc::new(FileHosts(
                crate::runner::tests_claude_code_real::real_claude_version().into(),
            )),
            Self::Antigravity(host) => Arc::new(LiveHosts {
                opencode2: None,
                claude_code_version: None,
                journals: Some(host.clone()),
            }),
        }
    }

    fn receiver(&self, receiver: Receiver) -> Receiver {
        match self {
            Self::Claude(host) => {
                receiver.with_file_hosts(None, Some(FileHost::ClaudeCode(host.clone())))
            }
            Self::Antigravity(host) => receiver.with_chats(Some(host.clone())),
        }
    }
}

struct Computer {
    runner: Arc<Runner>,
    native: Native,
    watcher: Option<tokio::task::JoinHandle<()>>,
    _services: Box<dyn Send + Sync>,
}

impl Computer {
    async fn open(
        destination: Destination,
        root: &Path,
        (store, ledger): (&Arc<SqliteStore>, &SharedLedger),
        provider: &Arc<FakeProvider>,
        mc: &Arc<Mc>,
        opencode: Option<Arc<Opencode2Host>>,
    ) -> Self {
        let native = destination.host(root, ledger);
        let mut hosts = BTreeMap::from([(destination.harness().into(), native.runner_host())]);
        if let Some(host) = opencode {
            hosts.insert(crate::runner::host::OPENCODE2.into(), host);
        }
        let runner = Runner::with_hosts(
            store.clone(),
            crate::high_water::test_handle(store),
            ledger.clone(),
            hosts,
            Some(Arc::new(ProviderHandle(provider.clone()))),
        )
        .unwrap();
        crate::runner::test_providers::attach_with_moved_views(
            &runner,
            store,
            mc,
            Some(root.join("translated-moved-views")),
        );
        runner.set_harness_move_root(root.to_owned());
        runner.set_moves_sealed_parts(true);
        let services = native.serve(destination, &runner, ledger).await;
        Self {
            runner,
            native,
            watcher: None,
            _services: services,
        }
    }

    fn watch(&mut self) {
        assert!(self.watcher.is_none());
        self.watcher = Some(self.runner.spawn_watcher());
    }

    async fn stop(mut self) {
        if let Some(watcher) = self.watcher.take() {
            watcher.abort();
            let _ = watcher.await;
        }
        self.native.stop().await;
    }
}

impl Drop for Computer {
    fn drop(&mut self) {
        if let Some(watcher) = &self.watcher {
            watcher.abort();
        }
    }
}

#[derive(Default)]
struct TestKeys(AtomicBool);

#[async_trait::async_trait]
impl ClosedKeys for TestKeys {
    async fn load(
        &self,
        ring: &thalamus_harness_archive::DeploymentKey,
        every: bool,
    ) -> Result<(), String> {
        if self.0.load(Ordering::Relaxed) {
            Key.load(ring, every).await
        } else {
            Err("this test computer has no storage key".into())
        }
    }
}

struct Time(&'static str, Instant);

impl Drop for Time {
    fn drop(&mut self) {
        eprintln!("sealed carry {} took {:.2?}", self.0, self.1.elapsed());
    }
}

async fn trial(destination: Destination, capture: &Path) {
    let _time = Time(destination.harness(), Instant::now());
    let mc = Arc::new(Mc::default());
    mc.provides
        .lock()
        .unwrap()
        .push(cortexkit_role_compaction::COMPACTION_SEALED_HISTORY_PROVIDES.into());
    let mut a = Rig::start_with("sealed-carry-a", Some(mc.clone())).await;
    a.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":TOOL_RESULT}]}),
    );
    let source = for_agent_move(a.binding("ses_sealed_carry"));
    let mut plan = plan(&["aft", "prefrontal-core"]);
    plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    start_and_adopt(&a.runner, &source, &plan, model()).await;
    for prompt in [
        "TOOL_TURN for the full plan.",
        "OpenCode two",
        "OpenCode three",
        "OpenCode four",
    ] {
        turn(&a.runner, &source, prompt).await;
    }
    let earlier = entries(&a.runner, &source, 0).await;
    let cut = earlier.last().unwrap();
    let covered = cut["ordinal"].as_u64().unwrap();
    apply(&a.runner, &source, view(1, cut["mid"].as_str().unwrap())).await;
    for prompt in ["OpenCode five", "OpenCode six"] {
        turn(&a.runner, &source, prompt).await;
    }
    let original = entries(&a.runner, &source, 0).await;
    assert!(
        original.len() >= 12,
        "the real OpenCode history has only {} messages",
        original.len()
    );
    assert_eq!(
        tool_calls(&a.provider),
        1,
        "OpenCode must actually invoke the fake plan tool"
    );
    assert!(json!(original).to_string().contains(TOOL_RESULT));

    a._watcher.abort();
    let _ = (&mut a._watcher).await;
    a.running.release().await;
    let opencode = Arc::new(Opencode2Host::new(
        a.ledger.clone(),
        a.config.clone(),
        &a.root,
    ));
    opencode.set_generation(a.generation + 1);
    opencode.set_secrets(a.secrets.clone());
    let mut first = Computer::open(
        destination,
        &a.root,
        (&a.store, &a.ledger),
        &a.provider,
        &mc,
        Some(opencode.clone()),
    )
    .await;
    seal_under(&first.runner, &a.root);
    a.running = crate::opencode2::start(&first.runner, opencode.clone())
        .await
        .unwrap();
    opencode.start_server().await.unwrap();
    first.runner.background_recovery().await;
    first.watch();
    plan.as_object_mut().unwrap().remove("model");
    let moved = switch(
        &first.runner,
        &source,
        destination.harness(),
        &destination.model(),
        &plan,
        covered,
    )
    .await;
    let border = moved.list.sealed_through.ordinal;
    assert!(border > 0);
    let source = moved.binding;
    let reference = source.session_ref().unwrap();
    turn(&first.runner, &source, FIRST_ON_A).await;
    let head = entries(&first.runner, &source, border).await;
    let last = head.last().unwrap()["ordinal"].as_u64().unwrap();
    let expected = read_messages(&first.runner, &source, border, last).await;
    assert!(expected
        .iter()
        .any(|row| row.text.iter().any(|text| text.contains(FIRST_ON_A))));
    let parts = first.runner.test_closed_parts(&reference);
    assert_eq!(parts.len(), 1, "the cut must carry one part from OpenCode");
    assert_eq!(parts[0].through.ordinal, border);
    let mut refs = vec![json!({"ref_kind":destination.ref_kind(),"ref":reference})];
    refs.extend(
        parts
            .iter()
            .map(|part| json!({"ref_kind":REF_KIND,"ref":part.locator})),
    );
    eprintln!("sealed carry {}: OpenCode messages={}, source view covered={covered}, before or at border={border}, sealed={}, after border={}",
        destination.harness(), original.len(), parts[0].through.ordinal, last - border);

    // Measure the source computer's next request, then rewind its store and native files.
    // The receiving runner gets only the agent-data cut, never the local checkpoint.
    first.stop().await;
    a.running.shutdown().await;
    let checkpoint = Checkpoint::save(&a.root, &a.store, destination.harness());
    let mut control = Computer::open(
        destination,
        &a.root,
        (&a.store, &a.ledger),
        &a.provider,
        &mc,
        None,
    )
    .await;
    seal_under(&control.runner, &a.root);
    control.watch();
    let from = captures(capture).len();
    turn(&control.runner, &source, NEXT).await;
    control.stop().await;
    let expected_request = next_request(destination, capture, from);
    let a_root = a.root.clone();
    let provider = a.provider.clone();
    drop(opencode);
    drop(a);
    let restored = checkpoint.restore(&a_root, destination.harness());
    let mut here = Computer::open(
        destination,
        &a_root,
        (&restored.0, &restored.1),
        &provider,
        &mc,
        None,
    )
    .await;
    seal_under(&here.runner, &a_root);
    here.watch();
    assert_eq!(
        read_messages(&here.runner, &source, border, last).await,
        expected
    );
    assert!(
        entries(&here.runner, &source, last).await.is_empty(),
        "A's control turn is still in the chat about to move"
    );

    let other = tempfile::tempdir().unwrap();
    let root = other.path().canonicalize().unwrap();
    assert_ne!(root, a_root);
    let folder = root.join("project");
    std::fs::create_dir(&folder).unwrap();
    let mut target = source.clone();
    target.set_folder(&folder);
    assert_eq!(target.session_ref().unwrap(), reference);
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let mut there =
        Computer::open(destination, &root, (&store, &ledger), &provider, &mc, None).await;
    let keys = Arc::new(TestKeys::default());
    there
        .runner
        .set_closed_files(ClosedFiles::new(&root.join("closed-history"), keys.clone()));
    let door = Arc::new(StandInDoor::uploading());
    install_receiver(&here, &a_root, source.project_root().unwrap(), &door);
    install_receiver(&there, &root, &folder, &door);
    transfer(&here, &there, &root, &door, &keys, &reference, refs).await;

    let late = json!({"send_id":"late-on-a","prompt":"A must not run this again."});
    let refused = call(&here.runner, &source, "session.send", late.clone()).await;
    assert!(
        matches!(&refused, Err(e) if e.code == "session_held_elsewhere"),
        "session.send {late} -> {refused:?}"
    );

    there.watch();
    start_and_adopt(&there.runner, &target, &plan, destination.model()).await;
    let actual = read_messages(&there.runner, &target, border, last).await;
    assert_eq!(actual, expected, "session.read changed across the move");
    history(&there.runner, &target, last, border, true).await;
    history(&there.runner, &target, last, border, false).await;
    let from = captures(capture).len();
    turn(&there.runner, &target, NEXT).await;
    let actual_request = next_request(destination, capture, from);
    assert_prior_request(destination, &expected_request, &actual_request);
    assert_eq!(
        tool_calls(&provider),
        1,
        "reading or resuming replayed the old tool call"
    );

    here.stop().await;
    there.stop().await;
}

fn tool_calls(provider: &FakeProvider) -> usize {
    provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(module, body)| module == "aft" && body["name"] == "bash")
        .count()
}

async fn start_and_adopt(runner: &Runner, binding: &Binding, plan: &Value, model: Value) {
    let request = json!({"plan":plan,"send_id":"start-carried-chat","model":model});
    let started = call(runner, binding, "harness.host_start", request.clone()).await;
    assert!(
        matches!(&started, Ok(answer) if answer["started"] == true),
        "harness.host_start {request} -> {started:?}"
    );
    let request = json!({"plan":plan,"send_id":"adopt-carried-chat"});
    let adopted = call(runner, binding, "session.adopt", request.clone()).await;
    assert!(adopted.is_ok(), "session.adopt {request} -> {adopted:?}");
    runner
        .intake_ended_for_test(&binding.session_ref().unwrap())
        .await;
}

fn install_receiver(computer: &Computer, root: &Path, folder: &Path, door: &Arc<StandInDoor>) {
    let receiver = Receiver::new(
        root,
        door.clone(),
        Arc::new(TestInventory {
            roots: vec![test_root(folder, "bound")],
            resolves: "the-project",
        }),
        None,
    );
    computer
        .runner
        .set_move_receiver(computer.native.receiver(receiver));
}

async fn transfer(
    here: &Computer,
    there: &Computer,
    root: &Path,
    door: &Arc<StandInDoor>,
    keys: &TestKeys,
    reference: &str,
    refs: Vec<Value>,
) {
    let _producer = cover(here, door, reference);
    let described = agent_call(&here.runner, "describe", &json!({}))
        .await
        .unwrap();
    assert!(
        described["features"]
            .as_array()
            .unwrap()
            .contains(&json!("prepare_others")),
        "{described}"
    );
    assert!(
        described["ref_kinds"]
            .as_array()
            .unwrap()
            .contains(&json!(REF_KIND)),
        "{described}"
    );
    let params = json!({"refs":refs,"cutId":CUT});
    let mut prepare = params.clone();
    // `others` is the part of the cut another participant owns. This runner still owns both refs.
    prepare["others"] = json!([{"ref_kind":"broca-session","ref":"another-agent-in-the-cut"}]);
    let deadline = Instant::now() + Duration::from_secs(30);
    let prepared = loop {
        let answer = agent_call(&here.runner, "prepare", &prepare).await;
        match answer {
            Err(error) if error.code == RefusalCode::Busy && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            other => break other.unwrap(),
        }
    };
    let items = prepared["items"].as_array().unwrap();
    assert_eq!(items.len(), refs.len(), "{prepared}");
    for wanted in &refs {
        assert!(
            items
                .iter()
                .any(|item| item["ref_kind"] == wanted["ref_kind"] && item["ref"] == wanted["ref"]),
            "{prepared}"
        );
    }
    for item in items {
        door.seal_for_move(
            CUT,
            item["sessionRef"].as_str().unwrap(),
            item["endOffset"].as_u64().unwrap(),
        );
    }
    let export = agent_call(&here.runner, "export", &params).await.unwrap();
    assert_eq!(
        export["items"].as_array().unwrap().len(),
        items.len(),
        "{export}"
    );
    let diverged = agent_call(&there.runner, "diverged", &params)
        .await
        .unwrap();
    let states = diverged["refs"].as_array().unwrap();
    assert_eq!(states.len(), refs.len());
    assert!(
        states.iter().all(|state| state["state"] == "at_cut"),
        "{diverged}"
    );

    let before = tree(root);
    let refused = agent_call(&there.runner, "import", &params)
        .await
        .unwrap_err();
    assert_eq!(refused.code, RefusalCode::Unavailable, "{refused:?}");
    assert_eq!(
        refused.detail,
        Some(json!({"reason":"deployment_key_missing","key_id":1}))
    );
    assert!(refused.message.contains("storage key 1"), "{refused:?}");
    let after = tree(root);
    let changed: std::collections::BTreeSet<_> = before
        .keys()
        .chain(after.keys())
        .filter(|path| before.get(*path) != after.get(*path))
        // The check comes after the live chat was staged and taken away again. Empty folders may
        // stay, and what a program was asked about itself: its version, its table layout.
        .filter(|path| !matches!(after.get(*path), Some(Node::Directory)))
        .filter(|path| !path.starts_with("antigravity/step-layouts"))
        .filter(|path| !path.starts_with("claude-code/version-check"))
        .collect();
    assert!(
        changed.is_empty(),
        "the refused import left something of the chat on B: {changed:?}"
    );

    keys.0.store(true, Ordering::Relaxed);
    agent_call(&there.runner, "import", &params).await.unwrap();
    agent_call(&there.runner, "activate", &params)
        .await
        .unwrap();
    let mut released = params;
    released["holder"] = json!("computer-b");
    agent_call(&here.runner, "release", &released)
        .await
        .unwrap();
}

fn cover(computer: &Computer, door: &Arc<StandInDoor>, reference: &str) -> Producer {
    let runner = &computer.runner;
    let producer = producer::spawn(producer::Parts {
        store: runner.move_store_for_test(),
        door: door.clone(),
        heads: Listed::new(runner, &[reference]),
        hosts: computer.native.stream_hosts(),
        pacing: Pacing::default(),
        restored: false,
        naming: ContainerNaming::SessionRef,
        stops: Arc::new(|_| {}),
    })
    .unwrap();
    runner.set_move_cover(producer.cover.clone());
    producer
}

async fn agent_call(runner: &Runner, op: &str, params: &Value) -> Result<Value, ErrorBody> {
    let body = json!({"method":format!("agent_data.{op}"),"params":params});
    let request = crate::agent_data::decode(body.to_string().as_bytes()).unwrap();
    let answer = runner.agent_data(request).await;
    let wire = match &answer {
        Ok(value) => json!({"result":value}),
        Err(error) => {
            json!({"error":{"code":error.code.as_str(),"message":error.message,"detail":error.detail}})
        }
    };
    eprintln!("{body} -> {wire}");
    answer
}

#[derive(Debug, PartialEq, Eq)]
struct Message {
    number: u64,
    role: String,
    text: Vec<String>,
}

fn messages_of(rows: &[Value]) -> Vec<Message> {
    fn text_of(value: &Value, out: &mut Vec<String>) {
        match value {
            Value::Object(object) => {
                for (key, value) in object {
                    match (key.as_str(), value) {
                        ("text" | "content" | "output", Value::String(s)) => out.push(s.clone()),
                        (_, value) => text_of(value, out),
                    }
                }
            }
            Value::Array(values) => values.iter().for_each(|value| text_of(value, out)),
            _ => {}
        }
    }
    rows.iter()
        .map(|row| {
            let body = &row["message"];
            let role = row["role"]
                .as_str()
                .or_else(|| body["role"].as_str())
                .or_else(|| body["type"].as_str())
                .unwrap_or_else(|| panic!("a message has no role: {row}"));
            let mut text = Vec::new();
            text_of(body, &mut text);
            Message {
                number: row["ordinal"].as_u64().unwrap(),
                role: role.to_owned(),
                text,
            }
        })
        .collect()
}

async fn read_messages(
    runner: &Arc<Runner>,
    binding: &Binding,
    border: u64,
    last: u64,
) -> Vec<Message> {
    let (sealed_shape, mut rows) = read_through(runner, binding, border).await;
    assert_eq!(
        sealed_shape.as_deref(),
        Some("broca"),
        "session.read did not serve the sealed prefix"
    );
    // The closed pages and the live pages use different wire row shapes.
    rows.extend(read_span(runner, binding, border + 1, last).await.1);
    let messages = messages_of(&rows);
    assert_eq!(
        messages.iter().map(|m| m.number).collect::<Vec<_>>(),
        (1..=last).collect::<Vec<_>>(),
        "session.read skipped or repeated a number: {rows:?}"
    );
    messages
}

async fn history(runner: &Runner, binding: &Binding, newest: u64, border: u64, forward: bool) {
    let cursor = if forward { "newer" } else { "older" };
    let mut request = json!({"limit":3,"include_sealed":true});
    if forward {
        request["from_ordinal"] = json!(1);
    }
    let mut next = if forward { 1 } else { newest };
    let (mut saw_sealed, mut saw_live) = (false, false);
    loop {
        let reply = call(runner, binding, "session.history", request.clone()).await;
        let page = reply.unwrap_or_else(|e| panic!("session.history {request} -> {e:?}"));
        let rows = page["messages"].as_array().unwrap();
        assert!(!rows.is_empty(), "session.history {request} -> {page}");
        let numbers: Vec<_> = rows
            .iter()
            .map(|row| row["ordinal"].as_u64().unwrap())
            .collect();
        let (first, last) = (numbers[0], *numbers.last().unwrap());
        assert_eq!(
            numbers,
            (first..=last).collect::<Vec<_>>(),
            "session.history {request} -> {page}"
        );
        assert_eq!(
            if forward { first } else { last },
            next,
            "session.history {request} -> {page}"
        );
        saw_sealed |= first <= border;
        saw_live |= last > border;
        next = if forward { last + 1 } else { first - 1 };
        let Some(token) = page[cursor].as_str() else {
            break;
        };
        request = json!({"cursor":token,"limit":3,"include_sealed":true});
    }
    assert_eq!(next, if forward { newest + 1 } else { 0 });
    assert!(
        saw_sealed && saw_live,
        "no {cursor} history crossing at {border}"
    );
}

fn captures(capture: &Path) -> Vec<String> {
    std::fs::read_to_string(capture.join("requests.jsonl"))
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn next_request(destination: Destination, capture: &Path, from: usize) -> String {
    let mut found = Vec::new();
    let requests = captures(capture);
    for line in &requests[from..] {
        let body: Value = serde_json::from_str(line).unwrap();
        match destination {
            Destination::Claude(_)
                if body["kind"] == "main" && body["body"].as_str().unwrap().contains(NEXT) =>
            {
                found.push(body["body"].as_str().unwrap().to_owned());
            }
            Destination::Antigravity(_)
                if body["request"]["tools"].is_array() && line.contains(NEXT) =>
            {
                found.push(line.clone());
            }
            _ => {}
        }
    }
    assert_eq!(
        found.len(),
        1,
        "expected one planner request for the next turn: {:?}",
        &requests[from..]
    );
    found.pop().unwrap()
}

fn assert_prior_request(destination: Destination, before: &str, after: &str) {
    // The historical bytes are the prefix of `messages` (Claude) or `request.contents`
    // (Antigravity). The fresh user message and the request envelope aren't history:
    // Claude's `metadata.user_id.device_id` identifies the machine, and Antigravity's
    // `systemInstruction.parts[].text` names the active/saved working directories.
    fn earlier(destination: Destination, raw: &str) -> String {
        let mut object: BTreeMap<String, Box<RawValue>> = serde_json::from_str(raw).unwrap();
        let history = match destination {
            Destination::Claude(_) => object.remove("messages").unwrap(),
            Destination::Antigravity(_) => {
                let mut request: BTreeMap<String, Box<RawValue>> =
                    serde_json::from_str(object["request"].get()).unwrap();
                request.remove("contents").unwrap()
            }
        };
        let entries: Vec<&RawValue> = serde_json::from_str(history.get()).unwrap();
        let newest = entries.iter().find(|row| row.get().contains(NEXT)).unwrap();
        let prefix = history.get().split_once(newest.get()).unwrap().0;
        assert!(
            prefix.contains(FIRST_ON_A) && prefix.contains(SUMMARY),
            "no earlier context: {raw}"
        );
        prefix.to_owned()
    }
    assert!(
        earlier(destination, before) == earlier(destination, after),
        "historical request bytes changed. A request: {before}\nB request: {after}"
    );
}

/// A stopped runner's harness files, sealed-history archive and consistent SQLite snapshot.
struct Checkpoint(tempfile::TempDir);

impl Checkpoint {
    fn save(root: &Path, store: &SqliteStore, harness: &str) -> Self {
        // Opening the checkpoint needs a different directory because SQLite stores in the
        // same directory share the module's writer lock.
        let temp = tempfile::tempdir_in(root).unwrap();
        for name in [harness, "closed-history"] {
            copy_tree(&root.join(name), &temp.path().join(name));
        }
        let path = temp.path().join("store.db");
        store
            .with_conn(|conn| conn.execute("VACUUM INTO ?1", [path.to_str().unwrap()]))
            .unwrap();
        Self(temp)
    }

    fn restore(&self, root: &Path, harness: &str) -> (Arc<SqliteStore>, SharedLedger) {
        for name in [harness, "closed-history"] {
            let path = root.join(name);
            std::fs::remove_dir_all(&path).unwrap();
            copy_tree(&self.0.path().join(name), &path);
        }
        let opened = crate::tests::open(&self.0.path().join("store.db"));
        // Opening a copied store marks chats to be checked against their harness files.
        // The files here were rewound with the store, so they are not ahead of it.
        opened
            .0
            .with_conn(|conn| {
                conn.execute("DELETE FROM high_water_affected", [])
                    .map(drop)
            })
            .unwrap();
        opened
    }
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir(to).unwrap();
    for result in std::fs::read_dir(from).unwrap() {
        let entry = result.unwrap();
        let kind = entry.file_type().unwrap();
        let target = to.join(entry.file_name());
        if kind.is_dir() {
            copy_tree(&entry.path(), &target);
        } else if kind.is_symlink() {
            std::os::unix::fs::symlink(std::fs::read_link(entry.path()).unwrap(), target).unwrap();
        } else if kind.is_file() {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[derive(PartialEq, Eq)]
enum Node {
    Directory,
    File(Vec<u8>),
    Link(PathBuf),
}

fn tree(root: &Path) -> BTreeMap<PathBuf, Node> {
    fn visit(root: &Path, folder: &Path, out: &mut BTreeMap<PathBuf, Node>) {
        for result in std::fs::read_dir(folder).unwrap() {
            let entry = result.unwrap();
            let path = entry.path();
            let kind = entry.file_type().unwrap();
            // SQLite's shared-memory file contains transient read locks, not stored data.
            if entry.file_name() == "store.db-shm" {
                continue;
            }
            let node = if kind.is_dir() {
                visit(root, &path, out);
                Node::Directory
            } else if kind.is_symlink() {
                Node::Link(std::fs::read_link(&path).unwrap())
            } else {
                assert!(kind.is_file(), "unexpected file type at {path:?}");
                Node::File(std::fs::read(&path).unwrap())
            };
            out.insert(path.strip_prefix(root).unwrap().to_owned(), node);
        }
    }
    let mut nodes = BTreeMap::new();
    visit(root, root, &mut nodes);
    nodes
}
