//! Runs that a restart cuts, against the real agent: they go on by themselves with the very
//! request that was cut, and nobody ever sees how.
use super::process_tree::processes;
use super::steers::{
    called, fill, finished, hold_tools, items, reached, receipt, session_of, steer, wait_active,
    FIRST, PROMPT, SECOND,
};
use super::*;
use crate::runner::store::harness_content::HarnessContent;
use crate::runner::test_providers::Mc;
use crate::runner::{Binding, RestartOfferGate, RESTART_OFFER_GATES};
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use thalamus_harness::process_identity::proven_gone;
use tokio::runtime::{EnterGuard, Handle, Runtime};

const HOLDS_REPLY: &str = "ANTIGRAVITY_HOLD";
const HOLDS_FIRST_REQUEST: &str = "ANTIGRAVITY_SILENT_FIRST please answer.";
const HOLDS_AFTER_TOOL: &str = "ANTIGRAVITY_READER_SAMPLE ANTIGRAVITY_SILENT_AFTER_TOOL";

/// What cuts the run.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum How {
    /// The module stops in order: it seals its runs, then stops the agent.
    Stop,
    /// The module is gone from one moment to the next, and the agent with it.
    Crash,
    /// The agent is killed, and the module goes on.
    Agent,
    /// Each process of the agent is asked to end, by an interrupt or, on Windows, a console
    /// break, and the module goes on. The agent still answers its prompt before it goes.
    Asked,
}

/// Every way to cut a run.
const EVERY: [How; 4] = [How::Stop, How::Crash, How::Agent, How::Asked];

/// A running agent, to be ended from outside.
struct Agent(
    #[cfg(unix)] thalamus_harness::process_identity::OwnedProcess,
    #[cfg(windows)] crate::claude_code::process::Child,
);

impl Agent {
    /// Whether there was an agent left to end.
    fn kill(&self) -> bool {
        #[cfg(unix)]
        return self.0.signal(9).unwrap_or(false);
        // Closing the job's only handle ends its processes, as the module's own end does.
        #[cfg(windows)]
        {
            self.0.clone().discard();
            true
        }
    }
}

/// Ask each process of the chat's agent to end, and wait until none is left.
pub(super) async fn ask_to_end(module: &Module, binding: &Binding) {
    let agent = processes(module, binding);
    #[cfg(unix)]
    {
        let pids = agent.iter().map(|process| process.pid.to_string());
        let asked = Command::new("kill").arg("-INT").args(pids).status();
        assert!(asked.unwrap().success());
    }
    // Its input stays open, so this sends the group the console's break.
    #[cfg(windows)]
    {
        let session = session_of(module, binding);
        let live = session.live.lock().await.clone().expect("the agent runs");
        let child = live.process.lock().await.as_ref().unwrap().outside();
        child.stop(|| {}).await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(20), async {
        while !agent.iter().all(proven_gone) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the agent didn't end: {agent:?}"));
}

/// Wait until the agent's file has the result of a tool call. A run ends with a cut that comes
/// before that.
async fn result_stored(module: &Module, binding: &Binding) {
    let session = session_of(module, binding);
    let stored = async {
        loop {
            let rows = session.journal.newest(4).unwrap();
            let mut parts = rows.iter().filter_map(|(_, row)| row["parts"].as_array());
            if parts.any(|parts| {
                parts
                    .iter()
                    .any(|part| part["functionResponse"].is_object())
            }) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), stored)
        .await
        .expect("the agent never stored the result");
}

/// One life of the module, on a runtime of its own so that it can end without a word.
pub(super) struct Life {
    pub module: Module,
    entered: EnterGuard<'static>,
    runtime: Runtime,
}

impl Life {
    pub async fn start(rig: &Rig, mc: Option<&Arc<Mc>>) -> Self {
        // As at every start of the module.
        crate::wire::sweep_in_flight(&rig.ledger, &Default::default()).unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let handle: &'static Handle = Box::leak(Box::new(runtime.handle().clone()));
        let entered = handle.enter();
        let module = rig.start().await;
        if let Some(mc) = mc {
            crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, mc);
        }
        crate::high_water::runner_state::settle_lost_sessions(
            &rig.store,
            &crate::high_water::test_handle(&rig.store),
            &mut crate::high_water::Transition(&module.runner),
        )
        .unwrap();
        module.runner.background_recovery().await;
        Self {
            module,
            entered,
            runtime,
        }
    }

    pub async fn stop(self) {
        self.module.runner.shutdown().await.unwrap();
        self.module.stop().await;
        drop(self.entered);
        self.runtime.shutdown_background();
    }

    pub async fn crash(self, binding: &Binding) {
        let agent = self.agent(binding).await;
        self.module.watcher.abort();
        drop(self.entered);
        self.runtime.shutdown_background();
        drop(self.module);
        // The dead module's process would have taken its children along.
        let _ = agent.kill();
        #[cfg(unix)]
        tokio::task::spawn_blocking(move || agent.0.reap())
            .await
            .unwrap()
            .unwrap();
    }

    async fn agent(&self, binding: &Binding) -> Agent {
        let session = session_of(&self.module, binding);
        let live = session.live.lock().await.clone().expect("the agent runs");
        let process = live.process.lock().await;
        Agent(process.as_ref().unwrap().outside())
    }

    async fn kill_agent(&self, binding: &Binding) {
        assert!(self.agent(binding).await.kill());
    }

    /// Cut the running turn, and answer the life of the module after it.
    pub async fn cut(self, rig: &Rig, binding: &Binding, how: How, mc: Option<&Arc<Mc>>) -> Self {
        let _ = std::fs::remove_file(rig.out.join("held"));
        match how {
            How::Stop => self.stop().await,
            How::Crash => self.crash(binding).await,
            How::Agent => {
                self.kill_agent(binding).await;
                return self;
            }
            How::Asked => {
                ask_to_end(&self.module, binding).await;
                return self;
            }
        }
        Self::start(rig, mc).await
    }
}

/// What the model is sent: a request's `contents`, `tools` and system text, byte for byte.
type Sent = (String, String, String);

/// The planner requests that reached the upstream.
fn sent(rig: &Rig) -> Vec<Sent> {
    #[derive(serde::Deserialize)]
    struct Envelope {
        request: Request,
    }
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Request {
        contents: Box<RawValue>,
        tools: Option<Box<RawValue>>,
        system_instruction: Option<Box<RawValue>>,
    }
    let text = |raw: Option<Box<RawValue>>| raw.map(|raw| raw.get().to_owned());
    std::fs::read_to_string(rig.out.join("requests.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<Envelope>(line).ok())
        .filter_map(|line| {
            Some((
                line.request.contents.get().to_owned(),
                text(line.request.tools)?,
                text(line.request.system_instruction).unwrap_or_default(),
            ))
        })
        .collect()
}

fn release(rig: &Rig) {
    std::fs::write(rig.out.join("release"), "go").unwrap();
}

/// Every message of the chat as the runner serves it: the stored form and the display form.
async fn messages(module: &Module, binding: &Binding) -> Vec<Value> {
    let mut read = Vec::new();
    for form in [json!({}), json!({"form": "display"})] {
        let history = module.call(binding, "session.history", form).await;
        read.push(history["messages"].clone());
    }
    let page = module
        .call(
            binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    read.push(page["messages"].clone());
    read
}

/// No read shows what the restart left behind, and the messages are numbered without a gap.
async fn check_unseen(rig: &Rig, module: &Module, binding: &Binding) {
    let read = messages(module, binding).await;
    let session = session_of(module, binding);
    let rows = session.journal.transcript_after(None).unwrap().unwrap();
    let all = format!("{read:?} {rows:?}");
    for word in ["thalamus-resume", "[Notice]", "SYSTEM_MESSAGE"] {
        assert!(!all.contains(word), "{word} is read: {all}");
        assert!(
            !sent(rig).iter().any(|sent| sent.0.contains(word)),
            "{word} was sent"
        );
    }
    // The agent's notice has no text to read, so its step would only show by its kind.
    assert!(rows.iter().all(|row| row["kind"] != "other"), "{rows:?}");
    let stored = module
        .runner
        .stored_entries_before(&session.reference, None, 50)
        .unwrap();
    let ordinals: Vec<_> = stored.entries.iter().map(|entry| entry.ordinal).collect();
    let mut expected: Vec<_> = (1..=rows.len() as u64).collect();
    if ordinals.first() != expected.first() {
        expected.reverse();
    }
    assert_eq!(ordinals, expected, "a left out step took a number");
}

/// The chat after the run reads the same after one more restart, and goes on.
async fn check_goes_on(rig: &Rig, life: Life, binding: &Binding, mc: Option<&Arc<Mc>>) {
    let before = messages(&life.module, binding).await;
    let asked = sent(rig).len();
    life.stop().await;
    let life = Life::start(rig, mc).await;
    assert_eq!(messages(&life.module, binding).await, before);
    assert_eq!(sent(rig).len(), asked, "a finished chat was resumed");
    let mut planned = plan();
    if mc.is_some() {
        planned["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    }
    let next = life
        .module
        .start_run_planned(binding, "next", "And one more thing.", planned)
        .await;
    let status = settle(&life.module.runner, binding, &next, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = planners_from(rig, 0);
    let request = requests.last().unwrap();
    assert!(!request.to_string().contains("thalamus-resume"));
    // The agent's notice after an ordinary message stays, as in any chat after a restart.
    let seen = items(request);
    assert_eq!(
        seen[seen.len() - 2..],
        ["user: And one more thing.", "notice"],
        "{seen:?}"
    );
    assert_eq!(seen.iter().filter(|item| *item == "notice").count(), 1);
    life.stop().await;
}

/// Cut a run while its model request is held in the way `prompt` asks for: it goes on with
/// the same request, once, under the same id.
async fn goes_on(prompt: &str, how: How) {
    let rig = Rig::new();
    let binding = rig.binding();
    let life = Life::start(&rig, None).await;
    let run = life.module.start_run(&binding, "start", prompt).await;
    rig.held().await;
    // Part of the reply is on its way to readers and into the agent's journal.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let cut = sent(&rig);

    let life = life.cut(&rig, &binding, how, None).await;
    rig.held().await;
    let resumed = sent(&rig);
    assert_eq!(resumed.len(), cut.len() + 1, "{how:?}");
    assert_eq!(resumed.last(), cut.last(), "{how:?}: the request changed");
    release(&rig);
    let status = settle(&life.module.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "completed", "{how:?}: {status}");
    assert_eq!(sent(&rig).len(), resumed.len(), "{how:?}");
    check_unseen(&rig, &life.module, &binding).await;

    let mut subscription = life
        .module
        .runner
        .subscribe(&binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let mut frames = Vec::new();
    for _ in 0..10 {
        let runner = &life.module.runner;
        frames.extend(runner.poll_later(&mut subscription).await.unwrap());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop(subscription);
    for kind in ["run_started", "run_finished"] {
        let of: Vec<_> = frames
            .iter()
            .filter(|frame| frame["event"]["type"] == kind)
            .collect();
        assert_eq!(of.len(), 1, "{how:?} {kind}: {frames:#?}");
        assert_eq!(of[0]["event"]["run_id"], run, "{how:?}");
    }
    // The half reply is gone: each finished reply is there once.
    let session = session_of(&life.module, &binding);
    let replies = session.journal.page(-1).unwrap();
    drop(session);
    let replies: Vec<_> = replies
        .iter()
        .filter(|(_, row)| row["kind"] == "model")
        .map(|(_, row)| (row["status"].as_u64(), row["parts"][0]["text"].as_str()))
        .collect();
    let expected = if prompt == HOLDS_AFTER_TOOL { 2 } else { 1 };
    assert_eq!(replies.len(), expected, "{how:?}: {replies:?}");
    assert!(
        replies.iter().all(|(status, _)| *status == Some(3)),
        "{replies:?}"
    );
    check_goes_on(&rig, life, &binding, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_goes_on_after_a_cut_in_a_reply() {
    for how in EVERY {
        goes_on(HOLDS_REPLY, how).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_goes_on_after_a_cut_before_the_first_answer() {
    for how in EVERY {
        goes_on(HOLDS_FIRST_REQUEST, how).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_goes_on_after_a_cut_between_two_steps() {
    for how in EVERY {
        goes_on(HOLDS_AFTER_TOOL, how).await;
    }
}

/// A live reader sees the pause, loses the half reply, and then gets the new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_live_reader_loses_the_half_reply() {
    let rig = Rig::new();
    let binding = rig.binding();
    let life = Life::start(&rig, None).await;
    let run = life.module.start_run(&binding, "start", HOLDS_REPLY).await;
    rig.held().await;
    let runner = &life.module.runner;
    let mut subscription = runner
        .subscribe(&binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let mut frames = Vec::new();
    let until = async |frames: &mut Vec<Value>,
                       subscription: &mut crate::runner::Subscription,
                       kind: &str,
                       from: usize| {
        tokio::time::timeout(Duration::from_secs(45), async {
            while !frames[from..]
                .iter()
                .any(|frame| frame["event"]["type"] == kind)
            {
                frames.extend(runner.poll_later(subscription).await.unwrap());
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no {kind}: {frames:#?}"));
    };
    until(&mut frames, &mut subscription, "text_delta", 0).await;
    std::fs::remove_file(rig.out.join("held")).unwrap();
    let at = frames.len();
    life.kill_agent(&binding).await;
    until(&mut frames, &mut subscription, "display_reset", at).await;
    until(&mut frames, &mut subscription, "run_status", at).await;
    rig.held().await;
    release(&rig);
    until(&mut frames, &mut subscription, "run_finished", at).await;
    let status = settle(runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let waits: Vec<_> = frames
        .iter()
        .filter(|frame| frame["event"]["type"] == "run_status")
        .map(|frame| frame["event"]["awaits"]["reason"].clone())
        .collect();
    assert_eq!(waits, [json!("restart"), Value::Null], "{frames:#?}");
    assert!(!format!("{frames:?}").contains("thalamus-resume"));
    drop(subscription);
    life.stop().await;
}

/// Nobody knows whether the tool ran, so the run ends and says which call it was. The tool
/// isn't called again, and the chat goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_cut_during_a_tool_call_ends_the_run() {
    for how in EVERY {
        let rig = Rig::new();
        let tools = hold_tools(&rig);
        let binding = rig.binding();
        let life = Life::start(&rig, None).await;
        let run = life.module.start_run(&binding, "start", PROMPT).await;
        called(&rig, 1).await;
        wait_active(&life.module, &binding, &run).await;
        let life = life.cut(&rig, &binding, how, None).await;
        let status = settle(&life.module.runner, &binding, &run, 60).await;
        assert_eq!(status["state"], "interrupted", "{how:?}: {status}");
        assert_ne!(status["reason"], "restart_loop", "{how:?}: {status}");
        assert_eq!(
            status["indeterminate_tool_calls"].as_array().map(Vec::len),
            Some(1),
            "{how:?}: {status}"
        );
        tools.add_permits(1);
        assert_eq!(sent(&rig).len(), 1, "{how:?}: the model was asked again");
        let next = life
            .module
            .start_run(&binding, "next", "Never mind the tool.")
            .await;
        let status = settle(&life.module.runner, &binding, &next, 60).await;
        assert_eq!(status["state"], "completed", "{how:?}: {status}");
        let calls = {
            let requests = rig.provider.requests.lock().unwrap();
            requests
                .iter()
                .filter(|(_, request)| request["name"] == "echo")
                .count()
        };
        assert_eq!(calls, 1, "{how:?}: the tool ran twice");
        life.stop().await;
    }
}

/// A run of at most two model steps is cut after its first. The second step is its last after
/// the restart too: its call never reaches the tool, and the run ends `max_steps`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_resumed_run_keeps_its_step_limit() {
    for how in [How::Crash, How::Agent] {
        let rig = Rig::new();
        let binding = rig.binding();
        let life = Life::start(&rig, None).await;
        let run = life
            .module
            .start_run_with(
                &binding,
                json!({"send_id": "start", "plan": plan(), "stop_when": {"max_steps": 2},
                    "prompt": "ANTIGRAVITY_ROUNDS ANTIGRAVITY_SILENT_AFTER_TOOL",
                    "model": {"provider": "google", "model": AGENT_MODEL}}),
            )
            .await;
        rig.held().await;
        let life = life.cut(&rig, &binding, how, None).await;
        rig.held().await;
        release(&rig);
        let status = settle(&life.module.runner, &binding, &run, 60).await;
        assert_eq!(status["state"], "max_steps", "{how:?}: {status}");
        let calls = {
            let requests = rig.provider.requests.lock().unwrap();
            requests
                .iter()
                .filter(|(_, request)| request["name"] == "echo")
                .count()
        };
        assert_eq!(calls, 1, "{how:?}: a call past the limit reached its tool");
        life.stop().await;
    }
}

/// A restart waits for the step that runs and holds the one after it. The tool runs once, the
/// model is asked once for each step, and the next module sends the request that was held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_restart_waits_for_the_running_step() {
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    let binding = rig.binding();
    let life = Life::start(&rig, None).await;
    let run = life.module.start_run(&binding, "start", PROMPT).await;
    called(&rig, 1).await;
    let runner = life.module.runner.clone();
    runner.begin_restart_pause();
    let limit = |ms| tokio::time::Instant::now() + Duration::from_millis(ms);
    let open = runner.finish_open_steps(limit(500), |_| ()).await;
    assert_eq!(open.len(), 1, "{open:?}");
    assert!(open[0].tool, "{open:?}");

    tools.add_permits(1);
    let open = runner.finish_open_steps(limit(30_000), |_| ()).await;
    assert_eq!(open, []);
    assert_eq!(
        planners_from(&rig, 0).len(),
        1,
        "the next step went out before the restart"
    );
    drop(runner);

    let life = life.cut(&rig, &binding, How::Stop, None).await;
    let status = settle(&life.module.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let planners = planners_from(&rig, 0);
    assert_eq!(planners.len(), 2, "a step was sent twice: {planners:?}");
    assert_eq!(
        items(&planners[1]),
        [
            &format!("user: {PROMPT}"),
            "call",
            "results: ECHO_RECOVERED"
        ]
    );
    called(&rig, 1).await;
    check_unseen(&rig, &life.module, &binding).await;
    check_goes_on(&rig, life, &binding, None).await;
}

/// The module goes away between the agent's cancelled turn and a waiting message's prompt.
/// The message joins the resumed run, and the model gets what it would have got without
/// the restart: the finished results, then the message.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_waiting_steer_joins_the_resumed_run() {
    let _ = tracing_subscriber::fmt().with_writer(std::io::stderr).with_ansi(false).try_init();
    for how in EVERY {
        let rig = Rig::new();
        let tools = hold_tools(&rig);
        let binding = rig.binding();
        let life = Life::start(&rig, None).await;
        let gate = Arc::new(super::super::steers::Gate::default());
        *life.module.host.steer_gate.lock().unwrap() = Some(gate.clone());
        let run = life.module.start_run(&binding, "start", PROMPT).await;
        called(&rig, 1).await;
        steer(&life.module, &binding, "steer", FIRST).await;
        tools.add_permits(1);
        reached(&gate).await;
        result_stored(&life.module, &binding).await;
        let life = if matches!(how, How::Agent | How::Asked) {
            let life = life.cut(&rig, &binding, how, None).await;
            *life.module.host.steer_gate.lock().unwrap() = None;
            gate.go.notify_one();
            life
        } else {
            life.cut(&rig, &binding, how, None).await
        };
        let status = settle(&life.module.runner, &binding, &run, 60).await;
        if status["state"] != "completed" {
            let session = session_of(&life.module, &binding);
            for (idx, row) in session.journal.newest(12).unwrap() {
                eprintln!("ZZ step {idx} {}", row.to_string().chars().take(600).collect::<String>());
            }
        }
        assert_eq!(status["state"], "completed", "{how:?}: {status}");
        let landed = finished(&life.module, &binding, "steer").await;
        assert_eq!(landed["run_id"], run, "{how:?}: {landed}");
        assert_eq!(landed["delivered"]["as"], "step", "{how:?}: {landed}");
        let planners = planners_from(&rig, 0);
        assert_eq!(planners.len(), 2, "{how:?}: {planners:?}");
        assert_eq!(
            items(&planners[1]),
            [
                &format!("user: {PROMPT}"),
                "call",
                "results: ECHO_RECOVERED",
                &format!("user: {FIRST}"),
            ],
            "{how:?}"
        );
        assert_eq!(planners[0]["contents"][0], planners[1]["contents"][0]);
        check_unseen(&rig, &life.module, &binding).await;
        check_goes_on(&rig, life, &binding, None).await;
    }
}

/// A step that is cut three times in a row ends the run, whatever cut it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_the_third_cut_of_a_step_ends_the_run() {
    let rig = Rig::new();
    let mc = Arc::new(Mc::default());
    let binding = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let mut life = Life::start(&rig, Some(&mc)).await;
    let run = life
        .module
        .start_run_planned(&binding, "start", HOLDS_REPLY, managed.clone())
        .await;
    for how in [How::Agent, How::Stop] {
        rig.held().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        life = life.cut(&rig, &binding, how, Some(&mc)).await;
    }
    rig.held().await;
    let asked = sent(&rig);
    assert_eq!(asked.len(), 3);
    assert!(asked.iter().all(|sent| *sent == asked[0]));
    let life = life.cut(&rig, &binding, How::Agent, Some(&mc)).await;
    let status = settle(&life.module.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "interrupted", "{status}");
    assert_eq!(status["reason"], "restart_loop", "{status}");
    release(&rig);
    // The chat isn't stuck behind the replies that were never finished.
    let next = life
        .module
        .start_run_planned(&binding, "next", "Try something else.", managed)
        .await;
    let status = settle(&life.module.runner, &binding, &next, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let planners = planners_from(&rig, 0);
    assert_eq!(planners.len(), 4);
    assert_eq!(
        items(&planners[3]),
        [
            &format!("user: {HOLDS_REPLY}"),
            "user: Try something else.",
            "notice"
        ]
    );
    life.stop().await;
}

/// A stop ends the run while it waits for the agent: nothing is written to it. One that
/// comes once the turn goes on ends it like any turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_stop_ends_a_waiting_run() {
    let rig = Rig::new();
    let binding = rig.binding();
    let reference = binding.session_ref().unwrap();
    let life = Life::start(&rig, None).await;
    let run = life
        .module
        .start_run(&binding, "start", HOLDS_AFTER_TOOL)
        .await;
    rig.held().await;
    let (go, release_offer) = watch::channel(false);
    let gate = Arc::new(RestartOfferGate {
        arrived: Default::default(),
        release: release_offer,
    });
    RESTART_OFFER_GATES
        .lock()
        .unwrap()
        .insert(reference.clone(), gate.clone());
    let life = life.cut(&rig, &binding, How::Agent, None).await;
    tokio::time::timeout(Duration::from_secs(30), gate.arrived.notified())
        .await
        .expect("the run was never resumed");
    let paused = life
        .module
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(paused["state"], "paused", "{paused}");
    assert_eq!(paused["reason"], "restart", "{paused}");
    let stopped = life
        .module
        .call(&binding, "run.cancel", json!({"run_id": run}))
        .await;
    assert_eq!(stopped, "ack");
    go.send_replace(true);
    RESTART_OFFER_GATES.lock().unwrap().remove(&reference);
    let status = settle(&life.module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(sent(&rig).len(), 2, "a stopped run went on");
    let session = session_of(&life.module, &binding);
    let steps = session.journal.newest(1).unwrap();
    assert_eq!(steps[0].1["kind"], "tool", "{steps:?}");
    drop(session);

    // The same once the turn goes on.
    let run = life.module.start_run(&binding, "again", PROMPT).await;
    let status = settle(&life.module.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let run = life.module.start_run(&binding, "held", HOLDS_REPLY).await;
    rig.held().await;
    let life = life.cut(&rig, &binding, How::Agent, None).await;
    rig.held().await;
    wait_active(&life.module, &binding, &run).await;
    let stopped = life
        .module
        .call(&binding, "run.cancel", json!({"run_id": run}))
        .await;
    assert_eq!(stopped, "ack");
    let status = settle(&life.module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    life.stop().await;
}

/// A prompt the agent never stored is sent again itself, with nothing in its place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_prompt_that_was_never_stored_is_sent_again() {
    for how in [How::Stop, How::Crash] {
        let rig = Rig::new();
        let binding = rig.binding();
        let life = Life::start(&rig, None).await;
        let first = life.module.start_run(&binding, "first", "Hello.").await;
        let status = settle(&life.module.runner, &binding, &first, 45).await;
        assert_eq!(status["state"], "completed", "{status}");
        // The run's prompt has been handed to the host, which hasn't written it yet.
        let gate = Arc::new(super::super::steers::Gate::default());
        gate.holds_prompt.store(true, Ordering::SeqCst);
        *life.module.host.steer_gate.lock().unwrap() = Some(gate.clone());
        let run = life.module.start_run(&binding, "start", "Go on.").await;
        reached(&gate).await;
        let life = life.cut(&rig, &binding, how, None).await;
        let status = settle(&life.module.runner, &binding, &run, 60).await;
        assert_eq!(status["state"], "completed", "{how:?}: {status}");
        let requests = planners_from(&rig, 0);
        assert_eq!(requests.len(), 2, "{how:?}");
        // The agent's notice stays, as after any message that follows a restart.
        assert_eq!(
            items(&requests[1]),
            [
                "user: Hello.",
                "reply: Stand-in final response.",
                "user: Go on.",
                "notice",
            ],
            "{how:?}"
        );
        let landed = receipt(&life.module, &binding, "start").await;
        assert_eq!(landed["delivered"], json!({"as":"turn","ref":run}));
        life.stop().await;
    }
}

/// A long chat under a view whose oldest steps the agent has emptied is cut between two
/// steps.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_goes_on_under_a_view_with_emptied_steps() {
    let rig = Rig::new();
    let mc = Arc::new(Mc::default());
    let binding = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let life = Life::start(&rig, Some(&mc)).await;
    let seed = life
        .module
        .start_run_planned(&binding, "seed", "List two labels.", managed.clone())
        .await;
    let ended = settle(&life.module.runner, &binding, &seed, 45).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let session = session_of(&life.module, &binding);
    let file = history::path(&process::home(&session.folder), session.native);
    let decoder = life.module.host.decoder().await.unwrap().1.clone();
    drop(session);
    life.stop().await;
    let last = fill(&file, &decoder);

    let life = Life::start(&rig, Some(&mc)).await;
    life.module
        .runner
        .catch_up(&binding.session_ref().unwrap())
        .await;
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: history::mid(last - 4),
            },
        )],
    );
    let answer = life
        .module
        .call(
            &provider(&binding),
            "session.apply_view",
            json!({ "view": view }),
        )
        .await;
    assert_eq!(answer["answer"], "accepted", "{answer}");
    let run = life
        .module
        .start_run_planned(
            &binding,
            "labels",
            "Please list the labels.",
            managed.clone(),
        )
        .await;
    let ended = settle(&life.module.runner, &binding, &run, 90).await;
    assert_eq!(ended["state"], "completed", "{ended}");

    let run = life
        .module
        .start_run_planned(&binding, "start", HOLDS_AFTER_TOOL, managed.clone())
        .await;
    rig.held().await;
    let cut = sent(&rig);
    let life = life.cut(&rig, &binding, How::Stop, Some(&mc)).await;
    rig.held().await;
    let resumed = sent(&rig);
    assert_eq!(resumed.len(), cut.len() + 1);
    assert_eq!(resumed.last(), cut.last(), "the request changed");
    release(&rig);
    let status = settle(&life.module.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    // The next turn's request starts with the same items, so the cache still matches.
    let next = life
        .module
        .start_run_planned(&binding, "next", SECOND, managed)
        .await;
    let status = settle(&life.module.runner, &binding, &next, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let planners = planners_from(&rig, 0);
    let [.., before, after] = planners.as_slice() else {
        panic!("too few requests")
    };
    let (before, after) = (
        before["contents"].as_array().unwrap(),
        after["contents"].as_array().unwrap(),
    );
    assert_eq!(after[..before.len()], before[..], "the cached start moved");
    assert!(!format!("{after:?}").contains("thalamus-resume"));
    life.stop().await;
}

/// The agent's own checkpoint falls on the cut turn, under a compaction provider: the
/// gateway puts every message back, and what the restart left behind isn't one of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_goes_on_around_its_own_checkpoint() {
    let rig = Rig::new();
    let mc = Arc::new(Mc::default());
    let binding = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let life = Life::start(&rig, Some(&mc)).await;
    // The first run is cut, so its trigger and notice come before the checkpoint.
    let first = life
        .module
        .start_run_planned(
            &binding,
            "first",
            &format!("{HOLDS_FIRST_REQUEST} ANTIGRAVITY_REPORTS_200K"),
            managed.clone(),
        )
        .await;
    rig.held().await;
    let life = life.cut(&rig, &binding, How::Stop, Some(&mc)).await;
    rig.held().await;
    release(&rig);
    let ended = settle(&life.module.runner, &binding, &first, 60).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    for file in ["held", "release"] {
        std::fs::remove_file(rig.out.join(file)).unwrap();
    }

    // 1.6.1 writes its checkpoint before this long prompt's first request.
    let long = format!("{HOLDS_FIRST_REQUEST} {}", "ordinary words ".repeat(12_533));
    let run = life
        .module
        .start_run_planned(&binding, "long", long.trim_end(), managed.clone())
        .await;
    rig.held().await;
    let cut = sent(&rig);
    let life = life.cut(&rig, &binding, How::Crash, Some(&mc)).await;
    rig.held().await;
    let resumed = sent(&rig);
    assert_eq!(resumed.len(), cut.len() + 1);
    assert_eq!(resumed.last(), cut.last(), "the request changed");
    release(&rig);
    let ended = settle(&life.module.runner, &binding, &run, 60).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let session = session_of(&life.module, &binding);
    let rows = session.journal.transcript_after(None).unwrap().unwrap();
    drop(session);
    assert_eq!(
        rows.iter().any(|row| row["kind"] == "checkpoint"),
        rig.config.version != "1.5.29"
    );
    check_unseen(&rig, &life.module, &binding).await;
    check_goes_on(&rig, life, &binding, Some(&mc)).await;
}

/// After a power loss a finished chat starts no agent, also once the watcher has looked at
/// every chat. Its next message starts the agent, takes in what it had stored, and goes on
/// with the whole conversation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_power_loss_starts_no_agent_before_the_next_message() {
    let rig = Rig::new();
    let binding = rig.binding();
    let reference = binding.session_ref().unwrap();
    let life = Life::start(&rig, None).await;
    let run = life
        .module
        .start_run(&binding, "start", "Please answer.")
        .await;
    let status = settle(&life.module.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    life.crash(&binding).await;

    crate::high_water::test_power_loss(&rig.store);
    let life = Life::start(&rig, None).await;
    let record = || life.module.runner.session(&reference).unwrap().unwrap();
    assert!(record().restore_recovery, "the power loss was not noticed");
    let line = record().lineage;
    for _ in 0..3 {
        life.module.runner.sweep().await;
    }
    assert!(
        life.module.host.sessions.lock().unwrap().is_empty(),
        "an agent was started for a finished chat"
    );
    assert!(record().parked && record().restore_recovery);

    let next = life
        .module
        .start_run_planned(&binding, "next", "And one more thing.", plan())
        .await;
    assert!(!record().restore_recovery);
    let status = settle(&life.module.runner, &binding, &next, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(record().lineage, line);
    let requests = planners_from(&rig, 0);
    let seen = items(requests.last().unwrap());
    assert!(
        seen.iter().any(|item| item == "user: Please answer."),
        "the earlier conversation is missing: {seen:?}"
    );
    let stored = life
        .module
        .runner
        .stored_entries_before(&reference, None, 50)
        .unwrap();
    let mut ordinals: Vec<_> = stored.entries.iter().map(|entry| entry.ordinal).collect();
    ordinals.sort_unstable();
    let expected: Vec<_> = (1..=ordinals.len() as u64).collect();
    assert_eq!(ordinals, expected, "the messages have a gap");
    life.stop().await;
}

/// A run that a power loss cut goes on at the start, by itself, with the same request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_run_cut_by_a_power_loss_goes_on() {
    let rig = Rig::new();
    let binding = rig.binding();
    let life = Life::start(&rig, None).await;
    let run = life.module.start_run(&binding, "start", HOLDS_REPLY).await;
    rig.held().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let cut = sent(&rig);
    std::fs::remove_file(rig.out.join("held")).unwrap();
    life.crash(&binding).await;

    crate::high_water::test_power_loss(&rig.store);
    let life = Life::start(&rig, None).await;
    rig.held().await;
    let resumed = sent(&rig);
    assert_eq!(resumed.len(), cut.len() + 1);
    assert_eq!(resumed.last(), cut.last(), "the request changed");
    release(&rig);
    let status = settle(&life.module.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let record = life.module.runner.session(&reference).unwrap().unwrap();
    assert!(!record.restore_recovery);
    check_unseen(&rig, &life.module, &binding).await;
    life.stop().await;
}
