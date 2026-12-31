use super::*;
use crate::runner::Refusal;
use std::{
    collections::{BTreeMap, VecDeque},
    fmt::Write,
    sync::{Arc, Mutex},
};

const CALLER: u16 = 21;
const WINDOW: u16 = 7;
const OTHER: u16 = 8;
const ACCOUNT: &str = "fixture-account-name-never-public";
const QUESTION: &str = "fixture-request-text-never-stored";

#[derive(Default)]
struct Routing {
    questions: Vec<Value>,
    scopes: Vec<Value>,
}

impl Routing {
    fn stand_in(this: &Arc<Mutex<Self>>) -> crate::module_secrets::test_daemon::Extension {
        let this = this.clone();
        Arc::new(move |_, body| {
            let reply = match body["op"].as_str() {
                Some("server.describe") => json!({
                    "op":"server.describe","protocol_ver":2,"subc_ops":["route.open","catalog.list"],
                    "capabilities":["scope-personal/v1"],"connected_clients":1,
                }),
                Some("catalog.list") => json!({
                    "op":"catalog.list","generation":1,"subc_ops":[],"catalog_complete":true,
                    "modules":[{"module_id":"routing-fixture","state":"running","roles":[],"control_ops":[],
                        "capabilities":{"provides":["routing/v1","scope-personal/v1"],"requires":[],"must_never_reach":[]}}],
                }),
                Some("catalog.watch") => json!({"op":"catalog.watch","generation":1}),
                Some("route.open") if body["target"]["module_id"] == "routing-fixture" => {
                    let mut state = this.lock().unwrap();
                    assert_eq!(
                        body["scope"]["owner"]["module_id"],
                        crate::MODULE_ID,
                        "{body}"
                    );
                    assert!(body["scope"]["ref"].is_string(), "{body}");
                    state.scopes.push(body["scope"].clone());
                    json!({"op":"route.open","route_channel":7,"route_epoch":1})
                }
                Some("route.close") => json!({"op":"route.close"}),
                _ if body["method"] == "route.personal_model" => {
                    let mut state = this.lock().unwrap();
                    let params = &body["params"];
                    assert!(
                        !params.to_string().contains(ACCOUNT),
                        "a login name reached Routing"
                    );
                    assert!(
                        !params.to_string().contains(QUESTION),
                        "request text reached Routing"
                    );
                    state.questions.push(params.clone());
                    if params["task"] != "magic-context.summary" {
                        // Routing's own rules: the chat's model is for summaries alone, and
                        // nobody chose another. It says why with a code and no words.
                        if params.get("chat_model").is_some() {
                            return Some(json!({"code":"invalid_request","message":"invalid"}));
                        }
                        return Some(
                            json!({"result":{"none":{"code":"cost_unknown","retryable":false}}}),
                        );
                    }
                    let model = if params["tried"].as_array().unwrap().is_empty() {
                        0
                    } else {
                        1
                    };
                    let pick = &params["app_models"]["models"][model];
                    let mut choice = json!({"provider":pick["provider"],"model":pick["model"],"sign_in":pick["sign_in"],
                            "context":pick["context"],"output":pick["output"],"source":"configured"});
                    if model == 1 {
                        choice["effort"] = json!("low");
                    }
                    json!({"result":{"choice":choice}})
                }
                _ => return None,
            };
            Some(reply)
        })
    }
}

fn models() -> Value {
    json!({"complete":true,"default_model":{"provider":"anthropic","model":"claude-haiku-5-5"},
        "sign_ins":[{"provider":"anthropic","names":"credential","name":ACCOUNT,"kind":"oauth","address":"internet"},
            {"provider":"openai","names":"provider","name":"openai","kind":"oauth","address":"internet"}],
        "models":[{"provider":"anthropic","model":"claude-haiku-5-5","context":200000,"output":64000,"efforts":[]},
            {"provider":"openai","model":"gpt-6.3-astra","context":400000,"output":128000,"efforts":["low"]}]})
}

fn done(text: &str, usage: [u64; 4]) -> Value {
    json!({"state":"done","text":text,"cut":false,
        "usage":{"input":usage[0],"output":usage[1],"cache_read":usage[2],"cache_write":usage[3]}})
}

#[derive(Default)]
struct Plugin {
    seen: Vec<(u16, Value)>,
    ended: Vec<(u16, String)>,
    tasks: BTreeMap<String, Value>,
    held: VecDeque<Frame>,
    next_result: Option<Value>,
    hold_models: bool,
    hold_tasks: bool,
    runs: usize,
}

impl Plugin {
    async fn receive(&mut self, peer: &mut TcpStream, frame: Frame) {
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        let method = body["method"].as_str().unwrap();
        let params = &body["params"];
        let answer = match method {
            "personal_app/models" if self.hold_models => {
                self.held.push_back(frame);
                return;
            }
            "personal_app/models" => models(),
            "personal_app/task" => {
                self.seen.push((frame.header.channel, params.clone()));
                let id = params["task_id"].as_str().unwrap();
                if params["only_result"] == true {
                    assert_eq!(params.as_object().unwrap().len(), 3);
                } else if !self.tasks.contains_key(id) {
                    assert_eq!(params["chat"], "chat");
                    self.runs += 1;
                    self.tasks.insert(
                        id.into(),
                        self.next_result
                            .take()
                            .unwrap_or_else(|| done("A summary.", [812, 412, 980, 48_210])),
                    );
                }
                if self.hold_tasks {
                    self.held.push_back(frame);
                    return;
                }
                self.tasks.get(id).cloned().unwrap_or_else(|| json!({"state":"failed","started":"maybe","code":"interrupted","message":"not held"}))
            }
            "personal_app/task_ended" => {
                self.ended.push((
                    frame.header.channel,
                    params["conversation"].as_str().unwrap().into(),
                ));
                json!({})
            }
            "personal_app/chat_changed" => json!({}),
            _ => panic!("unknown reverse method {method}"),
        };
        write_frame(
            peer,
            &super::super::reply(&frame, FrameType::Response, answer).unwrap(),
        )
        .await
        .unwrap();
    }
}

struct Rig {
    root: tempfile::TempDir,
    outside: tempfile::TempDir,
    database: PathBuf,
    daemon: Daemon,
    routing: Arc<Mutex<Routing>>,
    plugin: Plugin,
    profile: String,
    session: String,
    answers: BTreeMap<u64, (FrameType, Value)>,
}

struct Stopped {
    root: tempfile::TempDir,
    outside: tempfile::TempDir,
    database: PathBuf,
    routing: Arc<Mutex<Routing>>,
    plugin: Plugin,
    profile: String,
    session: String,
}

impl Stopped {
    async fn start(self) -> Rig {
        let Self {
            root,
            outside,
            database,
            routing,
            plugin,
            profile,
            session,
        } = self;
        let daemon = Rig::boot(root.path(), &routing).await;
        let mut rig = Rig {
            root,
            outside,
            database,
            daemon,
            routing,
            plugin,
            profile,
            session,
            answers: BTreeMap::new(),
        };
        rig.bind_caller(CALLER, "magic-context", Value::Null).await;
        rig
    }
}

fn across_restart<T, Finish: std::future::Future<Output = ()>>(
    first: impl std::future::Future<Output = (Stopped, T)>,
    second: impl FnOnce(Rig, T) -> Finish,
) {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    // Dropping the first runtime releases process-lifetime jobs and the old store lease.
    // The stand-in app and Routing service keep their state on the other side of the restart.
    let (stopped, saved) = runtime().block_on(first);
    crate::tests::await_lease(
        &stopped.root.path().join("store.db"),
        Duration::from_secs(5),
    );
    runtime().block_on(async { second(stopped.start().await, saved).await });
}

impl Rig {
    async fn new() -> Self {
        let root = crate::tests::module_data_dir();
        let outside = tempfile::tempdir().unwrap();
        let database = own_store(outside.path());
        with_messages(&database);
        config(root.path(), true);
        let routing = Arc::<Mutex<Routing>>::default();
        let daemon = Self::boot(root.path(), &routing).await;
        let mut rig = Self {
            root,
            outside,
            database,
            daemon,
            routing,
            plugin: Plugin::default(),
            profile: String::new(),
            session: String::new(),
            answers: BTreeMap::new(),
        };
        rig.bind_caller(CALLER, "magic-context", Value::Null).await;
        rig.profile = rig.attach(WINDOW, "own-app-background").await;
        let (ty, answer) = rig.daemon.ask(WINDOW, chat("personal.open")).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        rig.session = rig.daemon.scopes.first_key_value().unwrap().0.clone();
        rig
    }

    async fn boot(root: &Path, routing: &Arc<Mutex<Routing>>) -> Daemon {
        Daemon::start_with_sdk(
            root,
            &[crate::personal::SCOPE_CAPABILITY],
            Some(Routing::stand_in(routing)),
        )
        .await
    }

    async fn stop(self) -> Stopped {
        let Self {
            root,
            outside,
            database,
            daemon,
            routing,
            plugin,
            profile,
            session,
            ..
        } = self;
        daemon.end().await;
        Stopped {
            root,
            outside,
            database,
            routing,
            plugin,
            profile,
            session,
        }
    }

    async fn bind_caller(&mut self, channel: u16, caller: &str, scope: Value) {
        let bind = json!({"op":"route.bind","route_channel":channel,"epoch":1,
            "principal":{"kind":"reserved","module_id":caller},"scope":scope,
            "identity":{"harness":caller,"session":""},
            "target":{"kind":"management_surface","module_id":crate::MODULE_ID}});
        let (ty, answer) = self.daemon.ask(0, bind).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
    }

    async fn attach(&mut self, channel: u16, process: &str) -> String {
        let bind = json!({"op":"route.bind","route_channel":channel,"epoch":1,"principal":{"kind":"direct"},
            "confined":"no","identity":{"harness":"opencode2","session":process},
            "target":{"kind":"management_surface","module_id":crate::MODULE_ID}});
        let (ty, answer) = self.daemon.ask(0, bind).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        let (ty, answer) = self
            .daemon
            .ask(channel, app_attach(self.outside.path(), &self.database))
            .await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        answer["result"]["profile_id"].as_str().unwrap().into()
    }

    async fn reopen(&mut self) {
        assert_eq!(
            self.attach(WINDOW, "own-app-background").await,
            self.profile
        );
        let (ty, answer) = self.daemon.ask(WINDOW, chat("personal.open")).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
    }

    async fn send(&mut self, channel: u16, body: &Value) -> u64 {
        self.daemon.corr += 1;
        let corr = self.daemon.corr;
        let frame = Frame::build(
            FrameType::Request,
            flags(),
            channel,
            1,
            corr,
            serde_json::to_vec(body).unwrap(),
        )
        .unwrap();
        write_frame(&mut self.daemon.control, &frame).await.unwrap();
        corr
    }

    async fn next(&mut self) {
        let frame = match self.daemon.app_requests.pop_front() {
            Some(frame) => frame,
            None => read_frame(&mut self.daemon.control)
                .await
                .unwrap()
                .expect("module ended before the task reply"),
        };
        if frame.header.ty == FrameType::Request {
            if frame.header.channel == 0 {
                self.daemon.scope_request(frame).await;
            } else {
                self.plugin.receive(&mut self.daemon.control, frame).await;
            }
        } else if matches!(frame.header.ty, FrameType::Response | FrameType::Error) {
            self.answers.insert(
                frame.header.corr,
                (
                    frame.header.ty,
                    serde_json::from_slice(&frame.body).unwrap(),
                ),
            );
        }
    }

    async fn wait(&mut self, corr: u64) -> (FrameType, Value) {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                if let Some(reply) = self.answers.remove(&corr) {
                    return reply;
                }
                self.next().await;
            }
        })
        .await
        .expect("module did not answer the task request")
    }

    async fn held(&mut self) -> Frame {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                if let Some(frame) = self.plugin.held.pop_front() {
                    return frame;
                }
                self.next().await;
            }
        })
        .await
        .expect("module did not hand the app a request")
    }

    async fn ask(&mut self, body: &Value) -> Value {
        let corr = self.send(CALLER, body).await;
        self.wait(corr).await.1
    }

    async fn unbind(&mut self, channel: u16) {
        let frame = Frame::build(FrameType::Goodbye, flags(), channel, 1, 0, vec![]).unwrap();
        write_frame(&mut self.daemon.control, &frame).await.unwrap();
    }

    fn store(&self) -> rusqlite::Connection {
        rusqlite::Connection::open(self.root.path().join("personal/personal.db")).unwrap()
    }
}

fn form(method: &str, params: Value) -> Value {
    json!({"method":method,"params":params})
}

fn choose(chat: &str, tried: Value) -> Value {
    form(
        "personal.task_model",
        json!({"task":"magic-context.summary","chat":chat,"tried":tried}),
    )
}

fn entry(choice: &Value) -> Value {
    let mut entry = choice["result"]["choice"].clone();
    let fields = entry
        .as_object_mut()
        .unwrap_or_else(|| panic!("no choice: {choice}"));
    fields.retain(|key, _| matches!(key.as_str(), "provider" | "model" | "effort" | "sign_in"));
    entry
}

fn question(chat: &str, entry: &Value, id: &str, conversation: &str) -> Value {
    form(
        "personal.task_run",
        json!({"task_id":id,"conversation":conversation,"task":"magic-context.summary","chat":chat,
        "entry":entry,"system":"You write summaries.","messages":[{"role":"user","text":QUESTION}],
        "max_output_tokens":32000,"timeout_ms":600000}),
    )
}

fn result(id: &str, wait_ms: u64) -> Value {
    form(
        "personal.task_result",
        json!({"task_id":id,"wait_ms":wait_ms}),
    )
}

#[test]
fn the_same_task_id_does_not_run_again_after_the_module_restarts() {
    across_restart(
        async {
            let mut rig = Rig::new().await;
            let choice = choose(&rig.session, json!([]));
            let selected = entry(&rig.ask(&choice).await);
            let mut ask = question(&rig.session, &selected, "once", "conversation");
            // The system text of a summary alone is longer than 64 KiB.
            ask["params"]["system"] = json!("You write summaries. ".repeat(5_000));
            assert_eq!(rig.ask(&ask).await["result"]["state"], "running");
            let again = rig.ask(&ask).await;
            assert!(matches!(
                again["result"]["state"].as_str(),
                Some("running" | "done")
            ));
            let done = rig.ask(&result("once", 6000)).await;
            assert_eq!(done["result"]["text"], "A summary.");
            let mut changed = ask.clone();
            changed["params"]["messages"][0]["text"] = json!("A different question");
            assert_eq!(rig.ask(&changed).await["code"], "task_id_reuse");
            assert_eq!(rig.plugin.runs, 1);
            (rig.stop().await, (ask, changed, done))
        },
        |mut rig, (ask, changed, done)| async move {
            assert_eq!(rig.ask(&ask).await, done);
            assert_eq!(rig.ask(&changed).await["code"], "task_id_reuse");
            assert_eq!(rig.plugin.runs, 1);
            rig.daemon.end().await;
        },
    );
}

async fn begin_recovery() -> Rig {
    let mut rig = Rig::new().await;
    let choose = choose(&rig.session, json!([]));
    let selected = entry(&rig.ask(&choose).await);
    rig.plugin.hold_tasks = true;
    let ask = question(&rig.session, &selected, "recover-me", "conversation");
    assert_eq!(rig.ask(&ask).await["result"]["state"], "running");
    let first = rig.held().await;
    assert_eq!(first.header.channel, WINDOW);
    assert_eq!(rig.plugin.runs, 1);
    rig
}

async fn finish_recovery(mut rig: Rig) {
    rig.plugin.hold_tasks = false;
    let profile = rig.attach(WINDOW, "own-app-not-the-same").await;
    assert_eq!(profile, rig.profile);
    let profile = rig.attach(OTHER, "own-app-background").await;
    assert_eq!(profile, rig.profile);
    let done = rig.ask(&result("recover-me", 6000)).await;
    assert_eq!(done["result"]["text"], "A summary.", "{done}");
    assert_eq!(rig.plugin.runs, 1);
    assert_eq!(rig.plugin.seen.len(), 2);
    assert_eq!(
        rig.plugin.seen[1],
        (
            OTHER,
            json!({"task_id":"recover-me","conversation":"conversation","only_result":true})
        )
    );
    rig.daemon.end().await;
}

#[tokio::test]
async fn a_disconnected_question_resumes_on_its_app_process_without_the_text() {
    let mut rig = begin_recovery().await;
    rig.unbind(WINDOW).await;
    finish_recovery(rig).await;
}

#[test]
fn a_question_handed_over_before_restart_resumes_without_the_text() {
    across_restart(
        async { (begin_recovery().await.stop().await, ()) },
        |rig, ()| finish_recovery(rig),
    );
}

#[test]
fn a_stop_before_hand_over_says_no_and_a_missing_process_says_maybe() {
    across_restart(
        async {
            let mut rig = Rig::new().await;
            let choose = choose(&rig.session, json!([]));
            let selected = entry(&rig.ask(&choose).await);
            rig.plugin.hold_models = true;
            let ask = question(&rig.session, &selected, "before", "c-before");
            assert_eq!(rig.ask(&ask).await["result"]["state"], "running");
            let _ = rig.held().await;
            (rig.stop().await, selected)
        },
        |mut rig, selected| async move {
            let failed = rig.ask(&result("before", 0)).await;
            assert_eq!(failed["result"]["started"], "no");
            assert_eq!(failed["result"]["code"], "app_closed");
            assert_eq!(rig.plugin.runs, 0);

            rig.attach(WINDOW, "own-app-background").await;
            rig.plugin.hold_models = false;
            rig.plugin.hold_tasks = true;
            let ask = question(&rig.session, &selected, "after", "c-after");
            assert_eq!(rig.ask(&ask).await["result"]["state"], "running");
            let _ = rig.held().await;
            rig.unbind(WINDOW).await;
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let deadline = rig
                        .store()
                        .query_row(
                            "SELECT recover_by_ms FROM personal_task WHERE id='after'",
                            [],
                            |row| row.get::<_, Option<i64>>(0),
                        )
                        .unwrap();
                    if let Some(deadline) = deadline {
                        assert!(deadline > i64::try_from(crate::now().0).unwrap() + 115_000);
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("route loss was not recorded");
            rig.store()
                .execute(
                    "UPDATE personal_task SET recover_by_ms=0 WHERE id='after'",
                    [],
                )
                .unwrap();
            let failed = rig.ask(&result("after", 5000)).await;
            assert_eq!(failed["result"]["started"], "maybe");
            assert_eq!(failed["result"]["code"], "interrupted");
            assert_eq!(rig.plugin.runs, 1);
            rig.daemon.end().await;
        },
    );
}

#[tokio::test]
async fn only_magic_context_can_run_tasks_and_managed_sessions_are_not_personal() {
    let mut rig = Rig::new().await;
    rig.bind_caller(22, "other-module", Value::Null).await;
    rig.bind_caller(23, "magic-context", stamp(json!(null)))
        .await;
    for channel in [WINDOW, 22, 23] {
        for method in [
            "personal.task_model",
            "personal.task_run",
            "personal.task_result",
            "personal.task_end",
        ] {
            let reply = rig.daemon.ask(channel, form(method, json!({}))).await;
            assert_eq!(reply.0, FrameType::Error, "{}", reply.1);
            assert_eq!(reply.1["code"], "caller_forbidden");
        }
    }
    let rejected = rig.ask(&choose("managed-session", json!([]))).await;
    assert_eq!(rejected["code"], "not_found");
    let mut unexpected = choose(&rig.session, json!([]));
    unexpected["params"]["project_id"] = json!("unexpected");
    assert_eq!(
        rig.ask(&unexpected).await["code"],
        Refusal::invalid("params").code
    );
    let mut missing = question(
        &rig.session,
        &json!({"provider":"p","model":"m","sign_in":"s"}),
        "missing",
        "missing",
    );
    missing["params"].as_object_mut().unwrap().remove("chat");
    assert_eq!(
        rig.ask(&missing).await["code"],
        Refusal::invalid("params").code
    );
    let mut tools = choose(&rig.session, json!([]));
    tools["params"]["task"] = json!("magic-context.dream.maintain-docs");
    assert_eq!(rig.ask(&tools).await["code"], "tools_unsupported");
    assert_eq!(rig.plugin.runs, 0);
    rig.daemon.end().await;
}

#[tokio::test]
async fn a_chat_uses_its_open_window_and_erasing_it_stops_work_and_discards_answers() {
    let mut rig = Rig::new().await;
    // Both windows have the same folder and profile. Only the first opened the chat.
    let profile = rig.attach(OTHER, "own-app-another-window").await;
    assert_eq!(profile, rig.profile);
    let choice = choose(&rig.session, json!([]));
    let selected = entry(&rig.ask(&choice).await);
    let ask = question(&rig.session, &selected, "erase", "conversation");
    assert_eq!(rig.ask(&ask).await["result"]["state"], "running");
    assert_eq!(
        rig.ask(&result("erase", 6000)).await["result"]["state"],
        "done"
    );
    assert_eq!(rig.plugin.seen[0].0, WINDOW);
    rig.plugin.hold_tasks = true;
    let running = question(&rig.session, &selected, "still-running", "deleted-work");
    assert_eq!(rig.ask(&running).await["result"]["state"], "running");
    let held = rig.held().await;
    let (ty, answer) = rig
        .daemon
        .ask(
            WINDOW,
            form(
                "personal.changed",
                json!({"session_id":"chat","deleted":true}),
            ),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    for id in ["erase", "still-running"] {
        let deleted = rig.ask(&result(id, 0)).await;
        assert_eq!(deleted["result"]["code"], "chat_deleted");
        assert_eq!(deleted["result"]["state"], "failed");
        assert_eq!(deleted["result"]["started"], "maybe");
        assert_eq!(deleted["result"]["retryable"], false);
        assert!(deleted["result"].get("text").is_none());
    }
    assert_eq!(rig.ask(&choice).await["code"], "chat_deleted");
    assert_eq!(rig.ask(&running).await["code"], "chat_deleted");
    tokio::time::timeout(Duration::from_secs(8), async {
        while rig.plugin.ended.len() < 2 {
            rig.next().await;
        }
    })
    .await
    .expect("erasure did not stop the running question");
    rig.plugin.ended.sort();
    assert_eq!(
        rig.plugin.ended,
        [
            (WINDOW, "conversation".into()),
            (WINDOW, "deleted-work".into())
        ]
    );
    // A reply sent just before the app stopped must not restore the answer text.
    let late = super::super::reply(
        &held,
        FrameType::Response,
        done("late answer", [1, 1, 0, 0]),
    )
    .unwrap();
    write_frame(&mut rig.daemon.control, &late).await.unwrap();
    assert_eq!(
        rig.ask(&result("still-running", 0)).await["result"]["code"],
        "chat_deleted"
    );
    let rows = rig
        .store()
        .query_row(
            "SELECT count(*) FROM personal_task WHERE deleted=1 AND result IS NULL",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap();
    assert_eq!(rows, 2);
    rig.daemon.end().await;
}

#[tokio::test]
async fn routing_uses_the_live_chat_scope_or_a_temporary_personal_scope() {
    let mut rig = Rig::new().await;
    let profile = rig.attach(OTHER, "own-app-another-window").await;
    assert_eq!(profile, rig.profile);
    let request = choose(&rig.session, json!([]));
    entry(&rig.ask(&request).await);
    assert_eq!(rig.routing.lock().unwrap().scopes[0]["ref"], rig.session);
    let (ty, answer) = rig.daemon.ask(WINDOW, chat("personal.closed")).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    rig.daemon.scopes_end().await;
    entry(&rig.ask(&request).await);
    assert!(rig.routing.lock().unwrap().scopes[1]["ref"]
        .as_str()
        .unwrap()
        .starts_with("own-task-"));
    assert!(
        rig.daemon.scopes.is_empty(),
        "the temporary scope was not ended"
    );
    rig.daemon.end().await;
}

#[tokio::test]
async fn only_a_summary_may_use_the_chats_own_model() {
    let mut rig = Rig::new().await;
    rusqlite::Connection::open(&rig.database)
        .unwrap()
        .execute(
            "INSERT INTO session_message(id,session_id,type,seq,data) VALUES('message','chat','user',1,?1)",
            [json!({"text":"Continue","time":{"created":1}}).to_string()],
        )
        .unwrap();
    let step = |provider: &str, model: &str, effort: &str| {
        json!({"method":"personal.exchange","params":{"path":"/own/step","body":{
        "session_id":"chat","request":"message","newest":"message","wait_ms":8_000,
        "provider":provider,"model":model,"variant":effort,
        "context":200_000,"output":64_000}}})
    };
    // Pi's word for no thinking is in no model's list of efforts.
    let off = step("anthropic", "claude-haiku-5-5", "off");
    let (ty, answer) = rig.daemon.ask(WINDOW, off).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let summary = choose(&rig.session, json!([]));
    let selected = entry(&rig.ask(&summary).await);
    let low = step("openai", "gpt-6.3-astra", "low");
    let (ty, answer) = rig.daemon.ask(WINDOW, low).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    entry(&rig.ask(&summary).await);
    let mut nightly = summary;
    nightly["params"]["task"] = json!("magic-context.dream.compress-cues");
    assert_eq!(
        rig.ask(&nightly).await["result"]["none"],
        json!({"code":"cost_unknown","retryable":false,"message":"No model is chosen for nightly work."})
    );
    let questions = rig.routing.lock().unwrap().questions.clone();
    assert_eq!(questions.len(), 3);
    assert_eq!(questions[0]["chat_model"], selected);
    assert_eq!(questions[1]["chat_model"]["effort"], "low");
    assert_eq!(questions[2].get("chat_model"), None);
    rig.daemon.end().await;
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<String>>);

impl thalamus_harness_runner::test_tracing::Capture for Logs {
    fn event(&self, event: &tracing::Event<'_>) {
        struct Sink<'a>(&'a mut String);
        impl tracing::field::Visit for Sink<'_> {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                writeln!(self.0, "{}={value:?}", field.name()).unwrap();
            }
        }
        let mut lines = self.0.lock().unwrap();
        writeln!(lines, "{}", event.metadata().target()).unwrap();
        event.record(&mut Sink(&mut lines));
    }
}

#[tokio::test]
async fn request_text_and_the_raw_sign_in_do_not_enter_the_store_logs_or_routing() {
    let logs = Logs::default();
    let _tracing = thalamus_harness_runner::test_tracing::enter(logs.clone());
    let mut rig = Rig::new().await;
    let choose = choose(&rig.session, json!([]));
    let reply = rig.ask(&choose).await;
    assert!(!reply.to_string().contains(ACCOUNT));
    let selected = entry(&reply);
    assert!(selected["sign_in"].as_str().unwrap().starts_with("si-"));
    rig.plugin.next_result = Some(
        json!({"state":"failed","started":"no","code":"refused","message":format!("{ACCOUNT} {QUESTION}")}),
    );
    let ask = question(&rig.session, &selected, "privacy", "conversation");
    assert_eq!(rig.ask(&ask).await["result"]["state"], "running");
    let failure = rig.ask(&result("privacy", 6000)).await;
    assert_eq!(failure["result"]["code"], "refused");
    assert_eq!(rig.plugin.seen[0].1["entry"]["sign_in"]["name"], ACCOUNT);
    assert_eq!(rig.plugin.seen[0].1["messages"][0]["text"], QUESTION);
    assert_eq!(rig.routing.lock().unwrap().questions.len(), 1);
    let paths = rig.root.path().join("personal");
    rig.daemon.end().await;
    let contains = |bytes: &[u8], marker: &str| {
        bytes
            .windows(marker.len())
            .any(|part| part == marker.as_bytes())
    };
    for file in std::fs::read_dir(paths).unwrap() {
        let file = file.unwrap();
        if file.file_type().unwrap().is_file() {
            let bytes = std::fs::read(file.path()).unwrap();
            for marker in [ACCOUNT, QUESTION] {
                assert!(
                    !contains(&bytes, marker),
                    "private marker present in {:?}",
                    file.file_name()
                );
            }
        }
    }
    let lines = logs.0.lock().unwrap();
    assert!(
        lines.contains("recorded a background task result"),
        "the log capture never saw the module"
    );
    for marker in [ACCOUNT, QUESTION] {
        assert!(!lines.contains(marker), "private marker present in logs");
    }
}

#[tokio::test]
async fn two_waiters_wake_on_answer_and_a_conversation_cannot_run_two_questions() {
    let mut rig = Rig::new().await;
    let choose = choose(&rig.session, json!([]));
    let selected = entry(&rig.ask(&choose).await);
    let ask = question(&rig.session, &selected, "first", "conversation");
    rig.plugin.hold_tasks = true;
    assert_eq!(rig.ask(&ask).await["result"]["state"], "running");
    let held = rig.held().await;
    let next = question(&rig.session, &selected, "second", "conversation");
    assert_eq!(rig.ask(&next).await["code"], "conversation_busy");
    let first = rig.send(CALLER, &result("first", 25_000)).await;
    let second = rig.send(CALLER, &result("first", 100_000)).await;
    rig.plugin.hold_tasks = false;
    rig.plugin.receive(&mut rig.daemon.control, held).await;
    let answer = rig.wait(first).await.1;
    assert_eq!(answer["result"]["state"], "done");
    assert_eq!(rig.wait(second).await.1, answer);
    assert_eq!(rig.plugin.runs, 1);
    rig.daemon.end().await;
}

#[tokio::test]
async fn a_fifth_question_waits_and_queued_questions_keep_their_order() {
    let mut rig = Rig::new().await;
    let choose = choose(&rig.session, json!([]));
    let selected = entry(&rig.ask(&choose).await);
    rig.plugin.hold_tasks = true;
    for id in ["1", "2", "3", "4", "5", "6"] {
        let ask = question(&rig.session, &selected, id, id);
        assert_eq!(rig.ask(&ask).await["result"]["state"], "running");
    }
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(rig.held().await);
    }
    assert_eq!(
        rig.ask(&result("5", 30)).await["result"]["state"],
        "running"
    );
    assert_eq!(rig.plugin.runs, 4);
    for (index, frame) in held.into_iter().take(2).enumerate() {
        let question: Value = serde_json::from_slice(&frame.body).unwrap();
        let answer = rig.plugin.tasks[question["params"]["task_id"].as_str().unwrap()].clone();
        let answer = super::super::reply(&frame, FrameType::Response, answer).unwrap();
        write_frame(&mut rig.daemon.control, &answer).await.unwrap();
        let next = rig.held().await;
        let next: Value = serde_json::from_slice(&next.body).unwrap();
        assert_eq!(next["params"]["task_id"], (5 + index).to_string());
    }
    rig.daemon.end().await;
}

#[derive(Default)]
struct Recording {
    files: BTreeMap<String, Vec<u8>>,
    names: BTreeMap<String, &'static str>,
}

impl Recording {
    fn add(&mut self, file: &str, mut value: Value) {
        fn normalize(value: &mut Value, names: &BTreeMap<String, &'static str>) {
            match value {
                Value::String(s) => {
                    if let Some(name) = names.get(s) {
                        *s = (*name).into();
                    }
                }
                Value::Array(values) => values.iter_mut().for_each(|value| normalize(value, names)),
                Value::Object(map) => map.values_mut().for_each(|value| normalize(value, names)),
                _ => {}
            }
        }
        normalize(&mut value, &self.names);
        value.sort_all_objects();
        self.files.insert(
            file.into(),
            format!("{}\n", serde_json::to_string_pretty(&value).unwrap()).into_bytes(),
        );
    }

    fn pair(&mut self, stem: &str, request: Value, response: Value) {
        self.add(&format!("{stem}.request.json"), request);
        self.add(&format!("{stem}.reply.json"), response);
    }

    fn check(mut self) {
        use sha2::{Digest, Sha256};
        let pinned = Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/own-tasks-v1");
        self.files.insert(
            "README.md".into(),
            std::fs::read(pinned.join("README.md")).unwrap(),
        );
        let checksums = self
            .files
            .iter()
            .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
            .collect::<String>();
        self.files
            .insert("SHA256SUMS".into(), checksums.into_bytes());
        if let Some(out) = std::env::var_os("THALAMUS_RECORD_OWN_TASKS_DIR") {
            let out = PathBuf::from(out);
            std::fs::create_dir_all(&out).unwrap();
            for (file, bytes) in self.files {
                std::fs::write(out.join(file), bytes).unwrap();
            }
        } else {
            for (file, bytes) in self.files {
                let expected = std::fs::read(pinned.join(&file))
                    .unwrap_or_else(|error| panic!("{file}: {error}"));
                assert_eq!(
                    String::from_utf8_lossy(&bytes),
                    String::from_utf8_lossy(&expected),
                    "{file}"
                );
            }
        }
    }
}

#[tokio::test]
async fn the_own_task_wire_recordings_match() {
    let mut rig = Rig::new().await;
    let mut output = Recording::default();
    output.names.insert(rig.session.clone(), "own-fixture-chat");
    output
        .names
        .insert(rig.profile.clone(), "prof-fixture-open-code");
    let request = choose(&rig.session, json!([]));
    let reply = rig.ask(&request).await;
    let selected = entry(&reply);
    output.names.insert(
        selected["sign_in"].as_str().unwrap().into(),
        "si-fixture-anthropic",
    );
    output.pair("1-model-summary", request, reply);

    let request = choose(&rig.session, json!([selected]));
    let reply = rig.ask(&request).await;
    let second = entry(&reply);
    output.names.insert(
        second["sign_in"].as_str().unwrap().into(),
        "si-fixture-openai",
    );
    output.pair("2-model-second-try", request, reply);

    let (ty, answer) = rig.daemon.ask(WINDOW, chat("personal.closed")).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let request = choose(&rig.session, json!([]));
    let reply = rig.ask(&request).await;
    assert_eq!(entry(&reply), selected);
    output.pair("3-model-closed-chat", request, reply);

    rig.unbind(WINDOW).await;
    let request = choose(&rig.session, json!([]));
    let reply = rig.ask(&request).await;
    assert_eq!(reply["result"]["none"]["code"], "app_closed");
    output.pair("4-model-app-closed", request, reply);
    rig.reopen().await;

    let mut ask = question(&rig.session, &selected, "task-1", "fixture-conversation");
    ask["params"]["messages"][0]["text"] = json!("Sum this up: …");
    rig.plugin.next_result = Some(done("A summary.", [812, 412, 0, 48_210]));
    rig.plugin.hold_tasks = true;
    let reply = rig.ask(&ask).await;
    output.pair("5-run-first-question", ask.clone(), reply);
    let held = rig.held().await;
    let request = result("task-1", 1);
    let reply = rig.ask(&request).await;
    output.pair("6-result-still-running", request, reply);
    rig.plugin.hold_tasks = false;
    rig.plugin.receive(&mut rig.daemon.control, held).await;
    let request = result("task-1", 6000);
    let reply = rig.ask(&request).await;
    output.pair("7-result-done", request, reply);

    ask["params"]["task_id"] = json!("task-2");
    ask["params"]["messages"].as_array_mut().unwrap().extend([
        json!({"role":"assistant","text":"A summary."}),
        json!({"role":"user","text":"Compare it with these memories: …"}),
    ]);
    rig.plugin.next_result = Some(done("Two are new.", [1290, 96, 48_210, 0]));
    let reply = rig.ask(&ask).await;
    output.pair("8-run-second-question", ask, reply);
    output.add(
        "9-result-second-question.reply.json",
        rig.ask(&result("task-2", 6000)).await,
    );
    let request = form(
        "personal.task_end",
        json!({"conversation":"fixture-conversation"}),
    );
    let reply = rig.ask(&request).await;
    output.pair("10-end", request, reply);

    let mut failures = Vec::new();
    for (code, started) in [
        ("model_unavailable_now", "no"),
        ("limit", "no"),
        ("sign_in", "no"),
        ("too_long", "no"),
        ("content_refused", "maybe"),
        ("refused", "no"),
        ("offline", "no"),
        ("overloaded", "no"),
        ("timed_out", "maybe"),
        ("app_closed", "no"),
        ("interrupted", "maybe"),
        ("ended", "maybe"),
        ("failed", "maybe"),
    ] {
        let id = format!("task-{code}");
        let ask = question(&rig.session, &selected, &id, &id);
        if code == "app_closed" {
            rig.unbind(WINDOW).await;
        } else {
            let mut failed = json!({"state":"failed","code":code,"started":started,"message":"private app error"});
            if code == "limit" {
                failed["retry_after_ms"] = json!(5_400_000);
            }
            rig.plugin.next_result = Some(failed);
        }
        rig.ask(&ask).await;
        let reply = rig.ask(&result(&id, 6000)).await;
        assert_eq!(reply["result"]["code"], code);
        failures.push(json!({"when":code,"reply":reply}));
        if code == "app_closed" {
            rig.reopen().await;
        }
    }

    rig.plugin.hold_tasks = true;
    let pending = question(&rig.session, &selected, "pending", "busy");
    assert_eq!(rig.ask(&pending).await["result"]["state"], "running");
    let mut reuse = pending.clone();
    reuse["params"]["conversation"] = json!("different");
    let mut tools = choose(&rig.session, json!([]));
    tools["params"]["task"] = json!("magic-context.dream.maintain-docs");
    let mut refusals = Vec::new();
    for (code, request) in [
        ("tools_unsupported", tools),
        ("not_found", choose("managed-chat", json!([]))),
        ("task_id_reuse", reuse),
        (
            "conversation_busy",
            question(&rig.session, &selected, "different", "busy"),
        ),
        ("unknown_task", result("unknown", 0)),
    ] {
        let reply = rig.ask(&request).await;
        assert_eq!(reply["code"], code);
        refusals.push(json!({"when":code,"method":request["method"],"reply":reply}));
    }
    let _ = rig.held().await;
    let (ty, body) = rig
        .daemon
        .ask(
            WINDOW,
            form(
                "personal.changed",
                json!({"session_id":"chat","deleted":true}),
            ),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{body}");
    let reply = rig.ask(&result("pending", 0)).await;
    assert_eq!(reply["result"]["code"], "chat_deleted");
    failures.push(json!({"when":"chat_deleted","reply":reply}));
    for request in [choose(&rig.session, json!([])), pending] {
        let reply = rig.ask(&request).await;
        assert_eq!(reply["code"], "chat_deleted");
        refusals.push(json!({"when":"chat_deleted","method":request["method"],"reply":reply}));
    }
    output.add("failures.json", json!(failures));
    output.add("refusals.json", json!(refusals));
    rig.daemon.end().await;
    output.check();
}
