use super::{runner_wire_tests::launch_with_daemon_sdk, *};
use crate::{runner, StoreAssembly};
use serde_json::{json, Value};
use std::path::Path;

const MANAGED: &str = "inc_00000000000000000000000000000011";
const PERSONAL: &str = "inc_00000000000000000000000000000022";

#[path = "personal_wire_tests/display.rs"]
mod display;
#[path = "personal_wire_tests/notices.rs"]
mod notices;
#[path = "../personal/tasks/wire_tests.rs"]
mod tasks;

#[test]
fn session_hold_is_recognized_but_unserved_routes_get_the_unknown_method_reply() {
    let frame = Frame::build(
        FrameType::Request,
        flags(),
        7,
        1,
        1,
        br#"{"method":"session.hold","params":{"on":true,"rev":1}}"#.to_vec(),
    )
    .unwrap();
    let (method, params) = runner_operation(&frame).unwrap().unwrap();
    assert_eq!(method, "session.hold");
    assert_eq!(params, json!({"on":true,"rev":1}));
    let rejected = unserved_runner_method(&frame, &method).unwrap();
    let unknown = error(&frame, "invalid_request", unknown_method(&frame)).unwrap();
    assert_eq!(rejected.body, unknown.body);
}

fn event_request() -> Value {
    json!({"method":"events_get","params":{"event_key":"missing-event","event_name":"session.turn"}})
}

struct Daemon {
    control: TcpStream,
    module: tokio::task::JoinHandle<Result<(), Error>>,
    sdk: tokio::task::JoinHandle<()>,
    corr: u64,
    scopes: std::collections::BTreeMap<String, Value>,
    upserts: usize,
    notices: Vec<(u16, Value)>,
    app_requests: std::collections::VecDeque<Frame>,
}

impl Daemon {
    async fn start(root: &Path) -> Self {
        Self::start_with(root, &[]).await
    }

    async fn start_with(root: &Path, capabilities: &[&str]) -> Self {
        Self::start_pass(root, capabilities, 1).await
    }

    async fn start_pass(root: &Path, capabilities: &[&str], pass: u8) -> Self {
        Self::start_pass_with_sdk(root, capabilities, pass, None).await
    }

    async fn start_with_sdk(
        root: &Path,
        capabilities: &[&str],
        extension: Option<crate::module_secrets::test_daemon::Extension>,
    ) -> Self {
        Self::start_pass_with_sdk(root, capabilities, 1, extension).await
    }

    async fn start_pass_with_sdk(
        root: &Path,
        capabilities: &[&str],
        pass: u8,
        extension: Option<crate::module_secrets::test_daemon::Extension>,
    ) -> Self {
        let (ready, waiting) = tokio::sync::oneshot::channel();
        let (module, control, sdk) = launch_with_daemon_sdk(
            root,
            move |_, serving| {
                let _ = ready.send(serving.subscribe());
            },
            daemon_features::REQUIRED_OPS,
            capabilities,
            extension,
        )
        .await;
        let ready = tokio::time::timeout(Duration::from_secs(60), async {
            let mut serving = waiting.await.unwrap();
            serving
                .wait_for(|state| matches!(state, Serving::Ready { .. }))
                .await
                .unwrap();
        })
        .await;
        let mut daemon = Self {
            control,
            module,
            sdk,
            corr: 100,
            scopes: Default::default(),
            upserts: 0,
            notices: Vec::new(),
            app_requests: Default::default(),
        };
        if ready.is_err() {
            let (_, health) = daemon.ask(0, json!({"op":"health.check"})).await;
            panic!("managed runner did not reach readiness on start {pass}: {health}");
        }
        daemon
    }

    async fn ask(&mut self, channel: u16, body: Value) -> (FrameType, Value) {
        let [answer] = self.ask_together([(channel, body)]).await;
        answer
    }

    async fn ask_together<const N: usize>(
        &mut self,
        calls: [(u16, Value); N],
    ) -> [(FrameType, Value); N] {
        let first = self.corr + 1;
        for (channel, body) in &calls {
            self.corr += 1;
            let request = Frame::build(
                FrameType::Request,
                flags(),
                *channel,
                u32::from(*channel != 0),
                self.corr,
                body.to_string().into_bytes(),
            )
            .unwrap();
            write_frame(&mut self.control, &request).await.unwrap();
        }
        tokio::time::timeout(Duration::from_secs(60), async {
            let mut replies = [const { None }; N];
            while replies.iter().any(Option::is_none) {
                let answer = read_frame(&mut self.control)
                    .await
                    .unwrap()
                    .expect("module stopped before its reply");
                if answer.header.ty == FrameType::Request {
                    if answer.header.channel == 0 {
                        self.scope_request(answer).await;
                    } else {
                        let body = serde_json::from_slice(&answer.body).unwrap();
                        self.notices.push((answer.header.channel, body));
                        self.app_requests.push_back(answer);
                    }
                } else if let Some(at) = answer
                    .header
                    .corr
                    .checked_sub(first)
                    .and_then(|at| usize::try_from(at).ok())
                {
                    if calls
                        .get(at)
                        .is_some_and(|(channel, _)| *channel == answer.header.channel)
                    {
                        replies[at] = Some((
                            answer.header.ty,
                            serde_json::from_slice(&answer.body).unwrap(),
                        ));
                    }
                }
            }
            replies.map(|answer| answer.expect("all app routes answered"))
        })
        .await
        .unwrap_or_else(|_| panic!("the module didn't answer: {calls:?}"))
    }

    /// Serve the module until the last scope has ended. It asks Agent Foundational Toolkit about commands
    /// between the app's word and the end.
    async fn scopes_end(&mut self) {
        tokio::time::timeout(Duration::from_secs(60), async {
            while !self.scopes.is_empty() {
                let frame = read_frame(&mut self.control)
                    .await
                    .unwrap()
                    .expect("module stopped before its scopes ended");
                if frame.header.ty != FrameType::Request {
                    continue;
                }
                if frame.header.channel == 0 {
                    self.scope_request(frame).await;
                } else {
                    let body = serde_json::from_slice(&frame.body).unwrap();
                    self.notices.push((frame.header.channel, body));
                    self.app_requests.push_back(frame);
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("these scopes never ended: {:?}", self.scopes));
    }

    async fn scope_request(&mut self, frame: Frame) {
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        let requested = match body["op"].as_str() {
            Some("scope.sync") => {
                self.scopes.clear();
                &body["scopes"]
            }
            Some("scope.apply") => &body["upsert"],
            _ => return,
        };
        let mut results = Vec::new();
        for scope in requested.as_array().unwrap() {
            let id = scope["ref"].as_str().unwrap();
            assert_eq!(scope["attributes"]["personal"], true);
            self.scopes.insert(id.into(), scope.clone());
            self.upserts += 1;
            results.push(json!({"ref":id,"scope_epoch":scope["scope_epoch"],"outcome":"created"}));
        }
        for end in body["end"].as_array().into_iter().flatten() {
            let id = end["ref"].as_str().unwrap();
            if self
                .scopes
                .get(id)
                .is_some_and(|scope| scope["scope_epoch"] == end["scope_epoch"])
            {
                self.scopes.remove(id);
            }
        }
        let reply = super::reply(
            &frame,
            FrameType::Response,
            json!({"generation":body["generation"],"results":results,"end_results":[],"ended":[]}),
        )
        .unwrap();
        write_frame(&mut self.control, &reply).await.unwrap();
    }

    async fn bind(&mut self, channel: u16, session: &str, scope: Value, compaction: bool) {
        let owner = runner::stand_in::owner();
        let mut bind = json!({"op":"route.bind","route_channel":channel,"epoch":1,
            "principal":owner.principal,"scope":scope,"confined":"no",
            "identity":{"harness":"opencode2","session":session},
            "target":{"kind":"management_surface","module_id":crate::MODULE_ID}});
        if compaction {
            bind["role_versions"] = json!({"compaction-runner":"v1"});
        }
        let (ty, reply) = self.ask(0, bind).await;
        assert_eq!(ty, FrameType::Response, "{reply}");
    }

    async fn head(&mut self, channel: u16) -> Value {
        let (ty, reply) = self
            .ask(channel, json!({"method":"session.head","params":{}}))
            .await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        reply["result"]["incarnation"].clone()
    }

    async fn end(self) {
        drop(self.control);
        let stopped = tokio::time::timeout(Duration::from_secs(60), self.module).await;
        self.sdk.abort();
        let _ = self.sdk.await;
        if let Err(error) = stopped.expect("the module didn't stop").unwrap() {
            use std::io::ErrorKind::{ConnectionAborted, ConnectionReset};
            // Windows' word for a connection that closed while something was still on its way.
            let io = error
                .source()
                .and_then(|e| e.downcast_ref::<std::io::Error>());
            let closed =
                io.is_some_and(|e| matches!(e.kind(), ConnectionAborted | ConnectionReset));
            assert!(closed, "{error:?}");
        }
    }
}

fn stamp(personal: Value) -> Value {
    let mut stamp = serde_json::to_value(runner::stand_in::owner().stamp.unwrap()).unwrap();
    stamp["attributes"]["personal"] = personal;
    stamp
}

fn config(root: &Path, enabled: bool) {
    std::fs::write(
        root.join("config.json"),
        json!({"format":2,"personal_chats":{"enabled":enabled}}).to_string(),
    )
    .unwrap();
    std::fs::write(root.join("user.jsonc"), br#"{"opencode2":{"enabled":false},"pi":{"enabled":false},"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#).unwrap();
}

async fn bind_app(daemon: &mut Daemon, channel: u16, confined: Option<&str>) {
    let mut bind = json!({"op":"route.bind","route_channel":channel,"epoch":1,
        "principal":subc_protocol::Principal::Direct,
        "identity":{"harness":"opencode2","session":"own-app-test"},
        "target":{"kind":"management_surface","module_id":crate::MODULE_ID}});
    if let Some(confined) = confined {
        bind["confined"] = json!(confined);
    }
    let (ty, reply) = daemon.ask(0, bind).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
}

#[cfg(unix)]
#[tokio::test]
async fn personal_apps_is_direct_and_does_not_open_the_personal_store() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let person = tempfile::tempdir().unwrap();
    let bin = person.path().join("opencode");
    std::fs::write(
        &bin,
        format!(
            "#!/bin/sh\n{}\nprintf 'opencode v2.7.0\\n'\n",
            crate::harness_discovery::STAND_IN
        ),
    )
    .unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o700)).unwrap();
    config(root.path(), false);
    let mut daemon = Daemon::start(root.path()).await;
    let (ty, answer) = daemon
        .ask(
            0,
            json!({"op":"route.bind","route_channel":17,"epoch":1,
        "principal":subc_protocol::Principal::Direct,"identity":{"harness":"ck","session":"setup"},
        "target":{"kind":"management_surface","module_id":crate::MODULE_ID}}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let request = json!({"method":"personal.apps","params":{"env":{"PATH":person.path(),"HOME":person.path()}}});
    let (ty, answer) = daemon.ask(17, request.clone()).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let app = &answer["result"]["apps"][0];
    assert_eq!(app["harness"], "opencode2");
    assert_eq!(app["version"], "2.7.0");
    assert_eq!(app["entry"]["key"], "plugins");
    assert_eq!(
        app["entry"]["value"],
        json!(root
            .path()
            .canonicalize()
            .unwrap()
            .join("personal/app/opencode2"))
    );
    assert!(!root.path().join("personal").exists());
    bind_app(&mut daemon, 18, Some("no")).await;
    let (ty, answer) = daemon.ask(18, request).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "caller_forbidden");
    daemon.end().await;
}

#[tokio::test]
async fn an_app_route_cannot_send_read_or_see_managed_status() {
    let root = crate::tests::module_data_dir();
    config(root.path(), false);
    let mut daemon = Daemon::start(root.path()).await;
    bind_app(&mut daemon, 7, Some("no")).await;
    for method in ["session.send", "session.read", "harness.status"] {
        let (ty, reply) = daemon.ask(7, json!({"method":method,"params":{}})).await;
        assert_eq!(ty, FrameType::Error, "{method}: {reply}");
        assert_eq!(reply["code"], "caller_forbidden", "{method}: {reply}");
    }
    daemon.bind(8, "s1", Value::Null, false).await;
    let (ty, reply) = daemon
        .ask(8, json!({"method":"personal.attach","params":{}}))
        .await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "caller_forbidden", "{reply}");
    daemon.end().await;
}

#[tokio::test]
async fn missing_unknown_and_yes_confinement_each_refuse_attach() {
    let root = crate::tests::module_data_dir();
    config(root.path(), true);
    let mut daemon = Daemon::start(root.path()).await;
    for (channel, confinement, code) in [
        (7, None, "personal_app_unclear"),
        (8, Some("unknown"), "personal_app_unclear"),
        (9, Some("yes"), "personal_app_confined"),
    ] {
        bind_app(&mut daemon, channel, confinement).await;
        let (ty, reply) = daemon
            .ask(
                channel,
                json!({"method":"personal.attach","params":{"confined":"no"}}),
            )
            .await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], code, "{reply}");
    }
    daemon.end().await;
}

#[cfg(unix)]
#[tokio::test]
async fn personal_installer_profile_matches_pi_attach_after_starting_through_a_link() {
    let root = crate::tests::module_data_dir();
    let outside = tempfile::tempdir().unwrap();
    let actual = outside.path().join("actual");
    let alias = outside.path().join("config");
    std::fs::create_dir(&actual).unwrap();
    std::os::unix::fs::symlink(&actual, &alias).unwrap();
    config(root.path(), true);
    let mut daemon = Daemon::start_with(root.path(), &[crate::personal::SCOPE_CAPABILITY]).await;
    for (channel, identity) in [(7, "installer"), (8, "own-app-pi")] {
        let (ty, answer) = daemon
            .ask(
                0,
                json!({"op":"route.bind","route_channel":channel,"epoch":1,
            "principal":subc_protocol::Principal::Direct,"confined":"no",
            "identity":{"harness":"pi","session":identity},
            "target":{"kind":"management_surface","module_id":crate::MODULE_ID}}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{answer}");
    }
    let ensure =
        json!({"method":"personal.ensure_profile","params":{"harness":"pi","config_dir":alias}});
    let (ty, reserved) = daemon.ask(7, ensure.clone()).await;
    assert_eq!(ty, FrameType::Response, "{reserved}");
    assert_eq!(reserved["result"]["created"], true);
    assert!(reserved["result"]["profile_id"].is_string());
    assert_eq!(daemon.ask(8, ensure).await.1["code"], "caller_forbidden");
    std::fs::create_dir(actual.join("sessions")).unwrap();
    let (ty, attached) = daemon
        .ask(
            8,
            json!({"method":"personal.attach","params":{
        "format":1,"app":{"harness":"pi","version":"1"},"plugin":"1","folder":outside.path(),
        "store":{"config":alias,"sessions":alias.join("sessions")}}}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{attached}");
    assert_eq!(
        attached["result"]["profile_id"],
        reserved["result"]["profile_id"]
    );
    assert_eq!(
        attached["result"]["guidance_skip_marks"],
        json!(["<!-- magic-context: skip -->"])
    );
    daemon.end().await;
}

fn own_store(folder: &Path) -> PathBuf {
    let path = folder.join("opencode.db");
    rusqlite::Connection::open(&path).unwrap().execute_batch(
        "CREATE TABLE session_v2(id TEXT PRIMARY KEY, parent_id TEXT); INSERT INTO session_v2 VALUES('chat',NULL)",
    ).unwrap();
    path
}

/// The tables in which OpenCode 2.7.0 keeps the messages of the chats of [`own_store`].
fn with_messages(database: &Path) {
    rusqlite::Connection::open(database)
        .unwrap()
        .execute_batch(
            "ALTER TABLE session_v2 ADD COLUMN directory TEXT NOT NULL DEFAULT '/place';
             ALTER TABLE session_v2 ADD COLUMN fork_session_id TEXT;
             ALTER TABLE session_v2 ADD COLUMN fork_boundary TEXT;
             ALTER TABLE session_v2 ADD COLUMN revert TEXT;
             ALTER TABLE session_v2 ADD COLUMN version TEXT NOT NULL DEFAULT '2.7.0';
             CREATE TABLE session_message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
             type TEXT NOT NULL, seq INTEGER NOT NULL, data TEXT NOT NULL,
             time_created INTEGER DEFAULT 1, time_updated INTEGER DEFAULT 1,
             UNIQUE(session_id,seq));
             CREATE INDEX by_row_type ON session_message(session_id,type,seq);
             CREATE TABLE session_part(session_id TEXT NOT NULL,message_id TEXT NOT NULL,
             ordinal INTEGER NOT NULL,type TEXT NOT NULL,data TEXT NOT NULL);
             CREATE INDEX by_message ON session_part(session_id,message_id,ordinal);",
        )
        .unwrap();
}

fn app_attach(folder: &Path, database: &Path) -> Value {
    json!({"method":"personal.attach","params":{
        "format":1,"app":{"harness":"opencode2","version":"2.7.0","channel":"latest"},
        "plugin":"1.0.0","folder":folder,"store":{"database":database,"data":folder,"config":folder.join("config")}
    }})
}

fn chat(method: &str) -> Value {
    json!({"method":method,"params":{"session_id":"chat"}})
}

#[tokio::test]
async fn personal_listing_and_own_list_page_require_magic_context() {
    let root = crate::tests::module_data_dir();
    config(root.path(), true);
    let mut daemon = Daemon::start_with(root.path(), &[crate::personal::SCOPE_CAPABILITY]).await;
    let target = json!({"kind":"management_surface","module_id":crate::MODULE_ID});
    for (channel, module_id) in [(7, "magic-context"), (8, "other-provider")] {
        let principal = subc_protocol::Principal::Reserved {
            module_id: module_id.into(),
        };
        let (ty, answer) = daemon
            .ask(
                0,
                json!({"op":"route.bind","route_channel":channel,"epoch":1,
            "principal":principal,"target":target,"identity":{"harness":"pi","session":""}}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{answer}");
    }
    let drop = json!({"method":"personal.chat_list_drop","params":{"sessions":["own-unknown"]}});
    assert_eq!(
        daemon.ask(7, drop.clone()).await,
        (
            FrameType::Response,
            json!({"result":{"dropped":["own-unknown"],"kept":[]}})
        )
    );
    let (_, refused) = daemon.ask(8, drop).await;
    assert_eq!(refused["code"], "caller_forbidden");
    let request = json!({"method":"personal.chat_list","params":{}});
    let (_, refused) = daemon.ask(8, request.clone()).await;
    assert_eq!(refused["code"], "caller_forbidden");
    let (_, invalid) = daemon.ask(7, request).await;
    assert_eq!(invalid["code"], runner::Refusal::invalid("source").code);
    let page = json!({"method":"harness_move.list_page","params":{"list_id":format!("own_{}", "0".repeat(64)),"offset":0,"limit":100}});
    let (_, gone) = daemon.ask(7, page.clone()).await;
    assert_eq!(gone["code"], "harness_move_list_gone");
    let (_, refused) = daemon.ask(8, page).await;
    assert_eq!(refused["code"], "caller_forbidden");
    daemon.end().await;
}

#[cfg(unix)]
#[tokio::test]
async fn personal_cannot_attach_managed_store_paths_or_open_a_managed_native_id() {
    let root = crate::tests::module_data_dir();
    let outside = tempfile::tempdir().unwrap();
    let managed_db = own_store(root.path());
    let app_db = own_store(outside.path());
    let alias = outside.path().join("linked.db");
    std::os::unix::fs::symlink(&managed_db, &alias).unwrap();
    config(root.path(), true);
    let mut daemon = Daemon::start_with(root.path(), &[crate::personal::SCOPE_CAPABILITY]).await;
    bind_app(&mut daemon, 7, Some("no")).await;
    for path in [managed_db, alias] {
        let (ty, answer) = daemon.ask(7, app_attach(outside.path(), &path)).await;
        assert_eq!(ty, FrameType::Error, "{answer}");
        assert_eq!(answer["code"], "personal_app_unsupported");
    }
    let (ty, answer) = daemon.ask(7, app_attach(outside.path(), &app_db)).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let managed = rusqlite::Connection::open(root.path().join("store.db")).unwrap();
    managed
        .execute(
            "INSERT INTO harness_runner_retired_native (native_id) VALUES ('chat')",
            [],
        )
        .unwrap();
    let (ty, answer) = daemon.ask(7, chat("personal.open")).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "personal_chat_managed");
    assert!(daemon.scopes.is_empty());
    let personal_tables_in_managed: i64 = managed
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'personal_app_%'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(personal_tables_in_managed, 0);
    drop(managed);
    daemon.end().await;
}

#[tokio::test]
async fn personal_double_open_keeps_one_session_scope_and_plan_and_one_window_cannot_end_the_other()
{
    let root = crate::tests::module_data_dir();
    let outside = tempfile::tempdir().unwrap();
    let database = own_store(outside.path());
    let app = rusqlite::Connection::open(&database).unwrap();
    app.execute_batch(
        "ALTER TABLE session_v2 ADD COLUMN directory TEXT NOT NULL DEFAULT '/place';
        ALTER TABLE session_v2 ADD COLUMN fork_session_id TEXT;
        ALTER TABLE session_v2 ADD COLUMN fork_boundary TEXT;
        ALTER TABLE session_v2 ADD COLUMN revert TEXT;
        ALTER TABLE session_v2 ADD COLUMN version TEXT NOT NULL DEFAULT '2.7.0';
        CREATE TABLE session_message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
          type TEXT NOT NULL, seq INTEGER NOT NULL, data TEXT NOT NULL,
          time_created INTEGER DEFAULT 1, time_updated INTEGER DEFAULT 1,
          UNIQUE(session_id,seq));
        CREATE INDEX by_row_type ON session_message(session_id,type,seq);
        CREATE TABLE session_part(session_id TEXT NOT NULL,message_id TEXT NOT NULL,
          ordinal INTEGER NOT NULL,type TEXT NOT NULL,data TEXT NOT NULL);
        CREATE INDEX by_message ON session_part(session_id,message_id,ordinal);
        INSERT INTO session_message(id,session_id,type,seq,data)
          VALUES('before','chat','user',1,'{\"text\":\"Before\",\"time\":{\"created\":1}}'),
          ('message','chat','user',3,'{\"text\":\"To undo\",\"time\":{\"created\":2}}');",
    )
    .unwrap();
    config(root.path(), true);
    let mut daemon = Daemon::start_with(root.path(), &[crate::personal::SCOPE_CAPABILITY]).await;
    bind_app(&mut daemon, 7, Some("no")).await;
    bind_app(&mut daemon, 8, Some("no")).await;
    for channel in [7, 8] {
        let mut attach = app_attach(outside.path(), &database);
        if channel == 8 {
            attach["params"]["plugin"] = json!("0.9.9");
        }
        let (ty, answer) = daemon.ask(channel, attach).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert!(answer["result"]["profile_id"].is_string(), "{answer}");
    }
    let (ty, first) = daemon.ask(7, chat("personal.open")).await;
    assert_eq!(ty, FrameType::Response, "{first}");
    assert!(first["result"]["guidance"].is_null());
    assert_eq!(daemon.scopes.len(), 1);
    let scopes = daemon.scopes.clone();
    let upserts = daemon.upserts;
    for channel in [7, 8] {
        let (ty, repeated) = daemon.ask(channel, chat("personal.open")).await;
        assert_eq!(ty, FrameType::Response, "{repeated}");
        assert_eq!(repeated, first);
    }
    assert_eq!(daemon.scopes, scopes);
    assert_eq!(daemon.upserts, upserts);
    let step = |newest| {
        json!({"method":"personal.exchange","params":{"path":"/own/step","body":{
            "session_id":"chat","request":newest,"newest":newest,"wait_ms":8_000,
            "provider":"fixture","model":"small","context":8_000,"output":1_000,
        }}})
    };
    let (ty, answer) = daemon.ask(7, step("message")).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    app.execute_batch(
        "DELETE FROM session_message WHERE id='message';
        INSERT INTO session_message(id,session_id,type,seq,data)
        VALUES('instead','chat','user',5,'{\"text\":\"Instead\",\"time\":{\"created\":3}}');",
    )
    .unwrap();
    let changed =
        json!({"method":"personal.changed", "params":{"session_id":"chat","undone_to":"message"}});
    for (ty, answer) in daemon
        .ask_together([(7, changed), (8, step("instead"))])
        .await
    {
        assert_eq!(ty, FrameType::Response, "{answer}");
    }
    daemon.notices.sort_by_key(|notice| notice.0);
    let expected = json!({"method":"personal_app/chat_changed","params":{"session_id":"chat"}});
    assert_eq!(daemon.notices, vec![(7, expected.clone()), (8, expected)]);
    let store = rusqlite::Connection::open_with_flags(
        root.path().join("personal/personal.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let (count, generation): (i64, i64) = store.query_row(
        "SELECT COUNT(*),json_extract(record,'$.baseline.applied_generation') FROM harness_runner_session",
        [], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert_eq!(count, 1);
    let marker: String = store
        .query_row("SELECT undone_to FROM personal_app_chat", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(marker, "message");
    let mut index = store
        .prepare("SELECT mid FROM harness_runner_entry ORDER BY ordinal")
        .unwrap();
    let mids = index
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(mids, ["before", "instead"]);
    drop(index);
    assert_eq!(
        generation, 0,
        "opening either window did not replace the first plan"
    );
    let (ty, answer) = daemon.ask(7, chat("personal.closed")).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(daemon.scopes, scopes);
    let (ty, answer) = daemon.ask(8, chat("personal.closed")).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    daemon.scopes_end().await;
    drop(store);
    daemon.end().await;
}

#[cfg(unix)]
#[tokio::test]
async fn personal_deleted_chat_removes_its_owned_rows_scope_and_private_view() {
    use sha2::{Digest, Sha256};
    let root = crate::tests::module_data_dir();
    let outside = tempfile::tempdir().unwrap();
    let database = own_store(outside.path());
    config(root.path(), true);
    let mut daemon = Daemon::start_with(root.path(), &[crate::personal::SCOPE_CAPABILITY]).await;
    bind_app(&mut daemon, 7, Some("no")).await;
    let (ty, answer) = daemon.ask(7, app_attach(outside.path(), &database)).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let (ty, answer) = daemon.ask(7, chat("personal.open")).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let canonical = database.canonicalize().unwrap();
    let key = format!(
        "{:x}",
        Sha256::digest(format!("opencode2\0{}", canonical.to_str().unwrap()))
    );
    let directory = root.path().join("personal/views").join(&key[..32]);
    std::fs::create_dir_all(&directory).unwrap();
    let view = directory.join("chat.json");
    std::fs::write(&view, "{}\n").unwrap();
    let (ty, answer) = daemon
        .ask(
            7,
            json!({"method":"personal.changed","params":{"session_id":"chat","deleted":true}}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert!(!view.exists());
    assert!(daemon.scopes.is_empty());
    let store = rusqlite::Connection::open_with_flags(
        root.path().join("personal/personal.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    for table in [
        "personal_app_chat",
        "harness_runner_session",
        "harness_runner_window",
    ] {
        let count = store
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap();
        assert_eq!(count, 0, "{table}");
    }
    drop(store);
    daemon.end().await;
}

#[tokio::test]
async fn personal_old_daemon_refuses_attach_with_an_update_sentence() {
    let root = crate::tests::module_data_dir();
    config(root.path(), true);
    let mut daemon = Daemon::start(root.path()).await;
    bind_app(&mut daemon, 7, Some("no")).await;
    let (ty, reply) = daemon
        .ask(7, json!({"method":"personal.attach","params":{}}))
        .await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "personal_app_unsupported");
    assert_eq!(
        reply["message"],
        "Update CortexKit to use this app's chats."
    );
    assert!(daemon.scopes.is_empty());
    daemon.end().await;
}

async fn refusals(daemon: &mut Daemon, code: &str) -> Value {
    daemon.bind(7, "s1", stamp(json!(true)), false).await;
    daemon.bind(8, "s1", stamp(json!(true)), true).await;
    let mut last = Value::Null;
    for (channel, body) in [
        (7, json!({"method":"session.head","params":{}})),
        (8, json!({"method":"session.applied_view","params":{}})),
        (7, event_request()),
    ] {
        let (ty, reply) = daemon.ask(channel, body).await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], code, "{reply}");
        last = reply;
    }
    last
}

#[tokio::test]
async fn personal_disabled_keeps_the_directory_absent_and_accepts_confined_binds() {
    let root = crate::tests::module_data_dir();
    config(root.path(), false);
    let manifest = serde_json::to_value(manifest(None)).unwrap();
    for capability in [
        crate::personal::SCOPE_CAPABILITY,
        crate::personal::CONFINED_CAPABILITY,
    ] {
        assert!(manifest["capabilities"]["provides"]
            .as_array()
            .unwrap()
            .contains(&json!(capability)));
    }
    let mut daemon = Daemon::start(root.path()).await;
    refusals(&mut daemon, "personal_chats_off").await;
    daemon.bind(9, "s1", Value::Null, false).await;
    let (ty, reply) = daemon
        .ask(9, json!({"method":"role.describe","params":{}}))
        .await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert!(!root.path().join("personal").exists());
    daemon.end().await;
    assert!(!root.path().join("personal").exists());
}

/// Without a word in the deployment file the store is made when an app or its installer asks
/// for it, and is opened by every later start.
#[test]
fn personal_chats_open_when_an_app_first_asks_and_then_at_each_start() {
    let root = crate::tests::module_data_dir();
    let person = tempfile::tempdir().unwrap();
    config(root.path(), true);
    std::fs::write(root.path().join("config.json"), r#"{"format":2}"#).unwrap();
    let store = root.path().join("personal/personal.db");
    let drop = json!({"method":"personal.chat_list_drop","params":{"sessions":["own-unknown"]}});
    let magic_context = json!({"op":"route.bind","route_channel":11,"epoch":1,
        "principal":subc_protocol::Principal::Reserved { module_id: "magic-context".into() },
        "target":{"kind":"management_surface","module_id":crate::MODULE_ID},
        "identity":{"harness":"pi","session":""}});

    // A runtime of its own for each start: the store is free again once the first has ended.
    let first = runtime();
    first.block_on(async {
        let mut daemon = Daemon::start_with(root.path(), &[crate::personal::SCOPE_CAPABILITY]).await;
        refusals(&mut daemon, "personal_chats_off").await;
        daemon.ask(0, magic_context.clone()).await;
        assert_eq!(
            daemon.ask(11, drop.clone()).await.1["code"],
            "personal_chats_off"
        );
        assert!(!store.exists());
        let (ty, answer) = daemon
            .ask(
                0,
                json!({"op":"route.bind","route_channel":12,"epoch":1,
            "principal":subc_protocol::Principal::Direct,"confined":"no",
            "identity":{"harness":"ck","session":"setup"},
            "target":{"kind":"management_surface","module_id":crate::MODULE_ID}}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        let (ty, answer) = daemon
            .ask(
                12,
                json!({"method":"personal.ensure_profile","params":{"harness":"pi","config_dir":person.path()}}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert!(store.exists());
        let (ty, answer) = daemon.ask(11, drop.clone()).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        daemon.end().await;
    });
    first.shutdown_timeout(Duration::from_secs(30));
    runtime().block_on(async {
        let mut daemon =
            Daemon::start_with(root.path(), &[crate::personal::SCOPE_CAPABILITY]).await;
        daemon.ask(0, magic_context).await;
        let (ty, answer) = daemon.ask(11, drop).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        daemon.end().await;
    });
}

#[tokio::test]
async fn personal_damaged_database_only_refuses_personal_routes_and_reports_why() {
    let root = crate::tests::module_data_dir();
    config(root.path(), true);
    std::fs::create_dir(root.path().join("personal")).unwrap();
    std::fs::write(
        root.path().join("personal/personal.db"),
        b"not a SQLite database",
    )
    .unwrap();
    let mut daemon = Daemon::start(root.path()).await;
    let refusal = refusals(&mut daemon, "personal_store_unavailable").await;
    daemon.bind(9, "s1", Value::Null, false).await;
    let (ty, reply) = daemon
        .ask(9, json!({"method":"role.describe","params":{}}))
        .await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    let (ty, health) = daemon.ask(0, json!({"op":"health.check"})).await;
    assert_eq!(ty, FrameType::Response, "{health}");
    assert_eq!(health["status"], "degraded", "{health}");
    assert_eq!(health["summary"], refusal["message"], "{health}");
    assert_eq!(
        health["metrics"]["components"]["personal_store"]["reason"],
        refusal["message"]
    );
    daemon.end().await;
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn personal_stamp_routes_the_same_session_to_its_own_store_across_restarts() {
    let root = crate::tests::module_data_dir();
    config(root.path(), true);
    let (reference, mut session) = runtime().block_on(async {
        let fixture = runner::stand_in::fixture();
        let owner = runner::stand_in::owner();
        let reference = owner.session_ref().unwrap();
        fixture
            .call(
                &owner,
                "session.send",
                runner::tests::send("fixture", "first"),
            )
            .await
            .unwrap();
        let session = fixture.runner.session(&reference).unwrap().unwrap();
        (reference, session)
    });
    session.host = None;
    session.content = None;
    session.compaction = None;
    let (managed, ledger) = crate::tests::open(&root.path().join("store.db"));
    let (personal, personal_ledger, personal_clock) =
        crate::personal::open_store_for_test(root.path()).unwrap();
    for (db, incarnation) in [(managed, MANAGED), (personal, PERSONAL)] {
        session.incarnation = incarnation.to_owned();
        let store = runner::store::Store::open(db).unwrap();
        store
            .write(&reference, |tx| tx.put_session(&session, crate::now().0))
            .unwrap();
        let other = if incarnation == MANAGED {
            "managed-only"
        } else {
            "personal-only"
        };
        let other_ref = runner::route_session_ref("opencode2", other);
        let mut other_record = session.clone();
        other_record.session = other.to_owned();
        store
            .write(&other_ref, |tx| {
                tx.put_session(&other_record, crate::now().0)
            })
            .unwrap();
        use runner::store::tool_call_records::{CallState, ToolCallRecord};
        let open = ToolCallRecord {
            call_key: "old-call".into(),
            tool_call_id: "old-call".into(),
            incarnation: "earlier-module".into(),
            provider: "aft".into(),
            tool_route: None,
            tool: "example".into(),
            schema_pin: "pin".into(),
            args_digest: "digest".into(),
            args: None,
            execution_mode: None,
            scope: "null".into(),
            deadline_at: 1,
            state: CallState::Dispatched,
            outcome: None,
            provider_key: "old-call".into(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: None,
        };
        assert!(store
            .write(&reference, |tx| tx.record_tool_call(&open, crate::now().0))
            .unwrap());
    }
    ledger
        .lock()
        .unwrap()
        .high_water()
        .unwrap()
        .close()
        .unwrap();
    personal_clock.close().unwrap();
    drop((ledger, personal_clock, personal_ledger));

    // Two short runs, and one that lasts as long as the module may ask the provider of an
    // earlier run's call for its outcome. Nobody answers here, so the outcome is unknown then.
    let mut state = String::new();
    for (pass, lasts) in [(1, 0), (2, 0), (3, 17)] {
        // A module process exit drops its runtime and any tasks left in it.
        let lasts = Duration::from_secs(lasts);
        runtime().block_on(verify_running_module(root.path(), pass, lasts));
        state = stopped_call_state(root.path(), &reference);
    }
    assert!(
        matches!(state.as_str(), "done" | "unknown"),
        "personal recovery left the dispatch {state}"
    );
}

async fn verify_running_module(root: &Path, pass: u8, lasts: Duration) {
    let mut daemon = Daemon::start_pass(root, &[], pass).await;
    for (channel, scope) in [
        (7, Value::Null),
        (8, stamp(json!(false))),
        (9, stamp(json!("true"))),
        (10, stamp(json!(1))),
    ] {
        daemon.bind(channel, "s1", scope, false).await;
        assert_eq!(daemon.head(channel).await, MANAGED);
    }
    daemon.bind(11, "s1", stamp(json!(true)), false).await;
    assert_eq!(daemon.head(11).await, PERSONAL);
    // Claims in the body don't change the runner selected by the daemon's bind.
    let (_, forged) = daemon
        .ask(
            7,
            json!({"method":"session.head","params":{"personal":true}}),
        )
        .await;
    assert_eq!(forged["code"], "invalid_params", "{forged}");
    assert_eq!(daemon.head(7).await, MANAGED);
    let (_, away) = daemon
        .ask(11, json!({"method":"session.send","params":{}}))
        .await;
    assert_eq!(away["code"], "personal_app_away", "{away}");

    daemon.bind(12, "personal-only", Value::Null, false).await;
    daemon
        .bind(13, "managed-only", stamp(json!(true)), false)
        .await;
    assert_ne!(daemon.head(12).await, PERSONAL);
    assert_ne!(daemon.head(13).await, MANAGED);
    for channel in [12, 13] {
        let (ty, description) = daemon
            .ask(channel, json!({"method":"role.describe","params":{}}))
            .await;
        assert_eq!(ty, FrameType::Response, "{description}");
        assert_eq!(
            description["result"]["majors"][0]["version"],
            "llm-runner/v1"
        );
        for session in ["personal-only", "managed-only", PERSONAL, MANAGED] {
            assert!(!description.to_string().contains(session), "{description}");
        }
    }
    // The managed store has no such session, even on a compaction route. The personal
    // store has it, but there is no compaction item attached to this fixture chat.
    for (channel, scope, detail) in [
        (14, Value::Null, "session_not_held"),
        (15, stamp(json!(true)), "no_compaction_item"),
    ] {
        daemon.bind(channel, "personal-only", scope, true).await;
        let (ty, reply) = daemon
            .ask(
                channel,
                json!({"method":"session.applied_view","params":{}}),
            )
            .await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert!(reply["detail"].to_string().contains(detail), "{reply}");
    }
    let (_, managed_event) = daemon.ask(7, event_request()).await;
    assert_eq!(
        managed_event["code"], "event_not_visible",
        "{managed_event}"
    );
    let (_, personal_event) = daemon.ask(11, event_request()).await;
    assert_eq!(
        personal_event["code"], "invalid_request",
        "{personal_event}"
    );
    for body in [
        json!({"method":"session.list"}),
        json!({"method":"session.export"}),
    ] {
        assert_eq!(daemon.ask(11, body).await.0, FrameType::Error);
    }
    tokio::time::sleep(lasts).await;
    daemon.end().await;
}

/// The state of the earlier run's call. Both stores have to be closed cleanly.
fn stopped_call_state(root: &Path, reference: &str) -> String {
    // Inspect only after stop: opening and closing another SQLite connection in this
    // process could drop file locks that the runner's open connection still relies on.
    let db = rusqlite::Connection::open_with_flags(
        root.join("personal/personal.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let call_state: String = db.query_row(
            "SELECT state FROM harness_runner_tool_call WHERE session_ref=?1 AND call_key='old-call'",
            [reference], |row| row.get(0),
        ).unwrap();
    drop(db);
    for sidecar in ["store.high-water", "personal/store.high-water"] {
        let check: Value =
            serde_json::from_slice(&std::fs::read(root.join(sidecar)).unwrap()).unwrap();
        assert_eq!(check["state"], "closed", "{sidecar} was not closed on stop");
    }
    call_state
}
