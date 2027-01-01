use super::*;
use crate::RunnerAssembly;
use crate::{
    opencode2::{Config, Opencode2Host, Running},
    runner::{
        host::Host,
        stand_in::{FakeProvider, ProviderHandle},
        test_providers,
    },
};
use std::{collections::BTreeMap, fs, net::TcpListener, path::PathBuf, sync::Arc};

#[cfg(target_os = "linux")]
mod both_programs;
#[cfg(target_os = "linux")]
mod converted;
#[cfg(target_os = "linux")]
mod from_opencode1;
#[cfg(target_os = "linux")]
mod installed;
#[cfg(target_os = "linux")]
mod interrupted;
#[cfg(target_os = "linux")]
mod marked;
#[cfg(target_os = "linux")]
mod new_place;

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jA1sAAAAASUVORK5CYII=";
const CREATED_MS: u64 = 1_780_000_000_000;
const MARKER_KEY: &str = "io.cortexkit.thalamus.import_id";

struct SourceServer {
    child: process::Child,
    port: u16,
    password: String,
}

impl SourceServer {
    async fn start(
        binary: &Path,
        data: &Path,
        work: &Path,
        inline: bool,
        providers: &Value,
    ) -> Self {
        let version = process::Command::new(binary)
            .arg("--version")
            .output()
            .unwrap();
        assert!(version.status.success());
        // The source writes the chat as a 0.49 user's OpenCode would: any release import accepts.
        let written = thalamus_harness_opencode::host::parse_version_output(
            std::str::from_utf8(&version.stdout).unwrap(),
        )
        .unwrap();
        assert!(
            crate::runner::import::list::classify_opencode2(Some(&written)).is_ok(),
            "the source writer {written} isn't a release import accepts"
        );
        let config_path = data.join("source.json");
        let mut config = providers.clone();
        if inline {
            config["experimental"] = json!({"part_rows":false});
        }
        fs::write(&config_path, config.to_string()).unwrap();
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let log = data.join("source.log");
        let password = uuid::Uuid::new_v4().to_string();
        fs::create_dir(data.join("tmp")).unwrap();
        let child = process::Command::new(binary)
            .args([
                "serve",
                "--hostname",
                "127.0.0.1",
                "--port",
                &port.to_string(),
            ])
            .current_dir(work)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", data.join("home"))
            .env("XDG_DATA_HOME", data)
            .env("XDG_CONFIG_HOME", data.join("config"))
            .env("XDG_STATE_HOME", data.join("state"))
            .env("XDG_CACHE_HOME", data.join("cache"))
            .env("OPENCODE_CONFIG", config_path)
            .env("OPENCODE_PASSWORD", &password)
            .env("OPENCODE_DISABLE_AUTOUPDATE", "true")
            .env("OPENCODE_DISABLE_MODELS_FETCH", "true")
            .env("TMPDIR", data.join("tmp"))
            .stdout(process::Stdio::null())
            .stderr(fs::File::create(&log).unwrap())
            .spawn()
            .unwrap();
        let server = Self {
            child,
            port,
            password,
        };
        tokio::time::timeout(Duration::from_secs(15), async {
            while !server
                .curl("GET", "/api/session", None)
                .is_some_and(|reply| reply["data"].is_array())
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("source did not start: {}", fs::read_to_string(log).unwrap()));
        server
    }

    fn curl(&self, method: &str, path: &str, body: Option<&Value>) -> Option<Value> {
        let mut command = process::Command::new("curl");
        command.args([
            "--silent",
            "--max-time",
            "3",
            "--user",
            &format!("opencode:{}", self.password),
            "-X",
            method,
            "-H",
            "content-type: application/json",
        ]);
        if let Some(body) = body {
            command.args(["--data-binary", &body.to_string()]);
        }
        let output = command
            .arg(format!("http://127.0.0.1:{}{path}", self.port))
            .output()
            .unwrap();
        output.status.success().then(|| {
            serde_json::from_slice(&output.stdout).unwrap_or_else(|_| {
                panic!(
                    "{method} {path}: {}",
                    String::from_utf8_lossy(&output.stdout)
                )
            })
        })
    }

    fn seed(&self, folder: &Path, id: &str, messages: Vec<Value>) {
        let mut info = self
            .curl(
                "POST",
                "/api/session",
                Some(&json!({"location":{"directory":folder},"model":native_model()})),
            )
            .unwrap()["data"]
            .clone();
        info["id"] = json!(id);
        info["agent"] = json!("build");
        info["metadata"] = json!({ (MARKER_KEY): "existing", "nested": {"kept": [true, 2]} });
        let imported = self
            .curl(
                "POST",
                "/api/experimental/session/import",
                Some(&json!({"info":info,"messages":messages,"location":{"directory":folder}})),
            )
            .unwrap();
        assert_eq!(imported["data"]["id"], id, "{imported}");
        assert_eq!(self.messages(id), messages);
    }

    fn messages(&self, id: &str) -> Vec<Value> {
        self.curl(
            "GET",
            &format!("/api/session/{id}/message?order=asc&limit=50"),
            None,
        )
        .unwrap()["data"]
            .as_array()
            .unwrap()
            .clone()
    }

    async fn write_turn(&self, session: &str) -> (String, Vec<Value>) {
        self.write_prompt(session, "THINK_USAGE", None).await
    }

    async fn write_prompt(
        &self,
        session: &str,
        prompt: &str,
        files: Option<Value>,
    ) -> (String, Vec<Value>) {
        let mid = crate::opencode2::message_id();
        let mut body = json!({"id":mid,"text":prompt,"delivery":"queue"});
        if let Some(files) = files {
            body["files"] = files;
        }
        let accepted = self
            .curl(
                "POST",
                &format!("/api/session/{session}/prompt"),
                Some(&body),
            )
            .unwrap();
        let rows = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let rows = self.messages(session);
                if rows.last().is_some_and(|row| row["type"] == "idle") {
                    return rows;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "source turn did not end: {accepted}; {}",
                json!(self.messages(session))
            )
        });
        (mid, rows)
    }
}

impl Drop for SourceServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Rig {
    root: tempfile::TempDir,
    config: Config,
    model: Model,
    mc: Arc<Mc>,
    provider: Arc<FakeProvider>,
}

impl Rig {
    fn new(binary: PathBuf) -> Self {
        let model = Model::start("opencode");
        let plugin = Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module"
        ))
        .join("../../opencode2-plugin/thalamus");
        let config = Config {
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable: binary,
            plugin,
            loader: None,
            hosts: Default::default(),
            providers: json!({"model":"probe/probe","enabled_providers":["probe"],"provider":{"probe":{
                "npm":"@ai-sdk/openai-compatible","name":"Loopback", "options":{
                    "baseURL":format!("http://127.0.0.1:{}/v1", model.port),"apiKey":"test"},
                "models":{"probe":{"name":"Probe","limit":{"context":32768,"output":1024}}}
            }}}),
        };
        Self {
            root: tempfile::tempdir().unwrap(),
            config,
            model,
            mc: Arc::new(Mc::default()),
            provider: FakeProvider::with_modules(&["prefrontal-core", "magic-context", "aft"]),
        }
    }

    async fn open(&self) -> (Arc<Runner>, Running) {
        let root = self.root.path();
        let (store, ledger) = crate::tests::open(&root.join("store.db"));
        let host = Arc::new(Opencode2Host::new(
            ledger.clone(),
            self.config.clone(),
            root,
        ));
        host.set_generation(store.epoch().max(1));
        host.set_secrets(crate::module_secrets::Secrets::stand_in());
        let runner = Runner::with_hosts(
            store.clone(),
            crate::high_water::test_handle(&store),
            ledger,
            BTreeMap::from([("opencode2".into(), host.clone() as Arc<dyn Host>)]),
            Some(Arc::new(ProviderHandle(self.provider.clone()))),
        )
        .unwrap();
        runner.set_harness_move_root(root.to_owned());
        test_providers::attach_to_runner(&runner, &store, &self.mc);
        let running = crate::opencode2::start(&runner, host.clone())
            .await
            .unwrap();
        host.start_server().await.unwrap();
        // As in a module: a chat whose server was still starting is recovered by the watcher.
        runner.spawn_watcher();
        (runner, running)
    }
}

fn native_model() -> Value {
    json!({"id":"probe","providerID":"probe","variant":"default"})
}

fn fixture(mids: &[String]) -> Vec<Value> {
    let ms = CREATED_MS;
    let model = native_model();
    let row = |index: usize, mut body: Value| {
        body["id"] = json!(mids[index]);
        body["time"]["created"] = json!(ms + index as u64);
        body
    };
    let tokens = json!({"input":30,"output":5,"reasoning":0,"cache":{"read":0,"write":0}});
    vec![
        row(
            0,
            json!({"type":"compaction","status":"completed","reason":"manual","model":model,"summary":"Source summary."}),
        ),
        row(1, json!({"type":"user","text":"ORIGINAL_QUESTION"})),
        row(
            2,
            json!({"type":"assistant","agent":"build","model":model,"content":[
            {"type":"reasoning","text":"ORIGINAL_REASONING","native":{"reasoningField":"reasoning_content"}},
            {"type":"text","text":""},{"type":"text","text":"ORIGINAL_ANSWER"},
        ],"time":{"completed":ms+2},"finish":"stop","cost":0,"tokens":tokens}),
        ),
        row(
            3,
            json!({"type":"model-switched","model":model,
            "previous":{"id":"probe","providerID":"probe","variant":"low"}}),
        ),
        row(
            4,
            json!({"type":"user","text":"RICH_QUESTION","skills":[{"id":"fixture","name":"fixture","text":"IMPORTED_SKILL"}],
            "files":[{"mime":"image/png","name":"tiny.png","data":PNG,"source":{"type":"inline"}}]}),
        ),
        row(
            5,
            json!({"type":"assistant","agent":"build","model":model,"content":[
            {"type":"text","text":"KEPT_BEFORE_CALL"},
            {"type":"tool","id":"call_imported_unrun","name":"read","executed":false,
                "state":{"status":"streaming","input":"{}"},"time":{"created":ms+5}},
            {"type":"text","text":"KEPT_AFTER_CALL"},
            {"type":"tool","id":"call_imported_done","name":"read","executed":false,
                "state":{"status":"completed","input":{"path":"tiny.png"},"content":[{"type":"text","text":"IMPORTED_RESULT"}],"metadata":{}},
                "time":{"created":ms+5,"ran":ms+5,"completed":ms+5}},
        ],"time":{"completed":ms+5},"error":{"type":"aborted","message":"Source turn was interrupted"},"cost":0,"tokens":tokens}),
        ),
        row(6, json!({"type":"user","text":"ORIGINAL_TAIL"})),
    ]
}

async fn scenario(source: &Path, inline: bool) {
    let writer = fs::canonicalize(std::env::var_os("THALAMUS_OPENCODE2_COMPARE_BIN").expect(
        "set THALAMUS_OPENCODE2_COMPARE_BIN to the source writer (OpenCode 2.4.x through 2.7.x)",
    ))
    .unwrap();
    let target = fs::canonicalize(
        std::env::var_os("THALAMUS_OPENCODE2_BIN")
            .expect("set THALAMUS_OPENCODE2_BIN to the target OpenCode server"),
    )
    .unwrap();
    let rig = Rig::new(target);
    let folder = rig.root.path().join("project");
    fs::create_dir(&folder).unwrap();
    let source_server =
        SourceServer::start(&writer, source, &folder, inline, &rig.config.providers).await;
    let (mut runner, mut running) = rig.open().await;
    for (case, mut cut) in if inline {
        vec![(1, 0)]
    } else {
        vec![(1, 0), (3, 6), (4, 0), (2, 2)]
    } {
        let native = format!("ses_{case:032x}");
        let mids: Vec<_> = (0..7)
            .map(|row| {
                format!(
                    "msg_{:012x}IMPORT{case:04}{row:04}",
                    (CREATED_MS + row) * 4096
                )
            })
            .collect();
        let mut rows = vec![
            Row {
                mid: &mids[1],
                numbered: &[(0, "ORIGINAL_QUESTION")],
            },
            Row {
                mid: &mids[2],
                numbered: &[(1, "ORIGINAL_ANSWER")],
            },
            Row {
                mid: &mids[3],
                numbered: &[],
            },
            Row {
                mid: &mids[4],
                numbered: &[(0, "IMPORTED_SKILL"), (1, "RICH_QUESTION")],
            },
            Row {
                mid: &mids[5],
                // The completed call's tag is shown on its result; the result takes none of its own.
                numbered: &[
                    (0, "KEPT_BEFORE_CALL"),
                    (2, "KEPT_AFTER_CALL"),
                    (3, "IMPORTED_RESULT"),
                ],
            },
            Row {
                mid: &mids[6],
                numbered: &[(0, "ORIGINAL_TAIL")],
            },
        ];
        let empty = case == 4;
        let messages = if empty { vec![] } else { fixture(&mids) };
        source_server.seed(&folder, &native, messages);
        // The native import API writes fixture control rows, but uses inline storage itself.
        // A terminal-style turn makes stock OpenCode write a multi-part reply to SQLite.
        let (source_prompt, source_messages) = if empty {
            (String::new(), source_server.messages(&native))
        } else {
            source_server.write_turn(&native).await
        };
        let mut split_mid = None;
        if !empty {
            let prompt = source_messages
                .iter()
                .position(|row| row["id"] == source_prompt)
                .unwrap();
            let reply = &source_messages[prompt + 1];
            assert_eq!(reply["type"], "assistant", "{source_messages:?}");
            assert_eq!(reply["content"][0]["type"], "reasoning", "{reply}");
            assert_eq!(
                reply["content"][1]["text"], "Thought it through.",
                "{reply}"
            );
            split_mid = reply["id"].as_str();
            rows.extend([
                Row {
                    mid: &source_prompt,
                    numbered: &[(0, "THINK_USAGE")],
                },
                Row {
                    mid: split_mid.unwrap(),
                    numbered: &[(1, "Thought it through.")],
                },
            ]);
        }
        if case == 3 {
            cut = rows.len();
        }
        let db = crate::host_db::open_readonly(&source.join("opencode/opencode.db")).unwrap();
        let parts: i64 = db
            .read(|conn| {
                Ok(conn.query_row(
                    "SELECT count(*) FROM session_part WHERE session_id=?1 AND message_id=?2",
                    rusqlite::params![native, split_mid],
                    |row| row.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(parts, if inline || empty { 0 } else { 2 });
        drop(db);

        let chat = Chat::install(
            &runner,
            &folder,
            "opencode2",
            &native,
            if empty { &[] } else { &rows },
            if empty { 0 } else { 7 },
        )
        .await;
        let client = running.host().running_client().await.unwrap();
        let info = client.session(&native).await.unwrap().unwrap();
        assert_eq!(info["id"], native);
        assert_eq!(info["metadata"][MARKER_KEY], "existing");
        assert_eq!(info["metadata"]["nested"], json!({"kept": [true, 2]}));
        let marker_key = format!("{MARKER_KEY}.1");
        let marker = info["metadata"][&marker_key].as_str().unwrap();
        assert_eq!(
            uuid::Uuid::parse_str(marker).unwrap().get_version(),
            Some(uuid::Version::Random)
        );
        let (landed, _) = client.messages(&native, "asc", None, 50).await.unwrap();
        assert_eq!(
            landed, source_messages,
            "all native messages, including their ordered content"
        );
        drop(client);

        let drop = (case == 2).then_some((mids[4].as_str(), "text"));
        let dropped = drop.map(|_| "RICH_QUESTION");
        chat.start(&runner, &rig.mc, cut, drop).await;
        if case == 3 {
            (runner, running) = reopen(&rig, runner, running).await;
            let client = running.host().running_client().await.unwrap();
            let reopened = client.session(&native).await.unwrap().unwrap();
            assert_eq!(reopened["metadata"][&marker_key], marker);
        }
        let first = chat.turn(&runner, &rig.model, "FIRST_AFTER_IMPORT").await;
        assert!(!first.contains(marker));
        chat.assert_first_request(&first, cut, dropped, "FIRST_AFTER_IMPORT");
        assert!(!first.contains("call_imported_unrun"), "{first}");
        chat.assert_indexed(&runner, cut.saturating_sub(1), chat.rows.len());
        if case == 2 {
            chat.fill_prefix(&runner, cut).await;
        }
        if case == 1 && !inline {
            (runner, running) = reopen(&rig, runner, running).await;
            let second = chat.turn(&runner, &rig.model, "SECOND_AFTER_IMPORT").await;
            chat.assert_request(&second, 0, None, "SECOND_AFTER_IMPORT", chat.highest + 3);
        }
    }
    running.shutdown().await;
}

async fn reopen(rig: &Rig, runner: Arc<Runner>, running: Running) -> (Arc<Runner>, Running) {
    running.shutdown().await;
    drop((running, runner));
    crate::tests::await_lease(&rig.root.path().join("store.db"), Duration::from_secs(10));
    let (runner, running) = rig.open().await;
    runner.background_recovery().await;
    (runner, running)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the source writer (OpenCode 2.4.x or 2.5.x) in THALAMUS_OPENCODE2_COMPARE_BIN, the target in THALAMUS_OPENCODE2_BIN and the holder image"]
async fn real_opencode2_imports_stock_parts_and_applies_views() {
    if let Some(source) = isolated("runner::import::tests_real::opencode2::real_opencode2_imports_stock_parts_and_applies_views", "XDG_DATA_HOME") {
        scenario(&source, false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the source writer (OpenCode 2.4.x or 2.5.x) in THALAMUS_OPENCODE2_COMPARE_BIN, the target in THALAMUS_OPENCODE2_BIN and the holder image"]
async fn real_opencode2_imports_inline_parts_unchanged() {
    if let Some(source) = isolated(
        "runner::import::tests_real::opencode2::real_opencode2_imports_inline_parts_unchanged",
        "XDG_DATA_HOME",
    ) {
        scenario(&source, true).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.6.0 through 2.6.7 or 2.7.0 in THALAMUS_OPENCODE2_BIN and the holder image"]
async fn real_opencode2_260_import_replays_signed_thinking_and_names_blob_refusal() {
    let Some(source) = isolated("runner::import::tests_real::opencode2::real_opencode2_260_import_replays_signed_thinking_and_names_blob_refusal", "XDG_DATA_HOME") else { return };
    let binary = fs::canonicalize(std::env::var_os("THALAMUS_OPENCODE2_BIN").unwrap()).unwrap();
    let output = std::process::Command::new(&binary)
        .arg("--version")
        .output()
        .unwrap();
    let writer = thalamus_harness_opencode::host::parse_version_output(
        std::str::from_utf8(&output.stdout).unwrap(),
    )
    .unwrap();
    assert!(
        matches!(
            writer.as_str(),
            "2.6.0" | "2.6.1" | "2.6.2" | "2.6.3" | "2.6.4" | "2.6.5" | "2.6.6" | "2.6.7" | "2.7.0"
        ),
        "got OpenCode {writer}"
    );
    let mut rig = Rig::new(binary.clone());
    rig.config.providers["provider"]["probe"]["npm"] = json!("@ai-sdk/anthropic");
    let folder = rig.root.path().join("project");
    fs::create_dir(&folder).unwrap();
    let clean = "ses_signed_source";
    let with_blob = "ses_blob_source";
    let mut providers = rig.config.providers.clone();
    providers["experimental"] = json!({"media_blob":true});
    let source_server = SourceServer::start(&binary, &source, &folder, false, &providers).await;
    source_server.seed(&folder, clean, vec![]);
    source_server.seed(&folder, with_blob, vec![]);
    let (asked, source_rows) = source_server
        .write_prompt(clean, "THINK_SIGNED:PORTABLE", None)
        .await;
    let reply = source_rows
        .iter()
        .find(|r| r["type"] == "assistant")
        .unwrap();
    let mid = reply["id"].as_str().unwrap();
    assert!(reply.to_string().contains("SIG_PORTABLE"), "{reply}");
    // The prompt endpoint decodes uploaded images; use a complete one-pixel PNG.
    let paste = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";
    let (blob_mid, _) = source_server
        .write_prompt(
            with_blob,
            "Keep the image",
            Some(json!([{
                "mime":"image/png","name":"tiny.png","uri":format!("data:image/png;base64,{paste}")
            }])),
        )
        .await;
    drop(source_server);
    // The local fixture has no sign-in packages. Add the source-store binding to the
    // real reply after stopping the writer so the receiver must remove it to replay.
    let db = rusqlite::Connection::open(source.join("opencode/opencode.db")).unwrap();
    let refs: i64 = db
        .query_row(
            "SELECT count(*) FROM blob_ref_v2 WHERE session_id=?1",
            [with_blob],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(refs, 1);
    assert_eq!(db.execute("UPDATE session_message SET data=json_set(data,'$.credentialID','cred_source_fixture') WHERE id=?1", [mid]).unwrap(), 1);
    drop(db);

    let (runner, running) = rig.open().await;
    let listed = management(
        &runner,
        "magic-context",
        app::LIST_SOURCES,
        json!({"harness":"opencode2"}),
    )
    .await;
    let rejected = listed["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["session"] == with_blob)
        .unwrap();
    assert_eq!(
        rejected["unsupported"],
        json!({"code":"opencode_media_blob","entry":blob_mid})
    );
    let rows = [
        Row {
            mid: &asked,
            numbered: &[(0, "THINK_SIGNED:PORTABLE")],
        },
        Row {
            mid,
            numbered: &[(1, "Said PORTABLE")],
        },
    ];
    let (chat, _) = Chat::install_with(&runner, &folder, "opencode2", clean, &rows, 2, |session| {
        assert_eq!(session["writer_version"], writer.as_str())
    })
    .await;
    let client = running.host().running_client().await.unwrap();
    let (landed, _) = client.messages(clean, "asc", None, 10).await.unwrap();
    let landed = landed.iter().find(|r| r["id"] == mid).unwrap();
    assert!(landed.get("credentialID").is_none());
    chat.start(&runner, &rig.mc, 0, None).await;
    let sent = chat.turn(&runner, &rig.model, "AFTER_SIGNED_IMPORT").await;
    assert!(sent.contains("SIG_PORTABLE"), "{sent}");
    running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.6.7 in THALAMUS_OPENCODE2_BIN and THALAMUS_TEST_HOLDER_IMAGE"]
async fn real_opencode2_reimports_a_deleted_chat_under_a_new_session_id() {
    let Some(source) = isolated("runner::import::tests_real::opencode2::real_opencode2_reimports_a_deleted_chat_under_a_new_session_id", "XDG_DATA_HOME") else { return };
    let binary = fs::canonicalize(std::env::var_os("THALAMUS_OPENCODE2_BIN").unwrap()).unwrap();
    let rig = Rig::new(binary.clone());
    let folder = rig.root.path().join("project");
    fs::create_dir(&folder).unwrap();
    let native = "ses_delete_and_import_again";
    let source_server =
        SourceServer::start(&binary, &source, &folder, false, &rig.config.providers).await;
    source_server.seed(&folder, native, vec![]);
    let (asked, source_rows) = source_server.write_turn(native).await;
    let answer = source_rows
        .iter()
        .find(|row| row["type"] == "assistant")
        .unwrap()["id"]
        .as_str()
        .unwrap();
    drop(source_server);
    let rows = [
        Row {
            mid: &asked,
            numbered: &[(0, "THINK_USAGE")],
        },
        Row {
            mid: answer,
            numbered: &[(1, "Thought it through.")],
        },
    ];
    let (runner, running) = rig.open().await;
    let (first, original_list) =
        Chat::install_with(&runner, &folder, "opencode2", native, &rows, 2, |_| {}).await;
    assert_eq!(first.binding.identity.session, native);
    assert_eq!(
        call(&runner, &first.binding, "session.release", json!({})).await,
        json!({"state":"released"})
    );
    let client = running.host().running_client().await.unwrap();
    assert!(client.session(native).await.unwrap().is_none());
    let listed = management(
        &runner,
        "magic-context",
        app::LIST_SOURCES,
        json!({"harness":"opencode2"}),
    )
    .await;
    let source_row = listed["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["session"] == native)
        .unwrap();
    assert_eq!(source_row["installed"], Value::Null);

    let mut params = json!({"request_key":"again-prepare", "import_id":"real-host-import",
        "tag_floor":FLOOR,"source":{"harness":"opencode2","session":native}});
    let ready = management(&runner, "prefrontal-core", app::PREPARE, params.clone()).await;
    params["request_key"] = json!("again-install");
    params["prepare_id"] = ready["prepared"]["prepare_id"].clone();
    let second = management(&runner, "prefrontal-core", app::INSTALL, params.clone()).await;
    let installed = &second["installed"];
    let destination = installed["session_id_new"].as_str().unwrap();
    assert_ne!(destination, native);
    assert_ne!(installed["session_ref_new"], first.reference);
    assert_eq!(
        management(&runner, "prefrontal-core", app::INSTALL, params).await,
        second
    );
    assert_eq!(list_page(&runner, &installed["list"]).await, original_list);
    let (landed, _) = client.messages(destination, "asc", None, 10).await.unwrap();
    // OpenCode stores the end of a turn as a row of its own, which comes along.
    assert_eq!(
        landed
            .iter()
            .filter(|row| row["type"] != "idle")
            .map(|row| row["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [&asked, answer]
    );
    assert!(
        landed.iter().find(|row| row["id"] == answer).unwrap()["content"]
            .to_string()
            .contains("Thought it through.")
    );
    running.shutdown().await;
}
