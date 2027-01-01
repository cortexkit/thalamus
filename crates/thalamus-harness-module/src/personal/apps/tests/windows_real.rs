use super::*;
use crate::{
    personal::{Opened as Personal, SCOPE_CAPABILITY},
    runner_assembly::RunnerAssembly,
    wire::registration::Claims,
};
use http_body_util::{BodyExt, Full};
use hyper::{
    body::{Bytes, Incoming},
    service::service_fn,
    Method, Request, Response,
};
use hyper_util::{
    client::legacy::Client,
    rt::{TokioExecutor, TokioIo},
};
use std::{convert::Infallible, fs};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, connection_file, read_frame, write_frame};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    task::JoinSet,
};

const ASK: &str = "Answer with the personal Windows test phrase.";
const ANSWER: &str = "This reply came from the loopback model.";

struct Rig {
    _temp: tempfile::TempDir,
    _work: JoinSet<()>,
    personal: Personal,
    managed_clock: Arc<thalamus_high_water::HighWater>,
    home: PathBuf,
    project: PathBuf,
    config: PathBuf,
    store: PathBuf,
    module_data: PathBuf,
    model: String,
    profile: String,
    stepped: Arc<Mutex<Vec<String>>>,
    /// The lines the app wrote to its standard output.
    printed: Arc<std::sync::Mutex<Vec<String>>>,
}

impl Rig {
    async fn start(app: App) -> Self {
        let temp = tempfile::tempdir().unwrap();
        // The plugin's client takes a connection file only below the person's folder as Windows
        // spells it, and `%TEMP%` can have the short form (`RUNNER~1`).
        let root = fs::canonicalize(temp.path()).unwrap();
        let root = Path::new(root.to_str().unwrap().trim_start_matches(r"\\?\"));
        let home = root.join("person");
        let project = home.join("project");
        let config = home.join(match app {
            App::Pi => ".pi/agent",
            App::Opencode2 => ".config/opencode",
        });
        let store = match app {
            App::Pi => config.join("sessions"),
            App::Opencode2 => home.join(".local/share/opencode/opencode.db"),
        };
        let module_data = root.join("module");
        let managed_data = root.join("managed");
        let connection = home.join(".local/share/cortexkit/run/subc-connection.json");
        for folder in [
            project.as_path(),
            config.as_path(),
            module_data.as_path(),
            managed_data.as_path(),
            connection.parent().unwrap(),
        ] {
            fs::create_dir_all(folder).unwrap();
        }
        let consumer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let info = connection_file::ConnectionInfo {
            schema: 1,
            wire_version: Some(subc_protocol::PROTOCOL_VERSION),
            endpoints: vec![connection_file::Endpoint {
                host: "127.0.0.1".into(),
                port: consumer.local_addr().unwrap().port(),
            }],
            key: [43; 32].into(),
            daemon_id: [87; 16],
            pid: std::process::id(),
            daemon_ver: "0.53.0".into(),
        };
        connection_file::write_atomic(&connection, &info).unwrap();
        let personal = Personal::open(
            &module_data,
            connection,
            Default::default(),
            Default::default(),
        )
        .unwrap();
        // Admission checks that a native chat isn't already managed. The empty managed
        // runner must have its own store, or the second request would find the personal
        // runner's newly opened chat and mistake it for a managed chat.
        let (managed_store, managed_ledger, managed_clock) =
            crate::personal::store::open(&managed_data).unwrap();
        let managed = Runner::with_hosts(
            managed_store,
            managed_clock.clone(),
            managed_ledger,
            Default::default(),
            None,
        )
        .unwrap();
        personal
            .apps
            .tools
            .start(&personal.runner, &personal.ledger);
        let ensured = personal
            .apps
            .ensure_profile(json!({"harness":app.harness(),"config_dir":config,"store":store}))
            .unwrap();
        let profile = ensured["profile_id"].as_str().unwrap().to_owned();
        let (control, rx) = control();
        let stepped = Arc::new(Mutex::new(Vec::new()));
        let mut work = JoinSet::new();
        work.spawn(serve_control(control.clone(), rx));
        work.spawn(serve_consumers(
            consumer,
            info,
            personal.apps.clone(),
            managed,
            control,
            app,
            stepped.clone(),
        ));
        let model = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model_url = format!("http://{}/v1", model.local_addr().unwrap());
        work.spawn(serve_model(model));
        Self {
            _temp: temp,
            _work: work,
            personal,
            managed_clock,
            home,
            project,
            config,
            store,
            module_data,
            model: model_url,
            profile,
            stepped,
            printed: Arc::default(),
        }
    }

    fn host_environment(&self) -> impl Iterator<Item = (std::ffi::OsString, std::ffi::OsString)> {
        let system = ["PATH", "SystemRoot", "ComSpec", "PATHEXT", "ProgramFiles"]
            .into_iter()
            .filter_map(|name| Some((name.into(), std::env::var_os(name)?)));
        let isolated = [
            ("HOME", self.home.clone()),
            ("USERPROFILE", self.home.clone()),
            ("TEMP", self.home.clone()),
            ("TMP", self.home.clone()),
            ("APPDATA", self.home.join("AppData/Roaming")),
            ("LOCALAPPDATA", self.home.join("AppData/Local")),
            ("XDG_DATA_HOME", self.home.join(".local/share")),
            ("XDG_STATE_HOME", self.home.join(".local/state")),
            ("XDG_CACHE_HOME", self.home.join(".cache")),
        ]
        .into_iter()
        .map(|(name, path)| (name.into(), path.into_os_string()));
        system.chain(isolated)
    }

    fn plugin(&self, app: App) -> PathBuf {
        let entry = self.module_data.join("personal/app").join(app.harness());
        assert!(entry.join("index.ts").is_file());
        entry
    }

    async fn assert_rows(&self, app: App, id: &str, rows: &[(String, Value)]) {
        use crate::runner::host_journal::Standing;
        assert_eq!(
            rows.len(),
            2,
            "expected one human message and one model reply: {rows:?}"
        );
        assert!(rows[0].1.to_string().contains(ASK), "{rows:?}");
        assert!(rows[1].1.to_string().contains(ANSWER), "{rows:?}");
        let (profile, _) = Profile::by_id(self.personal.apps.db(), &self.profile)
            .unwrap()
            .unwrap();
        let session = session(&profile, id);
        let reference = crate::runner::route_session_ref(app.harness(), &session);
        assert!(
            self.stepped
                .lock()
                .await
                .iter()
                .any(|session| session == id),
            "the real plugin did not receive a step plan for this chat; {}",
            self.told()
        );
        // Ask the module to refresh the now-settled chat. Pi does not push a post-turn
        // invalidation, so its last reply may still be only in the journal.
        self.personal.apps.look(app.harness(), &session);
        let standing = tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let values = self.personal.runner.line_standing(&reference, rows);
                if matches!(
                    values.as_deref(),
                    Ok([Standing::Same(_), Standing::Same(_)])
                ) {
                    return values.unwrap();
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await;
        assert!(
            standing.is_ok(),
            "store rows did not reach the module: {:?}",
            self.personal.runner.line_standing(&reference, rows)
        );
    }

    /// What the app printed and what the plugin wrote into its own log.
    fn told(&self) -> String {
        let logs = self
            .home
            .join(".local/share/cortexkit/thalamus-harness/personal/logs");
        let logs = fs::read_dir(&logs).into_iter().flatten().flatten();
        let logs = logs.map(|log| fs::read_to_string(log.path()).unwrap_or_default());
        let printed = self.printed.lock().unwrap().join("\n");
        format!(
            "log: {}\nprinted: {printed}",
            logs.collect::<Vec<_>>().join("\n")
        )
    }

    fn close(self) {
        self.personal.high_water.close().unwrap();
        self.managed_clock.close().unwrap();
    }
}

fn control() -> (Arc<scopes::Connection>, tokio::sync::mpsc::Receiver<Frame>) {
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    let ack = serde_json::from_value(json!({
        "negotiated_ver":subc_protocol::PROTOCOL_VERSION,
        "subc_ops":["scope.sync","scope.apply"],"subc_capabilities":[SCOPE_CAPABILITY],
    }))
    .unwrap();
    (
        Arc::new(scopes::Connection::new(
            Arc::new(Claims::new_at(tx, 1 << 60)),
            &ack,
        )),
        rx,
    )
}

async fn serve_control(
    conn: Arc<scopes::Connection>,
    mut from: tokio::sync::mpsc::Receiver<Frame>,
) {
    while let Some(frame) = from.recv().await {
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        let requests = match body["op"].as_str().unwrap() {
            "scope.sync" => &body["scopes"],
            "scope.apply" => &body["upsert"],
            op => panic!("unexpected module control operation: {op}"),
        };
        let results: Vec<_> = requests.as_array().unwrap().iter()
            .map(|scope| json!({"ref":scope["ref"],"scope_epoch":scope["scope_epoch"],"outcome":"created"})).collect();
        let reply = Frame::build(
            FrameType::Response,
            Flags::new(false, Priority::Interactive, false),
            0,
            0,
            frame.header.corr,
            json!({"generation":body["generation"],"results":results})
                .to_string()
                .into_bytes(),
        )
        .unwrap();
        assert!(conn.receive(&reply));
    }
}

async fn serve_consumers(
    listener: TcpListener,
    info: connection_file::ConnectionInfo,
    apps: Arc<Apps>,
    managed: Arc<Runner>,
    control: Arc<scopes::Connection>,
    app: App,
    stepped: Arc<Mutex<Vec<String>>>,
) {
    let mut peers = JoinSet::new();
    loop {
        tokio::select! {
            result = listener.accept() => {
                let (peer, _) = result.unwrap();
                peers.spawn(serve_consumer(peer, info.clone(), apps.clone(), managed.clone(), control.clone(), app, stepped.clone()));
            }
            Some(result) = peers.join_next() => result.unwrap(),
        }
    }
}

async fn serve_consumer(
    mut peer: TcpStream,
    info: connection_file::ConnectionInfo,
    apps: Arc<Apps>,
    managed: Arc<Runner>,
    control: Arc<scopes::Connection>,
    app: App,
    stepped: Arc<Mutex<Vec<String>>>,
) {
    if authenticate_server(
        &mut peer,
        &info.key,
        &info.daemon_id,
        &info.daemon_ver,
        Duration::from_secs(60),
    )
    .await
    .is_err()
    {
        // Connection-file discovery first tests whether the endpoint accepts connections.
        return;
    }
    let route = Arc::new(AppRoute::new(
        app.harness().into(),
        "app".into(),
        Arc::new(NoNotices),
    ));
    while let Ok(Some(frame)) = read_frame(&mut peer).await {
        if frame.header.ty != FrameType::Request {
            continue;
        }
        let request: Value = serde_json::from_slice(&frame.body).unwrap();
        let mut ty = FrameType::Response;
        let result = if frame.header.channel == 0 {
            match request["op"].as_str().unwrap() {
                "server.describe" => {
                    json!({"op":"server.describe","protocol_ver":frame.header.ver,"subc_ops":["route.open","catalog.watch","catalog.list"],"capabilities":[],"connected_clients":1})
                }
                "catalog.watch" => {
                    ty = FrameType::StreamData;
                    json!({"op":"catalog.watch","generation":1})
                }
                "catalog.list" => {
                    json!({"op":"catalog.list","generation":1,"subc_ops":[],"modules":[]})
                }
                "route.open" => {
                    assert_eq!(request["target"]["module_id"], crate::MODULE_ID);
                    assert_eq!(request["identity"]["harness"], app.harness());
                    json!({"op":"route.open","route_channel":7,"route_epoch":1,"request_window":32,"watch_window":24})
                }
                "route.close" => break,
                op => panic!("unexpected daemon operation: {op}"),
            }
        } else {
            let method = request["method"].as_str().unwrap();
            let params = &request["params"];
            let answer = match method {
                "personal.attach" => apps.attach(&route, Some(&control), params.clone()).await,
                _ => {
                    apps.request(&route, Some(&control), &managed, method, params.clone())
                        .await
                }
            };
            match answer {
                Ok(answer) => {
                    if method == "personal.exchange" && params["path"] == "/own/step" {
                        stepped
                            .lock()
                            .await
                            .push(params["body"]["session_id"].as_str().unwrap().to_owned());
                    }
                    json!({"result":answer})
                }
                Err(error) => {
                    eprintln!(
                        "{method} {}: {} ({})",
                        params["path"], error.message, error.code
                    );
                    ty = FrameType::Error;
                    json!({"code":error.code,"message":error.message})
                }
            }
        };
        let reply = Frame::build_with_version(
            frame.header.ver,
            ty,
            Flags(0),
            frame.header.channel,
            frame.header.epoch,
            frame.header.corr,
            result.to_string().into_bytes(),
        )
        .unwrap();
        if write_frame(&mut peer, &reply).await.is_err() {
            break;
        }
    }
    route.closed();
}

async fn serve_model(listener: TcpListener) {
    let mut peers = JoinSet::new();
    loop {
        tokio::select! {
            result = listener.accept() => {
                let (peer, _) = result.unwrap();
                peers.spawn(async move {
                    let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(peer), service_fn(model_reply)).await;
                });
            }
            Some(result) = peers.join_next() => result.unwrap(),
        }
    }
}

async fn model_reply(request: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    assert_eq!(request.uri().path(), "/v1/chat/completions");
    let input: Value =
        serde_json::from_slice(&request.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let chunk = |delta, finish| json!({"id":"chatcmpl-fixture","object":"chat.completion.chunk","created":1,"model":input["model"],"choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
    let reply = if input["stream"] == true {
        let text = chunk(json!({"role":"assistant","content":ANSWER}), Value::Null);
        let end = chunk(json!({}), json!("stop"));
        (
            "text/event-stream",
            format!("data: {text}\n\ndata: {end}\n\ndata: [DONE]\n\n"),
        )
    } else {
        ("application/json", json!({"id":"chatcmpl-fixture","object":"chat.completion","created":1,"model":input["model"],"choices":[{"index":0,"message":{"role":"assistant","content":ANSWER},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":10,"total_tokens":22}}).to_string())
    };
    Ok(Response::builder()
        .header("content-type", reply.0)
        .body(Full::new(reply.1.into()))
        .unwrap())
}

async fn opencode_turn(binary: &Path) {
    use crate::claude_code::process::windows::spawn;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use thalamus_harness_opencode::host;

    let rig = Rig::start(App::Opencode2).await;
    fs::write(
        rig.config.join("opencode.json"),
        json!({
            "plugins":[rig.plugin(App::Opencode2)],
            "model":"probe/probe", "enabled_providers":["probe"],
            "provider":{"probe":{"npm":"@ai-sdk/openai-compatible","name":"Loopback",
                "options":{"baseURL":rig.model,"apiKey":"fixture"},
                "models":{"probe":{"name":"Stand-in","limit":{"context":32768,"output":1024}}}}},
            "compaction":{"auto":false}, "permission":"allow",
        })
        .to_string(),
    )
    .unwrap();
    let (host, stdin, stdout) = spawn(
        binary,
        host::served_arguments(0),
        &rig.project,
        rig.host_environment().chain([
            (host::PASSWORD_VARIABLE.into(), "personal-fixture".into()),
            (
                "OPENCODE_CONFIG_DIR".into(),
                rig.config.clone().into_os_string(),
            ),
            ("OPENCODE_DB".into(), rig.store.clone().into_os_string()),
            ("OPENCODE_DISABLE_AUTOUPDATE".into(), "true".into()),
            ("OPENCODE_DISABLE_MODELS_FETCH".into(), "true".into()),
            ("OPENCODE_DISABLE_PROJECT_CONFIG".into(), "true".into()),
        ]),
        |_| Ok(()),
    )
    .unwrap();
    drop(stdin);
    let mut lines = BufReader::new(stdout).lines();
    let url = loop {
        let line = lines
            .next_line()
            .await
            .unwrap()
            .expect("OpenCode exited before listening");
        if let Some(port) = line.strip_prefix("server listening on http://127.0.0.1:") {
            break format!("http://127.0.0.1:{port}");
        }
    };
    // Keep draining host logs while its server answers requests.
    let printed = rig.printed.clone();
    let drain = tokio::spawn(async move {
        while let Ok(Some(line)) = lines.next_line().await {
            printed.lock().unwrap().push(line);
        }
    });
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let auth = format!("Basic {}", STANDARD.encode("opencode:personal-fixture"));
    let request = |method, path: String, data: Value| {
        let request = Request::builder()
            .method(method)
            .uri(format!("{url}{path}"))
            .header("authorization", &auth)
            .header("content-type", "application/json")
            .body(Full::new(data.to_string().into()))
            .unwrap();
        let client = client.clone();
        async move {
            let response = client.request(request).await.unwrap();
            let status = response.status();
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            assert!(
                status.is_success(),
                "{path}: {status}, {}",
                String::from_utf8_lossy(&bytes)
            );
            serde_json::from_slice::<Value>(&bytes).unwrap_or_default()
        }
    };
    let session = request(
        Method::POST,
        "/api/session".into(),
        json!({"title":"Personal Windows turn","model":{"id":"probe","providerID":"probe"}}),
    )
    .await;
    let id = session["data"]["id"].as_str().unwrap();
    let path = format!("/api/session/{id}");
    request(Method::POST, format!("{path}/prompt"), json!({"text":ASK})).await;
    request(
        Method::POST,
        format!("/api/experimental/session/{id}/wait"),
        json!({}),
    )
    .await;
    let native = request(
        Method::GET,
        format!("{path}/message?order=asc&limit=200"),
        Value::Null,
    )
    .await;
    let rows: Vec<_> = native["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| matches!(row["type"].as_str(), Some("user" | "assistant")))
        .map(|row| (row["id"].as_str().unwrap().to_owned(), row.clone()))
        .collect();
    rig.assert_rows(App::Opencode2, id, &rows).await;
    host.end_job().await.unwrap();
    drain.await.unwrap();
    rig.close();
}

async fn pi_turn(binary: &Path) {
    use crate::claude_code::process::windows::spawn;
    use thalamus_harness_pi::content::Journal;

    let rig = Rig::start(App::Pi).await;
    fs::create_dir(&rig.store).unwrap();
    fs::write(
        rig.config.join("settings.json"),
        json!({
            "packages":[rig.plugin(App::Pi)], "defaultProvider":"probe", "defaultModel":"probe",
            "defaultThinkingLevel":"off", "compaction":{"enabled":false}, "retry":{"enabled":false},
        })
        .to_string(),
    )
    .unwrap();
    fs::write(rig.config.join("models.json"), json!({"providers":{"probe":{
        "baseUrl":rig.model,"api":"openai-completions","apiKey":"fixture",
        "models":[{"id":"probe","name":"Stand-in","contextWindow":32768,"maxTokens":1024,"input":["text"],
            "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0}}],
    }}}).to_string()).unwrap();
    let node = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|dir| dir.join("node.exe"))
        .find(|path| path.is_file())
        .expect("Node must be on PATH");
    let package = crate::pi_program::find::package(binary).unwrap();
    let (host, mut stdin, stdout) = spawn(
        &node,
        [
            package.entry.into_os_string(),
            "--mode".into(),
            "rpc".into(),
        ],
        &rig.project,
        rig.host_environment().chain([
            (
                "PI_CODING_AGENT_DIR".into(),
                rig.config.clone().into_os_string(),
            ),
            (
                "PI_CODING_AGENT_SESSION_DIR".into(),
                rig.store.clone().into_os_string(),
            ),
            ("PI_OFFLINE".into(), "1".into()),
            ("PI_SKIP_VERSION_CHECK".into(), "1".into()),
            ("PI_DISABLE_VERSION_CHECK".into(), "1".into()),
            ("PI_TELEMETRY".into(), "0".into()),
        ]),
        |_| Ok(()),
    )
    .unwrap();
    let mut lines = BufReader::new(stdout).lines();
    // Pi only writes its initial journal on the first completed reply. The second prompt
    // exercises the plugin asking the module to plan a turn using that on-disk chat.
    for (id, message) in [("seed", "Start a journal for this chat."), ("turn", ASK)] {
        let prompt = json!({"id":id,"type":"prompt","message":message});
        stdin
            .write_all(format!("{prompt}\n").as_bytes())
            .await
            .unwrap();
        stdin.flush().await.unwrap();
        let mut accepted = false;
        loop {
            let line = lines
                .next_line()
                .await
                .unwrap()
                .expect("Pi exited before its turn finished");
            let Ok(event) = serde_json::from_str::<Value>(&line) else {
                rig.printed.lock().unwrap().push(line);
                continue;
            };
            if event["id"] == id {
                assert_eq!(event["success"], true, "{event}");
                accepted = true;
            }
            if accepted && matches!(event["type"].as_str(), Some("agent_end" | "agent_settled")) {
                break;
            }
        }
    }
    stdin
        .write_all(b"{\"id\":\"state\",\"type\":\"get_state\"}\n")
        .await
        .unwrap();
    stdin.flush().await.unwrap();
    let file = loop {
        let line = lines
            .next_line()
            .await
            .unwrap()
            .expect("Pi exited before confirming its journal");
        let Ok(state) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if state["id"] == "state" {
            break PathBuf::from(state["data"]["sessionFile"].as_str().unwrap());
        }
    };
    let header = thalamus_harness_pi::session_file::read_header(&file).unwrap();
    let id = header["id"].as_str().unwrap();
    let mut journal = Journal::new(&file, id);
    journal.start_intake().unwrap();
    let mut rows: Vec<_> = journal
        .intake_after(None, 40, 1 << 20)
        .unwrap()
        .unwrap()
        .entries
        .iter()
        .filter(|entry| {
            matches!(
                entry.entry["message"]["role"].as_str(),
                Some("user" | "assistant")
            )
        })
        .map(|entry| crate::pi_head::standing_row(entry).unwrap())
        .collect();
    assert_eq!(rows.len(), 4, "{rows:?}");
    rig.assert_rows(App::Pi, id, &rows.split_off(2)).await;
    drop(stdin);
    host.end_job().await.unwrap();
    rig.close();
}

fn pinned(variable: &str) -> PathBuf {
    std::env::var_os(variable)
        .unwrap_or_else(|| panic!("stage the real program and set {variable}"))
        .into()
}

#[tokio::test]
#[ignore = "needs native OpenCode 2.6.7 in THALAMUS_OPENCODE2_BIN"]
async fn real_personal_windows_opencode_2_6_7_turn_matches_its_store() {
    tokio::time::timeout(
        Duration::from_secs(90),
        opencode_turn(&pinned("THALAMUS_OPENCODE2_BIN")),
    )
    .await
    .expect("OpenCode 2.6.7 did not complete the personal turn");
}

#[tokio::test]
#[ignore = "needs native OpenCode 2.7.0 in THALAMUS_OPENCODE2_COMPARE_BIN"]
async fn real_personal_windows_opencode_2_7_0_turn_matches_its_store() {
    tokio::time::timeout(
        Duration::from_secs(90),
        opencode_turn(&pinned("THALAMUS_OPENCODE2_COMPARE_BIN")),
    )
    .await
    .expect("OpenCode 2.7.0 did not complete the personal turn");
}

#[tokio::test]
#[ignore = "needs native Pi 1.12.0 in PI_BIN and a supported Node"]
async fn real_personal_windows_pi_1_12_0_turn_matches_its_store() {
    tokio::time::timeout(Duration::from_secs(90), pi_turn(&pinned("PI_BIN")))
        .await
        .expect("Pi 1.12.0 did not complete the personal turn");
}
