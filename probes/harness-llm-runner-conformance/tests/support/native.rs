use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner_conformance::{AttributionFixture, Reply, RunnerRoute};
use rusqlite::{Connection, OpenFlags};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

fn error(e: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(e.to_string())
}
/// The session a kit session's route is bound to. The adopt cases start their sessions
/// the way a person's own OpenCode does, and a head's route is bound to its native
/// OpenCode session id, which OpenCode requires to start with `ses`. Those sessions are
/// bound as `ses_<kit name>`; every other session keeps the kit's name.
pub fn bound_name(session: &str) -> String {
    if session.starts_with("cf-adopt-") {
        format!("ses_{session}")
    } else {
        session.to_owned()
    }
}

pub fn session(root: &Path, name: &str) -> Result<Value, HarnessError> {
    let name = bound_name(name);
    let binding = thalamus_harness_module::runner::Binding {
        identity: subc_protocol::BindIdentity::new("opencode", &name),
        principal: None,
        stamp: None,
        role_versions: None,
    };
    let conn = Connection::open_with_flags(
        root.join("data/cortexkit/thalamus-harness/store.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .map_err(error)?;
    let record: String = conn
        .query_row(
            "SELECT record FROM harness_runner_session WHERE session_ref=?1",
            [binding.session_ref().map_err(|r| error(r.message))?],
            |r| r.get(0),
        )
        .map_err(error)?;
    serde_json::from_str(&record).map_err(error)
}
pub async fn install_unattributed(
    root: &Path,
    name: &str,
) -> Result<AttributionFixture, HarnessError> {
    let api = HostApi::open(root, name)?;
    append_unattributed(&api).await
}

async fn append_unattributed(api: &HostApi) -> Result<AttributionFixture, HarnessError> {
    let before = api.request("GET", "message", "").await?;
    let before = before
        .as_array()
        .ok_or_else(|| error("native messages are not an array"))?;
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(error)?
        .as_nanos();
    let marker = format!("UNATTRIBUTED_NATIVE_IMPORT_{unique}");
    // noReply writes a native user message and emits its normal update events,
    // but returns before the model loop. No runner send receipt owns this message.
    let body = json!({"noReply":true,"parts":[{"type":"text","text":marker}]}).to_string();
    let written = api.request("POST", "message", &body).await?;
    let after = api.request("GET", "message", "").await?;
    let after = after
        .as_array()
        .ok_or_else(|| error("native messages are not an array"))?;
    // Ordinals count from 1, and this fixture's session holds no compaction pair, so the
    // new message is entry `before.len() + 1`.
    let ordinal = before.len() as u64 + 1;
    if after.len() != before.len() + 1
        || after[before.len()]["info"]["id"] != written["info"]["id"]
        || written["parts"][0]["text"] != marker
    {
        return Err(error(
            "native noReply message did not append exactly one marker message",
        ));
    }
    Ok(AttributionFixture::Installed { ordinal, marker })
}

struct HostApi {
    project: PathBuf,
    native: String,
    port: u16,
    authorization: String,
}

fn host_state_directory(module_root: &Path, launch: &str) -> Result<PathBuf, HarnessError> {
    // The manager creates runner workers at opencode-sessions/<launch>. Existing
    // sessions can retain <module_root>/<launch>; their native paths are not moved.
    let worker = module_root.join("opencode-sessions").join(launch);
    let directory = if worker.try_exists().map_err(error)? {
        worker
    } else {
        module_root.join(launch)
    };
    directory.canonicalize().map_err(|cause| {
        error(format!(
            "private host state {}: {cause}",
            directory.display()
        ))
    })
}

#[test]
fn native_hooks_find_worker_state_under_the_managers_billing_root() {
    let root = tempfile::tempdir().unwrap();
    let module_root = root.path().join("data/cortexkit/thalamus-harness");
    let worker = module_root.join("opencode-sessions/launch-worker");
    let head = module_root.join("launch-head-ses_native");
    std::fs::create_dir_all(&worker).unwrap();
    std::fs::create_dir_all(&head).unwrap();
    assert!(!module_root.join("launch-worker").exists());
    assert_eq!(
        host_state_directory(&module_root, "launch-worker").unwrap(),
        worker.canonicalize().unwrap()
    );
    assert_eq!(
        host_state_directory(&module_root, "launch-head-ses_native").unwrap(),
        head.canonicalize().unwrap()
    );
    let missing = host_state_directory(&module_root, "launch-missing").unwrap_err();
    assert!(missing.message.contains("private host state"));
    assert!(missing.message.contains("launch-missing"));
}

fn inventory_host(
    module_root: &Path,
    state_dir: &Path,
) -> Result<thalamus_harness_opencode::host::HostRecord, HarnessError> {
    let inventory = module_root.join("hosts");
    let mut candidates = Vec::new();
    for entry in std::fs::read_dir(&inventory).map_err(|cause| {
        error(format!(
            "private host inventory {}: {cause}",
            inventory.display()
        ))
    })? {
        let entry = entry.map_err(error)?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !entry.file_type().map_err(error)?.is_file()
            || !name.starts_with("opencode-host-")
            || !name.ends_with(".json")
        {
            continue;
        }
        let path = entry.path();
        let host: thalamus_harness_opencode::host::HostRecord =
            serde_json::from_slice(&std::fs::read(&path).map_err(error)?).map_err(error)?;
        if host.state_dir != state_dir
            || thalamus_harness_module::process_identity::read_identity(host.process.pid)
                .map_err(error)?
                .as_ref()
                != Some(&host.process)
        {
            continue;
        }
        let owner_live = thalamus_harness_module::process_identity::read_identity(host.owner.pid)
            .map_err(error)?
            .as_ref()
            == Some(&host.owner);
        let started = host
            .process
            .start
            .rsplit(':')
            .next()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        candidates.push((owner_live, started, host));
    }
    // A restart can leave a live dead-owner host behind. Prefer the current
    // owner's record, then the newest process for this exact private directory.
    candidates.sort_by_key(|(owner_live, started, _)| (*owner_live, *started));
    candidates.pop().map(|(_, _, host)| host).ok_or_else(|| {
        error(format!(
            "no live private host inventory matched {}",
            state_dir.display()
        ))
    })
}

#[test]
fn inventory_lookup_matches_state_directory_not_the_launch_nonce() {
    let root = tempfile::tempdir().unwrap();
    let state_dir = root.path().join("launch-short-directory-id");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir(root.path().join("hosts")).unwrap();
    let identity = thalamus_harness_module::process_identity::read_identity(std::process::id())
        .unwrap()
        .unwrap();
    let host = thalamus_harness_opencode::host::HostRecord {
        module: "thalamus-harness-opencode".into(),
        schema: 1,
        lane: None,
        launch: "a".repeat(64),
        process: identity.clone(),
        owner: identity,
        executable: std::env::current_exe().unwrap(),
        arguments: vec![],
        port: 4321,
        state_dir: state_dir.canonicalize().unwrap(),
    };
    std::fs::write(
        root.path()
            .join("hosts")
            .join(format!("opencode-host-{}.json", host.launch)),
        serde_json::to_vec(&host).unwrap(),
    )
    .unwrap();
    let found = inventory_host(root.path(), &state_dir.canonicalize().unwrap()).unwrap();
    assert_eq!(found.launch, "a".repeat(64));
    assert_eq!(found.state_dir, state_dir.canonicalize().unwrap());
    assert!(inventory_host(root.path(), &root.path().join("different-directory")).is_err());
}

impl HostApi {
    fn open(root: &Path, name: &str) -> Result<Self, HarnessError> {
        use base64::Engine;
        let record = session(root, name)?;
        let launch = record["host"]["host"]["id"]
            .as_str()
            .ok_or_else(|| error("session has no native host"))?;
        let native = record["host"]["native_id"]
            .as_str()
            .ok_or_else(|| error("session has no native id"))?;
        // A head's folder carries its native session id, which has an underscore.
        if !launch.starts_with("launch-")
            || !launch
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(error("invalid private host directory"));
        }
        // The directory label and inventory launch nonce are independent ids.
        let module_root = root.join("data/cortexkit/thalamus-harness");
        let state_dir = host_state_directory(&module_root, launch)?;
        let host = inventory_host(&module_root, &state_dir)?;
        let process = thalamus_harness_module::process_identity::read_identity(host.process.pid)
            .map_err(error)?;
        if process.as_ref() != Some(&host.process) || host.port == 0 || host.port == 9999 {
            return Err(error("private host identity or port changed"));
        }
        // The test owns this Linux child. Read its launch credential only after
        // verifying the recorded process identity; never persist it or log it.
        let environment =
            std::fs::read(format!("/proc/{}/environ", host.process.pid)).map_err(|cause| {
                error(format!(
                    "private host credential for pid {}: {cause}",
                    host.process.pid
                ))
            })?;
        let password = environment
            .split(|b| *b == 0)
            .find_map(|entry| entry.strip_prefix(b"OPENCODE_SERVER_PASSWORD="))
            .ok_or_else(|| error("private host credential missing"))?;
        let authorization =
            base64::engine::general_purpose::STANDARD.encode([b"opencode:", password].concat());
        Ok(Self {
            project: root.join("project"),
            native: native.into(),
            port: host.port,
            authorization,
        })
    }

    async fn request(&self, method: &str, suffix: &str, body: &str) -> Result<Value, HarnessError> {
        self.request_path(method, &format!("/session/{}/{suffix}", self.native), body)
            .await
    }

    /// A request whose answer is only its status, such as `prompt_async`'s 204.
    async fn request_status(
        &self,
        method: &str,
        path: &str,
        body: &str,
    ) -> Result<(), HarnessError> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", self.port))
            .await
            .map_err(error)?;
        stream.write_all(format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Basic {}\r\nx-opencode-directory: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", self.authorization, self.project.display(), body.len()).as_bytes()).await.map_err(error)?;
        let mut response = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(15),
            stream.read_to_end(&mut response),
        )
        .await
        .map_err(|_| error(format!("private OpenCode {method} {path} timed out")))?
        .map_err(error)?;
        if response.starts_with(b"HTTP/1.1 200") || response.starts_with(b"HTTP/1.1 204") {
            Ok(())
        } else {
            let status = String::from_utf8_lossy(&response[..response.len().min(200)]).into_owned();
            Err(error(format!(
                "private OpenCode {method} {path} answered {status}"
            )))
        }
    }

    async fn request_path(
        &self,
        method: &str,
        path: &str,
        body: &str,
    ) -> Result<Value, HarnessError> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let authorization = &self.authorization;
        let project = &self.project;
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", self.port))
            .await
            .map_err(error)?;
        stream.write_all(format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Basic {authorization}\r\nx-opencode-directory: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", project.display(), body.len()).as_bytes()).await.map_err(error)?;
        let mut response = Vec::new();
        let result = tokio::time::timeout(std::time::Duration::from_secs(15), async {
            let mut buffer = [0; 8192];
            loop {
                let received = stream.read(&mut buffer).await.map_err(error)?;
                response.extend_from_slice(&buffer[..received]);
                if let Some(value) = framed_json(&response, received == 0)? {
                    return Ok(value);
                }
            }
        })
        .await;
        match result {
            Ok(reply) => reply,
            Err(_) => Err(error(format!(
                "private OpenCode {method} {path} timed out after {} response bytes",
                response.len()
            ))),
        }
    }
}

/// The names in the private host's native command menu that the runner registered.
///
/// The kit asks for the commands a runner listed in its host's menu. OpenCode's
/// `GET /command` answers with the whole menu, which also holds the host's own
/// built-ins (`init`, `review`) and its installed skills; no runner registered
/// those. llm-runner CONTRACT §9.10 allows a runner exactly two menu forms for a
/// command frozen in the session's baseline: its own `name`, or
/// `<module>-<name>` when that name is already taken. A menu entry is therefore
/// counted as the runner's when it is a frozen name, or ends in `-<name>` for
/// one. Any prefix counts, not only the declaring provider's, so a runner that
/// qualified a command with the wrong module is still caught.
pub async fn runner_commands(
    root: &Path,
    name: &str,
    frozen: &[cortexkit_role_llm_runner::user_commands::FrozenUserCommand],
) -> Result<Vec<String>, HarnessError> {
    let api = HostApi::open(root, name)?;
    runner_command_names(&api.request_path("GET", "/command", "").await?, frozen)
}

fn runner_command_names(
    menu: &Value,
    frozen: &[cortexkit_role_llm_runner::user_commands::FrozenUserCommand],
) -> Result<Vec<String>, HarnessError> {
    let registered = |name: &str| {
        frozen.iter().any(|command| {
            name == command.command.name
                || name
                    .strip_suffix(&command.command.name)
                    .is_some_and(|prefix| prefix.len() > 1 && prefix.ends_with('-'))
        })
    };
    Ok(command_names(menu)?
        .into_iter()
        .filter(|name| registered(name))
        .collect())
}

fn command_names(value: &Value) -> Result<Vec<String>, HarnessError> {
    value
        .as_array()
        .ok_or_else(|| error("native command list is not an array"))?
        .iter()
        .map(|command| {
            command["name"]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| error("native command has no name"))
        })
        .collect()
}

#[test]
fn native_command_observation_rejects_missing_or_malformed_menus() {
    assert!(command_names(&Value::Null).is_err());
    assert!(command_names(&json!({"error":"endpoint failed"})).is_err());
    assert!(command_names(&json!([{}])).is_err());
    assert_eq!(
        command_names(
            &json!([{"name":"init"},{"name":"ctx-status"},{"name":"conformance-tools-ctx-wrapup"}])
        )
        .unwrap(),
        ["init", "ctx-status", "conformance-tools-ctx-wrapup"]
    );
    assert!(command_names(&json!([])).unwrap().is_empty());
}

/// OpenCode 1.18.35's menu as a fresh private host serves it: two built-in
/// commands and one bundled skill, none registered by the runner.
#[test]
fn native_command_observation_reports_only_runner_registered_names() {
    let frozen: Vec<cortexkit_role_llm_runner::user_commands::FrozenUserCommand> =
        serde_json::from_value(json!([
            {"provider":"conformance-tools","name":"ctx-status","description":"status"},
            {"provider":"conformance-tools","name":"ctx-wrapup","description":"wrap up"}
        ]))
        .unwrap();
    let host = json!([
        {"name":"init","source":"command"},
        {"name":"review","source":"command","subtask":true},
        {"name":"customize-opencode","source":"skill"}
    ]);
    assert!(runner_command_names(&host, &frozen).unwrap().is_empty());
    // A frozen name and any module-qualified alias of one are the runner's;
    // the host's own entries around them are still left out.
    let mut leaked = host.as_array().unwrap().clone();
    leaked.push(json!({"name":"ctx-status"}));
    leaked.push(json!({"name":"conformance-tools-ctx-wrapup"}));
    leaked.push(json!({"name":"other-module-ctx-wrapup"}));
    leaked.push(json!({"name":"-ctx-wrapup"}));
    leaked.push(json!({"name":"ctx-statusx"}));
    assert_eq!(
        runner_command_names(&Value::Array(leaked), &frozen).unwrap(),
        [
            "ctx-status",
            "conformance-tools-ctx-wrapup",
            "other-module-ctx-wrapup"
        ]
    );
    // Without frozen commands nothing in the menu can be the runner's, but a
    // malformed menu is still an error rather than an empty observation.
    assert!(runner_command_names(&host, &[]).unwrap().is_empty());
    assert!(runner_command_names(&json!([{}]), &frozen).is_err());
}

/// Ask the private native host to undo, without editing either history store.
pub async fn revert(root: &Path, name: &str, mid: &str) -> Result<(), HarnessError> {
    let api = HostApi::open(root, name)?;
    revert_native(&api, mid).await
}

/// Remove an old native output, leaving later reference-bearing replies intact.
pub async fn renumber_output_refs(root: &Path, name: &str) -> Result<(), HarnessError> {
    let api = HostApi::open(root, name)?;
    let messages = api.request("GET", "message", "").await?;
    let mid = messages
        .as_array()
        .into_iter()
        .flatten()
        .find(|message| {
            message["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|part| part["type"] == "tool")
        })
        .and_then(|message| message["info"]["id"].as_str())
        .ok_or_else(|| error("no native output to remove"))?;
    if api.request("DELETE", &format!("message/{mid}"), "").await? != json!(true) {
        return Err(error("native message deletion was not acknowledged"));
    }
    Ok(())
}

async fn public_value<R: RunnerRoute + ?Sized>(
    route: &R,
    method: &str,
    params: Value,
) -> Option<Value> {
    match route.request(method, params).await {
        Ok(Reply::Response(value)) => Some(value),
        _ => None,
    }
}

async fn public_history_mids<R: RunnerRoute + ?Sized>(
    route: &R,
    version: u64,
) -> Option<Vec<String>> {
    let mut cursor = None;
    let mut cursors = std::collections::BTreeSet::new();
    let mut mids = std::collections::BTreeSet::new();
    let mut pages = Vec::new();
    for _ in 0..1000 {
        let params = match &cursor {
            Some(cursor) => json!({"cursor":cursor,"limit":2}),
            None => json!({"limit":2}),
        };
        let page = public_value(route, "session.history", params).await?;
        if page["history_version"].as_u64()? != version {
            return None;
        }
        let entries = page["messages"].as_array()?;
        let mut ids = Vec::new();
        for entry in entries {
            let mid = entry["mid"].as_str()?.to_owned();
            if !mids.insert(mid.clone()) {
                return None;
            }
            ids.push(mid);
        }
        cursor = page["older"].as_str().map(str::to_owned);
        if cursor.is_some() && ids.is_empty() {
            return None;
        }
        pages.push(ids);
        let Some(next) = &cursor else {
            return Some(pages.into_iter().rev().flatten().collect());
        };
        if !cursors.insert(next.clone()) {
            return None;
        }
    }
    None
}

pub struct RevertObservation {
    before: u64,
    surviving: Vec<String>,
    removed: usize,
}

pub async fn revert_observation<R: RunnerRoute + ?Sized>(
    route: &R,
    mid: &str,
) -> Option<RevertObservation> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let before =
            public_value(route, "session.head", json!({})).await?["history_version"].as_u64()?;
        let mids = public_history_mids(route, before).await?;
        let from = mids.iter().position(|candidate| candidate == mid)?;
        Some(RevertObservation {
            before,
            surviving: mids[..from].to_vec(),
            removed: mids.len() - from,
        })
    })
    .await
    .ok()
    .flatten()
}

/// Observe the runner's removal-triggered repair through session.head and
/// newest/older session.history pages. The five-second observation timeout
/// returns unit, leaving the native revert result alone to decide hook success.
pub async fn observe_revert<R: RunnerRoute + ?Sized>(
    route: &R,
    baseline: Option<RevertObservation>,
) {
    observe_revert_with_budget(route, baseline, std::time::Duration::from_secs(5)).await;
}

async fn observe_revert_with_budget<R: RunnerRoute + ?Sized>(
    route: &R,
    baseline: Option<RevertObservation>,
    budget: std::time::Duration,
) {
    let mut last_version = None;
    let observed = if let Some(RevertObservation {
        before, surviving, ..
    }) = &baseline
    {
        tokio::time::timeout(budget, async {
            loop {
                if let Some(version) = public_value(route, "session.head", json!({}))
                    .await
                    .and_then(|head| head["history_version"].as_u64())
                {
                    last_version = Some(version);
                    if version > *before {
                        if let Some(mids) = public_history_mids(route, version).await {
                            if mids == *surviving {
                                return true;
                            }
                        }
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or(false)
    } else {
        false
    };
    eprintln!(
        "KIT_REVERT_OBSERVED {}",
        json!({"observed":observed,"before_version":baseline.as_ref().map(|state|state.before),"after_version":last_version,"removed_mids":baseline.as_ref().map(|state|state.removed)})
    );
}

async fn revert_native(api: &HostApi, mid: &str) -> Result<(), HarnessError> {
    let messages = api.request("GET", "message", "").await?;
    let messages = messages
        .as_array()
        .ok_or_else(|| error("native messages are not an array"))?;
    let requested = messages
        .iter()
        .position(|message| message["info"]["id"] == mid)
        .ok_or_else(|| error("native revert target missing"))?;
    let reverted = api
        .request("POST", "revert", &json!({"messageID":mid}).to_string())
        .await?;
    let effective = reverted["revert"]["messageID"]
        .as_str()
        .ok_or_else(|| error("native undo did not name its cleanup boundary"))?;
    let from = messages
        .iter()
        .position(|message| message["info"]["id"] == effective)
        .filter(|from| *from <= requested)
        .ok_or_else(|| error("native undo boundary does not cover its requested target"))?;
    // Native undo delays its history cleanup until the next prompt. Complete the
    // same suffix removal through the idle-only native DELETE API. An assistant
    // target rounds back to its user; using the requested MID would leave that
    // user for a second cleanup during the next prompt.
    for message in &messages[from..] {
        let id = message["info"]["id"]
            .as_str()
            .ok_or_else(|| error("native message id missing"))?;
        if api.request("DELETE", &format!("message/{id}"), "").await? != json!(true) {
            return Err(error("native message deletion was not acknowledged"));
        }
    }
    let after = api.request("GET", "message", "").await?;
    let after = after
        .as_array()
        .ok_or_else(|| error("native messages are not an array"))?;
    let ids = |messages: &[Value]| {
        messages
            .iter()
            .map(|message| message["info"]["id"].clone())
            .collect::<Vec<_>>()
    };
    if ids(after) != ids(&messages[..from]) {
        return Err(error(
            "native revert did not preserve exactly the surviving prefix",
        ));
    }
    eprintln!(
        "KIT_NATIVE_REVERT {}",
        json!({"native_session":api.native,"target":mid,"effective_target":effective,"removed":messages.len()-from,"surviving":ids(after)})
    );
    Ok(())
}

#[tokio::test]
async fn native_revert_uses_undo_and_idle_deletion_then_verifies_the_prefix() {
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let port = server.server_addr().to_ip().unwrap().port();
    let provider = std::thread::spawn(move || {
        let messages =
            json!([{"info":{"id":"keep"}},{"info":{"id":"target"}},{"info":{"id":"later"}}]);
        for (method, path, response) in [
            ("GET", "/session/private-native/message", messages),
            (
                "POST",
                "/session/private-native/revert",
                json!({"revert":{"messageID":"target"}}),
            ),
            (
                "DELETE",
                "/session/private-native/message/target",
                json!(true),
            ),
            (
                "DELETE",
                "/session/private-native/message/later",
                json!(true),
            ),
            (
                "GET",
                "/session/private-native/message",
                json!([{"info":{"id":"keep"}}]),
            ),
        ] {
            let mut request = server.recv().unwrap();
            assert_eq!(request.method().as_str(), method);
            assert_eq!(request.url(), path);
            if method == "POST" {
                let mut body = String::new();
                request.as_reader().read_to_string(&mut body).unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(&body).unwrap(),
                    json!({"messageID":"target"})
                );
            }
            request
                .respond(tiny_http::Response::from_string(response.to_string()))
                .unwrap();
        }
    });
    let api = HostApi {
        project: PathBuf::from("/private-test-project"),
        native: "private-native".into(),
        port,
        authorization: "test-only".into(),
    };
    revert_native(&api, "target").await.unwrap();
    provider.join().unwrap();
}

fn incomplete_response(eof: bool) -> Result<Option<Value>, HarnessError> {
    if eof {
        Err(error("incomplete native HTTP response"))
    } else {
        Ok(None)
    }
}

#[tokio::test]
async fn native_revert_uses_the_effective_user_boundary_for_an_assistant_target() {
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let port = server.server_addr().to_ip().unwrap().port();
    let provider = std::thread::spawn(move || {
        let messages = json!([
            {"info":{"id":"older","role":"assistant"}},
            {"info":{"id":"user","role":"user"}},
            {"info":{"id":"assistant","role":"assistant"}},
            {"info":{"id":"later","role":"user"}}
        ]);
        for (method, path, response) in [
            ("GET", "/session/private-native/message", messages),
            (
                "POST",
                "/session/private-native/revert",
                json!({"revert":{"messageID":"user"}}),
            ),
            (
                "DELETE",
                "/session/private-native/message/user",
                json!(true),
            ),
            (
                "DELETE",
                "/session/private-native/message/assistant",
                json!(true),
            ),
            (
                "DELETE",
                "/session/private-native/message/later",
                json!(true),
            ),
            (
                "GET",
                "/session/private-native/message",
                json!([{"info":{"id":"older","role":"assistant"}}]),
            ),
        ] {
            let mut request = server.recv().unwrap();
            assert_eq!(request.method().as_str(), method);
            assert_eq!(request.url(), path);
            if method == "POST" {
                let mut body = String::new();
                request.as_reader().read_to_string(&mut body).unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(&body).unwrap(),
                    json!({"messageID":"assistant"})
                );
            }
            request
                .respond(tiny_http::Response::from_string(response.to_string()))
                .unwrap();
        }
    });
    let api = HostApi {
        project: PathBuf::from("/private-test-project"),
        native: "private-native".into(),
        port,
        authorization: "test-only".into(),
    };
    revert_native(&api, "assistant").await.unwrap();
    provider.join().unwrap();
}

fn framed_json(response: &[u8], eof: bool) -> Result<Option<Value>, HarnessError> {
    let Some(boundary) = response.windows(4).position(|bytes| bytes == b"\r\n\r\n") else {
        return incomplete_response(eof);
    };
    if !response.starts_with(b"HTTP/1.1 200") {
        return Err(error("private OpenCode API did not answer 200"));
    }
    let headers = String::from_utf8_lossy(&response[..boundary]).to_ascii_lowercase();
    let mut body = &response[boundary + 4..];
    if !headers.lines().any(|line| {
        line.strip_prefix("transfer-encoding:")
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("chunked"))
    }) {
        if let Some(value) = headers
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
        {
            let length = value.trim().parse::<usize>().map_err(error)?;
            if body.len() < length {
                return incomplete_response(eof);
            }
            return serde_json::from_slice(&body[..length])
                .map(Some)
                .map_err(error);
        }
        if !eof {
            return Ok(None);
        }
        return serde_json::from_slice(body).map(Some).map_err(error);
    }
    let mut decoded = Vec::new();
    loop {
        let Some(end) = body.windows(2).position(|bytes| bytes == b"\r\n") else {
            return incomplete_response(eof);
        };
        let size = usize::from_str_radix(
            std::str::from_utf8(&body[..end])
                .map_err(error)?
                .split(';')
                .next()
                .unwrap_or(""),
            16,
        )
        .map_err(error)?;
        body = &body[end + 2..];
        if size == 0 {
            if !body.starts_with(b"\r\n") && !body.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                return incomplete_response(eof);
            }
            break;
        }
        if body.len() < size + 2 {
            return incomplete_response(eof);
        }
        if &body[size..size + 2] != b"\r\n" {
            return Err(error("truncated native chunk"));
        }
        decoded.extend_from_slice(&body[..size]);
        body = &body[size + 2..];
    }
    serde_json::from_slice(&decoded).map(Some).map_err(error)
}

#[cfg(test)]
fn http_json(response: &[u8]) -> Result<Value, HarnessError> {
    framed_json(response, true)?.ok_or_else(|| error("incomplete native HTTP response"))
}

#[test]
fn native_http_observation_decodes_chunks_and_refuses_errors() {
    assert_eq!(
        http_json(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ntrue").unwrap(),
        json!(true)
    );
    assert_eq!(
        http_json(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\ntr\r\n2\r\nue\r\n0\r\n\r\n"
        )
        .unwrap(),
        json!(true)
    );
    assert!(http_json(b"HTTP/1.1 401 Unauthorized\r\n\r\n{}").is_err());
    assert!(http_json(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\ntr").is_err());
    assert_eq!(
        framed_json(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ntrue", false).unwrap(),
        Some(json!(true))
    );
    assert!(
        framed_json(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ntr", false)
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn native_http_client_finishes_content_length_and_chunked_without_eof() {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (done, received) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        for response in [
            "HTTP/1.1 200 OK\r\nConnection: keep-alive\r\nContent-Length: 4\r\n\r\ntrue",
            "HTTP/1.1 200 OK\r\nConnection: keep-alive\r\nTransfer-Encoding: chunked\r\n\r\n2\r\ntr\r\n2\r\nue\r\n0\r\n\r\n",
        ] {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                let mut byte = [0];
                stream.read_exact(&mut byte).unwrap();
                request.push(byte[0]);
            }
            stream.write_all(response.as_bytes()).unwrap();
            // The server does not close until the client has consumed the response.
            received.recv_timeout(std::time::Duration::from_secs(3)).unwrap();
        }
    });
    let api = HostApi {
        project: PathBuf::from("/private-test-project"),
        native: "unused".into(),
        port,
        authorization: "test-only".into(),
    };
    for _ in 0..2 {
        let value = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            api.request_path("GET", "/command", ""),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(value, json!(true));
        done.send(()).unwrap();
    }
    server.join().unwrap();
}

#[tokio::test]
async fn attribution_fixture_uses_native_no_reply_and_observes_append() {
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let port = server.server_addr().to_ip().unwrap().port();
    let provider = std::thread::spawn(move || {
        let mut messages = vec![json!({"info":{"id":"old","role":"user"},"parts":[]})];
        for method in ["GET", "POST", "GET"] {
            let mut request = server.recv().unwrap();
            assert_eq!(request.method().as_str(), method);
            assert_eq!(request.url(), "/session/private-native/message");
            let response = if method == "POST" {
                let mut bytes = String::new();
                request.as_reader().read_to_string(&mut bytes).unwrap();
                let body: Value = serde_json::from_str(&bytes).unwrap();
                assert_eq!(body["noReply"], true);
                assert_eq!(body["parts"].as_array().unwrap().len(), 1);
                assert_eq!(body["parts"][0]["type"], "text");
                assert!(body.get("run_id").is_none());
                let written =
                    json!({"info":{"id":"native-generated","role":"user"},"parts":body["parts"]});
                messages.push(written.clone());
                written
            } else {
                json!(messages)
            };
            request
                .respond(tiny_http::Response::from_string(response.to_string()))
                .unwrap();
        }
        messages
    });
    let api = HostApi {
        project: PathBuf::from("/private-test-project"),
        native: "private-native".into(),
        port,
        authorization: "test-only".into(),
    };
    let AttributionFixture::Installed { ordinal, marker } =
        append_unattributed(&api).await.unwrap()
    else {
        panic!("fixture not installed");
    };
    let messages = provider.join().unwrap();
    assert_eq!(ordinal, 1);
    assert_eq!(messages[1]["parts"][0]["text"], marker);
    assert!(marker.starts_with("UNATTRIBUTED_NATIVE_IMPORT_"));
}

/// Seeds the database a head instance resumes: OpenCode's own `import` writes an empty
/// session with id `native`, in the scratch project, into a person's data folder, and the
/// database is copied into the module's head folder for that session, as a head's seeding
/// step leaves it before `harness.host_start`.
pub fn seed_head(root: &Path, opencode: &Path, native: &str) -> Result<(), HarnessError> {
    let person = root.join(format!("person-{native}"));
    for dir in ["", "home", "config", "data", "state", "cache", "tmp"] {
        crate::crash::private_dir(&person.join(dir))?;
    }
    let project = root.join("project");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(error)?
        .as_millis() as u64;
    let export = json!({
        "info": {"id": native, "slug": "conformance-host", "projectID": "global",
            "directory": project, "title": "conformance host session", "version": "1.18.35",
            "time": {"created": now, "updated": now}},
        "messages": [],
    });
    let file = person.join("export.json");
    std::fs::write(&file, export.to_string()).map_err(error)?;
    let imported = std::process::Command::new(opencode)
        .arg("import")
        .arg(&file)
        .current_dir(&project)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", person.join("home"))
        .env("XDG_CONFIG_HOME", person.join("config"))
        .env("XDG_DATA_HOME", person.join("data"))
        .env("XDG_STATE_HOME", person.join("state"))
        .env("XDG_CACHE_HOME", person.join("cache"))
        .env("TMPDIR", person.join("tmp"))
        .env("OPENCODE_DISABLE_AUTOUPDATE", "true")
        .env("OPENCODE_DISABLE_PROJECT_CONFIG", "true")
        .env("OPENCODE_DISABLE_EXTERNAL_SKILLS", "true")
        .env("OPENCODE_DISABLE_DEFAULT_PLUGINS", "true")
        .env("OPENCODE_DISABLE_MODELS_FETCH", "true")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .map_err(error)?;
    let stdout = String::from_utf8_lossy(&imported.stdout);
    if !imported.status.success() || !stdout.contains(&format!("Imported session: {native}")) {
        return Err(error(format!(
            "opencode import of {native} failed ({}): {stdout} {}",
            imported.status,
            String::from_utf8_lossy(&imported.stderr)
        )));
    }
    let source = std::fs::read_dir(person.join("data/opencode"))
        .map_err(error)?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| {
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            name.starts_with("opencode") && name.ends_with(".db")
        })
        .ok_or_else(|| error("opencode import wrote no database"))?;
    let head = root
        .join("data/cortexkit/thalamus-harness")
        .join(format!("launch-head-{native}"));
    for dir in [head.clone(), head.join("data"), head.join("data/opencode")] {
        crate::crash::private_dir(&dir)?;
    }
    Connection::open(&source)
        .map_err(error)?
        .execute(
            "VACUUM INTO ?1",
            [head
                .join("data/opencode/opencode.db")
                .to_string_lossy()
                .as_ref()],
        )
        .map_err(error)?;
    Ok(())
}

/// The person types `prompt` into the head's own OpenCode, as their attached app would:
/// OpenCode starts the turn itself, through `prompt_async`, which answers before the turn
/// ends. Returns once OpenCode holds the person's message.
pub async fn person_turn(
    root: &Path,
    name: &str,
    prompt: &str,
    model: &Value,
) -> Result<(), HarnessError> {
    let api = HostApi::open(root, name)?;
    let body = json!({"parts": [{"type": "text", "text": prompt}], "model": model}).to_string();
    api.request_status(
        "POST",
        &format!("/session/{}/prompt_async", api.native),
        &body,
    )
    .await?;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let messages = api.request("GET", "message", "").await?;
        let held = messages.as_array().is_some_and(|messages| {
            messages.iter().any(|message| {
                message["info"]["role"] == "user"
                    && message["parts"]
                        .as_array()
                        .is_some_and(|parts| parts.iter().any(|part| part["text"] == prompt))
            })
        });
        if held {
            return Ok(());
        }
        if tokio::time::Instant::now() > deadline {
            return Err(error("the head never stored the person's message"));
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

#[cfg(test)]
mod revert_observer_tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    struct Reads {
        replies: Mutex<VecDeque<(&'static str, Value)>>,
        calls: Mutex<Vec<String>>,
    }
    impl Reads {
        fn new(replies: Vec<(&'static str, Value)>) -> Self {
            Self {
                replies: Mutex::new(replies.into()),
                calls: Mutex::new(Vec::new()),
            }
        }
    }
    #[async_trait::async_trait]
    impl RunnerRoute for Reads {
        async fn request(
            &self,
            method: &str,
            params: Value,
        ) -> Result<Reply, cortexkit_role_llm_runner_conformance::RouteFailure> {
            assert!(
                matches!(method, "session.head" | "session.history"),
                "observer attempted {method}"
            );
            if method == "session.history" {
                assert_eq!(params["limit"], 2);
            }
            self.calls.lock().unwrap().push(method.to_owned());
            let reply = self.replies.lock().unwrap().pop_front();
            if let Some((expected, value)) = reply {
                assert_eq!(method, expected);
                return Ok(Reply::Response(value));
            }
            std::future::pending().await
        }
        async fn subscribe(
            &self,
            _: Value,
        ) -> Result<
            cortexkit_role_llm_runner_conformance::SubscribeOutcome,
            cortexkit_role_llm_runner_conformance::RouteFailure,
        > {
            panic!("the observer must only read session.head and session.history");
        }
    }
    fn history(version: u64, mids: &[&str], older: Option<&str>) -> Value {
        json!({"history_version":version,"messages":mids.iter().map(|mid|json!({"mid":mid})).collect::<Vec<_>>(),"older":older})
    }

    #[tokio::test]
    async fn waits_for_version_and_every_older_page() {
        let route = Reads::new(vec![
            ("session.head", json!({"history_version":3})),
            ("session.history", history(3, &["c", "d"], Some("before"))),
            ("session.history", history(3, &["a", "b"], None)),
            ("session.head", json!({"history_version":3})),
            ("session.head", json!({"history_version":4})),
            ("session.history", history(4, &["e", "f"], Some("stale"))),
            ("session.history", history(4, &["a", "c"], None)),
            ("session.head", json!({"history_version":4})),
            ("session.history", history(4, &["a", "b"], None)),
        ]);
        let baseline = revert_observation(&route, "c").await;
        assert_eq!(route.calls.lock().unwrap().len(), 3);
        observe_revert(&route, baseline).await;
        assert_eq!(
            *route.calls.lock().unwrap(),
            [
                "session.head",
                "session.history",
                "session.history",
                "session.head",
                "session.head",
                "session.history",
                "session.history",
                "session.head",
                "session.history"
            ]
        );
        assert!(route.replies.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn observation_expiry_returns_normally() {
        let route = Reads::new(vec![
            ("session.head", json!({"history_version":0})),
            ("session.history", history(0, &["a", "b"], None)),
        ]);
        let baseline = revert_observation(&route, "b").await;
        observe_revert_with_budget(&route, baseline, std::time::Duration::ZERO).await;
        assert!((2..=3).contains(&route.calls.lock().unwrap().len()));
    }

    #[tokio::test]
    async fn a_missing_baseline_cannot_trigger_a_repair_or_refuse_the_revert() {
        let route = Reads::new(vec![]);
        observe_revert(&route, None).await;
        assert!(route.calls.lock().unwrap().is_empty());
    }
}
