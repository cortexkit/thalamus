use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner_conformance::AttributionFixture;
use rusqlite::{Connection, OpenFlags};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

fn error(e: impl std::fmt::Display) -> HarnessError {
    HarnessError::new(e.to_string())
}
pub fn session(root: &Path, name: &str) -> Result<Value, HarnessError> {
    let binding = thalamus_harness_module::runner::Binding {
        identity: subc_protocol::BindIdentity::new(root.join("project"), "opencode", name),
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
    let ordinal = before.len() as u64;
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
        if !launch.starts_with("launch-")
            || !launch
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err(error("invalid private host directory"));
        }
        // The directory label and inventory launch nonce are independent ids.
        let module_root = root.join("data/cortexkit/thalamus-harness");
        let state_dir = module_root.join(launch).canonicalize().map_err(error)?;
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
        tokio::time::timeout(
            std::time::Duration::from_secs(15),
            stream.read_to_end(&mut response),
        )
        .await
        .map_err(error)?
        .map_err(error)?;
        http_json(&response)
    }
}

pub async fn commands(root: &Path, name: &str) -> Result<Vec<String>, HarnessError> {
    let api = HostApi::open(root, name)?;
    command_names(&api.request_path("GET", "/command", "").await?)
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

/// Ask the private native host to undo, without editing either history store.
pub async fn revert(root: &Path, name: &str, mid: &str) -> Result<(), HarnessError> {
    let api = HostApi::open(root, name)?;
    let messages = api.request("GET", "message", "").await?;
    let messages = messages
        .as_array()
        .ok_or_else(|| error("native messages are not an array"))?;
    let from = messages
        .iter()
        .position(|message| message["info"]["id"] == mid)
        .ok_or_else(|| error("native revert target missing"))?;
    api.request("POST", "revert", &json!({"messageID":mid}).to_string())
        .await?;
    // Native undo delays its history cleanup until the next prompt. Complete the
    // same suffix removal through the idle-only native DELETE API so observation
    // does not need to add a model turn or write either database directly.
    for message in &messages[from..] {
        let id = message["info"]["id"]
            .as_str()
            .ok_or_else(|| error("native message id missing"))?;
        api.request("DELETE", &format!("message/{id}"), "").await?;
    }
    Ok(())
}

fn http_json(response: &[u8]) -> Result<Value, HarnessError> {
    if !response.starts_with(b"HTTP/1.1 200") {
        return Err(error("private OpenCode API did not answer 200"));
    }
    let boundary = response
        .windows(4)
        .position(|bytes| bytes == b"\r\n\r\n")
        .ok_or_else(|| error("missing native HTTP headers"))?;
    let mut body = &response[boundary + 4..];
    if !String::from_utf8_lossy(&response[..boundary])
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        return serde_json::from_slice(body).map_err(error);
    }
    let mut decoded = Vec::new();
    loop {
        let end = body
            .windows(2)
            .position(|bytes| bytes == b"\r\n")
            .ok_or_else(|| error("missing native chunk size"))?;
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
            break;
        }
        if body.len() < size + 2 || &body[size..size + 2] != b"\r\n" {
            return Err(error("truncated native chunk"));
        }
        decoded.extend_from_slice(&body[..size]);
        body = &body[size + 2..];
    }
    serde_json::from_slice(&decoded).map_err(error)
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
