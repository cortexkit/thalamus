//! Supervised scope owners, the scripted tool provider and the command-collision
//! provider for the private daemon.
use cortexkit_role_tool_provider::result::ResultFormat;
use harness_llm_runner_conformance::{LEGACY_ERROR_RESULT, SCRIPTED_TOOL_ERROR};
use serde_json::{json, Value};
use std::{path::PathBuf, time::Duration};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// POST `body` to the test process's scripted model server at `path`. Returns whether
/// it answered 200, and its JSON body.
async fn post(
    path: &str,
    body: &Value,
) -> Result<(bool, Value), Box<dyn std::error::Error + Send + Sync>> {
    let address = std::env::var("CONFORMANCE_MODEL_ADDRESS")?;
    let mut stream = tokio::net::TcpStream::connect(&address).await?;
    let body = serde_json::to_vec(body)?;
    stream.write_all(format!("POST {path} HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await?;
    stream.write_all(&body).await?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await?;
    let (ok, body) = http_body(&response)?;
    Ok((ok, serde_json::from_slice(&body)?))
}

/// Whether an HTTP/1.1 response is a 200, and its body. The test process's server
/// (tiny_http) sends a body of 32 KiB or more with chunked transfer encoding, so a
/// large scripted tool result arrives in chunks that must be joined before parsing.
fn http_body(response: &[u8]) -> Result<(bool, Vec<u8>), Box<dyn std::error::Error + Send + Sync>> {
    let boundary = response
        .windows(4)
        .position(|p| p == b"\r\n\r\n")
        .ok_or("missing HTTP headers")?;
    let ok = response.starts_with(b"HTTP/1.1 200") || response.starts_with(b"HTTP/1.0 200");
    let headers = String::from_utf8_lossy(&response[..boundary]).to_ascii_lowercase();
    let chunked = headers
        .lines()
        .any(|line| line.starts_with("transfer-encoding:") && line.contains("chunked"));
    let mut rest = &response[boundary + 4..];
    if !chunked {
        return Ok((ok, rest.to_vec()));
    }
    let mut body = Vec::new();
    loop {
        let end = rest
            .windows(2)
            .position(|p| p == b"\r\n")
            .ok_or("truncated chunk size")?;
        let line = std::str::from_utf8(&rest[..end])?;
        let size = usize::from_str_radix(line.split(';').next().unwrap_or("").trim(), 16)?;
        rest = &rest[end + 2..];
        if size == 0 {
            return Ok((ok, body));
        }
        if rest.len() < size + 2 || &rest[size..size + 2] != b"\r\n" {
            return Err("truncated chunk".into());
        }
        body.extend_from_slice(&rest[..size]);
        rest = &rest[size + 2..];
    }
}

/// The member of a scripted tool result that carries a complete MCP tool result for
/// the provider to answer with verbatim. Shared with the test rig's media fixtures.
pub const MCP_RESULT: &str = "conformance_mcp_result";

/// Correlation ids from this one up carry the tools provider's own `catalog.update`
/// requests, the id less this base being the capability version the request installs.
/// They sit far above the ids the provider uses for its other channel-0 requests.
const CATALOG_UPDATE_CORR: u64 = 1 << 32;
const SCOPE_SYNC_CORR: u64 = 1 << 24;

/// The scope under which the rig asks whether the host is back after a start. It never changes, so
/// asking leaves no trace in the cases' own scope.
const HOST_BACK_SCOPE: &str = "host-back";

fn scope_sync(scope: &Value, carriers: &Value, workdir: &str) -> Value {
    let mut entry = scope.clone();
    entry["ref"] = json!("conformance");
    entry["carriers"] = carriers.clone();
    let host_back = json!({"ref":HOST_BACK_SCOPE,"scope_epoch":1,"kind":"head","workdir":workdir,
        "carriers":carriers});
    json!({"op":"scope.sync","generation":entry["scope_epoch"],"scopes":[entry,host_back]})
}

fn read_scope_fixture(path: &std::path::Path) -> Option<Value> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

async fn follow_scope_fixture(
    writer: std::sync::Arc<tokio::sync::Mutex<tokio::net::tcp::OwnedWriteHalf>>,
    flags: Flags,
    path: PathBuf,
    carriers: Value,
    workdir: String,
    mut sent: u64,
) {
    let mut tick = tokio::time::interval(Duration::from_millis(25));
    loop {
        tick.tick().await;
        let Some(scope) = read_scope_fixture(&path) else {
            continue;
        };
        let Some(epoch) = scope["scope_epoch"].as_u64().filter(|epoch| *epoch > sent) else {
            continue;
        };
        let frame = Frame::build(
            FrameType::Request,
            flags,
            0,
            0,
            SCOPE_SYNC_CORR + epoch,
            scope_sync(&scope, &carriers, &workdir)
                .to_string()
                .into_bytes(),
        )
        .expect("scope fixture can be sent in one frame");
        if write_frame(&mut *writer.lock().await, &frame)
            .await
            .is_err()
        {
            return;
        }
        sent = epoch;
    }
}

/// Keep the tools provider's declared module capabilities (the manifest's
/// `capabilities.provides`, which the daemon catalog lists) at what the test process
/// last asked for. A case that needs the catalog to list exactly certain capabilities
/// for this provider, such as the system-text default cases, asks the test process; this
/// task long-polls it and sends the daemon a `catalog.update` with the provider's
/// unchanged roles and the asked-for capabilities. The daemon's reply is reported back
/// from the main loop, which reads every frame.
async fn follow_catalog_capabilities(
    writer: std::sync::Arc<tokio::sync::Mutex<tokio::net::tcp::OwnedWriteHalf>>,
    flags: Flags,
    roles: Value,
) {
    let mut sent = 0;
    loop {
        let wanted = match post("/catalog-capabilities", &json!({"sent": sent})).await {
            Ok((true, wanted)) => wanted,
            _ => {
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        let Some(version) = wanted["version"].as_u64().filter(|version| *version > sent) else {
            continue;
        };
        let update = json!({"op":"catalog.update","provides":roles,
            "capabilities":{"provides":wanted["provides"],"requires":[],"must_never_reach":[]}});
        let Ok(frame) = Frame::build(
            FrameType::Request,
            flags,
            0,
            0,
            CATALOG_UPDATE_CORR + version,
            serde_json::to_vec(&update).unwrap(),
        ) else {
            return;
        };
        if write_frame(&mut *writer.lock().await, &frame)
            .await
            .is_err()
        {
            return;
        }
        sent = version;
    }
}

/// The tools provider's answer to a catalog request's `system_text` item: a fixed text
/// composed for the tools this catalog serves. An item carrying plan-note text
/// gets that text back directly. Otherwise, when `fixture` names a session, the
/// provider reports the item or its absence to the test process before deciding
/// whether to return the default text.
async fn system_text_answer(
    fixture: Option<&str>,
    arguments: &Value,
    tools: &Value,
) -> Result<Option<Value>, Box<dyn std::error::Error + Send + Sync>> {
    // The plan-note fixture's system-text item carries the text it is answered with.
    if let Some(text) = arguments["system_text"]["params"]["plan_notes_text"].as_str() {
        let mut answer = system_text_of(text, tools);
        let params = &arguments["system_text"]["params"];
        if let Some(phase) = params["mid_run_stamp_phase"].as_str() {
            let dialect = match phase {
                "initial" => "1.0",
                "replacement" => "1.1",
                _ => return Err("unrecognized mid-run plan stamp phase".into()),
            };
            answer["rich_ui"] = json!({"dialect":dialect,"catalog_digest":answer["item_digest"]});
            let (ok, _) = post("/mid-run-stamp", &json!({"phase":phase,"answer":answer})).await?;
            if !ok {
                return Err("mid-run plan provider capture was refused".into());
            }
        }
        return Ok(Some(answer));
    }
    if let Some(session) = fixture {
        let (ok, _) = post(
            "/system-text-default/fetch",
            &json!({"session":session,"system_text":arguments.get("system_text")}),
        )
        .await?;
        if !ok {
            return Err("the system-text default fixture is not installed".into());
        }
    }
    if arguments.get("system_text").is_none() || fixture.is_none() {
        return Ok(None);
    }
    Ok(Some(system_text_of(
        "Conformance default system text.",
        tools,
    )))
}

/// A `system_text` answer carrying `text`, composed for the catalog's `tools`.
fn system_text_of(text: &str, tools: &Value) -> Value {
    let digest = cortexkit_role_tool_provider::catalog::system_text_digest(text);
    let mut names: Vec<&str> = tools
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    names.sort_unstable();
    json!({"text":text,"item_digest":digest,"preflight_digest":digest,"tool_names":names})
}

/// Write a module's daemon-attested identity (its id and launch nonce) to `path`, owner
/// only, for the test process to open routes in that module's name.
fn write_identity(
    path: &std::path::Path,
    id: &str,
    nonce: Value,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(
        serde_json::to_string(&json!({"module_id":id,"launch_nonce":nonce}))?.as_bytes(),
    )?;
    Ok(())
}

/// The module the owner's scope admits as a carrier to the harness, beside the owner
/// itself (the adapter's `scoped_session_start_stamps` names it).
const SCOPE_CARRIER: &str = "conformance-sender";

/// The compaction provider's answer to one compaction-provider (v2) request, which the
/// runner sends on the route it opens for a session whose plan names this module in its
/// `compaction_item`. It is the smallest faithful provider: Setup is answered `ready`, so
/// the provider manages the session and its model requests show part numbers; a notice
/// is acknowledged; a ride brings no view, so each request goes out with the view the
/// runner already has. It never summarizes. Any other method is refused by name.
fn compaction_answer(body: &Value, ty: &mut FrameType) -> Value {
    match body["method"].as_str() {
        Some("compaction.setup") => json!({"answer": "ready"}),
        Some("compaction.notice") => json!({"answer": "received"}),
        Some("compaction.ride") => json!({"answer": "nothing"}),
        other => {
            *ty = FrameType::Error;
            json!({"code": "invalid_request",
                "message": format!("the conformance compaction provider serves no {other:?}")})
        }
    }
}

/// The module id of the model catalog the runner asks for a model's facts.
const MODEL_CATALOG: &str = "fusiform";

/// The stand-in catalog answers for the named model. Temperature tests need the wider
/// range, and the effort-only case declares efforts that preserve the cache.
fn catalog_answer(body: &Value, ty: &mut FrameType) -> Value {
    let asked = &body["arguments"];
    match (
        body["name"].as_str(),
        asked["provider_id"].as_str(),
        asked["model_id"].as_str(),
    ) {
        (Some("catalog.status"), _, _) => {
            json!({"source": "conformance", "catalog_version": 1, "model_count": 1,
                "era_count": 1, "recent_polls": []})
        }
        (Some("catalog.get"), Some(provider), Some(model)) => {
            let mut facts = json!({"capability.temperature": true,
                "limit.temperature_min": 0.0, "limit.temperature_max": 2.0});
            if std::env::var("CONFORMANCE_EFFORT_CACHE").as_deref() == Ok("1") {
                facts["capability.effort_change_cache"] = json!(true);
                facts["capability.reasoning_options"] =
                    json!([{"type":"effort","values":["medium","high"]}]);
            }
            json!({"source": "conformance", "resolved_at_ms": 1, "catalog_version": 1,
            "models": {format!("{provider}/{model}"): facts}})
        }
        (name, ..) => {
            *ty = FrameType::Error;
            json!({"code": "invalid_request",
                "message": format!("the conformance model catalog can't answer {name:?}")})
        }
    }
}

fn scripted_tool_reply(ok: bool, result: Value, ty: &mut FrameType) -> Value {
    if !ok {
        if result["code"] == SCRIPTED_TOOL_ERROR {
            *ty = FrameType::Error;
            return result;
        }
        if let Some(body) = result.get(LEGACY_ERROR_RESULT) {
            // The model's HTTP 409 marks a scripted override. The provider sends a
            // failed tool body in a Response frame, not an Error frame.
            let mut reply = match body {
                Value::Object(_) => body.clone(),
                Value::String(text) => json!({"output": text}),
                _ => json!({"output": body.to_string()}),
            };
            reply["isError"] = json!(true);
            return reply;
        }
    }
    scripted_tool_result(result)
}

fn scripted_tool_result(result: Value) -> Value {
    if let Some(result) = result.get(MCP_RESULT) {
        return result.clone();
    }
    // A scripted string is the tool's text, not a JSON string literal. Quoting it
    // changes both the stored bytes and the offsets that reference reads expose.
    let text = result
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| result.to_string());
    json!({"content":[{"type":"text","text":text}],"isError":false})
}

fn native_pi_head_plan(session: &Value) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    let name = session
        .as_str()
        .filter(|name| {
            !name.is_empty()
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        })
        .ok_or("invalid native Pi session id")?;
    let folder = PathBuf::from(
        std::env::var_os("CONFORMANCE_HEAD_PLANS").ok_or("no native Pi plans folder")?,
    );
    let plan: Value = serde_json::from_slice(&std::fs::read(folder.join(format!("{name}.json")))?)?;
    // The test owner already admits the runner to its tool provider under this scope.
    // Applying a plan here never adopts the head; the operation under test does that.
    Ok(json!({"result":{"plan":plan,"scope":{"selector":{
        "owner":{"kind":"reserved","module_id":"conformance-owner"},
        "ref":"conformance","scope_epoch":1}}}}))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let nonce = subc_os::launch_nonce()?.ok_or("provider must be supervised")?;
    let id = std::env::var("SUBC_MODULE_ID")?;
    let mid_run_model = std::env::var("CONFORMANCE_MID_RUN_MODEL").as_deref() == Ok("1");
    let withdrawal = std::env::var_os("CONFORMANCE_CARD_WITHDRAWAL").is_some();
    let spending_waits = std::env::var_os("CONFORMANCE_SPENDING_WAITS").is_some();
    let thalamus_harness_module::cli::Command::Run(path) =
        thalamus_harness_module::cli::parse(std::env::args_os().skip(1))?
    else {
        return Err("expected --subc".into());
    };
    let config = connection_file::read(&path)?;
    let endpoint = &config.endpoints[0];
    let mut stream =
        tokio::net::TcpStream::connect((endpoint.host.as_str(), endpoint.port)).await?;
    authenticate_client(&mut stream, &config, Duration::from_secs(3)).await?;
    let flags = Flags::new(false, Priority::Interactive, false);
    let provides = if id == "conformance-routing" {
        let mut provides = json!([{"role":"management_surface","operations":[{"name":"role.describe","kind":"query"},{"name":"route.pool_block","kind":"query"},{"name":"route.account_for","kind":"mutate"},{"name":"route.account_observe","kind":"mutate"},{"name":"budget.verdict","kind":"mutate"},{"name":"budget.release","kind":"mutate"}],
            "config_schema":{"type":"object"},"observability":[],"identity_scope":[],"concurrency":"module_managed"}]);
        if mid_run_model || withdrawal {
            provides[0]["operations"]
                .as_array_mut()
                .unwrap()
                .push(json!({"name":"route.account_release","kind":"mutate"}));
        }
        if withdrawal {
            provides[0]["operations"]
                .as_array_mut()
                .unwrap()
                .push(json!({"name":"budget.withdraw","kind":"mutate"}));
        }
        provides
    } else if matches!(
        id.as_str(),
        "conformance-compaction" | "conformance-stop-outsider" | MODEL_CATALOG
    ) {
        json!([{"role":"tool_provider","tools":[],"identity_scope":[],"concurrency":"module_managed","emits_push":false,"sub_supervises":false}])
    } else if matches!(
        id.as_str(),
        "conformance-tools" | "conformance-route-target"
    ) {
        json!([{"role":"tool_provider","tools":[{"name":"conformance_echo","execution_mode":"pure","schema":{"type":"object"}}],"identity_scope":[],"concurrency":"module_managed","emits_push":false,"sub_supervises":false}])
    } else if id == "prefrontal-core" {
        json!([{"role":"management_surface","operations":[{"name":"runner_head.attach","kind":"query"}],
            "config_schema":{"type":"object"},"observability":[],"identity_scope":[],"concurrency":"module_managed"}])
    } else {
        json!([])
    };
    let capabilities = if id == "conformance-routing" {
        if std::env::var_os("CONFORMANCE_MODEL_ADDRESS").is_some() {
            vec!["routing/v1", "budget/v1", "budget-unpriced-extend/v1"]
        } else {
            vec!["routing/v1"]
        }
    } else if matches!(
        id.as_str(),
        "conformance-tools"
            | "conformance-compaction"
            | "conformance-stop-outsider"
            | "conformance-route-target"
    ) {
        vec!["stop-session/v1"]
    } else {
        vec![]
    };
    let hello = json!({"manifest":{"module_id":id,"module_version":"0.1.0","protocol_ver":2,"provides":provides,"capabilities":{"provides":capabilities,"requires":[],"must_never_reach":[]}},"protocol_ver":2,"launch_nonce":nonce.value()});
    write_frame(
        &mut stream,
        &Frame::build(
            FrameType::Hello,
            flags,
            0,
            0,
            1,
            serde_json::to_vec(&hello)?,
        )?,
    )
    .await?;
    let ack = read_frame(&mut stream).await?.ok_or("no HELLO_ACK")?;
    if ack.header.ty != FrameType::HelloAck {
        return Err(format!("HELLO refused: {:?}", ack.header.ty).into());
    }
    // The tool provider and the command-collision provider are supervised peers; the
    // remaining fixture modules own the caller scopes.
    let owner = !matches!(
        id.as_str(),
        "conformance-tools"
            | "conformance-compaction"
            | "conformance-stop-outsider"
            | "conformance-route-target"
            | "conformance-routing"
            | "prefrontal-core"
            | MODEL_CATALOG
    );
    let scope_fixture = std::env::var_os("CONFORMANCE_SCOPE_FIXTURE").map(PathBuf::from);
    let mut initial_epoch = 1;
    let mut carriers = json!([]);
    let mut workdir = String::new();
    if owner {
        // Under protocol 0.34 a route bind carries no project, and the runner takes a
        // new session's folder only from its scope, so the owner's scope names it.
        workdir = std::env::var("CONFORMANCE_WORKDIR")?;
        // The harness may open to any module: the kit makes up the names of its scripted
        // step-transform providers while a case runs (`tests/support/step_hooks.rs`).
        let mut modules =
            vec![json!({"principal":{"kind":"reserved","module_id":"thalamus-harness"}})];
        // The owner's scope also admits one other module as a carrier to the harness, so
        // a case can open a non-owner's route under the owner's plain scope (the adapter's
        // `scoped_session_start_stamps`). The daemon stamps that route with the carrier as
        // its principal and the owner's scope. The compaction provider is admitted to the
        // harness too, as a session's compaction provider calls back the runner under the
        // session's scope (`compaction-runner/v1`, such as `session.entries`).
        if id == "conformance-owner" {
            modules.push(json!({"principal":{"kind":"reserved","module_id":SCOPE_CARRIER},"targets":["thalamus-harness"]}));
            modules.push(json!({"principal":{"kind":"reserved","module_id":"conformance-compaction"},"targets":["thalamus-harness"]}));
        }
        carriers = json!(modules);
        let scope = scope_fixture
            .as_deref()
            .and_then(read_scope_fixture)
            .unwrap_or_else(|| json!({"scope_epoch":1,"kind":"head","workdir":workdir}));
        initial_epoch = scope["scope_epoch"]
            .as_u64()
            .ok_or("missing fixture epoch")?;
        let sync = scope_sync(&scope, &carriers, &workdir);
        write_frame(
            &mut stream,
            &Frame::build(
                FrameType::Request,
                flags,
                0,
                0,
                2,
                serde_json::to_vec(&sync)?,
            )?,
        )
        .await?;
    }
    // The compaction provider publishes its daemon-attested identity as the scope owners
    // do, so the adapter can make the provider's `compaction-runner/v1` reads in its name.
    // The adapter waits for the model catalog or router before the first run that uses it.
    if matches!(
        id.as_str(),
        "conformance-compaction" | "conformance-routing" | MODEL_CATALOG
    ) {
        if let Ok(path) = std::env::var("CONFORMANCE_IDENTITY") {
            write_identity(&PathBuf::from(path), &id, json!(nonce.value()))?;
        }
    }
    let (mut reader, writer) = stream.into_split();
    let writer = std::sync::Arc::new(tokio::sync::Mutex::new(writer));
    if let Some(path) = scope_fixture.clone() {
        tokio::spawn(follow_scope_fixture(
            writer.clone(),
            flags,
            path,
            carriers,
            workdir,
            initial_epoch,
        ));
    }
    if id == "conformance-tools" {
        tokio::spawn(follow_catalog_capabilities(
            writer.clone(),
            flags,
            provides.clone(),
        ));
    }
    let mut bindings = std::collections::BTreeMap::new();
    while let Some(request) = read_frame(&mut reader).await? {
        if owner
            && request.header.channel == 0
            && (request.header.corr == 2
                || (SCOPE_SYNC_CORR..CATALOG_UPDATE_CORR).contains(&request.header.corr))
            && matches!(request.header.ty, FrameType::Response | FrameType::Error)
        {
            let response: Value = serde_json::from_slice(&request.body)?;
            let initial = request.header.corr == 2;
            if initial {
                if response["results"][0]["outcome"] != "created" {
                    return Err(format!("scope sync failed: {response}").into());
                }
                write_identity(
                    &PathBuf::from(std::env::var("CONFORMANCE_IDENTITY")?),
                    &id,
                    json!(nonce.value()),
                )?;
            }
            if let Some(path) = &scope_fixture {
                let epoch = if initial {
                    initial_epoch
                } else {
                    request.header.corr - SCOPE_SYNC_CORR
                };
                let ack = path.with_extension("ack");
                let temp = ack.with_extension("tmp-ack");
                std::fs::write(
                    &temp,
                    json!({"epoch":epoch, "response":response}).to_string(),
                )?;
                std::fs::rename(temp, ack)?;
            }
            continue;
        }
        if let Ok(path) = std::env::var("CONFORMANCE_WIRE_LOG") {
            use std::io::Write;
            let mut log = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)?;
            writeln!(
                log,
                "{:?} {}",
                request.header.ty,
                String::from_utf8_lossy(&request.body)
            )?;
        }
        // The daemon's answer to one of this provider's own `catalog.update` requests:
        // tell the test process whether the capabilities it asked for are installed.
        if request.header.channel == 0
            && request.header.corr >= CATALOG_UPDATE_CORR
            && matches!(request.header.ty, FrameType::Response | FrameType::Error)
        {
            let version = request.header.corr - CATALOG_UPDATE_CORR;
            let installed = request.header.ty == FrameType::Response;
            let detail = String::from_utf8_lossy(&request.body).into_owned();
            tokio::spawn(async move {
                let _ = post(
                    "/catalog-capabilities/installed",
                    &json!({"version": version, "installed": installed, "detail": detail}),
                )
                .await;
            });
            continue;
        }
        if request.header.ty != FrameType::Request && request.header.ty != FrameType::Ping {
            continue;
        }
        let writer = writer.clone();
        let id = id.clone();
        let body: Value = serde_json::from_slice(&request.body).unwrap_or(Value::Null);
        if body["op"] == "route.bind" {
            if let (Some(channel), Some(epoch)) =
                (body["route_channel"].as_u64(), body["epoch"].as_u64())
            {
                bindings.insert((channel, epoch), body.clone());
            }
        }
        let bind = bindings
            .get(&(request.header.channel as u64, request.header.epoch as u64))
            .cloned()
            .unwrap_or(Value::Null);
        let route_identity = bind["identity"].clone();
        // A held tool call must not block route binds, health checks or sibling calls.
        tokio::spawn(async move {
            let mut ty = if request.header.ty == FrameType::Ping {
                FrameType::Pong
            } else {
                FrameType::Response
            };
            let response = if ty == FrameType::Pong {
                json!(null)
            } else if body["op"] == "route.bind" {
                json!({"op":"route.bind"})
            } else if body["op"] == "health.check" {
                json!({"status":"ok","reason":null,"metrics":{}})
            } else if id == "conformance-routing" && withdrawal {
                match post(
                    "/card-withdrawal",
                    &json!({"method":body["method"],
                    "params":body["params"], "runner":bind["principal"]["module_id"],
                    "consumer_capabilities":bind["consumer_capabilities"]}),
                )
                .await
                {
                    Ok((true, reply)) => reply,
                    Ok((false, refusal)) => {
                        ty = FrameType::Error;
                        refusal
                    }
                    Err(error) => {
                        ty = FrameType::Error;
                        json!({"code":"fixture_failed","message":error.to_string()})
                    }
                }
            } else if id == "conformance-routing" {
                let params = &body["params"];
                match body["method"].as_str() {
                    Some("role.describe") => {
                        let mut reply = json!({"result":{"role":"routing","version":1,"capabilities":["service_tier","pool_block_runner","account_for_card"],"ops":["role.describe","route.pool_block","route.account_for","route.account_observe"],"consumers":[],"requirement_fields":[],"detail_supported":false}});
                        if spending_waits {
                            reply["result"]["capabilities"]
                                .as_array_mut()
                                .unwrap()
                                .push(json!("account_continue_billing"));
                        }
                        if mid_run_model {
                            reply["result"]["capabilities"]
                                .as_array_mut()
                                .unwrap()
                                .push(json!("account_release"));
                            reply["result"]["ops"]
                                .as_array_mut()
                                .unwrap()
                                .push(json!("route.account_release"));
                        }
                        reply
                    }
                    Some(method @ ("route.account_observe" | "route.account_release"))
                        if mid_run_model || spending_waits =>
                    {
                        match post("/routing", &json!({"method":method,"params":params})).await {
                            Ok((true, result)) => json!({"result":result}),
                            Ok((false, refusal)) => {
                                ty = FrameType::Error;
                                refusal
                            }
                            Err(error) => {
                                ty = FrameType::Error;
                                json!({"code":"fixture_failed","message":error.to_string()})
                            }
                        }
                    }
                    Some(
                        method @ ("route.pool_block" | "route.account_for" | "budget.verdict"),
                    ) if std::env::var_os("CONFORMANCE_MODEL_ADDRESS").is_some() => {
                        match post("/routing", &json!({"method":method,"params":params})).await {
                            // The scripted Spending Tracker received the question but did not answer.
                            Ok((true, Value::Null)) => return,
                            Ok((true, result)) => json!({"result":result}),
                            Ok((false, refusal)) => {
                                ty = FrameType::Error;
                                refusal
                            }
                            Err(error) => {
                                ty = FrameType::Error;
                                json!({"code":"fixture_failed","message":error.to_string()})
                            }
                        }
                    }
                    Some("route.pool_block") => json!({"result":{"blocked":false}}),
                    Some("budget.release") => json!({"result":{"released":true}}),
                    Some("route.account_for") => {
                        let mut answer = json!({"account":{"account_id":"kit-account","credential_id":"kit-credential","method":"chatgpt","provider":"openai"},"admission":{"state":"committed","id":params["admission_id"]}});
                        if let Some(tier) = params.get("service_tier") {
                            answer["service_tier_chosen"] = tier.clone();
                        }
                        json!({"result":answer})
                    }
                    _ => json!({"result":{}}),
                }
            } else if id == "prefrontal-core" && body["method"] == "runner_head.attach" {
                match native_pi_head_plan(&body["params"]["session"]) {
                    Ok(reply) => reply,
                    Err(error) => {
                        ty = FrameType::Error;
                        json!({"code":"fixture_failed","message":error.to_string()})
                    }
                }
            } else if id == MODEL_CATALOG {
                catalog_answer(&body, &mut ty)
            } else if body["name"] == "tool.stop_session" {
                match post(
                    "/stop-all",
                    &json!({"provider":id,"bind":bind,"request":body}),
                )
                .await
                {
                    Ok((true, answer)) => answer,
                    Ok((false, answer)) => {
                        ty = FrameType::Error;
                        answer
                    }
                    Err(error) => {
                        ty = FrameType::Error;
                        json!({"code":"fixture_failed","message":error.to_string()})
                    }
                }
            } else if id == "conformance-tools" && body["name"] == "late_results.ack" {
                json!({})
            } else if id == "conformance-tools" && body["name"] == "tool.yield" {
                // A hand-back of a held call: the test process keeps the request and
                // answers it, after the case's release when the fixture withholds it.
                match post("/tool-yield", &json!({"request": body})).await {
                    Ok((true, answer)) => answer,
                    _ => {
                        ty = FrameType::Error;
                        json!({"code":"invalid_request","message":"scripted call-yield fixture unavailable"})
                    }
                }
            } else if id == "conformance-tools" && body["name"] == "tool.withdraw" {
                // Kept for the call-yield observations. The answer is the empty one that this
                // provider gives any request it doesn't serve, or the refusal that the case
                // asked for.
                match post("/tool-withdraw", &json!({"request": body})).await {
                    Ok((true, answer)) if answer["code"].is_string() => {
                        ty = FrameType::Error;
                        answer
                    }
                    _ => json!({}),
                }
            } else if id == "conformance-compaction" && body["method"].is_string() {
                compaction_answer(&body, &mut ty)
            } else if matches!(
                body["name"].as_str(),
                Some("user_command.invoke" | "late_results")
            ) {
                let path = if id == "conformance-tools" && body["name"] == "late_results" {
                    "/native-late"
                } else if body["name"] == "user_command.invoke" {
                    "/user-command/invoke"
                } else {
                    "/user-command/late"
                };
                match post(
                    path,
                    &json!({"session":route_identity["session"],"module":id,"request":body}),
                )
                .await
                {
                    Ok((true, answer)) => answer,
                    // The feed refused the pull's cursor: relay the refusal by its code, so
                    // the runner reads the feed again from the start.
                    Ok((false, answer)) if answer["code"] == "cursor_incarnation_changed" => {
                        ty = FrameType::Error;
                        answer
                    }
                    _ => {
                        ty = FrameType::Error;
                        json!({"code":"invalid_request","message":"scripted command fixture unavailable"})
                    }
                }
            } else if body["name"] == "tool.catalog" {
                let mut catalog = json!({"generation":"conformance-v1","catalog_digest":"conformance-v1","tools":[{"name":"conformance_echo","description":"Return the scripted conformance result","input_schema":{"type":"object","properties":{},"additionalProperties":true},"schema_digest":"a".repeat(64),"semantics":1,"capabilities":[]}]});
                if !matches!(
                    id.as_str(),
                    "conformance-tools" | "conformance-route-target"
                ) {
                    catalog["tools"] = json!([]);
                } else {
                    let fork_read_only = body["arguments"]["params"]["fork_read_only"] == true;
                    match post(
                        "/tool-definition",
                        &json!({"fork_read_only": fork_read_only}),
                    )
                    .await
                    {
                        Ok((true, definition)) => {
                            for field in ["input_schema", "schema_digest", "semantics"] {
                                catalog["tools"][0][field] = definition[field].clone();
                            }
                        }
                        _ => return,
                    }
                    if let Some(mode) = body["arguments"]["params"]["route_fixture"].as_str() {
                        let mut schema = json!({"type":"object","properties":{"marker":{"type":"string"}},"required":["marker"]});
                        if mode == "clash" {
                            schema["properties"]["machine"] = json!({"type":"string"});
                        }
                        catalog["tools"][0]["schema_digest"] = json!(
                            cortexkit_role_tool_provider::catalog::schema_digest(&schema).unwrap()
                        );
                        catalog["tools"][0]["input_schema"] = schema;
                        catalog["tools"][0]["semantics"] = json!(1);
                        catalog["tools"][0]["remote"] = json!(true);
                    }
                    if body["arguments"]["params"]["output_refs"] == true {
                        catalog["tools"][0]["input_schema"]["properties"]["data"] =
                            json!({"type":"string"});
                        catalog["tools"][0]["input_schema"]["properties"]["program"] =
                            json!({"type":"string"});
                        catalog["tools"][0]["reference_slots"] = json!([{"name":"data","kind":"token"},{"name":"program","kind":"source:rich-ui/1"}]);
                    }
                    catalog["capabilities"] = json!({"late_results":true});
                    // A legacy failure must be dispatched without negotiating tool-result/v1.
                    if body["arguments"]["params"][LEGACY_ERROR_RESULT] != true {
                        catalog["tools"][0]["result_format"] =
                            json!(ResultFormat::ToolResultV1.as_str());
                    }
                    // A call-yield case's plan asks for tools that can hand back: each
                    // carries the `call.yield/v1` tag, as the plan's composition lists it.
                    if body["arguments"]["params"]["call_yield"] == true {
                        catalog["tools"][0]["capabilities"] =
                            json!([cortexkit_role_tool_provider::CALL_YIELD_TOOL_TAG]);
                    }
                    // A tool item listing `tool_names` gets exactly those tools, in the
                    // scripted tool's shape: the kit's structured output cases offer
                    // `submit_result` beside it to see the runner refuse that name.
                    // A tool item naming `tool_description` gives its first tool that
                    // description: the signed-tool-change cases edit it mid-session.
                    let description = body["arguments"]["params"]["tool_description"].clone();
                    if let Some(names) = body["arguments"]["params"]["tool_names"].as_array() {
                        let template = catalog["tools"][0].clone();
                        catalog["tools"] = Value::Array(
                            names
                                .iter()
                                .map(|name| {
                                    let mut tool = template.clone();
                                    tool["name"] = name.clone();
                                    tool
                                })
                                .collect(),
                        );
                    }
                    if description.is_string() {
                        catalog["tools"][0]["description"] = description;
                    }
                    // A saved-output case's plan asks for a tool that opens saved outputs,
                    // beside the scripted one. No model ever calls it.
                    if body["arguments"]["params"]["output_read"] == true {
                        let mut reader = catalog["tools"][0].clone();
                        reader["name"] = json!("conformance_output_read");
                        reader["capabilities"] =
                            json!([cortexkit_role_tool_provider::OUTPUT_READ_TOOL_TAG]);
                        let tools = catalog["tools"].as_array_mut().expect("the scripted tool");
                        tools.push(reader);
                    }
                    if fork_read_only {
                        for tool in catalog["tools"].as_array_mut().into_iter().flatten() {
                            if matches!(
                                tool["name"].as_str(),
                                Some("conformance_echo" | "conformance_fork_unlisted")
                            ) {
                                tool["read_only"] = json!(true);
                            }
                        }
                    }
                }
                if let Some(session) = body["arguments"]["params"].get("user_command_fixture") {
                    match post(
                        "/user-command/catalog",
                        &json!({"session":session,"module":id}),
                    )
                    .await
                    {
                        Ok((true, commands)) => {
                            catalog["user_commands"] = commands;
                            catalog["capabilities"] = json!({"late_results":true});
                        }
                        _ => {
                            ty = FrameType::Error;
                            catalog = json!({"code":"invalid_request","message":"scripted command catalog unavailable"});
                        }
                    }
                }
                // A system-text default case names its session in the tool item's params:
                // the case observes each catalog request for it, and its plan's text item
                // is answered here.
                let fixture = body["arguments"]["params"]["system_text_default_fixture"].as_str();
                if id == "conformance-tools" && ty != FrameType::Error {
                    match system_text_answer(fixture, &body["arguments"], &catalog["tools"]).await {
                        Ok(Some(answer)) => catalog["system_text"] = answer,
                        Ok(None) => {}
                        Err(_) => {
                            ty = FrameType::Error;
                            catalog = json!({"code":"invalid_request","message":"scripted system text unavailable"});
                        }
                    }
                }
                if let Some(composition) = body["arguments"].get("composition") {
                    catalog["composition_digest"] = json!(
                        cortexkit_role_tool_provider::catalog::composition_digest(composition)
                            .unwrap()
                    );
                }
                catalog
            } else if matches!(
                body["name"].as_str(),
                Some(
                    "conformance_echo" | "conformance_fork_unmarked" | "conformance_fork_unlisted"
                )
            ) {
                match post(
                    "/tool",
                    &json!({"native_call":body,"bind":bind,"provider":id}),
                )
                .await
                {
                    Ok((false, result)) if result["cut_off"] == true => {
                        // Send Goodbye on the channel that carried the call without answering
                        // its correlation id. The provider connection stays open.
                        let goodbye = Frame::build(
                            FrameType::Goodbye,
                            Flags::new(false, Priority::Passive, false),
                            request.header.channel,
                            request.header.epoch,
                            0,
                            Vec::new(),
                        )
                        .unwrap();
                        let _ = write_frame(&mut *writer.lock().await, &goodbye).await;
                        return;
                    }
                    Ok((ok, result)) => scripted_tool_reply(ok, result, &mut ty),
                    Err(error) => {
                        json!({"content":[{"type":"text","text":error.to_string()}],"isError":true})
                    }
                }
            } else {
                json!({})
            };
            let frame = Frame::build(
                ty,
                flags,
                request.header.channel,
                request.header.epoch,
                request.header.corr,
                // A PONG is a header-only frame: the daemon rejects any body.
                if ty.is_pure_header() {
                    Vec::new()
                } else {
                    serde_json::to_vec(&response).unwrap()
                },
            )
            .unwrap();
            let _ = write_frame(&mut *writer.lock().await, &frame).await;
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        catalog_answer, compaction_answer, http_body, scripted_tool_reply, scripted_tool_result,
        MCP_RESULT,
    };
    use serde_json::json;
    use subc_protocol::FrameType;

    #[test]
    fn the_compaction_provider_is_ready_acknowledges_and_brings_no_view() {
        for (method, answer) in [
            ("compaction.setup", json!({"answer": "ready"})),
            ("compaction.notice", json!({"answer": "received"})),
            ("compaction.ride", json!({"answer": "nothing"})),
        ] {
            let mut ty = FrameType::Response;
            assert_eq!(
                compaction_answer(&json!({"method": method, "params": {}}), &mut ty),
                answer
            );
            assert_eq!(ty, FrameType::Response);
        }
        let mut ty = FrameType::Response;
        let refusal = compaction_answer(&json!({"method": "compaction.fold"}), &mut ty);
        assert_eq!(ty, FrameType::Error);
        assert_eq!(refusal["code"], "invalid_request");
    }

    #[test]
    fn the_model_catalog_knows_the_temperature_range_of_the_model_asked_about() {
        let mut ty = FrameType::Response;
        let answer = catalog_answer(
            &json!({"name": "catalog.get",
                "arguments": {"provider_id": "anthropic", "model_id": "claude-x"}}),
            &mut ty,
        );
        assert_eq!(ty, FrameType::Response);
        assert_eq!(
            answer["models"]["anthropic/claude-x"]["limit.temperature_max"],
            2.0
        );
        let refusal = catalog_answer(&json!({"name": "catalog.get", "arguments": {}}), &mut ty);
        assert_eq!(ty, FrameType::Error);
        assert_eq!(refusal["code"], "invalid_request");
    }

    #[test]
    fn scripted_string_outputs_keep_exact_bytes_and_marker_prefixes() {
        for text in [
            "stored-output-marker".to_owned(),
            "stored-output-marker\n\"quoted\" \\ tail".into(),
            format!("stored-output-marker{}", "x".repeat(1_048_576)),
        ] {
            let reply = scripted_tool_result(json!(text));
            let stored = reply["content"][0]["text"].as_str().unwrap();
            assert_eq!(stored.as_bytes(), text.as_bytes());
            assert!(stored.starts_with("stored-output-marker"));
            assert_eq!(stored.len(), text.len());
        }
    }

    #[test]
    fn scripted_objects_stay_json_and_explicit_mcp_results_stay_verbatim() {
        let object = json!({"marker":"object","number":7});
        assert_eq!(
            scripted_tool_result(object.clone())["content"][0]["text"],
            object.to_string()
        );
        let mcp = json!({"content":[{"type":"image","mimeType":"image/png","data":"aW1hZ2U="}],"structuredContent":{"sidecar":true}});
        assert_eq!(scripted_tool_result(json!({(MCP_RESULT):mcp})), mcp);
    }

    #[test]
    fn scripted_legacy_failure_is_a_failed_body_not_a_provider_error() {
        let body = json!({"legacy_error_result":"failed 😀\n"});
        let mut ty = FrameType::Response;
        assert_eq!(
            scripted_tool_reply(false, body.clone(), &mut ty),
            json!({"output":"failed 😀\n","isError":true})
        );
        assert_eq!(ty, FrameType::Response);
        let legacy_envelope = json!({"output":"failed 😀\n","isError":true});
        assert_eq!(
            scripted_tool_reply(
                false,
                json!({"legacy_error_result":legacy_envelope}),
                &mut ty,
            ),
            legacy_envelope
        );
        assert_eq!(ty, FrameType::Response);
        assert_eq!(
            scripted_tool_reply(true, body.clone(), &mut ty),
            scripted_tool_result(body)
        );
        let refusal = json!({"code":"scripted_tool_error","message":"refused"});
        assert_eq!(
            scripted_tool_reply(false, refusal.clone(), &mut ty),
            refusal
        );
        assert_eq!(ty, FrameType::Error);
    }

    #[test]
    fn a_chunked_response_body_is_joined_before_it_is_parsed() {
        let response = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/json\r\n\r\n5\r\n{\"a\":\r\n3\r\n42}\r\n0\r\n\r\n";
        let (ok, body) = http_body(response).unwrap();
        assert!(ok);
        assert_eq!(body, br#"{"a":42}"#);
    }

    #[test]
    fn a_plain_response_body_is_returned_as_sent_and_a_cut_chunk_is_an_error() {
        let (ok, body) =
            http_body(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 2\r\n\r\n{}").unwrap();
        assert!(!ok);
        assert_eq!(body, b"{}");
        assert!(
            http_body(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\na\r\n{}").is_err()
        );
    }
}
