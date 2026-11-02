//! Supervised scope owners, the scripted tool provider and the scripted compaction
//! provider for the private daemon.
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

async fn tool(arguments: Value) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    Ok(post("/tool", &arguments).await?.1)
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

/// The scripted compaction provider's answer to one request on its route, or `None`
/// when the call must fail without an answer.
async fn compaction(body: &Value, route_identity: &Value) -> Option<Value> {
    match body["method"].as_str()? {
        "role.describe" => Some(json!({
            "majors": [{"version": "compaction-provider/v1",
                "ops": ["role.describe", "compaction.setup", "view.get", "compaction.ride"]}],
            "implementation_version": "conformance-scripted",
            "capabilities": []
        })),
        "compaction.setup" => match post(
            "/compaction/setup",
            &json!({"setup":body["params"], "route_identity":route_identity}),
        )
        .await
        {
            Ok((true, answer)) => Some(answer),
            _ => None,
        },
        "view.get" => {
            let answer = published_view(&body["params"]);
            post(
                "/compaction/view-get",
                &json!({"request":body["params"],"route_identity":route_identity,"answer":answer}),
            )
            .await
            .ok()?;
            Some(answer)
        }
        "compaction.ride" => Some(json!({"answer": "nothing"})),
        _ => None,
    }
}

fn published_view(params: &Value) -> Value {
    let view = (|| {
        let reference = params["session_ref"].as_str()?;
        // Session references are hashes, not filesystem paths supplied by a caller.
        if reference.len() != 32 || !reference.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let version = params["view_version"].as_u64()?;
        let root = std::env::var_os("CONFORMANCE_VIEWS")?;
        let bytes = std::fs::read(
            PathBuf::from(root)
                .join(reference)
                .join(format!("{version}.json")),
        )
        .ok()?;
        serde_json::from_slice::<Value>(&bytes).ok()
    })();
    match view {
        Some(view) => json!({"answer":"view","view":view}),
        None => json!({"answer":"refuse","code":"unknown_version","reason":"view not published"}),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let nonce = subc_os::launch_nonce()?.ok_or("provider must be supervised")?;
    let id = std::env::var("SUBC_MODULE_ID")?;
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
    let provides = if matches!(id.as_str(), "conformance-compaction" | "magic-context") {
        json!([{"role":"tool_provider","tools":[],"identity_scope":[],"concurrency":"module_managed","emits_push":false,"sub_supervises":false}])
    } else if id == "conformance-tools" {
        json!([{"role":"tool_provider","tools":[{"name":"conformance_echo","execution_mode":"pure","schema":{"type":"object"}}],"identity_scope":[],"concurrency":"module_managed","emits_push":false,"sub_supervises":false}])
    } else {
        json!([])
    };
    let hello = json!({"manifest":{"module_id":id,"module_version":"0.1.0","protocol_ver":2,"provides":provides},"protocol_ver":2,"launch_nonce":nonce.value()});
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
    // The tool provider, compaction provider and command-collision provider are
    // supervised peers; the remaining fixture modules own the caller scopes.
    let owner = !matches!(
        id.as_str(),
        "conformance-tools" | "conformance-compaction" | "magic-context"
    );
    if owner {
        // Under protocol 0.34 a route bind carries no project, and the runner takes a
        // new session's folder only from its scope, so the owner's scope names it.
        let workdir = std::env::var("CONFORMANCE_WORKDIR")?;
        let sync = json!({"op":"scope.sync","generation":1,"scopes":[{"ref":"conformance","scope_epoch":1,"kind":"head","workdir":workdir,"carriers":[{"principal":{"kind":"reserved","module_id":"thalamus-harness"},"targets":["conformance-tools","conformance-compaction","magic-context"]}]}]});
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
    let (mut reader, writer) = stream.into_split();
    let writer = std::sync::Arc::new(tokio::sync::Mutex::new(writer));
    let mut bindings = std::collections::BTreeMap::new();
    while let Some(request) = read_frame(&mut reader).await? {
        if request.header.ty == FrameType::Response && request.header.corr == 2 && owner {
            let response: Value = serde_json::from_slice(&request.body)?;
            if response["results"][0]["outcome"] != "created" {
                return Err(format!("scope sync failed: {response}").into());
            }
            let path = PathBuf::from(std::env::var("CONFORMANCE_IDENTITY")?);
            use std::io::Write;
            use std::os::unix::fs::OpenOptionsExt;
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(path)?;
            file.write_all(
                serde_json::to_string(&json!({"module_id":id,"launch_nonce":nonce.value()}))?
                    .as_bytes(),
            )?;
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
            } else if body.get("method").is_some()
                && matches!(id.as_str(), "conformance-compaction" | "magic-context")
            {
                // A call the script makes unavailable fails without an answer.
                match compaction(&body, &route_identity).await {
                    Some(answer) => answer,
                    None => {
                        ty = FrameType::Error;
                        json!({"code":"unavailable","message":"scripted compaction provider unavailable"})
                    }
                }
            } else if body["op"] == "route.bind" {
                json!({"op":"route.bind"})
            } else if body["op"] == "health.check" {
                json!({"status":"ok","reason":null,"metrics":{}})
            } else if id == "conformance-tools" && body["name"] == "late_results.ack" {
                json!({})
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
                    _ => {
                        ty = FrameType::Error;
                        json!({"code":"invalid_request","message":"scripted command fixture unavailable"})
                    }
                }
            } else if body["name"] == "tool.catalog" {
                let mut catalog = json!({"generation":"conformance-v1","catalog_digest":"conformance-v1","tools":[{"name":"conformance_echo","description":"Return the scripted conformance result","input_schema":{"type":"object","properties":{},"additionalProperties":true},"schema_digest":"a".repeat(64),"semantics":1,"capabilities":[]}]});
                if id != "conformance-tools" {
                    catalog["tools"] = json!([]);
                } else {
                    match post("/tool-definition", &json!({})).await {
                        Ok((true, definition)) => {
                            for field in ["input_schema", "schema_digest", "semantics"] {
                                catalog["tools"][0][field] = definition[field].clone();
                            }
                        }
                        _ => return,
                    }
                    if body["arguments"]["params"]["output_refs"] == true {
                        catalog["tools"][0]["input_schema"]["properties"]["data"] =
                            json!({"type":"string"});
                        catalog["tools"][0]["input_schema"]["properties"]["program"] =
                            json!({"type":"string"});
                        catalog["tools"][0]["reference_slots"] = json!([{"name":"data","kind":"token"},{"name":"program","kind":"source:rich-ui/1"}]);
                    }
                    catalog["capabilities"] = json!({"late_results":true});
                    catalog["tools"][0]["result_format"] = json!(
                        cortexkit_role_tool_provider::result::ResultFormat::ToolResultV1.as_str()
                    );
                    // A tool item listing `tool_names` gets exactly those tools, in the
                    // scripted tool's shape: the kit's structured output cases offer
                    // `submit_result` beside it to see the runner refuse that name.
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
                if let Some(composition) = body["arguments"].get("composition") {
                    catalog["composition_digest"] = json!(
                        cortexkit_role_tool_provider::catalog::composition_digest(composition)
                            .unwrap()
                    );
                }
                catalog
            } else if body["name"] == "conformance_echo" {
                match tool(json!({"native_call":body,"bind":bind})).await {
                    Ok(result) => scripted_tool_result(result),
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
    use super::{http_body, scripted_tool_result, MCP_RESULT};
    use serde_json::json;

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
