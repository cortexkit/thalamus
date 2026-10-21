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
    let boundary = response
        .windows(4)
        .position(|p| p == b"\r\n\r\n")
        .ok_or("missing HTTP headers")?;
    let ok = response.starts_with(b"HTTP/1.1 200") || response.starts_with(b"HTTP/1.0 200");
    Ok((ok, serde_json::from_slice(&response[boundary + 4..])?))
}

async fn tool(arguments: Value) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    Ok(post("/tool", &arguments).await?.1)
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
        // No views are announced, so a view request names none, and a ride brings none.
        "view.get" => {
            Some(json!({"answer": "refuse", "code": "unknown_version", "reason": "no views"}))
        }
        "compaction.ride" => Some(json!({"answer": "nothing"})),
        _ => None,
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
    let provides = if id == "conformance-compaction" {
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
    // Every module but the two providers is a scope owner.
    let owner = !matches!(id.as_str(), "conformance-tools" | "conformance-compaction");
    if owner {
        let sync = json!({"op":"scope.sync","generation":1,"scopes":[{"ref":"conformance","scope_epoch":1,"kind":"head","carriers":[{"principal":{"kind":"reserved","module_id":"thalamus-harness"},"targets":["conformance-tools","conformance-compaction"]}]}]});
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
                bindings.insert((channel, epoch), body["identity"].clone());
            }
        }
        let route_identity = bindings
            .get(&(request.header.channel as u64, request.header.epoch as u64))
            .cloned()
            .unwrap_or(Value::Null);
        // A held tool call must not block route binds, health checks or sibling calls.
        tokio::spawn(async move {
            let mut ty = if request.header.ty == FrameType::Ping {
                FrameType::Pong
            } else {
                FrameType::Response
            };
            let response = if ty == FrameType::Pong {
                json!(null)
            } else if body.get("method").is_some() && id == "conformance-compaction" {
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
            } else if matches!(
                body["name"].as_str(),
                Some("user_command.invoke" | "late_results")
            ) {
                let path = if body["name"] == "user_command.invoke" {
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
                match tool(body["arguments"].clone()).await {
                    Ok(result) => {
                        json!({"content":[{"type":"text","text":result.to_string()}],"isError":false})
                    }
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
