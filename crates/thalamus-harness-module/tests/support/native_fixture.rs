//! A supervised fake scope owner/provider for private-daemon integration tests.
use serde_json::{json, Value};
use std::{io::Write, path::PathBuf};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};

#[cfg(all(target_os = "linux", feature = "real-routing"))]
mod approval_fixture;
mod module_secrets_fixture;
#[path = "native_fixture/questions.rs"]
mod questions;
#[cfg(all(target_os = "linux", feature = "real-routing"))]
mod routing_fixture;
mod turn_event_reader;

fn core_scope_sync() -> Value {
    let mut sync = json!({"op":"scope.sync","generation":1,"scopes":[
        {"ref":"not-carrier","scope_epoch":1,"kind":"head"},
        {"ref":"carrier","scope_epoch":1,"kind":"head","carriers":[{"principal":{"kind":"reserved","module_id":"thalamus-harness"},"targets":["aft","magic-context"]}]}]});
    if let Some(workdir) = std::env::var_os("FIXTURE_WORKDIR") {
        for scope in sync["scopes"].as_array_mut().unwrap() {
            scope["workdir"] = json!(PathBuf::from(&workdir));
        }
    }
    #[cfg(all(target_os = "linux", feature = "real-routing"))]
    if std::env::var_os("FIXTURE_ROUTING_SCOPE").is_some() {
        sync["scopes"][0]["carriers"] = json!([{"principal":{"kind":"reserved",
            "module_id":"thalamus-harness"},"targets":["aft","striatum","astrocyte"]}]);
    }
    sync
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let id = std::env::var("SUBC_MODULE_ID")?;
    #[cfg(all(target_os = "linux", feature = "real-routing"))]
    if let Some(root) = std::env::var_os("FIXTURE_APPROVAL_TRIAL") {
        return approval_fixture::run(&id, PathBuf::from(root)).await;
    }
    let thalamus_harness_module::cli::Command::Run(path) =
        thalamus_harness_module::cli::parse(std::env::args_os().skip(1))?
    else {
        return Err("fixture requires --subc <connection-file>".into());
    };
    if let Ok(key) = std::env::var("FIXTURE_TURN_EVENT_KEY") {
        return turn_event_reader::run(&path, &id, &key).await;
    }
    let nonce = subc_os::launch_nonce()?.expect("fixture must be supervised");
    let config = connection_file::read(&path)?;
    let endpoint = &config.endpoints[0];
    let mut stream =
        tokio::net::TcpStream::connect((endpoint.host.as_str(), endpoint.port)).await?;
    authenticate_client(&mut stream, &config, std::time::Duration::from_secs(2)).await?;
    let flags = Flags::new(false, Priority::Interactive, false);
    let mut manifest = json!({"module_id":id,"module_version":"0.1.0","protocol_ver":2,
        "provides":[{"role":"tool_provider","tools":[{"name":"read","execution_mode":"pure","schema":{"type":"object"}}],"identity_scope":[],"concurrency":"module_managed","emits_push":false,"sub_supervises":false}]});
    if id == "prefrontal-core" {
        manifest["provides"] = json!([]);
        if std::env::var_os("FIXTURE_HEAD_PLAN").is_some() {
            manifest["provides"] = json!([{"role":"management_surface",
                "operations":[{"name":"runner_head.attach","kind":"query"}],
                "config_schema":{"type":"object"},"observability":[],
                "identity_scope":[],"concurrency":"module_managed"}]);
        }
        if std::env::var_os("FIXTURE_CONTROL").is_some() {
            manifest["provides"] = json!([{"role":"management_surface",
                "operations":[{"name":"fixture.control","kind":"mutate"}],
                "config_schema":{"type":"object"},"observability":[],
                "identity_scope":[],"concurrency":"module_managed"}]);
        }
    }
    // The callers whose control request this fixture has sent on, by its correlation.
    let mut relayed = std::collections::HashMap::<u64, (u16, u32, u64)>::new();
    if id == "claustrum" {
        manifest["capabilities"] = json!({"provides":[subc_protocol::peer::CALLER_ATTESTATION_CAPABILITY],
            "requires":[],"must_never_reach":[]});
        manifest["provides"] = json!([{"role":"management_surface",
            "operations":[
                {"name":"module_secret.list","kind":"query"},
                {"name":"module_secret.get","kind":"query"},
                {"name":"module_secret.put","kind":"mutate"},
                {"name":"module_secret.delete","kind":"mutate"}
            ],"config_schema":{"type":"object"},"observability":[],
            "identity_scope":[],"concurrency":"module_managed"}]);
    }
    let vault_state = (id == "claustrum")
        .then(|| std::env::var_os("FIXTURE_VAULT_STATE").map(PathBuf::from))
        .flatten();
    #[cfg(all(target_os = "linux", feature = "real-routing"))]
    let mut routing = routing_fixture::Fixture::for_module(&id, &mut manifest);
    let mut secrets = match vault_state.as_deref() {
        Some(path) => module_secrets_fixture::Vault::load(path)?,
        None => module_secrets_fixture::Vault::default(),
    };
    // A test holds a restarted provider here, between its start and its registration.
    if let Some(hold) = std::env::var_os("FIXTURE_HOLD").map(PathBuf::from) {
        while hold.exists() {
            std::fs::write(hold.with_extension("held"), b"")?;
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }
    let hello = json!({"manifest":manifest,"protocol_ver":2,"launch_nonce":nonce.value()});
    write_frame(
        &mut stream,
        &Frame::build(
            FrameType::Hello,
            flags,
            0,
            0,
            1,
            hello.to_string().into_bytes(),
        )?,
    )
    .await?;
    let ack = read_frame(&mut stream).await?.expect("HELLO_ACK");
    assert_eq!(
        ack.header.ty,
        FrameType::HelloAck,
        "{}",
        String::from_utf8_lossy(&ack.body)
    );
    let evidence = PathBuf::from(std::env::var("FIXTURE_EVIDENCE")?);
    let mut permission = (id == "aft" && std::env::var("FIXTURE_QUESTIONS").as_deref() == Ok("1"))
        .then(questions::Fixture::default);
    if id == "prefrontal-core" {
        let sync = core_scope_sync();
        write_frame(
            &mut stream,
            &Frame::build(
                FrameType::Request,
                flags,
                0,
                0,
                2,
                sync.to_string().into_bytes(),
            )?,
        )
        .await?;
    }
    while let Some(request) = read_frame(&mut stream).await? {
        if request.header.ty == FrameType::Ping {
            write_frame(
                &mut stream,
                &Frame::build(
                    FrameType::Pong,
                    flags,
                    request.header.channel,
                    request.header.epoch,
                    request.header.corr,
                    vec![],
                )?,
            )
            .await?;
            continue;
        }
        if id == "prefrontal-core"
            && request.header.corr == 2
            && request.header.ty == FrameType::Error
        {
            return Err(format!(
                "scope.sync refused: {}",
                String::from_utf8_lossy(&request.body)
            )
            .into());
        }
        if id == "prefrontal-core"
            && request.header.corr == 2
            && request.header.ty == FrameType::Response
        {
            let mut body: Value = serde_json::from_slice(&request.body)?;
            assert_eq!(body["results"][0]["outcome"], "created", "{body}");
            assert_eq!(body["results"][1]["outcome"], "created", "{body}");
            // The test opener impersonates this supervised fake core only on
            // the private daemon. Never print its short-lived launch credential.
            body["consumer_identity"] = json!({"module_id":id,"launch_nonce":nonce.value()});
            #[cfg(unix)]
            let mut options = {
                use std::os::unix::fs::OpenOptionsExt;
                let mut options = std::fs::OpenOptions::new();
                options.mode(0o600);
                options
            };
            #[cfg(windows)]
            let mut options = broca_owner_only::OpenOptions::new();
            let mut file = options
                .write(true)
                .create(true)
                .truncate(true)
                .open(&evidence)?;
            file.write_all(body.to_string().as_bytes())?;
            continue;
        }
        if let Some((channel, epoch, corr)) = relayed.remove(&request.header.corr) {
            let answer =
                Frame::build(request.header.ty, flags, channel, epoch, corr, request.body)?;
            write_frame(&mut stream, &answer).await?;
            continue;
        }
        if let Some(permission) = &mut permission {
            if let Some(replies) = permission.answer(&request, flags)? {
                for reply in replies {
                    write_frame(&mut stream, &reply).await?;
                }
                continue;
            }
        }
        if request.header.ty != FrameType::Request {
            continue;
        }
        let body: Value = serde_json::from_slice(&request.body).unwrap_or(Value::Null);
        #[cfg(all(target_os = "linux", feature = "real-routing"))]
        if let Some((ty, answer)) = routing
            .as_mut()
            .and_then(|fixture| fixture.answer(&request, &body))
        {
            write_frame(
                &mut stream,
                &Frame::build(
                    ty,
                    flags,
                    request.header.channel,
                    request.header.epoch,
                    request.header.corr,
                    answer.to_string().into_bytes(),
                )?,
            )
            .await?;
            continue;
        }
        if body["method"] == "fixture.control" {
            // Only this connection may register the owner's scopes. The daemon's reply goes
            // back to the caller.
            let corr = 1000 + request.header.corr + (u64::from(request.header.channel) << 32);
            let caller = &request.header;
            relayed.insert(corr, (caller.channel, caller.epoch, caller.corr));
            let control = body["params"].to_string().into_bytes();
            let control = Frame::build(FrameType::Request, flags, 0, 0, corr, control)?;
            write_frame(&mut stream, &control).await?;
            continue;
        }
        if id == "claustrum" {
            let (ty, response) = if let Some(response) =
                secrets.control(request.header.channel, request.header.epoch, &body)
            {
                (FrameType::Response, response)
            } else if std::env::var_os("FIXTURE_VAULT_READY")
                .is_some_and(|path| !std::path::Path::new(&path).exists())
            {
                // Older vaults send this transport refusal without an error class,
                // rather than the absent-item response not_found.
                (
                    FrameType::Error,
                    json!({"code":"unknown_method","message":"stand-in vault not ready"}),
                )
            } else {
                let response = secrets.answer_with_state(
                    request.header.channel,
                    request.header.epoch,
                    &body,
                    vault_state.as_deref(),
                )?;
                std::fs::write(&evidence, secrets.metadata().to_string())?;
                (FrameType::Response, response)
            };
            write_frame(
                &mut stream,
                &Frame::build(
                    ty,
                    flags,
                    request.header.channel,
                    request.header.epoch,
                    request.header.corr,
                    response.to_string().into_bytes(),
                )?,
            )
            .await?;
            continue;
        }
        if id == "magic-context" && body["op"] != "route.bind" && body["op"] != "health.check" {
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(evidence.with_extension("bytes"))?;
            file.write_all(&request.body)?;
            write_frame(
                &mut stream,
                &Frame::build(
                    FrameType::Response,
                    flags,
                    request.header.channel,
                    request.header.epoch,
                    request.header.corr,
                    request.body,
                )?,
            )
            .await?;
            continue;
        }
        let response = if body["op"] == "route.bind" {
            let bindings =
                if id == "prefrontal-core" && std::env::var_os("FIXTURE_HEAD_PLAN").is_some() {
                    evidence.with_extension("bindings")
                } else {
                    evidence.clone()
                };
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(bindings)?;
            writeln!(file, "{body}")?;
            json!({"op":"route.bind"})
        } else if id == "prefrontal-core"
            && body["method"] == "runner_head.attach"
            && std::env::var_os("FIXTURE_HEAD_PLAN").is_some()
        {
            let plan: Value = serde_json::from_slice(&std::fs::read(
                std::env::var_os("FIXTURE_HEAD_PLAN").unwrap(),
            )?)?;
            json!({"result":{"plan":plan,"scope":{"selector":{"owner":{"kind":"reserved","module_id":"prefrontal-core"},"ref":"not-carrier","scope_epoch":1}}}})
        } else if body["name"] == "tool.catalog" {
            json!({"generation":"fixture","catalog_digest":"fixture","tools":[{"name":"read","description":"Fixture file reader","input_schema":{"type":"object","properties":{"filePath":{"type":"string"}}},"schema_digest":"a".repeat(64),"semantics":1,"capabilities":["code.read/v1"]}]})
        } else if body["name"] == "read" {
            #[cfg(all(target_os = "linux", feature = "real-routing"))]
            if let Some(root) = std::env::var_os("FIXTURE_APPROVAL_TOOL_GATE") {
                approval_fixture::wait_for_held_step(PathBuf::from(root), &body).await;
            }
            json!({"content":[{"type":"text","text":"SCOPED_OWNER_EXECUTED"}],"isError":false})
        } else if body["op"] == "health.check" {
            json!({"status":"ok","reason":null,"metrics":{}})
        } else {
            json!({})
        };
        write_frame(
            &mut stream,
            &Frame::build(
                FrameType::Response,
                flags,
                request.header.channel,
                request.header.epoch,
                request.header.corr,
                response.to_string().into_bytes(),
            )?,
        )
        .await?;
    }
    Ok(())
}
