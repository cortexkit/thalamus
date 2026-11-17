//! Replies settle the request with the matching correlation ID; Push notifications
//! arrive independently. Dropping a waiting caller sends Cancel to the owner,
//! because abandoning a local future alone would leave its command running.
use super::*;
use cortexkit_role_tool_provider::{CALL_YIELD_V1, HELD_REPLY_V1, TOOL_RESULT_V1_CAPABILITY};
use std::{
    collections::HashMap,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};
use subc_protocol::{BindIdentity, ErrorBody, Flags, Frame, FrameType, Priority, RouteTarget};
use subc_transport::{auth::authenticate_client, connection_file, read_frame, write_frame};
use tokio::{net::TcpStream, time::timeout};

pub(super) async fn modules(connection: &Path) -> Result<Vec<String>, Outcome> {
    provider_modules(&catalog(connection).await?)
}

pub(super) async fn system_text_default_modules(connection: &Path) -> Result<Vec<String>, Outcome> {
    system_text_default_providers(&catalog(connection).await?)
}

pub(super) async fn modules_providing(
    connection: &Path,
    capability: &str,
) -> Result<Vec<String>, Outcome> {
    providers_of(&catalog(connection).await?, capability)
}

/// The catalog's modules that list `capability` in `capabilities.provides`.
pub(super) fn providers_of(catalog: &Value, capability: &str) -> Result<Vec<String>, Outcome> {
    let rows = catalog["modules"]
        .as_array()
        .ok_or_else(Outcome::unavailable)?;
    Ok(rows
        .iter()
        .filter(|row| {
            row["capabilities"]["provides"]
                .as_array()
                .is_some_and(|provides| provides.iter().any(|token| token == capability))
        })
        .filter_map(|row| row["module_id"].as_str().map(str::to_owned))
        .collect())
}

pub(super) async fn execution_modes(
    connection: &Path,
) -> Result<Vec<(String, String, subc_protocol::manifest::ExecutionMode)>, Outcome> {
    Ok(declared_execution_modes(&catalog(connection).await?))
}

pub(crate) async fn catalog(connection: &Path) -> Result<Value, Outcome> {
    timeout(Duration::from_millis(DISCOVERY_MS), async {
        let config = connection_file::read(connection).map_err(|_| Outcome::unavailable())?;
        let endpoint = config.endpoints.first().ok_or_else(Outcome::unavailable)?;
        let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
            .await
            .map_err(|_| Outcome::unavailable())?;
        authenticate_client(&mut stream, &config, Duration::from_secs(2))
            .await
            .map_err(|_| Outcome::unavailable())?;
        let request = frame(
            FrameType::Request,
            0,
            0,
            1,
            br#"{"op":"catalog.list"}"#.to_vec(),
        )?;
        write_frame(&mut stream, &request)
            .await
            .map_err(|_| Outcome::unavailable())?;
        loop {
            let incoming = read_frame(&mut stream)
                .await
                .map_err(|_| Outcome::unavailable())?
                .ok_or_else(Outcome::unavailable)?;
            if incoming.header.ty == FrameType::Ping {
                let pong = frame(
                    FrameType::Pong,
                    incoming.header.channel,
                    incoming.header.epoch,
                    incoming.header.corr,
                    vec![],
                )?;
                write_frame(&mut stream, &pong)
                    .await
                    .map_err(|_| Outcome::unavailable())?;
            } else if incoming.header.channel == 0 && incoming.header.corr == 1 {
                return terminal(incoming);
            }
        }
    })
    .await
    .map_err(|_| Outcome::unavailable())?
}

/// The catalog's modules that list `system-text-default/v1` in `capabilities.provides`.
pub(super) fn system_text_default_providers(catalog: &Value) -> Result<Vec<String>, Outcome> {
    let rows = catalog["modules"]
        .as_array()
        .ok_or_else(Outcome::unavailable)?;
    Ok(rows
        .iter()
        .filter(|row| {
            row["capabilities"]["provides"]
                .as_array()
                .is_some_and(|provides| {
                    provides.iter().any(|token| {
                        token == cortexkit_role_llm_runner::SYSTEM_TEXT_DEFAULT_PROVIDER_CAPABILITY
                    })
                })
        })
        .filter_map(|row| row["module_id"].as_str().map(str::to_owned))
        .collect())
}

/// Each tool's execution mode as its module's `tool_provider` role declares it in the
/// catalog: `(module id, tool name, mode)`. A tool whose mode doesn't decode is left out,
/// so it counts as mutating.
pub(super) fn declared_execution_modes(
    catalog: &Value,
) -> Vec<(String, String, subc_protocol::manifest::ExecutionMode)> {
    let mut modes = Vec::new();
    for row in catalog["modules"].as_array().into_iter().flatten() {
        let Some(module) = row["module_id"].as_str() else {
            continue;
        };
        for role in row["roles"].as_array().into_iter().flatten() {
            if role["role"] != "tool_provider" {
                continue;
            }
            for tool in role["tools"].as_array().into_iter().flatten() {
                let (Some(name), Ok(mode)) = (
                    tool["name"].as_str(),
                    serde_json::from_value(tool["execution_mode"].clone()),
                ) else {
                    continue;
                };
                modes.push((module.to_owned(), name.to_owned(), mode));
            }
        }
    }
    modes
}

pub(super) fn provider_modules(catalog: &Value) -> Result<Vec<String>, Outcome> {
    let rows = catalog["modules"]
        .as_array()
        .ok_or_else(Outcome::unavailable)?;
    let mut modules = Vec::new();
    for row in rows {
        let roles = row["roles"].as_array().ok_or_else(Outcome::unavailable)?;
        if roles.iter().any(|role| role["role"] == "tool_provider") {
            modules.push(
                row["module_id"]
                    .as_str()
                    .ok_or_else(Outcome::unavailable)?
                    .to_owned(),
            );
        }
    }
    Ok(modules)
}

enum Command {
    Request {
        corr: u64,
        body: Value,
        reply: oneshot::Sender<Result<Value, Outcome>>,
    },
    Cancel(u64),
    Close(oneshot::Sender<()>),
}
struct Transport {
    module_id: String,
    commands: mpsc::UnboundedSender<Command>,
    corr: AtomicU64,
    closing: Arc<std::sync::atomic::AtomicBool>,
}
struct CancelOnDrop {
    commands: mpsc::UnboundedSender<Command>,
    corr: u64,
    armed: bool,
}
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.commands.send(Command::Cancel(self.corr));
        }
    }
}
#[async_trait]
impl Route for Transport {
    fn is_closed(&self) -> bool {
        self.closing.load(Ordering::Acquire) || self.commands.is_closed()
    }
    async fn request(&self, body: Value, budget: Duration) -> Result<Value, Outcome> {
        if self.is_closed() {
            return Err(Outcome::unavailable_for(&self.module_id));
        }
        let corr = self.corr.fetch_add(1, Ordering::Relaxed);
        if corr == u64::MAX {
            return Err(Outcome::unavailable());
        }
        let (reply, receiver) = oneshot::channel();
        self.commands
            .send(Command::Request { corr, body, reply })
            .map_err(|_| Outcome::unavailable())?;
        let mut guard = CancelOnDrop {
            commands: self.commands.clone(),
            corr,
            armed: true,
        };
        let result = match timeout(budget, receiver).await {
            Ok(Ok(result)) => {
                guard.armed = false;
                result
            }
            Ok(Err(_)) => Err(Outcome::OutcomeUnknown {
                code: "provider_route_lost".into(),
            }),
            Err(_) => Err(Outcome::DeadlineExceeded),
        };
        result.map_err(|outcome| match outcome {
            Outcome::ProviderUnavailable { .. } => Outcome::unavailable_for(&self.module_id),
            other => other,
        })
    }
    async fn close(&self) {
        let (tx, rx) = oneshot::channel();
        if self.commands.send(Command::Close(tx)).is_ok() {
            let _ = rx.await;
        }
    }
}
fn frame(
    ty: FrameType,
    channel: u16,
    epoch: u32,
    corr: u64,
    body: Vec<u8>,
) -> Result<Frame, Outcome> {
    Frame::build(
        ty,
        Flags::new(false, Priority::Interactive, false),
        channel,
        epoch,
        corr,
        body,
    )
    .map_err(|_| Outcome::unavailable())
}
fn terminal(frame: Frame) -> Result<Value, Outcome> {
    match frame.header.ty {
        FrameType::Response => {
            serde_json::from_slice(&frame.body).map_err(|_| Outcome::OutcomeUnknown {
                code: "invalid_provider_reply".into(),
            })
        }
        FrameType::Error => {
            let body: ErrorBody =
                serde_json::from_slice(&frame.body).map_err(|_| Outcome::OutcomeUnknown {
                    code: "invalid_provider_error".into(),
                })?;
            Err(Outcome::ProviderError {
                code: body.code,
                message: body.message,
                detail: body.detail.unwrap_or(Value::Null),
            })
        }
        FrameType::StreamEnd => Err(Outcome::ProviderError {
            code: "provider_stream_ended".into(),
            message: "owner ended the held request".into(),
            detail: Value::Null,
        }),
        _ => Err(Outcome::OutcomeUnknown {
            code: "invalid_terminal_frame".into(),
        }),
    }
}

pub(super) fn open_body(
    module_id: &str,
    bind: Option<&BindIdentity>,
    scope: Option<&crate::management::SessionScope>,
    identity: ConsumerIdentity,
) -> Result<Value, Outcome> {
    let scope = scope.ok_or(Outcome::SessionScopeMissing)?;
    // A catalog read is for no session.
    let binding = bind
        .cloned()
        .unwrap_or_else(|| BindIdentity::new(super::tool_harness(), "catalog-preflight"));
    // A route also takes hand-backs (`call-yield/v1`): a provider then answers a call it
    // was asked to hand back with a held reply marked `yielded`. Nothing is handed back
    // unless the runner asks, which it does only for a runner declaring `call_yield`.
    Ok(
        json!({"op":"route.open","target":RouteTarget::ToolProvider { module_id: module_id.into() },
        "identity":binding, "consumer_identity":identity,
        "scope":scope.selector(), "role_versions":{"tool-provider":"v1"}, "consumer_capabilities":[TOOL_RESULT_V1_CAPABILITY,HELD_REPLY_V1,CALL_YIELD_V1]}),
    )
}
pub(super) async fn open(
    connection: &Path,
    module_id: &str,
    bind: Option<&BindIdentity>,
    scope: Option<&crate::management::SessionScope>,
    identity: ConsumerIdentity,
) -> Result<OpenedRoute, super::RouteOpenError> {
    let body = open_body(module_id, bind, scope, identity)?;
    let result = timeout(Duration::from_millis(DISCOVERY_MS), async {
        let config = connection_file::read(connection).map_err(|_| Outcome::unavailable())?;
        let endpoint = config.endpoints.first().ok_or_else(Outcome::unavailable)?;
        let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
            .await
            .map_err(|_| Outcome::unavailable())?;
        authenticate_client(&mut stream, &config, Duration::from_secs(2))
            .await
            .map_err(|_| Outcome::unavailable())?;
        bind_stream(stream, body).await
    })
    .await
    .unwrap_or_else(|_| Err(Outcome::unavailable_for(module_id)));
    result.map_err(|outcome| open_failure(module_id, outcome))
}

fn open_failure(module_id: &str, outcome: Outcome) -> super::RouteOpenError {
    let refusal = match &outcome {
        Outcome::ProviderError { code, detail, .. } => Some(super::RouteRefusal {
            code: Some(code.clone()),
            detail: detail.clone(),
        }),
        Outcome::ProviderUnavailable { .. } => Some(super::RouteRefusal {
            code: None,
            detail: Value::Null,
        }),
        _ => None,
    };
    let outcome = match outcome {
        Outcome::ProviderError { ref code, .. } if !code.starts_with("scope_") => {
            Outcome::unavailable_for(module_id)
        }
        Outcome::ProviderUnavailable { .. } => Outcome::unavailable_for(module_id),
        other => other,
    };
    super::RouteOpenError {
        outcome,
        refusal: refusal.map(Box::new),
    }
}

pub(super) async fn bind_stream(
    mut stream: TcpStream,
    body: Value,
) -> Result<OpenedRoute, Outcome> {
    let module_id = body["target"]["module_id"]
        .as_str()
        .unwrap_or("daemon")
        .to_owned();
    let request = frame(FrameType::Request, 0, 0, 1, body.to_string().into_bytes())?;
    write_frame(&mut stream, &request)
        .await
        .map_err(|_| Outcome::unavailable())?;
    let mut buffered = Vec::new();
    let reply = loop {
        let reply = read_frame(&mut stream)
            .await
            .map_err(|_| Outcome::unavailable())?
            .ok_or_else(Outcome::unavailable)?;
        if reply.header.ty == FrameType::Ping {
            let pong = frame(
                FrameType::Pong,
                reply.header.channel,
                reply.header.epoch,
                reply.header.corr,
                vec![],
            )?;
            write_frame(&mut stream, &pong)
                .await
                .map_err(|_| Outcome::unavailable())?;
            continue;
        }
        if reply.header.channel == 0 && reply.header.corr == 1 {
            break terminal(reply)?;
        }
        // The owner can replay background completions during bind, before
        // the daemon's route-open reply reaches us. Retain those frames.
        if reply.header.channel != 0 {
            if buffered.len() == 64 {
                return Err(Outcome::unavailable());
            }
            buffered.push(reply);
        }
    };
    let channel = reply["route_channel"]
        .as_u64()
        .and_then(|v| u16::try_from(v).ok())
        .filter(|v| *v != 0)
        .ok_or_else(Outcome::unavailable)?;
    let epoch = reply["route_epoch"]
        .as_u64()
        .and_then(|v| u32::try_from(v).ok())
        .ok_or_else(Outcome::unavailable)?;
    Ok(start_buffered(stream, channel, epoch, buffered, module_id))
}

#[cfg(test)]
pub(super) fn start(stream: TcpStream, channel: u16, epoch: u32) -> OpenedRoute {
    start_buffered(stream, channel, epoch, vec![], "aft".into())
}
fn start_buffered(
    stream: TcpStream,
    channel: u16,
    epoch: u32,
    buffered: Vec<Frame>,
    module_id: String,
) -> OpenedRoute {
    let (mut reader, mut writer) = stream.into_split();
    let (commands, mut rx) = mpsc::unbounded_channel();
    let (tx, pushes) = mpsc::channel(64);
    let (incoming, mut frames) = mpsc::channel(64);
    let reader = tokio::spawn(async move {
        for frame in buffered {
            if incoming.send(frame).await.is_err() {
                return;
            }
        }
        while let Ok(Some(frame)) = read_frame(&mut reader).await {
            if incoming.send(frame).await.is_err() {
                break;
            }
        }
    });
    let closing = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let actor_closing = closing.clone();
    let owner = module_id.clone();
    tokio::spawn(async move {
        let mut pending: HashMap<u64, oneshot::Sender<Result<Value, Outcome>>> = HashMap::new();
        let mut closed = None;
        let mut end_reason = "provider_route_closed".to_owned();
        loop {
            let outgoing = tokio::select! {
                command = rx.recv() => match command {
                    Some(Command::Request { corr, body, reply }) => {
                        if actor_closing.load(Ordering::Acquire) || pending.len() >= 64 {
                            let _ = reply.send(Err(Outcome::unavailable()));
                            continue;
                        }
                        pending.insert(corr, reply);
                        frame(FrameType::Request, channel, epoch, corr, body.to_string().into_bytes())
                    }
                    Some(Command::Cancel(corr)) => {
                        if let Some(reply) = pending.remove(&corr) { let _ = reply.send(Err(Outcome::Cancelled)); }
                        frame(FrameType::Cancel, channel, epoch, corr, Vec::new())
                    }
                    Some(Command::Close(reply)) => {
                        closed = Some(reply);
                        break;
                    }
                    None => break,
                },
                incoming = frames.recv() => match incoming {
                    Some(incoming) if incoming.header.ty == FrameType::Ping => {
                        frame(FrameType::Pong, incoming.header.channel, incoming.header.epoch, incoming.header.corr, Vec::new())
                    }
                    Some(incoming) if incoming.header.channel == 0 && incoming.header.ty == FrameType::Push => {
                        if let Ok(body) = serde_json::from_slice::<Value>(&incoming.body) {
                            let affected = closing_affects(&body, &owner, channel);
                            if affected && matches!(body["op"].as_str(), Some("route.closing" | "route.closed")) {
                                // Stop new calls at closing, but keep held replies alive
                                // until the owner drains them or the daemon closes the route.
                                actor_closing.store(true, Ordering::Release);
                                if let Some(reason) = body["reason"].as_str() { end_reason = reason.to_owned(); }
                                if body["op"] == "route.closed" { break; }
                            }
                        }
                        continue;
                    }
                    Some(incoming) if incoming.header.channel == channel && incoming.header.epoch == epoch => {
                        match incoming.header.ty {
                            FrameType::Response | FrameType::Error | FrameType::StreamEnd => {
                                if let Some(reply) = pending.remove(&incoming.header.corr) { let _ = reply.send(terminal(incoming)); }
                            }
                            FrameType::Push => {
                                if let Ok(value) = serde_json::from_slice(&incoming.body) {
                                    // A completion can be the only reminder of a background
                                    // command. Preserve it under backpressure rather than
                                    // dropping it when the bounded delivery queue is full.
                                    if tx.send(value).await.is_err() { break; }
                                }
                            }
                            _ => {},
                        }
                        continue;
                    }
                    Some(_) => continue,
                    None => break,
                },
            };
            let Ok(outgoing) = outgoing else {
                break;
            };
            if !matches!(
                timeout(Duration::from_secs(2), write_frame(&mut writer, &outgoing)).await,
                Ok(Ok(()))
            ) {
                break;
            }
        }
        for (corr, reply) in pending {
            if closed.is_some() {
                if let Ok(cancel) = frame(FrameType::Cancel, channel, epoch, corr, Vec::new()) {
                    let _ =
                        timeout(Duration::from_secs(2), write_frame(&mut writer, &cancel)).await;
                }
            }
            let _ = reply.send(Err(Outcome::OutcomeUnknown {
                code: end_reason.clone(),
            }));
        }
        if let Ok(goodbye) = frame(FrameType::Goodbye, channel, epoch, 0, Vec::new()) {
            let _ = timeout(Duration::from_secs(2), write_frame(&mut writer, &goodbye)).await;
        }
        reader.abort();
        if let Some(reply) = closed {
            let _ = reply.send(());
        }
    });
    OpenedRoute {
        route: Arc::new(Transport {
            module_id,
            commands,
            corr: AtomicU64::new(2),
            closing,
        }),
        pushes,
    }
}

#[cfg(test)]
mod open_failure_tests {
    use super::*;

    #[test]
    fn an_open_refusal_keeps_the_daemon_code_and_detail_and_the_old_outcome() {
        for expected_back in [true, false] {
            let detail = json!({"expected_back":expected_back,"state":"restarting"});
            let failure = open_failure(
                "aft",
                Outcome::ProviderError {
                    code: "target_unavailable".into(),
                    message: "not connected".into(),
                    detail: detail.clone(),
                },
            );
            assert_eq!(failure.outcome, Outcome::unavailable_for("aft"));
            let refusal = failure.refusal.unwrap();
            assert_eq!(refusal.code.as_deref(), Some("target_unavailable"));
            assert_eq!(refusal.detail, detail);
            assert_eq!(refusal.away(), expected_back);
        }
    }

    #[test]
    fn an_unreachable_daemon_is_away_but_local_scope_validation_is_not() {
        let failure = open_failure("aft", Outcome::unavailable());
        assert_eq!(failure.outcome, Outcome::unavailable_for("aft"));
        let refusal = failure.refusal.unwrap();
        assert!(refusal.code.is_none());
        assert!(refusal.away());
        let failure = open_failure("aft", Outcome::SessionScopeMissing);
        assert_eq!(failure.outcome, Outcome::SessionScopeMissing);
        assert!(failure.refusal.is_none());
    }
}

fn closing_affects(body: &Value, owner: &str, channel: u16) -> bool {
    body["channels"].as_array().map_or_else(
        || {
            body["module_id"]
                .as_str()
                .is_some_and(|module| crate::module_identity::same_module(module, owner))
        },
        |channels| {
            channels
                .iter()
                .any(|c| c.as_u64() == Some(u64::from(channel)))
        },
    )
}

#[cfg(test)]
mod prefrontal_alias_tests {
    use super::*;

    #[test]
    fn prefrontal_route_closing_accepts_alias_but_preserves_channel_selection() {
        for (route, notice) in [
            ("prefrontal", "prefrontal-core"),
            ("prefrontal-core", "prefrontal"),
        ] {
            assert!(closing_affects(&json!({"module_id": notice}), route, 7));
            assert!(!closing_affects(&json!({"module_id": "other"}), route, 7));
            assert!(!closing_affects(
                &json!({"module_id": notice, "channels": [8]}),
                route,
                7
            ));
            assert!(closing_affects(
                &json!({"module_id": "other", "channels": [7]}),
                route,
                7
            ));
        }
    }
}
