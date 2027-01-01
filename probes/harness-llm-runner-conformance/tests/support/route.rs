use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner_conformance::{
    OpenSubscription, Reply, RouteFailure, RunnerRoute, SubscribeOutcome,
};
use serde_json::{json, Value};
use std::{path::Path, sync::Arc, time::Duration};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use tokio::{
    net::TcpStream,
    sync::{Mutex, RwLock},
    time::{timeout, Instant},
};

use super::tool_result_cut;

fn failure(error: impl std::fmt::Display) -> RouteFailure {
    RouteFailure::new(error.to_string())
}
pub async fn connect(path: &Path) -> Result<TcpStream, HarnessError> {
    let config = connection_file::read(path).map_err(|e| HarnessError::new(e.to_string()))?;
    let endpoint = &config.endpoints[0];
    if endpoint.host != "127.0.0.1" && endpoint.host != "localhost" {
        return Err(HarnessError::new("private daemon must use loopback"));
    }
    let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .map_err(|e| HarnessError::new(e.to_string()))?;
    authenticate_client(&mut stream, &config, Duration::from_secs(3))
        .await
        .map_err(|e| HarnessError::new(e.to_string()))?;
    Ok(stream)
}
pub async fn send(
    stream: &mut TcpStream,
    ty: FrameType,
    channel: u16,
    epoch: u32,
    corr: u64,
    body: Value,
) -> Result<(), RouteFailure> {
    let flags = Flags::new(false, Priority::Interactive, false);
    // CANCEL, PING, PONG and GOODBYE are header-only frames: the daemon rejects any body.
    let body = if ty.is_pure_header() {
        Vec::new()
    } else {
        serde_json::to_vec(&body).map_err(failure)?
    };
    let frame = Frame::build(ty, flags, channel, epoch, corr, body).map_err(failure)?;
    write_frame(stream, &frame).await.map_err(failure)
}
async fn receive(stream: &mut TcpStream, corr: u64) -> Result<Frame, RouteFailure> {
    loop {
        let frame = read_frame(stream)
            .await
            .map_err(failure)?
            .ok_or_else(|| failure("daemon EOF"))?;
        if frame.header.ty == FrameType::Ping {
            send(
                stream,
                FrameType::Pong,
                frame.header.channel,
                frame.header.epoch,
                frame.header.corr,
                Value::Null,
            )
            .await?;
        } else if frame.header.corr == corr {
            return Ok(frame);
        }
    }
}
pub async fn rpc(
    stream: &mut TcpStream,
    channel: u16,
    epoch: u32,
    corr: u64,
    body: Value,
) -> Result<Reply, RouteFailure> {
    send(stream, FrameType::Request, channel, epoch, corr, body).await?;
    let frame = timeout(Duration::from_secs(90), receive(stream, corr))
        .await
        .map_err(failure)??;
    match frame.header.ty {
        FrameType::Response => Ok(Reply::Response(
            serde_json::from_slice(&frame.body).map_err(failure)?,
        )),
        FrameType::Error => Ok(Reply::Error(
            serde_json::from_slice(&frame.body).map_err(failure)?,
        )),
        ty => Err(failure(format!("unexpected RPC frame {ty:?}"))),
    }
}
/// The answer inside an llm-runner role RESPONSE body, which must be exactly
/// `{"result": <answer>}`. The kit checks typed answers, so the envelope is removed
/// here by the contract's reader, and any other body shape (a bare answer, extra
/// members) fails the call by name rather than reaching the kit. Refusals are ERROR
/// frames and never get here.
fn role_answer(method: &str, body: Value) -> Result<Value, RouteFailure> {
    let bytes = serde_json::to_vec(&body).map_err(failure)?;
    cortexkit_role_llm_runner::wire::read_reply(&bytes).map_err(|error| {
        if method == "harness.test_read_grant" {
            return failure(format!(
                "private read-grant reply has an invalid envelope ({})",
                error.name()
            ));
        }
        failure(format!(
            "{method} reply is not exactly {{\"result\": <answer>}} ({}): {body}",
            error.name()
        ))
    })
}

#[test]
fn a_malformed_private_read_grant_reply_never_prints_its_capability() {
    let token = thalamus_holder::secret::random_hex(32);
    let failure = role_answer("harness.test_read_grant", json!({"token":token})).unwrap_err();
    assert!(!failure.message.contains(&token));
}

/// Whether the runner refused a request only because its host hasn't listed its models yet.
/// A Pi host lists them once its first Pi is up. The refusal writes nothing and tells the
/// caller to ask again, which the kit leaves to its adapter.
fn models_unread(reply: &Reply) -> bool {
    matches!(reply, Reply::Error(refusal)
        if refusal.code == cortexkit_role_llm_runner::errors::TRANSIENT
            && refusal.message.contains("can't say yet which models it can select"))
}

pub struct Route {
    pub stream: Arc<Mutex<TcpStream>>,
    pub channel: u16,
    pub epoch: u32,
    /// The daemon's connection file and the `route.open` request this route was opened
    /// with, so a call made while another is still waiting for its reply can open a route
    /// of its own ([`Route::overlapping`]).
    connection: std::path::PathBuf,
    open: Value,
    cut_reads: Option<tool_result_cut::Capture>,
    pub(super) model_run_observer: Option<(super::model::Shared, String)>,
    pub(super) withdrawal_routed_method: Option<&'static str>,
    replacement: Option<Arc<RwLock<Replacement>>>,
}

enum Replacement {
    Original(Arc<Mutex<TcpStream>>, Value),
    Detached(Value),
    Rebound(Box<Route>),
}

/// A fixture can deliberately replace a route after restarting the daemon or changing its scope
/// epoch. A request never reconnects after a transport failure.
#[derive(Clone)]
pub(super) struct Rebind(Arc<RwLock<Replacement>>);

impl Rebind {
    pub(super) async fn detach(&self) -> Result<(), HarnessError> {
        use std::os::fd::AsRawFd;
        let mut state = self.0.write().await;
        let Replacement::Original(stream, open) = &*state else {
            return Err(HarnessError::new("expected the original fixture route"));
        };
        let socket = stream.lock().await;
        // SAFETY: the live guard owns the socket while shutdown closes both directions.
        if unsafe { libc::shutdown(socket.as_raw_fd(), libc::SHUT_RDWR) } != 0 {
            return Err(HarnessError::new(
                std::io::Error::last_os_error().to_string(),
            ));
        }
        let open = open.clone();
        drop(socket);
        *state = Replacement::Detached(open);
        Ok(())
    }

    pub(super) async fn replace(&self, route: Route) -> Result<(), HarnessError> {
        self.replace_inner(route, false).await
    }

    pub(super) async fn advance_scope(&self, route: Route) -> Result<(), HarnessError> {
        self.replace_inner(route, true).await
    }

    async fn replace_inner(&self, route: Route, new_epoch: bool) -> Result<(), HarnessError> {
        let mut state = self.0.write().await;
        let Replacement::Detached(original) = &*state else {
            return Err(HarnessError::new("fixture route was not detached"));
        };
        // The daemon provides a fresh consumer identity after restart. The binding and
        // authorized scope must remain the same.
        let mut original = original.clone();
        original["consumer_identity"] = route.open["consumer_identity"].clone();
        if new_epoch {
            let before = original["scope"]["scope_epoch"].as_u64();
            let after = route.open["scope"]["scope_epoch"].as_u64();
            if !matches!((before, after), (Some(before), Some(after)) if before < after) {
                return Err(HarnessError::new("replacement scope epoch did not advance"));
            }
            original["scope"]["scope_epoch"] = route.open["scope"]["scope_epoch"].clone();
        }
        if original != route.open {
            return Err(HarnessError::new(
                "replacement changed the fixture route binding",
            ));
        }
        *state = Replacement::Rebound(Box::new(route));
        Ok(())
    }
}

impl Route {
    pub async fn open(path: &Path, request: Value) -> Result<Self, HarnessError> {
        let mut stream = connect(path).await?;
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut corr = 1;
        loop {
            let reply = rpc(&mut stream, 0, 0, corr, request.clone())
                .await
                .map_err(|e| HarnessError::new(e.message))?;
            match reply {
                Reply::Response(value) => {
                    return Ok(Self {
                        connection: path.to_path_buf(),
                        open: request,
                        cut_reads: None,
                        model_run_observer: None,
                        withdrawal_routed_method: None,
                        stream: Arc::new(Mutex::new(stream)),
                        replacement: None,
                        channel: value["route_channel"]
                            .as_u64()
                            .ok_or_else(|| HarnessError::new(format!("bad route.open: {value}")))?
                            as u16,
                        epoch: value["route_epoch"]
                            .as_u64()
                            .ok_or_else(|| HarnessError::new("missing route epoch"))?
                            as u32,
                    })
                }
                Reply::Error(value)
                    if ["target_unavailable", "module_warming"].contains(&value.code.as_str())
                        && Instant::now() < deadline =>
                {
                    corr += 1;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                reply => return Err(HarnessError::new(format!("route.open: {reply:?}"))),
            }
        }
    }

    pub(super) fn rebind_handle(&mut self) -> Rebind {
        let replacement = Arc::new(RwLock::new(Replacement::Original(
            self.stream.clone(),
            self.open.clone(),
        )));
        self.replacement = Some(replacement.clone());
        Rebind(replacement)
    }

    pub(super) fn observe_cut_reads(&mut self, capture: tool_result_cut::Capture) {
        self.cut_reads = Some(capture);
    }

    /// Make the call `body` over a new route opened like this one. One connection carries
    /// one call at a time, so a call made while another is still waiting for its reply
    /// (a fork's question held at the model while the case asks something else of the
    /// fork) would otherwise wait for it, and the held call waits for the case.
    async fn overlapping(&self, body: Value) -> Result<Reply, RouteFailure> {
        let route = Route::open(&self.connection, self.open.clone())
            .await
            .map_err(|error| failure(format!("{error:?}")))?;
        let mut stream = route.stream.lock().await;
        rpc(&mut stream, route.channel, route.epoch, 1000, body).await
    }

    /// Dedicated reader for cases that need one subscription to span a model hold.
    /// Read complete transport frames in the task; a timed wait for the next event
    /// must not cancel a partially read frame.
    pub async fn record(self, params: Value) -> Result<Recording, HarnessError> {
        let mut stream = Arc::try_unwrap(self.stream)
            .map_err(|_| HarnessError::new("cannot record on a replaceable selected-turn route"))?
            .into_inner();
        send(
            &mut stream,
            FrameType::Request,
            self.channel,
            self.epoch,
            1001,
            json!({"method":"session.subscribe","params":params}),
        )
        .await
        .map_err(|error| HarnessError::new(error.message))?;
        let (sender, events) = tokio::sync::mpsc::channel(128);
        let task = tokio::spawn(async move {
            loop {
                let result = match receive(&mut stream, 1001).await {
                    Ok(frame) if frame.header.ty == FrameType::StreamData => {
                        serde_json::from_slice(&frame.body).map_err(failure)
                    }
                    Ok(frame) if frame.header.ty == FrameType::StreamEnd => break,
                    Ok(frame) => Err(failure(format!(
                        "subscription ended with {:?}: {}",
                        frame.header.ty,
                        String::from_utf8_lossy(&frame.body)
                    ))),
                    Err(error) => Err(error),
                };
                let ended = result.is_err();
                if sender.send(result).await.is_err() || ended {
                    break;
                }
            }
        });
        Ok(Recording { events, task })
    }
}

pub struct Recording {
    events: tokio::sync::mpsc::Receiver<Result<Value, RouteFailure>>,
    task: tokio::task::JoinHandle<()>,
}

impl Recording {
    pub async fn next(&mut self) -> Result<Value, HarnessError> {
        self.events
            .recv()
            .await
            .ok_or_else(|| HarnessError::new("subscription reader closed"))?
            .map_err(|error| HarnessError::new(error.message))
    }
}

impl Drop for Recording {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// How long a runner has to refuse a subscription or to send its first frame. It sends nothing of
/// its own when it has accepted one that has no frames yet.
const ACCEPTED_WITHIN: Duration = Duration::from_secs(2);

/// A subscription over a connection of its own, which ends with this value.
struct Open {
    first: Option<Value>,
    recording: Recording,
}

#[async_trait::async_trait]
impl OpenSubscription for Open {
    async fn next_frame(&mut self, wait: Duration) -> Result<Option<Value>, RouteFailure> {
        if let Some(first) = self.first.take() {
            return Ok(Some(first));
        }
        match timeout(wait, self.recording.events.recv()).await {
            Err(_) | Ok(None) => Ok(None),
            Ok(Some(frame)) => frame.map(Some),
        }
    }
}
impl Route {
    /// Wait until no message was stored for half a second, for five seconds at most. A capture
    /// from `live` begins with the step that runs, and a case compares several of them. It starts
    /// once the provider has its held call, while the reply with that call can still be on its way
    /// from the harness to the runner, so that the step changes between two captures.
    async fn stands_still(&self) -> Result<(), RouteFailure> {
        let mut before = None;
        for _ in 0..10 {
            let head = match self.request("session.head", json!({})).await? {
                Reply::Response(head) => head,
                // The subscription gets the same refusal.
                _ => return Ok(()),
            };
            let now = (
                head["history_version"].clone(),
                head["last_ordinal"].clone(),
            );
            if before.as_ref() == Some(&now) {
                return Ok(());
            }
            before = Some(now);
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl RunnerRoute for Route {
    async fn request(&self, method: &str, params: Value) -> Result<Reply, RouteFailure> {
        let trace_receipt = method == "session.send"
            && params["send_id"]
                .as_str()
                .is_some_and(|id| id.starts_with("cf-queued-"))
            && std::env::var_os("KIT_TRACE_PROMOTED_SEND").is_some();
        let body = json!({"method":method,"params":params});
        if let Some((shared, session)) = &self.model_run_observer {
            if let Some(id) = body["params"]["send_id"]
                .as_str()
                .filter(|_| method == "session.send")
            {
                shared
                    .0
                    .lock()
                    .unwrap()
                    .mid_run_models
                    .starting_send(session, id);
            }
        }
        let deadline = Instant::now() + Duration::from_secs(60);
        let replacement = match &self.replacement {
            Some(route) => Some(route.read().await),
            None => None,
        };
        let transport: &Self = match replacement.as_deref() {
            Some(Replacement::Rebound(route)) => route,
            Some(Replacement::Detached(_)) => {
                return Err(failure("selected-turn route is detached"))
            }
            _ => self,
        };
        let reply = loop {
            let reply = match transport.stream.try_lock() {
                Ok(mut stream) => {
                    rpc(
                        &mut stream,
                        transport.channel,
                        transport.epoch,
                        1000,
                        body.clone(),
                    )
                    .await?
                }
                Err(_) => transport.overlapping(body.clone()).await?,
            };
            if !(models_unread(&reply) && Instant::now() < deadline) {
                break reply;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        };
        if trace_receipt {
            eprintln!("KIT_PROMOTED_SEND_RECEIPT {reply:?}");
        }
        match reply {
            Reply::Response(body) => {
                let mut answer = role_answer(method, body)?;
                if method == cortexkit_role_llm_runner::ops::ROLE_DESCRIBE {
                    if let Some(sign_in) = self.withdrawal_routed_method {
                        // This kit case uses the loopback account to reach the router's
                        // withdrawal path. The live runner does not declare routed_accounts.
                        answer["routed_accounts"] = json!([sign_in]);
                        if let Some(groups) = answer["capabilities"].as_array_mut() {
                            groups.push(json!("routed_accounts"));
                        }
                    }
                }
                if let Some((shared, session)) = &self.model_run_observer {
                    shared
                        .0
                        .lock()
                        .unwrap()
                        .mid_run_models
                        .route_reply(session, method, &params, &answer);
                }
                if method == cortexkit_role_llm_runner::ops::SESSION_READ {
                    if let Some(capture) = &self.cut_reads {
                        capture.read_page(&answer);
                    }
                }
                Ok(Reply::Response(answer))
            }
            refusal => Ok(refusal),
        }
    }
    async fn open_subscription(
        &self,
        params: Value,
    ) -> Result<Option<Box<dyn OpenSubscription>>, RouteFailure> {
        let unopened = |error: HarnessError| failure(format!("{error:?}"));
        let route = Route::open(&self.connection, self.open.clone()).await;
        let recording = route.map_err(unopened)?.record(params).await;
        let mut recording = recording.map_err(unopened)?;
        let first = match timeout(ACCEPTED_WITHIN, recording.events.recv()).await {
            Err(_) => None,
            Ok(Some(frame)) => Some(frame?),
            Ok(None) => return Err(failure("the subscription ended at once")),
        };
        Ok(Some(Box::new(Open { first, recording })))
    }
    async fn subscribe(&self, params: Value) -> Result<SubscribeOutcome, RouteFailure> {
        if params["from"] == "live" {
            self.stands_still().await?;
        }
        let mut stream = self.stream.lock().await;
        send(
            &mut stream,
            FrameType::Request,
            self.channel,
            self.epoch,
            1001,
            json!({"method":"session.subscribe","params":params}),
        )
        .await?;
        let mut events = Vec::new();
        loop {
            match timeout(Duration::from_millis(500), receive(&mut stream, 1001)).await {
                Err(_) => break,
                Ok(Err(error)) => return Err(error),
                Ok(Ok(frame)) => match frame.header.ty {
                    FrameType::Error => {
                        return Ok(SubscribeOutcome::Refused(
                            serde_json::from_slice(&frame.body).map_err(failure)?,
                        ))
                    }
                    FrameType::StreamData => {
                        events.push(serde_json::from_slice(&frame.body).map_err(failure)?)
                    }
                    FrameType::StreamEnd => break,
                    FrameType::Response => {}
                    ty => return Err(failure(format!("unexpected subscription frame {ty:?}"))),
                },
            }
        }
        send(
            &mut stream,
            FrameType::Cancel,
            self.channel,
            self.epoch,
            1001,
            Value::Null,
        )
        .await?;
        // Every subscription here uses correlation 1001, so read the cancelled stream's
        // own end before the next one starts: a runner answers a CANCEL with a terminal
        // frame, which the next subscription would otherwise take as its own. A runner
        // that answers nothing lets this wait run out.
        while let Ok(Ok(frame)) =
            timeout(Duration::from_millis(500), receive(&mut stream, 1001)).await
        {
            if matches!(frame.header.ty, FrameType::StreamEnd | FrameType::Error) {
                break;
            }
        }
        Ok(SubscribeOutcome::Events(events))
    }
}
