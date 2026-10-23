//! A bounded raw-frame actor; request drop sends Cancel with the original correlation.
use super::{Code, Failure, Reply, Route, SESSION_LIMIT};
use async_trait::async_trait;
use serde_json::json;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use subc_protocol::{BindIdentity, Flags, Frame, FrameType, Priority, RouteTarget};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use tokio::{
    net::TcpStream,
    sync::{mpsc, oneshot},
};

pub(super) struct Provider {
    pub connection: PathBuf,
}

pub(super) fn open_body(
    scope: &crate::management::SessionScope,
    root: &Path,
    harness: &str,
    session: &str,
    nonce: &str,
) -> serde_json::Value {
    let mut binding = BindIdentity::new(root.to_path_buf(), harness, session);
    binding.project_id = scope.project_id.clone();
    json!({"op":"route.open", "target":RouteTarget::ToolProvider { module_id:"magic-context".into() },
        "identity":binding,
        "consumer_identity":{"module_id":crate::MODULE_ID,"launch_nonce":nonce},
        "scope":scope.selector(), "role_versions":{"tool-provider":"v1"}})
}

#[async_trait]
impl super::Provider for Provider {
    async fn open(
        &self,
        scope: &crate::management::SessionScope,
        root: &Path,
        harness: &str,
        session: &str,
    ) -> Result<Arc<dyn Route>, Failure> {
        let nonce = subc_os::launch_nonce()
            .map_err(|_| Failure::new("nonce_read"))?
            .ok_or_else(|| Failure::new("nonce_missing"))?;
        let config =
            connection_file::read(&self.connection).map_err(|_| Failure::new("connection_file"))?;
        let endpoint = config
            .endpoints
            .first()
            .ok_or_else(|| Failure::new("connection_endpoint_missing"))?;
        let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
            .await
            .map_err(|_| Failure::new("connect"))?;
        authenticate_client(&mut stream, &config, Duration::from_secs(2))
            .await
            .map_err(|_| Failure::new("authenticate"))?;
        bind(
            stream,
            open_body(scope, root, harness, session, nonce.value()),
        )
        .await
    }
}

fn frame(
    ty: FrameType,
    channel: u16,
    epoch: u32,
    corr: u64,
    bytes: Vec<u8>,
) -> Result<Frame, Failure> {
    Frame::build(
        ty,
        Flags::new(false, Priority::Interactive, false),
        channel,
        epoch,
        corr,
        bytes,
    )
    .map_err(|_| Failure::new("frame_build"))
}
pub(super) async fn bind(
    mut stream: TcpStream,
    body: serde_json::Value,
) -> Result<Arc<dyn Route>, Failure> {
    write_frame(
        &mut stream,
        &frame(FrameType::Request, 0, 0, 1, body.to_string().into_bytes())?,
    )
    .await
    .map_err(|_| Failure::new("route_open_write"))?;
    loop {
        let incoming = read_frame(&mut stream)
            .await
            .map_err(|_| Failure::new("route_open_read"))?
            .ok_or_else(|| Failure::new("route_open_eof"))?;
        if incoming.header.ty == FrameType::Ping {
            write_frame(
                &mut stream,
                &frame(
                    FrameType::Pong,
                    incoming.header.channel,
                    incoming.header.epoch,
                    incoming.header.corr,
                    vec![],
                )?,
            )
            .await
            .map_err(|_| Failure::new("route_open_pong_write"))?;
            continue;
        }
        if incoming.header.channel != 0 || incoming.header.corr != 1 {
            continue;
        }
        if incoming.header.ty == FrameType::Error {
            return Err(Failure::upstream("route_open_refused", &incoming.body));
        }
        if incoming.header.ty != FrameType::Response {
            return Err(Failure::new("route_open_frame_type"));
        }
        let body: serde_json::Value = serde_json::from_slice(&incoming.body)
            .map_err(|_| Failure::new("route_open_invalid_json"))?;
        let channel = body["route_channel"]
            .as_u64()
            .and_then(|n| u16::try_from(n).ok())
            .filter(|n| *n != 0)
            .ok_or_else(|| Failure::new("route_open_invalid_channel"))?;
        let epoch = body["route_epoch"]
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| Failure::new("route_open_invalid_epoch"))?;
        return Ok(start(stream, channel, epoch));
    }
}

struct Request {
    corr: u64,
    bytes: Vec<u8>,
    reply: oneshot::Sender<Result<Reply, Failure>>,
}
enum Control {
    Cancel(u64),
    Close,
}
struct Transport {
    requests: mpsc::Sender<Request>,
    control: mpsc::UnboundedSender<Control>,
    next: AtomicU64,
    failure: Arc<std::sync::Mutex<Option<Failure>>>,
}
struct Cancel {
    control: mpsc::UnboundedSender<Control>,
    corr: u64,
    armed: bool,
}
impl Drop for Cancel {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.control.send(Control::Cancel(self.corr));
        }
    }
}
#[async_trait]
impl Route for Transport {
    async fn request(&self, bytes: Vec<u8>) -> Result<Reply, Failure> {
        let corr = self
            .next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Failure::new("correlation_exhausted"))?;
        let (reply, rx) = oneshot::channel();
        self.requests
            .try_send(Request { corr, bytes, reply })
            .map_err(|_| {
                self.failure
                    .lock()
                    .expect("relay failure")
                    .clone()
                    .unwrap_or_else(|| Failure::new("request_queue_full_or_closed"))
            })?;
        let mut guard = Cancel {
            control: self.control.clone(),
            corr,
            armed: true,
        };
        let result = rx.await.map_err(|_| Failure::new("actor_reply_closed"))?;
        guard.armed = false;
        result
    }
    fn close(&self) {
        let _ = self.control.send(Control::Close);
    }
}

pub(super) fn start(stream: TcpStream, channel: u16, epoch: u32) -> Arc<dyn Route> {
    let (requests, mut rx) = mpsc::channel::<Request>(SESSION_LIMIT);
    let (control, mut controls) = mpsc::unbounded_channel();
    let (incoming, mut frames) = mpsc::channel(1);
    let (mut reader, mut writer) = stream.into_split();
    let reader = tokio::spawn(async move {
        loop {
            let frame = match read_frame(&mut reader).await {
                Ok(Some(frame)) => Ok(frame),
                Ok(None) => Err(Failure::new("frame_eof")),
                Err(_) => Err(Failure::new("frame_read")),
            };
            let failed = frame.is_err();
            if incoming.send(frame).await.is_err() || failed {
                break;
            }
        }
    });
    let failure = Arc::new(std::sync::Mutex::new(None));
    let terminal_failure = failure.clone();
    tokio::spawn(async move {
        let mut pending = HashMap::<u64, oneshot::Sender<Result<Reply, Failure>>>::new();
        let mut failure = Failure::new("route_closed");
        loop {
            let outgoing = tokio::select! {
                biased;
                command = controls.recv() => match command {
                    Some(Control::Cancel(corr)) => {
                        if pending.remove(&corr).is_none() { continue; }
                        frame(FrameType::Cancel, channel, epoch, corr, vec![])
                    },
                    Some(Control::Close) | None => break,
                },
                incoming = frames.recv() => match incoming {
                    Some(Err(error)) => { failure = error; break; },
                    Some(Ok(incoming)) if incoming.header.ty == FrameType::Ping => frame(FrameType::Pong, incoming.header.channel, incoming.header.epoch, incoming.header.corr, vec![]),
                    Some(Ok(incoming)) if incoming.header.channel == channel && incoming.header.epoch == epoch => {
                        if let Some(reply) = pending.remove(&incoming.header.corr) { let _ = reply.send(terminal(incoming).map_err(|_| Failure::new("reply_frame_type"))); }
                        continue;
                    },
                    Some(Ok(incoming)) if incoming.header.channel == 0 && incoming.header.ty == FrameType::Push => {
                        if let Ok(body) = serde_json::from_slice::<serde_json::Value>(&incoming.body) {
                            if matches!(body["op"].as_str(), Some("route.closing" | "route.closed")) { failure = Failure::upstream("route_closed", &incoming.body); break; }
                        }
                        continue;
                    },
                    Some(_) => continue,
                    None => { failure = Failure::new("frame_reader_closed"); break; },
                },
                request = rx.recv() => match request {
                    Some(request) if !request.reply.is_closed() => {
                        let outgoing = frame(FrameType::Request, channel, epoch, request.corr, request.bytes);
                        pending.insert(request.corr, request.reply);
                        outgoing
                    },
                    Some(_) => continue,
                    None => break,
                },
            };
            let outgoing = match outgoing {
                Ok(frame) => frame,
                Err(error) => {
                    failure = error;
                    break;
                }
            };
            match tokio::time::timeout(Duration::from_secs(2), write_frame(&mut writer, &outgoing))
                .await
            {
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    failure = Failure::new("frame_write");
                    break;
                }
                Err(_) => {
                    failure = Failure::new("frame_write_timeout");
                    break;
                }
            }
        }
        *terminal_failure.lock().expect("relay failure") = Some(failure.clone());
        reader.abort();
        for (_, reply) in pending {
            let _ = reply.send(Err(failure.clone()));
        }
        rx.close();
        while let Some(request) = rx.recv().await {
            let _ = request.reply.send(Err(failure.clone()));
        }
    });
    Arc::new(Transport {
        requests,
        control,
        next: AtomicU64::new(2),
        failure,
    })
}

fn terminal(frame: Frame) -> Result<Reply, Code> {
    match frame.header.ty {
        FrameType::Response => Ok(Reply::Answer(frame.body)),
        FrameType::Error => Ok(Reply::Module(frame.body)),
        _ => Err(Code::RelayUnavailable),
    }
}
