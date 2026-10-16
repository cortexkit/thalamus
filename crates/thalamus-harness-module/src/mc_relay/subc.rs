//! A bounded raw-frame actor; request drop sends Cancel with the original correlation.
use super::{Code, Reply, Route, SESSION_LIMIT};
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
    json!({"op":"route.open", "target":RouteTarget::ToolProvider { module_id:"magic-context".into() },
        "identity":BindIdentity::new(root.to_path_buf(), harness, session),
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
    ) -> Result<Arc<dyn Route>, Code> {
        let nonce = subc_os::launch_nonce()
            .map_err(|_| Code::RelayUnavailable)?
            .ok_or(Code::RelayUnavailable)?;
        let config = connection_file::read(&self.connection).map_err(|_| Code::RelayUnavailable)?;
        let endpoint = config.endpoints.first().ok_or(Code::RelayUnavailable)?;
        let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
            .await
            .map_err(|_| Code::RelayUnavailable)?;
        authenticate_client(&mut stream, &config, Duration::from_secs(2))
            .await
            .map_err(|_| Code::RelayUnavailable)?;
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
) -> Result<Frame, Code> {
    Frame::build(
        ty,
        Flags::new(false, Priority::Interactive, false),
        channel,
        epoch,
        corr,
        bytes,
    )
    .map_err(|_| Code::RelayUnavailable)
}
pub(super) async fn bind(
    mut stream: TcpStream,
    body: serde_json::Value,
) -> Result<Arc<dyn Route>, Code> {
    write_frame(
        &mut stream,
        &frame(FrameType::Request, 0, 0, 1, body.to_string().into_bytes())?,
    )
    .await
    .map_err(|_| Code::RelayUnavailable)?;
    loop {
        let incoming = read_frame(&mut stream)
            .await
            .map_err(|_| Code::RelayUnavailable)?
            .ok_or(Code::RelayUnavailable)?;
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
            .map_err(|_| Code::RelayUnavailable)?;
            continue;
        }
        if incoming.header.channel != 0 || incoming.header.corr != 1 {
            continue;
        }
        if incoming.header.ty != FrameType::Response {
            return Err(Code::RelayUnavailable);
        }
        let body: serde_json::Value =
            serde_json::from_slice(&incoming.body).map_err(|_| Code::RelayUnavailable)?;
        let channel = body["route_channel"]
            .as_u64()
            .and_then(|n| u16::try_from(n).ok())
            .filter(|n| *n != 0)
            .ok_or(Code::RelayUnavailable)?;
        let epoch = body["route_epoch"]
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .ok_or(Code::RelayUnavailable)?;
        return Ok(start(stream, channel, epoch));
    }
}

struct Request {
    corr: u64,
    bytes: Vec<u8>,
    reply: oneshot::Sender<Result<Reply, Code>>,
}
enum Control {
    Cancel(u64),
    Close,
}
struct Transport {
    requests: mpsc::Sender<Request>,
    control: mpsc::UnboundedSender<Control>,
    next: AtomicU64,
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
    async fn request(&self, bytes: Vec<u8>) -> Result<Reply, Code> {
        let corr = self
            .next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Code::RelayUnavailable)?;
        let (reply, rx) = oneshot::channel();
        self.requests
            .try_send(Request { corr, bytes, reply })
            .map_err(|_| Code::RelayUnavailable)?;
        let mut guard = Cancel {
            control: self.control.clone(),
            corr,
            armed: true,
        };
        let result = rx.await.map_err(|_| Code::RelayUnavailable)?;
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
        while let Ok(Some(frame)) = read_frame(&mut reader).await {
            if incoming.send(frame).await.is_err() {
                break;
            }
        }
    });
    tokio::spawn(async move {
        let mut pending = HashMap::<u64, oneshot::Sender<Result<Reply, Code>>>::new();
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
                    Some(incoming) if incoming.header.ty == FrameType::Ping => frame(FrameType::Pong, incoming.header.channel, incoming.header.epoch, incoming.header.corr, vec![]),
                    Some(incoming) if incoming.header.channel == channel && incoming.header.epoch == epoch => {
                        if matches!(incoming.header.ty, FrameType::Response | FrameType::Error) {
                            if let Some(reply) = pending.remove(&incoming.header.corr) { let _ = reply.send(terminal(incoming)); }
                        }
                        continue;
                    },
                    Some(incoming) if incoming.header.channel == 0 && incoming.header.ty == FrameType::Push => {
                        if let Ok(body) = serde_json::from_slice::<serde_json::Value>(&incoming.body) {
                            if matches!(body["op"].as_str(), Some("route.closing" | "route.closed")) { break; }
                        }
                        continue;
                    },
                    Some(_) => continue,
                    None => break,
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
            let Ok(outgoing) = outgoing else {
                break;
            };
            if !matches!(
                tokio::time::timeout(Duration::from_secs(2), write_frame(&mut writer, &outgoing))
                    .await,
                Ok(Ok(()))
            ) {
                break;
            }
        }
        reader.abort();
        for (_, reply) in pending {
            let _ = reply.send(Err(Code::RelayUnavailable));
        }
    });
    Arc::new(Transport {
        requests,
        control,
        next: AtomicU64::new(2),
    })
}

fn terminal(frame: Frame) -> Result<Reply, Code> {
    match frame.header.ty {
        FrameType::Response => Ok(Reply::Answer(frame.body)),
        FrameType::Error => Ok(Reply::Module(frame.body)),
        _ => Err(Code::RelayUnavailable),
    }
}
