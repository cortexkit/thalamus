//! Concurrent stdout decoding keeps command replies independent of the event consumer.
use super::{read_frame, Command, Frame, Reply};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::{mpsc, oneshot, Mutex as AsyncMutex},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RpcError {
    Closed,
    Timeout,
    Protocol,
}
type PendingReply = oneshot::Sender<Result<Reply, RpcError>>;
#[derive(Default)]
struct Pending {
    calls: BTreeMap<String, (String, PendingReply)>,
    closed: bool,
}
struct Inner {
    writer: AsyncMutex<Option<Box<dyn AsyncWrite + Send + Unpin>>>,
    pending: Mutex<Pending>,
}
impl Inner {
    fn pending(&self) -> std::sync::MutexGuard<'_, Pending> {
        self.pending.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn fail(&self, error: RpcError) {
        let calls = {
            let mut pending = self.pending();
            pending.closed = true;
            std::mem::take(&mut pending.calls)
        };
        for (_, (_, reply)) in calls {
            let _ = reply.send(Err(error));
        }
    }
}
#[derive(Clone)]
pub struct RpcClient {
    inner: Arc<Inner>,
}
pub struct Events {
    receiver: mpsc::Receiver<Frame>,
}
impl Events {
    pub async fn next(&mut self) -> Option<Frame> {
        self.receiver.recv().await
    }
}
impl RpcClient {
    pub fn spawn(
        stdout: impl AsyncRead + Send + Unpin + 'static,
        stdin: impl AsyncWrite + Send + Unpin + 'static,
    ) -> (Self, Events) {
        let inner = Arc::new(Inner {
            writer: AsyncMutex::new(Some(Box::new(stdin))),
            pending: Mutex::new(Pending::default()),
        });
        let (events, receiver) = mpsc::channel(1024);
        let reader = inner.clone();
        tokio::spawn(async move {
            let mut stdout = BufReader::new(stdout);
            let error = loop {
                match read_frame(&mut stdout).await {
                    Ok(Frame::Response { id, command, reply }) => {
                        let pending = reader.pending().calls.remove(&id);
                        if let Some((expected, sender)) = pending {
                            if expected != command {
                                let _ = sender.send(Err(RpcError::Protocol));
                                break RpcError::Protocol;
                            }
                            let _ = sender.send(Ok(reply));
                        }
                    }
                    Ok(frame) => {
                        // Never block the reply reader behind an actor waiting for a reply.
                        // Overflow closes the transport rather than silently losing settlement.
                        if events.try_send(frame).is_err() {
                            break RpcError::Protocol;
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                        break RpcError::Closed
                    }
                    Err(_) => break RpcError::Protocol,
                }
            };
            reader.fail(error);
        });
        (Self { inner }, Events { receiver })
    }
    /// Prompt ids are allocated by the runner and saved before writing (§4.3: ids correlate,
    /// but OMP does not deduplicate). A timeout must never be retried as another host send.
    pub async fn call(
        &self,
        id: &str,
        command: &Command,
        deadline: Duration,
    ) -> Result<Reply, RpcError> {
        let bytes = command.encode(id).map_err(|_| RpcError::Protocol)?;
        let (sender, receiver) = oneshot::channel();
        {
            let mut pending = self.inner.pending();
            if pending.closed {
                return Err(RpcError::Closed);
            }
            if pending.calls.contains_key(id) {
                return Err(RpcError::Protocol);
            }
            pending
                .calls
                .insert(id.into(), (command.name().into(), sender));
        }
        let started = tokio::time::Instant::now();
        let write = tokio::time::timeout(deadline, async {
            let mut writer = self.inner.writer.lock().await;
            let writer = writer.as_mut().ok_or(RpcError::Closed)?;
            writer
                .write_all(&bytes)
                .await
                .map_err(|_| RpcError::Closed)?;
            writer.flush().await.map_err(|_| RpcError::Closed)
        })
        .await;
        if !matches!(write, Ok(Ok(()))) {
            self.inner.fail(RpcError::Closed);
            self.shutdown().await;
            return Err(RpcError::Closed);
        }
        match tokio::time::timeout(deadline.saturating_sub(started.elapsed()), receiver).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(_)) => Err(RpcError::Closed),
            Err(_) => {
                self.inner.pending().calls.remove(id);
                Err(RpcError::Timeout)
            }
        }
    }
    pub async fn shutdown(&self) {
        self.inner.fail(RpcError::Closed);
        if let Some(mut writer) = self.inner.writer.lock().await.take() {
            let _ = writer.shutdown().await;
        }
    }
}
