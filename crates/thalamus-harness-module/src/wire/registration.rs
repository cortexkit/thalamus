//! Claim minting on the current control connection for this process.
use super::*;
use std::{
    collections::HashMap,
    sync::atomic::{AtomicU64, Ordering},
};
use subc_client_rs::registration::{ClaimError, ClaimMinter};
use subc_protocol::claim::{ClaimMintReply, ClaimMintRequest, ClaimRateLimitedDetail};
use tokio::sync::oneshot;

const MINT_BUDGET: Duration = Duration::from_secs(5);

pub(super) struct CloseClaims(pub Option<Arc<Claims>>);
impl Drop for CloseClaims {
    fn drop(&mut self) {
        if let Some(claims) = &self.0 {
            claims.close();
        }
    }
}

pub(super) fn connection_result(
    result: Result<(), Error>,
    adopted: bool,
    requested_stop: bool,
) -> Result<(), Error> {
    if adopted && !requested_stop && result.is_ok() {
        Err("the registration connection ended without a requested stop".into())
    } else {
        result
    }
}

pub(crate) struct Claims {
    next: AtomicU64,
    connection: Mutex<Option<Connection>>,
}

struct Connection {
    tx: mpsc::Sender<Frame>,
    pending: HashMap<u64, oneshot::Sender<Frame>>,
}

impl Claims {
    pub(super) fn new(tx: mpsc::Sender<Frame>) -> Self {
        Self::new_at(tx, 1 << 63)
    }

    pub(crate) fn new_at(tx: mpsc::Sender<Frame>, first: u64) -> Self {
        Self {
            next: AtomicU64::new(first),
            connection: Mutex::new(Some(Connection {
                tx,
                pending: HashMap::new(),
            })),
        }
    }

    #[cfg(not(windows))]
    pub(super) fn replace(&self, tx: mpsc::Sender<Frame>) {
        *self.connection.lock().unwrap_or_else(|p| p.into_inner()) = Some(Connection {
            tx,
            pending: HashMap::new(),
        });
    }

    pub(super) fn close(&self) {
        // Dropping the senders wakes every mint already waiting. Keeping None
        // prevents a later consumer from reviving the ended registration.
        self.connection
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
    }

    pub(crate) fn receive(&self, frame: &Frame) -> bool {
        if frame.header.channel != 0
            || !matches!(frame.header.ty, FrameType::Response | FrameType::Error)
        {
            return false;
        }
        let reply = self
            .connection
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
            .and_then(|connection| connection.pending.remove(&frame.header.corr));
        if let Some(reply) = reply {
            let _ = reply.send(frame.clone());
            true
        } else {
            false
        }
    }

    /// Send any request of this module's to the daemon, and wait for its reply.
    pub(crate) async fn call(&self, request: &impl serde::Serialize) -> Result<Frame, ClaimError> {
        let corr = self.next.fetch_add(1, Ordering::Relaxed);
        let (send, receive) = oneshot::channel();
        let tx = {
            let mut connection = self.connection.lock().unwrap_or_else(|p| p.into_inner());
            let connection = connection.as_mut().ok_or(ClaimError::Unavailable)?;
            if connection.pending.len() >= QUEUE_CAPACITY {
                return Err(ClaimError::Unavailable);
            }
            connection.pending.insert(corr, send);
            connection.tx.clone()
        };
        let _pending = Pending { claims: self, corr };
        let frame = Frame::build(
            FrameType::Request,
            flags(),
            0,
            0,
            corr,
            serde_json::to_vec(request).map_err(|_| ClaimError::Protocol)?,
        )
        .map_err(|_| ClaimError::Protocol)?;
        tx.send(frame).await.map_err(|_| ClaimError::Unavailable)?;
        receive.await.map_err(|_| ClaimError::Unavailable)
    }
}

struct Pending<'a> {
    claims: &'a Claims,
    corr: u64,
}
impl Drop for Pending<'_> {
    fn drop(&mut self) {
        if let Some(connection) = self
            .claims
            .connection
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
        {
            connection.pending.remove(&self.corr);
        }
    }
}

#[async_trait::async_trait]
impl ClaimMinter for Claims {
    async fn mint(&self, request: ClaimMintRequest) -> Result<ClaimMintReply, ClaimError> {
        let deadline = tokio::time::Instant::now() + MINT_BUDGET;
        loop {
            let reply = tokio::time::timeout_at(deadline, self.call(&request))
                .await
                .map_err(|_| ClaimError::Timeout)??;
            if reply.header.epoch != 0 {
                return Err(ClaimError::Protocol);
            }
            if reply.header.ty == FrameType::Error {
                let error: ErrorBody =
                    serde_json::from_slice(&reply.body).map_err(|_| ClaimError::Protocol)?;
                if error.code == subc_protocol::error_codes::CLAIM_RATE_LIMITED {
                    let detail: ClaimRateLimitedDetail =
                        serde_json::from_value(error.detail.ok_or(ClaimError::Protocol)?)
                            .map_err(|_| ClaimError::Protocol)?;
                    tokio::time::timeout_at(
                        deadline,
                        tokio::time::sleep(Duration::from_millis(detail.retry_after_ms)),
                    )
                    .await
                    .map_err(|_| ClaimError::Timeout)?;
                    continue;
                }
                return Err(ClaimError::Refused { code: error.code });
            }
            return serde_json::from_slice(&reply.body).map_err(|_| ClaimError::Protocol);
        }
    }
}

#[cfg(test)]
mod tests;
