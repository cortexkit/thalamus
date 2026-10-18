//! Correlates scope.describe on the already registered module connection.
use crate::management::SessionScope;
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Mutex,
    },
    time::Duration,
};
use subc_protocol::{scope::ScopeStamp, Flags, Frame, FrameType, Priority};
use tokio::sync::{mpsc, oneshot};

pub(crate) struct Queries {
    next: AtomicU64,
    pending: Mutex<BTreeMap<u64, oneshot::Sender<Frame>>>,
}
impl Default for Queries {
    fn default() -> Self {
        Self {
            next: AtomicU64::new(1 << 62),
            pending: Mutex::new(BTreeMap::new()),
        }
    }
}
impl Queries {
    pub fn receive(&self, frame: &Frame) -> bool {
        if frame.header.channel != 0
            || !matches!(frame.header.ty, FrameType::Response | FrameType::Error)
        {
            return false;
        }
        if let Some(reply) = self
            .pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&frame.header.corr)
        {
            let _ = reply.send(frame.clone());
            true
        } else {
            false
        }
    }
    pub async fn resolve(
        &self,
        scope: &SessionScope,
        tx: &mpsc::Sender<Frame>,
    ) -> Option<ScopeStamp> {
        let corr = self.next.fetch_add(1, Ordering::Relaxed);
        let (reply, rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(corr, reply);
        let result = tokio::time::timeout(Duration::from_secs(2), async {
            let body = serde_json::to_vec(&serde_json::json!({"op":"scope.describe","owner":scope.owner,"ref":scope.scope_ref})).ok()?;
            let request = Frame::build(FrameType::Request, Flags::new(false, Priority::Passive, false), 0, 0, corr, body).ok()?;
            tx.send(request).await.ok()?;
            let response = rx.await.ok()?;
            if response.header.ty != FrameType::Response { return None; }
            let value: serde_json::Value = serde_json::from_slice(&response.body).ok()?;
            if value["status"] != "live" { return None; }
            let stamp = serde_json::from_value(value["scope"].clone()).ok()?;
            super::store::scope_matches(scope, &stamp).then_some(stamp)
        }).await.ok().flatten();
        self.pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&corr);
        if result.is_none() {
            tracing::warn!(target: "session_events", reason = "scope_describe_failed", "session event authority unavailable");
        }
        result
    }
}
