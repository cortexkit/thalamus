//! Keeps the runner's own deliveries off core's harness callback dialect.
//!
//! The private-host runner asks core whether a held delivery is still current before
//! handing it to the host, and the outbox drainer reports each receipt change to core.
//! Both were built for deliveries core requested through `harness.deliver`. A delivery
//! this module made for a `session.send` is owned by the runner itself, so this client
//! answers both calls locally for ids carrying [`super::DELIVERY_PREFIX`]: such a
//! delivery is always current (a retracted one has already been moved to `not_sent` in
//! the ledger, so it never reaches this check), and its receipt is acknowledged and
//! wakes the runner to record the change. Every other call goes to core unchanged.
use crate::core_client::{CoreClient, CoreError, CURRENT_OP, RECEIPT_OP};
use async_trait::async_trait;
use std::sync::Arc;

pub struct RunnerCore {
    inner: Arc<dyn CoreClient>,
    wake: Arc<tokio::sync::Notify>,
}

impl RunnerCore {
    pub fn new(inner: Arc<dyn CoreClient>, wake: Arc<tokio::sync::Notify>) -> Self {
        Self { inner, wake }
    }
}

fn runner_owned(op: &str, body: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(body) else {
        return false;
    };
    let id = match op {
        CURRENT_OP => value["effect_id"].as_str(),
        RECEIPT_OP => value["receipt"]["request"]["delivery_id"].as_str(),
        _ => None,
    };
    id.is_some_and(|id| id.starts_with(super::DELIVERY_PREFIX))
}

#[async_trait]
impl CoreClient for RunnerCore {
    async fn call(&self, op: &str, body: Vec<u8>) -> Result<Vec<u8>, CoreError> {
        if !runner_owned(op, &body) {
            return self.inner.call(op, body).await;
        }
        if op == RECEIPT_OP {
            self.wake.notify_one();
            return Ok(br#"{"ok":true}"#.to_vec());
        }
        Ok(br#"{"current":true}"#.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Core(std::sync::Mutex<Vec<String>>);
    #[async_trait]
    impl CoreClient for Core {
        async fn call(&self, op: &str, _body: Vec<u8>) -> Result<Vec<u8>, CoreError> {
            self.0.lock().unwrap().push(op.into());
            Ok(br#"{"current":false,"reason":"core"}"#.to_vec())
        }
    }
    #[tokio::test]
    async fn runner_deliveries_are_answered_locally_and_others_reach_core() {
        let core = Arc::new(Core(Default::default()));
        let wake = Arc::new(tokio::sync::Notify::new());
        let client = RunnerCore::new(core.clone(), wake.clone());
        let mine = serde_json::json!({"effect_id":"llmr:abc","session":"s","class":"queue"});
        assert_eq!(
            client
                .call(CURRENT_OP, mine.to_string().into_bytes())
                .await
                .unwrap(),
            br#"{"current":true}"#
        );
        let receipt = serde_json::json!({"receipt":{"request":{"delivery_id":"llmr:abc"}}});
        assert_eq!(
            client
                .call(RECEIPT_OP, receipt.to_string().into_bytes())
                .await
                .unwrap(),
            br#"{"ok":true}"#
        );
        assert!(
            core.0.lock().unwrap().is_empty(),
            "a runner delivery reached core"
        );
        let theirs = serde_json::json!({"effect_id":"core-effect","session":"s","class":"queue"});
        client
            .call(CURRENT_OP, theirs.to_string().into_bytes())
            .await
            .unwrap();
        assert_eq!(*core.0.lock().unwrap(), [CURRENT_OP]);
        tokio::time::timeout(std::time::Duration::from_millis(100), wake.notified())
            .await
            .expect("a runner receipt did not wake the runner");
    }
}
