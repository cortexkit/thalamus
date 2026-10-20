//! Answers the delivery callback ops locally for deliveries the module itself owns.
//!
//! The private-host runner asks whether a held delivery is still current before
//! handing it to the host, and the outbox drainer reports each receipt change. Core
//! answers `delivery.still_current` and settles `delivery.receipt` only for effects it
//! issued itself; it refuses any other id with `unknown_effect`. Two kinds of
//! delivery are the module's own, so this client answers both calls locally for them:
//!
//! - a delivery this module made for a `session.send`, whose id carries
//!   [`super::DELIVERY_PREFIX`]. It is always current (a retracted one has already
//!   been moved to `not_sent` in the ledger, so it never reaches this check), and its
//!   receipt is acknowledged and wakes the runner to record the change;
//! - a tool provider's system notice, which `native_tools::notice_request` builds
//!   from a provider's route push and `OwnerLane::execution_route` submits. It is
//!   current when it is handed over, and its receipt is recorded only in the module's
//!   own ledger. A provider that wants to withdraw a notice, or have it checked for
//!   currentness, needs a contract op for that, and none exists yet.
//!
//! Every other call goes to core unchanged.
use crate::{
    core_client::{CoreClient, CoreError, CURRENT_OP, RECEIPT_OP},
    management::SharedLedger,
};
use async_trait::async_trait;
use std::sync::Arc;
use thalamus_harness::{
    contract::DeliveryId,
    ledger::{Callback, DeliveryCaller},
};

pub struct RunnerCore {
    inner: Arc<dyn CoreClient>,
    ledger: SharedLedger,
    wake: Arc<tokio::sync::Notify>,
}

impl RunnerCore {
    pub fn new(
        inner: Arc<dyn CoreClient>,
        ledger: SharedLedger,
        wake: Arc<tokio::sync::Notify>,
    ) -> Self {
        Self {
            inner,
            ledger,
            wake,
        }
    }

    /// Whether the ledger records `id` as a tool provider's delivery.
    fn provider_delivery(&self, id: &str) -> bool {
        self.ledger
            .lock()
            .ok()
            .and_then(|ledger| ledger.record(&DeliveryId(id.into())).ok().flatten())
            .is_some_and(|receipt| {
                matches!(receipt.request.caller, DeliveryCaller::Provider { .. })
            })
    }
}

/// Who owns the delivery a callback op is about.
enum Owner {
    Runner,
    Provider,
    Core,
}

fn runner_id(id: &str) -> bool {
    id.starts_with(super::DELIVERY_PREFIX)
}

#[async_trait]
impl CoreClient for RunnerCore {
    async fn call(&self, op: &str, body: Vec<u8>) -> Result<Vec<u8>, CoreError> {
        let owner = match op {
            CURRENT_OP => serde_json::from_slice::<serde_json::Value>(&body)
                .ok()
                .and_then(|value| value["effect_id"].as_str().map(str::to_owned))
                .map_or(Owner::Core, |id| {
                    if runner_id(&id) {
                        Owner::Runner
                    } else if self.provider_delivery(&id) {
                        Owner::Provider
                    } else {
                        Owner::Core
                    }
                }),
            RECEIPT_OP => {
                serde_json::from_slice::<Callback>(&body).map_or(Owner::Core, |callback| {
                    if runner_id(&callback.receipt.request.delivery_id.0) {
                        Owner::Runner
                    } else if matches!(
                        callback.receipt.request.caller,
                        DeliveryCaller::Provider { .. }
                    ) {
                        Owner::Provider
                    } else {
                        Owner::Core
                    }
                })
            }
            _ => Owner::Core,
        };
        match (owner, op) {
            (Owner::Core, _) => self.inner.call(op, body).await,
            (Owner::Runner, RECEIPT_OP) => {
                self.wake.notify_one();
                Ok(br#"{"ok":true}"#.to_vec())
            }
            (Owner::Provider, RECEIPT_OP) => Ok(br#"{"ok":true}"#.to_vec()),
            _ => Ok(br#"{"current":true}"#.to_vec()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use thalamus_harness::{contract::*, ledger::*};
    struct Core(std::sync::Mutex<Vec<String>>);
    #[async_trait]
    impl CoreClient for Core {
        async fn call(&self, op: &str, _body: Vec<u8>) -> Result<Vec<u8>, CoreError> {
            self.0.lock().unwrap().push(op.into());
            Ok(br#"{"current":false,"reason":"core"}"#.to_vec())
        }
    }
    fn provider_notice() -> DeliveryRequest {
        DeliveryRequest {
            delivery_id: DeliveryId("aft:session:bash_completed:task".into()),
            session: SessionId("session".into()),
            class: DeliveryClass::Steer,
            origin: DeliveryOrigin::SystemNotice,
            text: "<system_notice provider=\"aft\">{}</system_notice>".into(),
            caller: DeliveryCaller::Provider {
                provider: ProviderId("aft".into()),
                delivery_id: "bash_completed:task".into(),
                scope: ScopeId("scope".into()),
            },
            hold_limit: None,
        }
    }
    #[tokio::test]
    async fn runner_deliveries_and_provider_notices_are_answered_locally() {
        let root = tempfile::tempdir().unwrap();
        let (_store, ledger) = crate::tests::open(&root.path().join("ledger.db"));
        let notice = provider_notice();
        let receipt = {
            let mut ledger = ledger.lock().unwrap();
            ledger
                .record_provider_call(
                    &ProviderId("aft".into()),
                    &notice.session,
                    &ScopeId("scope".into()),
                )
                .unwrap();
            ledger
                .accept(notice.clone(), Timestamp(10))
                .unwrap()
                .receipt
        };
        let core = Arc::new(Core(Default::default()));
        let wake = Arc::new(tokio::sync::Notify::new());
        let client = RunnerCore::new(core.clone(), ledger, wake.clone());
        let mine = serde_json::json!({"effect_id":"llmr:abc","session":"s","class":"queue"});
        assert_eq!(
            client
                .call(CURRENT_OP, mine.to_string().into_bytes())
                .await
                .unwrap(),
            br#"{"current":true}"#
        );
        let callback = |receipt: Receipt| Callback {
            sequence: 1,
            recipient: CallbackRecipient::Core {
                effect_id: receipt.request.delivery_id.clone(),
            },
            receipt,
            resolution: false,
        };
        let mut runner_receipt = receipt.clone();
        runner_receipt.request.delivery_id = DeliveryId("llmr:abc".into());
        runner_receipt.request.caller = DeliveryCaller::Core;
        assert_eq!(
            client
                .call(
                    RECEIPT_OP,
                    serde_json::to_vec(&callback(runner_receipt)).unwrap()
                )
                .await
                .unwrap(),
            br#"{"ok":true}"#
        );
        tokio::time::timeout(std::time::Duration::from_millis(100), wake.notified())
            .await
            .expect("a runner receipt did not wake the runner");
        let theirs =
            serde_json::json!({"effect_id":notice.delivery_id,"session":"session","class":"steer"});
        assert_eq!(
            client
                .call(CURRENT_OP, theirs.to_string().into_bytes())
                .await
                .unwrap(),
            br#"{"current":true}"#,
            "a provider notice's currentness went to core"
        );
        assert_eq!(
            client
                .call(RECEIPT_OP, serde_json::to_vec(&callback(receipt)).unwrap())
                .await
                .unwrap(),
            br#"{"ok":true}"#
        );
        assert!(
            core.0.lock().unwrap().is_empty(),
            "a runner delivery or provider notice reached core"
        );
        let core_effect =
            serde_json::json!({"effect_id":"core-effect","session":"s","class":"queue"});
        client
            .call(CURRENT_OP, core_effect.to_string().into_bytes())
            .await
            .unwrap();
        assert_eq!(*core.0.lock().unwrap(), [CURRENT_OP]);
    }
}
