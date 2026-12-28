use super::*;
use crate::native_tools::{read_late_once, HandedBack, RouteSource};
use crate::runner::stand_in::Fixture;
use crate::runner::store::tool_call_records::{CallState, ToolCallRecord};
use crate::sqlite_integer::read_usize;
use serde_json::json;
use serde_json::Value;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

const PROVIDER: &str = "aft";
const HELD: &str = "reply/held";
const YIELDED: &str = "reply/yielded";

struct Retirement {
    f: Fixture,
    reference: String,
    session: SessionRecord,
}

impl Retirement {
    async fn ready() -> Self {
        let f = fixture();
        let reference = owner().session_ref().unwrap();
        let mut request = send("content to erase", "withdraw-at-retirement");
        request["retention"] = json!(1);
        request["plan"] = crate::runner::tests::worker_plan();
        f.call(&owner(), "session.send", request).await.unwrap();
        f.handover_finished(&reference).await;
        f.host.answer(&f.host.only(), "turn ended");
        f.observe(&reference).await;
        let session = f.runner.session(&reference).unwrap().unwrap();
        f.clock.fetch_add(1_001, Ordering::SeqCst);
        assert!(f.runner.expiry(&reference, &session).is_some());
        Self {
            f,
            reference,
            session,
        }
    }

    fn call(&self, key: &str, yielded: bool) {
        let scope = self.session.launch.scope.clone().unwrap();
        let record = ToolCallRecord {
            tool_route: None,
            call_key: key.into(),
            tool_call_id: key.into(),
            incarnation: "original".into(),
            provider: PROVIDER.into(),
            tool: "bash".into(),
            schema_pin: "pin".into(),
            args_digest: "digest".into(),
            args: None,
            execution_mode: None,
            scope: serde_json::to_string(&scope).unwrap(),
            deadline_at: self.f.runner.now() + 300_000,
            state: CallState::Dispatched,
            outcome: None,
            provider_key: key.into(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: None,
        };
        let runner = &self.f.runner;
        assert!(runner.record_tool_call(&self.reference, &record).unwrap());
        self.f
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO harness_runner_late_dispatch_epoch
                     (session_ref,call_key,provider,provider_key,incarnation,dispatches,scope_epoch)
                     VALUES (?1,?2,?3,?2,'original',1,?4)",
                    rusqlite::params![self.reference, key, PROVIDER, scope.epoch.to_string()],
                )
            })
            .unwrap();
        if yielded {
            let handed_back = HandedBack {
                call: cortexkit_role_llm_runner::call_yield::YieldedCall::new(
                    crate::MODULE_ID,
                    key,
                ),
                provider: PROVIDER.into(),
                tool: record.tool,
                dispatch_epoch: Some(scope.epoch),
                scope,
            };
            let interim = json!({"outcome":"completed","result":{"content":[]}});
            assert!(runner
                .settle_yielded_call(&self.reference, key, "original", 1, &interim, &handed_back)
                .unwrap());
        } else {
            assert!(runner
                .tool_call_held(&self.reference, key, "original", 1)
                .unwrap());
        }
    }

    fn pause_replies(&self) -> Arc<Semaphore> {
        let gate = Arc::new(Semaphore::new(0));
        *self.f.provider.withdraw_gate.lock().unwrap() = Some(gate.clone());
        gate
    }

    fn withdraws(&self) -> Vec<String> {
        let mut keys: Vec<_> = self
            .f
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == "tool.withdraw")
            .map(|(module, body)| {
                assert_eq!(module, PROVIDER);
                assert_eq!(
                    body["arguments"]["carrier"],
                    format!("reserved:{}", crate::MODULE_ID)
                );
                body["arguments"]["call_key"].as_str().unwrap().to_owned()
            })
            .collect();
        keys.sort();
        keys
    }

    async fn wait_for_attempts(&self, count: usize) {
        for _ in 0..100 {
            if self.withdraws().len() >= count {
                return;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            self.withdraws().len(),
            count,
            "withdrawals did not reach the provider"
        );
    }

    fn expire(&self) -> tokio::task::JoinHandle<()> {
        let runner = self.f.runner.clone();
        tokio::spawn(async move { runner.sweep().await })
    }

    fn expired(&self) -> bool {
        self.f
            .runner
            .session(&self.reference)
            .unwrap()
            .unwrap()
            .expired_at
            .is_some()
    }

    fn late(&self, key: &str, event: &str) -> Value {
        let scope = self.session.launch.scope.as_ref().unwrap();
        let subc_protocol::Principal::Reserved { module_id } = &scope.owner else {
            panic!("the test binding needs a reserved scope owner");
        };
        json!(cortexkit_role_tool_provider::late_results::LateEntry::new(
            "result",
            format!("reserved:{module_id}"),
            &scope.scope_ref,
            scope.epoch,
            format!("reserved:{}", crate::MODULE_ID),
            key,
            event,
            self.f.runner.now(),
        )
        .with_result(json!({"content":[{"type":"text","text":"terminal payload"}]})))
    }
}

#[tokio::test]
async fn retirement_withdraws_held_and_yielded_calls_before_erasure() {
    let rig = Retirement::ready().await;
    rig.call(HELD, false);
    rig.call(YIELDED, true);
    let gate = rig.pause_replies();
    *rig.f.provider.withdraw_replies.lock().unwrap() = [(
        PROVIDER.into(),
        [
            Ok(json!({"answer":"withdrawn"})),
            Ok(json!({"answer":"already_started"})),
        ]
        .into(),
    )]
    .into();

    let expiry = rig.expire();
    rig.wait_for_attempts(2).await;
    let lock = rig
        .f
        .runner
        .try_lock_quiet(&rig.reference)
        .expect("withdrawal held the session lock");
    assert!(
        !rig.expired(),
        "retirement erased the session before withdrawing"
    );
    for key in [HELD, YIELDED] {
        assert!(rig
            .f
            .runner
            .tool_call_record(&rig.reference, key)
            .unwrap()
            .is_some());
    }
    drop(lock);
    gate.add_permits(2);
    expiry.await.unwrap();
    assert!(rig.expired());
    for key in [HELD, YIELDED] {
        assert!(rig
            .f
            .runner
            .tool_call_record(&rig.reference, key)
            .unwrap()
            .is_none());
    }
    rig.f.runner.sweep().await;
    assert_eq!(rig.withdraws(), [HELD, YIELDED]);
}

#[tokio::test(start_paused = true)]
async fn retirement_deletes_when_withdrawals_never_reply() {
    let rig = Retirement::ready().await;
    rig.call(HELD, false);
    rig.call(YIELDED, true);
    let _gate = rig.pause_replies();
    let start = tokio::time::Instant::now();
    let expiry = rig.expire();
    rig.wait_for_attempts(2).await;
    assert_eq!(rig.withdraws(), [HELD, YIELDED]);
    tokio::time::advance(Duration::from_secs(9)).await;
    assert!(!rig.expired());
    tokio::time::advance(Duration::from_secs(1)).await;
    expiry.await.unwrap();
    assert!(rig.expired());
    assert_eq!(start.elapsed(), Duration::from_secs(10));
    assert_eq!(rig.withdraws(), [HELD, YIELDED]);
}

#[tokio::test]
async fn retirement_acks_late_results_without_storing_deleted_payloads() {
    let mut rig = Retirement::ready().await;
    rig.call(YIELDED, true);
    rig.expire().await.unwrap();
    assert!(rig.expired());
    rig.f.restart();
    let provider = &rig.f.provider;
    let unrelated_key = "other-session/call";
    provider.late.lock().unwrap().extend([
        rig.late(YIELDED, "deleted-result"),
        rig.late(unrelated_key, "unrelated-result"),
    ]);
    let scope = rig.session.launch.scope.clone().unwrap();
    let source = RouteSource::opening(
        rig.f.runner.plan_provider().unwrap(),
        PROVIDER,
        "another-session",
        None,
        scope,
    );
    read_late_once(
        &rig.f.ledger,
        PROVIDER,
        Arc::new(source),
        Duration::from_secs(1),
    )
    .await;
    assert!(
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(module, body)| {
                module == PROVIDER
                    && body["name"] == "late_results.ack"
                    && body["arguments"]["through"]["seq"] == 2
            }),
        "the deleted result's page was not acknowledged"
    );
    let ledger = rig.f.ledger.lock().unwrap();
    assert!(ledger.late_entries(PROVIDER, YIELDED).unwrap().is_empty());
    assert_eq!(
        ledger.late_entries(PROVIDER, unrelated_key).unwrap().len(),
        1
    );
    assert!(rig.f.runner.waiting_notices().unwrap().is_empty());
}

#[tokio::test]
async fn retirement_without_open_calls_does_not_withdraw() {
    let rig = Retirement::ready().await;
    rig.expire().await.unwrap();
    assert!(rig.expired());
    assert!(rig.withdraws().is_empty());
}

#[tokio::test]
async fn retirement_prunes_deleted_call_identities_after_the_provider_replay_window() {
    let rig = Retirement::ready().await;
    rig.call(HELD, false);
    rig.expire().await.unwrap();
    let count = || {
        rig.f
            .store
            .with_read(|tx| {
                tx.query_row(
                    "SELECT count(*) FROM harness_runner_deleted_call",
                    [],
                    |row| read_usize(row, 0),
                )
            })
            .unwrap()
    };
    let replay_deadline = rig.f.runner.now() + 7 * 24 * 60 * 60 * 1000;
    rig.f
        .runner
        .store
        .prune_deleted_calls(replay_deadline)
        .unwrap();
    assert_eq!(count(), 1);
    rig.f
        .runner
        .store
        .prune_deleted_calls(replay_deadline + 1)
        .unwrap();
    assert_eq!(count(), 0);
}

#[tokio::test]
async fn retirement_erases_received_results_without_withdrawing_the_call() {
    let rig = Retirement::ready().await;
    rig.call(YIELDED, true);
    rig.f
        .ledger
        .lock()
        .unwrap()
        .store_late_page(
            PROVIDER,
            &[(
                "arrived".into(),
                YIELDED.into(),
                rig.late(YIELDED, "arrived").to_string(),
            )],
            "null",
            rig.f.runner.now(),
        )
        .unwrap();
    rig.expire().await.unwrap();
    assert!(rig.expired());
    assert!(rig.withdraws().is_empty());
    assert!(rig
        .f
        .ledger
        .lock()
        .unwrap()
        .late_entries(PROVIDER, YIELDED)
        .unwrap()
        .is_empty());
}
