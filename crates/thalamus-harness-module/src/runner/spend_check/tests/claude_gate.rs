use super::*;
use crate::claude_code::spend_gate::{messages_digest, spend_gate, Answer};
use crate::routing::Admission;
use crate::runner::host;
use crate::runner::stand_in;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;

const A: &str = "key-a";
const B: &str = "key-b";

pub(super) async fn claude_rig(held: bool) -> Rig {
    let mut owner = stand_in::owner();
    owner.identity.harness = host::CLAUDE_CODE.into();
    Rig::start(owner, false, held).await
}

pub(super) fn digest(text: &str) -> String {
    messages_digest(&json!([{"role":"user","content":text}]))
}

impl Rig {
    pub(super) async fn claude_admit(&self, digest: &str, continues: bool) -> Admission {
        self.f
            .runner
            .admit_claude_main(
                &self.session,
                &self.run,
                digest,
                "anthropic",
                "opus",
                Some(17),
                continues,
                std::future::pending(),
            )
            .await
    }

    pub(super) async fn gate(&self, digest: &str, credential_id: Option<&str>) -> Answer {
        spend_gate(
            &self.f.runner,
            &self.session,
            &self.run,
            digest,
            credential_id,
        )
        .await
    }

    fn gate_predecessor(&self, num: i64) {
        self.gate_predecessor_on(num, "opus");
    }

    pub(super) fn gate_predecessor_on(&self, num: i64, model: &str) {
        // The journal decoder has its own test. Seed a stored step here so the
        // stand-in exercises the same pricing path without running the CLI.
        let admission_id = self.stored().budget_hold.unwrap().admission_id;
        self.f.runner.store.write(&self.session, |tx| {
            tx.tx.execute("INSERT INTO harness_runner_held_step
                (session_ref, mid, step_ref, run_id, step_number, provider, model, usage, admission_id)
                VALUES (?1, ?2, ?2, ?3, ?4, 'anthropic', ?7, ?5, ?6)",
                rusqlite::params![self.session, num.to_string(), self.run, num,
                    json!({"input_tokens":11,"output_tokens":10,"cached_input_tokens":2,"cache_write_tokens":4}).to_string(),
                    admission_id, model,
                ])?;
            Ok(())
        }).unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn claude_spend_gate_can_use_the_routing_grant_before_restart_turn_returns() {
    use crate::runner::{RestartOfferGate, RESTART_OFFER_GATES};

    let rig = claude_rig(false).await;
    rig.f.runner.set_account_reuse(false);
    let [original, replay] = ["original", "replay"].map(digest);
    *rig.fake.answer.lock().unwrap() = Err(json!({"code":"spend_limit_reached",
        "detail":{"limit":pending()["limit"],"card_id":"card-a"}}));
    assert_eq!(rig.claude_admit(&original, false).await, Admission::NoRun);
    let pause = rig.gate(&original, None).await;
    assert!(matches!(pause, Answer::Pause { .. }));
    assert_eq!(rig.gate(&original, None).await, pause);
    assert!(rig.calls("budget.verdict").is_empty());

    select(&rig.fake, "b", Some("hold-b"));
    rig.f.clock.fetch_add(30_000, SeqCst);
    let runner = &rig.f.runner;
    runner.schedule_spend_reask(&rig.session).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while rig.stored().is_spend_paused() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        rig.gate(&replay, Some(B)).await,
        pause,
        "the trigger has not armed the grant yet"
    );
    let asks = rig.fake.account_requests();
    assert_eq!(asks.len(), 2);
    assert_eq!(asks[0], asks[1]);

    let (release, waiting) = tokio::sync::watch::channel(false);
    let gate = Arc::new(RestartOfferGate {
        arrived: Default::default(),
        release: waiting,
    });
    RESTART_OFFER_GATES
        .lock()
        .unwrap()
        .insert(rig.session.clone(), gate.clone());
    let offer = async {
        let mut guard = Some(runner.lock(&rig.session).await);
        runner
            .try_restart_turn(&rig.session, &mut guard)
            .await
            .unwrap();
    };
    let early_request = async {
        gate.arrived.notified().await;
        for _ in 0..2 {
            let answer = rig.claude_admit(&replay, false).await;
            assert_eq!(answer.credential_id(), Some(B));
            assert_eq!(
                rig.stored()
                    .budget_hold
                    .as_ref()
                    .map(|hold| hold.admission_id.as_str()),
                asks[0]["admission_id"].as_str()
            );
            assert!(matches!(
                rig.gate(&replay, Some(B)).await,
                Answer::Forward {
                    step_token: Some(_)
                }
            ));
        }
        assert_eq!(rig.fake.account_requests(), asks);
        assert!(rig.calls("budget.verdict").is_empty());
        release.send(true).unwrap();
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(offer, early_request)
    })
    .await
    .unwrap();
    RESTART_OFFER_GATES.lock().unwrap().remove(&rig.session);
    assert_eq!(rig.stored().spend_checks.unwrap().ordinal, 1);
}

#[tokio::test(start_paused = true)]
async fn claude_spend_gate_reuses_the_verdict_id_for_resent_messages_and_stops_while_paused() {
    let rig = claude_rig(true).await;
    let [one, two, three] = ["first", "second", "third"].map(digest);
    assert_eq!(rig.claude_admit(&one, false).await.credential_id(), Some(A));
    let Answer::Forward {
        step_token: Some(token),
    } = rig.gate(&one, Some(A)).await
    else {
        panic!("the first step spends the routing reservation");
    };
    assert!(rig.calls("budget.verdict").is_empty());
    rig.gate_predecessor(1);
    rig.fake.budget_missing.store(true, SeqCst);
    assert_eq!(
        rig.gate(&two, Some(A)).await,
        Answer::Forward {
            step_token: Some(token.clone())
        }
    );
    assert!(
        rig.calls("budget.verdict").is_empty(),
        "an unavailable owner is not an allow verdict"
    );
    let stored = rig.stored();
    let checks = stored.spend_checks.unwrap();
    assert_eq!(checks.steps[&two].questions.len(), 1);
    rig.fake.budget_missing.store(false, SeqCst);
    for _ in 0..2 {
        assert_eq!(
            rig.gate(&two, Some(A)).await,
            Answer::Forward {
                step_token: Some(token.clone())
            }
        );
    }
    let checks = rig.calls("budget.verdict");
    assert_eq!(checks.len(), 2);
    assert_eq!(checks[0], checks[1]);
    assert_eq!(checks[0]["credential_id"], A);
    assert_eq!(checks[0]["est_cost_nanos"], 86_000);
    let stored = rig.stored();
    let saved = &stored.spend_checks.as_ref().unwrap().steps[&two].questions;
    assert_eq!(saved.len(), 1);
    assert_eq!(
        saved.values().next().unwrap().request_id,
        checks[0]["request_id"].as_str().unwrap()
    );

    rig.gate_predecessor(2);
    *rig.fake.verdict_reply.lock().unwrap() = Ok(pending());
    let pause = rig.gate(&three, Some(A)).await;
    assert_eq!(
        pause,
        Answer::Pause {
            spend_limit: serde_json::from_value(
                json!({"limit": pending()["limit"], "card_id":"card-a"})
            )
            .unwrap()
        }
    );
    let calls = rig.calls("budget.verdict");
    assert_eq!(calls.len(), 3);
    assert_ne!(calls[2]["request_id"], calls[1]["request_id"]);
    assert_eq!(rig.gate(&three, Some(A)).await, pause);
    assert_eq!(rig.gate(&two, None).await, pause);
    assert_eq!(rig.calls("budget.verdict"), calls);
    assert_eq!(rig.gate("different digest", Some(A)).await, pause);
    assert_eq!(
        spend_gate(&rig.f.runner, &rig.session, "replaced-run", &three, Some(A)).await,
        Answer::Stop
    );
}

#[tokio::test(start_paused = true)]
async fn claude_spend_gate_preserves_holdless_routing_and_does_not_write() {
    let rig = claude_rig(false).await;
    super::subscription(&rig.fake);
    rig.f.runner.set_account_reuse(false);
    let runner = &rig.f.runner;
    let digest = digest("same request");
    let legacy = runner
        .admit_account_until_capacity(
            &rig.session,
            "anthropic",
            "opus",
            Some(17),
            None,
            std::future::pending(),
        )
        .await;
    let main = rig.claude_admit(&digest, false).await;
    assert_eq!(main, legacy);
    let [baseline, mut checked]: [Value; 2] = rig.fake.account_requests().try_into().unwrap();
    assert_ne!(
        baseline["admission_id"], checked["admission_id"],
        "ordinary live asks have fresh IDs"
    );
    checked["admission_id"] = baseline["admission_id"].clone();
    assert_eq!(
        serde_json::to_vec(&checked).unwrap(),
        serde_json::to_vec(&baseline).unwrap()
    );

    let before = runner.store.write_transactions();
    assert_eq!(
        rig.gate(&digest, Some(A)).await,
        Answer::Forward { step_token: None }
    );
    assert_eq!(
        rig.gate(&digest, None).await,
        Answer::Forward { step_token: None }
    );
    assert_eq!(runner.store.write_transactions(), before);
    assert!(rig.stored().spend_checks.is_none());
    assert_eq!(rig.fake.budget_discoveries.load(SeqCst), 0);
    assert!(rig.pricing.calls.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn claude_spend_gate_continuation_checks_the_billed_credential_with_the_same_ordinal() {
    use cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE;

    let rig = claude_rig(true).await;
    let [one, two] = ["first", "second"].map(digest);
    *rig.fake.capabilities.lock().unwrap() = Some([ACCOUNT_CONTINUE.into()].into());
    rig.claude_admit(&one, false).await;
    let placement = rig.stored().budget_hold.unwrap().admission_id;
    assert!(matches!(
        rig.gate(&one, Some(A)).await,
        Answer::Forward { .. }
    ));
    assert!(rig.calls("budget.verdict").is_empty());
    rig.gate_predecessor(1);
    let Answer::Forward {
        step_token: Some(a_token),
    } = rig.gate(&two, Some(A)).await
    else {
        panic!("the first credential is allowed");
    };

    rig.ask(&json!({"op":"report","sequence":1,"report":{
        "outcome":"exhausted","account_id":"a","credential_id":"key-a",
        "window":"5h","pool":"opus","resets_at":9_000_000,"retry_after_s":60
    }}))
    .await;
    *rig.fake.answer.lock().unwrap() = Ok(json!({"kind":"offer","account":"b",
        "credential_id":"key-b","decision_id":"next","valid_until_ms":9_000_000,
        "budget_hold":{"hold_id":"hold-a","expires_at_ms":9_000_000}}));
    assert_eq!(rig.claude_admit(&two, true).await.credential_id(), Some(B));
    let asks = rig.fake.account_requests();
    assert_eq!(asks.len(), 2);
    assert_eq!(asks[1]["mode"], "continue");
    assert!(asks[1]["selection_id"].is_string());
    assert_eq!(rig.stored().budget_hold.unwrap().admission_id, placement);
    let Answer::Forward {
        step_token: Some(b_token),
    } = rig.gate(&two, Some(B)).await
    else {
        panic!("the second credential is allowed under its own check");
    };
    assert_ne!(a_token, b_token);
    let calls = rig.calls("budget.verdict");
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1]["credential_id"], B);
    assert_eq!(calls[0]["est_cost_nanos"], calls[1]["est_cost_nanos"]);
    assert_ne!(calls[0]["request_id"], calls[1]["request_id"]);
    let stored = rig.stored();
    let checks = stored.spend_checks.unwrap();
    assert_eq!(checks.ordinal, 2);
    assert_eq!(checks.steps[&two].questions.len(), 2);
    *rig.fake.verdict_reply.lock().unwrap() = Ok(refused());
    assert!(matches!(
        rig.gate(&two, Some(B)).await,
        Answer::Pause { .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn claude_spend_gate_continuation_without_evidence_uses_a_live_ask() {
    let rig = claude_rig(false).await;
    assert_eq!(
        rig.claude_admit(&digest("first"), false)
            .await
            .credential_id(),
        Some(A)
    );
    select(&rig.fake, "b", None);
    assert_eq!(
        rig.claude_admit(&digest("next"), true)
            .await
            .credential_id(),
        Some(B)
    );
    let asks = rig.fake.account_requests();
    assert_eq!(asks.len(), 2);
    assert!(asks[1].get("selection_id").is_none());
}

#[tokio::test(start_paused = true)]
async fn claude_payer_validates_delayed_tokens_against_the_stored_session_and_credential() {
    let mut rig = claude_rig(true).await;
    let digest = digest("first");
    rig.claude_admit(&digest, false).await;
    let original_placement = rig.stored().budget_hold.unwrap().admission_id;
    let Answer::Forward {
        step_token: Some(token),
    } = rig.gate(&digest, Some(A)).await
    else {
        panic!("held request needs a token");
    };
    rig.rewrite(|run| {
        run.budget_hold = None;
        run.state = "interrupted".into();
    });
    rig.restart(true);
    rig.f
        .runner
        .store
        .write("foreign", |tx| {
            tx.put_session(&json!({
        "harness": host::CLAUDE_CODE, "session":"foreign", "host":{"native_id":"foreign-host"},
    }), 1)
        })
        .unwrap();

    for (session, attempt, offered, credential, kind) in [
        (rig.session.as_str(), "valid", token.clone(), A, "primary"),
        (
            rig.session.as_str(),
            "other-credential",
            token.clone(),
            B,
            "primary",
        ),
        (
            rig.session.as_str(),
            "modified",
            format!("{token}-modified"),
            A,
            "primary",
        ),
        (rig.session.as_str(), "row-less", token.clone(), A, "title"),
        ("foreign", "foreign", token, A, "primary"),
    ] {
        let mut wire = crate::payer::report::stand_in(attempt, kind, "completed");
        wire["step_token"] = json!(offered);
        wire["credential_id"] = json!(credential);
        wire["admission_id"] = json!("wire-id-is-not-trusted");
        let crate::payer::report::Read::Billing(report) = crate::payer::report::Report::read(&wire)
        else {
            panic!("valid billing report")
        };
        rig.f
            .runner
            .store
            .write(session, |tx| tx.take_billing(&report, 1_000_000, None))
            .unwrap();
        let stamped: Option<String> = rig.f.runner.store.snapshot(session, |tx| {
            tx.tx.query_row("SELECT json_extract(row,'$.admission_id') FROM harness_runner_payer_outbox WHERE attempt_id=?1", [attempt], |row| row.get(0))
        }).unwrap();
        assert_eq!(
            stamped.as_deref(),
            (attempt == "valid").then_some(original_placement.as_str()),
            "{attempt}"
        );
    }
}
