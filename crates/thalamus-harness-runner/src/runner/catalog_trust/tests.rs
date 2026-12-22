use super::*;
use crate::compaction::client::{Error as TransportError, Transport};
use crate::runner::{
    effort_catalog::Catalog,
    stand_in::{fixture, owner, Fixture},
    tests::send,
    SendRecord,
};
use fusiform_protocol::{CatalogTrustFormat, CatalogTrustState};
use serde_json::Value;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

fn runs(f: &Fixture, reference: &str) -> Vec<RunRecord> {
    f.runner
        .store
        .read(reference, |tx| tx.runs::<RunRecord>())
        .unwrap()
}

fn sends(f: &Fixture, reference: &str) -> Vec<SendRecord> {
    f.runner
        .store
        .read(reference, |tx| tx.live_sends::<SendRecord>())
        .unwrap()
}

async fn finished_first_turn(f: &Fixture) -> String {
    let owner = owner();
    let reference = owner.session_ref().unwrap();
    f.call(&owner, "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    reference
}

/// A send that would start a turn is refused while the catalog is withdrawn or can't be
/// checked, for a new session and for one that has run before, and leaves no record. The
/// same send is taken once the catalog is trusted again.
#[tokio::test]
async fn a_send_that_would_start_a_turn_is_refused_before_it_is_recorded() {
    for (refusal, code, message) in [
        (
            TrustRefusal::Withdrawn,
            "catalog_withdrawn",
            "The model list this agent was started with is no longer trusted, so nothing was sent.",
        ),
        (
            TrustRefusal::Unchecked,
            "catalog_unchecked",
            "The model list for this agent can't be checked, so nothing was sent.",
        ),
    ] {
        let f = fixture();
        let owner = owner();
        *f.host.catalog_turn.lock().unwrap() = Some(refusal);
        let refused = f
            .call(&owner, "session.send", send("hello", "first"))
            .await
            .unwrap_err();
        assert_eq!(refused.code, "host_unavailable");
        assert_eq!(refused.message, message);
        assert_eq!(refused.detail, Some(json!({"host_error": code})));
        let reference = owner.session_ref().unwrap();
        assert!(f.runner.session(&reference).unwrap().is_none());

        *f.host.catalog_turn.lock().unwrap() = None;
        let reference = finished_first_turn(&f).await;
        let before = runs(&f, &reference).len();
        *f.host.catalog_turn.lock().unwrap() = Some(refusal);
        let refused = f
            .call(&owner, "session.send", send("again", "second"))
            .await
            .unwrap_err();
        assert_eq!(refused.code, "host_unavailable");
        assert_eq!(runs(&f, &reference).len(), before);
        assert!(sends(&f, &reference).is_empty());
        *f.host.catalog_turn.lock().unwrap() = None;
        f.call(&owner, "session.send", send("again", "second"))
            .await
            .unwrap();
        assert_eq!(runs(&f, &reference).len(), before + 1);
    }
}

/// A program that only has to be replaced takes the send as a host update does: it is
/// accepted, starts nothing, and goes out once the replacement holds trusted data. What
/// was accepted before a withdrawal waits the same way, however long that lasts.
#[tokio::test]
async fn an_accepted_send_waits_until_its_program_may_start_a_turn() {
    let f = fixture();
    let owner = owner();
    let reference = finished_first_turn(&f).await;
    let delivered = || f.host.session(|session| session.rows.len());
    let before = delivered();
    *f.host.catalog_turn.lock().unwrap() = Some(TrustRefusal::Changed);
    f.call(&owner, "session.send", send("wait", "second"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    assert_eq!(delivered(), before);

    *f.host.catalog_turn.lock().unwrap() = Some(TrustRefusal::Withdrawn);
    // Longer than an unreachable host is waited for.
    for _ in 0..3 {
        f.clock
            .fetch_add(600_000, std::sync::atomic::Ordering::SeqCst);
        f.runner
            .host_waiting(&reference, Some("host_unreachable"))
            .unwrap();
        f.observe(&reference).await;
    }
    assert_eq!(delivered(), before);
    assert_eq!(
        sends(&f, &reference).len(),
        1,
        "the waiting send was given up"
    );

    *f.host.catalog_turn.lock().unwrap() = None;
    f.observe(&reference).await;
    f.observe(&reference).await;
    assert_eq!(delivered(), before + 1);
}

/// A steer joins the turn in progress, which the program checks itself, so it is taken
/// while a turn runs even though no new turn could start.
#[tokio::test]
async fn a_steer_into_a_running_turn_is_taken() {
    let f = fixture();
    let owner = owner();
    f.call(&owner, "session.send", send("hello", "first"))
        .await
        .unwrap();
    let reference = owner.session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    *f.host.catalog_turn.lock().unwrap() = Some(TrustRefusal::Withdrawn);
    let mut steer = send("one more thing", "steer");
    steer["delivery"] = json!("steer");
    f.call(&owner, "session.send", steer).await.unwrap();
    let refused = f
        .call(&owner, "session.send", send("next", "queued"))
        .await
        .unwrap_err();
    assert_eq!(refused.code, "host_unavailable");
}

/// A run keeps the trust period it was admitted in, and ends with the refusal's own code
/// and message once its request is refused.
#[tokio::test]
async fn a_run_keeps_its_period_and_ends_with_the_refusals_code() {
    for (refusal, code) in [
        (TrustRefusal::Withdrawn, "catalog_withdrawn"),
        (TrustRefusal::Changed, "catalog_withdrawn"),
        (TrustRefusal::Unchecked, "catalog_unchecked"),
    ] {
        let f = fixture();
        let owner = owner();
        let reference = owner.session_ref().unwrap();
        let period = Held::Data(Some("a".repeat(32)));
        *f.host.catalog_period.lock().unwrap() = Some(period.clone());
        f.call(&owner, "session.send", send("hello", "first"))
            .await
            .unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        *f.host.catalog_period.lock().unwrap() = Some(Held::Data(Some("b".repeat(32))));
        assert_eq!(f.runner.run_catalog(&reference), period);

        f.runner.refuse_step_for_catalog(&reference, refusal);
        f.host.stop_turn(&f.host.only());
        f.observe(&reference).await;
        let run = runs(&f, &reference).remove(0);
        assert_eq!(run.state, "error", "{run:?}");
        let error = run.error.unwrap();
        assert_eq!(error["provider_code"], code);
        assert_eq!(error["message"], refusal.message());
    }
}

/// A run without a period in its record was admitted before there were any.
#[test]
fn a_run_record_without_a_period_still_decodes_and_an_older_build_reads_ours() {
    let old = json!({"run_id":"run", "lineage":"lineage", "send_id":"send", "state":"active"});
    let mut run: RunRecord = serde_json::from_value(old).unwrap();
    assert_eq!(run.catalog, None);
    assert!(serde_json::to_value(&run).unwrap().get("catalog").is_none());
    for held in [
        Held::NoCatalogData,
        Held::Data(None),
        Held::Data(Some("a".repeat(32))),
    ] {
        run.catalog = Some(held.clone());
        let stored = serde_json::to_string(&run).unwrap();
        let read: RunRecord = serde_json::from_str(&stored).unwrap();
        assert_eq!(read.catalog, Some(held));
    }
}

/// The module's view of the trust state: the id trusted now, or none while withdrawn.
#[derive(Default)]
struct Trusts(Mutex<Option<String>>, Mutex<Vec<&'static str>>);

impl TrustState for Trusts {
    fn status_answered(&self, _: Instant, trust: Option<&CatalogTrust>) {
        self.1.lock().unwrap().push(match trust {
            Some(_) => "trust",
            None => "no trust",
        });
    }
    fn status_unanswered(&self) {
        self.1.lock().unwrap().push("unanswered");
    }
    fn refused_as_withdrawn(&self) {
        self.1.lock().unwrap().push("refused");
    }
    fn permits(&self, id: Option<&str>) -> bool {
        let current = self.0.lock().unwrap();
        current.is_some() && current.as_deref() == id
    }
}

/// A catalog whose facts and trust id a test sets.
struct Facts {
    id: Mutex<String>,
    refuses: Mutex<bool>,
    gets: Mutex<usize>,
}

#[async_trait::async_trait]
impl Transport for Facts {
    async fn request(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, TransportError> {
        let body: Value = serde_json::from_slice(&body).unwrap();
        let id = self.id.lock().unwrap().clone();
        let reply = if body["name"] == "catalog.status" {
            let trust = CatalogTrust {
                format: CatalogTrustFormat::V1,
                state: CatalogTrustState::Withdrawn,
                id,
                since_ms: 1,
                key_list_seq: 1,
                reason: String::new(),
            };
            let mut trust = serde_json::to_value(trust).unwrap();
            trust["proof_pending"] = json!(false);
            json!({"source":"models.dev", "catalog_version":1, "model_count":1,
                "era_count":1, "recent_polls":[], "trust":trust})
        } else {
            *self.gets.lock().unwrap() += 1;
            if *self.refuses.lock().unwrap() {
                return Err(TransportError::Refused {
                    code: CATALOG_WITHDRAWN.into(),
                    message: "withdrawn".into(),
                });
            }
            json!({"source":"models.dev", "resolved_at_ms":1, "catalog_version":1,
                "trust_id":id, "models":{"anthropic/model":{
                    "capability.effort_change_cache":true,
                    "capability.preserved_reasoning":true}}})
        };
        Ok(serde_json::to_vec(&reply).unwrap())
    }
}

/// Cached facts answer only while the catalog they came from is the trusted one. During a
/// withdrawal nothing is known, not even the last answer an outage would still use, and a
/// refused read passes on what the status answer says.
#[tokio::test]
async fn cached_facts_are_forgotten_with_the_trust_in_their_catalog() {
    let facts = Arc::new(Facts {
        id: Mutex::new("a".into()),
        refuses: Mutex::new(false),
        gets: Mutex::new(0),
    });
    let trust = Arc::new(Trusts::default());
    *trust.0.lock().unwrap() = Some("a".into());
    let catalog = Catalog::new(facts.clone());
    catalog.set_trust(trust.clone());
    assert!(catalog.supports("anthropic", "model").await);
    assert_eq!(catalog.cached("anthropic", "model"), Some(true));

    // Withdrawn: Model Catalog refuses, and nothing read before it is used.
    *trust.0.lock().unwrap() = None;
    *facts.refuses.lock().unwrap() = true;
    *facts.id.lock().unwrap() = "f".repeat(32);
    assert_eq!(catalog.cached("anthropic", "model"), None);
    assert!(!catalog.supports("anthropic", "model").await);
    assert_eq!(catalog.preserved_for_test("anthropic", "model"), None);
    assert_eq!(*trust.1.lock().unwrap(), ["trust"]);

    // An answer from before the recovery arrives late and is thrown away.
    *facts.refuses.lock().unwrap() = false;
    *facts.id.lock().unwrap() = "a".into();
    *trust.0.lock().unwrap() = Some("b".into());
    assert!(!catalog.supports("anthropic", "model").await);
    assert_eq!(catalog.cached("anthropic", "model"), None);

    // The recovered catalog has the same version and another id.
    *facts.id.lock().unwrap() = "b".into();
    assert!(catalog.supports("anthropic", "model").await);
    assert_eq!(*facts.gets.lock().unwrap(), 4);
}

/// A send accepted before a withdrawal starts its run after the recovery, so the run
/// belongs to the new trust period and its requests go out.
#[tokio::test]
async fn a_run_that_waited_out_a_withdrawal_belongs_to_the_period_it_starts_in() {
    let f = fixture();
    let (first, second) = ("a".repeat(32), "b".repeat(32));
    let facts = Arc::new(Facts {
        id: Mutex::new(first.clone()),
        refuses: Mutex::new(false),
        gets: Mutex::new(0),
    });
    f.runner.set_effort_catalog(Catalog::new(facts.clone()));
    *f.host.catalog_period.lock().unwrap() = Some(Held::Data(Some(first)));
    let reference = finished_first_turn(&f).await;
    *f.host.catalog_turn.lock().unwrap() = Some(TrustRefusal::Changed);
    f.call(&owner(), "session.send", send("wait", "second"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;

    *facts.id.lock().unwrap() = second.clone();
    let period = Held::Data(Some(second));
    *f.host.catalog_period.lock().unwrap() = Some(period.clone());
    *f.host.catalog_turn.lock().unwrap() = None;
    f.observe(&reference).await;
    f.observe(&reference).await;
    assert_eq!(runs(&f, &reference).len(), 2);
    assert_eq!(f.runner.run_catalog(&reference), period);
}
