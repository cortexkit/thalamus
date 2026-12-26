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

/// The published answers for each case (llm-runner §14.8), copied from
/// `cortexkit-role-llm-runner` 0.10.54.
fn vectors() -> Value {
    let bytes = include_bytes!("test-vectors/catalog-withdrawn.json");
    let sum = format!(
        "{:x}  catalog-withdrawn.json\n",
        <sha2::Sha256 as sha2::Digest>::digest(bytes)
    );
    assert_eq!(sum, include_str!("test-vectors/SHA256SUMS"));
    serde_json::from_slice(bytes).unwrap()
}

/// `actual` answers what the published case does. The case's ids and times are samples:
/// only that they are there is compared.
fn assert_published(name: &str, published: &Value, actual: &Value) {
    match published {
        Value::Object(members) => {
            for (key, published) in members {
                let actual = &actual[key];
                match key.as_str() {
                    "run_id" | "submission_id" => {
                        assert!(actual.is_string(), "{name}: {key}: {actual}")
                    }
                    "since_ms" | "seq" => assert!(actual.is_u64(), "{name}: {key}: {actual}"),
                    "cursor" => assert!(!actual.is_null(), "{name}: no {key}"),
                    _ => assert_published(&format!("{name}: {key}"), published, actual),
                }
            }
        }
        _ => assert_eq!(actual, published, "{name}"),
    }
}

fn refuse_turns(f: &Fixture, refusal: Option<TrustRefusal>) {
    if refusal == Some(TrustRefusal::RefreshFailed) {
        *f.host.catalog_prepare.lock().unwrap() = refusal;
    } else {
        *f.host.catalog_prepare.lock().unwrap() = None;
        *f.host.catalog_turn.lock().unwrap() = refusal;
    }
}

/// A send that would start a turn is refused while the catalog is withdrawn, can't be
/// checked or can't be read again, for a new session and for one that has run before, and
/// leaves no record. The same `send_id` is taken once the catalog is trusted again.
#[tokio::test]
async fn a_send_that_would_start_a_turn_is_refused_before_it_is_recorded() {
    let published = vectors();
    let published = published["refused_sends"].as_array().unwrap();
    assert_eq!(published.len(), 3);
    for (refusal, published) in [
        TrustRefusal::Withdrawn,
        TrustRefusal::Unchecked,
        TrustRefusal::RefreshFailed,
    ]
    .into_iter()
    .zip(published)
    {
        let check = |refused: Refusal| {
            assert_eq!(refused.code, published["code"], "{published}");
            assert_eq!(refused.detail, Some(published["detail"].clone()));
            assert_eq!(refused.message, refusal.message());
            assert_eq!(
                cortexkit_role_llm_runner::errors::is_retryable(&refused.code),
                published["retryable"]
            );
        };
        let f = fixture();
        let owner = owner();
        refuse_turns(&f, Some(refusal));
        check(
            f.call(&owner, "session.send", send("hello", "first"))
                .await
                .unwrap_err(),
        );
        let reference = owner.session_ref().unwrap();
        assert!(f.runner.session(&reference).unwrap().is_none());

        refuse_turns(&f, None);
        let reference = finished_first_turn(&f).await;
        let before = runs(&f, &reference).len();
        refuse_turns(&f, Some(refusal));
        check(
            f.call(&owner, "session.send", send("again", "second"))
                .await
                .unwrap_err(),
        );
        assert_eq!(runs(&f, &reference).len(), before);
        assert!(sends(&f, &reference).is_empty());
        // A send accepted earlier is answered from its record.
        let earlier = f
            .call(&owner, "session.send", send("hello", "first"))
            .await
            .unwrap();
        assert_eq!(earlier["state"], "finished", "{earlier}");
        refuse_turns(&f, None);
        f.call(&owner, "session.send", send("again", "second"))
            .await
            .unwrap();
        assert_eq!(runs(&f, &reference).len(), before + 1);
    }
}

/// A program that only has to be replaced takes the send as a host update does: it is
/// accepted, starts nothing, and goes out once the replacement holds trusted data.
#[tokio::test]
async fn an_accepted_send_waits_for_its_program_to_be_replaced() {
    let f = fixture();
    let reference = finished_first_turn(&f).await;
    let delivered = || f.host.session(|session| session.rows.len());
    let before = delivered();
    refuse_turns(&f, Some(TrustRefusal::Changed));
    f.call(&owner(), "session.send", send("wait", "second"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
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

    refuse_turns(&f, None);
    f.observe(&reference).await;
    f.observe(&reference).await;
    assert_eq!(delivered(), before + 1);
}

/// A withdrawal stops the program too. A send that finds it gone is told of the withdrawal,
/// which lasts until a new catalog is trusted, and not that the program is coming back.
#[tokio::test]
async fn a_send_to_a_stopped_program_is_told_of_the_withdrawal() {
    use crate::runner::host::HeldClassification;
    use std::sync::atomic::Ordering;

    let f = fixture();
    let reference = finished_first_turn(&f).await;
    f.host.held.store(true, Ordering::SeqCst);
    *f.host.held_classification.lock().unwrap() = HeldClassification::NotClassified;
    let before = runs(&f, &reference).len();
    for (refusal, code) in [
        (Some(TrustRefusal::Withdrawn), "catalog_withdrawn"),
        (Some(TrustRefusal::Unchecked), "catalog_withdrawn"),
        // The program is only being replaced.
        (Some(TrustRefusal::Changed), "transient"),
        (None, "transient"),
    ] {
        refuse_turns(&f, refusal);
        let refused = f
            .call(&owner(), "session.send", send("again", "second"))
            .await
            .unwrap_err();
        assert_eq!(refused.code, code, "{refusal:?}: {refused:?}");
        assert_eq!(runs(&f, &reference).len(), before);
        assert!(sends(&f, &reference).is_empty());
    }
}

/// What a caller reads of the send `send_id` and the newest run, by the names the
/// published cases use.
async fn answers(f: &Fixture, send_id: &str, run_id: &str) -> Value {
    let owner = owner();
    let call = async |method: &str, params: Value| f.call(&owner, method, params).await.unwrap();
    let head = call("session.head", json!({})).await;
    let mut subscription = f
        .runner
        .subscribe(
            &owner,
            &json!({"from": cortexkit_role_llm_runner::subscribe::SubscribeFrom::Start}),
        )
        .await
        .unwrap();
    let mut frames = Vec::new();
    for _ in 0..4 {
        frames.extend(f.runner.poll_later(&mut subscription).await.unwrap());
    }
    let ended = frames
        .iter()
        .rev()
        .find(|frame| frame["run_id"] == run_id && frame["state"] == "error")
        .unwrap_or_else(|| panic!("the run's end isn't in the stream: {frames:?}"));
    json!({
        "send_status": call("session.send_status", json!({"send_id": send_id})).await,
        "status": call("run.status", json!({"run_id": run_id})).await,
        "result": call("run.result", json!({"run_id": run_id})).await,
        "head": head["last_run_state"],
        "last_run_error": head["last_run_error"],
        "subscribe": ended.clone(),
    })
}

/// A send accepted before the withdrawal stays queued while the turn before it runs. When
/// its own turn is due it ends undelivered with its run, in one write: a runner started
/// right after it reads both. So does every send behind it.
#[tokio::test]
async fn a_queued_send_ends_undelivered_when_its_turn_is_due() {
    let published = vectors();
    let runs_published = published["runs"].as_array().unwrap();
    for (refusal, published) in [
        (TrustRefusal::Withdrawn, &runs_published[0]),
        (TrustRefusal::RefreshFailed, &runs_published[4]),
    ] {
        let mut f = fixture();
        let owner = owner();
        let reference = owner.session_ref().unwrap();
        f.call(&owner, "session.send", send("hello", "first"))
            .await
            .unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        for id in ["second", "third"] {
            f.call(&owner, "session.send", send(id, id)).await.unwrap();
        }
        refuse_turns(&f, Some(refusal));
        f.observe(&reference).await;
        assert_eq!(
            sends(&f, &reference).len(),
            2,
            "ended before its turn was due"
        );

        f.host.answer(&f.host.only(), "done");
        f.observe(&reference).await;
        f.observe(&reference).await;
        let rows = f.host.session(|session| session.rows.len());
        f.restart();
        assert!(sends(&f, &reference).is_empty());
        for id in ["second", "third"] {
            let status = f
                .call(&owner, "session.send_status", json!({"send_id": id}))
                .await
                .unwrap();
            let run = status["run_id"].as_str().unwrap().to_owned();
            let answers = answers(&f, id, &run).await;
            if id == "third" {
                assert_published(
                    published["name"].as_str().unwrap(),
                    published_case(published),
                    &answers,
                );
            } else {
                assert_published(
                    "send_status",
                    &published["send_status"],
                    &answers["send_status"],
                );
                assert_published("status", &published["status"], &answers["status"]);
            }
            assert!(answers["status"]
                .get("usage")
                .is_none_or(|usage| { usage["steps"].as_u64().unwrap_or_default() == 0 }));
        }
        refuse_turns(&f, None);
        f.observe(&reference).await;
        assert_eq!(
            f.host.session(|session| session.rows.len()),
            rows,
            "words that read as undelivered were sent"
        );
    }
}

/// A send whose run was recorded when it was accepted ends with that run.
#[tokio::test]
async fn a_send_held_with_its_run_ends_with_it() {
    let f = fixture();
    let owner = owner();
    let reference = finished_first_turn(&f).await;
    assert!(f.runner.begin_intake(&reference));
    let accepted = f
        .call(&owner, "session.send", send("wait", "second"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    refuse_turns(&f, Some(TrustRefusal::Withdrawn));
    f.observe(&reference).await;
    assert_eq!(
        sends(&f, &reference).len(),
        1,
        "ended before its turn was due"
    );
    f.runner.end_intake(&reference).await;
    f.observe(&reference).await;
    let status = f
        .call(&owner, "session.send_status", json!({"send_id":"second"}))
        .await
        .unwrap();
    assert_eq!(status["state"], "not_delivered", "{status}");
    assert_eq!(status["run_id"], accepted["run_id"]);
    assert_eq!(runs(&f, &reference).len(), 2);
}

/// A published case without its name, which only describes it.
fn published_case(case: &Value) -> &'static Value {
    let mut case = case.clone();
    case.as_object_mut().unwrap().remove("name");
    Box::leak(Box::new(case))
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
    assert_eq!(refused.code, "catalog_withdrawn");
}

/// A run keeps the trust period it was admitted in. Once its next request is refused it
/// ends with the cause, under every name the gateways and plugins report it by, and keeps
/// the usage of the step that went out.
#[tokio::test]
async fn a_run_keeps_its_period_and_ends_with_the_refusals_cause() {
    let published = vectors();
    for (reason, case) in [
        ("catalog_withdrawn", 1),
        ("catalog_replaced", 2),
        ("catalog_unchecked", 3),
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
        f.host.push(json!({"id":"m9000", "type":"assistant",
            "time":{"created":9000,"completed":9001}, "finish":"tool-calls",
            "model":{"providerID":"stub","id":"stub-model"},
            "tokens":{"input":400,"output":220,"reasoning":0,
                "cache":{"read":16000,"write":1000}},
            "content":[{"type":"text","text":"one step"}]}));
        f.observe(&reference).await;

        let refusal = TrustRefusal::from_reason(reason).unwrap();
        f.runner.refuse_step_for_catalog(&reference, refusal);
        f.host.stop_turn(&f.host.only());
        f.observe(&reference).await;
        let run = runs(&f, &reference).remove(0).run_id;
        let case = &published["runs"][case];
        assert_published(
            case["name"].as_str().unwrap(),
            published_case(case),
            &answers(&f, "first", &run).await,
        );
        // Sample replies for the modules that read a head.
        if let Some(dir) = std::env::var_os("THALAMUS_RECORD_DIR") {
            let head = f.call(&owner, "session.head", json!({})).await.unwrap();
            std::fs::write(
                std::path::Path::new(&dir).join(format!("{reason}.session-head.json")),
                serde_json::to_vec(&head).unwrap(),
            )
            .unwrap();
        }
    }
}

/// A side question whose base came from another catalog, or that no program may ask, is
/// refused with nothing recorded, so its `ask_id` stays free.
#[tokio::test]
async fn a_side_question_on_an_untrusted_base_is_refused_unrecorded() {
    use crate::runner::fork::{stand_in::StandInForks, AskRecord};

    let f = fixture();
    let owner = owner();
    let reference = owner.session_ref().unwrap();
    assert!(f.host.forks.set(Arc::new(StandInForks::default())).is_ok());
    let period = |id: &str| Some(Held::Data(Some(id.repeat(32))));
    *f.host.catalog_period.lock().unwrap() = period("a");
    let mut params = send("hello", "first");
    params["plan"] = crate::runner::tests::worker_plan();
    params["plan"]["fork_callers"] = json!(["prefrontal-core"]);
    f.call(&owner, "session.send", params).await.unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    let fork = f
        .call(&owner, "session.fork_prepare", json!({}))
        .await
        .unwrap();
    let ask = json!({"fork_id":fork["fork_id"], "ask_id":"side", "question":"Is this sent?"});
    let refused = async || {
        let refusal = f
            .call(&owner, "session.fork_ask", ask.clone())
            .await
            .unwrap_err();
        let recorded: Option<AskRecord> = f
            .runner
            .store
            .read(&reference, |tx| {
                tx.fork_ask(fork["fork_id"].as_str().unwrap(), "side")
            })
            .unwrap();
        assert!(recorded.is_none());
        json!({"code": refusal.code, "detail": refusal.detail})
    };
    let published = vectors();
    let mut replaced = published["refused_side_questions"][0].clone();
    for member in ["name", "retryable"] {
        replaced.as_object_mut().unwrap().remove(member);
    }
    *f.host.catalog_period.lock().unwrap() = period("b");
    assert_eq!(refused().await, replaced);

    *f.host.catalog_period.lock().unwrap() = period("a");
    refuse_turns(&f, Some(TrustRefusal::Withdrawn));
    assert_eq!(
        refused().await,
        json!({"code":"catalog_withdrawn", "detail":{}})
    );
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
                    code: "catalog_withdrawn".into(),
                    message: "withdrawn".into(),
                    detail: None,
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
    // A moved head's history intake holds a start whose run is already recorded.
    assert!(f.runner.begin_intake(&reference));
    f.call(&owner(), "session.send", send("wait", "second"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    assert_eq!(runs(&f, &reference).len(), 2);

    *facts.id.lock().unwrap() = second.clone();
    let period = Held::Data(Some(second));
    *f.host.catalog_period.lock().unwrap() = Some(period.clone());
    f.runner.end_intake(&reference).await;
    f.observe(&reference).await;
    assert_eq!(runs(&f, &reference).len(), 2);
    assert_eq!(f.host.session(|session| session.rows.len()), 3);
    assert_eq!(f.runner.run_catalog(&reference), period);
}

/// The limits a session's requests use come from the catalog too. Those read before a
/// withdrawal are replaced when the next run starts, and dropped when no answer replaces
/// them.
#[tokio::test]
async fn a_sessions_limits_are_read_again_in_a_new_trust_period() {
    for answered in [true, false] {
        let f = fixture();
        let facts = Arc::new(Facts {
            id: Mutex::new("a".into()),
            refuses: Mutex::new(false),
            gets: Mutex::new(0),
        });
        let trust = Arc::new(Trusts::default());
        *trust.0.lock().unwrap() = Some("a".into());
        let catalog = Catalog::new(facts.clone());
        catalog.set_trust(trust.clone());
        f.runner.set_effort_catalog(catalog);
        let mut first = send("hello", "first");
        first["model"] = json!({"provider":"anthropic", "model":"model"});
        let owner = owner();
        let reference = owner.session_ref().unwrap();
        f.call(&owner, "session.send", first).await.unwrap();
        f.handover_finished(&reference).await;
        f.host.answer(&f.host.only(), "done");
        f.observe(&reference).await;
        let read_under = || {
            let session = f.runner.session(&reference).unwrap().unwrap();
            session.serving_facts.map(|facts| facts.trust_id)
        };
        assert_eq!(read_under(), Some(Some("a".into())));

        *trust.0.lock().unwrap() = Some("b".into());
        *facts.id.lock().unwrap() = "b".into();
        *facts.refuses.lock().unwrap() = !answered;
        let mut second = send("again", "second");
        second["model"] = json!({"provider":"anthropic", "model":"model"});
        f.call(&owner, "session.send", second).await.unwrap();
        f.handover_finished(&reference).await;
        assert_eq!(read_under(), answered.then(|| Some("b".into())));
    }
}
