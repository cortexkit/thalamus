use super::*;
use crate::compaction::client::Error;
use crate::runner::{stand_in, RunRecord};
use crate::RunnerAssembly;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use tokio::sync::oneshot;

type Pause = (oneshot::Sender<()>, oneshot::Receiver<()>);

fn expected_prefixes() -> Value {
    json!([
        FACT,
        PRESERVED_REASONING,
        IMAGE_COUNT,
        IMAGE_EDGE,
        REQUEST_BYTES,
        IMAGE_BYTES,
        IMAGE_FORMATS,
        "limit.input",
        "limit.context",
        "limit.output",
        INPUT_MODALITIES,
        EFFORT_OPTIONS,
        EFFORT_DEFAULT,
        ROUTE_EFFORT_DEFAULT,
        "capability.temperature",
        "limit.temperature_",
        "capability.persistent_reasoning"
    ])
}

#[derive(Default)]
pub struct Fusiform {
    pub fact: Mutex<Option<bool>>,
    pub preserved_reasoning: Mutex<Option<bool>>,
    pub media: Mutex<serde_json::Map<String, Value>>,
    pub down: AtomicBool,
    loading: AtomicBool,
    version: AtomicI64,
    pub calls: Mutex<Vec<Value>>,
    pause_next_get: Mutex<Option<Pause>>,
}

#[async_trait::async_trait]
impl Transport for Fusiform {
    async fn request(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, Error> {
        let body: Value = serde_json::from_slice(&body).unwrap();
        self.calls.lock().unwrap().push(body.clone());
        if body["name"] == "catalog.get" {
            let pause = self.pause_next_get.lock().unwrap().take();
            if let Some((entered, release)) = pause {
                entered.send(()).unwrap();
                release.await.unwrap();
            }
        }
        if self.down.load(Ordering::SeqCst) {
            return Err(Error::Unavailable);
        }
        let args = &body["arguments"];
        let version = self.version.load(Ordering::SeqCst);
        let response = match body["name"].as_str() {
            Some("catalog.get") => {
                assert_eq!(args["fact_prefixes"], expected_prefixes());
                let key = format!(
                    "{}/{}",
                    args["provider_id"].as_str().unwrap(),
                    args["model_id"].as_str().unwrap()
                );
                let mut facts = self
                    .fact
                    .lock()
                    .unwrap()
                    .map_or(json!({}), |fact| json!({(FACT):fact}));
                if let Some(preserved) = *self.preserved_reasoning.lock().unwrap() {
                    facts[PRESERVED_REASONING] = json!(preserved);
                }
                facts
                    .as_object_mut()
                    .unwrap()
                    .extend(self.media.lock().unwrap().clone());
                json!({"source":"models.dev", "resolved_at_ms":1, "catalog_version":version,
                    "models": {(key):facts}})
            }
            Some("catalog.status") => {
                let mut status = json!({"source":"models.dev", "catalog_version":version,
                    "model_count":1, "era_count":1, "recent_polls":[]});
                if self.loading.load(Ordering::SeqCst) {
                    status["history_loading"] = json!(true);
                }
                status
            }
            name => panic!("unexpected Fusiform call: {name:?}"),
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

#[tokio::test]
async fn catalog_reads_and_caches_host_aliases_under_the_fleet_name() {
    let transport = Arc::new(Fusiform::default());
    *transport.fact.lock().unwrap() = Some(true);
    *transport.preserved_reasoning.lock().unwrap() = Some(true);
    let catalog = Catalog::new(transport.clone());
    for (alias, fleet, model) in [
        ("openai-codex", "openai", "gpt-test"),
        ("google-platform", "google", "gemini-test"),
        ("openai-platform", "openai", "gpt-paid-test"),
        ("anthropic-platform", "anthropic", "claude-test"),
    ] {
        assert!(catalog.supports(alias, model).await);
        assert_eq!(catalog.preserved(fleet, model), Some(true));
        assert!(catalog.supports(fleet, model).await);
        assert_eq!(catalog.cached(alias, model), Some(true));
    }
    let calls = transport.calls.lock().unwrap();
    let asked: Vec<_> = calls
        .iter()
        .map(|call| call["arguments"]["provider_id"].as_str().unwrap())
        .collect();
    assert_eq!(asked, ["openai", "google", "openai", "anthropic"]);
}

#[tokio::test]
async fn uncovered_plane_counts_as_a_catalog_answer_not_an_outage() {
    use std::sync::atomic::AtomicUsize;
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::{layer::Context, prelude::*, Layer};

    struct Warnings(Arc<AtomicUsize>);
    impl<S: tracing::Subscriber> Layer<S> for Warnings {
        fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
            if event.metadata().target() == "remote_availability"
                && event.metadata().level() == &tracing::Level::WARN
            {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    struct PlaneRefusal;
    #[async_trait::async_trait]
    impl Transport for PlaneRefusal {
        async fn request(&self, _: Vec<u8>, _: Duration) -> Result<Vec<u8>, Error> {
            Err(Error::Unavailable)
        }

        async fn request_with_refusal(
            &self,
            _: Vec<u8>,
            _: Duration,
            code: Option<&str>,
        ) -> Result<Vec<u8>, Error> {
            // An ordinary read names the withdrawal refusal instead.
            if code == Some("catalog_withdrawn") {
                return Err(Error::Unavailable);
            }
            assert_eq!(code, Some("no_coverage"));
            Err(Error::Refused {
                code: "no_coverage".into(),
                message: "no billing plane declared".into(),
                detail: None,
            })
        }
    }

    let warnings = Arc::new(AtomicUsize::new(0));
    let subscriber = tracing_subscriber::registry().with(Warnings(warnings.clone()));
    let catalog = Catalog::new(Arc::new(PlaneRefusal));
    async {
        let plane = json!({"provider_id": "some-provider", "auth_method": "some-method"});
        assert!(matches!(
            catalog.get_plane(plane.clone()).await,
            Some(PlaneRead::Uncovered)
        ));
        assert_eq!(warnings.load(Ordering::Relaxed), 0);
        assert!(catalog.get(json!({})).await.is_none());
        assert_eq!(warnings.load(Ordering::Relaxed), 1);
        assert!(matches!(
            catalog.get_plane(plane).await,
            Some(PlaneRead::Uncovered)
        ));
        assert!(catalog.get(json!({})).await.is_none());
        assert_eq!(warnings.load(Ordering::Relaxed), 2);
    }
    .with_subscriber(subscriber)
    .await;
}

/// The catalog knows a company gateway's models only by the provider that the gateway serves.
#[tokio::test]
async fn a_gateways_model_has_the_facts_of_the_provider_it_serves() {
    let harness = stand_in::fixture();
    start(&harness).await;
    let reference = stand_in::owner().session_ref().unwrap();
    let fusiform = Arc::new(Fusiform::default());
    *fusiform.preserved_reasoning.lock().unwrap() = Some(true);
    harness
        .runner
        .set_effort_catalog(Catalog::new(fusiform.clone()));
    harness
        .runner
        .serves
        .1
        .replace(std::collections::BTreeMap::from([(
            "acme-gateway".into(),
            "anthropic".into(),
        )]));
    for route in ["acme-gateway/opus", "anthropic/opus"] {
        harness
            .runner
            .run_start_reconcile(&reference, Some(route), None, RunStart::Host)
            .await
            .unwrap();
        let session = harness.runner.session(&reference).unwrap().unwrap();
        let facts = session.serving_facts.as_ref().unwrap();
        assert_eq!(
            (&*facts.provider, facts.preserved_reasoning),
            ("anthropic", Some(true)),
            "{route}"
        );
    }
    assert_eq!(
        harness
            .runner
            .cached_preserved_reasoning("acme-gateway", "opus"),
        Some(true)
    );
    let calls = fusiform.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["arguments"]["provider_id"], "anthropic");
}

#[tokio::test]
async fn media_catalog_facts_freeze_for_the_route_and_absence_is_unknown() {
    let harness = stand_in::fixture();
    start(&harness).await;
    let reference = stand_in::owner().session_ref().unwrap();
    let legacy = harness.runner.session(&reference).unwrap().unwrap();
    assert!(legacy.serving_facts.is_none());
    let fusiform = Arc::new(Fusiform::default());
    let catalog = Catalog::new(fusiform.clone());
    harness.runner.set_effort_catalog(catalog.clone());
    *fusiform.media.lock().unwrap() = json!({
        (IMAGE_COUNT): 20, (COUNTED_KINDS): ["image", "document"],
        "limit.image_long_edge_px.above_images.8": 2000,
        "limit.image_long_edge_px.above_images.2": 3000,
        (IMAGE_BYTES): 5000, (IMAGE_FORMATS): ["png", "jpeg"],
    })
    .as_object()
    .unwrap()
    .clone();
    harness
        .runner
        .run_start_reconcile(&reference, Some("anthropic/opus"), None, RunStart::Host)
        .await
        .unwrap();
    let serving = || {
        harness
            .runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .serving_facts
            .unwrap()
    };
    let frozen = serving();
    assert_eq!(
        serde_json::to_value(&frozen.media).unwrap(),
        json!({
            "request":{"count":{"max":20,"kinds":["document","image"]},
                "long_edge_above":[{"above":2,"px":3000},{"above":8,"px":2000}]},
            "image_bytes":5000,"image_formats":["png","jpeg"],
        })
    );
    *fusiform.media.lock().unwrap() = Default::default();
    fusiform.version.store(1, Ordering::SeqCst);
    catalog.poll().await;
    harness
        .runner
        .run_start_reconcile(&reference, Some("anthropic/opus"), None, RunStart::Host)
        .await
        .unwrap();
    assert_eq!(serving(), frozen);
    harness
        .runner
        .run_start_reconcile(&reference, Some("other/opus"), None, RunStart::Host)
        .await
        .unwrap();
    assert_eq!(serving().media, MediaFacts::default());
    assert_eq!(fusiform.calls.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn effort_change_cache_drops_answers_when_status_moves() {
    let fusiform = Arc::new(Fusiform::default());
    *fusiform.fact.lock().unwrap() = Some(true);
    let catalog = Catalog::new(fusiform.clone());
    assert!(catalog.supports("anthropic", "opus").await);
    assert!(catalog.supports("anthropic", "opus").await);
    assert!(catalog.supports("anthropic", "sonnet").await);
    assert_eq!(fusiform.calls.lock().unwrap().len(), 2);
    *fusiform.fact.lock().unwrap() = None;
    catalog.poll().await;
    assert!(
        catalog.supports("anthropic", "opus").await,
        "same catalog version"
    );
    fusiform.version.store(1, Ordering::SeqCst);
    catalog.poll().await;
    assert!(
        !catalog.supports("anthropic", "opus").await,
        "a missing fact counts as false"
    );
    assert!(
        !catalog.supports("anthropic", "sonnet").await,
        "all model rows were invalidated"
    );
    assert_eq!(fusiform.calls.lock().unwrap().len(), 6);
}

/// On a new computer the first question can come before the catalog runs, and its first
/// answers can lack models it adds a minute later. Waiting the ordinary time would leave
/// those out for a quarter of an hour.
#[tokio::test(start_paused = true)]
async fn an_unanswered_or_incomplete_catalog_is_asked_again_within_seconds() {
    let fusiform = Arc::new(Fusiform::default());
    let asked = || fusiform.calls.lock().unwrap().len();
    let pass = async |time| {
        tokio::time::advance(time).await;
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
    };
    fusiform.down.store(true, Ordering::SeqCst);
    let catalog = Catalog::new(fusiform.clone());
    catalog.start(None);
    pass(Duration::ZERO).await;
    assert_eq!(asked(), 1);
    fusiform.down.store(false, Ordering::SeqCst);
    fusiform.loading.store(true, Ordering::SeqCst);
    pass(POLL_INCOMPLETE).await;
    assert_eq!(asked(), 2, "asked again after no answer");
    fusiform.loading.store(false, Ordering::SeqCst);
    pass(POLL_INCOMPLETE).await;
    assert_eq!(asked(), 3, "asked again after an incomplete answer");
    pass(POLL_INCOMPLETE).await;
    assert_eq!(
        asked(),
        3,
        "a complete answer lasts until the ordinary time"
    );
    pass(POLL).await;
    assert_eq!(asked(), 4);
}

#[tokio::test]
async fn one_model_read_serves_both_facts_and_reasoning_survives_an_outage() {
    let fusiform = Arc::new(Fusiform::default());
    *fusiform.fact.lock().unwrap() = Some(true);
    *fusiform.preserved_reasoning.lock().unwrap() = Some(false);
    let catalog = Catalog::new(fusiform.clone());
    let (a, b) = tokio::join!(
        catalog.model_facts("p", "m", false),
        catalog.model_facts("p", "m", false)
    );
    assert!(a.effort());
    assert_eq!(b.reasoning(), Some(false));
    assert_eq!(fusiform.calls.lock().unwrap().len(), 1);
    fusiform.version.store(1, Ordering::SeqCst);
    catalog.poll().await;
    fusiform.down.store(true, Ordering::SeqCst);
    let stale = catalog.model_facts("p", "m", false).await;
    assert!(!stale.effort());
    assert_eq!(stale.reasoning(), Some(false));
    assert_eq!(
        catalog.model_facts("p", "m", false).await.reasoning(),
        Some(false)
    );
    assert_eq!(fusiform.calls.lock().unwrap().len(), 3);
    assert_eq!(
        catalog.model_facts("p", "new", false).await.reasoning(),
        None
    );

    // A successful new snapshot with no fact replaces the stale false.
    *fusiform.preserved_reasoning.lock().unwrap() = None;
    fusiform.down.store(false, Ordering::SeqCst);
    // A fresh run may retry effort without waiting for the step backoff to expire.
    assert!(catalog.supports("p", "m").await);
    assert_eq!(catalog.model_facts("p", "m", false).await.reasoning(), None);
}

async fn start(f: &stand_in::Fixture) -> RunRecord {
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    f.call(
        &owner,
        "session.send",
        json!({"prompt":"hello", "send_id":"first",
        "model":{"provider":"anthropic", "model":"claude-opus-5-5", "variant":"low"}}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    f.runner.request_run(&reference, &session).unwrap().unwrap()
}

#[cfg(test)]
mod media_run_starts;

#[tokio::test]
async fn route_reconcile_allows_a_send_during_catalog_io_and_rechecks_the_route() {
    use super::super::plan_notes::RunStart;

    let f = stand_in::fixture();
    start(&f).await;
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    f.host.answer(&f.host.only(), "first answer");
    f.observe(&reference).await;
    f.runner
        .run_start_reconcile(
            &reference,
            Some("anthropic/claude-opus-5-5"),
            None,
            RunStart::Runner,
        )
        .await
        .unwrap();
    assert!(f.runner.stored_floor(&reference).is_none());

    let fusiform = Arc::new(Fusiform::default());
    *fusiform.preserved_reasoning.lock().unwrap() = Some(true);
    let (entered, reading) = oneshot::channel();
    let (release, paused) = oneshot::channel();
    *fusiform.pause_next_get.lock().unwrap() = Some((entered, paused));
    f.runner.set_effort_catalog(Catalog::new(fusiform));

    let route = "anthropic/claude-sonnet-5";
    let (result, send) = tokio::join!(
        f.runner
            .run_start_reconcile(&reference, Some(route), None, RunStart::Runner),
        async {
            tokio::time::timeout(Duration::from_secs(5), reading)
                .await
                .unwrap()
                .unwrap();
            let send = tokio::time::timeout(
                Duration::from_secs(5),
                f.call(
                    &owner,
                    "session.send",
                    super::super::tests::send("second", "second"),
                ),
            )
            .await;
            if send.is_ok() {
                // Another writer already recorded this route. The waiting reconcile
                // must no longer treat it as a route switch that moves the floor.
                let _guard = f.runner.lock(&reference).await;
                let mut session = f.runner.session(&reference).unwrap().unwrap();
                session.change.last_request.as_mut().unwrap().route = Some(route.into());
                f.runner
                    .store
                    .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
                    .unwrap();
            }
            release.send(()).unwrap();
            send
        },
    );
    send.expect("catalog read held the session lock across a send")
        .unwrap();
    result.unwrap();
    assert!(
        f.runner.stored_floor(&reference).is_none(),
        "a stale route decision moved the floor"
    );
}

/// Pause the stand-in before it records the delivery, so tests can choose when
/// the ledger first shows that the host holds the prompt.
async fn paused_send(
    f: &stand_in::Fixture,
    session_id: &str,
    provider: &str,
    model: &str,
) -> (String, SendRecord, tokio::sync::oneshot::Sender<()>) {
    let mut owner = stand_in::owner();
    owner.identity.session = session_id.to_owned();
    let reference = owner.session_ref().unwrap();
    let (entered, receiving) = tokio::sync::oneshot::channel();
    let (release, paused) = tokio::sync::oneshot::channel();
    *f.host.pause_next_delivery.lock().unwrap() = Some((entered, paused));
    f.call(
        &owner,
        "session.send",
        json!({"prompt":"held", "send_id":"held",
        "model":{"provider":provider, "model":model, "variant":"low"}}),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), receiving)
        .await
        .unwrap()
        .unwrap();
    let send = f
        .runner
        .store
        .snapshot(&reference, |tx| {
            Ok(tx.live_sends::<SendRecord>()?.remove(0))
        })
        .unwrap();
    (reference, send, release)
}

#[tokio::test]
async fn a_cached_effort_fact_freezes_without_releasing_the_session_lock() {
    let f = stand_in::fixture();
    let model = "antigravity-gemini-test";
    let (reference, send, release) =
        paused_send(&f, "warm-effort-preflight", "google-antigravity", model).await;
    let fusiform = Arc::new(Fusiform::default());
    *fusiform.fact.lock().unwrap() = Some(true);
    let catalog = Catalog::new(fusiform.clone());
    // Prime the Fusiform alias; the run uses the host's spelling of its provider.
    assert!(catalog.supports("google", model).await);
    fusiform.calls.lock().unwrap().clear();
    f.runner.set_effort_catalog(catalog);
    let mut guard = Some(f.runner.lock(&reference).await);
    let session = f.runner.session(&reference).unwrap().unwrap();
    let waits = super::super::io_phase::io_waits(&reference);
    assert!(f
        .runner
        .freeze_run_effort_fact(&reference, &mut guard, &session, &send)
        .await
        .unwrap());
    assert_eq!(
        super::super::io_phase::io_waits(&reference),
        waits,
        "a cache hit must not release the session lock"
    );
    assert_eq!(fusiform.calls.lock().unwrap().len(), 0);
    assert_eq!(
        f.runner
            .request_run(&reference, &session)
            .unwrap()
            .unwrap()
            .effort_change_cache,
        Some(true)
    );
    drop(guard);
    release.send(()).unwrap();
    f.handover_finished(&reference).await;
}

#[tokio::test]
async fn deferred_turn_intake_never_reads_fusiform_on_a_cache_miss() {
    use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
    use thalamus_harness::{
        contract::DeliveryId,
        ledger::{ReceiptState, Timestamp},
    };
    let f = stand_in::fixture();
    let (reference, send, release) =
        paused_send(&f, "cold-effort-intake", "anthropic", "claude-opus-5-5").await;
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.head = true;
    session.host_model = Some(crate::management::OpenModel {
        provider: "anthropic".into(),
        id: "claude-opus-5-5".into(),
    });
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    let delivery = DeliveryId(send.delivery_id.clone());
    {
        let request = f
            .runner
            .delivery_request(&session, &send, send.prompt.as_deref().unwrap())
            .unwrap();
        let mut ledger = f.ledger.lock().unwrap();
        let now = Timestamp(f.runner.now());
        ledger.accept(request, now).unwrap();
        ledger
            .transition(&delivery, ReceiptState::HandedToHost, now)
            .unwrap();
    }
    let fusiform = Arc::new(Fusiform::default());
    *fusiform.fact.lock().unwrap() = Some(true);
    f.runner.set_effort_catalog(Catalog::new(fusiform.clone()));

    let batch = |mid: &str| {
        let message = json!({"id":mid, "type":"user", "time":{"created":10}, "text":mid});
        Batch {
            lineage: session.lineage.clone(),
            historical: false,
            base: None,
            steps: vec![],
            refusal: None,
            messages: vec![Message {
                mid: mid.into(),
                live: false,
                point_read: false,
                tag_rendered: Some(false),
                digest: super::super::store::transcript::digest(&message),
                edit: None,
                tags: vec![],
                message,
            }],
        }
    };
    f.runner
        .batch(&reference, batch("person-turn"))
        .await
        .unwrap();
    assert!(f
        .runner
        .entry_runs(&reference)
        .contains(&("person-turn".into(), None)));
    f.runner
        .batch(&reference, batch("another-turn"))
        .await
        .unwrap();
    assert_eq!(
        fusiform.calls.lock().unwrap().len(),
        0,
        "revisiting a turn with no bound receipt must not read the catalog"
    );

    // Once the receipt can no longer be the turn's owner, intake starts the
    // person's run. Do not fill that run's absent fact with a remote lookup.
    f.ledger
        .lock()
        .unwrap()
        .transition(
            &delivery,
            ReceiptState::OutcomeUnknown,
            Timestamp(f.runner.now()),
        )
        .unwrap();
    f.runner
        .batch(&reference, batch("after-settlement"))
        .await
        .unwrap();
    let person_id = f.runner.person_run_of(&reference, "person-turn");
    let run = f
        .runner
        .store
        .snapshot(&reference, |tx| tx.run::<RunRecord>(&person_id))
        .unwrap()
        .unwrap();
    assert_eq!(run.effort_change_cache, None);
    assert_eq!(fusiform.calls.lock().unwrap().len(), 0);
    release.send(()).unwrap();
    f.handover_finished(&reference).await;
}

#[tokio::test]
async fn effort_change_catalog_failure_is_frozen_as_false() {
    let f = stand_in::fixture();
    let fusiform = Arc::new(Fusiform::default());
    fusiform.down.store(true, Ordering::SeqCst);
    f.runner.set_effort_catalog(Catalog::new(fusiform.clone()));
    let run = start(&f).await;
    assert_eq!(run.effort_change_cache, Some(false));
    assert_eq!(
        fusiform.calls.lock().unwrap().as_slice(),
        [json!({"name":"catalog.get", "arguments":{
         "provider_id":"anthropic", "model_id":"claude-opus-5-5", "fact_prefixes":expected_prefixes()}})]
    );
}

#[tokio::test]
async fn effort_change_fact_survives_resuming_a_run_on_a_new_runner() {
    let f = stand_in::fixture();
    let fusiform = Arc::new(Fusiform::default());
    *fusiform.fact.lock().unwrap() = Some(true);
    f.runner.set_effort_catalog(Catalog::new(fusiform.clone()));
    let run = start(&f).await;
    assert_eq!(run.effort_change_cache, Some(true));
    *fusiform.fact.lock().unwrap() = Some(false);
    let restarted = Runner::with_hosts_and_clock(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        std::collections::BTreeMap::from([(
            stand_in::owner().harness().to_owned(),
            f.host.clone() as Arc<dyn super::super::host::Host>,
        )]),
        None,
        Arc::new(|| 1_000_000),
    )
    .unwrap();
    restarted.set_effort_catalog(Catalog::new(fusiform.clone()));
    let reference = stand_in::owner().session_ref().unwrap();
    let session = restarted.session(&reference).unwrap().unwrap();
    let resumed = restarted
        .request_run(&reference, &session)
        .unwrap()
        .unwrap();
    assert_eq!(resumed.run_id, run.run_id);
    assert_eq!(resumed.effort_change_cache, Some(true));
    assert_eq!(
        fusiform.calls.lock().unwrap().len(),
        1,
        "resuming never reads Fusiform again"
    );
}

/// What the catalog says of the run's model is fixed when the run starts, and moves the
/// temperature its send asked for into the model's range.
#[tokio::test]
async fn a_runs_temperature_goes_out_in_its_models_range() {
    for (facts, sent) in [
        (
            json!({"capability.temperature": true, "limit.temperature_min": 0,
            "limit.temperature_max": 1}),
            json!(1.0),
        ),
        (
            json!({"capability.temperature": true, "limit.temperature_min": 0,
            "limit.temperature_max": 2}),
            json!(1.6),
        ),
        (json!({"capability.temperature": false}), Value::Null),
        (json!({}), json!(1.0)),
    ] {
        let f = stand_in::fixture();
        let fusiform = Arc::new(Fusiform::default());
        *fusiform.media.lock().unwrap() = facts.as_object().unwrap().clone();
        f.runner.set_effort_catalog(Catalog::new(fusiform.clone()));
        let owner = stand_in::owner();
        let reference = owner.session_ref().unwrap();
        let send = json!({"prompt": "hello", "send_id": "first",
            "generation": {"temperature": 1.6},
            "model": {"provider": "anthropic", "model": "claude-opus-5-5"}});
        f.call(&owner, "session.send", send).await.unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        // A later catalog doesn't reach a run that has started.
        *fusiform.media.lock().unwrap() = Default::default();
        fusiform.version.fetch_add(1, Ordering::SeqCst);
        let limits = f.runner.step_limits(&reference).unwrap();
        assert_eq!(
            limits.get("temperature").unwrap_or(&Value::Null),
            &sent,
            "{facts}"
        );
        let run = f.runner.active_run_id(&reference).unwrap();
        let own = f.runner.run_temperature(&reference, &run).unwrap();
        assert_eq!(json!(own), sent, "{facts}");
    }
}
