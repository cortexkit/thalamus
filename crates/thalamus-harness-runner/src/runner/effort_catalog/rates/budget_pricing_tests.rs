use super::*;
use crate::compaction::client::{Error, Transport};
use crate::routing::PlacedHold;
use crate::runner::{stand_in, RunRecord};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::SeqCst};
use std::sync::Mutex;
use tokio::sync::oneshot;

const BUDGET: Duration = Duration::from_millis(300);

type Pause = (oneshot::Sender<()>, oneshot::Receiver<()>);

#[derive(Default)]
pub struct PricingCatalog {
    pub calls: Mutex<Vec<Value>>,
    pub version: AtomicI64,
    pub stall_next_get: Mutex<Option<Pause>>,
    /// The models named "unpriced" have rates now, as after the catalog learned them.
    pub all_priced: AtomicBool,
    /// The caller holds no request back for the price, so it may wait longer for it.
    pub no_request_waits: AtomicBool,
}

fn fact(units: i64, exponent: u8, per: Option<u64>) -> Value {
    let mut value = json!({"state":"priced","units":units,"exponent":exponent,
        "currency":"USD","unit_provenance":{"kind":"stated"}});
    if let Some(per) = per {
        value["per"] = json!(per);
    }
    value
}

#[async_trait::async_trait]
impl Transport for PricingCatalog {
    async fn request(&self, body: Vec<u8>, budget: Duration) -> Result<Vec<u8>, Error> {
        let body: Value = serde_json::from_slice(&body).unwrap();
        self.calls.lock().unwrap().push(body.clone());
        let version = self.version.load(SeqCst);
        let reply = match body["name"].as_str() {
            Some("catalog.get") => {
                assert!(
                    budget <= BUDGET || self.no_request_waits.load(SeqCst),
                    "cold pricing must use the shared pre-send budget"
                );
                let args = &body["arguments"];
                let (provider, model) = (
                    args["provider_id"].as_str().unwrap(),
                    args["model_id"].as_str().unwrap(),
                );
                assert_eq!(
                    *args,
                    json!({"provider_id":provider, "model_id":model, "fact_prefixes":["rate."]})
                );
                let pause = self.stall_next_get.lock().unwrap().take();
                if let Some((entered, release)) = pause {
                    entered.send(()).unwrap();
                    release.await.unwrap();
                }
                let key = format!("{provider}/{model}");
                let facts = if model == "unpriced" && !self.all_priced.load(SeqCst) {
                    json!({})
                } else if model == "free" {
                    json!({"rate.input":fact(0, 0, None), "rate.output":fact(0, 0, None),
                        "rate.cache_read":fact(0, 0, None), "rate.cache_write":fact(0, 0, None)})
                } else {
                    json!({"rate.input":fact(2 + version, 0, None), "rate.output":fact(5, 0, None),
                        "rate.cache_read":fact(1, 0, None), "rate.cache_write":fact(3, 0, None),
                        "rate.reasoning":fact(100, 0, None)})
                };
                json!({"source":"models.dev", "resolved_at_ms":1, "catalog_version":version,
                    "models":{(key):facts}})
            }
            Some("catalog.status") => json!({"source":"models.dev", "catalog_version":version,
                "model_count":1, "era_count":1, "recent_polls":[]}),
            name => panic!("unexpected Fusiform call: {name:?}"),
        };
        Ok(serde_json::to_vec(&reply).unwrap())
    }
}

fn rates(value: Value) -> Rates {
    Rates::from_facts(Some(&serde_json::from_value(value).unwrap()))
}

#[test]
fn prices_exact_decimal_terms_and_rounds_each_up() {
    let rates = rates(json!({
        "rate.input":fact(125, 3, None),      // $0.125 per million = 125 nanos/token
        "rate.output":fact(1, 0, Some(3_000_000_000)), // 1/3 nano/token
        "rate.cache_read":fact(5, 10, Some(2)),       // 1/4 nano/token
    }));
    assert_eq!(rates.price([10, 1, 0, 1]), Some(1_252));

    let tiny = TokenRate::from_fact(&fact(1, u8::MAX, None)).unwrap();
    assert_eq!(tiny.nanos(1), 1);
    assert_eq!(tiny.nanos(0), 0);
    let large = TokenRate::from_fact(&fact(i64::MAX, 0, Some(u64::MAX))).unwrap();
    assert_eq!(large.nanos(u64::MAX), u64::MAX);
    // The unscaled intermediate product exceeds u64, but the result is not saturated.
    let divided = TokenRate::from_fact(&fact(i64::MAX, 9, Some(u64::MAX))).unwrap();
    assert_eq!(divided.nanos(u64::MAX), i64::MAX as u64);
    let ninth = TokenRate::from_fact(&fact(i64::MAX, 9, Some(1))).unwrap();
    let sum = Rates {
        bare: [Some(ninth); 4],
        ..Rates::default()
    };
    assert_eq!(sum.price([1, 1, 1, 1]), Some(u64::MAX));
}

#[test]
fn context_boundary_counts_cache_read_and_write_but_not_output() {
    let rates = rates(json!({
        "rate.input":fact(1, 0, None), "rate.output":fact(2, 0, None),
        "rate.cache_read":fact(3, 0, None), "rate.cache_write":fact(4, 0, None),
        "rate.cache_write.ttl.1h":fact(100, 0, None),
        "rate.input.above_context.20":fact(5, 0, None),
        "rate.output.above_context.20":fact(8, 0, None),
        "rate.cache_read.above_context.20":fact(6, 0, None),
        "rate.input.above_context.100":fact(9, 0, None),
        "rate.output.above_context.100":fact(10, 0, None),
    }));
    assert_eq!(rates.price([12, 4, 3, 70]), Some(176_000));
    assert_eq!(rates.price([12, 4, 4, 70]), Some(180_000));
    // Above a boundary its rates hold for the whole request, not only for what is over it.
    assert_eq!(rates.price([17, 4, 0, 70]), Some(669_000));
    assert_eq!(rates.price([100, 0, 0, 1]), Some(508_000));
    assert_eq!(rates.price([101, 0, 0, 1]), Some(919_000));
    // The catalog has no price for a cache write above 20 or a cache read above 100.
    assert_eq!(rates.price([12, 4, 5, 70]), None);
    assert_eq!(rates.price([100, 1, 0, 1]), None);
}

#[test]
fn no_price_for_an_unknown_count_or_an_unpriced_required_rate_but_zero_for_stated_zero_rates() {
    let rates = rates(json!({
        "rate.input":{"state":"unpriced", "reason":"missing_rate"},
        "rate.output":fact(1, 0, None),
        "rate.cache_read":{"state":"priced", "units":1,"exponent":0,"currency":"EUR",
            "unit_provenance":{"kind":"stated"}},
        "rate.cache_write":fact(0, 0, None),
    }));
    assert_eq!(rates.price([1, 0, 0, 1]), None);
    assert_eq!(rates.price([0, 1, 0, 1]), None);
    assert_eq!(rates.price([0, 0, 1, 0]), Some(0));
    assert_eq!(rates.price([0, 0, 0, 1]), Some(1_000));
    let mut usage = StepUsage::unreported();
    usage.output_tokens = Some(1);
    assert_eq!(token_counts(usage), None);
    usage.input_tokens = Some(1);
    usage.output_tokens = None;
    assert_eq!(token_counts(usage), None);
}

#[tokio::test]
async fn caches_answered_rates_by_route_and_invalidates_them_when_the_version_advances() {
    let remote = Arc::new(PricingCatalog::default());
    let catalog = Catalog::new(remote.clone());
    let expected_price = |rates: Arc<Rates>| rates.price([1, 0, 0, 1]).unwrap();
    // A paid key's step has the same price under the provider that routing gives it.
    for provider in ["anthropic", "anthropic-platform"] {
        assert_eq!(
            expected_price(catalog.rates(provider, "opus", BUDGET).await.unwrap()),
            7_000
        );
        assert!(catalog
            .rates("anthropic", "unpriced", BUDGET)
            .await
            .unwrap()
            .price([1, 0, 0, 1])
            .is_none());
    }
    assert_eq!(
        remote.calls.lock().unwrap().len(),
        2,
        "unpriced answers are cached too"
    );
    catalog.rates("other", "opus", BUDGET).await.unwrap();
    assert_eq!(
        remote.calls.lock().unwrap().len(),
        3,
        "a different provider is a distinct lookup"
    );

    remote.version.store(1, SeqCst);
    catalog.poll().await;
    assert_eq!(
        expected_price(catalog.rates("anthropic", "opus", BUDGET).await.unwrap()),
        8_000
    );
    assert_eq!(remote.calls.lock().unwrap().len(), 5);
}

#[tokio::test(start_paused = true)]
async fn a_cold_timeout_and_a_reply_from_before_a_version_bump_cannot_fill_the_cache() {
    let remote = Arc::new(PricingCatalog::default());
    let catalog = Catalog::new(remote.clone());
    let stall = || {
        let (entered, waiting) = oneshot::channel();
        let (unblock, release) = oneshot::channel();
        *remote.stall_next_get.lock().unwrap() = Some((entered, release));
        (waiting, unblock)
    };
    let query = |budget| {
        let catalog = catalog.clone();
        tokio::spawn(async move { catalog.rates("anthropic", "opus", budget).await })
    };
    let (waiting, unblock) = stall();
    let short = Duration::from_millis(27);
    let started = tokio::time::Instant::now();
    let read = query(short);
    waiting.await.unwrap();
    assert!(read.await.unwrap().is_none());
    assert_eq!(started.elapsed(), short);
    assert!(unblock.send(()).is_err(), "timing out cancels the lookup");

    let (waiting, unblock) = stall();
    let stale = query(BUDGET);
    waiting.await.unwrap();
    remote.version.store(2, SeqCst);
    catalog.poll().await;
    unblock.send(()).unwrap();
    assert!(stale.await.unwrap().is_none());
    let rates = catalog.rates("anthropic", "opus", BUDGET).await.unwrap();
    assert_eq!(rates.price([1, 0, 0, 1]), Some(9_000));
    assert_eq!(remote.calls.lock().unwrap().len(), 4);
}

struct HeldRun {
    f: stand_in::Fixture,
    session: String,
    run: String,
    lineage: String,
}

impl HeldRun {
    async fn start() -> Self {
        let f = stand_in::fixture();
        let binding = stand_in::owner();
        let session = binding.session_ref().unwrap();
        let answer = f.call(&binding, "session.send", json!({
            "prompt":"hello", "send_id":"first", "model":{"provider":"anthropic","model":"opus"}
        })).await.unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        let run = answer["run_id"].as_str().unwrap().to_owned();
        let lineage = f.runner.session(&session).unwrap().unwrap().lineage;
        Self {
            f,
            session,
            run,
            lineage,
        }
    }

    fn hold(&self, id: Option<&str>) {
        let hold = id.map(|id| PlacedHold {
            hold_id: id.into(),
            expires_at_ms: u64::MAX,
            admission_id: format!("admission-{id}"),
            owner: None,
            first_step: None,
        });
        self.f
            .runner
            .store
            .write(&self.session, |tx| {
                let mut run: RunRecord = tx.run_state(&self.run)?.unwrap();
                run.budget_hold = hold;
                tx.put_run_state(&self.run, &run)
            })
            .unwrap();
    }

    fn row(mid: &str) -> String {
        json!({"id":mid, "type":"assistant", "time":{"created":10,"completed":20}, "finish":"stop",
            "model":{"providerID":"anthropic","id":"opus"},
            "tokens":{"input":11,"output":7,"reasoning":3,"cache":{"read":2,"write":4}},
            "content":[{"type":"text","text":"reply"}]})
        .to_string()
    }

    fn store(&self, mid: &str) {
        self.f
            .runner
            .store
            .write(&self.session, |tx| {
                tx.count_step(&self.lineage, 0, mid, &self.run, &Self::row(mid))
            })
            .unwrap();
    }

    fn previous(&self, ordinal: u64) -> Option<HeldStepUsage> {
        self.f
            .runner
            .store
            .snapshot(&self.session, |tx| {
                tx.previous_held_step(&self.run, ordinal)
            })
            .unwrap()
    }
}

#[tokio::test]
async fn held_step_is_atomic_with_step_count_and_keeps_numbering_across_a_holdless_gap() {
    let run = HeldRun::start().await;
    run.store("before-first-hold");
    assert!(run.previous(2).is_none());
    run.hold(Some("A"));
    let rollback = run
        .f
        .runner
        .store
        .write(&run.session, |tx| -> rusqlite::Result<()> {
            tx.count_step(
                &run.lineage,
                0,
                "rolled-back",
                &run.run,
                &HeldRun::row("rolled-back"),
            )?;
            assert!(tx.previous_held_step(&run.run, 2)?.is_some());
            Err(rusqlite::Error::InvalidQuery)
        });
    assert!(rollback.is_err());
    assert!(run.previous(2).is_none());
    run.store("rolled-back");
    run.store("rolled-back");
    run.hold(Some("B"));
    run.store("replaced");
    run.hold(None);
    run.store("holdless");
    run.hold(Some("A"));
    run.store("re-acquired");
    assert!(run.previous(4).is_some());

    let rows = run.f.store.with_read(|conn| {
        conn.prepare("SELECT mid, step_ref, run_id, step_number, admission_id FROM harness_runner_held_step WHERE session_ref=?1 ORDER BY step_number")?
            .query_map([&run.session], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, i64>(3)?, row.get::<_, String>(4)?)))?
            .collect::<Result<Vec<_>, _>>()
    }).unwrap();
    assert_eq!(
        rows,
        [
            (
                "rolled-back".into(),
                "rolled-back".into(),
                run.run.clone(),
                1,
                "admission-A".into()
            ),
            (
                "replaced".into(),
                "replaced".into(),
                run.run.clone(),
                2,
                "admission-B".into()
            ),
            (
                "re-acquired".into(),
                "re-acquired".into(),
                run.run.clone(),
                3,
                "admission-A".into()
            ),
        ]
    );
    run.f
        .runner
        .store
        .write(&run.session, |tx| {
            tx.start_content_erase()?;
            assert!(tx.erase_content_step()?);
            Ok(())
        })
        .unwrap();
    assert!(run.previous(4).is_none(), "retirement erases held steps");
}

#[tokio::test]
async fn a_late_step_does_not_supply_an_estimate_to_the_following_check() {
    let run = HeldRun::start().await;
    run.hold(Some("A"));
    for n in 1..=6 {
        run.store(&format!("step-{n}"));
    }
    assert!(
        run.previous(7).is_some(),
        "six stored steps match ordinal seven"
    );
    assert!(run.previous(8).is_none(), "step seven has not been stored");
    run.store("step-7-late");
    assert!(
        run.previous(9).is_none(),
        "check nine must not price late step seven"
    );
    run.store("step-8");
    assert!(
        run.previous(8).is_none(),
        "only an exact predecessor count is accepted"
    );
    assert!(run.previous(9).is_some());
}

#[tokio::test]
async fn prices_a_stored_opencode2_reasoning_step_once_with_the_payer_closed() {
    let run = HeldRun::start().await;
    assert!(run.f.runner.payer().is_none());
    run.hold(Some("A"));
    run.store("reasoning-step");
    run.f
        .runner
        .set_effort_catalog(Catalog::new(Arc::new(PricingCatalog::default())));
    let step = run
        .previous(2)
        .expect("held step must be stored independently of payer");
    assert_eq!(step.usage.reasoning_tokens, Some(3));
    assert_eq!(step.usage.output_tokens, Some(10));
    // 11 input @ $2/M, 2 cache reads @ $1/M, 4 cache writes @ $3/M, 10 output @ $5/M.
    assert_eq!(
        run.f.runner.price_held_step(&step, BUDGET).await,
        Some(86_000)
    );
}
