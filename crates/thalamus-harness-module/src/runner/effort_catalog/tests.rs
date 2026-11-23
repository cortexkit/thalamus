use super::*;
use crate::compaction::client::Error;
use crate::runner::{stand_in, RunRecord};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

#[derive(Default)]
pub(crate) struct Fusiform {
    pub fact: Mutex<Option<bool>>,
    pub down: AtomicBool,
    version: AtomicI64,
    pub calls: Mutex<Vec<Value>>,
}

#[async_trait::async_trait]
impl Transport for Fusiform {
    async fn request(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, Error> {
        let body: Value = serde_json::from_slice(&body).unwrap();
        self.calls.lock().unwrap().push(body.clone());
        if self.down.load(Ordering::SeqCst) {
            return Err(Error::Unavailable);
        }
        let args = &body["arguments"];
        let version = self.version.load(Ordering::SeqCst);
        let response = match body["name"].as_str() {
            Some("catalog.get") => {
                assert_eq!(args["fact_prefixes"], json!([FACT]));
                let key = format!(
                    "{}/{}",
                    args["provider_id"].as_str().unwrap(),
                    args["model_id"].as_str().unwrap()
                );
                let facts = self
                    .fact
                    .lock()
                    .unwrap()
                    .map_or(json!({}), |fact| json!({(FACT):fact}));
                json!({"source":"models.dev", "resolved_at_ms":1, "catalog_version":version,
                    "models": {(key):facts}})
            }
            Some("catalog.status") => json!({"source":"models.dev", "catalog_version":version,
                "model_count":1, "era_count":1, "recent_polls":[]}),
            name => panic!("unexpected Fusiform call: {name:?}"),
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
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
        "provider_id":"anthropic", "model_id":"claude-opus-5-5", "fact_prefixes":[FACT]}})]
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
